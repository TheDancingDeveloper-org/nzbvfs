//! The syncer: keeps the catalogue's ready tree equal to nzbvault's bound
//! slots.
//!
//! - **Full sync** (no stored sequence, or `410 Gone`): read `X-Ready-Seq`,
//!   page `/ready`, bind every item, unbind every stored slot nzbvault no
//!   longer lists, then store the sequence. A page whose ETag still matches
//!   (`304`) is not re-read: its slots are the ones it listed last time.
//! - **Delta sync**: follow `/ready/changes` from the stored sequence, one
//!   page at a time, storing `next_seq` after each page is applied. A restart
//!   resumes from there; a slot whose NZB is already stored rebinds from its
//!   stored layout without NNTP.
//! - **Bind**: fetch the NZB by sha, check the sha, `Engine::open_named`,
//!   the intake completeness check, pick the member, publish it at its slot
//!   path with the layout's exact size. An unrecoverable NZB is not published
//!   and is reported to `/ready/feedback`.
//!
//! A transient failure (nzbvault or the provider did not answer) never loses
//! a binding: it is stored with its item and retried on later passes.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use futures_util::stream;
use nzbvfs_article::{FetchClass, priority::with_class};
use nzbvfs_catalog::{
    Catalog, CatalogError, ReadyBinding, ReadyCandidate, ReadyFailure, ReadyNzb, ready_release_id,
};
use nzbvfs_engine::completeness::{self, Verdict};
use nzbvfs_engine::{ByteSource, Engine, Layout, OpenError, Release};
use nzbvfs_nzb::Nzb;
use sha2::{Digest, Sha256};

use crate::api::{
    ApiError, ChangesOutcome, Feedback, FeedbackKind, ListOutcome, PLANNER, ReadyApi, ReadyChange,
    ReadyItem,
};
use crate::paths::SlotPath;
use crate::paths::{
    IdLinks, episode_tag, fallback_alias, fallback_key, is_fallback_key, is_obfuscated_or_bad_name,
    links_of, names_title, ready_ext, slot_path, slot_path_in, title_of_slot_path, title_slot_key,
};
use crate::rank::RankConfig;

/// Tuning for the syncer.
#[derive(Clone, Debug)]
pub struct SyncConfig {
    /// Items per `/ready` or `/ready/changes` page (nzbvault caps at 2000).
    pub page_limit: usize,
    /// Slots opened at once.
    pub open_concurrency: usize,
    /// STATs in flight per intake check.
    pub intake_concurrency: usize,
    /// How long a transiently failed slot waits before its next try.
    pub retry_after: Duration,
    /// Run the intake completeness check (STATs) after each open. Off by
    /// default: nzbvault's verifier already checked availability, and read
    /// failures go back through `/ready/feedback`.
    pub check_intake: bool,
    /// One slot per title (WI-5816), for a source whose slots are releases
    /// (nzb-explorer): every release is a candidate of its title, the best
    /// one that opens is bound at the title's path, and the rest stand by
    /// for an upgrade or a failover. Off for nzbvault, which binds titles.
    pub one_slot_per_title: bool,
    /// How a title's candidates are ranked (`NZBVFS_READY_RANK`).
    pub rank: RankConfig,
}

impl Default for SyncConfig {
    fn default() -> Self {
        SyncConfig {
            page_limit: 500,
            open_concurrency: 8,
            intake_concurrency: 8,
            retry_after: Duration::from_secs(60),
            check_intake: false,
            one_slot_per_title: false,
            rank: RankConfig::default(),
        }
    }
}

/// What applying one item did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Applied {
    /// Published (bound or rebound) at `path`.
    Bound { path: String, opened: bool },
    /// Already bound to this sha and rev, or already failed for it.
    Unchanged,
    /// Not published, final for this binding. `reported` says whether
    /// nzbvault was told.
    Failed { error: String, reported: bool },
    /// Not published this time; retried later.
    Retry { error: String },
}

/// Counts from one sync pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncReport {
    pub full: bool,
    pub bound: usize,
    pub opened: usize,
    pub unchanged: usize,
    pub unbound: usize,
    pub failed: usize,
    pub retry: usize,
    /// The sequence stored at the end of the pass.
    pub seq: i64,
}

impl SyncReport {
    fn count(&mut self, applied: &Applied) {
        match applied {
            Applied::Bound { opened, .. } => {
                self.bound += 1;
                self.opened += usize::from(*opened);
            }
            Applied::Unchanged => self.unchanged += 1,
            Applied::Failed { .. } => self.failed += 1,
            Applied::Retry { .. } => self.retry += 1,
        }
    }
}

/// A sync pass that stopped early. The stored sequence is unchanged, so the
/// next pass repeats the work.
#[derive(Debug)]
pub enum SyncError {
    Api(ApiError),
    Catalog(CatalogError),
    Task(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncError::Api(error) => write!(f, "nzbvault: {error}"),
            SyncError::Catalog(error) => write!(f, "catalogue: {error}"),
            SyncError::Task(error) => write!(f, "task: {error}"),
        }
    }
}

impl std::error::Error for SyncError {}

impl From<ApiError> for SyncError {
    fn from(error: ApiError) -> Self {
        SyncError::Api(error)
    }
}

impl From<CatalogError> for SyncError {
    fn from(error: CatalogError) -> Self {
        SyncError::Catalog(error)
    }
}

/// A `/ready` page seen in this process: its ETag, the slots it listed and
/// the cursor after it.
#[derive(Clone, Default)]
struct CachedPage {
    etag: String,
    slots: Vec<String>,
    next: String,
}

/// Cached pages by their cursor.
type PageCache = HashMap<String, CachedPage>;

/// Keeps the ready tree in step with nzbvault.
pub struct ReadySync<S: ByteSource> {
    catalog: Catalog,
    engine: Arc<Engine<S>>,
    api: Arc<dyn ReadyApi>,
    config: SyncConfig,
    pages: Mutex<PageCache>,
    refresh: Option<Arc<crate::plex_refresh::RefreshQueue>>,
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

/// nzbvault's `slot_since`, as Unix seconds (milliseconds are scaled down).
fn mtime_of(item: &ReadyItem) -> i64 {
    match item.slot_since {
        s if s <= 0 => now_secs(),
        s if s > 100_000_000_000 => s / 1000,
        s => s,
    }
}

fn file_name(name: &str) -> &str {
    name.rsplit(['/', '\\']).next().unwrap_or(name)
}

const VIDEO_EXTENSIONS: [&str; 10] = [
    "mkv", "mp4", "m4v", "avi", "ts", "m2ts", "mov", "wmv", "mpg", "webm",
];

pub(crate) fn is_video(name: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, ext)| VIDEO_EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()))
}

/// The member that serves the slot: the one named `inner_name`, else the one
/// of the advertised size, else the largest video, else the largest member.
pub fn choose_member(layout: &Layout, item: &ReadyItem) -> Option<usize> {
    let members = &layout.members;
    if members.is_empty() {
        return None;
    }
    let inner = file_name(item.inner_name.trim());
    if !inner.is_empty() {
        let named: Vec<usize> = (0..members.len())
            .filter(|&i| file_name(&members[i].name).eq_ignore_ascii_case(inner))
            .collect();
        if let [only] = named[..] {
            return Some(only);
        }
        if let Some(&both) = named
            .iter()
            .find(|&&i| item.size > 0 && members[i].size == item.size as u64)
        {
            return Some(both);
        }
    }
    if item.size > 0 {
        let sized: Vec<usize> = (0..members.len())
            .filter(|&i| members[i].size == item.size as u64)
            .collect();
        if let [only] = sized[..] {
            return Some(only);
        }
    }
    let largest = |videos: bool| {
        (0..members.len())
            .filter(|&i| !videos || is_video(&members[i].name))
            .max_by_key(|&i| members[i].size)
    };
    largest(true).or_else(|| largest(false))
}

/// Delete, in place, every bound slot (and its failure row, and any NZB left
/// unbound) whose title fails [`is_obfuscated_or_bad_name`], left by an older,
/// laxer filter. Valid rows stay. Returns how many slots went.
pub fn prune_bad_names(catalog: &Catalog) -> Result<usize, SyncError> {
    let mut pruned = 0;
    for binding in catalog.ready_slots()? {
        if is_obfuscated_or_bad_name(title_of_slot_path(&binding.path))
            && catalog.ready_unbind(&binding.slot)?
        {
            pruned += 1;
        }
    }
    if pruned > 0 {
        catalog.ready_collect_nzbs()?;
        log::info!("ready: pruned {pruned} obfuscated catalogue row(s)");
    } else {
        log::debug!("ready: no obfuscated catalogue rows to prune");
    }
    Ok(pruned)
}

/// A title's slot: its [`title_slot_key`] and [`episode_tag`].
type TitleSlot = (String, String);

/// One title's election: its candidates best first, the slots bound for it
/// now, and the best-ranked bound candidate.
struct TitlePlan {
    key: TitleSlot,
    ranked: Vec<ReadyItem>,
    bound: Vec<String>,
    current: Option<String>,
}

impl TitlePlan {
    /// The candidate the election tries first, when that is not the one
    /// already bound.
    fn first_to_open(&self) -> Option<&ReadyItem> {
        let first = self.ranked.first()?;
        (self.current.as_deref() != Some(first.slot.as_str())).then_some(first)
    }
}

/// A movie release with no year takes the year another release of the same
/// title carries (the best-ranked one's), so it can be published as
/// `Title (YYYY)` (GH-169).
fn fill_years(items: &mut [ReadyItem]) {
    if let Some(year) = items
        .iter()
        .find(|item| item.media_type == "movie" && item.year > 0)
        .map(|item| item.year)
    {
        for item in items
            .iter_mut()
            .filter(|i| i.media_type == "movie" && i.year <= 0)
        {
            item.year = year;
        }
    }
}

/// The catalogue's id links as a map.
fn id_links(catalog: &Catalog) -> Result<IdLinks, SyncError> {
    Ok(catalog
        .ready_id_links()?
        .into_iter()
        .map(|(media, alias, canonical)| ((media, alias), canonical))
        .collect())
}

/// A stored candidate's item, keyed to its title (so its path's title key
/// and disambiguator are the title's, whichever release serves it).
fn candidate_item(json: &str, key: &TitleSlot) -> Option<ReadyItem> {
    let mut item: ReadyItem = serde_json::from_str(json).ok()?;
    item.title_id = key.0.clone();
    Some(item)
}

/// The folder name a title that has nothing bound now was last published
/// under, if it can go back there (GH-169): a movie's must carry its year, a
/// title with no id does not return to a tagged duplicate folder, and no other
/// title may have taken the folder since. A film first published without an id
/// is also looked up by its title and year.
fn remembered_dir(
    catalog: &Catalog,
    item: &ReadyItem,
    key: &str,
    plain: &SlotPath,
    replace: &[String],
) -> Result<Option<String>, SyncError> {
    let mut top = catalog.ready_remembered_dir(key)?;
    let mut id_less = is_fallback_key(key);
    if top.is_none() && item.media_type == "movie" && item.year > 0 {
        id_less = true;
        top = catalog.ready_remembered_dir(&fallback_key(item))?;
    }
    let Some(top) = top else {
        return Ok(None);
    };
    // An older, laxer filter let it through; it was pruned and stays gone.
    if is_obfuscated_or_bad_name(title_of_slot_path(&top)) {
        return Ok(None);
    }
    let split = |top: &str| {
        top.rsplit_once('/')
            .map(|(root, dir)| (root.to_string(), dir.to_string()))
    };
    let (Some((root, dir)), Some((plain_root, _))) = (split(&top), split(&plain.top_dir)) else {
        return Ok(None);
    };
    if root != plain_root {
        return Ok(None);
    }
    if root == "/Movies" {
        let (name, tagged) = match dir.rsplit_once(" [") {
            Some((name, tag)) if tag.strip_suffix(']').is_some_and(is_disambiguator_tag) => {
                (name, true)
            }
            _ => (dir.as_str(), false),
        };
        if !has_year_suffix(name) || (tagged && id_less) {
            return Ok(None);
        }
    }
    if catalog
        .ready_dir_owner_except(&top, key, replace)?
        .is_some()
    {
        return Ok(None);
    }
    Ok(Some(dir))
}

/// Where a title's file goes (GH-169). A title already published keeps its
/// folder: the file replaces the one in it, whatever the feed calls the title
/// now, and no sibling folder appears. A title that left the feed and came
/// back returns to the folder it had. A new title gets `Title (YYYY)`, or a
/// tagged folder when another title is called the same; a movie that no year
/// is known for waits (`Err`), and so does a release with no external id
/// whose folder another title already holds (it is that title, under no id).
fn title_path(
    catalog: &Catalog,
    item: &ReadyItem,
    ext: &str,
    plain: SlotPath,
    replace: &mut Vec<String>,
) -> Result<Result<SlotPath, String>, SyncError> {
    let key = plain.title_key.clone();
    if let Some(top) = catalog.ready_title_dir(&key, replace)? {
        let dir = top.rsplit('/').next().unwrap_or_default();
        return Ok(slot_path_in(item, ext, false, Some(dir)));
    }
    if let Some(dir) = remembered_dir(catalog, item, &key, &plain, replace)? {
        return Ok(slot_path_in(item, ext, false, Some(&dir)));
    }
    if item.media_type == "movie" && item.year <= 0 {
        return Ok(Err(format!(
            "movie {:?} has no year; held back until one is known",
            item.title
        )));
    }
    match catalog.ready_dir_owner_except(&plain.top_dir, &key, replace)? {
        None => {}
        Some(owner) if names_title(item, &owner) => {
            // The folder keeps its own spelling (the match ignores case).
            let top = catalog
                .ready_title_dir(&owner, replace)?
                .unwrap_or_else(|| plain.top_dir.clone());
            // The id-less title is this one: this release takes the place of
            // the owner's binding of the same episode (the film, for a movie)
            // and the owner's other bindings are re-keyed below, kept.
            let tag = episode_tag(item);
            for binding in catalog.ready_slots()? {
                if binding.title_key != owner || replace.contains(&binding.slot) {
                    continue;
                }
                let same = match catalog.ready_candidate(&binding.slot)? {
                    Some(candidate) => candidate.episode == tag,
                    None => tag.is_empty(),
                };
                if same {
                    replace.push(binding.slot);
                }
            }
            // Later releases with no ids, which are keyed by the title alone,
            // now resolve to this title.
            if let (Some(alias), Some((media, canonical))) =
                (fallback_alias(&owner), key.split_once(':'))
            {
                catalog.ready_link_id(media, &alias, canonical)?;
            }
            catalog.ready_rekey_candidates(&owner, &key)?;
            let moved = catalog.ready_rekey_bindings(&owner, &key)?;
            log::info!(
                "nzbvfs-ready: title {owner} is the same as {key}: {moved} binding(s) keep {:?}",
                top
            );
            let dir = top.rsplit('/').next().unwrap_or_default();
            return Ok(slot_path_in(item, ext, false, Some(dir)));
        }
        // Only a movie's folder name carries the year that makes a name match
        // mean the same title; two shows can share a name.
        Some(owner)
            if is_fallback_key(&key)
                && item.media_type == "movie"
                && has_year_suffix(&plain.top_dir) =>
        {
            return Ok(Err(format!(
                "{:?} is {owner}'s folder; held back rather than add a duplicate",
                plain.top_dir
            )));
        }
        Some(_) => return Ok(slot_path(item, ext, true)),
    }
    Ok(Ok(plain))
}

/// Publish an opened (or stored) NZB's member at the item's slot path,
/// replacing the `replace` slots in the same transaction. With
/// `conflict_retries` a path another slot holds is retried later (one slot
/// per title: the holder is usually about to move) instead of failing.
fn publish(
    catalog: &Catalog,
    item: &ReadyItem,
    sha: &str,
    layout: &Layout,
    opened: Option<(Layout, Vec<u8>, String)>,
    replace: &[String],
    conflict_retries: bool,
) -> Result<Applied, SyncError> {
    let Some(index) = choose_member(layout, item) else {
        return Ok(Applied::Failed {
            error: "the NZB has no member to serve".into(),
            reported: false,
        });
    };
    let member = &layout.members[index];
    if item.size > 0 && member.size != item.size as u64 {
        log::warn!(
            "nzbvfs-ready: slot={} advertised size {} differs from member {:?} size {}; serving the member's",
            item.slot,
            item.size,
            member.name,
            member.size
        );
    }
    let ext = ready_ext(&item.container);
    let plain = match slot_path(item, &ext, false) {
        Ok(path) => path,
        Err(error) => {
            return Ok(Applied::Failed {
                error,
                reported: false,
            });
        }
    };
    let mut replace = replace.to_vec();
    let path = match title_path(catalog, item, &ext, plain, &mut replace)? {
        Ok(path) => path,
        Err(error) => return Ok(Applied::Retry { error }),
    };
    let binding = ReadyBinding {
        slot: item.slot.clone(),
        path: path.path.clone(),
        title_key: path.title_key,
        release_id: item.release_id.clone(),
        nzb_sha256: sha.to_string(),
        member_index: index as u32,
        size: member.size,
        mtime: mtime_of(item),
        binding_rev: item.binding_rev,
    };
    let nzb = opened.as_ref().map(|(layout, blob, name)| ReadyNzb {
        sha256: sha,
        nzb_blob: blob,
        layout,
        release_name: name,
    });
    match catalog.ready_bind_replacing(&binding, nzb, &replace) {
        Ok(()) => Ok(Applied::Bound {
            path: path.path,
            opened: opened.is_some(),
        }),
        Err(CatalogError::AlreadyExists(path) | CatalogError::NotADirectory(path)) => {
            let error = format!("another slot owns {path:?}");
            Ok(if conflict_retries {
                Applied::Retry { error }
            } else {
                Applied::Failed {
                    error,
                    reported: false,
                }
            })
        }
        Err(error) => Err(error.into()),
    }
}

/// One slot per title (WI-5816): where several releases of one title are
/// bound (the duplicate `[tmdb-…]`/`[tt…]` folders an older syncer left),
/// keep the best-ranked one, move it to the title's path and unbind the
/// rest, in one transaction per title. Every bound release has opened, so
/// only the rank decides. Returns how many bindings went.
pub fn collapse_duplicate_titles(catalog: &Catalog, rank: &RankConfig) -> Result<usize, SyncError> {
    let mut titles: BTreeMap<TitleSlot, Vec<ReadyItem>> = BTreeMap::new();
    for candidate in catalog.ready_candidates()? {
        if catalog.ready_slot(&candidate.slot)?.is_none() {
            continue;
        }
        let key = (candidate.title_key.clone(), candidate.episode.clone());
        if let Some(item) = candidate_item(&candidate.item_json, &key) {
            titles.entry(key).or_default().push(item);
        }
    }
    let mut collapsed = 0;
    for ((title, episode), mut items) in titles {
        if items.len() < 2 {
            continue;
        }
        let bound: Vec<String> = items.iter().map(|item| item.slot.clone()).collect();
        rank.sort(&mut items);
        let best = &items[0];
        let sha = best.nzb_sha256.trim().to_ascii_lowercase();
        let Some((layout, _)) = catalog.ready_nzb_layout(&sha)? else {
            continue;
        };
        match publish(catalog, best, &sha, &layout, None, &bound, true)? {
            Applied::Bound { path, .. } => {
                log::info!(
                    "nzbvfs-ready: title={title} episode={episode:?}: kept slot={} at {path:?}, unbound {} duplicate(s)",
                    best.slot,
                    bound.len() - 1
                );
                collapsed += bound.len() - 1;
            }
            other => log::warn!("nzbvfs-ready: title={title}: collapse failed: {other:?}"),
        }
    }
    if collapsed > 0 {
        catalog.ready_collect_nzbs()?;
    }
    Ok(collapsed)
}

/// Whether a directory name ends in ` (YYYY)`.
fn has_year_suffix(dir: &str) -> bool {
    let bytes = dir.as_bytes();
    bytes.len() >= 7
        && bytes[bytes.len() - 1] == b')'
        && bytes[bytes.len() - 6] == b'('
        && bytes[bytes.len() - 5..bytes.len() - 1]
            .iter()
            .all(u8::is_ascii_digit)
        && bytes[bytes.len() - 7] == b' '
}

/// Whether `tag` (what sits inside the brackets after a folder name) is one an
/// older syncer added to tell titles apart: `movie title ...` (its key, for a
/// title with no id), `tmdb-N`, or an imdb id.
fn is_disambiguator_tag(tag: &str) -> bool {
    tag.starts_with("movie title ")
        || tag
            .strip_prefix("tmdb-")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        || tag
            .strip_prefix("tt")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Clean-up of the duplicate folders an older syncer published
/// (GH-169): a release with no external id whose plain folder another title
/// held got a sibling `Title (YYYY) [movie title title year]`. Where the
/// plain folder is still bound, the sibling is the same title twice, so its
/// bindings go and the title keeps the folder Plex already knows. Each one is
/// logged. Movies only: a movie folder name carries the year, so a name match
/// is the same film; two shows can share a name, and a show is never unbound
/// on that. Nothing else is renamed or removed. It runs at every start and
/// finds nothing once the duplicates are gone. Returns how many bindings went.
pub fn retire_duplicate_folders(catalog: &Catalog) -> Result<usize, SyncError> {
    let bindings = catalog.ready_slots()?;
    let top_of = |path: &str| -> Option<String> {
        let mut parts = path.trim_start_matches('/').splitn(3, '/');
        let (root, dir) = (parts.next()?, parts.next()?);
        parts.next()?;
        Some(format!("/{root}/{dir}"))
    };
    let mut held: BTreeMap<String, String> = BTreeMap::new();
    for binding in &bindings {
        if let Some(top) = top_of(&binding.path)
            && top.starts_with("/Movies/")
            && !is_fallback_key(&binding.title_key)
        {
            held.entry(top.to_lowercase())
                .or_insert(binding.title_key.clone());
        }
    }
    let mut retired = 0;
    for binding in &bindings {
        if !binding.title_key.starts_with("movie:title:") {
            continue;
        }
        let Some(top) = top_of(&binding.path) else {
            continue;
        };
        // The sibling is `<plain> [<tag>]`; its plain folder is the name before
        // the tag.
        let Some((plain, tag)) = top.rsplit_once(" [") else {
            continue;
        };
        if !tag.strip_suffix(']').is_some_and(is_disambiguator_tag) || !has_year_suffix(plain) {
            continue;
        }
        let Some(owner) = held.get(&plain.to_lowercase()) else {
            continue;
        };
        if catalog.ready_unbind(&binding.slot)? {
            retired += 1;
            log::info!(
                "nzbvfs-ready: retired duplicate folder {top:?} (slot={}, {}): {plain:?} already serves {owner}",
                binding.slot,
                binding.title_key
            );
        }
    }
    if retired > 0 {
        catalog.ready_collect_nzbs()?;
        log::info!("nzbvfs-ready: retired {retired} duplicate-folder binding(s)");
    }
    Ok(retired)
}

impl<S: ByteSource> ReadySync<S> {
    pub fn new(
        catalog: Catalog,
        engine: Arc<Engine<S>>,
        api: Arc<dyn ReadyApi>,
        config: SyncConfig,
    ) -> Self {
        let sync = ReadySync {
            catalog,
            engine,
            api,
            config,
            pages: Mutex::new(PageCache::new()),
            refresh: None,
        };
        if let Err(error) = sync.prune_bad_names() {
            log::warn!("ready: pruning obfuscated rows failed: {error}");
        }
        if sync.config.one_slot_per_title
            && let Err(error) = sync.prepare_titles()
        {
            log::warn!("ready: preparing one slot per title failed: {error}");
        }
        sync
    }

    /// Queue folders for a Plex refresh when they change (gh-168).
    pub fn with_refresh(mut self, queue: Arc<crate::plex_refresh::RefreshQueue>) -> Self {
        self.refresh = Some(queue);
        self
    }

    /// Queue the folders of these slots' current paths (before they change).
    fn refresh_slots(&self, slots: &[String]) {
        if let Some(queue) = &self.refresh {
            for slot in slots {
                if let Ok(Some(row)) = self.catalog.ready_slot(slot) {
                    queue.queue(&row.path);
                }
            }
        }
    }

    /// Delete, in place, every bound slot whose title fails
    /// [`is_obfuscated_or_bad_name`] (see [`prune_bad_names`]).
    pub fn prune_bad_names(&self) -> Result<usize, SyncError> {
        prune_bad_names(&self.catalog)
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    async fn call<T, F>(&self, work: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&dyn ReadyApi) -> Result<T, ApiError> + Send + 'static,
    {
        let api = self.api.clone();
        tokio::task::spawn_blocking(move || work(api.as_ref()))
            .await
            .unwrap_or_else(|error| Err(ApiError::transient(format!("api task: {error}"))))
    }

    /// Run sync passes forever, `interval` apart.
    pub async fn run(self: Arc<Self>, interval: Duration) {
        loop {
            match self.sync_once().await {
                Ok(report) => {
                    if report.full
                        || report.bound + report.unbound + report.failed + report.retry > 0
                    {
                        log::info!(
                            "nzbvfs-ready: sync full={} bound={} opened={} unchanged={} unbound={} failed={} retry={} seq={}",
                            report.full,
                            report.bound,
                            report.opened,
                            report.unchanged,
                            report.unbound,
                            report.failed,
                            report.retry,
                            report.seq
                        );
                    }
                }
                Err(error) => log::warn!("nzbvfs-ready: sync failed: {error}"),
            }
            tokio::time::sleep(interval).await;
        }
    }

    /// One pass: a full sync before the first one has completed or after a
    /// `410`, a delta sync otherwise; then due retries.
    pub async fn sync_once(&self) -> Result<SyncReport, SyncError> {
        let mut report = match self.catalog.ready_seq()? {
            None => self.full_sync().await?,
            Some(seq) => match self.delta_sync(seq).await? {
                Some(report) => report,
                None => {
                    log::info!("nzbvfs-ready: seq {seq} is older than nzbvault keeps; full resync");
                    self.full_sync().await?
                }
            },
        };
        self.retry_due(&mut report).await?;
        Ok(report)
    }

    /// Page `/ready`, bind everything it lists, unbind what it no longer
    /// lists, store the sequence read before the first page.
    pub async fn full_sync(&self) -> Result<SyncReport, SyncError> {
        let mut report = SyncReport {
            full: true,
            ..SyncReport::default()
        };
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut cursor = String::new();
        let mut first_seq = None;
        let limit = self.config.page_limit;
        loop {
            let cached = self
                .pages
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&cursor)
                .cloned();
            let page_cursor = cursor.clone();
            let etag = cached.as_ref().map(|page| page.etag.clone());
            let outcome = self
                .call(move |api| api.list(&page_cursor, limit, etag.as_deref()))
                .await?;
            let (items, next, seq, slots) = match outcome {
                ListOutcome::NotModified { seq } => {
                    // The page is as it was: its slots, and the bindings
                    // applied from it, stand. Nothing to re-apply.
                    let page = cached.unwrap_or_default();
                    (Vec::new(), page.next, seq, page.slots)
                }
                ListOutcome::Page { page, etag, seq } => {
                    let slots: Vec<String> = page.items.iter().map(|i| i.slot.clone()).collect();
                    if let Some(etag) = etag {
                        self.pages
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(
                                cursor.clone(),
                                CachedPage {
                                    etag,
                                    slots: slots.clone(),
                                    next: page.next_cursor.clone(),
                                },
                            );
                    }
                    (page.items, page.next_cursor, seq, slots)
                }
            };
            first_seq.get_or_insert(seq);
            seen.extend(slots);
            if self.config.one_slot_per_title {
                self.apply_titles(items, Vec::new(), &mut report).await?;
            } else {
                for applied in self.apply_all(items).await {
                    report.count(&applied?);
                }
            }
            if next.is_empty() {
                break;
            }
            cursor = next;
        }

        if self.config.one_slot_per_title {
            // Whatever the source no longer lists leaves its title, which
            // fails over to a standby.
            let mut removed: BTreeSet<String> = BTreeSet::new();
            for candidate in self.catalog.ready_candidates()? {
                if !seen.contains(&candidate.slot) {
                    removed.insert(candidate.slot);
                }
            }
            for binding in self.catalog.ready_slots()? {
                if !seen.contains(&binding.slot) {
                    removed.insert(binding.slot);
                }
            }
            self.apply_titles(Vec::new(), removed.into_iter().collect(), &mut report)
                .await?;
        }
        for binding in self.catalog.ready_slots()? {
            if !seen.contains(&binding.slot) && self.catalog.ready_unbind(&binding.slot)? {
                report.unbound += 1;
            }
        }
        for failure in self.catalog.ready_failures()? {
            if !seen.contains(&failure.slot) {
                self.catalog.ready_forget_failure(&failure.slot)?;
            }
        }
        self.catalog.ready_collect_nzbs()?;
        let seq = first_seq.unwrap_or(0);
        self.catalog.set_ready_seq(seq, now_secs())?;
        report.seq = seq;
        Ok(report)
    }

    /// Follow `/ready/changes` from `since`. `None` when nzbvault answers
    /// `410` and a full sync is needed.
    pub async fn delta_sync(&self, since: i64) -> Result<Option<SyncReport>, SyncError> {
        let mut report = SyncReport {
            seq: since,
            ..SyncReport::default()
        };
        let limit = self.config.page_limit;
        let mut seq = since;
        loop {
            let outcome = self.call(move |api| api.changes(seq, limit)).await?;
            let page = match outcome {
                ChangesOutcome::Gone => {
                    self.catalog.clear_ready_seq()?;
                    return Ok(None);
                }
                ChangesOutcome::Changes(page) => page,
            };
            // Within a page only the newest change per slot matters: a bind's
            // item is the slot's binding now, not at the event.
            let mut last: BTreeMap<String, ReadyChange> = BTreeMap::new();
            for change in page.changes {
                last.insert(change.slot.clone(), change);
            }
            let mut binds = Vec::new();
            let mut removed = Vec::new();
            for (slot, change) in last {
                match (change.action.as_str(), change.item) {
                    ("bind", Some(item)) => binds.push(item),
                    // An unbind, or a bind whose slot is unbound again.
                    _ => removed.push(slot),
                }
            }
            if self.config.one_slot_per_title {
                self.apply_titles(binds, removed, &mut report).await?;
            } else {
                for slot in removed {
                    if self.catalog.ready_unbind(&slot)? {
                        report.unbound += 1;
                    }
                    self.catalog.ready_forget_failure(&slot)?;
                }
                for applied in self.apply_all(binds).await {
                    report.count(&applied?);
                }
            }
            self.catalog.ready_collect_nzbs()?;
            if page.next_seq > seq {
                seq = page.next_seq;
                self.catalog.set_ready_seq(seq, now_secs())?;
            }
            report.seq = seq;
            if !page.has_more {
                break;
            }
        }
        Ok(Some(report))
    }

    /// Retry transient failures whose wait is over.
    async fn retry_due(&self, report: &mut SyncReport) -> Result<(), SyncError> {
        let due = now_secs() - self.config.retry_after.as_secs() as i64;
        let items: Vec<ReadyItem> = self
            .catalog
            .ready_failures()?
            .into_iter()
            .filter(|failure| failure.retry && failure.failed_at <= due)
            .filter_map(|failure| serde_json::from_str(failure.item_json.as_deref()?).ok())
            .collect();
        if self.config.one_slot_per_title {
            if !items.is_empty() {
                self.apply_titles(items, Vec::new(), report).await?;
            }
        } else {
            for applied in self.apply_all(items).await {
                report.count(&applied?);
            }
        }
        self.catalog.ready_collect_nzbs()?;
        Ok(())
    }

    /// Open the NZBs concurrently, then bind in slot order. Binding decides
    /// which of two same-named titles gets the plain directory (the other
    /// gets ` [tmdb-N]`), so it runs sequentially in a stable order: the
    /// result must not depend on which NNTP open finishes first. Items are
    /// opened and bound a chunk of `open_concurrency` at a time, so a page
    /// of opened NZBs is never held at once (WI-6419).
    async fn apply_all(&self, mut items: Vec<ReadyItem>) -> Vec<Result<Applied, SyncError>> {
        items.sort_by(|a, b| a.slot.cmp(&b.slot));
        let concurrency = self.config.open_concurrency.max(1);
        let mut results = Vec::with_capacity(items.len());
        for chunk in items.chunks(concurrency) {
            // Owned items: a stream over `&ReadyItem` makes this future fail
            // `tokio::spawn`'s higher-ranked `Send` check (the `nzbvfs`
            // binary did not build).
            // `buffer_unordered` so a slow NZB open does not head-of-line
            // block the other concurrency slots. Carry the index with each
            // item so results can be re-sorted into `apply_with` order.
            let mut indexed: Vec<(usize, Option<PreOpened>)> =
                stream::iter(chunk.iter().cloned().enumerate())
                    .map(|(index, item)| async move { (index, self.pre_open(&item).await) })
                    .buffer_unordered(concurrency)
                    .collect()
                    .await;
            indexed.sort_by_key(|(index, _)| *index);
            for ((_, opened), item) in indexed.into_iter().zip(chunk) {
                results.push(self.apply_with(item, opened).await);
            }
        }
        results
    }

    /// The concurrent part of a bind: fetch and open the NZB when the item
    /// needs it. `None` leaves everything to `apply_with`.
    async fn pre_open(&self, item: &ReadyItem) -> Option<PreOpened> {
        if self.skip(item).ok()? {
            return None;
        }
        if slot_path(item, &ready_ext(&item.container), false).is_err() {
            return None;
        }
        let sha = item.nzb_sha256.trim().to_ascii_lowercase();
        if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        if self.catalog.ready_nzb_layout(&sha).ok()?.is_some() {
            return None;
        }
        Some(self.open(item, &sha).await)
    }

    /// Whether the item is already bound, or failed for good, as it stands.
    fn skip(&self, item: &ReadyItem) -> Result<bool, SyncError> {
        if let Some(bound) = self.catalog.ready_slot(&item.slot)?
            && bound.nzb_sha256 == item.nzb_sha256
            && bound.binding_rev == item.binding_rev
        {
            return Ok(true);
        }
        if let Some(failure) = self.catalog.ready_failure(&item.slot)?
            && !failure.retry
            && failure.nzb_sha256 == item.nzb_sha256
            && failure.binding_rev == item.binding_rev
        {
            return Ok(true);
        }
        Ok(false)
    }

    /// Bind one item, recording a failure so it is not re-opened (or, when
    /// transient, so it is retried).
    pub async fn apply(&self, item: &ReadyItem) -> Result<Applied, SyncError> {
        self.apply_with(item, None).await
    }

    async fn apply_with(
        &self,
        item: &ReadyItem,
        opened: Option<PreOpened>,
    ) -> Result<Applied, SyncError> {
        if self.skip(item)? {
            return Ok(Applied::Unchanged);
        }
        let applied = self.bind(item, opened, &[]).await?;
        if matches!(applied, Applied::Failed { .. }) {
            // The slot shows nothing rather than a binding nzbvault has moved
            // away from. A transient failure keeps the old binding serving
            // until the new one opens.
            self.catalog.ready_unbind(&item.slot)?;
        }
        self.record(item, &applied)?;
        Ok(applied)
    }

    /// Open (unless stored) and publish one item. `replace` are the slots
    /// this bind takes the title's place from (one slot per title).
    async fn bind(
        &self,
        item: &ReadyItem,
        pre: Option<PreOpened>,
        replace: &[String],
    ) -> Result<Applied, SyncError> {
        let sha = item.nzb_sha256.trim().to_ascii_lowercase();
        if sha.len() != 64 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(Applied::Failed {
                error: format!("bad nzb_sha256 {:?}", item.nzb_sha256),
                reported: false,
            });
        }
        if let Err(error) = slot_path(item, &ready_ext(&item.container), false) {
            return Ok(Applied::Failed {
                error,
                reported: false,
            });
        }
        // An NZB already stored (another slot, or before a restart) needs no
        // NNTP; anything else is fetched, opened and checked.
        let (layout, opened) = match self.catalog.ready_nzb_layout(&sha)? {
            Some((layout, _)) => (layout, None),
            None => match match pre {
                Some(pre) => pre,
                None => self.open(item, &sha).await,
            } {
                Ok((layout, blob, name)) => (layout.clone(), Some((layout, blob, name))),
                Err(applied) => return Ok(applied),
            },
        };
        publish(
            &self.catalog,
            item,
            &sha,
            &layout,
            opened,
            replace,
            self.config.one_slot_per_title,
        )
    }

    /// Log an outcome and remember a failure (a transient one with its item,
    /// for a retry).
    fn record(&self, item: &ReadyItem, applied: &Applied) -> Result<(), SyncError> {
        match applied {
            Applied::Failed { error, .. } | Applied::Retry { error } => {
                let retry = matches!(applied, Applied::Retry { .. });
                log::warn!(
                    "nzbvfs-ready: slot={} release={} sha={} {}: {error}",
                    item.slot,
                    item.release_id,
                    item.nzb_sha256,
                    if retry {
                        "retry later"
                    } else {
                        "not published"
                    }
                );
                self.catalog.ready_record_failure(&ReadyFailure {
                    slot: item.slot.clone(),
                    nzb_sha256: item.nzb_sha256.clone(),
                    binding_rev: item.binding_rev,
                    error: error.clone(),
                    failed_at: now_secs(),
                    retry,
                    item_json: retry.then(|| serde_json::to_string(item).unwrap_or_default()),
                })?;
            }
            Applied::Bound { path, opened } => {
                log::info!(
                    "nzbvfs-ready: slot={} bound path={path:?} sha={} rev={} opened={opened}",
                    item.slot,
                    item.nzb_sha256,
                    item.binding_rev
                );
                if let Some(queue) = &self.refresh {
                    queue.queue(path);
                }
            }
            Applied::Unchanged => {}
        }
        Ok(())
    }

    /// Whether a final failure is remembered for this item as it stands.
    fn failed_for_good(&self, item: &ReadyItem) -> Result<bool, SyncError> {
        Ok(self.catalog.ready_failure(&item.slot)?.is_some_and(|f| {
            !f.retry && f.nzb_sha256 == item.nzb_sha256 && f.binding_rev == item.binding_rev
        }))
    }

    /// One slot per title: store `binds` as candidates of their titles,
    /// forget `removed`, then elect every title either touched.
    async fn apply_titles(
        &self,
        binds: Vec<ReadyItem>,
        removed: Vec<String>,
        report: &mut SyncReport,
    ) -> Result<(), SyncError> {
        let mut links = id_links(&self.catalog)?;
        let mut dirty: BTreeSet<TitleSlot> = BTreeSet::new();
        let mut gone: BTreeMap<TitleSlot, Vec<String>> = BTreeMap::new();
        for slot in removed {
            match self.catalog.ready_remove_candidate(&slot)? {
                Some(candidate) => {
                    let key = (candidate.title_key, candidate.episode);
                    gone.entry(key.clone()).or_default().push(slot.clone());
                    dirty.insert(key);
                }
                // Bound before titles were tracked: nothing stands by for it.
                None => {
                    self.refresh_slots(std::slice::from_ref(&slot));
                    if self.catalog.ready_unbind(&slot)? {
                        report.unbound += 1;
                    }
                }
            }
            self.catalog.ready_forget_failure(&slot)?;
        }
        for item in binds {
            for (media, alias, canonical) in links_of(&item, &links) {
                if self.catalog.ready_link_id(&media, &alias, &canonical)? {
                    let from = format!("{media}:{alias}");
                    let to = format!("{media}:{canonical}");
                    log::info!(
                        "nzbvfs-ready: learned id link {from} -> {to} (from slot={})",
                        item.slot
                    );
                    for episode in self.catalog.ready_rekey_candidates(&from, &to)? {
                        dirty.insert((to.clone(), episode));
                    }
                    // Its bindings follow, so the title still owns its folder.
                    self.catalog.ready_rekey_bindings(&from, &to)?;
                    links.insert((media, alias), canonical);
                }
            }
            let key = (title_slot_key(&item, &links), episode_tag(&item));
            // A binding under an older key of this same title (an older
            // syncer's `tv:tmdb:N` for a show now keyed by tvdb): move the
            // title's bindings to the new key before electing, or the
            // siblings left under the old key would push each episode into a
            // second, disambiguated folder.
            if let Some(row) = self.catalog.ready_slot(&item.slot)?
                && row.title_key != key.0
                && names_title(&item, &row.title_key)
            {
                let moved = self.catalog.ready_rekey_bindings(&row.title_key, &key.0)?;
                log::info!(
                    "nzbvfs-ready: title {} is now keyed {} ({moved} binding(s) moved)",
                    row.title_key,
                    key.0
                );
            }
            if let Some(old) = self.catalog.ready_candidate(&item.slot)? {
                let old = (old.title_key, old.episode);
                if old != key {
                    // Re-identified: its old title elects without it.
                    dirty.insert(old);
                }
            }
            let item_json =
                serde_json::to_string(&item).map_err(|error| SyncError::Task(error.to_string()))?;
            self.catalog.ready_put_candidate(&ReadyCandidate {
                slot: item.slot.clone(),
                title_key: key.0.clone(),
                episode: key.1.clone(),
                item_json,
                updated_at: now_secs(),
            })?;
            dirty.insert(key);
        }

        let mut plans = Vec::with_capacity(dirty.len());
        for key in dirty {
            let slots = gone.get(&key).cloned().unwrap_or_default();
            plans.push(self.plan(key, slots)?);
        }
        // Titles are opened and elected a chunk of `open_concurrency` at a
        // time, so a page of opened NZBs is never held at once (WI-6419).
        // Within a chunk the first choices open concurrently; the elections
        // run in title order, so which title gets a contested plain directory
        // does not depend on which open finishes first.
        let concurrency = self.config.open_concurrency.max(1);
        let mut opened: HashMap<String, PreOpened> = HashMap::new();
        // An election can merge a title into another (an id-less show into
        // the id key that holds its folder), moving candidates that a later
        // plan of this pass still lists under the old key. Such a plan is not
        // run on its stale view: its titles are planned again, under the
        // keys they hold now, in a following round.
        for round in 0..4 {
            let mut again: BTreeSet<TitleSlot> = BTreeSet::new();
            let mut queue = plans.into_iter();
            loop {
                let chunk: Vec<TitlePlan> = queue.by_ref().take(concurrency).collect();
                if chunk.is_empty() {
                    break;
                }
                if round == 0 {
                    let firsts: Vec<ReadyItem> = chunk
                        .iter()
                        .filter_map(|plan| plan.first_to_open().cloned())
                        .collect();
                    let pre: Vec<(String, Option<PreOpened>)> = stream::iter(firsts)
                        .map(|item| async move {
                            let pre = self.pre_open(&item).await;
                            (item.slot, pre)
                        })
                        .buffer_unordered(concurrency)
                        .collect()
                        .await;
                    opened.extend(
                        pre.into_iter()
                            .filter_map(|(slot, pre)| pre.map(|pre| (slot, pre))),
                    );
                }
                for plan in chunk {
                    let moved = self.moved_candidates(&plan)?;
                    if moved.is_empty() {
                        self.elect(plan, &mut opened, report).await?;
                    } else {
                        again.insert(plan.key);
                        again.extend(moved);
                    }
                }
            }
            if again.is_empty() {
                break;
            }
            plans = Vec::with_capacity(again.len());
            for key in again {
                let slots = gone.get(&key).cloned().unwrap_or_default();
                plans.push(self.plan(key, slots)?);
            }
        }
        Ok(())
    }

    /// The keys that a plan's candidates are filed under now, when some are
    /// no longer under the plan's own key.
    fn moved_candidates(&self, plan: &TitlePlan) -> Result<Vec<TitleSlot>, SyncError> {
        let mut moved = Vec::new();
        for item in &plan.ranked {
            if let Some(candidate) = self.catalog.ready_candidate(&item.slot)? {
                let now = (candidate.title_key, candidate.episode);
                if now != plan.key {
                    moved.push(now);
                }
            }
        }
        Ok(moved)
    }

    /// A title's ranked candidates (final failures left out) and what is
    /// bound for it now.
    fn plan(&self, key: TitleSlot, gone: Vec<String>) -> Result<TitlePlan, SyncError> {
        let mut ranked = Vec::new();
        let mut bound = Vec::new();
        for candidate in self.catalog.ready_title_candidates(&key.0, &key.1)? {
            if self.catalog.ready_slot(&candidate.slot)?.is_some() {
                bound.push(candidate.slot.clone());
            }
            let Some(item) = candidate_item(&candidate.item_json, &key) else {
                log::warn!("nzbvfs-ready: slot={} unreadable candidate", candidate.slot);
                continue;
            };
            if !self.failed_for_good(&item)? {
                ranked.push(item);
            }
        }
        for slot in gone {
            if !bound.contains(&slot) && self.catalog.ready_slot(&slot)?.is_some() {
                bound.push(slot);
            }
        }
        self.config.rank.sort(&mut ranked);
        fill_years(&mut ranked);
        let current = ranked
            .iter()
            .find(|item| bound.contains(&item.slot))
            .map(|item| item.slot.clone());
        Ok(TitlePlan {
            key,
            ranked,
            bound,
            current,
        })
    }

    /// Bind the best candidate that opens at the title's path, replacing
    /// whatever was bound for it: an upgrade when a better release opens, a
    /// failover when the bound one is gone, a collapse when several were
    /// bound. With nothing better, the current binding stays.
    async fn elect(
        &self,
        plan: TitlePlan,
        opened: &mut HashMap<String, PreOpened>,
        report: &mut SyncReport,
    ) -> Result<(), SyncError> {
        let TitlePlan {
            key,
            ranked,
            bound,
            current,
        } = plan;
        for item in &ranked {
            let is_current = current.as_deref() == Some(item.slot.as_str());
            if is_current
                && bound.len() == 1
                && let Some(row) = self.catalog.ready_slot(&item.slot)?
                && row.nzb_sha256 == item.nzb_sha256
                && row.binding_rev == item.binding_rev
                && row.title_key == key.0
            {
                report.count(&Applied::Unchanged);
                return Ok(());
            }
            let pre = opened.remove(&item.slot);
            self.refresh_slots(&bound);
            let applied = self.bind(item, pre, &bound).await?;
            self.record(item, &applied)?;
            report.count(&applied);
            match applied {
                Applied::Bound { .. } => {
                    let replaced = bound.iter().filter(|slot| **slot != item.slot).count();
                    if replaced > 0 {
                        log::info!(
                            "nzbvfs-ready: title={} episode={:?} now served by slot={} ({replaced} replaced)",
                            key.0,
                            key.1,
                            item.slot
                        );
                    }
                    report.unbound += replaced;
                    return Ok(());
                }
                // The current binding keeps serving through a transient fault.
                Applied::Retry { .. } if is_current => return Ok(()),
                _ => {}
            }
        }
        // No candidate opens: nothing is served for the title.
        self.refresh_slots(&bound);
        for slot in &bound {
            if self.catalog.ready_unbind(slot)? {
                report.unbound += 1;
            }
        }
        Ok(())
    }

    /// One slot per title, at startup: an older catalogue with bindings but no
    /// candidates replays the feed from the start (bindings stay; stored NZBs
    /// need no NNTP), so every title is ranked; duplicate bindings of one
    /// title collapse into one.
    fn prepare_titles(&self) -> Result<(), SyncError> {
        retire_duplicate_folders(&self.catalog)?;
        if self.catalog.ready_candidates()?.is_empty() {
            if !self.catalog.ready_slots()?.is_empty()
                && matches!(self.catalog.ready_seq()?, Some(seq) if seq > 0)
            {
                log::info!(
                    "nzbvfs-ready: one slot per title: replaying the feed to rank the existing bindings"
                );
                self.catalog.set_ready_seq(0, now_secs())?;
            }
            return Ok(());
        }
        collapse_duplicate_titles(&self.catalog, &self.config.rank)?;
        Ok(())
    }

    /// Fetch, verify, open and check one NZB. `Err` is the outcome to report.
    async fn open(
        &self,
        item: &ReadyItem,
        sha: &str,
    ) -> Result<(Layout, Vec<u8>, String), Applied> {
        let release_id = item.release_id.clone();
        let fetch_sha = sha.to_string();
        let bytes = match self
            .call(move |api| api.fetch_nzb(&release_id, &fetch_sha))
            .await
        {
            Ok(bytes) => bytes,
            Err(error) if error.transient => {
                return Err(Applied::Retry {
                    error: format!("fetching the NZB: {error}"),
                });
            }
            Err(error) => {
                return Err(Applied::Failed {
                    error: format!("fetching the NZB: {error}"),
                    reported: false,
                });
            }
        };
        let got = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        if got != sha {
            return Err(Applied::Failed {
                error: format!("NZB bytes hash to {got}, not {sha}"),
                reported: false,
            });
        }
        let name = release_name(item);
        let nzb = match Nzb::parse_bytes(&bytes) {
            Ok(nzb) => nzb,
            Err(error) => {
                return Err(self
                    .unrecoverable(
                        item,
                        sha,
                        FeedbackKind::Layout,
                        None,
                        format!("NZB is unusable: {error}"),
                    )
                    .await);
            }
        };
        // The engine's open future is not `Send` (archive readers hold a task
        // context), so it runs on a blocking thread as the SAB intake's does.
        let engine = self.engine.clone();
        let release_id = ready_release_id(sha);
        let open_name = name.clone();
        let concurrency = self.config.intake_concurrency.max(1);
        let check_intake = self.config.check_intake;
        let handle = tokio::runtime::Handle::current();
        let opened = tokio::task::spawn_blocking(move || {
            handle.block_on(with_class(FetchClass::Intake, async move {
                if check_intake {
                    open_and_check(engine, release_id, open_name, nzb, concurrency).await
                } else {
                    open_for_ready(engine, release_id, open_name, nzb).await
                }
            }))
        })
        .await
        .unwrap_or_else(|error| Err(OpenFailure::Transient(format!("open task: {error}"))));
        match opened {
            Ok(release) => Ok((release.layout().clone(), bytes, name)),
            Err(OpenFailure::Transient(error)) => Err(Applied::Retry { error }),
            Err(failure) => {
                let kind = match &failure {
                    OpenFailure::Transient(_) => unreachable!("transient handled above"),
                    OpenFailure::Incomplete(_) => FeedbackKind::MissingArticles,
                    OpenFailure::Open(
                        OpenError::InvalidLayout { .. } | OpenError::SizeMismatch { .. },
                    ) => FeedbackKind::Layout,
                    OpenFailure::Open(OpenError::Unsupported { .. } | OpenError::Nzb { .. }) => {
                        FeedbackKind::Layout
                    }
                    OpenFailure::Open(OpenError::Article(_)) => FeedbackKind::ReadError,
                };
                Err(self
                    .unrecoverable(item, sha, kind, None, failure.to_string())
                    .await)
            }
        }
    }

    /// Report an unrecoverable binding to nzbvault and return the outcome.
    async fn unrecoverable(
        &self,
        item: &ReadyItem,
        sha: &str,
        kind: FeedbackKind,
        offset: Option<u64>,
        error: String,
    ) -> Applied {
        let feedback = Feedback {
            release_id: item.release_id.clone(),
            nzb_sha256: sha.to_string(),
            reason: "health".into(),
            kind,
            advertised_size: 0,
            actual_size: 0,
            planner: PLANNER.into(),
            detail: error.clone(),
            offset,
        };
        let reported = match self.call(move |api| api.feedback(&feedback)).await {
            Ok(()) => true,
            Err(report_error) => {
                log::warn!(
                    "nzbvfs-ready: slot={} release={} feedback failed: {report_error}",
                    item.slot,
                    item.release_id
                );
                false
            }
        };
        Applied::Failed { error, reported }
    }
}

/// Why [`open_and_check`] did not give a release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OpenFailure {
    /// The provider did not answer in time: asking again may work.
    Transient(String),
    /// The engine refused the release.
    Open(OpenError),
    /// Articles are missing that the PAR2 set cannot rebuild (the intake
    /// completeness verdict).
    Incomplete(String),
}

impl std::fmt::Display for OpenFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenFailure::Transient(error) | OpenFailure::Incomplete(error) => f.write_str(error),
            OpenFailure::Open(error) => write!(f, "open: {error}"),
        }
    }
}

/// `Engine::open_named` and the intake completeness check (the SAB intake's
/// two steps), after naming an obfuscated posting's files from its PAR2.
/// The ready intake and `nzbvfs probe` both open through here, so the layout
/// a probe reports is the one the ready tree serves. Only
/// [`OpenFailure::Transient`] is worth retrying.
///
/// The engine's open future is not `Send`: run this on a blocking thread
/// (`Handle::block_on`) when the caller needs a `Send` future.
pub async fn open_and_check<S: ByteSource>(
    engine: Arc<Engine<S>>,
    release_id: String,
    name: String,
    nzb: Nzb,
    concurrency: usize,
) -> Result<Arc<Release<S>>, OpenFailure> {
    let release = open_with(engine.clone(), release_id, name, nzb, true).await?;
    let report = completeness::check_intake_for(
        engine.source().as_ref(),
        release.layout(),
        concurrency,
        None,
        &engine.stream_settings(),
    )
    .await;
    match report.verdict {
        Verdict::Unrecoverable { message } => Err(OpenFailure::Incomplete(message)),
        _ => Ok(release),
    }
}

/// The ready open: deobfuscation and `Engine::open_named_without_parity`,
/// with no completeness STAT pass and no PAR2 recovery discovery. Ready NZBs
/// were already verified available by nzbvault, and unreadable ones are
/// reported through `/ready/feedback` rather than repaired inline. Only
/// [`OpenFailure::Transient`] is worth retrying; the future is not `Send`.
pub async fn open_for_ready<S: ByteSource>(
    engine: Arc<Engine<S>>,
    release_id: String,
    name: String,
    nzb: Nzb,
) -> Result<Arc<Release<S>>, OpenFailure> {
    open_with(engine, release_id, name, nzb, false).await
}

async fn open_with<S: ByteSource>(
    engine: Arc<Engine<S>>,
    release_id: String,
    name: String,
    mut nzb: Nzb,
    with_parity: bool,
) -> Result<Arc<Release<S>>, OpenFailure> {
    match crate::deobfuscate::deobfuscate(engine.source().as_ref(), &mut nzb).await {
        Ok(_) => {}
        Err(error) if error.is_transient() => {
            return Err(OpenFailure::Transient(format!("deobfuscate: {error}")));
        }
        // A missing PAR2 or head article: the open below gives the verdict.
        Err(error) => log::warn!("nzbvfs-ready: {name}: deobfuscation skipped: {error}"),
    }
    let opened = if with_parity {
        engine.open_named(&release_id, &name, &nzb).await
    } else {
        engine
            .open_named_without_parity(&release_id, &name, &nzb)
            .await
    };
    match opened {
        Ok(release) => Ok(release),
        Err(OpenError::Article(error)) if error.is_transient() => {
            Err(OpenFailure::Transient(format!("open: {error}")))
        }
        Err(error) => Err(OpenFailure::Open(error)),
    }
}

/// The name the engine logs a slot's release under.
fn release_name(item: &ReadyItem) -> String {
    let inner = file_name(item.inner_name.trim());
    if !inner.is_empty() {
        return inner.to_string();
    }
    if item.media_type == "tv" {
        format!("{} S{:02}E{:02}", item.title, item.season, item.episode)
    } else if item.year > 0 {
        format!("{} ({})", item.title, item.year)
    } else {
        item.title.clone()
    }
}

/// An NZB fetched and opened ahead of its bind, or the outcome to report.
type PreOpened = Result<(Layout, Vec<u8>, String), Applied>;

#[cfg(test)]
mod tests {
    use super::*;
    use nzbvfs_engine::{Container, MemberLayout};

    fn assert_send<T: Send>(_: T) {}

    /// `nzbvfs` spawns `run` on tokio, so its future must stay `Send`
    /// (a borrowing closure over `buffered` once broke that).
    #[allow(dead_code)]
    fn run_future_is_send<S: ByteSource + Send + Sync + 'static>(sync: Arc<ReadySync<S>>) {
        assert_send(sync.run(Duration::from_secs(1)));
    }

    fn layout(members: &[(&str, u64)]) -> Layout {
        Layout {
            version: nzbvfs_engine::LAYOUT_VERSION,
            container: Container::Plain,
            members: members
                .iter()
                .map(|(name, size)| MemberLayout {
                    name: (*name).into(),
                    size: *size,
                    chunks: Vec::new(),
                })
                .collect(),
            volumes: Vec::new(),
            parity: None,
            crypt: None,
        }
    }

    fn bind(catalog: &Catalog, slot: &str, path: &str, sha: &str) {
        let mut l = layout(&[("inner.mkv", 10)]);
        l.members[0].chunks.push(nzbvfs_engine::Chunk {
            volume: 0,
            data_start: 0,
            len: 10,
            iv: None,
        });
        l.volumes.push(nzbvfs_engine::VolumeLayout {
            name: "inner.mkv".into(),
            length: 10,
            segments: vec![nzbvfs_engine::SegmentRef {
                message_id: "<f@nzbvfs.invalid>".into(),
                number: 1,
                encoded_bytes: 10,
            }],
        });
        let binding = ReadyBinding {
            slot: slot.into(),
            path: path.into(),
            title_key: "k".into(),
            release_id: ready_release_id(sha),
            nzb_sha256: sha.into(),
            member_index: 0,
            size: 10,
            mtime: 1,
            binding_rev: 1,
        };
        catalog
            .ready_bind(
                &binding,
                Some(ReadyNzb {
                    sha256: sha,
                    nzb_blob: b"<nzb/>",
                    layout: &l,
                    release_name: "inner.mkv",
                }),
            )
            .unwrap();
    }

    #[test]
    fn startup_prune_removes_bad_rows_and_keeps_good_ones() {
        let catalog = Catalog::open_in_memory().unwrap();
        bind(&catalog, "g1", "/Movies/Heat (1995)/Heat (1995).mkv", "aa");
        bind(&catalog, "g2", "/Movies/1917 (2019)/1917 (2019).mkv", "bb");
        bind(
            &catalog,
            "b1",
            "/Movies/Nbtrretetnbmbtevcvbcwermtnbrwcqnrmtrbcwe/Nbtrretetnbmbtevcvbcwermtnbrwcqnrmtrbcwe.mkv",
            "cc",
        );
        bind(
            &catalog,
            "b2",
            "/TV/BcccVczxvzxcrqrewRwerwrwetwtwetrwert/S/x.mkv",
            "dd",
        );

        assert_eq!(prune_bad_names(&catalog).unwrap(), 2);
        let mut slots: Vec<String> = catalog
            .ready_slots()
            .unwrap()
            .into_iter()
            .map(|b| b.slot)
            .collect();
        slots.sort();
        assert_eq!(slots, ["g1", "g2"]);
        assert!(catalog.ready_nzb_layout("cc").unwrap().is_none());
        assert!(catalog.ready_nzb_layout("aa").unwrap().is_some());
        assert_eq!(prune_bad_names(&catalog).unwrap(), 0);
    }

    fn candidate(catalog: &Catalog, slot: &str, name: &str, sha: &str) {
        let item = ReadyItem {
            slot: slot.into(),
            media_type: "movie".into(),
            title: "The Bourne Legacy".into(),
            year: 2012,
            tmdb_id: 49040,
            release_id: ready_release_id(sha),
            nzb_sha256: sha.into(),
            container: "mkv".into(),
            binding_rev: 1,
            release_name: name.into(),
            posted_name: name.into(),
            ..ReadyItem::default()
        };
        catalog
            .ready_put_candidate(&ReadyCandidate {
                slot: slot.into(),
                title_key: "movie:tmdb:49040".into(),
                episode: String::new(),
                item_json: serde_json::to_string(&item).unwrap(),
                updated_at: 1,
            })
            .unwrap();
    }

    #[test]
    fn duplicate_bindings_of_one_title_collapse_to_the_best() {
        let catalog = Catalog::open_in_memory().unwrap();
        // The old syncer: the NORDiC release took the plain folder, a better
        // English one a second, disambiguated folder; another title's one
        // binding is left alone.
        let plain = "/Movies/The Bourne Legacy (2012)/The Bourne Legacy (2012).mkv";
        bind(&catalog, "nordic", plain, "aa");
        bind(
            &catalog,
            "don",
            "/Movies/The Bourne Legacy (2012) [tmdb-49040]/The Bourne Legacy (2012) [tmdb-49040].mkv",
            "bb",
        );
        bind(
            &catalog,
            "heat",
            "/Movies/Heat (1995)/Heat (1995).mkv",
            "cc",
        );
        candidate(
            &catalog,
            "nordic",
            "The.Bourne.Legacy.2012.NORDiC.1080p.WEB.H264-NORD",
            "aa",
        );
        candidate(
            &catalog,
            "don",
            "The.Bourne.Legacy.2012.1080p.BluRay.x264-DON",
            "bb",
        );

        assert_eq!(
            collapse_duplicate_titles(&catalog, &RankConfig::default()).unwrap(),
            1
        );
        let slots = catalog.ready_slots().unwrap();
        let paths: Vec<(&str, &str)> = slots
            .iter()
            .map(|b| (b.slot.as_str(), b.path.as_str()))
            .collect();
        assert_eq!(
            paths,
            [
                ("don", plain),
                ("heat", "/Movies/Heat (1995)/Heat (1995).mkv")
            ]
        );
        assert_eq!(slots[0].title_key, "movie:tmdb:49040");
        // The loser's NZB is collected; nothing more to collapse.
        assert!(catalog.ready_nzb_layout("aa").unwrap().is_none());
        assert_eq!(
            collapse_duplicate_titles(&catalog, &RankConfig::default()).unwrap(),
            0
        );
    }

    fn item(inner: &str, size: i64) -> ReadyItem {
        ReadyItem {
            inner_name: inner.into(),
            size,
            ..Default::default()
        }
    }

    #[test]
    fn the_named_member_wins() {
        let l = layout(&[("sample.mkv", 10), ("Movie.2020.mkv", 500), ("x.nfo", 1)]);
        assert_eq!(choose_member(&l, &item("Movie.2020.mkv", 0)), Some(1));
        assert_eq!(choose_member(&l, &item("dir/MOVIE.2020.MKV", 0)), Some(1));
    }

    #[test]
    fn size_then_largest_video_decide_without_a_name() {
        let l = layout(&[("a.mkv", 10), ("b.mkv", 500), ("c.bin", 900)]);
        assert_eq!(choose_member(&l, &item("", 10)), Some(0));
        assert_eq!(choose_member(&l, &item("gone.mkv", 0)), Some(1));
        let l = layout(&[("a.bin", 10), ("b.bin", 20)]);
        assert_eq!(choose_member(&l, &item("", 0)), Some(1));
        assert_eq!(choose_member(&layout(&[]), &item("", 0)), None);
    }

    #[test]
    fn slot_since_in_milliseconds_is_scaled() {
        let mut i = item("", 0);
        i.slot_since = 1_700_000_000;
        assert_eq!(mtime_of(&i), 1_700_000_000);
        i.slot_since = 1_700_000_000_123;
        assert_eq!(mtime_of(&i), 1_700_000_000);
    }
}
