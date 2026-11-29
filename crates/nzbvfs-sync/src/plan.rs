//! Pure ownership planning, ported from `tools/arr-sync/arr_sync/ownership.py`.
//!
//! Ownership is per episode. A series on both Sonarr instances keeps its tags
//! and is never deleted; each episode monitored on both sides is resolved to
//! one owner: disk when it holds a file, otherwise nzb.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanningError(pub String);

impl fmt::Display for PlanningError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for PlanningError {}

/// Series key -> (disk episodes, nzb episodes).
pub type EpisodeLists = BTreeMap<String, (Vec<Value>, Vec<Value>)>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedSeries {
    pub key: String,
    pub title: String,
    pub disk_id: i64,
    pub nzb_id: i64,
    pub disk_episode_files: i64,
    pub nzb_episode_files: i64,
}

/// A series owner-tag change on a series that exists on one side.
#[derive(Debug, Clone, PartialEq)]
pub struct Action {
    pub side: &'static str,
    pub key: String,
    pub title: String,
    pub series: Value,
    pub add_tags: Vec<String>,
    pub remove_tags: Vec<String>,
}

/// Unmonitor `side`'s copy of an episode monitored on both sides.
#[derive(Debug, Clone, PartialEq)]
pub struct EpisodeAction {
    pub side: &'static str,
    pub owner: &'static str,
    pub key: String,
    pub title: String,
    pub season: i64,
    pub episode: i64,
    pub resource: Value,
}

/// An episode in a mirrored series, monitored on both sides with no
/// resolution: the mirror set owns it, so the planner skips it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirroredEpisode {
    pub key: String,
    pub title: String,
    pub season: i64,
    pub episode: i64,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Plan {
    pub shared: Vec<SharedSeries>,
    pub actions: Vec<Action>,
    pub episode_actions: Vec<EpisodeAction>,
    /// Conflicting episodes skipped because their series is mirrored.
    pub mirrored: Vec<MirroredEpisode>,
}

fn int(v: &Value, field: &str) -> i64 {
    v.get(field).and_then(Value::as_i64).unwrap_or(0)
}

/// Stable cross-instance identity: TVDB id, then slug, then local id.
pub fn series_key(series: &Value) -> String {
    let tvdb = int(series, "tvdbId");
    if tvdb != 0 {
        return format!("tvdb:{tvdb}");
    }
    if let Some(slug) = series
        .get("titleSlug")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return format!("slug:{slug}");
    }
    format!("id:{}", int(series, "id"))
}

pub fn episode_file_count(series: &Value) -> i64 {
    let stats = series
        .get("statistics")
        .and_then(|s| s.get("episodeFileCount"));
    for v in [stats, series.get("episodeFileCount")]
        .into_iter()
        .flatten()
    {
        if let Some(n) = v.as_i64() {
            return n;
        }
    }
    0
}

fn text<'a>(v: &'a Value, field: &str) -> &'a str {
    v.get(field).and_then(Value::as_str).unwrap_or("")
}

/// Plan one cycle. `episodes` is needed only for series on both sides.
/// `probes` holds nzb episode ids that are probes and never resolved.
#[allow(clippy::too_many_arguments)] // mirrors the Python planner signature
pub fn plan_cycle(
    disk_series: &[Value],
    nzb_series: &[Value],
    disk_tags: &[Value],
    nzb_tags: &[Value],
    tag_disk: &str,
    tag_nzb: &str,
    episodes: &EpisodeLists,
    probes: &BTreeSet<i64>,
) -> Result<Plan, PlanningError> {
    plan_cycle_mirrored(
        disk_series,
        nzb_series,
        disk_tags,
        nzb_tags,
        tag_disk,
        tag_nzb,
        episodes,
        probes,
        &BTreeSet::new(),
    )
}

/// As [`plan_cycle`], with `mirrored` holding the tvdb ids of the mirror set.
/// A series on both sides whose nzb tvdb id is in `mirrored` keeps its
/// episodes out of conflict resolution; each is reported in `Plan::mirrored`.
#[allow(clippy::too_many_arguments)] // mirrors the Python planner signature
pub fn plan_cycle_mirrored(
    disk_series: &[Value],
    nzb_series: &[Value],
    disk_tags: &[Value],
    nzb_tags: &[Value],
    tag_disk: &str,
    tag_nzb: &str,
    episodes: &EpisodeLists,
    probes: &BTreeSet<i64>,
    mirrored: &BTreeSet<i64>,
) -> Result<Plan, PlanningError> {
    let disk_by_key = index_series(disk_series, "disk")?;
    let nzb_by_key = index_series(nzb_series, "nzb")?;
    let disk_tag_ids = tag_ids(disk_tags);
    let nzb_tag_ids = tag_ids(nzb_tags);
    let empty = (Vec::new(), Vec::new());

    let keys: BTreeSet<&String> = disk_by_key.keys().chain(nzb_by_key.keys()).collect();
    let mut plan = Plan::default();
    for key in keys {
        match (disk_by_key.get(key), nzb_by_key.get(key)) {
            (Some(disk), Some(nzb)) => {
                let title = if disk.get("title").is_some() {
                    text(disk, "title")
                } else {
                    text(nzb, "title")
                };
                plan.shared.push(SharedSeries {
                    key: key.clone(),
                    title: title.to_string(),
                    disk_id: int(disk, "id"),
                    nzb_id: int(nzb, "id"),
                    disk_episode_files: episode_file_count(disk),
                    nzb_episode_files: episode_file_count(nzb),
                });
                let (de, ne) = episodes.get(key).unwrap_or(&empty);
                let tvdb = int(nzb, "tvdbId");
                let is_mirrored = tvdb != 0 && mirrored.contains(&tvdb);
                let (actions, skipped) =
                    plan_episodes(key, title, de, ne, probes, is_mirrored)?;
                plan.episode_actions.extend(actions);
                plan.mirrored.extend(skipped);
            }
            (Some(disk), None) => {
                plan.actions
                    .extend(tag_actions("disk", disk, &disk_tag_ids, tag_disk, tag_nzb))
            }
            (None, Some(nzb)) => {
                plan.actions
                    .extend(tag_actions("nzb", nzb, &nzb_tag_ids, tag_nzb, tag_disk))
            }
            (None, None) => {}
        }
    }
    Ok(plan)
}

fn episode_number(e: &Value) -> (i64, i64) {
    (int(e, "seasonNumber"), int(e, "episodeNumber"))
}

fn index_episodes(episodes: &[Value]) -> Result<BTreeMap<(i64, i64), &Value>, PlanningError> {
    let mut out: BTreeMap<(i64, i64), &Value> = BTreeMap::new();
    for e in episodes {
        let n = episode_number(e);
        if let Some(prev) = out.get(&n) {
            return Err(PlanningError(format!(
                "an instance lists S{:02}E{:02} twice (ids {} and {}); refusing to guess",
                n.0,
                n.1,
                int(prev, "id"),
                int(e, "id")
            )));
        }
        out.insert(n, e);
    }
    Ok(out)
}

fn flag(v: &Value, field: &str) -> bool {
    v.get(field).and_then(Value::as_bool).unwrap_or(false)
}

/// Resolve the conflicting episodes of one series. Returns the actions, and
/// the conflicts skipped because the series is `mirrored`.
fn plan_episodes(
    key: &str,
    title: &str,
    disk_episodes: &[Value],
    nzb_episodes: &[Value],
    probes: &BTreeSet<i64>,
    mirrored: bool,
) -> Result<(Vec<EpisodeAction>, Vec<MirroredEpisode>), PlanningError> {
    let disk_by_number = index_episodes(disk_episodes)?;
    let mut nzb_sorted: Vec<&Value> = nzb_episodes.iter().collect();
    nzb_sorted.sort_by_key(|e| episode_number(e));
    let mut actions = Vec::new();
    let mut skipped = Vec::new();
    for nzb in nzb_sorted {
        let number = episode_number(nzb);
        let Some(disk) = disk_by_number.get(&number) else {
            continue;
        };
        if !(flag(disk, "monitored") && flag(nzb, "monitored")) {
            continue;
        }
        if probes.contains(&int(nzb, "id")) {
            continue;
        }
        if mirrored {
            skipped.push(MirroredEpisode {
                key: key.to_string(),
                title: title.to_string(),
                season: number.0,
                episode: number.1,
            });
            continue;
        }
        let (side, owner, resource) = if flag(disk, "hasFile") {
            ("nzb", "disk", nzb)
        } else {
            ("disk", "nzb", *disk)
        };
        actions.push(EpisodeAction {
            side,
            owner,
            key: key.to_string(),
            title: title.to_string(),
            season: number.0,
            episode: number.1,
            resource: resource.clone(),
        });
    }
    Ok((actions, skipped))
}

fn index_series<'a>(
    series: &'a [Value],
    side: &str,
) -> Result<BTreeMap<String, &'a Value>, PlanningError> {
    let mut out: BTreeMap<String, &Value> = BTreeMap::new();
    for item in series {
        let key = series_key(item);
        if let Some(prev) = out.get(&key) {
            return Err(PlanningError(format!(
                "{side} instance lists {key} twice (ids {} and {}); refusing to guess",
                int(prev, "id"),
                int(item, "id")
            )));
        }
        out.insert(key, item);
    }
    Ok(out)
}

pub fn tag_ids(tags: &[Value]) -> BTreeMap<String, i64> {
    tags.iter()
        .map(|t| (text(t, "label").to_string(), int(t, "id")))
        .collect()
}

/// The colon label older syncs wrote for a hyphen label: `owner-disk` is
/// `owner:disk`. Sonarr v5 rejects the colon on create, so new tags are
/// hyphenated; the colon form is still read so v4 data migrates.
fn legacy_label(label: &str) -> Option<String> {
    label
        .strip_prefix("owner-")
        .map(|rest| format!("owner:{rest}"))
}

fn tag_actions(
    side: &'static str,
    series: &Value,
    ids: &BTreeMap<String, i64>,
    owner_label: &str,
    other_label: &str,
) -> Option<Action> {
    let current: BTreeSet<i64> = series
        .get("tags")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default();
    let has_exact = |label: &str| ids.get(label).is_some_and(|id| current.contains(id));
    // The legacy colon label still counts as present (WI-4676).
    let has = |label: &str| has_exact(label) || legacy_label(label).is_some_and(|l| has_exact(&l));
    let add = (!has(owner_label)).then(|| owner_label.to_string());
    let remove: Vec<String> = std::iter::once(other_label.to_string())
        .chain(legacy_label(other_label))
        .filter(|l| has_exact(l))
        .collect();
    if add.is_none() && remove.is_empty() {
        return None;
    }
    Some(Action {
        side,
        key: series_key(series),
        title: text(series, "title").to_string(),
        series: series.clone(),
        add_tags: add.into_iter().collect(),
        remove_tags: remove,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn series(id: i64, tvdb: i64) -> Value {
        json!({ "id": id, "tvdbId": tvdb, "title": "Show", "tags": [] })
    }

    fn episode(id: i64, monitored: bool, has_file: bool) -> Value {
        json!({
            "id": id,
            "seasonNumber": 1,
            "episodeNumber": 1,
            "monitored": monitored,
            "hasFile": has_file,
        })
    }

    /// One series on both sides; the episode is monitored on both, and the
    /// disk side holds the file, so it is a conflict.
    fn conflict(mirrored: &BTreeSet<i64>) -> Plan {
        let disk = [series(1, 100)];
        let nzb = [series(2, 100)];
        let mut episodes = EpisodeLists::new();
        episodes.insert(
            "tvdb:100".to_string(),
            (
                vec![episode(10, true, true)],
                vec![episode(20, true, false)],
            ),
        );
        plan_cycle_mirrored(
            &disk,
            &nzb,
            &[],
            &[],
            "owner-disk",
            "owner-nzb",
            &episodes,
            &BTreeSet::new(),
            mirrored,
        )
        .unwrap()
    }

    #[test]
    fn conflict_resolves_when_series_is_not_mirrored() {
        let p = conflict(&BTreeSet::new());
        assert_eq!(p.episode_actions.len(), 1);
        assert_eq!(p.episode_actions[0].owner, "disk");
        assert_eq!(p.episode_actions[0].side, "nzb");
        assert!(p.mirrored.is_empty());
    }

    #[test]
    fn conflict_is_skipped_and_logged_when_series_is_mirrored() {
        let p = conflict(&BTreeSet::from([100]));
        assert!(p.episode_actions.is_empty());
        assert_eq!(
            p.mirrored,
            vec![MirroredEpisode {
                key: "tvdb:100".into(),
                title: "Show".into(),
                season: 1,
                episode: 1,
            }]
        );
    }

    #[test]
    fn mirror_id_for_another_series_does_not_skip() {
        let p = conflict(&BTreeSet::from([999]));
        assert_eq!(p.episode_actions.len(), 1);
        assert!(p.mirrored.is_empty());
    }

    #[test]
    fn unmonitored_episode_is_not_reported_as_mirrored() {
        let disk = [series(1, 100)];
        let nzb = [series(2, 100)];
        let mut episodes = EpisodeLists::new();
        episodes.insert(
            "tvdb:100".to_string(),
            (
                vec![episode(10, false, true)],
                vec![episode(20, true, false)],
            ),
        );
        let p = plan_cycle_mirrored(
            &disk,
            &nzb,
            &[],
            &[],
            "owner-disk",
            "owner-nzb",
            &episodes,
            &BTreeSet::new(),
            &BTreeSet::from([100]),
        )
        .unwrap();
        assert!(p.episode_actions.is_empty());
        assert!(p.mirrored.is_empty());
    }
}
