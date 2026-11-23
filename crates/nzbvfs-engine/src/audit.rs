//! The background playability auditor (A2, design §3.2).
//!
//! Every ready member is checked on a cadence: a sample audit every seven days
//! (first, last and 32 spread data articles by STAT, two of them fetched in
//! full) and a full audit every 90 days (every data and PAR2 recovery article
//! by STAT), or every seven days while the member is degraded. A sample miss
//! escalates to a full audit at once.
//!
//! The decision logic is pure and lives here as plain functions over
//! [`Health`], [`Tally`] and [`Job`], so it can be tested without a source or
//! a database. [`run_once`] is the thin async driver that pairs them with an
//! [`ArticleSource`] and an [`AuditStore`].
//!
//! Nothing here touches the playback path: checks go straight to the source,
//! never through a member's prefetch budget. They do not pause while a stream
//! is active (WI-4507): they run at a small fixed concurrency, tagged
//! [`FetchClass::Background`], so the priority wrapper lets playback's urgent
//! fetches go first while the audit still makes progress.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use futures_util::stream::{FuturesOrdered, FuturesUnordered};
use nzbvfs_article::priority::{FetchClass, with_class};
use nzbvfs_article::{ArticleError, ArticleSource, Presence, SizeHint};
use tokio::sync::Semaphore;

use crate::completeness::{Mode, Report, Verdict as Completeness, check_release_budgeted};
use crate::{ByteSource, Layout, MessageId};

const HOUR: i64 = 3_600;
const DAY: i64 = 24 * HOUR;

/// Data articles STAT-checked by a sample audit, besides the first and last.
pub const SAMPLE_SPREAD: usize = 32;
/// How often a healthy member gets a sample audit.
pub const SAMPLE_INTERVAL_SECS: i64 = 7 * DAY;
/// How often a healthy member gets a full audit.
pub const FULL_INTERVAL_SECS: i64 = 90 * DAY;
/// How often a degraded member gets a full audit (operator decision Q2).
pub const DEGRADED_INTERVAL_SECS: i64 = 7 * DAY;
/// A suspect member is rechecked this soon, so the confirming audit runs.
pub const SUSPECT_RECHECK_SECS: i64 = 6 * HOUR;
/// Retry delay after an inconclusive audit. Only scheduling moves; no verdict.
pub const INCONCLUSIVE_RETRY_SECS: i64 = HOUR;
/// Unplayable is published only after this many full audits...
pub const CONFIRM_BAD_AUDITS: u32 = 2;
/// ...the last of which is at least this long after the first.
pub const CONFIRM_GAP_SECS: i64 = 6 * HOUR;
/// Above this share of Unknown answers an audit is inconclusive (percent).
pub const UNKNOWN_LIMIT_PERCENT: u64 = 2;
/// The circuit breaker counts newly bad members over this window.
pub const BREAKER_WINDOW_SECS: i64 = DAY;
/// The breaker needs at least this many members audited in the window...
pub const BREAKER_MIN_MEMBERS: u64 = 20;
/// ...and trips when more than this share of them newly turn bad (percent).
pub const BREAKER_PERCENT: u64 = 5;

/// A member's published health, as the auditor last left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthState {
    /// Never audited.
    Unchecked,
    Healthy,
    /// Damaged, but PAR2 can still repair it.
    Degraded,
    /// One bad full audit. Not yet published as unplayable.
    Suspect,
    /// Confirmed by two full audits at least six hours apart.
    Unplayable,
    /// The backfill's completeness check found articles missing that the
    /// release's PAR2 set cannot rebuild (WI-4507). arr-sync swaps these.
    Unrecoverable,
}

impl HealthState {
    pub fn as_str(self) -> &'static str {
        match self {
            HealthState::Unchecked => "unchecked",
            HealthState::Healthy => "healthy",
            HealthState::Degraded => "degraded",
            HealthState::Suspect => "suspect",
            HealthState::Unplayable => "unplayable",
            HealthState::Unrecoverable => "unrecoverable",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "unchecked" => HealthState::Unchecked,
            "healthy" => HealthState::Healthy,
            "degraded" => HealthState::Degraded,
            "suspect" => HealthState::Suspect,
            "unplayable" => HealthState::Unplayable,
            "unrecoverable" => HealthState::Unrecoverable,
            _ => return None,
        })
    }
}

/// Which audit a member is due for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Sample,
    Full,
}

/// One member's row in `member_health`. Times are unix seconds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Health {
    pub state: HealthState,
    pub checked_at: Option<i64>,
    pub full_checked_at: Option<i64>,
    pub next_due_at: i64,
    pub next_full_at: i64,
    pub segments_total: u64,
    pub segments_missing: u64,
    pub damaged_blocks: u64,
    pub recovery_present: u64,
    pub consecutive_bad: u32,
    pub first_bad_at: Option<i64>,
    pub clean_full_audits: u32,
    pub first_clean_at: Option<i64>,
    pub reason: Option<String>,
}

impl Health {
    /// A member nobody has audited yet. Both deadlines are in the past, so
    /// it gets a full audit first.
    pub fn unchecked() -> Self {
        Health {
            state: HealthState::Unchecked,
            checked_at: None,
            full_checked_at: None,
            next_due_at: 0,
            next_full_at: 0,
            segments_total: 0,
            segments_missing: 0,
            damaged_blocks: 0,
            recovery_present: 0,
            consecutive_bad: 0,
            first_bad_at: None,
            clean_full_audits: 0,
            first_clean_at: None,
            reason: None,
        }
    }

    /// The audit this member is due for now, if any. A full audit wins over a
    /// sample.
    pub fn due(&self, now: i64) -> Option<Kind> {
        if self.next_full_at <= now {
            Some(Kind::Full)
        } else if self.next_due_at <= now {
            Some(Kind::Sample)
        } else {
            None
        }
    }
}

/// What one audit has to check: a member's data articles, the release's PAR2
/// recovery articles, and how many recovery blocks PAR2 can use (`None` when
/// the release has no usable PAR2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub data: Vec<MessageId>,
    pub recovery: Vec<MessageId>,
    pub parity: Option<usize>,
}

impl Job {
    /// The job for one member of a layout. A member's data articles are every
    /// segment of each volume its chunks read; the recovery articles are every
    /// segment of the PAR2 index and volumes. Returns `None` when the member
    /// index or a chunk's volume is out of range.
    pub fn for_member(layout: &Layout, member_index: usize) -> Option<Job> {
        let member = layout.members.get(member_index)?;
        let volumes: BTreeSet<usize> = member.chunks.iter().map(|chunk| chunk.volume).collect();

        let mut seen = BTreeSet::new();
        let mut data = Vec::new();
        for volume_index in volumes {
            let volume = layout.volumes.get(volume_index)?;
            for segment in &volume.segments {
                if seen.insert(segment.message_id.as_str()) {
                    data.push(MessageId::new(segment.message_id.clone()));
                }
            }
        }

        let mut recovery = Vec::new();
        let mut parity = None;
        if let Some(par) = &layout.parity {
            let mut seen = BTreeSet::new();
            for volume in std::iter::once(&par.index).chain(par.volumes.iter()) {
                for segment in &volume.segments {
                    if seen.insert(segment.message_id.as_str()) {
                        recovery.push(MessageId::new(segment.message_id.clone()));
                    }
                }
            }
            parity = Some(par.usable_recovery).filter(|blocks| *blocks > 0);
        }

        Some(Job {
            data,
            recovery,
            parity,
        })
    }
}

/// The answers one full audit collected, by class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub data_present: u64,
    pub data_missing: u64,
    pub data_unknown: u64,
    pub recovery_present: u64,
    pub recovery_missing: u64,
    pub recovery_unknown: u64,
}

impl Tally {
    pub fn total(&self) -> u64 {
        self.data_present
            + self.data_missing
            + self.data_unknown
            + self.recovery_present
            + self.recovery_missing
            + self.recovery_unknown
    }

    pub fn unknown(&self) -> u64 {
        self.data_unknown + self.recovery_unknown
    }

    pub fn missing(&self) -> u64 {
        self.data_missing + self.recovery_missing
    }

    fn record(&mut self, recovery: bool, presence: &Presence) {
        match (recovery, presence) {
            (false, Presence::Present) => self.data_present += 1,
            (false, Presence::Missing { .. }) => self.data_missing += 1,
            (false, Presence::Unknown(_)) => self.data_unknown += 1,
            (true, Presence::Present) => self.recovery_present += 1,
            (true, Presence::Missing { .. }) => self.recovery_missing += 1,
            (true, Presence::Unknown(_)) => self.recovery_unknown += 1,
        }
    }
}

/// A full audit's verdict, before confirmation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Too many Unknown answers. Changes nothing.
    Inconclusive,
    Healthy,
    Degraded,
    Unplayable,
}

/// Whether `unknown` of `total` answers is over the inconclusive limit.
pub fn over_unknown_limit(unknown: u64, total: u64) -> bool {
    unknown * 100 > total * UNKNOWN_LIMIT_PERCENT
}

/// The verdict for a full audit (design §3.2).
///
/// - `Healthy`: nothing missing.
/// - `Degraded`: the damaged data articles are no more than the PAR2 recovery
///   articles still present.
/// - `Unplayable`: more damage than recovery, or any missing article with no
///   usable PAR2 (a release with no PAR2 included).
pub fn verdict(parity: Option<usize>, tally: &Tally) -> Verdict {
    if over_unknown_limit(tally.unknown(), tally.total()) {
        return Verdict::Inconclusive;
    }
    if tally.missing() == 0 {
        return Verdict::Healthy;
    }
    match parity {
        None => Verdict::Unplayable,
        Some(usable) => {
            let recovery_present = tally.recovery_present.min(usable as u64);
            if tally.data_missing <= recovery_present {
                Verdict::Degraded
            } else {
                Verdict::Unplayable
            }
        }
    }
}

/// The data positions a sample audit STAT-checks: the first and last article,
/// and [`SAMPLE_SPREAD`] more spread evenly across the member.
pub fn sample_positions(total: usize) -> Vec<usize> {
    if total == 0 {
        return Vec::new();
    }
    let mut positions = BTreeSet::new();
    positions.insert(0);
    positions.insert(total - 1);
    let spread = SAMPLE_SPREAD.min(total);
    if spread >= 2 {
        for k in 0..spread {
            positions.insert(k * (total - 1) / (spread - 1));
        }
    }
    positions.into_iter().collect()
}

/// Which sample entries are also fetched in full, as indices into the sample:
/// two, a third and two-thirds of the way along, so the bodies come from
/// different parts of the member.
pub fn fetch_positions(sample_len: usize) -> Vec<usize> {
    if sample_len <= 2 {
        (0..sample_len).collect()
    } else {
        vec![sample_len / 3, (2 * sample_len) / 3]
    }
}

/// The answers one sample audit collected.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SampleTally {
    pub checked: u64,
    pub missing: u64,
    pub unknown: u64,
}

/// What a sample audit found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampleOutcome {
    Clean,
    /// Something is missing: a full audit runs now.
    Escalate,
    /// Too many Unknown answers: no finding, retry later.
    Inconclusive,
}

pub fn sample_outcome(tally: SampleTally) -> SampleOutcome {
    if tally.missing > 0 {
        SampleOutcome::Escalate
    } else if over_unknown_limit(tally.unknown, tally.checked) {
        SampleOutcome::Inconclusive
    } else {
        SampleOutcome::Clean
    }
}

/// The new row after a full audit.
///
/// An inconclusive audit changes no verdict or counter; only its retry
/// deadline moves, so the member is not re-checked in a tight loop.
///
/// `tripped` is the circuit breaker: while it is set, a bad verdict stays
/// `Suspect` and is not published as `Unplayable`.
pub fn apply_full(
    prev: &Health,
    verdict: Verdict,
    tally: &Tally,
    now: i64,
    tripped: bool,
) -> Health {
    let mut next = prev.clone();
    if verdict == Verdict::Inconclusive {
        next.next_full_at = now + INCONCLUSIVE_RETRY_SECS;
        return next;
    }

    next.checked_at = Some(now);
    next.full_checked_at = Some(now);
    next.next_due_at = now + SAMPLE_INTERVAL_SECS;
    next.segments_total = tally.total();
    next.segments_missing = tally.missing();
    next.damaged_blocks = tally.data_missing;
    next.recovery_present = tally.recovery_present;
    next.reason = None;

    match verdict {
        Verdict::Healthy => {
            next.state = HealthState::Healthy;
            next.clean_full_audits = prev.clean_full_audits + 1;
            next.first_clean_at = if prev.clean_full_audits == 0 {
                Some(now)
            } else {
                prev.first_clean_at
            };
            next.consecutive_bad = 0;
            next.first_bad_at = None;
            next.next_full_at = now + FULL_INTERVAL_SECS;
        }
        Verdict::Degraded => {
            next.state = HealthState::Degraded;
            next.clean_full_audits = 0;
            next.first_clean_at = None;
            next.consecutive_bad = 0;
            next.first_bad_at = None;
            next.next_full_at = now + DEGRADED_INTERVAL_SECS;
            next.reason = Some(format!(
                "degraded: {} damaged data article(s), {} recovery article(s) present",
                tally.data_missing, tally.recovery_present
            ));
        }
        Verdict::Unplayable => {
            let first = prev.first_bad_at.unwrap_or(now);
            next.clean_full_audits = 0;
            next.first_clean_at = None;
            next.consecutive_bad = prev.consecutive_bad + 1;
            next.first_bad_at = Some(first);
            let confirmed = next.consecutive_bad >= CONFIRM_BAD_AUDITS
                && now - first >= CONFIRM_GAP_SECS
                && !tripped;
            if confirmed {
                next.state = HealthState::Unplayable;
                next.next_full_at = now + DEGRADED_INTERVAL_SECS;
            } else {
                next.state = HealthState::Suspect;
                next.next_full_at = now + SUSPECT_RECHECK_SECS;
            }
            next.reason = Some(format!(
                "{} missing article(s), {} recovery article(s) present, {} bad audit(s)",
                tally.missing(),
                tally.recovery_present,
                next.consecutive_bad
            ));
        }
        Verdict::Inconclusive => unreachable!("handled above"),
    }
    next
}

/// The new row after a sample audit. A clean sample changes no state.
pub fn apply_sample(prev: &Health, outcome: SampleOutcome, now: i64) -> Health {
    let mut next = prev.clone();
    match outcome {
        SampleOutcome::Clean => {
            next.checked_at = Some(now);
            next.next_due_at = now + SAMPLE_INTERVAL_SECS;
        }
        SampleOutcome::Escalate => {
            next.checked_at = Some(now);
            next.next_due_at = now + SAMPLE_INTERVAL_SECS;
            next.next_full_at = next.next_full_at.min(now);
            next.reason = Some("sample miss: full audit due".into());
        }
        SampleOutcome::Inconclusive => {
            next.next_due_at = now + INCONCLUSIVE_RETRY_SECS;
        }
    }
    next
}

/// Whether the circuit breaker trips: more than [`BREAKER_PERCENT`] of at
/// least [`BREAKER_MIN_MEMBERS`] audited members newly turned bad.
pub fn breaker_trips(audited: u64, newly_bad: u64) -> bool {
    audited >= BREAKER_MIN_MEMBERS && newly_bad * 100 > audited * BREAKER_PERCENT
}

/// Read activity, touched by every stream read. The auditor no longer waits
/// on it; it stays as a signal for callers that want one.
pub struct ReadActivity {
    last_ms: AtomicU64,
}

impl ReadActivity {
    pub const fn new() -> Self {
        ReadActivity {
            last_ms: AtomicU64::new(0),
        }
    }

    pub fn touch(&self, now_ms: u64) {
        self.last_ms.store(now_ms, Ordering::Relaxed);
    }

    pub fn last_ms(&self) -> u64 {
        self.last_ms.load(Ordering::Relaxed)
    }
}

impl Default for ReadActivity {
    fn default() -> Self {
        Self::new()
    }
}

/// The process-wide read activity. `Member::read_at` touches it.
pub static READ_ACTIVITY: ReadActivity = ReadActivity::new();

/// Sequential-stream activity, touched by every read of a run that is clearly
/// sequential (WI-4490).
pub static STREAM_ACTIVITY: ReadActivity = ReadActivity::new();

/// Milliseconds since the unix epoch.
pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

/// Unix seconds.
pub fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// Spaces checks at least `1 / rate` apart.
pub struct Pacer {
    interval: Duration,
    next: Mutex<tokio::time::Instant>,
}

impl Pacer {
    pub fn new(rate_per_sec: u32) -> Self {
        Pacer {
            interval: Duration::from_secs(1) / rate_per_sec.max(1),
            next: Mutex::new(tokio::time::Instant::now()),
        }
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }

    pub async fn acquire(&self) {
        let slot = {
            let mut next = self
                .next
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let now = tokio::time::Instant::now();
            let slot = if *next > now { *next } else { now };
            *next = slot + self.interval;
            slot
        };
        tokio::time::sleep_until(slot).await;
    }
}

/// Admission to one check: the pacer only. A stream does not hold the audit
/// back (WI-4507); the Background class does the yielding.
pub struct Gate {
    pacer: Pacer,
}

impl Gate {
    pub fn new(rate_per_sec: u32) -> Self {
        Gate {
            pacer: Pacer::new(rate_per_sec),
        }
    }

    pub async fn admit(&self) {
        self.pacer.acquire().await;
    }
}

/// One member due for an audit, with the state the auditor last saved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Due {
    pub member_id: i64,
    pub job: Job,
    pub health: Health,
    /// The release's name, the `release=` key on the verdict log line.
    pub release: String,
}

/// The catalogue side of the auditor. The catalogue implements it; the
/// auditor stays free of SQL.
pub trait AuditStore: Send + Sync + 'static {
    /// Ready members due for an audit now, most overdue first, at most `limit`.
    fn due(&self, now: i64, limit: usize) -> Result<Vec<Due>, String>;
    fn save(&self, member_id: i64, health: &Health) -> Result<(), String>;
    /// Members whose last check is at or after `since`.
    fn audited_since(&self, since: i64) -> Result<u64, String>;
    /// Members that first turned bad at or after `since`.
    fn newly_bad_since(&self, since: i64) -> Result<u64, String>;
    fn breaker_tripped(&self) -> Result<bool, String>;
    fn trip_breaker(&self, now: i64) -> Result<(), String>;
    /// Ready members the one-off backfill has not yet visited, never-audited
    /// first, at most `limit` (WI-4507). Stores without a backfill have none.
    fn backfill_due(&self, _limit: usize) -> Result<Vec<BackfillDue>, String> {
        Ok(Vec::new())
    }
    /// Save a backfill result and mark the member visited, so the backfill
    /// does not return to it.
    fn save_backfill(&self, member_id: i64, health: &Health, _now: i64) -> Result<(), String> {
        self.save(member_id, health)
    }
}

/// One member the backfill has yet to check.
#[derive(Clone, Debug)]
pub struct BackfillDue {
    pub member_id: i64,
    pub layout: Layout,
    /// Identifies the layout, so members of one release share one check.
    pub layout_key: u64,
    pub health: Health,
    pub release: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditConfig {
    /// In-flight checks, the auditor's guaranteed connection budget. Small on
    /// purpose: they are Background-class and yield to playback and read-ahead.
    pub concurrency: usize,
    /// Checks per second, across the whole auditor.
    pub rate_per_sec: u32,
    /// Members per batch.
    pub batch: usize,
}

impl Default for AuditConfig {
    fn default() -> Self {
        AuditConfig {
            concurrency: 2,
            rate_per_sec: 200,
            batch: 8,
        }
    }
}

/// Audit up to `cfg.batch` due members once. Returns how many were due.
pub async fn run_once<S, T>(
    store: &T,
    source: &S,
    gate: &Gate,
    cfg: &AuditConfig,
    now: i64,
) -> Result<usize, String>
where
    S: ArticleSource,
    T: AuditStore,
{
    let due = store.due(now, cfg.batch)?;
    let count = due.len();
    for member in due {
        audit_member(store, source, gate, cfg, member, now).await?;
    }
    Ok(count)
}

async fn audit_member<S, T>(
    store: &T,
    source: &S,
    gate: &Gate,
    cfg: &AuditConfig,
    due: Due,
    now: i64,
) -> Result<(), String>
where
    S: ArticleSource,
    T: AuditStore,
{
    let Due {
        member_id,
        job,
        health,
        release,
    } = due;
    match health.due(now) {
        None => Ok(()),
        Some(Kind::Full) => {
            let tally = full_tally(source, gate, cfg, &job).await;
            let verdict = verdict(job.parity, &tally);
            let tripped = if verdict == Verdict::Unplayable {
                breaker(store, now)?
            } else {
                false
            };
            let next = apply_full(&health, verdict, &tally, now, tripped);
            log_verdict(member_id, &release, &health, &next);
            store.save(member_id, &next)
        }
        Some(Kind::Sample) => {
            let outcome = sample_check(source, gate, cfg, &job).await;
            let next = apply_sample(&health, outcome, now);
            log_verdict(member_id, &release, &health, &next);
            store.save(member_id, &next)
        }
    }
}

/// The row after the backfill's completeness check. `None` when the check was
/// inconclusive: the row is left as it was and the regular audit settles it.
pub fn apply_backfill(prev: &Health, report: &Report, now: i64) -> Option<Health> {
    let counts = &report.counts;
    let tally = Tally {
        data_present: counts
            .data_total
            .saturating_sub(counts.data_missing + counts.unknown),
        data_missing: counts.data_missing,
        data_unknown: counts.unknown,
        recovery_present: counts
            .recovery_total
            .saturating_sub(counts.recovery_missing),
        recovery_missing: counts.recovery_missing,
        recovery_unknown: 0,
    };
    match &report.verdict {
        Completeness::Inconclusive => None,
        // A clean sample is a sample check only: it must not pass for a full
        // audit and push the real full check out.
        Completeness::Complete if report.sampled => {
            let mut next = prev.clone();
            next.checked_at = Some(now);
            next.next_due_at = now + SAMPLE_INTERVAL_SECS;
            if next.state == HealthState::Unchecked {
                next.state = HealthState::Healthy;
            }
            Some(next)
        }
        Completeness::Complete => Some(apply_full(prev, Verdict::Healthy, &tally, now, false)),
        Completeness::Degraded { .. } => {
            Some(apply_full(prev, Verdict::Degraded, &tally, now, false))
        }
        Completeness::Unrecoverable { message } => {
            let mut next = prev.clone();
            next.state = HealthState::Unrecoverable;
            next.checked_at = Some(now);
            next.full_checked_at = Some(now);
            next.next_due_at = now + SAMPLE_INTERVAL_SECS;
            next.next_full_at = now + DEGRADED_INTERVAL_SECS;
            next.segments_total = tally.total();
            next.segments_missing = tally.missing();
            next.damaged_blocks = tally.data_missing;
            next.recovery_present = tally.recovery_present;
            next.clean_full_audits = 0;
            next.first_clean_at = None;
            next.first_bad_at = Some(prev.first_bad_at.unwrap_or(now));
            next.reason = Some(format!("unrecoverable: {message}"));
            Some(next)
        }
    }
}

static BACKFILL_DONE: AtomicU64 = AtomicU64::new(0);
static BACKFILL_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Backfill progress in this process, for `/metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackfillProgress {
    /// Releases checked so far.
    pub done: u64,
    /// Releases known so far: `done` plus those still pending when last
    /// looked at, so it grows as batches are read.
    pub total: u64,
}

pub fn backfill_progress() -> BackfillProgress {
    BackfillProgress {
        done: BACKFILL_DONE.load(Ordering::Relaxed),
        total: BACKFILL_TOTAL.load(Ordering::Relaxed),
    }
}

/// Lifetime articles STAT-checked by completeness checks, for `/metrics`.
pub use crate::completeness::articles_checked;

/// Backfill checks sample every `BACKFILL_STRIDE`-th article, escalating to a
/// full check on any miss or when the release has no PAR2 set.
pub const BACKFILL_STRIDE: usize = 20;

/// The one-off backfill (WI-4507) with a full completeness check of every
/// release. See [`backfill_pass`].
pub async fn backfill_once<S, T>(
    store: &T,
    source: &S,
    concurrency: usize,
    batch: usize,
    now: i64,
    seen: &mut std::collections::HashMap<u64, Report>,
) -> Result<usize, String>
where
    S: ByteSource,
    T: AuditStore,
{
    backfill_pass(store, source, concurrency, batch, now, seen, Mode::Full).await
}

/// Run the completeness check over every library member the backfill has not
/// yet visited, in `mode`. Returns how many members it visited; zero means it
/// is finished. Every release in the batch is checked concurrently, all drawing on one budget of `concurrency` in-flight STATs
/// (Background class), and each release's members are saved as that release
/// finishes. `seen` memoises reports by layout, so the members of one release
/// cost one check. Logs each release's start and result.
pub async fn backfill_pass<S, T>(
    store: &T,
    source: &S,
    concurrency: usize,
    batch: usize,
    now: i64,
    seen: &mut std::collections::HashMap<u64, Report>,
    mode: Mode,
) -> Result<usize, String>
where
    S: ByteSource,
    T: AuditStore,
{
    let due = store.backfill_due(batch)?;
    let count = due.len();
    let known = BACKFILL_DONE.load(Ordering::Relaxed) + count as u64;
    BACKFILL_TOTAL.fetch_max(known, Ordering::Relaxed);

    // Group members by release, in order; one check per release.
    let mut groups: Vec<(u64, Vec<BackfillDue>)> = Vec::new();
    for member in due {
        match groups.iter_mut().find(|(key, _)| *key == member.layout_key) {
            Some((_, members)) => members.push(member),
            None => groups.push((member.layout_key, vec![member])),
        }
    }
    let budget = Semaphore::new(concurrency.max(1));
    let budget = &budget;
    let mut finished = FuturesUnordered::new();
    let mut waiting = groups.into_iter();
    let mut first_error: Option<String> = None;
    loop {
        // Start every release at once; the shared budget paces their STATs.
        for (key, members) in waiting.by_ref() {
            let known = seen.get(&key).cloned();
            finished.push(async move {
                let report = match known {
                    Some(report) => report,
                    None => check_logged(source, &members[0], concurrency, mode, budget).await,
                };
                (key, members, report)
            });
        }
        let Some((key, members, report)) = finished.next().await else {
            break;
        };
        seen.insert(key, report.clone());
        if first_error.is_some() {
            continue;
        }
        for member in members {
            if let Err(error) = save_backfilled(store, &member, &report, now) {
                first_error = Some(error);
                break;
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(count),
    }
}

async fn check_logged<S: ByteSource>(
    source: &S,
    member: &BackfillDue,
    concurrency: usize,
    mode: Mode,
    budget: &Semaphore,
) -> Report {
    log::info!(
        "nzbvfs: audit backfill start title_id={} release={}",
        member.member_id,
        member.release
    );
    let started = std::time::Instant::now();
    let report =
        check_release_budgeted(source, &member.layout, concurrency, mode, Some(budget)).await;
    log::info!(
        "nzbvfs: audit backfill checked title_id={} release={} articles={} missing={} unknown={} elapsed_ms={}",
        member.member_id,
        member.release,
        report.counts.articles(),
        report.counts.data_missing + report.counts.recovery_missing,
        report.counts.unknown,
        started.elapsed().as_millis()
    );
    report
}

fn save_backfilled<T: AuditStore>(
    store: &T,
    member: &BackfillDue,
    report: &Report,
    now: i64,
) -> Result<(), String> {
    let next = apply_backfill(&member.health, report, now).unwrap_or(member.health.clone());
    if matches!(report.verdict, Completeness::Unrecoverable { .. }) {
        log::warn!(
            "nzbvfs: audit unrecoverable title_id={} release={} {}",
            member.member_id,
            member.release,
            next.reason.as_deref().unwrap_or("")
        );
    } else {
        log_verdict(member.member_id, &member.release, &member.health, &next);
    }
    store.save_backfill(member.member_id, &next, now)?;
    BACKFILL_DONE.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

/// One info line when an audit changes a title's verdict. A check that leaves
/// the state as it was logs nothing, so the log stays quiet on a healthy title.
fn log_verdict(member_id: i64, release: &str, before: &Health, after: &Health) {
    if before.state != after.state {
        log::info!(
            "nzbvfs: audit verdict title_id={member_id} release={release} state={}",
            after.state.as_str()
        );
    }
}

/// Whether the breaker is tripped, latching it when this window trips it.
fn breaker<T: AuditStore>(store: &T, now: i64) -> Result<bool, String> {
    if store.breaker_tripped()? {
        return Ok(true);
    }
    let since = now - BREAKER_WINDOW_SECS;
    let audited = store.audited_since(since)?;
    let newly_bad = store.newly_bad_since(since)?;
    if breaker_trips(audited, newly_bad) {
        store.trip_breaker(now)?;
        return Ok(true);
    }
    Ok(false)
}

/// One admitted STAT. A named function rather than a closure: a closure that
/// returns a borrowing future trips higher-ranked lifetime inference once the
/// audit is spawned as a `Send` task.
async fn check_one<S: ArticleSource>(source: &S, gate: &Gate, id: &MessageId) -> Presence {
    gate.admit().await;
    let presence = with_class(FetchClass::Background, source.exists(id)).await;
    let counter = match presence {
        Presence::Present => &CHECKS_PRESENT,
        Presence::Missing { .. } => &CHECKS_MISSING,
        Presence::Unknown(_) => &CHECKS_UNKNOWN,
    };
    counter.fetch_add(1, Ordering::Relaxed);
    presence
}

static CHECKS_PRESENT: AtomicU64 = AtomicU64::new(0);
static CHECKS_MISSING: AtomicU64 = AtomicU64::new(0);
static CHECKS_UNKNOWN: AtomicU64 = AtomicU64::new(0);

/// Lifetime STAT outcomes of the auditor in this process, for `/metrics`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckTotals {
    pub present: u64,
    pub missing: u64,
    pub unknown: u64,
}

/// The auditor's STAT outcome counters since the process started.
pub fn check_totals() -> CheckTotals {
    CheckTotals {
        present: CHECKS_PRESENT.load(Ordering::Relaxed),
        missing: CHECKS_MISSING.load(Ordering::Relaxed),
        unknown: CHECKS_UNKNOWN.load(Ordering::Relaxed),
    }
}

/// STAT `ids` with up to `concurrency` in flight, answers in input order.
async fn presence_all<S: ArticleSource>(
    source: &S,
    gate: &Gate,
    concurrency: usize,
    ids: &[MessageId],
) -> Vec<Presence> {
    let window = concurrency.max(1);
    let mut in_flight = FuturesOrdered::new();
    let mut answers = Vec::with_capacity(ids.len());
    for id in ids {
        in_flight.push_back(check_one(source, gate, id));
        if in_flight.len() >= window
            && let Some(answer) = in_flight.next().await
        {
            answers.push(answer);
        }
    }
    while let Some(answer) = in_flight.next().await {
        answers.push(answer);
    }
    answers
}

/// STAT every data and recovery article of the job.
async fn full_tally<S: ArticleSource>(
    source: &S,
    gate: &Gate,
    cfg: &AuditConfig,
    job: &Job,
) -> Tally {
    let ids: Vec<MessageId> = job.data.iter().chain(&job.recovery).cloned().collect();
    let presence = presence_all(source, gate, cfg.concurrency, &ids).await;
    let mut tally = Tally::default();
    for (index, answer) in presence.iter().enumerate() {
        tally.record(index >= job.data.len(), answer);
    }
    tally
}

/// STAT the sample positions of the member's data, then fetch two present
/// ones in full. A fetch that finds no body, or a body that fails its CRC, is
/// a miss even though STAT said present.
async fn sample_check<S: ArticleSource>(
    source: &S,
    gate: &Gate,
    cfg: &AuditConfig,
    job: &Job,
) -> SampleOutcome {
    let positions = sample_positions(job.data.len());
    if positions.is_empty() {
        return SampleOutcome::Clean;
    }
    let ids: Vec<MessageId> = positions.iter().map(|&at| job.data[at].clone()).collect();
    let presence = presence_all(source, gate, cfg.concurrency, &ids).await;

    let mut tally = SampleTally {
        checked: ids.len() as u64,
        ..SampleTally::default()
    };
    for answer in &presence {
        match answer {
            Presence::Present => {}
            Presence::Missing { .. } => tally.missing += 1,
            Presence::Unknown(_) => tally.unknown += 1,
        }
    }

    for at in fetch_positions(ids.len()) {
        if !matches!(presence[at], Presence::Present) {
            continue;
        }
        gate.admit().await;
        match with_class(
            FetchClass::Background,
            source.fetch(&ids[at], SizeHint::default()),
        )
        .await
        {
            Ok(_) => {}
            Err(ArticleError::Missing { .. } | ArticleError::Corrupt { .. }) => tally.missing += 1,
            Err(_) => tally.unknown += 1,
        }
    }
    sample_outcome(tally)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tally(data_present: u64, data_missing: u64, rec_present: u64, rec_missing: u64) -> Tally {
        Tally {
            data_present,
            data_missing,
            recovery_present: rec_present,
            recovery_missing: rec_missing,
            ..Tally::default()
        }
    }

    #[test]
    fn sample_positions_cover_ends_and_spread() {
        let big = sample_positions(10_000);
        assert!(big.len() <= SAMPLE_SPREAD + 2);
        assert_eq!(big.first(), Some(&0));
        assert_eq!(big.last(), Some(&9_999));
        assert!(big.windows(2).all(|pair| pair[0] < pair[1]));

        assert_eq!(sample_positions(1), vec![0]);
        assert_eq!(sample_positions(5), vec![0, 1, 2, 3, 4]);
        assert!(sample_positions(0).is_empty());
    }

    #[test]
    fn fetch_positions_pick_two_inside_the_sample() {
        assert_eq!(fetch_positions(0), Vec::<usize>::new());
        assert_eq!(fetch_positions(1), vec![0]);
        assert_eq!(fetch_positions(2), vec![0, 1]);
        assert_eq!(fetch_positions(34), vec![11, 22]);
    }

    #[test]
    fn a_sample_miss_escalates_and_unknowns_do_not() {
        let clean = SampleTally {
            checked: 34,
            missing: 0,
            unknown: 0,
        };
        assert_eq!(sample_outcome(clean), SampleOutcome::Clean);
        let miss = SampleTally {
            missing: 1,
            ..clean
        };
        assert_eq!(sample_outcome(miss), SampleOutcome::Escalate);
        let unknown = SampleTally {
            unknown: 1,
            ..clean
        };
        assert_eq!(sample_outcome(unknown), SampleOutcome::Inconclusive);
    }

    #[test]
    fn a_missed_sample_schedules_a_full_audit_now() {
        let prev = Health {
            next_full_at: 10_000_000,
            ..Health::unchecked()
        };
        let next = apply_sample(&prev, SampleOutcome::Escalate, 1_000);
        assert_eq!(next.next_full_at, 1_000);
        assert_eq!(next.state, prev.state);
    }

    #[test]
    fn verdicts_follow_the_parity_budget() {
        // Nothing missing.
        assert_eq!(verdict(Some(4), &tally(10, 0, 4, 0)), Verdict::Healthy);
        // Missing recovery only, data intact: still repairable.
        assert_eq!(verdict(Some(4), &tally(10, 0, 3, 1)), Verdict::Degraded);
        // Two damaged blocks, four recovery present.
        assert_eq!(verdict(Some(4), &tally(8, 2, 4, 0)), Verdict::Degraded);
        // More damage than recovery.
        assert_eq!(verdict(Some(4), &tally(5, 5, 4, 0)), Verdict::Unplayable);
        // Recovery present above the usable count does not help.
        assert_eq!(verdict(Some(2), &tally(5, 3, 9, 0)), Verdict::Unplayable);
    }

    #[test]
    fn a_release_with_no_parity_is_unplayable_on_any_missing_article() {
        assert_eq!(verdict(None, &tally(10, 0, 0, 0)), Verdict::Healthy);
        assert_eq!(verdict(None, &tally(9, 1, 0, 0)), Verdict::Unplayable);
    }

    #[test]
    fn an_audit_over_two_percent_unknown_changes_nothing() {
        let prev = Health {
            state: HealthState::Healthy,
            segments_total: 100,
            clean_full_audits: 2,
            first_clean_at: Some(5),
            ..Health::unchecked()
        };
        let noisy = Tally {
            data_present: 97,
            data_unknown: 3,
            ..Tally::default()
        };
        let outcome = verdict(None, &noisy);
        assert_eq!(outcome, Verdict::Inconclusive);
        let next = apply_full(&prev, outcome, &noisy, 1_000, false);
        assert_eq!(next.state, prev.state);
        assert_eq!(next.segments_total, prev.segments_total);
        assert_eq!(next.clean_full_audits, prev.clean_full_audits);
        assert_eq!(next.first_clean_at, prev.first_clean_at);
        assert_eq!(next.consecutive_bad, prev.consecutive_bad);
        assert!(next.next_full_at > 1_000);
        // Two per cent exactly is still conclusive.
        let edge = Tally {
            data_present: 98,
            data_unknown: 2,
            ..Tally::default()
        };
        assert_eq!(verdict(None, &edge), Verdict::Healthy);
    }

    #[test]
    fn unplayable_needs_two_full_audits_six_hours_apart() {
        let bad = tally(5, 5, 0, 0);
        let t0 = 1_000_000;

        let first = apply_full(&Health::unchecked(), Verdict::Unplayable, &bad, t0, false);
        assert_eq!(first.state, HealthState::Suspect);
        assert_eq!(first.first_bad_at, Some(t0));
        assert_eq!(first.next_full_at, t0 + SUSPECT_RECHECK_SECS);

        // A second bad audit too soon is still suspect.
        let soon = apply_full(&first, Verdict::Unplayable, &bad, t0 + HOUR, false);
        assert_eq!(soon.state, HealthState::Suspect);
        assert_eq!(soon.consecutive_bad, 2);

        // Two bad audits, the second six hours after the first: published.
        let confirmed = apply_full(
            &first,
            Verdict::Unplayable,
            &bad,
            t0 + CONFIRM_GAP_SECS,
            false,
        );
        assert_eq!(confirmed.state, HealthState::Unplayable);
        assert_eq!(confirmed.first_bad_at, Some(t0));
    }

    #[test]
    fn a_healthy_audit_clears_suspicion() {
        let bad = tally(5, 5, 0, 0);
        let suspect = apply_full(&Health::unchecked(), Verdict::Unplayable, &bad, 1, false);
        let cleared = apply_full(&suspect, Verdict::Healthy, &tally(10, 0, 0, 0), 2, false);
        assert_eq!(cleared.state, HealthState::Healthy);
        assert_eq!(cleared.consecutive_bad, 0);
        assert_eq!(cleared.first_bad_at, None);
    }

    #[test]
    fn the_breaker_keeps_a_bad_verdict_suspect() {
        let bad = tally(5, 5, 0, 0);
        let first = apply_full(&Health::unchecked(), Verdict::Unplayable, &bad, 0, true);
        let second = apply_full(&first, Verdict::Unplayable, &bad, CONFIRM_GAP_SECS, true);
        assert_eq!(second.state, HealthState::Suspect);
        let released = apply_full(
            &second,
            Verdict::Unplayable,
            &bad,
            CONFIRM_GAP_SECS * 2,
            false,
        );
        assert_eq!(released.state, HealthState::Unplayable);
    }

    #[test]
    fn breaker_needs_twenty_members_and_more_than_five_percent() {
        assert!(!breaker_trips(19, 19));
        assert!(!breaker_trips(20, 1), "exactly 5% does not trip");
        assert!(breaker_trips(20, 2));
        assert!(breaker_trips(100, 6));
        assert!(!breaker_trips(100, 5));
    }

    #[test]
    fn degraded_members_get_a_weekly_full_audit() {
        let degraded = apply_full(
            &Health::unchecked(),
            Verdict::Degraded,
            &tally(9, 1, 2, 0),
            100,
            false,
        );
        assert_eq!(degraded.state, HealthState::Degraded);
        assert_eq!(degraded.next_full_at, 100 + DEGRADED_INTERVAL_SECS);
        let healthy = apply_full(
            &Health::unchecked(),
            Verdict::Healthy,
            &tally(10, 0, 0, 0),
            100,
            false,
        );
        assert_eq!(healthy.next_full_at, 100 + FULL_INTERVAL_SECS);
    }

    #[test]
    fn the_due_audit_is_full_before_sample() {
        let mut health = Health::unchecked();
        assert_eq!(health.due(10), Some(Kind::Full));
        health.next_full_at = 100;
        health.next_due_at = 5;
        assert_eq!(health.due(10), Some(Kind::Sample));
        health.next_due_at = 100;
        assert_eq!(health.due(10), None);
    }

    #[tokio::test]
    async fn the_pacer_spaces_checks() {
        let gate = Gate::new(200);
        let started = std::time::Instant::now();
        for _ in 0..11 {
            gate.admit().await;
        }
        // Ten intervals of 5 ms between eleven admissions.
        assert!(started.elapsed() >= Duration::from_millis(45));
    }
}
