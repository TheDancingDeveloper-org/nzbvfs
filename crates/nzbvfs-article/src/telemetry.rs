//! Process-wide fetch, cache and readahead counters for `/metrics`.
//!
//! The read path spans four crates and the HTTP listener lives in a fifth, so
//! the counters sit in one registry every layer can reach without plumbing a
//! handle through each constructor. [`render`] writes them as Prometheus text.
//! Counters only ever rise; the in-flight figure is the one gauge.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Upper bounds, in seconds, of the fetch-latency histogram buckets.
pub const LATENCY_BUCKETS: [f64; 10] = [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0, 60.0];

/// A timed stage of one read. Each is summed and counted, so a Prometheus
/// rate over `_sum` divided by `_count` gives the mean per stage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// yEnc decode of one article's raw ARTICLE reply.
    Decode,
    /// Writing one decoded article through to the segment cache.
    CacheInsert,
    /// Finding the article that covers a read's offset, including any
    /// neighbouring articles fetched because the estimate was one off.
    Locate,
}

impl Phase {
    const COUNT: usize = 3;

    fn index(self) -> usize {
        self as usize
    }

    fn label(self) -> &'static str {
        match self {
            Phase::Decode => "decode",
            Phase::CacheInsert => "cache_insert",
            Phase::Locate => "locate",
        }
    }
}

/// Which NNTP client served an article fetch (`NZBVFS_NNTP_CLIENT`). The
/// `nzbvfs_fetch_*` series carry it as the `client` label so an A/B run can
/// read both side by side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Client {
    Atlas,
    A4f,
    NzbNntp,
}

impl Client {
    const ALL: [Client; 3] = [Client::Atlas, Client::A4f, Client::NzbNntp];

    fn index(self) -> usize {
        self as usize
    }

    pub fn label(self) -> &'static str {
        match self {
            Client::Atlas => "atlas",
            Client::A4f => "a4f",
            Client::NzbNntp => "nzb-nntp",
        }
    }
}

/// Picks one counter out of a client's stats.
type Pick = fn(&ClientStats) -> &AtomicU64;

/// The fetch counters of one client.
struct ClientStats {
    requested: AtomicU64,
    fetched: AtomicU64,
    failed: AtomicU64,
    bytes: AtomicU64,
    buckets: [AtomicU64; LATENCY_BUCKETS.len()],
    latency_count: AtomicU64,
    latency_sum_micros: AtomicU64,
    inflight: AtomicI64,
}

impl ClientStats {
    fn new() -> Self {
        ClientStats {
            requested: AtomicU64::new(0),
            fetched: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_count: AtomicU64::new(0),
            latency_sum_micros: AtomicU64::new(0),
            inflight: AtomicI64::new(0),
        }
    }

    fn observe_latency(&self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&self.buckets) {
            if seconds <= *bound {
                bucket.fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        self.latency_sum_micros.fetch_add(
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

/// How one attempt against one provider ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProviderOutcome {
    Ok,
    Missing,
    Failed,
}

impl ProviderOutcome {
    fn label(self) -> &'static str {
        match self {
            ProviderOutcome::Ok => "ok",
            ProviderOutcome::Missing => "missing",
            ProviderOutcome::Failed => "failed",
        }
    }
}

/// A point-in-time copy of the scalar counters, for tests and callers that do
/// not want the text form.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TelemetrySnapshot {
    pub articles_requested: u64,
    pub articles_fetched: u64,
    pub articles_failed: u64,
    pub fetch_bytes: u64,
    pub latency_count: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cache_evictions: u64,
    pub inflight: i64,
    pub readahead_plans: u64,
    pub readahead_segments: u64,
    pub prefetch_useful: u64,
    pub prefetch_wasted: u64,
    pub read_wait_count: u64,
}

/// A latency histogram over [`LATENCY_BUCKETS`].
struct WaitHist {
    buckets: [AtomicU64; LATENCY_BUCKETS.len()],
    count: AtomicU64,
    sum_micros: AtomicU64,
}

impl WaitHist {
    fn new() -> Self {
        WaitHist {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_micros: AtomicU64::new(0),
        }
    }

    fn observe(&self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&self.buckets) {
            if seconds <= *bound {
                bucket.fetch_add(1, Ordering::Relaxed);
                break;
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

/// WI-4526: a point-in-time copy of the fetch-priority wrapper's accounting.
/// Class order is urgent, read-ahead, intake, background.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrioritySnapshot {
    /// Admitted (with the client) per class.
    pub inflight: [usize; 4],
    /// Waiting for admission per class (urgent never queues).
    pub queued: [usize; 4],
    pub slots: usize,
    pub reserve: usize,
    pub intake_min: usize,
    /// The read-ahead cap in force now (`slots`, or `slots - reserve` while
    /// an urgent request is in flight).
    pub cap: usize,
}

/// WI-4526: lanes of one NNTP server in use.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LaneSnapshot {
    pub lanes: usize,
    pub max_lanes: usize,
    pub stat_lanes: usize,
    pub max_stat_lanes: usize,
}

type PrioritySource = Arc<dyn Fn() -> PrioritySnapshot + Send + Sync>;
type LaneSource = Arc<dyn Fn() -> LaneSnapshot + Send + Sync>;

pub const PRIORITY_CLASSES: [&str; 4] = ["urgent", "readahead", "intake", "background"];

pub struct Telemetry {
    clients: [ClientStats; 3],
    /// WI-4526: the priority wrapper(s) whose gauges are exported.
    priority_sources: Mutex<Vec<PrioritySource>>,
    /// WI-4526: per NNTP server, its lane counts.
    lane_sources: Mutex<BTreeMap<String, LaneSource>>,
    /// Queue wait of the fetch-priority wrapper: urgent, then read-ahead.
    queue_wait: [WaitHist; 2],
    /// WI-4504: open to first byte, open to startup set complete.
    startup_wait: [WaitHist; 2],
    priority_promotions: AtomicU64,
    priority_cancellations: AtomicU64,
    /// WI-4678: hedged fetches issued, won by the hedge, and skipped by the cap.
    hedges: [AtomicU64; 3],
    pipeline_depths: Mutex<BTreeMap<u64, (String, usize)>>,
    /// WI-4524: size of the last STAT batch each lane sent.
    stat_batches: Mutex<BTreeMap<u64, (String, usize)>>,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    cache_evictions: AtomicU64,
    readahead_plans: AtomicU64,
    readahead_segments: AtomicU64,
    phase_micros: [AtomicU64; Phase::COUNT],
    phase_count: [AtomicU64; Phase::COUNT],
    locate_fetches: AtomicU64,
    prefetch_useful: AtomicU64,
    prefetch_wasted: AtomicU64,
    read_wait_micros: AtomicU64,
    read_wait_count: AtomicU64,
    providers: Mutex<BTreeMap<(String, ProviderOutcome), u64>>,
    /// WI-4522: per provider, its connection cap and the requests outstanding
    /// (queued or in flight) against it.
    provider_slots: Mutex<BTreeMap<String, (usize, Arc<AtomicUsize>)>>,
    /// WI-4519: article retries after a transient reply, by reason.
    retries: Mutex<BTreeMap<&'static str, u64>>,
    /// WI-5520: the connection budget, when one is configured.
    budget: Mutex<Option<Arc<crate::budget::SocketBudget>>>,
}

static GLOBAL: OnceLock<Telemetry> = OnceLock::new();

/// The process-wide registry.
pub fn global() -> &'static Telemetry {
    GLOBAL.get_or_init(Telemetry::new)
}

/// Holds one in-flight fetch; dropping it (finished or cancelled) releases it.
pub struct InflightGuard(&'static ClientStats);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Telemetry {
    fn new() -> Self {
        Telemetry {
            clients: [ClientStats::new(), ClientStats::new(), ClientStats::new()],
            priority_sources: Mutex::new(Vec::new()),
            lane_sources: Mutex::new(BTreeMap::new()),
            queue_wait: [WaitHist::new(), WaitHist::new()],
            startup_wait: [WaitHist::new(), WaitHist::new()],
            priority_promotions: AtomicU64::new(0),
            priority_cancellations: AtomicU64::new(0),
            hedges: [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
            pipeline_depths: Mutex::new(BTreeMap::new()),
            stat_batches: Mutex::new(BTreeMap::new()),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            cache_evictions: AtomicU64::new(0),
            readahead_plans: AtomicU64::new(0),
            readahead_segments: AtomicU64::new(0),
            phase_micros: std::array::from_fn(|_| AtomicU64::new(0)),
            phase_count: std::array::from_fn(|_| AtomicU64::new(0)),
            locate_fetches: AtomicU64::new(0),
            prefetch_useful: AtomicU64::new(0),
            prefetch_wasted: AtomicU64::new(0),
            read_wait_micros: AtomicU64::new(0),
            read_wait_count: AtomicU64::new(0),
            providers: Mutex::new(BTreeMap::new()),
            provider_slots: Mutex::new(BTreeMap::new()),
            retries: Mutex::new(BTreeMap::new()),
            budget: Mutex::new(None),
        }
    }

    /// WI-5520: export this connection budget's gauges
    /// (`nzbvfs_budget_*`). A later budget replaces it.
    pub fn register_budget(&self, budget: Arc<crate::budget::SocketBudget>) {
        *self.budget.lock().unwrap_or_else(|e| e.into_inner()) = Some(budget);
    }

    /// WI-4526: registers a priority wrapper's gauge source. Several wrappers
    /// are summed.
    pub fn register_priority(&self, source: PrioritySource) {
        self.priority_sources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(source);
    }

    /// WI-4526: registers a server's lane counts, exported as
    /// `nzbvfs_nntp_lanes{provider,kind}`. A later source with the same label
    /// replaces it.
    pub fn register_lanes(&self, provider: &str, source: LaneSource) {
        self.lane_sources
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(provider.to_string(), source);
    }

    /// The pipelined connection `connection` of `provider` has `depth`
    /// requests in flight now (`NZBVFS_NNTP_CLIENT=nzb-nntp`, WI-4496).
    pub fn pipeline_depth(&self, connection: u64, provider: &str, depth: usize) {
        let mut map = self
            .pipeline_depths
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.insert(connection, (provider.to_string(), depth));
    }

    /// Lane `connection` of `provider` sent a STAT batch of `size` (WI-4524).
    pub fn stat_batch(&self, connection: u64, provider: &str, size: usize) {
        let mut map = self.stat_batches.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(connection, (provider.to_string(), size));
    }

    /// The size of the last STAT batch lane `connection` sent, if it is open.
    pub fn stat_batch_of(&self, connection: u64) -> Option<usize> {
        let map = self.stat_batches.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&connection).map(|(_, size)| *size)
    }

    /// The pipelined connection `connection` closed.
    pub fn pipeline_closed(&self, connection: u64) {
        self.stat_batches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&connection);
        let mut map = self
            .pipeline_depths
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.remove(&connection);
    }

    /// Requests in flight on pipelined connection `connection`, if it is open.
    pub fn pipeline_depth_of(&self, connection: u64) -> Option<usize> {
        let map = self
            .pipeline_depths
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.get(&connection).map(|(_, depth)| *depth)
    }

    /// One pass through `phase` took `elapsed`.
    pub fn phase(&self, phase: Phase, elapsed: Duration) {
        let i = phase.index();
        self.phase_count[i].fetch_add(1, Ordering::Relaxed);
        self.phase_micros[i].fetch_add(
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// One article was fetched while locating a read's offset. A read that
    /// lands on its estimated article costs one; each extra step is a serial
    /// fetch the read waited for.
    pub fn locate_fetch(&self) {
        self.locate_fetches.fetch_add(1, Ordering::Relaxed);
    }

    /// A read waited `elapsed` for its articles (locate, including any fetch).
    pub fn read_wait(&self, elapsed: Duration) {
        self.read_wait_count.fetch_add(1, Ordering::Relaxed);
        self.read_wait_micros.fetch_add(
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// A prefetched article was later read by a reader.
    pub fn prefetch_useful(&self) {
        self.prefetch_useful.fetch_add(1, Ordering::Relaxed);
    }

    /// `n` prefetched articles were dropped or abandoned unread (a seek, a
    /// closed volume).
    pub fn prefetch_wasted(&self, n: u64) {
        self.prefetch_wasted.fetch_add(n, Ordering::Relaxed);
    }

    /// An article fetch began on `client`. Hold the guard until it ends.
    pub fn fetch_started(&'static self, client: Client) -> InflightGuard {
        let stats = &self.clients[client.index()];
        stats.requested.fetch_add(1, Ordering::Relaxed);
        stats.inflight.fetch_add(1, Ordering::Relaxed);
        InflightGuard(stats)
    }

    /// A fetch on `client` produced `bytes` decoded bytes after `elapsed`.
    pub fn fetch_succeeded(&self, client: Client, bytes: u64, elapsed: Duration) {
        let stats = &self.clients[client.index()];
        stats.fetched.fetch_add(1, Ordering::Relaxed);
        stats.bytes.fetch_add(bytes, Ordering::Relaxed);
        stats.observe_latency(elapsed);
    }

    /// A fetch on `client` ended in an error after `elapsed`.
    pub fn fetch_failed(&self, client: Client, elapsed: Duration) {
        let stats = &self.clients[client.index()];
        stats.failed.fetch_add(1, Ordering::Relaxed);
        stats.observe_latency(elapsed);
    }

    /// One article request retried after a transient failure.
    pub fn article_retry(&self, reason: &'static str) {
        let mut map = self.retries.lock().unwrap_or_else(|e| e.into_inner());
        *map.entry(reason).or_insert(0) += 1;
    }

    /// Retries so far for `reason`.
    pub fn article_retries(&self, reason: &str) -> u64 {
        let map = self.retries.lock().unwrap_or_else(|e| e.into_inner());
        map.get(reason).copied().unwrap_or(0)
    }

    pub fn provider_attempt(&self, provider: &str, outcome: ProviderOutcome) {
        let mut map = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        *map.entry((provider.to_string(), outcome)).or_insert(0) += 1;
    }

    /// How long one request waited in the fetch-priority wrapper before it
    /// was handed to the client, by class.
    pub fn queue_wait(&self, urgent: bool, elapsed: Duration) {
        self.queue_wait[usize::from(!urgent)].observe(elapsed);
    }

    /// WI-4504: a volume's first read returned its first byte `elapsed` after
    /// the open (`complete == false`), or its startup set finished
    /// (`complete == true`).
    pub fn startup_wait(&self, complete: bool, elapsed: Duration) {
        self.startup_wait[usize::from(complete)].observe(elapsed);
    }

    /// `(count, sum)` of one startup histogram.
    pub fn startup_wait_totals(&self, complete: bool) -> (u64, Duration) {
        let hist = &self.startup_wait[usize::from(complete)];
        (
            hist.count.load(Ordering::Relaxed),
            Duration::from_micros(hist.sum_micros.load(Ordering::Relaxed)),
        )
    }

    /// A queued read-ahead became urgent because a reader started waiting.
    pub fn priority_promotion(&self) {
        self.priority_promotions.fetch_add(1, Ordering::Relaxed);
    }

    /// A read-ahead request left the queue without being fetched.
    pub fn priority_cancellation(&self) {
        self.priority_cancellations.fetch_add(1, Ordering::Relaxed);
    }

    /// WI-4678: a second fetch of a blocked article was issued.
    pub fn hedge_issued(&self) {
        self.hedges[0].fetch_add(1, Ordering::Relaxed);
    }

    /// WI-4678: the hedge answered before the original fetch.
    pub fn hedge_won(&self) {
        self.hedges[1].fetch_add(1, Ordering::Relaxed);
    }

    /// WI-4678: a hedge was due but the rate cap refused it.
    pub fn hedge_capped(&self) {
        self.hedges[2].fetch_add(1, Ordering::Relaxed);
    }

    /// `(issued, won, capped)` hedges since start.
    pub fn hedge_counts(&self) -> (u64, u64, u64) {
        (
            self.hedges[0].load(Ordering::Relaxed),
            self.hedges[1].load(Ordering::Relaxed),
            self.hedges[2].load(Ordering::Relaxed),
        )
    }

    /// `(promotions, cancellations)` since start.
    pub fn priority_counts(&self) -> (u64, u64) {
        (
            self.priority_promotions.load(Ordering::Relaxed),
            self.priority_cancellations.load(Ordering::Relaxed),
        )
    }

    /// `(count, sum)` of the queue wait of one class.
    pub fn queue_wait_totals(&self, urgent: bool) -> (u64, Duration) {
        let hist = &self.queue_wait[usize::from(!urgent)];
        (
            hist.count.load(Ordering::Relaxed),
            Duration::from_micros(hist.sum_micros.load(Ordering::Relaxed)),
        )
    }

    pub fn cache_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub fn cache_miss(&self) {
        self.cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    pub fn cache_eviction(&self) {
        self.cache_evictions.fetch_add(1, Ordering::Relaxed);
    }

    /// A readahead window was planned.
    pub fn readahead_plan(&self) {
        self.readahead_plans.fetch_add(1, Ordering::Relaxed);
    }

    /// A planned readahead segment was taken up and fetched.
    pub fn readahead_segment_consumed(&self) {
        self.readahead_segments.fetch_add(1, Ordering::Relaxed);
    }

    /// A counter summed over every client.
    fn sum(&self, pick: impl Fn(&ClientStats) -> &AtomicU64) -> u64 {
        self.clients
            .iter()
            .map(|c| pick(c).load(Ordering::Relaxed))
            .sum()
    }

    /// Fetches begun on one client.
    pub fn client_requested(&self, client: Client) -> u64 {
        self.clients[client.index()]
            .requested
            .load(Ordering::Relaxed)
    }

    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            articles_requested: self.sum(|c| &c.requested),
            articles_fetched: self.sum(|c| &c.fetched),
            articles_failed: self.sum(|c| &c.failed),
            fetch_bytes: self.sum(|c| &c.bytes),
            latency_count: self.sum(|c| &c.latency_count),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_evictions: self.cache_evictions.load(Ordering::Relaxed),
            inflight: self
                .clients
                .iter()
                .map(|c| c.inflight.load(Ordering::Relaxed))
                .sum(),
            readahead_plans: self.readahead_plans.load(Ordering::Relaxed),
            readahead_segments: self.readahead_segments.load(Ordering::Relaxed),
            prefetch_useful: self.prefetch_useful.load(Ordering::Relaxed),
            prefetch_wasted: self.prefetch_wasted.load(Ordering::Relaxed),
            read_wait_count: self.read_wait_count.load(Ordering::Relaxed),
        }
    }

    /// WI-4522: registers a provider's outstanding-request gauge and its
    /// connection cap, exported as `nzbvfs_provider_in_flight` and
    /// `nzbvfs_provider_cap`. A later source with the same label replaces it.
    pub fn register_provider(&self, provider: &str, cap: usize, gauge: Arc<AtomicUsize>) {
        self.provider_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(provider.to_string(), (cap, gauge));
    }

    /// Every registered provider as `(name, cap, in_flight)`, by name.
    pub fn provider_slots_snapshot(&self) -> Vec<(String, usize, usize)> {
        let map = self
            .provider_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.iter()
            .map(|(name, (cap, gauge))| (name.clone(), *cap, gauge.load(Ordering::Relaxed)))
            .collect()
    }

    /// Requests outstanding against one provider now.
    pub fn provider_in_flight(&self, provider: &str) -> usize {
        let map = self
            .provider_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.get(provider)
            .map_or(0, |(_, gauge)| gauge.load(Ordering::Relaxed))
    }

    /// Attempts against one provider with one outcome.
    pub fn provider_count(&self, provider: &str, outcome: ProviderOutcome) -> u64 {
        let map = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&(provider.to_string(), outcome))
            .copied()
            .unwrap_or(0)
    }

    /// Prometheus text exposition of every counter here.
    pub fn render(&self) -> String {
        let s = self.snapshot();
        let mut out = String::new();
        let labelled: [(&str, &str, Pick); 4] = [
            (
                "nzbvfs_articles_requested_total",
                "Article fetches requested from the NNTP providers.",
                |c| &c.requested,
            ),
            (
                "nzbvfs_articles_fetched_total",
                "Article fetches that returned decoded bytes.",
                |c| &c.fetched,
            ),
            (
                "nzbvfs_articles_failed_total",
                "Article fetches that ended in an error.",
                |c| &c.failed,
            ),
            (
                "nzbvfs_fetch_bytes_total",
                "Decoded article bytes fetched from the providers.",
                |c| &c.bytes,
            ),
        ];
        for (name, help, pick) in labelled {
            let _ = write!(out, "# HELP {name} {help}\n# TYPE {name} counter\n");
            for client in Client::ALL {
                let value = pick(&self.clients[client.index()]).load(Ordering::Relaxed);
                let _ = writeln!(out, "{name}{{client=\"{}\"}} {value}", client.label());
            }
        }
        let mut counter = |name: &str, help: &str, value: u64| {
            let _ = write!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
            );
        };
        counter(
            "nzbvfs_cache_hits_total",
            "Segment reads served from the cache.",
            s.cache_hits,
        );
        counter(
            "nzbvfs_cache_misses_total",
            "Segment reads the cache could not serve.",
            s.cache_misses,
        );
        counter(
            "nzbvfs_cache_evictions_total",
            "Cached segments evicted to stay inside the budget.",
            s.cache_evictions,
        );
        counter(
            "nzbvfs_readahead_plans_total",
            "Readahead windows planned.",
            s.readahead_plans,
        );
        counter(
            "nzbvfs_readahead_segments_consumed_total",
            "Planned readahead segments taken up and fetched in the background.",
            s.readahead_segments,
        );
        counter(
            "nzbvfs_read_locate_fetches_total",
            "Articles fetched while locating read offsets; above the locate count, the surplus is serial walking.",
            self.locate_fetches.load(Ordering::Relaxed),
        );
        counter(
            "nzbvfs_prefetch_useful_total",
            "Prefetched articles a reader went on to read.",
            s.prefetch_useful,
        );
        counter(
            "nzbvfs_prefetch_wasted_total",
            "Prefetched articles abandoned unread (seek, closed volume).",
            s.prefetch_wasted,
        );
        let _ = write!(
            out,
            "# HELP nzbvfs_read_wait_seconds Time each read waited for its articles (sum and count).\n\
             # TYPE nzbvfs_read_wait_seconds summary\n\
             nzbvfs_read_wait_seconds_sum {}\n\
             nzbvfs_read_wait_seconds_count {}\n",
            self.read_wait_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            s.read_wait_count,
        );
        out.push_str(
            "# HELP nzbvfs_read_phase_seconds Time spent per read phase (sum and count).\n\
             # TYPE nzbvfs_read_phase_seconds summary\n",
        );
        for phase in [Phase::Decode, Phase::CacheInsert, Phase::Locate] {
            let i = phase.index();
            let _ = write!(
                out,
                "nzbvfs_read_phase_seconds_sum{{phase=\"{}\"}} {}\n\
                 nzbvfs_read_phase_seconds_count{{phase=\"{}\"}} {}\n",
                phase.label(),
                self.phase_micros[i].load(Ordering::Relaxed) as f64 / 1_000_000.0,
                phase.label(),
                self.phase_count[i].load(Ordering::Relaxed),
            );
        }
        out.push_str(
            "# HELP nzbvfs_fetches_in_flight Article fetches running now.\n\
             # TYPE nzbvfs_fetches_in_flight gauge\n",
        );
        for client in Client::ALL {
            let _ = writeln!(
                out,
                "nzbvfs_fetches_in_flight{{client=\"{}\"}} {}",
                client.label(),
                self.clients[client.index()]
                    .inflight
                    .load(Ordering::Relaxed)
                    .max(0)
            );
        }

        out.push_str(
            "# HELP nzbvfs_nntp_pipeline_depth Requests in flight on each pipelined NNTP connection.\n\
             # TYPE nzbvfs_nntp_pipeline_depth gauge\n",
        );
        {
            let map = self
                .pipeline_depths
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (connection, (provider, depth)) in map.iter() {
                let _ = writeln!(
                    out,
                    "nzbvfs_nntp_pipeline_depth{{client=\"{}\",provider=\"{}\",connection=\"{connection}\"}} {depth}",
                    Client::NzbNntp.label(),
                    escape_label(provider),
                );
            }
        }

        out.push_str(
            "# HELP nzbvfs_nntp_stat_batch STATs in the last batch each NNTP lane sent.\n\
             # TYPE nzbvfs_nntp_stat_batch gauge\n",
        );
        {
            let map = self.stat_batches.lock().unwrap_or_else(|e| e.into_inner());
            for (connection, (provider, size)) in map.iter() {
                let _ = writeln!(
                    out,
                    "nzbvfs_nntp_stat_batch{{client=\"{}\",provider=\"{}\",connection=\"{connection}\"}} {size}",
                    Client::NzbNntp.label(),
                    escape_label(provider),
                );
            }
        }

        out.push_str(
            "# HELP nzbvfs_priority_inflight Requests admitted to the client by the fetch-priority wrapper, by class.\n\
             # TYPE nzbvfs_priority_inflight gauge\n\
             # HELP nzbvfs_priority_queued Requests waiting in the fetch-priority wrapper for admission, by class.\n\
             # TYPE nzbvfs_priority_queued gauge\n\
             # HELP nzbvfs_priority_limit Fetch-priority limits: slots, reserve, intake_min and the read-ahead cap in force.\n\
             # TYPE nzbvfs_priority_limit gauge\n",
        );
        {
            let sources = self
                .priority_sources
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if !sources.is_empty() {
                let mut sum = PrioritySnapshot::default();
                for source in &sources {
                    let one = source();
                    for i in 0..4 {
                        sum.inflight[i] += one.inflight[i];
                        sum.queued[i] += one.queued[i];
                    }
                    sum.slots += one.slots;
                    sum.reserve += one.reserve;
                    sum.intake_min += one.intake_min;
                    sum.cap += one.cap;
                }
                for (i, class) in PRIORITY_CLASSES.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "nzbvfs_priority_inflight{{class=\"{class}\"}} {}",
                        sum.inflight[i]
                    );
                }
                for (i, class) in PRIORITY_CLASSES.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "nzbvfs_priority_queued{{class=\"{class}\"}} {}",
                        sum.queued[i]
                    );
                }
                for (kind, value) in [
                    ("slots", sum.slots),
                    ("reserve", sum.reserve),
                    ("intake_min", sum.intake_min),
                    ("cap", sum.cap),
                ] {
                    let _ = writeln!(out, "nzbvfs_priority_limit{{kind=\"{kind}\"}} {value}");
                }
            }
        }
        out.push_str(
            "# HELP nzbvfs_nntp_lanes NNTP lanes per server: open, the cap, those holding a STAT batch, and the STAT cap.\n\
             # TYPE nzbvfs_nntp_lanes gauge\n",
        );
        {
            let sources = self
                .lane_sources
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            for (provider, source) in sources.iter() {
                let lanes = source();
                let provider = escape_label(provider);
                for (kind, value) in [
                    ("open", lanes.lanes),
                    ("max", lanes.max_lanes),
                    ("stat", lanes.stat_lanes),
                    ("stat_max", lanes.max_stat_lanes),
                    ("article", lanes.lanes.saturating_sub(lanes.stat_lanes)),
                ] {
                    let _ = writeln!(
                        out,
                        "nzbvfs_nntp_lanes{{provider=\"{provider}\",kind=\"{kind}\"}} {value}"
                    );
                }
            }
        }

        out.push_str(
            "# HELP nzbvfs_fetch_latency_seconds Time to fetch one article, across providers.\n\
             # TYPE nzbvfs_fetch_latency_seconds histogram\n",
        );
        for client in Client::ALL {
            let stats = &self.clients[client.index()];
            let label = client.label();
            let mut cumulative = 0u64;
            for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&stats.buckets) {
                cumulative += bucket.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "nzbvfs_fetch_latency_seconds_bucket{{client=\"{label}\",le=\"{bound}\"}} {cumulative}"
                );
            }
            let count = stats.latency_count.load(Ordering::Relaxed);
            let _ = write!(
                out,
                "nzbvfs_fetch_latency_seconds_bucket{{client=\"{label}\",le=\"+Inf\"}} {count}\n\
                 nzbvfs_fetch_latency_seconds_sum{{client=\"{label}\"}} {sum}\n\
                 nzbvfs_fetch_latency_seconds_count{{client=\"{label}\"}} {count}\n",
                sum = stats.latency_sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            );
        }

        out.push_str(
            "# HELP nzbvfs_fetch_queue_wait_seconds Time a request waited in the fetch-priority queue, by class.\n\
             # TYPE nzbvfs_fetch_queue_wait_seconds histogram\n",
        );
        for (label, hist) in [
            ("urgent", &self.queue_wait[0]),
            ("readahead", &self.queue_wait[1]),
        ] {
            let mut cumulative = 0u64;
            for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&hist.buckets) {
                cumulative += bucket.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "nzbvfs_fetch_queue_wait_seconds_bucket{{class=\"{label}\",le=\"{bound}\"}} {cumulative}"
                );
            }
            let count = hist.count.load(Ordering::Relaxed);
            let _ = write!(
                out,
                "nzbvfs_fetch_queue_wait_seconds_bucket{{class=\"{label}\",le=\"+Inf\"}} {count}\n\
                 nzbvfs_fetch_queue_wait_seconds_sum{{class=\"{label}\"}} {sum}\n\
                 nzbvfs_fetch_queue_wait_seconds_count{{class=\"{label}\"}} {count}\n",
                sum = hist.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            );
        }
        for (name, help, hist) in [
            (
                "nzbvfs_open_to_first_byte_seconds",
                "Time from a volume's first read to its first byte.",
                &self.startup_wait[0],
            ),
            (
                "nzbvfs_open_to_startup_set_seconds",
                "Time from a volume's first read to its startup set being fetched.",
                &self.startup_wait[1],
            ),
        ] {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
            let mut cumulative = 0u64;
            for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&hist.buckets) {
                cumulative += bucket.load(Ordering::Relaxed);
                let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {cumulative}");
            }
            let count = hist.count.load(Ordering::Relaxed);
            let _ = write!(
                out,
                "{name}_bucket{{le=\"+Inf\"}} {count}\n{name}_sum {sum}\n{name}_count {count}\n",
                sum = hist.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
            );
        }
        let _ = write!(
            out,
            "# TYPE nzbvfs_fetch_priority_promotions_total counter\n\
             nzbvfs_fetch_priority_promotions_total {}\n\
             # TYPE nzbvfs_fetch_priority_cancellations_total counter\n\
             nzbvfs_fetch_priority_cancellations_total {}\n",
            self.priority_promotions.load(Ordering::Relaxed),
            self.priority_cancellations.load(Ordering::Relaxed),
        );
        let (hedge_issued, hedge_won, hedge_capped) = self.hedge_counts();
        let _ = write!(
            out,
            "# TYPE nzbvfs_hedge_issued_total counter\n\
             nzbvfs_hedge_issued_total {hedge_issued}\n\
             # TYPE nzbvfs_hedge_won_total counter\n\
             nzbvfs_hedge_won_total {hedge_won}\n\
             # TYPE nzbvfs_hedge_capped_total counter\n\
             nzbvfs_hedge_capped_total {hedge_capped}\n",
        );

        out.push_str(
            "# HELP nzbvfs_article_retries_total Article requests retried after a transient failure, by reason.\n\
             # TYPE nzbvfs_article_retries_total counter\n",
        );
        {
            let map = self.retries.lock().unwrap_or_else(|e| e.into_inner());
            // Always present, so a rate() over it is defined before the first retry.
            let mut reasons: BTreeMap<&str, u64> = map.iter().map(|(k, v)| (*k, *v)).collect();
            reasons.entry("timeout").or_insert(0);
            for (reason, count) in reasons {
                let _ = writeln!(
                    out,
                    "nzbvfs_article_retries_total{{reason=\"{}\"}} {count}",
                    escape_label(reason)
                );
            }
        }

        out.push_str(
            "# HELP nzbvfs_provider_fetches_total Fetch attempts per provider and outcome.\n\
             # TYPE nzbvfs_provider_fetches_total counter\n",
        );
        let map = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        for ((provider, outcome), count) in map.iter() {
            let _ = writeln!(
                out,
                "nzbvfs_provider_fetches_total{{provider=\"{}\",outcome=\"{}\"}} {count}",
                escape_label(provider),
                outcome.label()
            );
        }
        drop(map);
        out.push_str(
            "# HELP nzbvfs_provider_in_flight Requests outstanding (queued or on the wire) per provider.\n\
             # TYPE nzbvfs_provider_in_flight gauge\n",
        );
        let slots = self
            .provider_slots
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (provider, (_, gauge)) in slots.iter() {
            let _ = writeln!(
                out,
                "nzbvfs_provider_in_flight{{provider=\"{}\"}} {}",
                escape_label(provider),
                gauge.load(Ordering::Relaxed)
            );
        }
        out.push_str(
            "# HELP nzbvfs_provider_cap Connection cap per provider (80% of the account allowance in direct mode).\n\
             # TYPE nzbvfs_provider_cap gauge\n",
        );
        for (provider, (cap, _)) in slots.iter() {
            let _ = writeln!(
                out,
                "nzbvfs_provider_cap{{provider=\"{}\"}} {cap}",
                escape_label(provider)
            );
        }
        let budget = self
            .budget
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(budget) = budget {
            budget.render(&mut out);
        }
        out
    }
}

pub(crate) fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Prometheus text for the global registry.
pub fn render() -> String {
    global().render()
}

#[cfg(test)]
mod gauge_tests {
    use super::*;

    #[test]
    fn priority_and_lane_gauges_are_exposed_with_low_cardinality_labels() {
        let t = Telemetry::new();
        t.register_priority(Arc::new(|| PrioritySnapshot {
            inflight: [1, 2, 3, 4],
            queued: [0, 5, 6, 7],
            slots: 40,
            reserve: 4,
            intake_min: 10,
            cap: 36,
        }));
        t.register_lanes(
            "news.example:563",
            Arc::new(|| LaneSnapshot {
                lanes: 30,
                max_lanes: 40,
                stat_lanes: 8,
                max_stat_lanes: 10,
            }),
        );
        let text = t.render();
        for line in [
            "nzbvfs_priority_inflight{class=\"urgent\"} 1",
            "nzbvfs_priority_inflight{class=\"readahead\"} 2",
            "nzbvfs_priority_inflight{class=\"intake\"} 3",
            "nzbvfs_priority_inflight{class=\"background\"} 4",
            "nzbvfs_priority_queued{class=\"urgent\"} 0",
            "nzbvfs_priority_queued{class=\"readahead\"} 5",
            "nzbvfs_priority_queued{class=\"intake\"} 6",
            "nzbvfs_priority_queued{class=\"background\"} 7",
            "nzbvfs_priority_limit{kind=\"slots\"} 40",
            "nzbvfs_priority_limit{kind=\"reserve\"} 4",
            "nzbvfs_priority_limit{kind=\"intake_min\"} 10",
            "nzbvfs_priority_limit{kind=\"cap\"} 36",
            "nzbvfs_nntp_lanes{provider=\"news.example:563\",kind=\"open\"} 30",
            "nzbvfs_nntp_lanes{provider=\"news.example:563\",kind=\"stat\"} 8",
            "nzbvfs_nntp_lanes{provider=\"news.example:563\",kind=\"article\"} 22",
            "nzbvfs_nntp_lanes{provider=\"news.example:563\",kind=\"stat_max\"} 10",
            "# TYPE nzbvfs_priority_inflight gauge",
            "# TYPE nzbvfs_priority_queued gauge",
            "# TYPE nzbvfs_priority_limit gauge",
            "# TYPE nzbvfs_nntp_lanes gauge",
        ] {
            assert!(text.contains(line), "missing {line:?} in:\n{text}");
        }
    }
}
