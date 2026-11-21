//! Process-wide fetch, cache and readahead counters for `/metrics`.
//!
//! The read path spans four crates and the HTTP listener lives in a fifth, so
//! the counters sit in one registry every layer can reach without plumbing a
//! handle through each constructor. [`render`] writes them as Prometheus text.
//! Counters only ever rise; the in-flight figure is the one gauge.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

/// Upper bounds, in seconds, of the fetch-latency histogram buckets.
pub const LATENCY_BUCKETS: [f64; 10] = [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0, 60.0];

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
}

pub struct Telemetry {
    articles_requested: AtomicU64,
    articles_fetched: AtomicU64,
    articles_failed: AtomicU64,
    fetch_bytes: AtomicU64,
    latency_buckets: [AtomicU64; LATENCY_BUCKETS.len()],
    latency_count: AtomicU64,
    latency_sum_micros: AtomicU64,
    cache_hits: AtomicU64,
    cache_misses: AtomicU64,
    cache_evictions: AtomicU64,
    inflight: AtomicI64,
    readahead_plans: AtomicU64,
    readahead_segments: AtomicU64,
    providers: Mutex<BTreeMap<(String, ProviderOutcome), u64>>,
}

static GLOBAL: OnceLock<Telemetry> = OnceLock::new();

/// The process-wide registry.
pub fn global() -> &'static Telemetry {
    GLOBAL.get_or_init(Telemetry::new)
}

/// Holds one in-flight fetch; dropping it (finished or cancelled) releases it.
pub struct InflightGuard(&'static Telemetry);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Telemetry {
    fn new() -> Self {
        Telemetry {
            articles_requested: AtomicU64::new(0),
            articles_fetched: AtomicU64::new(0),
            articles_failed: AtomicU64::new(0),
            fetch_bytes: AtomicU64::new(0),
            latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_count: AtomicU64::new(0),
            latency_sum_micros: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            cache_evictions: AtomicU64::new(0),
            inflight: AtomicI64::new(0),
            readahead_plans: AtomicU64::new(0),
            readahead_segments: AtomicU64::new(0),
            providers: Mutex::new(BTreeMap::new()),
        }
    }

    /// An article fetch began. Hold the guard until it ends.
    pub fn fetch_started(&'static self) -> InflightGuard {
        self.articles_requested.fetch_add(1, Ordering::Relaxed);
        self.inflight.fetch_add(1, Ordering::Relaxed);
        InflightGuard(self)
    }

    /// A fetch produced `bytes` decoded bytes after `elapsed`.
    pub fn fetch_succeeded(&self, bytes: u64, elapsed: Duration) {
        self.articles_fetched.fetch_add(1, Ordering::Relaxed);
        self.fetch_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.observe_latency(elapsed);
    }

    /// A fetch ended in an error after `elapsed`.
    pub fn fetch_failed(&self, elapsed: Duration) {
        self.articles_failed.fetch_add(1, Ordering::Relaxed);
        self.observe_latency(elapsed);
    }

    fn observe_latency(&self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&self.latency_buckets) {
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

    pub fn provider_attempt(&self, provider: &str, outcome: ProviderOutcome) {
        let mut map = self.providers.lock().unwrap_or_else(|e| e.into_inner());
        *map.entry((provider.to_string(), outcome)).or_insert(0) += 1;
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

    pub fn snapshot(&self) -> TelemetrySnapshot {
        TelemetrySnapshot {
            articles_requested: self.articles_requested.load(Ordering::Relaxed),
            articles_fetched: self.articles_fetched.load(Ordering::Relaxed),
            articles_failed: self.articles_failed.load(Ordering::Relaxed),
            fetch_bytes: self.fetch_bytes.load(Ordering::Relaxed),
            latency_count: self.latency_count.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            cache_evictions: self.cache_evictions.load(Ordering::Relaxed),
            inflight: self.inflight.load(Ordering::Relaxed),
            readahead_plans: self.readahead_plans.load(Ordering::Relaxed),
            readahead_segments: self.readahead_segments.load(Ordering::Relaxed),
        }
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
        let mut counter = |name: &str, help: &str, value: u64| {
            let _ = write!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
            );
        };
        counter(
            "nzbvfs_articles_requested_total",
            "Article fetches requested from the NNTP providers.",
            s.articles_requested,
        );
        counter(
            "nzbvfs_articles_fetched_total",
            "Article fetches that returned decoded bytes.",
            s.articles_fetched,
        );
        counter(
            "nzbvfs_articles_failed_total",
            "Article fetches that ended in an error.",
            s.articles_failed,
        );
        counter(
            "nzbvfs_fetch_bytes_total",
            "Decoded article bytes fetched from the providers.",
            s.fetch_bytes,
        );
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
        let _ = write!(
            out,
            "# HELP nzbvfs_fetches_in_flight Article fetches running now.\n\
             # TYPE nzbvfs_fetches_in_flight gauge\n\
             nzbvfs_fetches_in_flight {}\n",
            s.inflight.max(0)
        );

        out.push_str(
            "# HELP nzbvfs_fetch_latency_seconds Time to fetch one article, across providers.\n\
             # TYPE nzbvfs_fetch_latency_seconds histogram\n",
        );
        let mut cumulative = 0u64;
        for (bound, bucket) in LATENCY_BUCKETS.iter().zip(&self.latency_buckets) {
            cumulative += bucket.load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "nzbvfs_fetch_latency_seconds_bucket{{le=\"{bound}\"}} {cumulative}"
            );
        }
        let _ = write!(
            out,
            "nzbvfs_fetch_latency_seconds_bucket{{le=\"+Inf\"}} {count}\n\
             nzbvfs_fetch_latency_seconds_sum {sum}\n\
             nzbvfs_fetch_latency_seconds_count {count}\n",
            count = s.latency_count,
            sum = self.latency_sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0,
        );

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
        out
    }
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Prometheus text for the global registry.
pub fn render() -> String {
    global().render()
}
