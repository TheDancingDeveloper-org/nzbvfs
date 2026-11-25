//! Per-indexer daily budget, enforced client-side and persisted (WI-4580).
//!
//! A call is reserved before it is made. An over-budget or backed-off indexer
//! is a typed error: nothing here sleeps. A reserved call counts even if it
//! then fails, because the indexer may have counted it. Counts reset at the
//! UTC day boundary; back-offs survive it. State is one JSON file, written
//! atomically on every change, so a restart keeps the day's spend.

use crate::error::{BudgetKind, IndexerError};
use crate::settings::{BudgetLimits, MAX_BACKOFF_SECS};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub fn system_clock() -> Clock {
    Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexerUsage {
    pub hits: u32,
    pub grabs: u32,
    pub backoff_until: Option<u64>,
}

/// Why an indexer was left out of a search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    BudgetExhausted { limit: u32 },
    BackedOff { until_unix: u64 },
}

/// Ids that got a hit, and the ids skipped with their reason.
pub type Reserved = (Vec<i64>, Vec<(i64, SkipReason)>);

#[derive(Debug, Default)]
struct State {
    day: u64,
    usage: BTreeMap<i64, IndexerUsage>,
}

pub struct BudgetStore {
    path: Option<PathBuf>,
    limits: BudgetLimits,
    clock: Clock,
    state: Mutex<State>,
}

impl BudgetStore {
    /// Memory only; for callers that do not need persistence and for tests.
    pub fn in_memory(limits: BudgetLimits, clock: Clock) -> Self {
        Self {
            path: None,
            limits,
            clock,
            state: Mutex::new(State::default()),
        }
    }

    /// Load `path` (a missing file is an empty budget). A file that cannot be
    /// read or parsed is an error: guessing would risk overspending.
    pub fn open(
        path: impl Into<PathBuf>,
        limits: BudgetLimits,
        clock: Clock,
    ) -> Result<Self, IndexerError> {
        let path = path.into();
        let state = match std::fs::read(&path) {
            Ok(b) => parse_state(&b)
                .map_err(|e| IndexerError::Store(format!("{}: {e}", path.display())))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
            Err(e) => return Err(IndexerError::Store(format!("{}: {e}", path.display()))),
        };
        Ok(Self {
            path: Some(path),
            limits,
            clock,
            state: Mutex::new(state),
        })
    }

    pub fn limits(&self) -> &BudgetLimits {
        &self.limits
    }

    pub fn now(&self) -> u64 {
        (self.clock)()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn roll(&self, st: &mut State) {
        let day = self.now() / 86_400;
        if st.day != day {
            st.day = day;
            for u in st.usage.values_mut() {
                u.hits = 0;
                u.grabs = 0;
            }
        }
    }

    fn check(&self, st: &State, id: i64, kind: BudgetKind) -> Result<(), SkipReason> {
        let u = st.usage.get(&id).copied().unwrap_or_default();
        if let Some(until) = u.backoff_until
            && until > self.now()
        {
            return Err(SkipReason::BackedOff { until_unix: until });
        }
        let (used, limit) = match kind {
            BudgetKind::Hits => (u.hits, self.limits.hits_for(id)),
            BudgetKind::Grabs => (u.grabs, self.limits.grabs_for(id)),
        };
        if used >= limit {
            return Err(SkipReason::BudgetExhausted { limit });
        }
        Ok(())
    }

    fn bump(st: &mut State, id: i64, kind: BudgetKind) {
        let u = st.usage.entry(id).or_default();
        match kind {
            BudgetKind::Hits => u.hits += 1,
            BudgetKind::Grabs => u.grabs += 1,
        }
    }

    /// Reserve one hit or grab for `id`, or say why not. Persisted.
    pub fn reserve(&self, id: i64, kind: BudgetKind) -> Result<(), IndexerError> {
        let mut st = self.lock();
        self.roll(&mut st);
        self.check(&st, id, kind)
            .map_err(|r| to_error(id, kind, r))?;
        Self::bump(&mut st, id, kind);
        self.persist(&st)
    }

    /// Reserve one hit for each id that can take it. Returns the reserved ids
    /// and the skipped ones with their reason.
    pub fn reserve_hits(&self, ids: &[i64]) -> Result<Reserved, IndexerError> {
        let mut st = self.lock();
        self.roll(&mut st);
        let (mut ok, mut skipped) = (Vec::new(), Vec::new());
        for &id in ids {
            match self.check(&st, id, BudgetKind::Hits) {
                Ok(()) => {
                    Self::bump(&mut st, id, BudgetKind::Hits);
                    ok.push(id);
                }
                Err(r) => skipped.push((id, r)),
            }
        }
        self.persist(&st)?;
        Ok((ok, skipped))
    }

    /// Back `id` off for `secs` (clamped). Returns the absolute time.
    pub fn back_off(&self, id: i64, secs: u64) -> Result<u64, IndexerError> {
        let until = self.now() + secs.min(MAX_BACKOFF_SECS);
        let mut st = self.lock();
        self.roll(&mut st);
        let u = st.usage.entry(id).or_default();
        u.backoff_until = Some(u.backoff_until.map_or(until, |c| c.max(until)));
        self.persist(&st)?;
        Ok(until)
    }

    pub fn usage(&self, id: i64) -> IndexerUsage {
        let mut st = self.lock();
        self.roll(&mut st);
        st.usage.get(&id).copied().unwrap_or_default()
    }

    /// Everything tracked, for the status API. Ids only: no secrets here.
    pub fn snapshot(&self) -> Vec<(i64, IndexerUsage)> {
        let mut st = self.lock();
        self.roll(&mut st);
        st.usage.iter().map(|(k, v)| (*k, *v)).collect()
    }

    fn persist(&self, st: &State) -> Result<(), IndexerError> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let mut idx = serde_json::Map::new();
        for (id, u) in &st.usage {
            idx.insert(
                id.to_string(),
                json!({"hits": u.hits, "grabs": u.grabs, "backoff_until": u.backoff_until}),
            );
        }
        let doc = json!({"version": 1, "day": st.day, "indexers": Value::Object(idx)});
        let tmp = path.with_extension("tmp");
        let write = || -> std::io::Result<()> {
            if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                std::fs::create_dir_all(dir)?;
            }
            std::fs::write(&tmp, serde_json::to_vec(&doc).unwrap_or_default())?;
            std::fs::rename(&tmp, path)
        };
        write().map_err(|e| IndexerError::Store(format!("{}: {e}", path.display())))
    }
}

fn to_error(id: i64, kind: BudgetKind, r: SkipReason) -> IndexerError {
    match r {
        SkipReason::BudgetExhausted { limit } => IndexerError::BudgetExhausted {
            indexer_id: id,
            kind,
            limit,
        },
        SkipReason::BackedOff { until_unix } => IndexerError::BackedOff {
            indexer_id: id,
            until_unix,
        },
    }
}

fn parse_state(bytes: &[u8]) -> Result<State, String> {
    let v: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let day = v.get("day").and_then(Value::as_u64).ok_or("no day field")?;
    let mut usage = BTreeMap::new();
    let map = v
        .get("indexers")
        .and_then(Value::as_object)
        .ok_or("no indexers object")?;
    for (k, u) in map {
        let id: i64 = k.parse().map_err(|_| format!("bad indexer id {k:?}"))?;
        let n = |f: &str| {
            u.get(f)
                .and_then(Value::as_u64)
                .map_or(0, |n| n.min(u32::MAX.into()) as u32)
        };
        usage.insert(
            id,
            IndexerUsage {
                hits: n("hits"),
                grabs: n("grabs"),
                backoff_until: u.get("backoff_until").and_then(Value::as_u64),
            },
        );
    }
    Ok(State { day, usage })
}
