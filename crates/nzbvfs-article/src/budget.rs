//! Connection budget (WI-5520, ED-11): an elastic per-server socket limit
//! that follows the grant nzbvault's arbiter gives the engine.
//!
//! nzbvault splits each provider account's connections between the
//! streaming engine (this process) and the verifier. nzbvfs reports how many
//! sockets it wants per server (its *demand*) and opens at most as many as
//! it is *granted*. [`SocketBudget`] is the in-process half of that:
//!
//! * **Gate.** Every NNTP request to a budgeted server first takes a permit
//!   from that server's gate ([`SocketBudget::acquire`]). At most `grant`
//!   permits are out at once, and a request holds one Atlas connection while
//!   it holds a permit, so the sockets in use never exceed the grant.
//! * **Order.** Waiting requests are admitted by class, strictly:
//!   [`FetchClass::Urgent`] first, then read-ahead, then intake, then
//!   background, oldest first within a class. Intake and background only get
//!   what urgent and read-ahead work leave.
//! * **Elastic.** A rising grant admits waiters at once; Atlas opens a new
//!   socket only when no idle one is left. A falling grant admits nothing
//!   until requests finish, and idle sockets above the grant are closed
//!   (in-flight requests are never cut off).
//! * **Demand.** Per server: urgent and read-ahead requests in flight and
//!   queued at the gate, plus a small keep-warm while a reader was active in
//!   the last few seconds, capped at the server's configured connections.
//!   Intake requests add up to an intake cap (`NZBVFS_BUDGET_INTAKE_MAX`,
//!   default 16; they still queue behind urgent and read-ahead at the gate).
//!   Background never counts, except that while it has work and no reader
//!   does the server asks for a trickle of one socket, so a grant that
//!   follows demand cannot starve it forever.
//!
//! The budget client in `nzbvfs-ready` reports the demand and applies the
//! grants. Without a budget (no `NZBVFS_BUDGET_URL`) no gate exists and the
//! pool behaves as before.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::priority::FetchClass;

/// Sockets added to a server's demand while a reader was active lately, so a
/// stream's next read finds a socket granted.
pub const KEEP_WARM: usize = 2;
/// How long after the last urgent or read-ahead request a server still
/// counts as active (keep-warm and demand reports).
pub const ACTIVE_LINGER: Duration = Duration::from_secs(5);
/// The default floor grant per server when nzbvault cannot be reached.
pub const DEFAULT_FLOOR: usize = 8;
/// The default most sockets intake work adds to a server's demand
/// (`NZBVFS_BUDGET_INTAKE_MAX`).
pub const DEFAULT_INTAKE_CAP: usize = 16;

/// The sockets behind one server's gate (the Atlas pool), so the budget can
/// count them and close idle ones when the grant falls.
pub trait IdleSockets: Send + Sync {
    /// Sockets open now, in use or idle.
    fn open(&self) -> usize;
    /// Close the idle sockets; sockets in use stay open.
    fn close_idle(&self);
}

/// Where the grants in force came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrantSource {
    /// No answer from nzbvault yet: the floor.
    Startup,
    /// nzbvault's arbiter.
    Arbiter,
    /// nzbvault unreachable or refusing the contract: the floor.
    Floor,
}

impl GrantSource {
    fn label(self) -> &'static str {
        match self {
            GrantSource::Startup => "startup",
            GrantSource::Arbiter => "arbiter",
            GrantSource::Floor => "floor",
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            1 => GrantSource::Arbiter,
            2 => GrantSource::Floor,
            _ => GrantSource::Startup,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            GrantSource::Startup => 0,
            GrantSource::Arbiter => 1,
            GrantSource::Floor => 2,
        }
    }
}

fn class_index(class: FetchClass) -> usize {
    match class {
        FetchClass::Urgent => 0,
        FetchClass::Readahead => 1,
        FetchClass::Intake => 2,
        FetchClass::Background => 3,
    }
}

/// Classes that count as engine demand: urgent and read-ahead.
fn counts_as_demand(class: usize) -> bool {
    class < 2
}

struct Waiter {
    granted: AtomicBool,
    wake: Notify,
}

#[derive(Default)]
struct GateState {
    grant: usize,
    in_use: [usize; 4],
    queues: [VecDeque<Arc<Waiter>>; 4],
    peak_in_use: usize,
    last_active: Option<Instant>,
}

impl GateState {
    fn total_in_use(&self) -> usize {
        self.in_use.iter().sum()
    }

    /// Admit waiters while permits are below the grant, highest class first.
    fn pump(&mut self) {
        while self.total_in_use() < self.grant {
            let Some(class) = (0..4).find(|&c| !self.queues[c].is_empty()) else {
                break;
            };
            let waiter = self.queues[class].pop_front().expect("non-empty queue");
            self.in_use[class] += 1;
            waiter.granted.store(true, Ordering::SeqCst);
            waiter.wake.notify_one();
        }
        self.peak_in_use = self.peak_in_use.max(self.total_in_use());
    }

    fn demand(&self, ceiling: usize, intake_cap: usize, now: Instant) -> usize {
        let busy: usize = (0..4)
            .filter(|&c| counts_as_demand(c))
            .map(|c| self.in_use[c] + self.queues[c].len())
            .sum();
        let reader_active = busy > 0 || self.lingering(now);
        let warm = if reader_active { KEEP_WARM } else { 0 };
        // Intake asks for up to `intake_cap` sockets of its own; it still
        // queues behind urgent and read-ahead at the gate, and nzbvault
        // arbitrates the grant.
        let intake_class = class_index(FetchClass::Intake);
        let intake = (self.in_use[intake_class] + self.queues[intake_class].len()).min(intake_cap);
        // Background (and intake with a cap of 0) never adds demand of its
        // own, but while it has work and no reader does it asks for a
        // trickle of one socket, or a grant that follows demand would starve
        // it forever.
        let trickle = usize::from(self.housekeeping() > 0);
        (busy + warm + intake).max(trickle).min(ceiling)
    }

    /// Intake and background requests in flight or queued.
    fn housekeeping(&self) -> usize {
        (2..4).map(|c| self.in_use[c] + self.queues[c].len()).sum()
    }

    fn lingering(&self, now: Instant) -> bool {
        self.last_active
            .is_some_and(|at| now.saturating_duration_since(at) < ACTIVE_LINGER)
    }

    fn active_at(&self, now: Instant) -> bool {
        self.housekeeping() > 0
            || (0..4)
                .filter(|&c| counts_as_demand(c))
                .any(|c| self.in_use[c] + self.queues[c].len() > 0)
            || self
                .last_active
                .is_some_and(|at| now.saturating_duration_since(at) < ACTIVE_LINGER)
    }
}

struct Gate {
    label: String,
    ceiling: usize,
    state: Mutex<GateState>,
    sockets: Option<Arc<dyn IdleSockets>>,
}

impl Gate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Close idle sockets when more are open than the grant allows.
    fn trim(&self) {
        let Some(sockets) = &self.sockets else {
            return;
        };
        let grant = self.lock().grant;
        // Atlas never opens more than the ceiling, so a grant at or above it
        // needs no trimming (and no count).
        if grant < self.ceiling && sockets.open() > grant {
            sockets.close_idle();
        }
    }
}

/// One server's numbers, for metrics and tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerBudget {
    pub server: String,
    /// The server's configured connections: demand and grant never exceed it.
    pub ceiling: usize,
    pub grant: usize,
    pub demand: usize,
    /// Permits out now (requests holding a socket).
    pub in_use: usize,
    /// Most permits ever out at once.
    pub peak_in_use: usize,
    /// Requests waiting at the gate, by class (urgent, read-ahead, intake,
    /// background).
    pub waiting: [usize; 4],
    /// Sockets open (in use or idle), when the pool can say.
    pub open: Option<usize>,
}

/// The per-server socket budget. Cheap to share: hold it in an `Arc`.
pub struct SocketBudget {
    floor: usize,
    /// Most sockets intake work adds to a server's demand.
    intake_cap: AtomicUsize,
    gates: Mutex<BTreeMap<String, Arc<Gate>>>,
    source: AtomicU8,
    /// Bumped when demand rises past the grant, so the budget client reports
    /// at once instead of on its next tick.
    demand_signal: Mutex<u64>,
    demand_cond: Condvar,
    reports: AtomicU64,
    report_failures: AtomicU64,
}

impl std::fmt::Debug for SocketBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SocketBudget")
            .field("floor", &self.floor)
            .field("source", &self.source())
            .finish_non_exhaustive()
    }
}

impl SocketBudget {
    /// A budget whose grants start at `floor` per server (at least 1) until
    /// nzbvault answers.
    pub fn new(floor: usize) -> Self {
        SocketBudget {
            floor: floor.max(1),
            intake_cap: AtomicUsize::new(DEFAULT_INTAKE_CAP),
            gates: Mutex::new(BTreeMap::new()),
            source: AtomicU8::new(GrantSource::Startup.as_u8()),
            demand_signal: Mutex::new(0),
            demand_cond: Condvar::new(),
            reports: AtomicU64::new(0),
            report_failures: AtomicU64::new(0),
        }
    }

    pub fn floor(&self) -> usize {
        self.floor
    }

    /// Most sockets intake work adds to a server's demand (still capped at
    /// the server's ceiling). 0 keeps the old trickle of one socket.
    pub fn set_intake_cap(&self, cap: usize) {
        self.intake_cap.store(cap, Ordering::Relaxed);
    }

    pub fn intake_cap(&self) -> usize {
        self.intake_cap.load(Ordering::Relaxed)
    }

    pub fn source(&self) -> GrantSource {
        GrantSource::from_u8(self.source.load(Ordering::Relaxed))
    }

    fn gates(&self) -> MutexGuard<'_, BTreeMap<String, Arc<Gate>>> {
        self.gates.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn gate(&self, server: &str) -> Option<Arc<Gate>> {
        self.gates().get(server).cloned()
    }

    /// Put `server` under the budget with `ceiling` configured connections.
    /// Its grant starts at the floor (or the current fallback). `sockets`
    /// lets the budget count and close the server's idle sockets.
    pub fn register(&self, server: &str, ceiling: usize, sockets: Option<Arc<dyn IdleSockets>>) {
        let ceiling = ceiling.max(1);
        let gate = Arc::new(Gate {
            label: server.to_string(),
            ceiling,
            state: Mutex::new(GateState {
                grant: self.floor.min(ceiling),
                ..GateState::default()
            }),
            sockets,
        });
        self.gates().insert(server.to_string(), gate);
    }

    /// The servers under the budget, in name order.
    pub fn servers(&self) -> Vec<String> {
        self.gates().keys().cloned().collect()
    }

    /// Wait for a permit to use one socket of `server`, at `class`'s place in
    /// the order. `None` when `server` is not under the budget (no gate).
    /// Dropping the future while it waits gives its place up.
    pub async fn acquire(&self, server: &str, class: FetchClass) -> Option<BudgetPermit> {
        let gate = self.gate(server)?;
        let class = class_index(class);
        let waiter = Arc::new(Waiter {
            granted: AtomicBool::new(false),
            wake: Notify::new(),
        });
        let starved = {
            let mut state = gate.lock();
            if counts_as_demand(class) {
                state.last_active = Some(Instant::now());
            }
            state.queues[class].push_back(waiter.clone());
            state.pump();
            !waiter.granted.load(Ordering::SeqCst)
        };
        if starved {
            self.signal_demand();
        }
        let pending = Pending {
            gate: gate.clone(),
            class,
            waiter: waiter.clone(),
            done: false,
        };
        while !waiter.granted.load(Ordering::SeqCst) {
            waiter.wake.notified().await;
        }
        let mut pending = pending;
        pending.done = true;
        Some(BudgetPermit { gate, class })
    }

    /// Per-server demand now, and whether any server is active (a reader is
    /// working or was in the last [`ACTIVE_LINGER`]).
    pub fn demand(&self) -> (BTreeMap<String, usize>, bool) {
        self.demand_at(Instant::now())
    }

    pub fn demand_at(&self, now: Instant) -> (BTreeMap<String, usize>, bool) {
        let gates: Vec<Arc<Gate>> = self.gates().values().cloned().collect();
        let intake_cap = self.intake_cap();
        let mut out = BTreeMap::new();
        let mut active = false;
        for gate in gates {
            let state = gate.lock();
            active |= state.active_at(now);
            out.insert(
                gate.label.clone(),
                state.demand(gate.ceiling, intake_cap, now),
            );
        }
        (out, active)
    }

    /// Whether some active server is granted less than it wants.
    pub fn starved(&self) -> bool {
        let now = Instant::now();
        let intake_cap = self.intake_cap();
        let gates: Vec<Arc<Gate>> = self.gates().values().cloned().collect();
        gates.iter().any(|gate| {
            let state = gate.lock();
            state.demand(gate.ceiling, intake_cap, now) > state.grant
        })
    }

    /// Set `server`'s grant (capped at its ceiling) from the arbiter. Waiters
    /// are admitted at once when it rises; idle sockets above it are closed
    /// when it falls. Unknown servers are ignored.
    pub fn set_grant(&self, server: &str, grant: usize) {
        if let Some(gate) = self.gate(server) {
            {
                let mut state = gate.lock();
                state.grant = grant.min(gate.ceiling);
                state.pump();
            }
            gate.trim();
        }
    }

    /// Record where the grants in force came from.
    pub fn set_source(&self, source: GrantSource) {
        self.source.store(source.as_u8(), Ordering::Relaxed);
    }

    /// nzbvault cannot be reached (or refused the contract): every server
    /// falls back to the floor.
    pub fn fall_back_to_floor(&self) {
        for server in self.servers() {
            self.set_grant(&server, self.floor);
        }
        self.set_source(GrantSource::Floor);
    }

    /// Count a demand report: `ok` when nzbvault took it.
    pub fn record_report(&self, ok: bool) {
        self.reports.fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.report_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn signal_demand(&self) {
        let mut generation = self.demand_signal.lock().unwrap_or_else(|e| e.into_inner());
        *generation += 1;
        self.demand_cond.notify_all();
    }

    /// The current demand-signal generation, for [`Self::wait_demand`].
    pub fn demand_generation(&self) -> u64 {
        *self.demand_signal.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Block the calling (non-async) thread until demand rises past a grant
    /// after generation `seen`, or `timeout` passes. `true` when signalled.
    pub fn wait_demand(&self, seen: u64, timeout: Duration) -> bool {
        let guard = self.demand_signal.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .demand_cond
            .wait_timeout_while(guard, timeout, |generation| *generation == seen)
            .unwrap_or_else(|e| e.into_inner());
        *guard != seen
    }

    /// Every server's numbers now.
    pub fn snapshot(&self) -> Vec<ServerBudget> {
        let now = Instant::now();
        let gates: Vec<Arc<Gate>> = self.gates().values().cloned().collect();
        gates
            .iter()
            .map(|gate| {
                let state = gate.lock();
                let snapshot = ServerBudget {
                    server: gate.label.clone(),
                    ceiling: gate.ceiling,
                    grant: state.grant,
                    demand: state.demand(gate.ceiling, self.intake_cap(), now),
                    in_use: state.total_in_use(),
                    peak_in_use: state.peak_in_use,
                    waiting: std::array::from_fn(|c| state.queues[c].len()),
                    open: None,
                };
                drop(state);
                ServerBudget {
                    open: gate.sockets.as_ref().map(|s| s.open()),
                    ..snapshot
                }
            })
            .collect()
    }

    /// Prometheus text for the budget's gauges and counters.
    pub fn render(&self, out: &mut String) {
        out.push_str(
            "# HELP nzbvfs_budget_demand Sockets nzbvfs asks nzbvault for, per server (urgent + read-ahead + keep-warm).\n\
             # TYPE nzbvfs_budget_demand gauge\n\
             # HELP nzbvfs_budget_grant Sockets nzbvfs may use, per server (the arbiter's grant, or the floor).\n\
             # TYPE nzbvfs_budget_grant gauge\n\
             # HELP nzbvfs_budget_sockets Sockets per server: in use (holding a permit) and open (in use or idle).\n\
             # TYPE nzbvfs_budget_sockets gauge\n\
             # HELP nzbvfs_budget_waiting Requests waiting at a server's budget gate, by class.\n\
             # TYPE nzbvfs_budget_waiting gauge\n\
             # HELP nzbvfs_budget_source Where the grants in force came from (1 for the current source).\n\
             # TYPE nzbvfs_budget_source gauge\n\
             # HELP nzbvfs_budget_reports_total Demand reports sent to nzbvault, and those that failed.\n\
             # TYPE nzbvfs_budget_reports_total counter\n",
        );
        for server in self.snapshot() {
            let name = crate::telemetry::escape_label(&server.server);
            let _ = writeln!(
                out,
                "nzbvfs_budget_demand{{server=\"{name}\"}} {}",
                server.demand
            );
            let _ = writeln!(
                out,
                "nzbvfs_budget_grant{{server=\"{name}\"}} {}",
                server.grant
            );
            let _ = writeln!(
                out,
                "nzbvfs_budget_sockets{{server=\"{name}\",state=\"in_use\"}} {}",
                server.in_use
            );
            if let Some(open) = server.open {
                let _ = writeln!(
                    out,
                    "nzbvfs_budget_sockets{{server=\"{name}\",state=\"open\"}} {open}"
                );
            }
            for (class, waiting) in crate::telemetry::PRIORITY_CLASSES
                .iter()
                .zip(server.waiting)
            {
                let _ = writeln!(
                    out,
                    "nzbvfs_budget_waiting{{server=\"{name}\",class=\"{class}\"}} {waiting}"
                );
            }
        }
        let now = self.source();
        for source in [
            GrantSource::Startup,
            GrantSource::Arbiter,
            GrantSource::Floor,
        ] {
            let _ = writeln!(
                out,
                "nzbvfs_budget_source{{source=\"{}\"}} {}",
                source.label(),
                u8::from(source == now)
            );
        }
        let _ = writeln!(
            out,
            "nzbvfs_budget_reports_total{{result=\"ok\"}} {}",
            self.reports.load(Ordering::Relaxed) - self.report_failures.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "nzbvfs_budget_reports_total{{result=\"failed\"}} {}",
            self.report_failures.load(Ordering::Relaxed)
        );
    }
}

/// A queued request's place; dropping it before it is granted leaves the
/// queue, dropping it after (cancelled between grant and return) gives the
/// permit back.
struct Pending {
    gate: Arc<Gate>,
    class: usize,
    waiter: Arc<Waiter>,
    done: bool,
}

impl Drop for Pending {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        {
            let mut state = self.gate.lock();
            if self.waiter.granted.load(Ordering::SeqCst) {
                state.in_use[self.class] -= 1;
                state.pump();
            } else {
                let waiter = &self.waiter;
                state.queues[self.class].retain(|w| !Arc::ptr_eq(w, waiter));
            }
        }
        self.gate.trim();
    }
}

/// One socket's worth of a server's grant; dropping it gives it back.
pub struct BudgetPermit {
    gate: Arc<Gate>,
    class: usize,
}

impl Drop for BudgetPermit {
    fn drop(&mut self) {
        {
            let mut state = self.gate.lock();
            state.in_use[self.class] -= 1;
            if counts_as_demand(self.class) {
                state.last_active = Some(Instant::now());
            }
            state.pump();
        }
        self.gate.trim();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Sockets {
        open: AtomicUsize,
        closes: AtomicUsize,
    }

    impl IdleSockets for Sockets {
        fn open(&self) -> usize {
            self.open.load(Ordering::SeqCst)
        }
        fn close_idle(&self) {
            self.closes.fetch_add(1, Ordering::SeqCst);
            self.open.store(0, Ordering::SeqCst);
        }
    }

    fn spawn_acquire(
        budget: &Arc<SocketBudget>,
        class: FetchClass,
        order: &Arc<Mutex<Vec<&'static str>>>,
        name: &'static str,
    ) -> tokio::task::JoinHandle<BudgetPermit> {
        let budget = budget.clone();
        let order = order.clone();
        tokio::spawn(async move {
            let permit = budget.acquire("s", class).await.unwrap();
            order.lock().unwrap().push(name);
            permit
        })
    }

    #[tokio::test]
    async fn permits_never_exceed_the_grant_and_follow_it_up() {
        let budget = Arc::new(SocketBudget::new(2));
        budget.register("s", 10, None);
        let order = Arc::new(Mutex::new(Vec::new()));
        let tasks: Vec<_> = (0..5)
            .map(|_| spawn_acquire(&budget, FetchClass::Urgent, &order, "u"))
            .collect();
        tokio::task::yield_now().await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        let snap = &budget.snapshot()[0];
        assert_eq!((snap.in_use, snap.waiting[0]), (2, 3));
        // Demand counts in-flight plus queued, plus keep-warm.
        assert_eq!(snap.demand, 5 + KEEP_WARM);
        budget.set_grant("s", 4);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(budget.snapshot()[0].in_use, 4);
        budget.set_grant("s", 50);
        let permits: Vec<_> = futures_join(tasks).await;
        let snap = &budget.snapshot()[0];
        assert_eq!(snap.grant, 10, "capped at the ceiling");
        assert_eq!(snap.in_use, 5);
        drop(permits);
        assert_eq!(budget.snapshot()[0].in_use, 0);
    }

    async fn futures_join<T>(tasks: Vec<tokio::task::JoinHandle<T>>) -> Vec<T> {
        let mut out = Vec::new();
        for task in tasks {
            out.push(task.await.unwrap());
        }
        out
    }

    #[tokio::test]
    async fn urgent_goes_before_readahead_and_intake_and_background_take_the_rest() {
        let budget = Arc::new(SocketBudget::new(1));
        budget.register("s", 10, None);
        let order = Arc::new(Mutex::new(Vec::new()));
        // One socket, held.
        let holder = budget.acquire("s", FetchClass::Readahead).await.unwrap();
        let bg = spawn_acquire(&budget, FetchClass::Background, &order, "bg");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let intake = spawn_acquire(&budget, FetchClass::Intake, &order, "intake");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let ra = spawn_acquire(&budget, FetchClass::Readahead, &order, "ra");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let urgent = spawn_acquire(&budget, FetchClass::Urgent, &order, "urgent");
        tokio::time::sleep(Duration::from_millis(5)).await;
        // Intake counts (up to its cap); background does not.
        assert_eq!(budget.snapshot()[0].demand, 4 + KEEP_WARM);
        drop(holder);
        for task in [urgent, ra, intake, bg] {
            drop(task.await.unwrap());
        }
        assert_eq!(*order.lock().unwrap(), vec!["urgent", "ra", "intake", "bg"]);
    }

    #[tokio::test]
    async fn a_falling_grant_admits_nothing_new_and_closes_idle_sockets() {
        let budget = Arc::new(SocketBudget::new(4));
        let sockets = Arc::new(Sockets {
            open: AtomicUsize::new(4),
            closes: AtomicUsize::new(0),
        });
        budget.register("s", 8, Some(sockets.clone()));
        let a = budget.acquire("s", FetchClass::Urgent).await.unwrap();
        let b = budget.acquire("s", FetchClass::Urgent).await.unwrap();
        budget.set_grant("s", 1);
        // Four open, grant one: the idle ones are closed at once.
        assert_eq!(sockets.closes.load(Ordering::SeqCst), 1);
        sockets.open.store(2, Ordering::SeqCst); // the two in use remain
        let order = Arc::new(Mutex::new(Vec::new()));
        let c = spawn_acquire(&budget, FetchClass::Urgent, &order, "c");
        tokio::time::sleep(Duration::from_millis(5)).await;
        drop(a);
        tokio::time::sleep(Duration::from_millis(5)).await;
        // One in use and a grant of one: c still waits, and the socket a
        // freed is closed as idle.
        assert!(order.lock().unwrap().is_empty());
        assert!(sockets.closes.load(Ordering::SeqCst) >= 2);
        drop(b);
        let c = c.await.unwrap();
        assert_eq!(budget.snapshot()[0].in_use, 1);
        drop(c);
    }

    #[tokio::test]
    async fn a_cancelled_waiter_leaves_the_queue() {
        let budget = Arc::new(SocketBudget::new(1));
        budget.register("s", 4, None);
        let held = budget.acquire("s", FetchClass::Urgent).await.unwrap();
        let waiting = {
            let budget = budget.clone();
            tokio::spawn(async move { budget.acquire("s", FetchClass::Readahead).await })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(budget.snapshot()[0].waiting[1], 1);
        waiting.abort();
        let _ = waiting.await;
        assert_eq!(budget.snapshot()[0].waiting[1], 0);
        drop(held);
        assert_eq!(budget.snapshot()[0].in_use, 0);
    }

    #[test]
    fn demand_lingers_then_lapses_and_unknown_servers_have_no_gate() {
        let budget = SocketBudget::new(8);
        budget.register("s", 3, None);
        let (demand, active) = budget.demand_at(Instant::now());
        assert_eq!((demand["s"], active), (0, false));
        {
            let gate = budget.gate("s").unwrap();
            gate.lock().last_active = Some(Instant::now());
        }
        let (demand, active) = budget.demand_at(Instant::now());
        assert_eq!((demand["s"], active), (KEEP_WARM, true));
        let later = Instant::now() + ACTIVE_LINGER + Duration::from_millis(1);
        let (demand, active) = budget.demand_at(later);
        assert_eq!((demand["s"], active), (0, false));
        // The floor is capped at the ceiling.
        assert_eq!(budget.snapshot()[0].grant, 3);
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert!(
            rt.block_on(budget.acquire("other", FetchClass::Urgent))
                .is_none()
        );
    }

    #[tokio::test]
    async fn housekeeping_alone_asks_for_a_trickle_of_one_socket() {
        let budget = Arc::new(SocketBudget::new(1));
        budget.register("s", 4, None);
        budget.set_grant("s", 0);
        let order = Arc::new(Mutex::new(Vec::new()));
        let bg = spawn_acquire(&budget, FetchClass::Background, &order, "bg");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (demand, active) = budget.demand();
        assert_eq!((demand["s"], active), (1, true));
        budget.set_grant("s", 1);
        drop(bg.await.unwrap());
        assert_eq!(budget.demand().0["s"], 0);
    }

    #[tokio::test]
    async fn intake_demand_scales_to_its_cap_and_still_yields_at_the_gate() {
        let budget = Arc::new(SocketBudget::new(1));
        budget.register("s", 20, None);
        budget.set_grant("s", 0);
        let order = Arc::new(Mutex::new(Vec::new()));
        let intake: Vec<_> = (0..6)
            .map(|_| spawn_acquire(&budget, FetchClass::Intake, &order, "intake"))
            .collect();
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(budget.intake_cap(), DEFAULT_INTAKE_CAP);
        assert_eq!(budget.demand().0["s"], 6);
        budget.set_intake_cap(4);
        assert_eq!(budget.demand().0["s"], 4);
        budget.set_intake_cap(0);
        assert_eq!(budget.demand().0["s"], 1, "a cap of 0 is the old trickle");
        budget.set_intake_cap(16);
        // Urgent and read-ahead still go first at the gate.
        let ra = spawn_acquire(&budget, FetchClass::Readahead, &order, "ra");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let urgent = spawn_acquire(&budget, FetchClass::Urgent, &order, "urgent");
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(budget.demand().0["s"], 2 + KEEP_WARM + 6);
        budget.set_grant("s", 2);
        drop(urgent.await.unwrap());
        drop(ra.await.unwrap());
        for task in intake {
            drop(task.await.unwrap());
        }
        let order = order.lock().unwrap();
        assert_eq!(order[..2], ["urgent", "ra"]);
        assert_eq!(order.len(), 8);
    }

    #[test]
    fn a_starved_request_wakes_the_reporter() {
        let budget = Arc::new(SocketBudget::new(1));
        budget.register("s", 4, None);
        budget.set_grant("s", 0);
        let seen = budget.demand_generation();
        assert!(!budget.wait_demand(seen, Duration::from_millis(1)));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let b = budget.clone();
        let waiter = std::thread::spawn(move || b.wait_demand(seen, Duration::from_secs(5)));
        rt.block_on(async {
            let _ = tokio::time::timeout(
                Duration::from_millis(50),
                budget.acquire("s", FetchClass::Urgent),
            )
            .await;
        });
        assert!(waiter.join().unwrap());
        assert!(budget.starved() || budget.snapshot()[0].waiting[0] == 0);
    }

    #[test]
    fn metrics_name_demand_grant_and_sockets_per_server() {
        let budget = SocketBudget::new(8);
        budget.register(
            "news:563",
            20,
            Some(Arc::new(Sockets {
                open: AtomicUsize::new(3),
                closes: AtomicUsize::new(0),
            })),
        );
        budget.set_source(GrantSource::Arbiter);
        budget.record_report(true);
        budget.record_report(false);
        let mut text = String::new();
        budget.render(&mut text);
        for line in [
            "nzbvfs_budget_demand{server=\"news:563\"} 0",
            "nzbvfs_budget_grant{server=\"news:563\"} 8",
            "nzbvfs_budget_sockets{server=\"news:563\",state=\"in_use\"} 0",
            "nzbvfs_budget_sockets{server=\"news:563\",state=\"open\"} 3",
            "nzbvfs_budget_waiting{server=\"news:563\",class=\"urgent\"} 0",
            "nzbvfs_budget_source{source=\"arbiter\"} 1",
            "nzbvfs_budget_source{source=\"floor\"} 0",
            "nzbvfs_budget_reports_total{result=\"ok\"} 1",
            "nzbvfs_budget_reports_total{result=\"failed\"} 1",
        ] {
            assert!(text.contains(line), "missing {line}:\n{text}");
        }
    }
}
