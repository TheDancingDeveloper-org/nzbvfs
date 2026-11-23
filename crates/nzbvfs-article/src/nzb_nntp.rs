//! An [`crate::ArticleSource`] over rustnzb's pipelined NNTP client
//! (`nzb-nntp`, from the rustnzb monorepo), selected with
//! `NZBVFS_NNTP_CLIENT=nzb-nntp` (WI-4496).
//!
//! It mirrors [`crate::AtlasArticleSource`] and [`crate::A4fArticleSource`]:
//! one provider after another by ascending `priority`, the same miss cache,
//! counters and error mapping, the same yEnc decode and CRC rule. What differs
//! is the transport. The other clients spend one round trip per article per
//! connection, so a provider's per-article latency caps a stream at
//! `connections / latency`. Here each connection keeps up to `depth` `ARTICLE`
//! commands in flight (`NZBVFS_NNTP_PIPELINE`, default 4), which is how
//! rustnzb reaches its throughput on the same providers.
//!
//! # How pipelining is shared
//!
//! `nzb_nntp::Pipeline` pipelines the requests of one caller on one
//! connection. A fetch here is one article for one caller, so a "lane" owns a
//! connection and its `Pipeline` and serves a queue shared by all callers of
//! that provider: concurrent fetches land on whichever lanes have room, up to
//! `depth` in flight per lane. Lanes are opened on demand up to the
//! provider's `connections` and close after a quiet spell.
//!
//! # Desync is an error, never bytes
//!
//! NNTP replies are matched to requests by order alone. A server that
//! answers out of order, a lost reply or a stray line would hand one caller
//! another article's bytes. Every `220` reply therefore carries its message-id
//! and the lane checks it against the request it is answering. A mismatch (or,
//! when more than one request is in flight, a reply that names no id) fails
//! every request on that connection with a `Protocol` error and discards the
//! connection. Nothing is decoded from a reply that was not verified.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use atlas::config::UsenetServer;
use nzb_nntp::pipeline::Pipeline;
use nzb_nntp::{ConnectionPool, NntpError, ServerConfig};
use tokio::sync::{Notify, oneshot};

use crate::Presence;
use crate::atlas::{SizeHint, SourceConfig, article_body};
use crate::error::ArticleError;
use crate::metrics::{ArticleMetrics, Metrics};
use crate::miss::{Clock, MissCache};
use crate::priority::{FetchClass, current_class};
use crate::telemetry::{self, Client, Phase, ProviderOutcome};
use crate::yenc::{Decoded, decode_article};

/// How many `ARTICLE` commands one connection keeps in flight unless
/// `NZBVFS_NNTP_PIPELINE` says otherwise: rustnzb's own default.
pub const DEFAULT_PIPELINE_DEPTH: usize = 4;

/// The deepest pipeline accepted. nzb-nntp's depth is a `u8`.
const MAX_PIPELINE_DEPTH: usize = 64;

/// How many `STAT` commands one lane sends before reading their replies unless
/// `NZBVFS_NNTP_STAT_DEPTH` says otherwise. A STAT reply is one short status
/// line, so this is far deeper than the BODY pipeline (WI-4525).
pub const DEFAULT_STAT_DEPTH: usize = 64;

/// The deepest STAT batch accepted: nzb-nntp's own batch limit.
const MAX_STAT_DEPTH: usize = 100;

/// After this many ranked STAT batches a waiting Background STAT goes next,
/// even while intake is queued (WI-4529 review: no starvation).
const BG_AFTER_RANKED: usize = 4;

/// A lane with nothing to do for this long gives its connection back.
const LANE_IDLE: Duration = Duration::from_secs(30);

/// A request is replayed on a fresh connection this many times when its
/// connection dies under it. A verified desync is never replayed.
const MAX_REPLAYS: u8 = 1;

/// nzb-nntp's penalty lengths (`server.rs`): a server that rejects the
/// credentials or cannot be reached is left alone this long.
const PENALTY_AUTH: Duration = Duration::from_secs(10 * 60);
const PENALTY_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Direct mode takes this share of each account's `connections` allowance, as
/// the nntp-proxy renderer did (WI-4522).
const CAP_PERCENT: u32 = 80;

/// A provider's connection cap in direct mode: 80% of its allowance, at least
/// one.
pub fn direct_cap(connections: u32) -> u32 {
    (connections.saturating_mul(CAP_PERCENT) / 100).max(1)
}

/// The servers with each `connections` allowance cut to its [`direct_cap`].
/// Credentials are carried through untouched and never formatted.
pub fn apply_direct_caps(servers: &[UsenetServer]) -> Vec<UsenetServer> {
    servers
        .iter()
        .map(|server| {
            let mut capped = server.clone();
            capped.connections = Some(direct_cap(server.connections()));
            capped
        })
        .collect()
}

static NEXT_LANE: AtomicU64 = AtomicU64::new(1);

/// What one request ends in, before the decode.
enum Reply {
    /// The whole `ARTICLE` reply (headers, blank line, body), message-id
    /// verified against the request.
    Article(Vec<u8>),
    /// The server answered `430`.
    Missing,
    /// `STAT` answered `223`.
    Present,
    Failed(ArticleError),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Article,
    Stat,
}

struct Job {
    kind: Kind,
    /// The id as asked, without angle brackets.
    id: String,
    /// The class of the caller (WI-4529): STATs are ranked and capped by it.
    class: FetchClass,
    reply: oneshot::Sender<Reply>,
    replays: u8,
}

/// One provider: its pool, the queue its lanes share, and the lane count.
struct Mux {
    label: String,
    pool: ConnectionPool,
    queue: Mutex<VecDeque<Job>>,
    wake: Notify,
    /// Requests submitted and not yet answered (queued or in flight). Shared
    /// with telemetry as `nzbvfs_provider_in_flight`.
    outstanding: Arc<AtomicUsize>,
    /// The STATs among `outstanding` (WI-4524). A STAT batch needs a lane to
    /// itself, so they ask for `stat_depth`-sized lanes, up to the STAT cap.
    stats_outstanding: AtomicUsize,
    /// Lanes holding a STAT batch now, and the most that may (WI-4524 review:
    /// a quarter of `max_lanes`, at least 1), so ARTICLE work always has lanes.
    stat_lanes: AtomicUsize,
    max_stat_lanes: usize,
    /// Of `stat_lanes`, those holding Background STATs, and the most that may
    /// (WI-4529: half of `max_stat_lanes`), so Intake STATs always have lanes.
    bg_stat_lanes: AtomicUsize,
    max_bg_stat_lanes: usize,
    /// Ranked STAT batches started since a Background one last was. At
    /// `BG_AFTER_RANKED` a waiting Background STAT is due whatever intake
    /// does, so constant intake cannot starve it.
    ranked_since_bg: AtomicUsize,
    /// The most STATs one lane sends in a batch.
    stat_depth: usize,
    /// Until when the server is penalised (auth failure, unreachable).
    penalty_until: Mutex<Option<Instant>>,
    clock: Arc<dyn Clock>,
    lanes: AtomicUsize,
    max_lanes: usize,
    depth: usize,
    connect_timeout: Duration,
    body_deadline: Duration,
}

impl Mux {
    fn submit(self: &Arc<Self>, job: Job) {
        if job.kind == Kind::Stat {
            self.stats_outstanding.fetch_add(1, Ordering::AcqRel);
        }
        self.queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(job);
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        self.ensure_lane();
        self.wake.notify_one();
    }

    /// Opens another lane when the lanes there are cannot hold what is
    /// outstanding, or when there are none.
    fn ensure_lane(self: &Arc<Self>) {
        loop {
            let lanes = self.lanes.load(Ordering::Acquire);
            let outstanding = self.outstanding.load(Ordering::Acquire);
            let stats = self.stats_outstanding.load(Ordering::Acquire);
            // Articles share a lane `depth` deep; STATs are batched per lane
            // and may hold only `max_stat_lanes` of them, so the rest stay
            // free for ARTICLE work.
            let stat_lanes = stats.div_ceil(self.stat_depth).min(self.max_stat_lanes);
            let wanted = (outstanding - stats.min(outstanding)).div_ceil(self.depth) + stat_lanes;
            if lanes >= self.max_lanes || (lanes > 0 && wanted <= lanes) {
                return;
            }
            if self
                .lanes
                .compare_exchange(lanes, lanes + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                tokio::spawn(lane(self.clone()));
                return;
            }
        }
    }

    fn penalize(&self, error: &ArticleError) {
        let length = match error {
            ArticleError::Auth => PENALTY_AUTH,
            _ => PENALTY_TIMEOUT,
        };
        let until = self.clock.now() + length;
        let mut slot = self.penalty_until.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none_or(|current| current < until) {
            log::warn!(
                "nzb-nntp: server {} penalised for {}s ({})",
                self.label,
                length.as_secs(),
                match error {
                    ArticleError::Auth => "auth",
                    _ => "unreachable",
                }
            );
            *slot = Some(until);
        }
    }

    fn is_penalised(&self) -> bool {
        let slot = self.penalty_until.lock().unwrap_or_else(|e| e.into_inner());
        slot.is_some_and(|until| self.clock.now() < until)
    }

    fn queue_len(&self) -> usize {
        self.queue.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// The next job a lane may take. A STAT runs alone, so it is taken only
    /// when the lane has nothing in flight and fewer than `max_stat_lanes`
    /// lanes hold STATs (the claim is released with `release_stat`); an
    /// article only while there is room. A job that cannot be taken is
    /// skipped, so ARTICLEs queued behind STATs still get lanes. Jobs whose
    /// caller has gone are dropped here.
    fn take(&self, in_flight: usize) -> Option<Job> {
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        // WI-4529: Background STATs yield to queued non-Background STATs,
        // but only as far as those need the lanes: a free STAT lane beyond
        // the ranked batches' need, or a Background STAT that is due after
        // `BG_AFTER_RANKED` ranked batches, is not held back.
        let ranked = queue
            .iter()
            .filter(|job| {
                job.kind == Kind::Stat
                    && job.class != FetchClass::Background
                    && !job.reply.is_closed()
            })
            .count();
        let ranked_needs = ranked.div_ceil(self.stat_depth);
        let spare_lane =
            self.stat_lanes.load(Ordering::Acquire) + ranked_needs < self.max_stat_lanes;
        let bg_due = self.ranked_since_bg.load(Ordering::Acquire) >= BG_AFTER_RANKED;
        let ranked_waiting = ranked > 0 && !spare_lane && !bg_due;
        let mut i = 0;
        while i < queue.len() {
            if queue[i].reply.is_closed() {
                if let Some(gone) = queue.remove(i) {
                    self.forget(&gone);
                }
                continue;
            }
            let ok = match queue[i].kind {
                Kind::Article => in_flight < self.depth,
                Kind::Stat => {
                    let class = queue[i].class;
                    in_flight == 0
                        && !(class == FetchClass::Background && ranked_waiting)
                        && self.claim_stat(class)
                }
            };
            if ok {
                if queue[i].kind == Kind::Stat {
                    if queue[i].class == FetchClass::Background {
                        self.ranked_since_bg.store(0, Ordering::Release);
                    } else {
                        self.ranked_since_bg.fetch_add(1, Ordering::AcqRel);
                    }
                }
                return queue.remove(i);
            }
            i += 1;
        }
        None
    }

    fn claim_stat(&self, class: FetchClass) -> bool {
        if class == FetchClass::Background && !self.claim_bg_stat() {
            return false;
        }
        if self.claim_any_stat() {
            return true;
        }
        if class == FetchClass::Background {
            self.bg_stat_lanes.fetch_sub(1, Ordering::AcqRel);
        }
        false
    }

    fn claim_bg_stat(&self) -> bool {
        let mut held = self.bg_stat_lanes.load(Ordering::Acquire);
        while held < self.max_bg_stat_lanes {
            match self.bg_stat_lanes.compare_exchange(
                held,
                held + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => held = now,
            }
        }
        false
    }

    fn claim_any_stat(&self) -> bool {
        let mut held = self.stat_lanes.load(Ordering::Acquire);
        while held < self.max_stat_lanes {
            match self.stat_lanes.compare_exchange(
                held,
                held + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => held = now,
            }
        }
        false
    }

    fn release_stat(&self, class: FetchClass) {
        if class == FetchClass::Background {
            self.bg_stat_lanes.fetch_sub(1, Ordering::AcqRel);
        }
        self.stat_lanes.fetch_sub(1, Ordering::AcqRel);
        // A STAT the cap held back may be takeable now.
        self.wake.notify_one();
    }

    /// Up to `max` further STATs from the queue, for a lane that is about to
    /// pipeline them with the one it already holds. Ranked (non-Background)
    /// STATs go first; Background ones only when `fill_background`. Articles are left in
    /// place; jobs whose caller has gone are dropped.
    fn take_stats(&self, max: usize, fill_background: bool) -> Vec<Job> {
        let mut taken = Vec::new();
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        // WI-4529: non-Background STATs first, then Background ones.
        for background in [false, true]
            .into_iter()
            .take(1 + usize::from(fill_background))
        {
            let mut i = 0;
            while taken.len() < max && i < queue.len() {
                if queue[i].reply.is_closed() {
                    if let Some(gone) = queue.remove(i) {
                        self.forget(&gone);
                    }
                    continue;
                }
                if queue[i].kind == Kind::Stat
                    && (queue[i].class == FetchClass::Background) == background
                {
                    if let Some(job) = queue.remove(i) {
                        taken.push(job);
                    }
                    continue;
                }
                i += 1;
            }
        }
        taken
    }

    /// How many STATs one lane sends in a batch: the STATs waiting spread
    /// over the lanes that may hold them, at most `stat_depth`.
    fn stat_batch(&self) -> usize {
        let queued = self.stats_outstanding.load(Ordering::Acquire);
        queued
            .div_ceil(self.max_stat_lanes)
            .clamp(1, self.stat_depth)
    }

    fn requeue_front(&self, job: Job) {
        self.queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_front(job);
    }

    /// Takes a job that will not be answered out of the counts.
    fn forget(&self, job: &Job) {
        self.outstanding.fetch_sub(1, Ordering::AcqRel);
        if job.kind == Kind::Stat {
            self.stats_outstanding.fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn finish(&self, job: Job, reply: Reply) {
        self.forget(&job);
        let _ = job.reply.send(reply);
    }
}

/// Why a lane stopped using its connection.
enum Stop {
    /// Idle: the connection is healthy and goes back to the pool.
    Idle,
    /// The connection is unusable and is discarded.
    Broken,
}

async fn lane(mux: Arc<Mux>) {
    let id = NEXT_LANE.fetch_add(1, Ordering::Relaxed);
    let telemetry = telemetry::global();

    // Wait for the first request before opening a connection, so a lane that
    // was opened for a job another lane took costs nothing.
    let first = loop {
        let woken = mux.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        if let Some(job) = mux.take(0) {
            break Some(job);
        }
        if tokio::time::timeout(LANE_IDLE, woken).await.is_err() {
            break None;
        }
    };
    let Some(first) = first else {
        retire(&mux);
        return;
    };

    let acquired = tokio::time::timeout(mux.connect_timeout, mux.pool.acquire()).await;
    let mut pooled = match acquired {
        Ok(Ok(pooled)) => pooled,
        Ok(Err(error)) => {
            let error = classify(&error, &mux.label);
            if matches!(error, ArticleError::Auth | ArticleError::Timeout) {
                mux.penalize(&error);
            }
            release_if_stat(&mux, &first);
            mux.finish(first, Reply::Failed(error));
            fail_queue_if_last(&mux);
            retire(&mux);
            return;
        }
        Err(_) => {
            mux.penalize(&ArticleError::Timeout);
            release_if_stat(&mux, &first);
            mux.finish(first, Reply::Failed(ArticleError::Timeout));
            fail_queue_if_last(&mux);
            retire(&mux);
            return;
        }
    };

    let stop = serve(&mux, &mut pooled.conn, id, first).await;
    telemetry.pipeline_closed(id);
    match stop {
        Stop::Idle => mux.pool.release(pooled),
        Stop::Broken => mux.pool.discard(pooled),
    }
    retire(&mux);
}

/// Gives back the STAT-lane claim a job carries when its lane never used it.
fn release_if_stat(mux: &Mux, job: &Job) {
    if job.kind == Kind::Stat {
        mux.release_stat(job.class);
    }
}

/// A lane that could not get a connection is the only way the queue gets
/// answered if no other lane exists: fail what is waiting rather than leave it
/// to its deadline.
fn fail_queue_if_last(mux: &Arc<Mux>) {
    if mux.lanes.load(Ordering::Acquire) > 1 {
        return;
    }
    let drained: Vec<Job> = mux
        .queue
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .drain(..)
        .collect();
    for job in drained {
        mux.finish(job, Reply::Failed(ArticleError::Timeout));
    }
}

/// Leaves the lane count, and opens a replacement if work arrived meanwhile.
fn retire(mux: &Arc<Mux>) {
    mux.lanes.fetch_sub(1, Ordering::AcqRel);
    if mux.queue_len() > 0 {
        mux.ensure_lane();
        mux.wake.notify_one();
    }
}

/// Runs one connection until it is idle or broken.
async fn serve(
    mux: &Arc<Mux>,
    conn: &mut nzb_nntp::NntpConnection,
    lane_id: u64,
    first: Job,
) -> Stop {
    let telemetry = telemetry::global();
    let mut pipe = Pipeline::new(mux.depth.min(u8::MAX as usize) as u8);
    let mut in_flight: VecDeque<(u64, Job)> = VecDeque::with_capacity(mux.depth);
    let mut next_tag = 0u64;
    let mut carry = Some(first);

    'serve: loop {
        // A STAT has the connection to itself.
        if in_flight.is_empty()
            && carry.as_ref().is_some_and(|job| job.kind == Kind::Stat)
            && let Some(job) = carry.take()
        {
            let claim_class = job.class;
            let mut batch = vec![job];
            // A lane that holds a ranked STAT is not padded with Background
            // ones: they would only delay the next ranked STAT for a lane.
            let fill = claim_class == FetchClass::Background;
            batch.extend(mux.take_stats(mux.stat_batch() - 1, fill));
            telemetry.stat_batch(lane_id, &mux.label, batch.len());
            let broken = if batch.len() == 1 {
                let job = batch.remove(0);
                let reply = stat(conn, &job.id, mux.body_deadline).await;
                let broken = matches!(&reply, Reply::Failed(_)) && !conn_ok(conn);
                finish_stat(mux, job, reply, broken);
                broken
            } else {
                stat_batch(mux, conn, batch).await
            };
            mux.release_stat(claim_class);
            if broken {
                return Stop::Broken;
            }
            carry = mux.take(0);
            if carry.is_none() && !idle_wait(mux, &mut carry).await {
                return Stop::Idle;
            }
            continue;
        }

        // Fill the pipeline.
        loop {
            let job = match carry.take() {
                Some(job) if job.kind == Kind::Article => Some(job),
                Some(job) => {
                    // A STAT behind in-flight articles waits its turn.
                    mux.release_stat(job.class);
                    mux.requeue_front(job);
                    None
                }
                None => mux.take(in_flight.len()),
            };
            let Some(job) = job else { break };
            if job.kind == Kind::Stat {
                // A STAT is never pipelined as an ARTICLE: its reply would come
                // back as article bytes. With nothing in flight it takes the
                // connection alone (the branch above); otherwise it waits.
                if in_flight.is_empty() {
                    carry = Some(job);
                    continue 'serve;
                }
                mux.release_stat(job.class);
                mux.requeue_front(job);
                break;
            }
            if in_flight.len() >= mux.depth {
                mux.requeue_front(job);
                break;
            }
            pipe.submit(job.id.clone(), next_tag);
            in_flight.push_back((next_tag, job));
            next_tag += 1;
        }
        if in_flight.is_empty() {
            telemetry.pipeline_depth(lane_id, &mux.label, 0);
            if idle_wait(mux, &mut carry).await {
                continue;
            }
            return Stop::Idle;
        }
        telemetry.pipeline_depth(lane_id, &mux.label, in_flight.len());

        let sent = tokio::time::timeout(mux.body_deadline, pipe.flush_sends(conn)).await;
        let received = match sent {
            Ok(Ok(())) => tokio::time::timeout(mux.body_deadline, pipe.receive_one(conn))
                .await
                .map_err(|_| ()),
            Ok(Err(error)) => Ok(Err(error)),
            Err(_) => Err(()),
        };

        let result = match received {
            Ok(Ok(Some(result))) => result,
            Ok(Ok(None)) => continue,
            Ok(Err(error)) => {
                break_all(mux, &mut in_flight, classify(&error, &mux.label), true);
                return Stop::Broken;
            }
            Err(_) => {
                break_all(mux, &mut in_flight, ArticleError::Timeout, true);
                return Stop::Broken;
            }
        };

        let Some((tag, job)) = in_flight.pop_front() else {
            return Stop::Broken;
        };
        if tag != result.request.tag || job.id != strip(&result.request.message_id) {
            // The pipeline's own bookkeeping disagrees with ours.
            let detail = format!("{}: pipeline bookkeeping lost its place ", mux.label);
            mux.finish(
                job,
                Reply::Failed(ArticleError::Protocol {
                    detail: detail.clone(),
                }),
            );
            break_all(
                mux,
                &mut in_flight,
                ArticleError::Protocol { detail },
                false,
            );
            return Stop::Broken;
        }

        match result.result {
            Ok(response) => {
                let named = reply_id(&response.message);
                let expected = &job.id;
                let verified = match named {
                    Some(named) => named == expected.as_str(),
                    // Nothing to check against; only safe with one request on
                    // the wire, where there is nothing to be confused with.
                    None => in_flight.is_empty() && mux.depth == 1,
                };
                if !verified {
                    let got = named.unwrap_or("(none)");
                    let detail = format!(
                        "{}: pipelined reply desynchronised: asked for <{expected}>, got <{got}>",
                        mux.label
                    );
                    mux.finish(
                        job,
                        Reply::Failed(ArticleError::Protocol {
                            detail: detail.clone(),
                        }),
                    );
                    break_all(
                        mux,
                        &mut in_flight,
                        ArticleError::Protocol { detail },
                        false,
                    );
                    return Stop::Broken;
                }
                match response.data {
                    Some(data) => mux.finish(job, Reply::Article(data)),
                    None => mux.finish(
                        job,
                        Reply::Failed(ArticleError::Protocol {
                            detail: format!("{}: 220 reply without a body", mux.label),
                        }),
                    ),
                }
            }
            Err(NntpError::ArticleNotFound(_)) => mux.finish(job, Reply::Missing),
            Err(error) => {
                let mapped = classify(&error, &mux.label);
                let fatal = !conn_ok(conn);
                if fatal && replayable(&error) && job.replays < MAX_REPLAYS {
                    mux.requeue_front(Job {
                        replays: job.replays + 1,
                        ..job
                    });
                } else {
                    mux.finish(job, Reply::Failed(mapped.clone()));
                }
                if fatal {
                    break_all(mux, &mut in_flight, mapped, true);
                    return Stop::Broken;
                }
            }
        }
        carry = None;
    }
}

/// Waits for work with nothing in flight. False once idle for too long.
async fn idle_wait(mux: &Arc<Mux>, carry: &mut Option<Job>) -> bool {
    let deadline = tokio::time::Instant::now() + LANE_IDLE;
    loop {
        let woken = mux.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        if let Some(job) = mux.take(0) {
            *carry = Some(job);
            return true;
        }
        if tokio::time::timeout_at(deadline, woken).await.is_err() {
            return false;
        }
    }
}

/// The connection died: every request it carried ends. When the death was an
/// I/O one (`replay`) a request that has not been replayed yet goes back on the
/// queue for another connection; a desync never does.
fn break_all(
    mux: &Arc<Mux>,
    in_flight: &mut VecDeque<(u64, Job)>,
    error: ArticleError,
    replay: bool,
) {
    for (_, job) in in_flight.drain(..).rev() {
        if replay && matches!(error, ArticleError::Timeout) && job.replays < MAX_REPLAYS {
            mux.requeue_front(Job {
                replays: job.replays + 1,
                ..job
            });
        } else {
            mux.finish(job, Reply::Failed(error.clone()));
        }
    }
    if mux.queue_len() > 0 {
        mux.wake.notify_one();
    }
}

fn conn_ok(conn: &nzb_nntp::NntpConnection) -> bool {
    conn.state == nzb_nntp::ConnectionState::Ready && conn.is_connected()
}

fn replayable(error: &NntpError) -> bool {
    matches!(
        error,
        NntpError::Io(_) | NntpError::Connection(_) | NntpError::Timeout(_)
    )
}

/// Answers one STAT job: a timeout that broke the connection is replayed once
/// on a fresh one, anything else is final.
fn finish_stat(mux: &Arc<Mux>, job: Job, reply: Reply, broken: bool) {
    if broken && job.replays < MAX_REPLAYS && matches!(&reply, Reply::Failed(ArticleError::Timeout))
    {
        mux.requeue_front(Job {
            replays: job.replays + 1,
            ..job
        });
    } else {
        mux.finish(job, reply);
    }
}

/// Sends the STATs of `batch` in one write and reads their replies in order
/// (nzb-nntp's `StatPipeline`), so a lane costs one round trip per batch, not
/// one per article. Returns whether the connection is no longer usable.
async fn stat_batch(mux: &Arc<Mux>, conn: &mut nzb_nntp::NntpConnection, batch: Vec<Job>) -> bool {
    if !conn.capabilities().have_stat {
        for job in batch {
            mux.finish(
                job,
                Reply::Failed(ArticleError::Protocol {
                    detail: "the server does not advertise STAT".into(),
                }),
            );
        }
        return false;
    }
    let mut pipe = nzb_nntp::pipeline::StatPipeline::new();
    for job in &batch {
        pipe.add(job.id.clone());
    }
    // One deadline for the whole batch, scaled with its length.
    let deadline = mux
        .body_deadline
        .max(Duration::from_millis(250) * batch.len() as u32);
    match tokio::time::timeout(deadline, pipe.execute(conn)).await {
        Ok(Ok(results)) if results.len() == batch.len() => {
            for (job, result) in batch.into_iter().zip(results) {
                let reply = if result.exists {
                    Reply::Present
                } else {
                    Reply::Missing
                };
                mux.finish(job, reply);
            }
            false
        }
        Ok(Ok(_)) => {
            conn.state = nzb_nntp::ConnectionState::Error;
            for job in batch {
                mux.finish(
                    job,
                    Reply::Failed(ArticleError::Protocol {
                        detail: format!("{}: STAT batch answered short", mux.label),
                    }),
                );
            }
            true
        }
        Ok(Err(error)) => {
            let error = classify(&error, "stat");
            let broken = !conn_ok(conn);
            for job in batch {
                finish_stat(mux, job, Reply::Failed(error.clone()), broken);
            }
            broken
        }
        Err(_) => {
            conn.state = nzb_nntp::ConnectionState::Error;
            for job in batch {
                finish_stat(mux, job, Reply::Failed(ArticleError::Timeout), true);
            }
            true
        }
    }
}

async fn stat(conn: &mut nzb_nntp::NntpConnection, id: &str, deadline: Duration) -> Reply {
    if !conn.capabilities().have_stat {
        return Reply::Failed(ArticleError::Protocol {
            detail: "the server does not advertise STAT".into(),
        });
    }
    match tokio::time::timeout(deadline, conn.stat_article(id)).await {
        Ok(Ok(_)) => Reply::Present,
        Ok(Err(NntpError::ArticleNotFound(_))) => Reply::Missing,
        Ok(Err(error)) => Reply::Failed(classify(&error, "stat")),
        Err(_) => {
            conn.state = nzb_nntp::ConnectionState::Error;
            Reply::Failed(ArticleError::Timeout)
        }
    }
}

fn strip(id: &str) -> &str {
    id.trim_start_matches('<').trim_end_matches('>')
}

/// The message-id a `220 <n> <id> article follows` line names, without angle
/// brackets, or `None` when it names none.
fn reply_id(message: &str) -> Option<&str> {
    let start = message.find('<')?;
    let end = message[start..].find('>')? + start;
    Some(&message[start + 1..end])
}

/// Splits a reply into its body, whichever line ending the reader kept.
fn body_of(raw: &[u8]) -> &[u8] {
    let crlf = raw.windows(4).position(|w| w == b"\r\n\r\n");
    let lf = raw.windows(2).position(|w| w == b"\n\n");
    match (crlf, lf) {
        (Some(c), Some(l)) if c < l => &raw[c + 4..],
        (Some(c), None) => &raw[c + 4..],
        _ => article_body(raw),
    }
}

fn classify(error: &NntpError, server: &str) -> ArticleError {
    match error {
        NntpError::Auth(_) | NntpError::AuthRequired(_) | NntpError::PermissionDenied(_) => {
            ArticleError::Auth
        }
        NntpError::ServiceUnavailable(message) => {
            let message = message.to_ascii_lowercase();
            if [
                "auth",
                "login",
                "password",
                "credential",
                "denied",
                "unauthorized",
                "not authorized",
            ]
            .iter()
            .any(|word| message.contains(word))
            {
                ArticleError::Auth
            } else {
                // 502/503 without an auth complaint: the server or proxy is
                // busy, not the reply malformed.
                ArticleError::Timeout
            }
        }
        NntpError::Protocol(message) if crate::error::busy_reply_code(message).is_some() => {
            ArticleError::Timeout
        }
        NntpError::Io(_)
        | NntpError::Connection(_)
        | NntpError::Tls(_)
        | NntpError::Timeout(_)
        | NntpError::NoConnectionsAvailable(_)
        | NntpError::Shutdown => ArticleError::Timeout,
        other => ArticleError::Protocol {
            detail: format!("{server}: {other}"),
        },
    }
}

struct Server {
    label: String,
    priority: i64,
    mux: Arc<Mux>,
}

enum Attempt {
    Decoded(Decoded),
    Missing,
    Failed(ArticleError),
}

enum Probe {
    Present,
    Missing,
    Unknown(ArticleError),
}

/// An [`crate::ArticleSource`] over one pipelined `nzb-nntp` pool per
/// configured provider. See the module notes.
pub struct NzbNntpArticleSource {
    servers: Vec<Server>,
    config: SourceConfig,
    misses: MissCache,
    metrics: ArticleMetrics,
    depth: usize,
    /// Rotates the tie-break among equally loaded servers of one priority.
    rotation: AtomicUsize,
}

impl NzbNntpArticleSource {
    /// Direct provider mode (WI-4522): one pool per provider, each held to
    /// 80% of its `connections` allowance, priority groups tried in order and
    /// the least-loaded server first within a group.
    pub fn direct(servers: &[UsenetServer], config: SourceConfig, depth: usize) -> Self {
        Self::with_pipeline(&apply_direct_caps(servers), config, depth)
    }

    pub fn new(servers: &[UsenetServer]) -> Self {
        Self::with_config(servers, SourceConfig::default())
    }

    pub fn with_config(servers: &[UsenetServer], config: SourceConfig) -> Self {
        Self::with_pipeline(servers, config, DEFAULT_PIPELINE_DEPTH)
    }

    /// `depth` is how many `ARTICLE` commands each connection keeps in
    /// flight; `1` is no pipelining. It is held to `1..=64`.
    pub fn with_pipeline(servers: &[UsenetServer], config: SourceConfig, depth: usize) -> Self {
        Self::with_depths(servers, config, depth, DEFAULT_STAT_DEPTH)
    }

    /// As [`Self::with_pipeline`], with the STAT batch depth set separately
    /// (WI-4525). `stat_depth` is held to `1..=100`.
    pub fn with_depths(
        servers: &[UsenetServer],
        config: SourceConfig,
        depth: usize,
        stat_depth: usize,
    ) -> Self {
        let depth = depth.clamp(1, MAX_PIPELINE_DEPTH);
        let stat_depth = stat_depth.clamp(1, MAX_STAT_DEPTH);
        let mut ordered = servers.to_vec();
        ordered.sort_by_key(|server| server.priority);

        let servers = ordered
            .iter()
            .map(|server| {
                let label = server_label(server);
                let server_config = server_config(server, &label, &config, depth);
                let max_lanes = usize::from(server_config.connections).max(1);
                let mux = Arc::new(Mux {
                    label: label.clone(),
                    pool: ConnectionPool::new(Arc::new(server_config)),
                    queue: Mutex::new(VecDeque::new()),
                    wake: Notify::new(),
                    outstanding: Arc::new(AtomicUsize::new(0)),
                    stats_outstanding: AtomicUsize::new(0),
                    stat_lanes: AtomicUsize::new(0),
                    max_stat_lanes: (max_lanes / 4).max(1),
                    bg_stat_lanes: AtomicUsize::new(0),
                    // With max_lanes < 8 there is one shared STAT lane
                    // (max_stat_lanes = 1) and Background shares it with
                    // intake; BG_AFTER_RANKED is what keeps it moving.
                    max_bg_stat_lanes: ((max_lanes / 4).max(1) / 2).max(1),
                    ranked_since_bg: AtomicUsize::new(0),
                    stat_depth,
                    penalty_until: Mutex::new(None),
                    clock: config.clock.clone(),
                    lanes: AtomicUsize::new(0),
                    max_lanes,
                    depth,
                    connect_timeout: config.connect_timeout,
                    body_deadline: config.body_deadline,
                });
                telemetry::global().register_provider(&label, max_lanes, mux.outstanding.clone());
                {
                    let mux = mux.clone();
                    telemetry::global().register_lanes(
                        &label,
                        Arc::new(move || telemetry::LaneSnapshot {
                            lanes: mux.lanes.load(Ordering::Relaxed),
                            max_lanes: mux.max_lanes,
                            stat_lanes: mux.stat_lanes.load(Ordering::Relaxed),
                            max_stat_lanes: mux.max_stat_lanes,
                        }),
                    );
                }
                Server {
                    label,
                    priority: server.priority,
                    mux,
                }
            })
            .collect();

        NzbNntpArticleSource {
            servers,
            misses: MissCache::with_clock(config.miss_ttl, config.clock.clone()),
            config,
            metrics: ArticleMetrics::default(),
            depth,
            rotation: AtomicUsize::new(0),
        }
    }

    /// The order to try the servers in: priority groups ascending; within a
    /// group the least loaded (outstanding per connection) first, ties
    /// rotated. Penalised servers are left out while any other is available;
    /// the flag says one was left out.
    fn order(&self) -> (Vec<&Server>, bool) {
        let spin = self.rotation.fetch_add(1, Ordering::Relaxed);
        let mut ordered: Vec<&Server> = Vec::with_capacity(self.servers.len());
        let mut start = 0;
        while start < self.servers.len() {
            let priority = self.servers[start].priority;
            let end = self.servers[start..]
                .iter()
                .position(|server| server.priority != priority)
                .map_or(self.servers.len(), |n| start + n);
            let group = &self.servers[start..end];
            let mut keyed: Vec<(usize, usize, &Server)> = group
                .iter()
                .enumerate()
                .map(|(index, server)| {
                    let load = server.mux.outstanding.load(Ordering::Relaxed) * 1024
                        / server.mux.max_lanes.max(1);
                    (
                        load,
                        (index + group.len() - spin % group.len()) % group.len(),
                        server,
                    )
                })
                .collect();
            keyed.sort_by_key(|(load, turn, _)| (*load, *turn));
            ordered.extend(keyed.into_iter().map(|(_, _, server)| server));
            start = end;
        }
        let healthy: Vec<&Server> = ordered
            .iter()
            .copied()
            .filter(|server| !server.mux.is_penalised())
            .collect();
        if healthy.is_empty() || healthy.len() == ordered.len() {
            // Nothing penalised, or everything is: try them all rather than
            // refuse to fetch.
            (ordered, false)
        } else {
            (healthy, true)
        }
    }

    pub fn metrics(&self) -> Metrics {
        self.metrics.snapshot()
    }

    /// The pipeline depth in use.
    pub fn pipeline_depth(&self) -> usize {
        self.depth
    }

    fn body_cap(&self, hint: SizeHint) -> usize {
        let max = self.config.max_body_bytes.max(1) as u64;
        match hint.encoded_bytes.filter(|bytes| *bytes > 0) {
            Some(encoded) => encoded.saturating_mul(3).saturating_add(64 * 1024).min(max) as usize,
            None => max as usize,
        }
    }

    /// One request through the provider's lanes, bounded by the body deadline.
    async fn ask(&self, server: &Server, kind: Kind, id: &crate::MessageId) -> Reply {
        let (reply, answer) = oneshot::channel();
        server.mux.submit(Job {
            kind,
            id: strip(id.as_str()).to_string(),
            class: current_class(),
            reply,
            replays: 0,
        });
        // Dropping `answer` (a cancelled fetch, or the deadline) leaves the job
        // for its lane to discard, or to read and drop to stay in step.
        match tokio::time::timeout(self.config.body_deadline, answer).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) | Err(_) => Reply::Failed(ArticleError::Timeout),
        }
    }

    async fn attempt(&self, server: &Server, id: &crate::MessageId, max_body: usize) -> Attempt {
        match self.ask(server, Kind::Article, id).await {
            Reply::Article(raw) => {
                if raw.len() > max_body {
                    return Attempt::Failed(ArticleError::Protocol {
                        detail: format!(
                            "article body from {} exceeds the {max_body}-byte fetch cap",
                            server.label
                        ),
                    });
                }
                let decode = Instant::now();
                let decoded = decode_article(body_of(&raw), self.config.max_article_bytes);
                telemetry::global().phase(Phase::Decode, decode.elapsed());
                match decoded {
                    Ok(decoded) => Attempt::Decoded(decoded),
                    Err(error) => Attempt::Failed(error),
                }
            }
            Reply::Missing => Attempt::Missing,
            Reply::Present => Attempt::Failed(ArticleError::Protocol {
                detail: format!("{}: ARTICLE answered with a STAT reply", server.label),
            }),
            Reply::Failed(error) => Attempt::Failed(error),
        }
    }

    fn record_miss(&self, id: &crate::MessageId, server: &str) {
        self.metrics.inc_miss();
        self.misses.insert(id, server);
    }

    async fn probe(&self, server: &Server, id: &crate::MessageId) -> Probe {
        match self.ask(server, Kind::Stat, id).await {
            Reply::Present => Probe::Present,
            Reply::Missing => Probe::Missing,
            Reply::Article(_) => Probe::Unknown(ArticleError::Protocol {
                detail: format!("{}: STAT answered with an unexpected body", server.label),
            }),
            Reply::Failed(error) => Probe::Unknown(error),
        }
    }

    async fn fetch_inner(
        &self,
        id: &crate::MessageId,
        hint: SizeHint,
    ) -> Result<Decoded, ArticleError> {
        self.metrics.inc_fetch();

        if self.servers.is_empty() {
            return Err(ArticleError::Protocol {
                detail: "no NNTP servers configured".into(),
            });
        }

        let max_body = self.body_cap(hint);
        let mut considered = Vec::with_capacity(self.servers.len());
        let mut terminal: Option<ArticleError> = None;
        let mut contacts = 0usize;
        let mut any_failure = false;

        let (order, skipped) = self.order();
        // A penalised server was not asked, so "missing" cannot be concluded:
        // the verdict is then a transient error, never Missing.
        for server in order {
            considered.push(server.label.clone());

            if self.misses.is_missing(id, &server.label) {
                self.metrics.inc_miss_cache_hit();
                any_failure = true;
                continue;
            }

            contacts += 1;
            if contacts > 1 {
                self.metrics.inc_retry();
            }

            let attempt = self.attempt(server, id, max_body).await;
            let outcome = match &attempt {
                Attempt::Decoded(_) => ProviderOutcome::Ok,
                Attempt::Missing => ProviderOutcome::Missing,
                Attempt::Failed(_) => ProviderOutcome::Failed,
            };
            telemetry::global().provider_attempt(&server.label, outcome);
            match attempt {
                Attempt::Decoded(decoded) => {
                    if any_failure {
                        self.metrics.inc_failover();
                    }
                    return Ok(decoded);
                }
                Attempt::Missing => {
                    any_failure = true;
                    self.record_miss(id, &server.label);
                }
                Attempt::Failed(error) => {
                    any_failure = true;
                    if matches!(&error, ArticleError::Corrupt { .. }) {
                        self.record_miss(id, &server.label);
                    }
                    if terminal.is_none() {
                        terminal = Some(error);
                    }
                }
            }
        }

        Err(terminal
            .or(skipped.then_some(ArticleError::Timeout))
            .unwrap_or(ArticleError::Missing { tried: considered }))
    }
}

impl crate::ArticleSource for NzbNntpArticleSource {
    async fn fetch(&self, id: &crate::MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        let telemetry = telemetry::global();
        let _inflight = telemetry.fetch_started(Client::NzbNntp);
        let started = Instant::now();
        let result = self.fetch_inner(id, hint).await;
        match &result {
            Ok(decoded) => telemetry.fetch_succeeded(
                Client::NzbNntp,
                decoded.data.len() as u64,
                started.elapsed(),
            ),
            Err(_) => telemetry.fetch_failed(Client::NzbNntp, started.elapsed()),
        }
        result
    }

    async fn exists(&self, id: &crate::MessageId) -> Presence {
        if self.servers.is_empty() {
            return Presence::Unknown(ArticleError::Protocol {
                detail: "no NNTP servers configured".into(),
            });
        }

        // Same order and rules as the other sources: one server at a time in
        // priority order, the miss cache neither read nor written, and a
        // server that could not be asked never turns "absent" into "missing".
        let mut tried = Vec::with_capacity(self.servers.len());
        let mut unknown: Option<ArticleError> = None;
        let (order, skipped) = self.order();
        if skipped {
            unknown = Some(ArticleError::Timeout);
        }
        for server in order {
            tried.push(server.label.clone());
            match self.probe(server, id).await {
                Probe::Present => return Presence::Present,
                Probe::Missing => {}
                Probe::Unknown(error) => {
                    unknown.get_or_insert(error);
                }
            }
        }
        match unknown {
            Some(error) => Presence::Unknown(error),
            None => Presence::Missing { tried },
        }
    }
}

fn server_label(server: &UsenetServer) -> String {
    server
        .key
        .clone()
        .unwrap_or_else(|| format!("{}:{}", server.host, server.port))
}

fn server_config(
    server: &UsenetServer,
    label: &str,
    config: &SourceConfig,
    depth: usize,
) -> ServerConfig {
    let mut out = ServerConfig::default();
    out.id = label.to_string();
    out.name = label.to_string();
    out.host = server.host.clone();
    out.port = server.port;
    out.ssl = server.use_ssl();
    if !server.username.is_empty() {
        out.username = Some(server.username.clone());
        out.password = Some(server.password.clone());
    }
    out.connections = u16::try_from(server.connections())
        .unwrap_or(u16::MAX)
        .max(1);
    out.priority = u8::try_from(server.priority.max(0)).unwrap_or(u8::MAX);
    out.pipelining = depth.min(u8::MAX as usize) as u8;
    out.compress = false;
    out.connect_timeout_secs = u32::try_from(config.connect_timeout.as_secs().max(1)).unwrap_or(30);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reply_names_its_article() {
        assert_eq!(reply_id("0 <a@b> article follows"), Some("a@b"));
        assert_eq!(reply_id("article follows"), None);
        assert_eq!(reply_id("0 <unterminated"), None);
    }

    #[test]
    fn the_body_follows_the_blank_line_in_either_line_ending() {
        assert_eq!(body_of(b"A: b\nC: d\n\n=ybegin\n"), b"=ybegin\n");
        assert_eq!(body_of(b"A: b\r\nC: d\r\n\r\n=ybegin\r\n"), b"=ybegin\r\n");
        assert_eq!(body_of(b"no separator"), b"no separator");
    }

    #[test]
    fn depth_is_held_to_what_the_client_accepts() {
        let source = NzbNntpArticleSource::with_pipeline(&[], SourceConfig::default(), 0);
        assert_eq!(source.pipeline_depth(), 1);
        let source = NzbNntpArticleSource::with_pipeline(&[], SourceConfig::default(), 9999);
        assert_eq!(source.pipeline_depth(), MAX_PIPELINE_DEPTH);
    }
}
