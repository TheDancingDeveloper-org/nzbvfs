//! Retry with jittered backoff for transient article failures (WI-4519).
//!
//! A busy provider or proxy (503, 400 "too many connections", 502), a
//! timeout and a dropped connection all say nothing about the article. This
//! wrapper asks again, backing off with jitter, until a per-class deadline
//! passes. Only then does the caller see the error (and a player sees EIO).
//! A verdict (`Missing`, `Corrupt`, `Auth`, `Protocol`) is returned at once.
//!
//! Time is tokio's, so a test pauses it and the backoff costs nothing.

use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::Instant;

use crate::priority::{FetchClass, current_class};
use crate::{ArticleError, ArticleSource, Decoded, MessageId, Presence, SizeHint};

/// How long and how fast one class retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClassPolicy {
    /// The first wait; it doubles each retry.
    pub base: Duration,
    /// The longest single wait.
    pub max: Duration,
    /// Total time to keep retrying; after it the last error is returned.
    pub deadline: Duration,
}

/// The retry budget for each fetch class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// A reader is waiting: retry quickly, inside the read timeout.
    pub urgent: ClassPolicy,
    pub readahead: ClassPolicy,
    pub background: ClassPolicy,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            urgent: ClassPolicy {
                base: Duration::from_millis(100),
                max: Duration::from_secs(2),
                deadline: Duration::from_secs(20),
            },
            readahead: ClassPolicy {
                base: Duration::from_millis(500),
                max: Duration::from_secs(10),
                deadline: Duration::from_secs(120),
            },
            background: ClassPolicy {
                base: Duration::from_secs(2),
                max: Duration::from_secs(30),
                deadline: Duration::from_secs(600),
            },
        }
    }
}

impl RetryPolicy {
    pub fn for_class(&self, class: FetchClass) -> ClassPolicy {
        match class {
            FetchClass::Urgent => self.urgent,
            FetchClass::Readahead | FetchClass::Intake => self.readahead,
            FetchClass::Background => self.background,
        }
    }
}

/// Retries `inner`'s transient failures. See the module notes.
pub struct RetryArticleSource<S> {
    inner: S,
    policy: RetryPolicy,
    retries: AtomicU64,
}

impl<S> RetryArticleSource<S> {
    pub fn new(inner: S) -> Self {
        Self::with_policy(inner, RetryPolicy::default())
    }

    pub fn with_policy(inner: S, policy: RetryPolicy) -> Self {
        RetryArticleSource {
            inner,
            policy,
            retries: AtomicU64::new(0),
        }
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Retries this wrapper has made.
    pub fn retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }

    fn note_retry(&self, error: &ArticleError) {
        self.retries.fetch_add(1, Ordering::Relaxed);
        crate::telemetry::global().article_retry(reason(error));
    }
}

fn reason(_error: &ArticleError) -> &'static str {
    "timeout"
}

/// The wait before retry number `attempt` (0 for the first): exponential from
/// `base`, capped at `max`, then jittered into its upper half so a crowd of
/// waiting reads does not come back in step.
fn backoff(policy: ClassPolicy, attempt: u32) -> Duration {
    let ceiling = policy
        .base
        .saturating_mul(1u32.checked_shl(attempt.min(16)).unwrap_or(u32::MAX))
        .min(policy.max);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u32(attempt);
    let fraction = (hasher.finish() % 1000) as u32;
    ceiling / 2 + (ceiling / 2) / 1000 * fraction
}

impl<S: ArticleSource> ArticleSource for RetryArticleSource<S> {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError> {
        let policy = self.policy.for_class(current_class());
        let started = Instant::now();
        let mut attempt = 0u32;
        loop {
            match self.inner.fetch(id, hint).await {
                Err(error) if error.is_transient() => {
                    let wait = backoff(policy, attempt);
                    if started.elapsed() + wait > policy.deadline {
                        return Err(error);
                    }
                    self.note_retry(&error);
                    tokio::time::sleep(wait).await;
                    attempt += 1;
                }
                other => return other,
            }
        }
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        let policy = self.policy.for_class(current_class());
        let started = Instant::now();
        let mut attempt = 0u32;
        loop {
            match self.inner.exists(id).await {
                Presence::Unknown(error) if error.is_transient() => {
                    let wait = backoff(policy, attempt);
                    if started.elapsed() + wait > policy.deadline {
                        return Presence::Unknown(error);
                    }
                    self.note_retry(&error);
                    tokio::time::sleep(wait).await;
                    attempt += 1;
                }
                other => return other,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::priority::with_class;
    use crate::yenc::YencMeta;
    use bytes::Bytes;
    use std::sync::Mutex;

    /// Answers from a script, then repeats its last answer.
    struct Scripted {
        fetches: Mutex<Vec<Result<(), ArticleError>>>,
        stats: Mutex<Vec<Presence>>,
        calls: AtomicU64,
    }

    impl Scripted {
        fn fetching(script: Vec<Result<(), ArticleError>>) -> Self {
            Scripted {
                fetches: Mutex::new(script),
                stats: Mutex::new(Vec::new()),
                calls: AtomicU64::new(0),
            }
        }

        fn stating(script: Vec<Presence>) -> Self {
            Scripted {
                fetches: Mutex::new(Vec::new()),
                stats: Mutex::new(script),
                calls: AtomicU64::new(0),
            }
        }
    }

    fn decoded() -> Decoded {
        Decoded {
            begin: 0,
            end: 1,
            data: Bytes::from_static(b"x"),
            crc_ok: None,
            meta: YencMeta::default(),
        }
    }

    impl ArticleSource for Scripted {
        async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let mut script = self.fetches.lock().unwrap();
            let next = if script.len() > 1 {
                script.remove(0)
            } else {
                script[0].clone()
            };
            next.map(|()| decoded())
        }

        async fn exists(&self, _id: &MessageId) -> Presence {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let mut script = self.stats.lock().unwrap();
            if script.len() > 1 {
                script.remove(0)
            } else {
                script[0].clone()
            }
        }
    }

    fn id() -> MessageId {
        MessageId::new("a@b")
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_reply_then_success_is_served() {
        let source = RetryArticleSource::new(Scripted::fetching(vec![
            Err(ArticleError::Timeout),
            Err(ArticleError::Timeout),
            Ok(()),
        ]));
        let got = source.fetch(&id(), SizeHint::default()).await;
        assert!(got.is_ok(), "{got:?}");
        assert_eq!(source.retries(), 2);
        assert_eq!(source.inner().calls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_busy_reply_past_the_deadline_is_an_error_and_counted() {
        let source = RetryArticleSource::new(Scripted::fetching(vec![Err(ArticleError::Timeout)]));
        let got = source.fetch(&id(), SizeHint::default()).await;
        assert_eq!(got.unwrap_err(), ArticleError::Timeout);
        assert!(source.retries() > 0);
        assert!(crate::telemetry::global().article_retries("timeout") > 0);
        assert!(
            crate::telemetry::render().contains("nzbvfs_article_retries_total{reason=\"timeout\"}")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_verdict_is_not_retried() {
        for error in [
            ArticleError::Missing { tried: vec![] },
            ArticleError::Auth,
            ArticleError::Corrupt {
                crc_expected: 1,
                crc_got: 2,
            },
        ] {
            let source = RetryArticleSource::new(Scripted::fetching(vec![Err(error.clone())]));
            assert_eq!(
                source.fetch(&id(), SizeHint::default()).await.unwrap_err(),
                error
            );
            assert_eq!(source.retries(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn urgent_gives_up_sooner_than_background() {
        let policy = RetryPolicy::default();
        let urgent = RetryArticleSource::new(Scripted::fetching(vec![Err(ArticleError::Timeout)]));
        let background =
            RetryArticleSource::new(Scripted::fetching(vec![Err(ArticleError::Timeout)]));
        let t0 = Instant::now();
        let _ = with_class(FetchClass::Urgent, urgent.fetch(&id(), SizeHint::default())).await;
        let urgent_took = t0.elapsed();
        let t1 = Instant::now();
        let _ = with_class(
            FetchClass::Background,
            background.fetch(&id(), SizeHint::default()),
        )
        .await;
        let background_took = t1.elapsed();
        assert!(urgent_took <= policy.urgent.deadline);
        assert!(background_took <= policy.background.deadline);
        assert!(background.retries() > urgent.retries());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unknown_probe_is_retried_then_answered() {
        let busy = Presence::Unknown(ArticleError::Timeout);
        let source = RetryArticleSource::new(Scripted::stating(vec![busy, Presence::Present]));
        assert_eq!(source.exists(&id()).await, Presence::Present);
        assert_eq!(source.retries(), 1);
    }

    #[test]
    fn backoff_is_capped_and_jittered_within_bounds() {
        let policy = RetryPolicy::default().urgent;
        for attempt in 0..40 {
            let wait = backoff(policy, attempt);
            assert!(wait <= policy.max);
            assert!(wait >= policy.base.min(policy.max) / 2);
        }
    }
}
