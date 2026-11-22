//! The auditor end to end: `run_once` against a fake article source and an
//! in-memory store. The catalogue's own store is covered by its tests.

use std::collections::HashSet;
use std::sync::Mutex;

use bytes::Bytes;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, Presence, SizeHint};
use nzbvfs_engine::MessageId;
use nzbvfs_engine::audit::{
    AuditConfig, AuditStore, CONFIRM_GAP_SECS, Due, Gate, Health, HealthState, Job, ReadActivity,
    SAMPLE_INTERVAL_SECS, run_once,
};

static ACTIVITY: ReadActivity = ReadActivity::new();

const DAY: i64 = 86_400;
const T0: i64 = 1_000_000;

#[derive(Default)]
struct Source {
    missing: Mutex<HashSet<String>>,
    unknown: Mutex<HashSet<String>>,
}

impl Source {
    fn drop_article(&self, id: &str) {
        self.missing.lock().unwrap().insert(id.to_string());
    }

    fn timeout(&self, id: &str) {
        self.unknown.lock().unwrap().insert(id.to_string());
    }
}

impl ArticleSource for Source {
    async fn fetch(&self, id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        if self.missing.lock().unwrap().contains(id.as_str()) {
            return Err(ArticleError::Missing { tried: Vec::new() });
        }
        if self.unknown.lock().unwrap().contains(id.as_str()) {
            return Err(ArticleError::Timeout);
        }
        Ok(Decoded {
            begin: 0,
            end: 1,
            data: Bytes::from_static(b"x"),
            crc_ok: Some(true),
            meta: Default::default(),
        })
    }

    async fn exists(&self, id: &MessageId) -> Presence {
        if self.missing.lock().unwrap().contains(id.as_str()) {
            return Presence::Missing {
                tried: vec!["fake".into()],
            };
        }
        if self.unknown.lock().unwrap().contains(id.as_str()) {
            return Presence::Unknown(ArticleError::Timeout);
        }
        Presence::Present
    }
}

#[derive(Default)]
struct Store {
    due: Mutex<Vec<Due>>,
    audited: u64,
    newly_bad: u64,
    tripped: Mutex<bool>,
}

impl Store {
    fn add(&self, member_id: i64, job: Job) {
        self.due.lock().unwrap().push(Due {
            member_id,
            job,
            health: Health::unchecked(),
            release: format!("release-{member_id}"),
        });
    }

    fn health(&self, member_id: i64) -> Health {
        self.due
            .lock()
            .unwrap()
            .iter()
            .find(|due| due.member_id == member_id)
            .unwrap()
            .health
            .clone()
    }
}

impl AuditStore for Store {
    fn due(&self, now: i64, limit: usize) -> Result<Vec<Due>, String> {
        Ok(self
            .due
            .lock()
            .unwrap()
            .iter()
            .filter(|due| due.health.due(now).is_some())
            .take(limit)
            .cloned()
            .collect())
    }

    fn save(&self, member_id: i64, health: &Health) -> Result<(), String> {
        for due in self.due.lock().unwrap().iter_mut() {
            if due.member_id == member_id {
                due.health = health.clone();
            }
        }
        Ok(())
    }

    fn audited_since(&self, _since: i64) -> Result<u64, String> {
        Ok(self.audited)
    }

    fn newly_bad_since(&self, _since: i64) -> Result<u64, String> {
        Ok(self.newly_bad)
    }

    fn breaker_tripped(&self) -> Result<bool, String> {
        Ok(*self.tripped.lock().unwrap())
    }

    fn trip_breaker(&self, _now: i64) -> Result<(), String> {
        *self.tripped.lock().unwrap() = true;
        Ok(())
    }
}

fn ids(prefix: &str, count: usize) -> Vec<MessageId> {
    (0..count)
        .map(|n| MessageId::new(format!("<{prefix}{n}@fake>")))
        .collect()
}

fn job(data: usize, recovery: usize, parity: Option<usize>) -> Job {
    Job {
        data: ids("d", data),
        recovery: ids("r", recovery),
        parity,
    }
}

fn config() -> AuditConfig {
    AuditConfig {
        concurrency: 4,
        rate_per_sec: 100_000,
        batch: 8,
    }
}

async fn step(store: &Store, source: &Source, now: i64) -> usize {
    let gate = Gate::new(100_000, &ACTIVITY);
    run_once(store, source, &gate, &config(), now)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_new_member_gets_a_full_audit_and_is_healthy() {
    let store = Store::default();
    let source = Source::default();
    store.add(1, job(100, 2, Some(2)));

    assert_eq!(step(&store, &source, T0).await, 1);
    let health = store.health(1);
    assert_eq!(health.state, HealthState::Healthy);
    assert_eq!(health.segments_total, 102);
    assert_eq!(health.recovery_present, 2);
    assert_eq!(health.clean_full_audits, 1);
    assert_eq!(health.next_full_at, T0 + 90 * DAY);
    assert_eq!(
        step(&store, &source, T0 + 1).await,
        0,
        "nothing else is due"
    );
}

#[tokio::test]
async fn a_sample_miss_escalates_and_a_repairable_loss_is_degraded() {
    let store = Store::default();
    let source = Source::default();
    store.add(1, job(100, 2, Some(2)));
    step(&store, &source, T0).await;

    // A week later the sample runs. Article 51 has gone; it is one of the
    // spread positions the sample checks (51 = 16 * 99 / 31).
    source.drop_article("<d51@fake>");
    let week = T0 + SAMPLE_INTERVAL_SECS;
    assert_eq!(step(&store, &source, week).await, 1);
    assert_eq!(
        store.health(1).next_full_at,
        week,
        "sample miss schedules a full audit now"
    );

    // The full audit runs at once: one damaged block, two recovery present.
    assert_eq!(step(&store, &source, week).await, 1);
    let health = store.health(1);
    assert_eq!(health.state, HealthState::Degraded);
    assert_eq!(health.damaged_blocks, 1);
    assert_eq!(
        health.next_full_at,
        week + 7 * DAY,
        "degraded is audited weekly"
    );
}

#[tokio::test]
async fn a_release_with_no_par2_is_suspect_then_unplayable_after_six_hours() {
    let store = Store::default();
    let source = Source::default();
    store.add(1, job(10, 0, None));
    step(&store, &source, T0).await;
    assert_eq!(store.health(1).state, HealthState::Healthy);

    source.drop_article("<d3@fake>");
    // The next sample sees it.
    step(&store, &source, T0 + SAMPLE_INTERVAL_SECS).await;
    let first = T0 + SAMPLE_INTERVAL_SECS;
    assert_eq!(step(&store, &source, first).await, 1);
    assert_eq!(store.health(1).state, HealthState::Suspect);

    // Still within six hours: nothing new to say yet.
    assert_eq!(step(&store, &source, first + 3_600).await, 0);

    assert_eq!(step(&store, &source, first + CONFIRM_GAP_SECS).await, 1);
    let health = store.health(1);
    assert_eq!(health.state, HealthState::Unplayable);
    assert_eq!(health.first_bad_at, Some(first));
}

#[tokio::test]
async fn an_audit_with_too_many_unknown_answers_changes_nothing() {
    let store = Store::default();
    let source = Source::default();
    store.add(1, job(100, 0, None));
    step(&store, &source, T0).await;
    let before = store.health(1);

    for n in 0..3 {
        source.timeout(&format!("<d{n}@fake>"));
    }
    // A full audit run as the cadence would: force it due.
    store
        .save(
            1,
            &Health {
                next_full_at: T0 + 1,
                ..before.clone()
            },
        )
        .unwrap();
    assert_eq!(step(&store, &source, T0 + 2).await, 1);
    let after = store.health(1);
    assert_eq!(after.state, HealthState::Healthy);
    assert_eq!(after.clean_full_audits, before.clean_full_audits);
    assert_eq!(after.segments_total, before.segments_total);
    assert!(after.next_full_at > T0 + 2, "retried later, not in a loop");
}

#[tokio::test]
async fn the_breaker_keeps_a_bad_verdict_suspect() {
    let store = Store {
        audited: 40,
        newly_bad: 3,
        ..Store::default()
    };
    let source = Source::default();
    store.add(1, job(10, 0, None));
    source.drop_article("<d0@fake>");

    assert_eq!(step(&store, &source, T0).await, 1);
    assert!(*store.tripped.lock().unwrap(), "3 of 40 is over 5%");
    assert_eq!(store.health(1).state, HealthState::Suspect);

    assert_eq!(step(&store, &source, T0 + CONFIRM_GAP_SECS).await, 1);
    assert_eq!(
        store.health(1).state,
        HealthState::Suspect,
        "a tripped breaker publishes no new unplayable verdict"
    );
}
