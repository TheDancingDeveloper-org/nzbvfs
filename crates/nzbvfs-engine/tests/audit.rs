//! The auditor end to end: `run_once` against a fake article source and an
//! in-memory store. The catalogue's own store is covered by its tests.

use std::collections::HashSet;
use std::sync::Mutex;

use bytes::Bytes;
use nzbvfs_article::{ArticleError, ArticleSource, Decoded, Presence, SizeHint};
use nzbvfs_engine::MessageId;
use nzbvfs_engine::audit::{
    AuditConfig, AuditStore, CONFIRM_GAP_SECS, Due, Gate, Health, HealthState, Job, READ_ACTIVITY,
    SAMPLE_INTERVAL_SECS, STREAM_ACTIVITY, now_millis, run_once,
};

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
    let gate = Gate::new(100_000);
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

/// WI-4507: an active stream no longer pauses the auditor; it still makes
/// progress. (The timeout only guards against a hang.)
#[tokio::test]
async fn the_auditor_progresses_while_streams_are_active() {
    let store = Store::default();
    let source = Source::default();
    store.add(1, job(50, 2, Some(2)));
    READ_ACTIVITY.touch(now_millis());
    STREAM_ACTIVITY.touch(now_millis());

    let checked = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        step(&store, &source, T0),
    )
    .await
    .expect("the audit must not wait for the stream to go quiet");
    assert_eq!(checked, 1);
    assert_eq!(store.health(1).state, HealthState::Healthy);
}

/// A source that records the fetch class each STAT ran under.
#[derive(Default)]
struct ClassSpy {
    classes: Mutex<Vec<nzbvfs_article::priority::FetchClass>>,
}

impl ArticleSource for ClassSpy {
    async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
        self.classes
            .lock()
            .unwrap()
            .push(nzbvfs_article::priority::current_class());
        Ok(Decoded {
            begin: 0,
            end: 1,
            data: Bytes::from_static(b"x"),
            crc_ok: Some(true),
            meta: Default::default(),
        })
    }

    async fn exists(&self, _id: &MessageId) -> Presence {
        self.classes
            .lock()
            .unwrap()
            .push(nzbvfs_article::priority::current_class());
        Presence::Present
    }
}

#[tokio::test]
async fn audit_checks_run_in_the_background_class() {
    use nzbvfs_article::priority::FetchClass;
    let store = Store::default();
    let spy = ClassSpy::default();
    store.add(1, job(10, 1, Some(1)));
    let gate = Gate::new(100_000);
    run_once(&store, &spy, &gate, &config(), T0).await.unwrap();
    let classes = spy.classes.lock().unwrap();
    assert!(!classes.is_empty());
    assert!(classes.iter().all(|class| *class == FetchClass::Background));
}

mod backfill {
    use std::collections::HashMap;

    use nzbvfs_engine::audit::{BackfillDue, backfill_once, backfill_pass};
    use nzbvfs_engine::completeness::Mode;
    use nzbvfs_engine::{
        Chunk, Container, Layout, MemberLayout, ParityFileLayout, ParityLayout, SegmentRef,
        VolumeLayout,
    };

    use super::*;

    fn layout(prefix: &str, segments: u32) -> Layout {
        let volume = VolumeLayout {
            name: "movie.mkv".into(),
            length: u64::from(segments) * 1000,
            segments: (1..=segments)
                .map(|n| SegmentRef {
                    message_id: format!("<{prefix}{n}@fake>"),
                    number: n,
                    encoded_bytes: 1000,
                })
                .collect(),
        };
        Layout {
            version: nzbvfs_engine::LAYOUT_VERSION,
            container: Container::Plain,
            members: vec![MemberLayout {
                name: "movie.mkv".into(),
                size: volume.length,
                chunks: vec![Chunk {
                    volume: 0,
                    data_start: 0,
                    len: volume.length,
                    iv: None,
                }],
            }],
            volumes: vec![volume],
            parity: None,
            crypt: None,
        }
    }

    #[derive(Default)]
    struct BackfillStore {
        pending: Mutex<Vec<BackfillDue>>,
        saved: Mutex<Vec<(i64, Health)>>,
    }

    impl AuditStore for BackfillStore {
        fn due(&self, _now: i64, _limit: usize) -> Result<Vec<Due>, String> {
            Ok(Vec::new())
        }
        fn save(&self, _id: i64, _health: &Health) -> Result<(), String> {
            Ok(())
        }
        fn audited_since(&self, _since: i64) -> Result<u64, String> {
            Ok(0)
        }
        fn newly_bad_since(&self, _since: i64) -> Result<u64, String> {
            Ok(0)
        }
        fn breaker_tripped(&self) -> Result<bool, String> {
            Ok(false)
        }
        fn trip_breaker(&self, _now: i64) -> Result<(), String> {
            Ok(())
        }
        fn backfill_due(&self, limit: usize) -> Result<Vec<BackfillDue>, String> {
            let mut pending = self.pending.lock().unwrap();
            let n = limit.min(pending.len());
            Ok(pending.drain(..n).collect())
        }
        fn save_backfill(&self, id: i64, health: &Health, _now: i64) -> Result<(), String> {
            self.saved.lock().unwrap().push((id, health.clone()));
            Ok(())
        }
    }

    fn due(member_id: i64, key: u64, layout: Layout) -> BackfillDue {
        BackfillDue {
            member_id,
            layout,
            layout_key: key,
            health: Health::unchecked(),
            release: format!("release-{member_id}"),
        }
    }

    #[tokio::test]
    async fn the_backfill_records_complete_and_unrecoverable_members() {
        let store = BackfillStore::default();
        let source = Source::default();
        // Member 2's release has lost an article and carries no PAR2.
        source.drop_article("<bad3@fake>");
        store
            .pending
            .lock()
            .unwrap()
            .extend([due(1, 1, layout("good", 10)), due(2, 2, layout("bad", 10))]);

        let mut seen = HashMap::new();
        assert_eq!(
            backfill_once(&store, &source, 2, 8, T0, &mut seen)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            backfill_once(&store, &source, 2, 8, T0, &mut seen)
                .await
                .unwrap(),
            0,
            "the backfill is finished once every member is visited"
        );
        let saved = store.saved.lock().unwrap();
        let state = |id: i64| saved.iter().find(|(m, _)| *m == id).unwrap().1.clone();
        assert_eq!(state(1).state, HealthState::Healthy);
        assert!(state(1).checked_at.is_some());
        let bad = state(2);
        assert_eq!(bad.state, HealthState::Unrecoverable);
        assert_eq!(bad.state.as_str(), "unrecoverable");
        assert_eq!(bad.segments_missing, 1);
        assert!(bad.reason.unwrap().contains("unrecoverable"));
    }

    fn par2_volume(name: &str, prefix: &str, segments: u32) -> VolumeLayout {
        VolumeLayout {
            name: name.into(),
            length: u64::from(segments) * 1000,
            segments: (1..=segments)
                .map(|n| SegmentRef {
                    message_id: format!("<{prefix}{n}@fake>"),
                    number: n,
                    encoded_bytes: 1000,
                })
                .collect(),
        }
    }

    /// `layout` with a PAR2 set, so a sampled backfill check may stay sampled.
    fn with_par2(mut layout: Layout, prefix: &str) -> Layout {
        let size = layout.volumes[0].length;
        layout.parity = Some(ParityLayout {
            set_id: [1; 16],
            block_size: 1000,
            usable_recovery: 3,
            index: par2_volume("x.par2", &format!("{prefix}i"), 1),
            volumes: vec![par2_volume("x.vol0+3.par2", &format!("{prefix}r"), 3)],
            files: vec![ParityFileLayout {
                name: "movie.mkv".into(),
                size,
                first_slice: 0,
                slices: size / 1000,
                md5_16k: [0; 16],
            }],
        });
        layout
    }

    #[tokio::test]
    async fn a_clean_sample_is_not_recorded_as_a_full_audit() {
        let store = BackfillStore::default();
        let source = Source::default();
        let mut member = due(21, 21, with_par2(layout("s", 100), "s"));
        let prev = Health {
            state: HealthState::Healthy,
            checked_at: Some(T0 - 10 * DAY),
            full_checked_at: Some(T0 - 80 * DAY),
            next_due_at: T0 - DAY,
            next_full_at: T0 + 10 * DAY,
            segments_total: 104,
            recovery_present: 4,
            clean_full_audits: 2,
            first_clean_at: Some(T0 - 80 * DAY),
            ..Health::unchecked()
        };
        member.health = prev.clone();
        store.pending.lock().unwrap().push(member);
        backfill_pass(
            &store,
            &source,
            2,
            8,
            T0,
            &mut HashMap::new(),
            Mode::Sampled { stride: 20 },
        )
        .await
        .unwrap();
        let saved = store.saved.lock().unwrap();
        let after = &saved[0].1;
        assert_eq!(after.checked_at, Some(T0));
        assert_eq!(after.next_due_at, T0 + SAMPLE_INTERVAL_SECS);
        assert_eq!(after.next_full_at, prev.next_full_at, "full due date kept");
        assert_eq!(after.clean_full_audits, prev.clean_full_audits);
        assert_eq!(after.full_checked_at, prev.full_checked_at);
        assert_eq!(after.segments_total, prev.segments_total);
        assert_eq!(after.recovery_present, prev.recovery_present);
    }

    #[tokio::test]
    async fn a_never_fully_checked_member_stays_due_for_a_full_check_after_a_clean_sample() {
        let store = BackfillStore::default();
        let source = Source::default();
        store
            .pending
            .lock()
            .unwrap()
            .push(due(22, 22, with_par2(layout("u", 100), "u")));
        backfill_pass(
            &store,
            &source,
            2,
            8,
            T0,
            &mut HashMap::new(),
            Mode::Sampled { stride: 20 },
        )
        .await
        .unwrap();
        let saved = store.saved.lock().unwrap();
        let after = &saved[0].1;
        assert_eq!(after.state, HealthState::Healthy);
        assert_eq!(after.full_checked_at, None);
        assert_eq!(after.clean_full_audits, 0);
        assert!(after.next_full_at <= T0, "still due a full check");
    }

    #[tokio::test]
    async fn a_missing_sampled_article_escalates_to_a_full_check() {
        let store = BackfillStore::default();
        let source = Source::default();
        // Article 21 (index 20) is sampled; 22 is not. The sampled miss
        // forces the full check, which then sees both.
        source.drop_article("<e21@fake>");
        source.drop_article("<e22@fake>");
        store
            .pending
            .lock()
            .unwrap()
            .push(due(23, 23, with_par2(layout("e", 100), "e")));
        backfill_pass(
            &store,
            &source,
            2,
            8,
            T0,
            &mut HashMap::new(),
            Mode::Sampled { stride: 20 },
        )
        .await
        .unwrap();
        let saved = store.saved.lock().unwrap();
        let after = &saved[0].1;
        assert_eq!(after.segments_missing, 2, "the full check found both");
        assert!(after.full_checked_at.is_some());
    }

    #[tokio::test]
    async fn an_inconclusive_check_leaves_the_row_for_the_regular_audit() {
        let store = BackfillStore::default();
        let source = Source::default();
        for n in 1..=10 {
            source.timeout(&format!("<mute{n}@fake>"));
        }
        store
            .pending
            .lock()
            .unwrap()
            .push(due(7, 7, layout("mute", 10)));
        backfill_once(&store, &source, 2, 8, T0, &mut HashMap::new())
            .await
            .unwrap();
        let saved = store.saved.lock().unwrap();
        assert_eq!(saved[0].1.state, HealthState::Unchecked);
        assert_eq!(saved[0].1.checked_at, None);
    }

    #[tokio::test]
    async fn the_backfill_reports_progress() {
        use nzbvfs_engine::audit::backfill_progress;
        let store = BackfillStore::default();
        let source = Source::default();
        store
            .pending
            .lock()
            .unwrap()
            .extend([due(11, 11, layout("p1", 10)), due(12, 12, layout("p2", 10))]);
        let before = backfill_progress();
        backfill_once(&store, &source, 2, 8, T0, &mut HashMap::new())
            .await
            .unwrap();
        let after = backfill_progress();
        assert_eq!(after.done - before.done, 2);
        assert!(after.total >= after.done);
    }

    /// A source whose STATs wait until articles of both releases are in
    /// flight at once. A serial backfill never gets there and the test times
    /// out; a concurrent one proceeds.
    #[derive(Default)]
    struct Rendezvous {
        seen: Mutex<HashSet<char>>,
    }

    impl ArticleSource for Rendezvous {
        async fn fetch(&self, _id: &MessageId, _hint: SizeHint) -> Result<Decoded, ArticleError> {
            Err(ArticleError::Timeout)
        }

        async fn exists(&self, id: &MessageId) -> Presence {
            let release = id.as_str().chars().nth(1).unwrap();
            self.seen.lock().unwrap().insert(release);
            while self.seen.lock().unwrap().len() < 2 {
                tokio::task::yield_now().await;
            }
            Presence::Present
        }
    }

    #[tokio::test]
    async fn two_releases_make_progress_concurrently() {
        let store = BackfillStore::default();
        store
            .pending
            .lock()
            .unwrap()
            .extend([due(21, 21, layout("a", 4)), due(22, 22, layout("b", 4))]);
        let visited = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            backfill_once(
                &store,
                &Rendezvous::default(),
                8,
                8,
                T0,
                &mut HashMap::new(),
            ),
        )
        .await
        .expect("both releases were in flight together")
        .unwrap();
        assert_eq!(visited, 2);
        let saved = store.saved.lock().unwrap();
        assert!(saved.iter().all(|(_, h)| h.state == HealthState::Healthy));
        assert_eq!(saved.len(), 2);
    }
}
