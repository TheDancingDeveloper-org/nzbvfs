//! The auditor's rows in the catalogue: they follow a rename, go on unlink,
//! and only ready members are due.

mod common;

use nzbvfs_engine::audit::{AuditStore, Health, HealthState};

use common::insert_ready;
use nzbvfs_catalog::Catalog;

fn checked(state: HealthState, now: i64) -> Health {
    Health {
        state,
        checked_at: Some(now),
        full_checked_at: Some(now),
        next_due_at: now + 7 * 86_400,
        next_full_at: now + 90 * 86_400,
        segments_total: 1,
        ..Health::unchecked()
    }
}

#[test]
fn a_health_row_follows_a_rename_and_goes_on_unlink() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/show/ep1.mkv", 10, 1);
    catalog
        .save(id, &checked(HealthState::Healthy, 100))
        .unwrap();

    catalog
        .rename("/tv/show/ep1.mkv", "/tv/show/ep01.mkv")
        .unwrap();
    let after_rename = catalog
        .member_health(id)
        .unwrap()
        .expect("row follows the member");
    assert_eq!(after_rename.state, HealthState::Healthy);
    assert_eq!(after_rename.checked_at, Some(100));

    catalog.unlink("/tv/show/ep01.mkv").unwrap();
    assert!(catalog.member_health(id).unwrap().is_none());
}

#[test]
fn a_member_removed_by_nzo_is_not_left_behind() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/show/ep2.mkv", 10, 1);
    catalog
        .save(id, &checked(HealthState::Degraded, 100))
        .unwrap();
    catalog.delete_member(id).unwrap();
    assert!(catalog.member_health(id).unwrap().is_none());
}

#[test]
fn save_for_an_unlinked_member_writes_nothing() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/show/ep3.mkv", 10, 1);
    catalog.unlink("/tv/show/ep3.mkv").unwrap();
    catalog
        .save(id, &checked(HealthState::Healthy, 100))
        .unwrap();
    assert!(catalog.member_health(id).unwrap().is_none());
}

#[test]
fn only_ready_members_are_due_and_checked_ones_wait_for_their_deadline() {
    let catalog = Catalog::open_in_memory().unwrap();
    let ready = insert_ready(&catalog, "/tv/show/ep4.mkv", 10, 1);
    // Pending: never audited, but not ready, so never due.
    catalog
        .insert(&nzbvfs_catalog::NewMember::new(
            "/tv/show/ep5.mkv",
            b"nzb".to_vec(),
            0,
            1,
            1,
        ))
        .unwrap();

    let due = catalog.due(1_000, 10).unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].member_id, ready);
    assert_eq!(due[0].job.data.len(), 1);
    assert_eq!(due[0].job.parity, None);

    catalog
        .save(ready, &checked(HealthState::Healthy, 1_000))
        .unwrap();
    assert!(catalog.due(1_000, 10).unwrap().is_empty());
    assert_eq!(catalog.due(1_000 + 7 * 86_400, 10).unwrap().len(), 1);
}

#[test]
fn the_breaker_latches_until_a_person_resets_it() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert!(!catalog.breaker_tripped().unwrap());
    catalog.trip_breaker(5).unwrap();
    catalog.trip_breaker(9).unwrap();
    assert!(catalog.breaker_tripped().unwrap());
    catalog.reset_audit_breaker().unwrap();
    assert!(!catalog.breaker_tripped().unwrap());
}

#[test]
fn window_counts_follow_check_and_bad_times() {
    let catalog = Catalog::open_in_memory().unwrap();
    let a = insert_ready(&catalog, "/tv/show/a.mkv", 10, 1);
    let b = insert_ready(&catalog, "/tv/show/b.mkv", 10, 1);
    let mut bad = checked(HealthState::Suspect, 500);
    bad.first_bad_at = Some(500);
    catalog
        .save(a, &checked(HealthState::Healthy, 100))
        .unwrap();
    catalog.save(b, &bad).unwrap();

    assert_eq!(catalog.audited_since(50).unwrap(), 2);
    assert_eq!(catalog.audited_since(200).unwrap(), 1);
    assert_eq!(catalog.newly_bad_since(0).unwrap(), 1);
    assert_eq!(catalog.newly_bad_since(501).unwrap(), 0);
}

#[test]
fn published_health_lists_audited_members_by_path_with_filters() {
    let catalog = Catalog::open_in_memory().unwrap();
    let healthy = insert_ready(&catalog, "/tv/a/ep1.mkv", 10, 1);
    let bad = insert_ready(&catalog, "/tv/b/ep1.mkv", 10, 1);
    let _unchecked = insert_ready(&catalog, "/tv/c/ep1.mkv", 10, 1);
    catalog
        .save(healthy, &checked(HealthState::Healthy, 1_000))
        .unwrap();
    catalog
        .save(bad, &checked(HealthState::Unplayable, 2_000))
        .unwrap();

    let all = catalog.published_health(None, None).unwrap();
    let paths: Vec<&str> = all.iter().map(|(path, _, _)| path.as_str()).collect();
    assert_eq!(paths, ["/tv/a/ep1.mkv", "/tv/b/ep1.mkv"]);

    let unplayable = catalog.published_health(Some("unplayable"), None).unwrap();
    assert_eq!(unplayable.len(), 1);
    assert_eq!(unplayable[0].0, "/tv/b/ep1.mkv");

    let recent = catalog.published_health(None, Some(1_500)).unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].0, "/tv/b/ep1.mkv");
}

#[test]
fn state_counts_are_complete_and_the_breaker_reads_back() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/a/ep1.mkv", 10, 1);
    insert_ready(&catalog, "/tv/b/ep1.mkv", 10, 1);
    catalog
        .save(id, &checked(HealthState::Degraded, 1_000))
        .unwrap();

    let counts = catalog.health_state_counts().unwrap();
    assert_eq!(counts.len(), 6);
    assert!(counts.contains(&("degraded", 1)));
    assert!(counts.contains(&("unplayable", 0)));

    assert!(!catalog.audit_tripped().unwrap());
    catalog.trip_breaker(5).unwrap();
    assert!(catalog.audit_tripped().unwrap());
    catalog.reset_audit_breaker().unwrap();
    assert!(!catalog.audit_tripped().unwrap());
}

#[test]
fn a_playback_miss_marks_the_member_suspect_and_due_now() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/a/ep1.mkv", 10, 1);
    catalog
        .save(id, &checked(HealthState::Healthy, 1_000))
        .unwrap();

    assert!(
        catalog
            .mark_suspect(id, 5_000, "playback read: article missing")
            .unwrap()
    );
    let health = catalog.member_health(id).unwrap().expect("row");
    assert_eq!(health.state, HealthState::Suspect);
    assert_eq!(health.next_due_at, 5_000);
    assert_eq!(health.next_full_at, 5_000);
    assert_eq!(
        health.reason.as_deref(),
        Some("playback read: article missing")
    );
    // The last full audit's facts are kept: only the schedule and verdict move.
    assert_eq!(health.checked_at, Some(1_000));

    let due = catalog.due(5_000, 10).unwrap();
    assert!(due.iter().any(|item| item.member_id == id));
}

#[test]
fn a_playback_miss_leaves_an_unplayable_verdict_for_the_audits_to_settle() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/a/ep1.mkv", 10, 1);
    catalog
        .save(id, &checked(HealthState::Unplayable, 1_000))
        .unwrap();
    catalog
        .mark_suspect(id, 5_000, "playback read: article missing")
        .unwrap();
    let health = catalog.member_health(id).unwrap().expect("row");
    assert_eq!(health.state, HealthState::Unplayable);
    assert_eq!(health.next_full_at, 5_000);
}

#[test]
fn a_playback_miss_for_an_unlinked_member_writes_nothing() {
    let catalog = Catalog::open_in_memory().unwrap();
    let id = insert_ready(&catalog, "/tv/a/ep1.mkv", 10, 1);
    catalog.unlink("/tv/a/ep1.mkv").unwrap();
    assert!(!catalog.mark_suspect(id, 5_000, "gone").unwrap());
    assert!(catalog.member_health(id).unwrap().is_none());
}

/// WI-4507: never-audited members come first, then the oldest `checked_at`.
#[test]
fn due_members_are_ordered_never_audited_first_then_oldest_check() {
    let catalog = Catalog::open_in_memory().unwrap();
    let old = insert_ready(&catalog, "/tv/a/old.mkv", 10, 1);
    let recent = insert_ready(&catalog, "/tv/a/recent.mkv", 10, 1);
    let never_a = insert_ready(&catalog, "/tv/a/never_a.mkv", 10, 1);
    let never_b = insert_ready(&catalog, "/tv/a/never_b.mkv", 10, 1);
    let overdue = |checked: i64| Health {
        checked_at: Some(checked),
        next_due_at: 0,
        next_full_at: i64::MAX,
        ..checked_base()
    };
    // `recent` is more overdue by deadline than `old`, but was checked later.
    catalog.save(old, &overdue(100)).unwrap();
    catalog
        .save(
            recent,
            &Health {
                next_due_at: -5,
                ..overdue(900)
            },
        )
        .unwrap();

    let order: Vec<i64> = catalog
        .due(1_000, 10)
        .unwrap()
        .into_iter()
        .map(|due| due.member_id)
        .collect();
    assert_eq!(order, vec![never_a, never_b, old, recent]);
}

fn checked_base() -> Health {
    Health {
        state: HealthState::Healthy,
        full_checked_at: Some(1),
        segments_total: 1,
        ..Health::unchecked()
    }
}

#[test]
fn coverage_queue_and_backfill_follow_the_rows() {
    let catalog = Catalog::open_in_memory().unwrap();
    let a = insert_ready(&catalog, "/tv/b/a.mkv", 10, 1);
    let b = insert_ready(&catalog, "/tv/b/b.mkv", 10, 1);
    assert_eq!(catalog.audit_coverage().unwrap(), (0, 2));
    assert_eq!(catalog.audit_queue_len(1_000).unwrap(), 2);

    // The backfill visits both, never-audited first, then is finished.
    let first = catalog.backfill_due(1).unwrap();
    assert_eq!(first.len(), 1);
    let unrecoverable = Health {
        state: HealthState::Unrecoverable,
        checked_at: Some(50),
        next_due_at: 50 + 86_400,
        next_full_at: 50 + 86_400,
        reason: Some("unrecoverable: no PAR2 set".into()),
        ..Health::unchecked()
    };
    catalog
        .save_backfill(first[0].member_id, &unrecoverable, 50)
        .unwrap();
    let second = catalog.backfill_due(10).unwrap();
    assert_eq!(second.len(), 1);
    assert_ne!(second[0].member_id, first[0].member_id);
    catalog
        .save_backfill(second[0].member_id, &checked(HealthState::Healthy, 60), 60)
        .unwrap();
    assert!(catalog.backfill_due(10).unwrap().is_empty());

    assert_eq!(catalog.audit_coverage().unwrap(), (2, 2));
    let listed = catalog
        .published_health(Some("unrecoverable"), None)
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].2.state, HealthState::Unrecoverable);
    let _ = (a, b);
}
