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
