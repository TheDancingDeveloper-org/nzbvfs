//! Candidate sets (WI-4576): ranking, set-active atomicity, flag-off absence,
//! and adoption of an existing catalogue.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common::insert_ready;
use nzbvfs_catalog::{
    CANDIDATES_ENABLED_KEY, CandidateKind, Catalog, CatalogError, NewCandidate, NewMember, SlotKind,
};

fn on() -> Catalog {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_candidates_schema().unwrap();
    catalog
}

fn names(catalog: &Catalog, slot: i64) -> Vec<String> {
    catalog
        .list_candidates(slot)
        .unwrap()
        .into_iter()
        .map(|c| c.release_name)
        .collect()
}

fn dump(catalog: &Catalog) -> Vec<String> {
    // Every table's rows, so "byte-identical" is checked on content.
    let mut out = catalog.candidate_tables().unwrap();
    out.push(format!("{:?}", catalog.settings_all().unwrap()));
    out.push(format!("{:?}", catalog.members_with_nzo().unwrap()));
    out
}

#[test]
fn rank_order_is_explicit_and_stable() {
    let catalog = on();
    let slot = catalog
        .create_slot(
            "/tv/Show/S01E01.mkv",
            SlotKind::Episode,
            "Show",
            Some((1, 1)),
            1,
        )
        .unwrap();
    let a = insert_ready(&catalog, "/rel/a.mkv", 10, 1);
    let b = insert_ready(&catalog, "/rel/b.mkv", 10, 1);
    catalog
        .add_candidate(slot.id, &NewCandidate::ingested("a", a, vec![a], 1), 1)
        .unwrap();
    catalog
        .add_candidate(slot.id, &NewCandidate::ingested("b", b, vec![b], 1), 2)
        .unwrap();
    catalog
        .add_candidate(
            slot.id,
            &NewCandidate::remembered("c", "idx", "guid-c", 5, 3),
            3,
        )
        .unwrap();
    assert_eq!(names(&catalog, slot.id), ["a", "b", "c"]);
    // An explicit rank inserts and shifts the rest down.
    catalog
        .add_candidate(
            slot.id,
            &NewCandidate::remembered("d", "idx", "guid-d", 5, 3).at_rank(1),
            4,
        )
        .unwrap();
    assert_eq!(names(&catalog, slot.id), ["a", "d", "b", "c"]);
    // Reading twice gives the same order.
    assert_eq!(names(&catalog, slot.id), names(&catalog, slot.id));
    // Removing leaves the rest in order.
    let d = catalog.list_candidates(slot.id).unwrap()[1].id;
    catalog.remove_candidate(d).unwrap();
    assert_eq!(names(&catalog, slot.id), ["a", "b", "c"]);
    // A demotion goes to the bottom, with its reason.
    let first = catalog.list_candidates(slot.id).unwrap()[0].id;
    catalog
        .demote_candidate(first, "missing articles", 9)
        .unwrap();
    let ranked = catalog.list_candidates(slot.id).unwrap();
    assert_eq!(ranked.last().unwrap().release_name, "a");
    assert_eq!(
        ranked.last().unwrap().demote_reason.as_deref(),
        Some("missing articles")
    );
    assert!(catalog.demote_candidate(first, "  ", 9).is_err());
}

#[test]
fn first_ingested_candidate_is_active_and_path_resolves_to_it() {
    let catalog = on();
    let slot = catalog
        .create_slot("/lib/Movie.mkv", SlotKind::Movie, "Movie", None, 1)
        .unwrap();
    // Nothing yet: no playable candidate is the not-found error.
    assert!(matches!(
        catalog.resolve_path("/lib/Movie.mkv"),
        Err(CatalogError::NotFound(_))
    ));
    let remembered = catalog
        .add_candidate(slot.id, &NewCandidate::remembered("r", "idx", "g", 1, 1), 1)
        .unwrap();
    let a = insert_ready(&catalog, "/rel/a.mkv", 10, 1);
    let b = insert_ready(&catalog, "/rel/b.mkv", 20, 1);
    let ca = catalog
        .add_candidate(slot.id, &NewCandidate::ingested("a", a, vec![a], 1), 1)
        .unwrap();
    let cb = catalog
        .add_candidate(slot.id, &NewCandidate::ingested("b", b, vec![b], 1), 1)
        .unwrap();
    assert_eq!(
        catalog.slot(slot.id).unwrap().unwrap().active_candidate_id,
        Some(ca)
    );
    assert_eq!(
        catalog.resolve_path("/lib/Movie.mkv").unwrap().unwrap().id,
        a
    );
    // A remembered candidate cannot be active.
    assert!(catalog.set_active_candidate(slot.id, remembered).is_err());
    catalog.set_active_candidate(slot.id, cb).unwrap();
    assert_eq!(
        catalog.resolve_path("/lib/Movie.mkv").unwrap().unwrap().id,
        b
    );
    // Demoting the active one moves to the best remaining playable one.
    catalog.demote_candidate(cb, "bad", 5).unwrap();
    assert_eq!(
        catalog.resolve_path("/lib/Movie.mkv").unwrap().unwrap().id,
        a
    );
    // A pending member is not playable: removing a leaves none.
    catalog.remove_candidate(ca).unwrap();
    assert!(matches!(
        catalog.resolve_path("/lib/Movie.mkv"),
        Err(CatalogError::NotFound(_))
    ));
    // Paths with no slot resolve as plain members.
    assert_eq!(catalog.resolve_path("/rel/a.mkv").unwrap().unwrap().id, a);
    let kinds: Vec<_> = catalog
        .list_candidates(slot.id)
        .unwrap()
        .iter()
        .map(|c| c.kind)
        .collect();
    assert_eq!(kinds, [CandidateKind::Remembered, CandidateKind::Ingested]);
}

#[test]
fn unready_member_is_not_playable() {
    let catalog = on();
    let slot = catalog
        .create_slot("/lib/x.mkv", SlotKind::Movie, "x", None, 1)
        .unwrap();
    let pending = catalog
        .insert(&NewMember::new("/rel/p.mkv", b"nzb".to_vec(), 0, 1, 1))
        .unwrap();
    catalog
        .add_candidate(
            slot.id,
            &NewCandidate::ingested("p", pending, vec![pending], 1),
            1,
        )
        .unwrap();
    assert!(
        catalog
            .slot(slot.id)
            .unwrap()
            .unwrap()
            .active_candidate_id
            .is_none()
    );
    assert!(matches!(
        catalog.resolve_path("/lib/x.mkv"),
        Err(CatalogError::NotFound(_))
    ));
}

#[test]
fn a_reader_never_sees_zero_or_two_active_candidates() {
    let catalog = on();
    let slot = catalog
        .create_slot("/lib/Movie.mkv", SlotKind::Movie, "Movie", None, 1)
        .unwrap();
    let mut ids = Vec::new();
    for i in 0..3 {
        let m = insert_ready(&catalog, &format!("/rel/{i}.mkv"), 10, 1);
        ids.push(
            catalog
                .add_candidate(
                    slot.id,
                    &NewCandidate::ingested(format!("c{i}"), m, vec![m], 1),
                    1,
                )
                .unwrap(),
        );
    }
    let stop = Arc::new(AtomicBool::new(false));
    let reader = {
        let (catalog, stop) = (catalog.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut reads = 0u32;
            while !stop.load(Ordering::Relaxed) {
                let slot = catalog.slot(slot.id).unwrap().unwrap();
                let active = slot
                    .active_candidate_id
                    .expect("a slot with playable candidates is never inactive");
                assert!(ids.contains(&active));
                assert!(catalog.resolve_path("/lib/Movie.mkv").unwrap().is_some());
                reads += 1;
            }
            reads
        })
    };
    for round in 0..300 {
        let target = ids_cycle(round);
        let candidates = catalog.list_candidates(slot.id).unwrap();
        catalog
            .set_active_candidate(slot.id, candidates[target].id)
            .unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    assert!(reader.join().unwrap() > 0);
    // The schema also refuses an active candidate of another slot.
    let other = catalog
        .create_slot("/lib/Other.mkv", SlotKind::Movie, "o", None, 1)
        .unwrap();
    let foreign = catalog.list_candidates(slot.id).unwrap()[0].id;
    assert!(catalog.set_active_candidate(other.id, foreign).is_err());
}

fn ids_cycle(round: usize) -> usize {
    round % 3
}

#[test]
fn flag_off_means_absent() {
    let catalog = Catalog::open_in_memory().unwrap();
    let a = insert_ready(&catalog, "/tv/Show.S01E01/a.mkv", 10, 1);
    let before = dump(&catalog);
    assert!(!catalog.candidates_flag().unwrap());
    assert!(catalog.candidate_tables().unwrap().is_empty());
    // Every write is refused and writes nothing; reads fall through.
    assert!(matches!(
        catalog.create_slot("/x.mkv", SlotKind::Movie, "x", None, 1),
        Err(CatalogError::CandidatesDisabled)
    ));
    assert!(matches!(
        catalog.add_candidate(1, &NewCandidate::remembered("r", "i", "g", 1, 1), 1),
        Err(CatalogError::CandidatesDisabled)
    ));
    assert!(matches!(
        catalog.list_candidates(1),
        Err(CatalogError::CandidatesDisabled)
    ));
    assert_eq!(
        catalog.resolve_path("/tv/Show.S01E01/a.mkv").unwrap(),
        catalog.member("/tv/Show.S01E01/a.mkv").unwrap()
    );
    assert_eq!(
        catalog
            .resolve_path("/tv/Show.S01E01/a.mkv")
            .unwrap()
            .unwrap()
            .id,
        a
    );
    assert!(catalog.candidate_tables().unwrap().is_empty());
    assert_eq!(dump(&catalog), before);
    // The flag reads from the settings table, off by default.
    catalog.setting_set(CANDIDATES_ENABLED_KEY, "true").unwrap();
    assert!(catalog.candidates_flag().unwrap());
    catalog.setting_set(CANDIDATES_ENABLED_KEY, "off").unwrap();
    assert!(!catalog.candidates_flag().unwrap());
}

#[test]
fn an_existing_title_becomes_a_slot_with_one_candidate_keeping_path_and_id() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("catalog.db");
    let (path, id, schema_before) = {
        let catalog = Catalog::open(&file).unwrap();
        let id = insert_ready(&catalog, "/tv/Show.S02E03.1080p/Show.S02E03.mkv", 77, 5);
        insert_ready(&catalog, "/movies/Film.2020/Film.mkv", 99, 6);
        (
            "/tv/Show.S02E03.1080p/Show.S02E03.mkv".to_string(),
            id,
            catalog.schema_version().unwrap(),
        )
    };
    let catalog = Catalog::open(&file).unwrap();
    let member_before = catalog.member(&path).unwrap().unwrap();
    catalog.enable_candidates_schema().unwrap();
    // Idempotent.
    catalog.enable_candidates_schema().unwrap();
    assert_eq!(catalog.schema_version().unwrap(), schema_before);
    let slot = catalog.slot_by_path(&path).unwrap().unwrap();
    assert_eq!(slot.path, path);
    assert_eq!(
        (slot.kind, slot.season, slot.episode),
        (SlotKind::Episode, Some(2), Some(3))
    );
    let candidates = catalog.list_candidates(slot.id).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].main_member_id, Some(id));
    assert_eq!(slot.active_candidate_id, Some(candidates[0].id));
    let resolved = catalog.resolve_path(&path).unwrap().unwrap();
    assert_eq!(
        resolved, member_before,
        "same path, same member id, same row"
    );
    assert_eq!(
        catalog
            .slot_by_path("/movies/Film.2020/Film.mkv")
            .unwrap()
            .unwrap()
            .kind,
        SlotKind::Movie
    );
}
