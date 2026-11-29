//! WI-4940: the mirror set's store. Insert is idempotent on (arr, external
//! id), pending titles come oldest first, and searches are counted per UTC day.

use nzbvfs_catalog::{Catalog, ExternalSource, MirrorArr, MirrorState};

const DAY: i64 = 86_400;

fn catalog() -> Catalog {
    let catalog = Catalog::open_in_memory().unwrap();
    catalog.enable_sync_schema().unwrap();
    catalog
}

#[test]
fn a_plain_catalogue_has_no_mirror_table() {
    let catalog = Catalog::open_in_memory().unwrap();
    assert!(
        catalog.is_mirrored(MirrorArr::Sonarr, 1).is_err(),
        "the mirror table is created only with the sync schema"
    );
}

#[test]
fn insert_is_idempotent_on_arr_and_external_id() {
    let catalog = catalog();
    assert!(
        catalog
            .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 81189, 7, 100)
            .unwrap()
    );
    // Same title again: no second row, and the first row keeps its nzb id.
    assert!(
        !catalog
            .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 81189, 99, 200)
            .unwrap()
    );
    let pending = catalog.pending_mirror_items(MirrorArr::Sonarr, 10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].nzb_arr_id, 7);
    assert_eq!(pending[0].added_at, 100);
    assert_eq!(pending[0].state, MirrorState::Added);
    assert_eq!(pending[0].external_source, ExternalSource::Tvdb);

    // The same external id under the other arr is a different title.
    assert!(
        catalog
            .add_mirror_item(MirrorArr::Radarr, ExternalSource::Tmdb, 81189, 3, 300)
            .unwrap()
    );
    assert!(catalog.is_mirrored(MirrorArr::Radarr, 81189).unwrap());
    assert!(catalog.is_mirrored(MirrorArr::Sonarr, 81189).unwrap());
    assert!(!catalog.is_mirrored(MirrorArr::Sonarr, 1).unwrap());
}

#[test]
fn a_source_that_does_not_match_its_arr_is_refused() {
    let catalog = catalog();
    assert!(
        catalog
            .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tmdb, 5, 1, 0)
            .is_err()
    );
}

#[test]
fn pending_is_ordered_oldest_first_and_limited() {
    let catalog = catalog();
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 30, 1, 3 * DAY)
        .unwrap();
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 10, 2, DAY)
        .unwrap();
    // Same timestamp as the next one: insertion order breaks the tie.
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 20, 3, 2 * DAY)
        .unwrap();
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 40, 4, 2 * DAY)
        .unwrap();

    let ids: Vec<u32> = catalog
        .pending_mirror_items(MirrorArr::Sonarr, 10)
        .unwrap()
        .iter()
        .map(|item| item.external_id)
        .collect();
    assert_eq!(ids, [10, 20, 40, 30]);

    let first_two: Vec<u32> = catalog
        .pending_mirror_items(MirrorArr::Sonarr, 2)
        .unwrap()
        .iter()
        .map(|item| item.external_id)
        .collect();
    assert_eq!(first_two, [10, 20]);
}

#[test]
fn searched_titles_leave_the_pending_list() {
    let catalog = catalog();
    catalog
        .add_mirror_item(MirrorArr::Radarr, ExternalSource::Tmdb, 603, 1, 0)
        .unwrap();
    catalog
        .add_mirror_item(MirrorArr::Radarr, ExternalSource::Tmdb, 604, 2, 1)
        .unwrap();
    assert!(
        catalog
            .mark_mirror_searched(MirrorArr::Radarr, 603, 50)
            .unwrap()
    );
    let pending = catalog.pending_mirror_items(MirrorArr::Radarr, 10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].external_id, 604);
    // Marking it again changes nothing.
    assert!(
        !catalog
            .mark_mirror_searched(MirrorArr::Radarr, 603, 60)
            .unwrap()
    );
    assert!(
        !catalog
            .mark_mirror_searched(MirrorArr::Radarr, 999, 60)
            .unwrap()
    );
}

#[test]
fn searches_are_counted_per_arr_and_utc_day() {
    let catalog = catalog();
    for id in 1..=3 {
        catalog
            .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, id, id, 0)
            .unwrap();
    }
    catalog
        .add_mirror_item(MirrorArr::Radarr, ExternalSource::Tmdb, 1, 1, 0)
        .unwrap();

    let day_one = 5 * DAY + 10;
    catalog
        .mark_mirror_searched(MirrorArr::Sonarr, 1, day_one)
        .unwrap();
    catalog
        .mark_mirror_searched(MirrorArr::Sonarr, 2, 6 * DAY - 1)
        .unwrap();
    // A repeat mark is not a new search.
    catalog
        .mark_mirror_searched(MirrorArr::Sonarr, 2, day_one)
        .unwrap();
    catalog
        .mark_mirror_searched(MirrorArr::Radarr, 1, day_one)
        .unwrap();

    assert_eq!(
        catalog
            .mirror_searches_today(MirrorArr::Sonarr, day_one)
            .unwrap(),
        2
    );
    assert_eq!(
        catalog
            .mirror_searches_today(MirrorArr::Radarr, day_one)
            .unwrap(),
        1
    );

    // The next UTC day starts from zero.
    let next_day = 6 * DAY;
    assert_eq!(
        catalog
            .mirror_searches_today(MirrorArr::Sonarr, next_day)
            .unwrap(),
        0
    );
    catalog
        .mark_mirror_searched(MirrorArr::Sonarr, 3, next_day)
        .unwrap();
    assert_eq!(
        catalog
            .mirror_searches_today(MirrorArr::Sonarr, next_day)
            .unwrap(),
        1
    );
    assert_eq!(
        catalog
            .mirror_searches_today(MirrorArr::Sonarr, day_one)
            .unwrap(),
        2
    );
}

#[test]
fn removing_a_title_keeps_the_day_count() {
    let catalog = catalog();
    catalog
        .add_mirror_item(MirrorArr::Sonarr, ExternalSource::Tvdb, 7, 1, 0)
        .unwrap();
    catalog
        .mark_mirror_searched(MirrorArr::Sonarr, 7, 10)
        .unwrap();
    assert!(catalog.remove_mirror_item(MirrorArr::Sonarr, 7).unwrap());
    assert!(!catalog.remove_mirror_item(MirrorArr::Sonarr, 7).unwrap());
    assert!(!catalog.is_mirrored(MirrorArr::Sonarr, 7).unwrap());
    assert_eq!(
        catalog
            .mirror_searches_today(MirrorArr::Sonarr, 10)
            .unwrap(),
        1
    );
}
