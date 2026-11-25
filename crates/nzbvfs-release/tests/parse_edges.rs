//! Parser edge cases from the WI-4581 review.

use nzbvfs_release::*;

#[test]
fn a_future_looking_title_number_is_not_the_year() {
    let p = parse_release("Blade.Runner.2049.1080p.BluRay.x264-GRP").unwrap();
    assert_eq!(p.title, "Blade Runner 2049");
    assert_eq!(p.year, None);
    assert_eq!(p.kind, MediaKind::Movie);
    // With the real year after it, that one is the year.
    let p = parse_release("Blade.Runner.2049.2017.1080p.BluRay.x264-GRP").unwrap();
    assert_eq!(
        (p.title.as_str(), p.year),
        ("Blade Runner 2049", Some(2017))
    );
    // No quality marker after it: nothing to place it by, so it is rejected.
    assert_eq!(
        parse_release("Blade.Runner.2049-GRP").unwrap_err(),
        ParseFailure::NoSlot
    );
}

#[test]
fn a_group_named_ts_is_not_a_telesync() {
    let p = parse_release("Show.S01E01.720p.HDTV.x264-TS").unwrap();
    assert_eq!(p.group.as_deref(), Some("TS"));
    assert_eq!(p.quality.map(|q| q.name), Some("HDTV-720p"));
    // A real telesync still has no quality.
    let p = parse_release("Movie.Name.2020.TS.x264-GRP").unwrap();
    assert_eq!(p.quality, None);
}
