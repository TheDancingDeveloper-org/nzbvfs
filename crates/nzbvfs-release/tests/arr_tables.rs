//! The profile check trusts the arr's own quality ids and names (WI-4581 fix
//! round): Radarr's remux qualities differ from Sonarr's, and a wrong built-in
//! id must never reject a release silently.

use nzbvfs_release::*;
use serde_json::json;

fn q(id: i64, name: &str, allowed: bool) -> serde_json::Value {
    json!({"quality": {"id": id, "name": name}, "items": [], "allowed": allowed})
}

fn profile(items: Vec<serde_json::Value>) -> QualityProfile {
    QualityProfile::from_json(&json!({"id": 1, "name": "P", "items": items})).unwrap()
}

fn filter(p: QualityProfile) -> QualityFilter {
    QualityFilter::new(p, vec![], &FilterConfig::default()).unwrap()
}

fn ok(f: &QualityFilter, title: &str) -> bool {
    f.evaluate(&Candidate {
        title,
        size_bytes: None,
        runtime_minutes: None,
    })
    .is_ok()
}

const REMUX_1080: &str = "Movie.Name.2020.1080p.BluRay.REMUX.AVC.DTS-HD.MA.5.1-GRP";
const REMUX_2160: &str = "Movie.Name.2020.2160p.UHD.BluRay.REMUX.HEVC-GRP";

#[test]
fn radarr_profile_accepts_remux_by_its_own_ids() {
    let f = filter(profile(vec![
        q(7, "Bluray-1080p", true),
        q(30, "Remux-1080p", true),
        q(19, "Bluray-2160p", false),
        q(31, "Remux-2160p", false),
    ]));
    assert!(ok(&f, REMUX_1080));
    assert!(ok(&f, "Movie.Name.2020.1080p.BluRay.x264-GRP"));
    // In the profile, not allowed: reported as that, not as "not in profile".
    let e = f
        .evaluate(&Candidate {
            title: REMUX_2160,
            size_bytes: None,
            runtime_minutes: None,
        })
        .unwrap_err();
    assert_eq!(
        e.reason,
        RejectionReason::QualityNotAllowed("Remux-2160p".into())
    );
}

#[test]
fn sonarr_profile_still_behaves() {
    let f = filter(profile(vec![
        q(7, "Bluray-1080p", true),
        q(20, "Bluray-1080p Remux", true),
        q(21, "Bluray-2160p Remux", false),
    ]));
    assert!(ok(&f, "Show.S01E01.1080p.BluRay.REMUX.AVC-GRP"));
    assert!(ok(&f, "Show.S01E01.1080p.BluRay.x264-GRP"));
    assert!(!ok(&f, "Show.S01E01.2160p.BluRay.REMUX.HEVC-GRP"));
}

#[test]
fn a_wrong_id_with_the_right_name_still_matches() {
    // The arr says WEBDL-1080p is id 99; the built-in table says 3.
    let f = filter(profile(vec![
        q(99, "WEBDL-1080p", true),
        q(7, "Bluray-1080p", false),
    ]));
    assert!(ok(&f, "Show.S01E01.1080p.WEB-DL.x264-GRP"));
    assert!(!ok(&f, "Show.S01E01.1080p.BluRay.x264-GRP"));
}

#[test]
fn an_id_the_table_gives_to_another_quality_does_not_misfire() {
    // Id 20 is Bluray-1080p Remux in Sonarr's table but Bluray-480p in this
    // (hypothetical) arr. The name wins: a remux release is not in the profile.
    let f = filter(profile(vec![q(20, "Bluray-480p", true)]));
    assert!(!ok(&f, REMUX_1080));
}

#[test]
fn radarr_movie_diff_uses_the_radarr_table() {
    let ours = parse_release(REMUX_1080).unwrap();
    let radarr = json!({"parsedMovieInfo": {"movieTitle": "Movie Name", "year": 2020,
        "releaseGroup": "GRP",
        "quality": {"quality": {"id": 30}, "revision": {"version": 1}}}});
    assert!(sonarr_radarr_diff(&radarr, &ours).is_empty());
}
