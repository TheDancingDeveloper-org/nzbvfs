//! Built-in per-app quality tables and the typed table-mismatch note.

use nzbvfs_release::*;
use serde_json::json;

fn q(id: i64, name: &str, allowed: bool) -> serde_json::Value {
    json!({"quality": {"id": id, "name": name}, "items": [], "allowed": allowed})
}

#[test]
fn disagreement_with_the_built_in_table_is_reported() {
    let f = QualityFilter::new(
        QualityProfile::from_json(&json!({"id": 1, "name": "P", "items": vec![
            q(7, "Bluray-1080p", true),
            q(30, "Remux-1080p", true),
            q(99, "WEBDL-1080p", true),
        ]}))
        .unwrap(),
        vec![],
        &FilterConfig::default(),
    )
    .unwrap();
    let notes = f.table_mismatches();
    // 7 agrees with both tables. 30 is Radarr's remux id (the profile is
    // detected as Radarr), so it agrees too. Only 99 disagrees.
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0].arr_id, 99);
    assert_eq!(notes[0].arr_name, "WEBDL-1080p");
    assert_eq!(notes[0].table_id, Some(3));
}

#[test]
fn per_app_tables_name_remux_differently() {
    let s = quality_for_app(App::Sonarr, Source::Bluray, Some(Resolution::R1080), true).unwrap();
    let r = quality_for_app(App::Radarr, Source::Bluray, Some(Resolution::R1080), true).unwrap();
    assert_eq!((s.id, s.name), (20, "Bluray-1080p Remux"));
    assert_eq!((r.id, r.name), (30, "Remux-1080p"));
    let r = quality_for_app(App::Radarr, Source::Bluray, Some(Resolution::R2160), true).unwrap();
    assert_eq!((r.id, r.name), (31, "Remux-2160p"));
    // Shared ids agree.
    for (src, res, id) in [
        (Source::WebDl, Resolution::R1080, 3),
        (Source::Bluray, Resolution::R1080, 7),
        (Source::WebDl, Resolution::R2160, 18),
        (Source::Bluray, Resolution::R2160, 19),
    ] {
        assert_eq!(
            quality_for_app(App::Sonarr, src, Some(res), false)
                .unwrap()
                .id,
            id
        );
        assert_eq!(
            quality_for_app(App::Radarr, src, Some(res), false)
                .unwrap()
                .id,
            id
        );
    }
}
