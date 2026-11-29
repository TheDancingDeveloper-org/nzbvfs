use nzbvfs_arr::{ArrError, mirror_series_body};
use serde_json::{Value, json};

/// The disk `GET /series` fixture for one Sonarr version; element 0 is Breaking Bad.
fn disk_series(dir: &str) -> Value {
    let p = format!(
        "{}/../../tools/arr-sync/tests/fixtures/{dir}/series_disk.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{p}: {e}"));
    let list: Vec<Value> = serde_json::from_str(&text).unwrap();
    list.into_iter().next().unwrap()
}

/// The checks that hold for any disk record, v4 or v5.
fn assert_mirror_body(disk: &Value, body: &Value) {
    let out = body.as_object().expect("body is an object");

    // Disk-only keys are gone.
    for key in ["id", "path", "statistics", "tags", "languageProfileId"] {
        assert!(!out.contains_key(key), "{key} must not be sent to nzb");
    }

    // Metadata carries over from the disk record.
    assert_eq!(body["title"], disk["title"]);
    assert_eq!(body["tvdbId"], disk["tvdbId"]);
    assert_eq!(body["titleSlug"], disk["titleSlug"]);

    // The nzb-side values come from the caller.
    assert_eq!(body["qualityProfileId"], json!(7));
    assert_eq!(body["rootFolderPath"], json!("/nzb/library/tv"));
    assert_eq!(body["monitored"], json!(true));

    // Add without search.
    assert_eq!(body["addOptions"]["searchForMissingEpisodes"], json!(false));
    assert_eq!(
        body["addOptions"]["searchForCutoffUnmetEpisodes"],
        json!(false)
    );

    // Seasons match the disk record, in order, monitored as on disk.
    let disk_seasons = disk["seasons"].as_array().unwrap();
    let seasons = body["seasons"].as_array().unwrap();
    assert_eq!(seasons.len(), disk_seasons.len());
    for (got, want) in seasons.iter().zip(disk_seasons) {
        assert_eq!(got["seasonNumber"], want["seasonNumber"]);
        assert_eq!(got["monitored"], want["monitored"]);
        assert!(
            got.get("statistics").is_none(),
            "season statistics are not sent"
        );
    }
}

#[test]
fn v4_disk_record_becomes_monitored_add_body() {
    let disk = disk_series("sonarr_v4");
    let body = mirror_series_body(&disk, 7, "/nzb/library/tv").unwrap();
    assert_mirror_body(&disk, &body);
    // Season 0 is unmonitored on disk and stays so.
    assert_eq!(body["seasons"][0]["seasonNumber"], json!(0));
    assert_eq!(body["seasons"][0]["monitored"], json!(false));
}

#[test]
fn v5_disk_record_becomes_monitored_add_body() {
    let disk = disk_series("sonarr_v5");
    let body = mirror_series_body(&disk, 7, "/nzb/library/tv").unwrap();
    assert_mirror_body(&disk, &body);
}

#[test]
fn record_without_tvdb_id_or_title_or_seasons_is_refused() {
    let disk = disk_series("sonarr_v4");

    let mut no_tvdb = disk.clone();
    no_tvdb.as_object_mut().unwrap().remove("tvdbId");
    assert!(matches!(
        mirror_series_body(&no_tvdb, 7, "/x"),
        Err(ArrError::Shape { .. })
    ));

    let mut zero_tvdb = disk.clone();
    zero_tvdb["tvdbId"] = json!(0);
    assert!(mirror_series_body(&zero_tvdb, 7, "/x").is_err());

    let mut blank_title = disk.clone();
    blank_title["title"] = json!("  ");
    assert!(mirror_series_body(&blank_title, 7, "/x").is_err());

    let mut no_seasons = disk.clone();
    no_seasons.as_object_mut().unwrap().remove("seasons");
    assert!(mirror_series_body(&no_seasons, 7, "/x").is_err());

    assert!(mirror_series_body(&json!([1, 2]), 7, "/x").is_err());
}

#[test]
fn disk_side_refuses_the_mirror_add_before_any_request() {
    use nzbvfs_arr::{Instance, Side, SonarrApi, SonarrV3, Written};

    let body = mirror_series_body(&disk_series("sonarr_v4"), 7, "/nzb/library/tv").unwrap();
    // Nothing listens on port 9; a request that got past the gate would fail
    // with a transport error instead of a skip.
    let disk = SonarrV3::new(Instance::new("disk", "http://127.0.0.1:9", "k", Side::Disk));

    assert_eq!(disk.add_series_mirrored(&body).unwrap(), Written::Skipped);
    assert_eq!(disk.skipped_writes(), 1);
    assert_eq!(
        disk.skipped_log(),
        vec![("POST".to_string(), "/series".to_string())]
    );
}

#[test]
fn nzb_side_attempts_the_mirror_add_as_a_write() {
    use nzbvfs_arr::{Instance, Side, SonarrApi, SonarrV3};

    let body = mirror_series_body(&disk_series("sonarr_v4"), 7, "/nzb/library/tv").unwrap();
    let nzb = SonarrV3::new(Instance::new("nzb", "http://127.0.0.1:9", "k", Side::Nzb));

    // The gate is open on nzb, so the call reaches the transport and fails
    // there (nothing listens on port 9), rather than being skipped.
    assert!(nzb.add_series_mirrored(&body).is_err());
    assert_eq!(nzb.skipped_writes(), 0);
}
