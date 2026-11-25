use nzbvfs_release::*;
use serde_json::json;

fn profile(lang: Option<&str>) -> QualityProfile {
    let mut v = json!({
        "id": 1, "name": "HD",
        "items": [
            {"quality": {"id": 1, "name": "SDTV"}, "items": [], "allowed": false},
            {"quality": {"id": 4, "name": "HDTV-720p"}, "items": [], "allowed": true},
            {"id": 1001, "name": "WEB 720p", "allowed": true, "items": [
                {"quality": {"id": 14, "name": "WEBRip-720p"}, "items": [], "allowed": true},
                {"quality": {"id": 5, "name": "WEBDL-720p"}, "items": [], "allowed": true}]},
            {"quality": {"id": 9, "name": "HDTV-1080p"}, "items": [], "allowed": false},
            {"id": 1002, "name": "WEB 1080p", "allowed": true, "items": [
                {"quality": {"id": 15, "name": "WEBRip-1080p"}, "items": [], "allowed": true},
                {"quality": {"id": 3, "name": "WEBDL-1080p"}, "items": [], "allowed": true}]},
            {"quality": {"id": 7, "name": "Bluray-1080p"}, "items": [], "allowed": true},
            {"quality": {"id": 19, "name": "Bluray-2160p"}, "items": [], "allowed": false}
        ]
    });
    if let Some(l) = lang {
        v["language"] = json!({"id": 1, "name": l});
    }
    QualityProfile::from_json(&v).unwrap()
}

fn defs() -> Vec<QualityDefinition> {
    parse_definitions(
        json!([
            {"quality": {"id": 3}, "minSize": 5.0, "maxSize": 50.0},
            {"quality": {"id": 5}, "minSize": 0.0, "maxSize": null},
            {"quality": {"id": 7}, "minSize": 0.0, "maxSize": 0}
        ])
        .as_array()
        .unwrap(),
    )
    .unwrap()
}

const MB: u64 = 1024 * 1024;

fn cand(title: &str) -> Candidate<'_> {
    Candidate {
        title,
        size_bytes: Some(1000 * MB),
        runtime_minutes: Some(45.0),
    }
}

fn reason(f: &QualityFilter, c: Candidate<'_>) -> RejectionReason {
    f.evaluate(&c).unwrap_err().reason
}

#[test]
fn default_range_is_lowest_to_highest_allowed() {
    let f = QualityFilter::new(profile(None), defs(), &FilterConfig::default()).unwrap();
    assert!(f.evaluate(&cand("Show.S01E01.720p.HDTV.x264-G")).is_ok());
    assert!(f.evaluate(&cand("Show.S01E01.1080p.BluRay.x264-G")).is_ok());
    // SDTV is in the profile but not allowed.
    assert!(matches!(
        reason(&f, cand("Show.S01E01.HDTV.x264-G")),
        RejectionReason::QualityNotAllowed(_)
    ));
    // 2160p Bluray is in the profile, not allowed.
    assert!(matches!(
        reason(&f, cand("Show.S01E01.2160p.BluRay.x265-G")),
        RejectionReason::QualityNotAllowed(_)
    ));
    // A quality the profile never mentions.
    assert!(matches!(
        reason(&f, cand("Show.S01E01.2160p.WEB-DL.x265-G")),
        RejectionReason::QualityNotInProfile(_)
    ));
}

#[test]
fn configured_min_and_max_narrow_the_range() {
    let cfg = FilterConfig {
        min_quality: Some(5),
        max_quality: Some(3),
        ..Default::default()
    };
    let f = QualityFilter::new(profile(None), defs(), &cfg).unwrap();
    assert!(f.evaluate(&cand("Show.S01E01.720p.WEB-DL.x264-G")).is_ok());
    assert!(f.evaluate(&cand("Show.S01E01.1080p.WEB-DL.x264-G")).is_ok());
    assert!(matches!(
        reason(&f, cand("Show.S01E01.720p.HDTV.x264-G")),
        RejectionReason::BelowMinimumQuality(_)
    ));
    assert!(matches!(
        reason(&f, cand("Show.S01E01.1080p.BluRay.x264-G")),
        RejectionReason::AboveMaximumQuality(_)
    ));
}

#[test]
fn bad_range_is_a_config_error() {
    let c = |min, max| FilterConfig {
        min_quality: min,
        max_quality: max,
        ..Default::default()
    };
    assert!(matches!(
        QualityFilter::new(profile(None), defs(), &c(Some(999), None)),
        Err(FilterError::UnknownQuality(999))
    ));
    assert!(matches!(
        QualityFilter::new(profile(None), defs(), &c(Some(7), Some(4))),
        Err(FilterError::MinAboveMax)
    ));
}

#[test]
fn size_limits_are_mb_per_minute() {
    let f = QualityFilter::new(profile(None), defs(), &FilterConfig::default()).unwrap();
    let t = "Show.S01E01.1080p.WEB-DL.x264-G"; // 5..50 MB/min
    let sized = |mb: u64, min: Option<f64>| Candidate {
        title: t,
        size_bytes: Some(mb * MB),
        runtime_minutes: min,
    };
    assert!(f.evaluate(&sized(1000, Some(45.0))).is_ok()); // 22 MB/min
    assert!(matches!(
        reason(&f, sized(100, Some(45.0))),
        RejectionReason::TooSmall { .. }
    ));
    assert!(matches!(
        reason(&f, sized(5000, Some(45.0))),
        RejectionReason::TooLarge { .. }
    ));
    // A limit applies but there is no runtime: never guessed.
    assert_eq!(
        reason(&f, sized(1000, None)),
        RejectionReason::SizeUnchecked
    );
    // Unlimited (null / 0 max, 0 min) needs neither.
    let no_size = Candidate {
        title: "Show.S01E01.1080p.BluRay.x264-G",
        size_bytes: None,
        runtime_minutes: None,
    };
    assert!(f.evaluate(&no_size).is_ok());
}

#[test]
fn language_rule_from_config_or_profile() {
    let eng = LanguageRule::only(vec![Language::English], true);
    let cfg = FilterConfig {
        languages: Some(eng),
        ..Default::default()
    };
    let f = QualityFilter::new(profile(None), defs(), &cfg).unwrap();
    assert!(f.evaluate(&cand("Show.S01E01.1080p.BluRay.x264-G")).is_ok()); // untagged ok
    assert!(
        f.evaluate(&cand("Show.S01E01.1080p.BluRay.MULTi.x264-G"))
            .is_ok()
    );
    assert_eq!(
        reason(&f, cand("Show.S01E01.1080p.BluRay.FRENCH.x264-G")),
        RejectionReason::Language
    );
    // No config: the profile's language applies.
    let f = QualityFilter::new(profile(Some("French")), defs(), &FilterConfig::default()).unwrap();
    assert!(
        f.evaluate(&cand("Show.S01E01.1080p.BluRay.FRENCH.x264-G"))
            .is_ok()
    );
    assert_eq!(
        reason(&f, cand("Show.S01E01.1080p.BluRay.GERMAN.x264-G")),
        RejectionReason::Language
    );
}

#[test]
fn unparsed_title_is_rejected_with_the_parse_reason() {
    let f = QualityFilter::new(profile(None), defs(), &FilterConfig::default()).unwrap();
    let r = f.evaluate(&cand("[Grp] Anime - 120 [1080p]")).unwrap_err();
    assert_eq!(
        r.reason,
        RejectionReason::Unparsed(ParseFailure::AbsoluteNumbering)
    );
    assert!(r.parsed.is_none());
    assert!(r.to_string().contains("absolute"));
    // Parsed but no quality: kept out, with the parse attached.
    let r = f.evaluate(&cand("Movie.Name.2010-GRP")).unwrap_err();
    assert_eq!(r.reason, RejectionReason::QualityUnknown);
    assert!(r.parsed.is_some());
}

#[test]
fn profile_groups_inherit_allowed_and_order_is_lowest_first() {
    let p = profile(None);
    assert_eq!(p.allowed_range(), Some((1, 7)));
    assert!(p.is_allowed(14) && p.is_allowed(3) && !p.is_allowed(1));
    assert_eq!(p.position_of(14), Some(2));
}

#[test]
fn diff_against_sonarr_parse() {
    let ours = parse_release("Show.Name.S01E02E03.1080p.WEB-DL.x264-GRP").unwrap();
    let same = json!({"parsedEpisodeInfo": {"seriesTitle": "Show Name", "seasonNumber": 1,
        "episodeNumbers": [2, 3], "releaseGroup": "GRP",
        "quality": {"quality": {"id": 3}, "revision": {"version": 1}}}});
    assert!(sonarr_radarr_diff(&same, &ours).is_empty());
    let off = json!({"parsedEpisodeInfo": {"seriesTitle": "Show Name", "seasonNumber": 1,
        "episodeNumbers": [2], "releaseGroup": "GRP",
        "quality": {"quality": {"id": 15}, "revision": {"version": 1}}}});
    assert_eq!(sonarr_radarr_diff(&off, &ours), vec!["episodes", "quality"]);
    assert_eq!(sonarr_radarr_diff(&json!({"title": "x"}), &ours).len(), 1);
}
