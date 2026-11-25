use nzbvfs_release::{ParseFailure, parse_release};

/// Rows of `tests/corpus/titles.tsv`: (title, expected summary).
fn corpus() -> Vec<(String, String)> {
    let text = include_str!("corpus/titles.tsv");
    text.lines()
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
        .map(|l| {
            let (t, e) = l.split_once('\t').expect("title<TAB>expected");
            (t.to_string(), e.to_string())
        })
        .collect()
}

#[test]
fn corpus_mismatch_rate_is_under_3_percent() {
    let rows = corpus();
    let mut bad = Vec::new();
    for (title, want) in &rows {
        let got = parse_release(title)
            .map(|p| p.summary())
            .unwrap_or_else(|e| format!("ERR {e}"));
        if &got != want {
            bad.push(format!("{title}\n  want {want}\n  got  {got}"));
        }
    }
    let rate = bad.len() as f64 / rows.len() as f64;
    eprintln!(
        "corpus: {} titles, {} mismatches ({:.2}%)",
        rows.len(),
        bad.len(),
        rate * 100.0
    );
    assert!(rate < 0.03, "mismatches:\n{}", bad.join("\n"));
    assert!(
        bad.is_empty(),
        "seed corpus should match exactly:\n{}",
        bad.join("\n")
    );
}

#[test]
fn unplaceable_titles_are_rejected_with_a_reason() {
    let cases = [
        ("", ParseFailure::Empty),
        (
            "[SubsPlease] Some Anime - 1015 (1080p) [ABCD1234].mkv",
            ParseFailure::AbsoluteNumbering,
        ),
        (
            "[Group] Some Anime - 12 [720p]",
            ParseFailure::AbsoluteNumbering,
        ),
        (
            "Show.Name.S01-S03.1080p.WEB-DL-GRP",
            ParseFailure::MultiSeason,
        ),
        (
            "Show.Name.Complete.Series.720p.BluRay-GRP",
            ParseFailure::MultiSeason,
        ),
        (
            "Some.Random.Thing.1080p.WEB-DL.x264-GRP",
            ParseFailure::NoSlot,
        ),
        ("Just a title", ParseFailure::NoSlot),
        ("S01E01.720p.HDTV.x264-GRP", ParseFailure::NoTitle),
    ];
    for (title, want) in cases {
        assert_eq!(parse_release(title).unwrap_err(), want, "{title}");
    }
}

#[test]
fn cam_and_telesync_have_no_quality() {
    for t in [
        "Movie.Name.2023.HDCAM.x264-GRP",
        "Movie.Name.2023.TELESYNC.720p.x264-GRP",
    ] {
        assert!(parse_release(t).unwrap().quality.is_none(), "{t}");
    }
}

#[test]
fn bad_calendar_date_is_not_a_daily_slot() {
    // 2024-13-45 is not a date; with no year before it, no slot.
    assert!(parse_release("Show.Name.2024.13.45.720p.WEB-GRP").is_ok_and(|p| p.air_date.is_none()));
}

#[test]
fn quality_ids_match_the_arr_table() {
    let q = |t: &str| parse_release(t).unwrap().quality.unwrap();
    assert_eq!(q("A.2020.1080p.WEB-DL.x264-G").id, 3);
    assert_eq!(q("A.2020.720p.HDTV.x264-G").id, 4);
    assert_eq!(q("A.2020.1080p.BluRay.x264-G").id, 7);
    assert_eq!(q("A.2020.1080p.BluRay.REMUX-G").id, 20);
    assert_eq!(q("A.2020.2160p.BluRay.REMUX-G").id, 21);
    assert_eq!(q("A.2020.2160p.WEB-DL-G").id, 18);
    assert_eq!(q("A.2020.DVDRip-G").id, 2);
}
