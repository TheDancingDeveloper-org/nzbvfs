//! T1: the reader parses the generated fixture NZB and an obfuscated,
//! namespace-prefixed NZB; segments are ordered and their bytes sum to the
//! posted bytes.

use std::fs;

use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use nzbvfs_fixture::yenc::PostOptions;
use nzbvfs_nzb::Nzb;

#[test]
fn the_fixture_nzb_parses_in_order_and_sums_to_the_posted_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..48 * 1024u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    fs::write(&media, &data).unwrap();

    let options = FixtureOptions {
        kinds: vec![FixtureKind::Plain, FixtureKind::Rar5],
        post: PostOptions {
            article_size: 2048,
            ..Default::default()
        },
        ..Default::default()
    };
    let fixture = generate(&media, &tmp.path().join("fixture"), &options).unwrap();

    for release in &fixture.releases {
        let nzb = Nzb::open(&release.nzb).unwrap();
        assert_eq!(
            nzb.files.len(),
            release.posted.len(),
            "{}: one file per posted file",
            release.kind.as_str()
        );

        for (file, posted) in nzb.files.iter().zip(&release.posted) {
            assert_eq!(file.subject, posted.name);
            assert_eq!(file.poster, options.post.from);
            assert_eq!(file.date, options.post.date);
            assert!(file.posted_at.is_some(), "the RFC 2822 date parses");
            assert_eq!(file.groups, vec!["alt.binaries.fixture".to_string()]);
            assert_eq!(file.segments.len(), posted.articles.len());
            assert_eq!(
                file.total_bytes(),
                posted.articles.iter().map(|a| a.bytes as u64).sum::<u64>(),
                "{}: listed segment bytes sum",
                posted.name
            );

            for (index, segment) in file.segments.iter().enumerate() {
                assert_eq!(segment.number, index as u32 + 1);
                assert_eq!(
                    segment.message_id.as_str(),
                    posted.articles[index].message_id
                );
                assert_eq!(segment.bytes, posted.articles[index].bytes as u64);
            }
        }
    }
}

#[test]
fn an_obfuscated_namespace_prefixed_nzb_parses() {
    let xml = r#"<?xml version="1.0" encoding="utf-8"?>
<!DOCTYPE nzb PUBLIC "-//newzBin//DTD NZB 1.1//EN" "http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd">
<n:nzb xmlns:n="http://www.newzbin.com/DTD/2003/nzb">
  <n:file poster="poster &quot;quoted&quot; &lt;poster@example&gt;" date="1763424000" subject="[2/2] &quot;Show.S01E01.1080p.mkv&quot; yEnc (2/2)">
    <n:groups>
      <n:group>alt.binaries.tv</n:group>
      <n:group> alt.binaries.multimedia </n:group>
    </n:groups>
    <n:segments>
      <n:segment bytes="4096" number="2">&lt;second&amp;part@example&gt;</n:segment>
      <n:segment bytes="2048" number="1">&lt;first&#64;example&gt;</n:segment>
    </n:segments>
  </n:file>
</n:nzb>
"#;
    let nzb = Nzb::parse_str(xml).unwrap();
    assert_eq!(nzb.files.len(), 1);
    let file = &nzb.files[0];
    assert_eq!(file.poster, "poster \"quoted\" <poster@example>");
    assert_eq!(file.subject, "[2/2] \"Show.S01E01.1080p.mkv\" yEnc (2/2)");
    assert_eq!(
        file.posted_at.unwrap().timestamp(),
        1_763_424_000,
        "a Unix-timestamp date is parsed"
    );
    assert_eq!(
        file.groups,
        vec![
            "alt.binaries.tv".to_string(),
            "alt.binaries.multimedia".to_string()
        ]
    );
    assert_eq!(file.total_bytes(), 6144);
    assert_eq!(file.segments.len(), 2);
    assert_eq!(file.segments[0].number, 1, "segments are sorted by number");
    assert_eq!(file.segments[0].message_id.as_str(), "<first@example>");
    assert_eq!(file.segments[1].number, 2);
    assert_eq!(
        file.segments[1].message_id.as_str(),
        "<second&part@example>"
    );
}

#[test]
fn a_repeated_segment_number_is_deduplicated() {
    // Real indexer NZBs repeat segment numbers on unused .par2 files and
    // re-posted RAR segments; Ether and SABnzbd open these cleanly, so
    // `Nzb::parse` keeps the first occurrence rather than failing.
    let xml = r#"<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="p" date="0" subject="s">
    <segments>
      <segment bytes="1" number="1">&lt;a@b&gt;</segment>
      <segment bytes="2" number="1">&lt;c@d&gt;</segment>
    </segments>
  </file>
</nzb>"#;
    let nzb = Nzb::parse_str(xml).unwrap();
    assert_eq!(nzb.files.len(), 1);
    let file = &nzb.files[0];
    assert_eq!(file.segments.len(), 1, "duplicate segment number kept once");
    assert_eq!(file.segments[0].number, 1);
    assert_eq!(file.segments[0].message_id.as_str(), "<a@b>");
}

#[test]
fn a_bare_message_id_is_accepted_and_bracketed() {
    let xml = r#"<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="p" date="0" subject="s">
    <segments><segment bytes="1" number="1">bare@example</segment></segments>
  </file>
</nzb>"#;
    let nzb = Nzb::parse_str(xml).unwrap();
    assert_eq!(
        nzb.files[0].segments[0].message_id.as_str(),
        "<bare@example>"
    );
}

#[test]
fn a_file_without_segments_is_refused() {
    let xml = r#"<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="p" date="0" subject="empty.mkv"><groups/><segments/></file>
</nzb>"#;
    let error = Nzb::parse_str(xml).unwrap_err();
    assert!(error.to_string().contains("has no segments"), "{error}");
}

#[test]
fn the_head_password_is_exposed_and_absent_is_none() {
    let file = r#"<file poster="p" date="1" subject="a.rar"><groups><group>g</group></groups><segments><segment bytes="1" number="1">&lt;a@b&gt;</segment></segments></file>"#;
    let with = format!(
        r#"<?xml version="1.0"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb"><head><meta type="title">T</meta><meta type="password"> s3cr&amp;t </meta></head>{file}</nzb>"#
    );
    let nzb = Nzb::parse_str(&with).unwrap();
    assert_eq!(nzb.password(), Some("s3cr&t"));

    let without = format!(r#"<nzb><head><meta type="title">T</meta></head>{file}</nzb>"#);
    assert_eq!(Nzb::parse_str(&without).unwrap().password(), None);

    let empty = format!(r#"<nzb><head><meta type="password"></meta></head>{file}</nzb>"#);
    assert_eq!(Nzb::parse_str(&empty).unwrap().password(), None);
}
