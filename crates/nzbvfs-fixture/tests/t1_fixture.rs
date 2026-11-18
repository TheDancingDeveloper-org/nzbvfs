//! T1's fixture half: the generated NZB parses, its segments are ordered, the
//! bytes it lists are the posted bytes, and the articles decode back to the
//! files on disk.

use std::fs;
use std::path::Path;

use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};
use quick_xml::Reader;
use quick_xml::events::Event;

#[derive(Debug)]
struct ParsedSegment {
    bytes: usize,
    number: usize,
    message_id: String,
}

#[derive(Debug)]
struct ParsedFile {
    subject: String,
    segments: Vec<ParsedSegment>,
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

fn parse_nzb(path: &Path) -> Vec<ParsedFile> {
    let text = fs::read_to_string(path).unwrap();
    let mut reader = Reader::from_str(&text);
    let mut files = Vec::new();
    let mut current: Option<ParsedFile> = None;
    loop {
        match reader.read_event().unwrap() {
            Event::Start(event) if event.name().as_ref() == "file" => {
                let subject = event
                    .attributes()
                    .flatten()
                    .find(|attr| attr.key.as_ref() == "subject")
                    .map(|attr| {
                        attr.normalized_value(quick_xml::XmlVersion::Implicit1_0)
                            .map(|v| unescape(&v))
                            .unwrap()
                    })
                    .unwrap_or_default();
                current = Some(ParsedFile {
                    subject,
                    segments: Vec::new(),
                });
            }
            Event::Start(event) if event.name().as_ref() == "segment" => {
                let mut bytes = 0usize;
                let mut number = 0usize;
                for attr in event.attributes().flatten() {
                    match attr.key.as_ref() {
                        "bytes" => {
                            bytes = attr
                                .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                .unwrap()
                                .parse()
                                .unwrap()
                        }
                        "number" => {
                            number = attr
                                .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                .unwrap()
                                .parse()
                                .unwrap()
                        }
                        _ => {}
                    }
                }
                let raw = reader.read_text(quick_xml::name::QName("segment")).unwrap();
                let message_id = unescape(raw.xml10_content().as_ref());
                current
                    .as_mut()
                    .expect("segment outside a file")
                    .segments
                    .push(ParsedSegment {
                        bytes,
                        number,
                        message_id,
                    });
            }
            Event::End(event) if event.name().as_ref() == "file" => {
                files.push(current.take().expect("file start was not seen"));
            }
            Event::Eof => break,
            _ => {}
        }
    }
    files
}

#[test]
fn the_fixture_nzb_parses_in_order_and_sums_to_the_files() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..48 * 1024u32)
        .map(|n| (n.wrapping_mul(2654435761) >> 7) as u8)
        .collect();
    fs::write(&media, &data).unwrap();

    let options = FixtureOptions {
        kinds: vec![
            FixtureKind::Plain,
            FixtureKind::Rar5,
            FixtureKind::Rar4,
            FixtureKind::Sevenz,
        ],
        post: nzbvfs_fixture::yenc::PostOptions {
            article_size: 2048,
            ..Default::default()
        },
        ..Default::default()
    };
    let fixture = generate(&media, &tmp.path().join("fixture"), &options).unwrap();

    for release in &fixture.releases {
        let parsed = parse_nzb(&release.nzb);
        assert_eq!(
            parsed.len(),
            release.posted.len(),
            "{}: one <file> per posted file",
            release.kind.as_str()
        );

        for (index, file) in parsed.iter().enumerate() {
            let posted = &release.posted[index];
            assert_eq!(file.subject, posted.name);
            assert_eq!(
                file.segments.len(),
                posted.articles.len(),
                "{}: segment count",
                posted.name
            );

            let mut listed_bytes = 0usize;
            let mut decoded = Vec::new();
            for (n, segment) in file.segments.iter().enumerate() {
                assert_eq!(
                    segment.number,
                    n + 1,
                    "{}: segment numbers run 1..=N in order",
                    posted.name
                );
                assert_eq!(segment.message_id, posted.articles[n].message_id);
                assert_eq!(segment.bytes, posted.articles[n].bytes);
                listed_bytes += segment.bytes;

                let article = fixture
                    .store
                    .get(&segment.message_id)
                    .expect("article is in the store");
                decoded.extend(nntmux_yenc::decode(&article.body).unwrap().unwrap());
            }

            let expected_listed: usize = posted.articles.iter().map(|article| article.bytes).sum();
            assert_eq!(
                listed_bytes, expected_listed,
                "{}: segment bytes sum",
                posted.name
            );

            let on_disk = fs::read(&release.files[index]).unwrap();
            assert_eq!(
                decoded, on_disk,
                "{}: decoded articles equal the file",
                posted.name
            );
        }
    }
}

#[test]
fn every_generated_segment_has_a_unique_message_id() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("unique.mkv");
    fs::write(&media, vec![0x5a; 20 * 1024]).unwrap();
    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions::default(),
    )
    .unwrap();

    let mut ids: Vec<&String> = fixture.article_ids.iter().collect();
    let count = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), count);
    assert!(!ids.is_empty());
}
