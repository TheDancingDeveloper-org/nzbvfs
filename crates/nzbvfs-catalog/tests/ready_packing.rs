//! Ready NZBs are stored packed (WI-5868): a new bind stores a packed row,
//! a plain row an older build wrote still reads, and `ready_pack_batch`
//! rewrites the plain rows a few at a time without changing what is served.

#[allow(dead_code)]
mod common;

use common::layout;
use nzbvfs_catalog::{Catalog, ReadyBinding, ReadyNzb};
use nzbvfs_engine::{Chunk, Layout, SegmentRef, VolumeLayout};
use rusqlite::Connection;

fn sha(n: usize) -> String {
    format!("{n:064x}")
}

const CHUNKS: usize = 4000;
const CHUNK_LEN: u64 = 250;
/// The member size of [`big_layout`]: its chunk lengths summed.
const SIZE: u64 = CHUNKS as u64 * CHUNK_LEN;

/// A many-volume layout like a 50 GB RAR set, which is what bloats the file.
/// It passes `Layout::validate`: every chunk lies inside its volume and the
/// chunk lengths sum to the member's size.
fn big_layout() -> Layout {
    let mut l = layout("movie.mkv", SIZE);
    l.members[0].chunks = (0..CHUNKS)
        .map(|volume| Chunk {
            volume,
            data_start: 100,
            len: CHUNK_LEN,
            iv: None,
        })
        .collect();
    l.volumes = (0..CHUNKS)
        .map(|volume| VolumeLayout {
            name: format!("movie.part{volume:04}.rar"),
            length: 1000,
            segments: vec![SegmentRef {
                message_id: format!("<part{volume}@news.invalid>"),
                number: 1,
                encoded_bytes: 1000,
            }],
        })
        .collect();
    l
}

fn binding(n: usize, size: u64) -> ReadyBinding {
    ReadyBinding {
        slot: format!("slot-{n}"),
        path: format!("/Movies/Film {n} (2000)/Film {n} (2000).mkv"),
        title_key: format!("title-{n}"),
        release_id: format!("rel-{n}"),
        nzb_sha256: sha(n),
        member_index: 0,
        size,
        mtime: 1_700_000_000,
        binding_rev: 1,
    }
}

fn nzb_text(n: usize) -> Vec<u8> {
    let mut xml = String::from("<?xml version=\"1.0\"?><nzb>");
    for part in 0..500 {
        xml.push_str(&format!(
            "<file subject=\"film {n}\"><segments><segment bytes=\"716800\" number=\"{part}\">id{part}@news.invalid</segment></segments></file>"
        ));
    }
    xml.push_str("</nzb>");
    xml.into_bytes()
}

/// `(typeof, length)` of the stored layout and NZB, read around the catalogue.
fn stored(path: &std::path::Path, n: usize) -> (String, i64, String, i64) {
    let raw = Connection::open(path).unwrap();
    raw.query_row(
        "SELECT typeof(layout_json), length(layout_json), typeof(nzb_blob), length(nzb_blob)
         FROM ready_nzbs WHERE sha256 = ?1",
        [sha(n)],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )
    .unwrap()
}

/// Write a plain row the way a build before WI-5868 did.
fn insert_plain(path: &std::path::Path, n: usize) {
    let raw = Connection::open(path).unwrap();
    let json = big_layout().to_json().unwrap();
    raw.execute(
        "INSERT INTO ready_nzbs (sha256, nzb_blob, layout_json, release_name, opened_at)
         VALUES (?1, ?2, ?3, 'film', 1)",
        rusqlite::params![sha(n), nzb_text(n), json],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO ready_slots
             (slot, path, title_key, release_id, nzb_sha256, member_index, size, mtime, binding_rev)
         VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, 1, 1)",
        rusqlite::params![
            format!("slot-{n}"),
            format!("/Movies/Film {n} (2000)/Film {n} (2000).mkv"),
            format!("title-{n}"),
            format!("rel-{n}"),
            sha(n),
            SIZE as i64
        ],
    )
    .unwrap();
}

#[test]
fn a_new_bind_stores_the_nzb_and_layout_packed_and_serves_them_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalogue.sqlite");
    let catalog = Catalog::open(&path).unwrap();
    let l = big_layout();
    let blob = nzb_text(1);
    let plain_json = l.to_json().unwrap();
    catalog
        .ready_bind(
            &binding(1, SIZE),
            Some(ReadyNzb {
                sha256: &sha(1),
                nzb_blob: &blob,
                layout: &l,
                release_name: "film",
            }),
        )
        .unwrap();

    let (layout_type, layout_len, blob_type, blob_len) = stored(&path, 1);
    assert_eq!((layout_type.as_str(), blob_type.as_str()), ("blob", "blob"));
    assert!(layout_len * 4 < plain_json.len() as i64, "layout packed");
    assert!(blob_len * 2 < blob.len() as i64, "NZB packed");

    let file = catalog
        .ready_file("/Movies/Film 1 (2000)/Film 1 (2000).mkv")
        .unwrap()
        .unwrap();
    assert_eq!(file.nzb_blob, blob);
    assert_eq!(file.layout_json, plain_json);
    assert_eq!(file.release_name, "film");
    let (reread, name) = catalog.ready_nzb_layout(&sha(1)).unwrap().unwrap();
    assert_eq!((reread, name.as_str()), (l, "film"));
}

#[test]
fn a_plain_row_still_reads_and_a_bind_on_it_still_checks_the_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalogue.sqlite");
    let catalog = Catalog::open(&path).unwrap();
    insert_plain(&path, 2);

    let file = catalog
        .ready_file("/Movies/Film 2 (2000)/Film 2 (2000).mkv")
        .unwrap()
        .unwrap();
    assert_eq!(file.nzb_blob, nzb_text(2));
    assert_eq!(file.layout().unwrap().members[0].size, SIZE);
    assert!(catalog.ready_nzb_layout(&sha(2)).unwrap().is_some());

    // A second slot binds the stored NZB without carrying it again.
    catalog.ready_bind(&binding(22, SIZE).on(2), None).unwrap();
    assert!(
        catalog
            .ready_bind(&binding(23, SIZE - 1).on(2), None)
            .is_err()
    );
}

#[test]
fn packing_rewrites_plain_rows_in_batches_and_changes_nothing_served() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalogue.sqlite");
    let catalog = Catalog::open(&path).unwrap();
    for n in 1..=5 {
        insert_plain(&path, n);
    }
    let before: Vec<_> = (1..=5)
        .map(|n| {
            catalog
                .ready_file(&format!("/Movies/Film {n} (2000)/Film {n} (2000).mkv"))
                .unwrap()
                .unwrap()
        })
        .collect();
    assert_eq!(stored(&path, 3).0, "text");

    let (mut after, mut packed, mut batches) = (0, 0, 0);
    while let Some((rows, last)) = catalog.ready_pack_batch(after, 2).unwrap() {
        packed += rows;
        after = last;
        batches += 1;
    }
    assert_eq!((packed, batches), (5, 3), "five rows, two at a time");

    for n in 1..=5 {
        let (layout_type, layout_len, blob_type, blob_len) = stored(&path, n);
        assert_eq!((layout_type.as_str(), blob_type.as_str()), ("blob", "blob"));
        assert!(layout_len < 100_000 && blob_len < 20_000, "packed row {n}");
    }
    let after: Vec<_> = (1..=5)
        .map(|n| {
            catalog
                .ready_file(&format!("/Movies/Film {n} (2000)/Film {n} (2000).mkv"))
                .unwrap()
                .unwrap()
        })
        .collect();
    assert_eq!(before, after, "the same files are served");

    // Nothing left to pack, and a second run touches nothing.
    assert_eq!(catalog.ready_pack_batch(0, 2).unwrap(), None);
}

trait On {
    fn on(self, n: usize) -> Self;
}

impl On for ReadyBinding {
    /// The same binding, on the NZB stored for row `n`.
    fn on(mut self, n: usize) -> Self {
        self.nzb_sha256 = sha(n);
        self
    }
}
