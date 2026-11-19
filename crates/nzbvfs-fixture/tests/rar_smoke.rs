//! The generated archives open with Atlas's own readers.

use std::fs;

use nzbvfs_fixture::fixture::{FixtureKind, FixtureOptions, generate};

#[test]
fn generated_rar_and_7z_archives_open_with_atlas() {
    let tmp = tempfile::tempdir().unwrap();
    let media = tmp.path().join("Episode.S01E01.mkv");
    let data: Vec<u8> = (0..24 * 1024u32).map(|n| (n * 7 % 251) as u8).collect();
    fs::write(&media, &data).unwrap();

    let fixture = generate(
        &media,
        &tmp.path().join("fixture"),
        &FixtureOptions {
            kinds: vec![FixtureKind::Rar5, FixtureKind::Rar4, FixtureKind::Sevenz],
            ..Default::default()
        },
    )
    .unwrap();

    let rar5 = fixture.release(FixtureKind::Rar5).unwrap();
    let volumes: Vec<_> = rar5
        .files
        .iter()
        .filter(|path| path.extension().is_some_and(|e| e == "rar"))
        .collect();
    assert_eq!(volumes.len(), 3, "the RAR5 set has three volumes");
    for volume in volumes {
        let bytes = fs::read(volume).unwrap();
        let listing = atlas::archive::rar::list(&bytes);
        assert!(!listing.damaged, "{} is not damaged", volume.display());
        assert!(
            listing.complete,
            "{} reaches the end header",
            volume.display()
        );
        let entry = listing.files.first().expect("one member");
        assert_eq!(entry.name, "Episode.S01E01.mkv");
        assert_eq!(entry.size, Some(data.len() as u64));
    }

    let rar4 = fixture.release(FixtureKind::Rar4).unwrap();
    let volumes: Vec<_> = rar4
        .files
        .iter()
        .filter(|path| path.extension().is_some_and(|e| e == "rar"))
        .collect();
    assert_eq!(volumes.len(), 3, "the RAR4 set has three volumes");
    for volume in &volumes {
        let bytes = fs::read(volume).unwrap();
        let listing = atlas::archive::rar::list(&bytes);
        assert!(!listing.damaged, "{} is not damaged", volume.display());
        assert!(
            listing.complete,
            "{} reaches the end header",
            volume.display()
        );
        let entry = listing.files.first().expect("one member");
        assert_eq!(entry.name, "Episode.S01E01.mkv");
        assert_eq!(entry.size, Some(data.len() as u64));
    }

    let sevenz = fixture.release(FixtureKind::Sevenz).unwrap();
    let bytes = fs::read(sevenz.files.first().unwrap()).unwrap();
    let listing = atlas::archive::sevenz::list(&bytes, &[]);
    assert!(!listing.damaged, "7z header is valid");
    assert!(listing.complete);
    assert_eq!(listing.files.first().unwrap().name, "Episode.S01E01.mkv");
    assert_eq!(listing.files.first().unwrap().size, Some(data.len() as u64));
}
