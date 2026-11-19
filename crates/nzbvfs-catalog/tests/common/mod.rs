use nzbvfs_catalog::{Catalog, NewMember};
use nzbvfs_engine::{Chunk, Container, Layout, MemberLayout, SegmentRef, VolumeLayout};

pub fn layout(name: &str, size: u64) -> Layout {
    Layout {
        version: nzbvfs_engine::LAYOUT_VERSION,
        container: Container::Plain,
        members: vec![MemberLayout {
            name: name.to_string(),
            size,
            chunks: vec![Chunk {
                volume: 0,
                data_start: 0,
                len: size,
                iv: None,
            }],
        }],
        parity: None,
        crypt: None,
        volumes: vec![VolumeLayout {
            name: name.to_string(),
            length: size,
            segments: vec![SegmentRef {
                message_id: "<fixture@nzbvfs.invalid>".to_string(),
                number: 1,
                encoded_bytes: size.max(1),
            }],
        }],
    }
}

pub fn insert_ready(catalog: &Catalog, path: &str, size: u64, mtime: i64) -> i64 {
    let file_name = path.rsplit('/').next().unwrap_or("member");
    let id = catalog
        .insert(&NewMember::new(path, b"nzb-bytes".to_vec(), 0, size, mtime))
        .unwrap();
    catalog
        .mark_ready(id, &layout(file_name, size), mtime)
        .unwrap();
    id
}
