//! Rows and values the catalogue returns.

use nzbvfs_engine::Layout;

use crate::error::{CatalogError, Result};

/// A member's publication state. The only transitions are
/// `pending -> ready` and `pending -> failed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Pending,
    Ready,
    Failed,
}

impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            State::Pending => "pending",
            State::Ready => "ready",
            State::Failed => "failed",
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value {
            "pending" => Ok(State::Pending),
            "ready" => Ok(State::Ready),
            "failed" => Ok(State::Failed),
            other => Err(CatalogError::Corrupt(format!(
                "unknown member state {other:?}"
            ))),
        }
    }
}

/// One catalogue row: one inner member of one release.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub id: i64,
    pub path: String,
    pub nzb_blob: Vec<u8>,
    pub member_index: u32,
    pub size: u64,
    pub mtime: i64,
    pub layout_json: Option<String>,
    pub state: State,
    pub sab_nzo_id: Option<String>,
    pub category: Option<String>,
    pub error: Option<String>,
    /// The release's SAB name (WI-4486). `None` on rows written before the
    /// column existed.
    pub release_name: Option<String>,
    /// The job's storage directory as SAB reports it (WI-4513). `None` on
    /// rows written before the column existed.
    pub storage_dir: Option<String>,
}

impl Member {
    /// The release this member belongs to, named as SAB names it. Rows that
    /// carry no stored name fall back to the directory the file sits in: the
    /// old behaviour, correct only for a member directly under its release.
    pub fn release(&self) -> String {
        if let Some(name) = self.release_name.as_deref().filter(|name| !name.is_empty()) {
            return name.to_string();
        }
        release_dir_name(&self.path)
    }

    /// Parse the stored layout. A ready row always has one; pending and failed
    /// rows do not.
    pub fn layout(&self) -> Result<Option<Layout>> {
        let Some(json) = &self.layout_json else {
            return Ok(None);
        };
        Layout::from_json(json)
            .map(Some)
            .map_err(CatalogError::from)
    }
}

/// A row to insert. The catalogue assigns the id and forces `pending`; only
/// [`Catalog::mark_ready`](crate::Catalog::mark_ready) can publish it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewMember {
    pub path: String,
    pub nzb_blob: Vec<u8>,
    pub member_index: u32,
    pub size: u64,
    pub mtime: i64,
    pub sab_nzo_id: Option<String>,
    pub category: Option<String>,
    pub release_name: Option<String>,
    pub storage_dir: Option<String>,
}

impl NewMember {
    pub fn new(
        path: impl Into<String>,
        nzb_blob: impl Into<Vec<u8>>,
        member_index: u32,
        size: u64,
        mtime: i64,
    ) -> Self {
        NewMember {
            path: path.into(),
            nzb_blob: nzb_blob.into(),
            member_index,
            size,
            mtime,
            sab_nzo_id: None,
            category: None,
            release_name: None,
            storage_dir: None,
        }
    }

    pub fn with_sab_nzo_id(mut self, id: impl Into<String>) -> Self {
        self.sab_nzo_id = Some(id.into());
        self
    }

    pub fn with_category(mut self, category: impl Into<String>) -> Self {
        self.category = Some(category.into());
        self
    }

    pub fn with_storage_dir(mut self, dir: impl Into<String>) -> Self {
        self.storage_dir = Some(dir.into());
        self
    }

    pub fn with_release_name(mut self, name: impl Into<String>) -> Self {
        self.release_name = Some(name.into());
        self
    }
}

/// True for a directory name that sits inside a release rather than naming
/// one: `Season 1`, `Season_02`, `Series 3`, `S01`, `Specials`.
fn is_season_dir(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    if lower == "specials" {
        return true;
    }
    let rest = ["season", "series", "s"]
        .iter()
        .find_map(|p| lower.strip_prefix(p))
        .map(|r| r.trim_start_matches([' ', '_', '.', '-']));
    matches!(rest, Some(r) if !r.is_empty() && r.len() <= 3 && r.bytes().all(|b| b.is_ascii_digit()))
}

/// The release directory a path sits under: the nearest ancestor that is not
/// a season subfolder. Never returns `Season 1` for a season pack.
pub(crate) fn release_dir_name(path: &str) -> String {
    std::path::Path::new(path)
        .ancestors()
        .skip(1)
        .filter_map(|dir| dir.file_name().and_then(|n| n.to_str()))
        .find(|name| !is_season_dir(name))
        .unwrap_or("download")
        .to_string()
}

/// What a path is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Dir,
}

/// A row a startup rebind dropped because, once the host mount prefix was
/// stripped, it collided with another row. The newer row (the higher member
/// id) was kept at the path; this records the loss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RebindConflict {
    pub path: String,
    pub kept_member_id: i64,
    pub dropped_member_id: i64,
    pub recorded_at: i64,
}

/// The result of stat-ing a path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stat {
    pub path: String,
    pub kind: EntryKind,
    pub size: u64,
    pub mtime: i64,
}

/// One child returned by a directory listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirEntry {
    pub name: String,
    pub path: String,
    pub kind: EntryKind,
    pub size: u64,
    pub mtime: i64,
}

#[cfg(test)]
mod release_dir_tests {
    use super::release_dir_name;

    #[test]
    fn season_subfolders_are_walked_past() {
        assert_eq!(
            release_dir_name("/tv/Show.S01.1080p/Season 1/e01.mkv"),
            "Show.S01.1080p"
        );
        assert_eq!(release_dir_name("/tv/Rel/S02/e01.mkv"), "Rel");
        assert_eq!(release_dir_name("/tv/Rel/e01.mkv"), "Rel");
        assert_eq!(release_dir_name("/e01.mkv"), "download");
    }
}
