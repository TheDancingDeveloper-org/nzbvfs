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
}

impl Member {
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
