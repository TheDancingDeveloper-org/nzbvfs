//! The read-only view the Sync page shows (WI-4664), shared by nzbvfs-sync
//! (which publishes it) and nzbvfs-sab (which renders it). It has no field for
//! an arr API key: the page cannot show one.

/// What the Sync page shows beyond the catalogue's swap rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncSnapshot {
    /// `(arr name, version)`.
    pub arrs: Vec<(String, String)>,
    /// The current ladder step, for example "dry-run" or "swap to disk".
    pub step: String,
    pub owners: Vec<EpisodeOwner>,
}

/// Which side holds an episode and why.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EpisodeOwner {
    pub series: String,
    pub season: u32,
    pub episode: u32,
    pub owner: String,
    pub reason: String,
}
