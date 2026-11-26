//! On-request copy of quality profiles, custom formats, indexers and naming
//! from the existing (disk) arr to the nzb arr (WI-4550, design 4.6).
//!
//! Nothing here runs on a timer or at start-up. A copy happens only when a
//! caller makes one request with [`request_copy`]. With the sync master flag
//! off, no arr client is built and nothing is read or written.
//!
//! The copy itself is `nzbvfs_arr::copy_settings_with_secrets`. This module only
//! chooses the two clients: the disk instance is the source (its gate is closed,
//! so it is read and never written), the nzb instance is the target (its gate is
//! open for creates).

use std::fmt;

use nzbvfs_arr::{
    ArrError, CopyOptions, CopyReport, IndexerSecrets, Instance, Side, SonarrV3,
    copy_settings_with_secrets,
};

use crate::config::{SyncConfig, SyncSettings};

/// Why a copy request did not run.
#[derive(Debug)]
pub enum CopyRequestError {
    /// The sync master flag is off. Nothing was built, read or written.
    SyncOff,
    /// The arr copy refused or failed before it could report.
    Arr(ArrError),
}

impl fmt::Display for CopyRequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CopyRequestError::SyncOff => write!(f, "sync is off; nothing copied"),
            CopyRequestError::Arr(e) => write!(f, "copy refused: {e}"),
        }
    }
}

impl std::error::Error for CopyRequestError {}

/// The source (disk instance, gate closed) and the target (nzb instance, gate
/// open) for one copy. Building them sends no request.
pub fn copy_clients(s: &SyncSettings) -> (SonarrV3, SonarrV3) {
    let disk = Instance::new("sonarr-disk", &s.disk.base_url, &s.disk.api_key, Side::Disk);
    let nzb = Instance::new("sonarr-nzb", &s.nzb.base_url, &s.nzb.api_key, Side::Nzb);
    (SonarrV3::new(disk), SonarrV3::new(nzb))
}

/// Run one copy of the kinds in `opts`, on request. `secrets` supplies values
/// for masked indexer fields, by (indexer name, field name); see
/// [`CopyReport::needs_secrets`] for the ones still missing.
///
/// Returns [`CopyRequestError::SyncOff`] without contacting either arr when the
/// sync flag is off. Running it again creates nothing new: the arr copy matches
/// by name.
pub fn request_copy(
    config: &SyncConfig,
    opts: CopyOptions,
    secrets: &IndexerSecrets,
) -> Result<CopyReport, CopyRequestError> {
    let SyncConfig::On(settings) = config else {
        return Err(CopyRequestError::SyncOff);
    };
    let (source, target) = copy_clients(settings);
    copy_settings_with_secrets(&source, &target, opts, secrets).map_err(CopyRequestError::Arr)
}
