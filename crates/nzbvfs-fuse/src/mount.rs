//! Mount configuration and the `mount()` entry point.

use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use fuser::{MountOption, Session, SessionUnmounter};
use nzbvfs_catalog::Catalog;
use nzbvfs_engine::{ByteSource, Engine};

use crate::fs::FuseFs;

/// How the catalogue is exposed to the host.
///
/// See the crate documentation for what each option does in the mount. The
/// defaults match the deployment: uid/gid 1000, `allow_other`,
/// `auto_unmount` and `default_permissions` on, at `/mnt/nzbvfs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountConfig {
    /// Host directory the filesystem is mounted on. It must already exist.
    pub mount_path: PathBuf,
    /// Directory whose filesystem backs this mount: the decoded-segment cache,
    /// the only storage a release's data occupies. `statfs` reports that
    /// filesystem's free and total blocks, because the mount itself holds no
    /// bytes — a release lives on the provider and an import is a rename.
    ///
    /// `None` falls back to the mount point's parent directory. That is right
    /// for the deployment's layout (the mount is a subdirectory of the array
    /// holding `cache/` and `state/`), and lets a caller that has not set it
    /// still report a truthful, non-zero size.
    pub statfs_path: Option<PathBuf>,
    /// Owner uid reported by `getattr`.
    pub uid: u32,
    /// Owner gid reported by `getattr`.
    pub gid: u32,
    /// Pass `allow_other`, so a mount owned by the service user is visible to
    /// Plex/Sonarr. Non-root mounts need `user_allow_other` in
    /// `/etc/fuse.conf`.
    pub allow_other: bool,
    /// Pass `auto_unmount`, so `fusermount3` unmounts when the process exits.
    pub auto_unmount: bool,
    /// Pass `default_permissions`, so the kernel enforces the reported modes.
    pub default_permissions: bool,
    /// Upper bound on one read from the engine. A read that exceeds it is
    /// treated like a provider timeout (`EAGAIN` once, then `EIO`), so a stuck
    /// source cannot hold a FUSE request for ever.
    pub read_timeout: Duration,
    /// Member reads served at once. Reads run off the FUSE session thread, so
    /// one stream waiting on the provider no longer stalls the others
    /// (WI-4442); beyond this bound they queue in arrival order. The kernel's
    /// background-request limit is raised to match at mount time.
    pub max_reads: usize,
}

impl Default for MountConfig {
    fn default() -> Self {
        MountConfig {
            mount_path: PathBuf::from("/mnt/nzbvfs"),
            statfs_path: None,
            uid: 1000,
            gid: 1000,
            allow_other: true,
            auto_unmount: true,
            default_permissions: true,
            read_timeout: Duration::from_secs(120),
            max_reads: crate::dispatch::DEFAULT_MAX_READS,
        }
    }
}

impl MountConfig {
    /// A configuration for one host mount directory, with the deployment
    /// defaults for everything else.
    pub fn new(mount_path: impl Into<PathBuf>) -> Self {
        MountConfig {
            mount_path: mount_path.into(),
            ..MountConfig::default()
        }
    }

    /// The directory `statfs` reports space from: the configured backing path,
    /// or the mount point's parent when none is set.
    pub fn space_path(&self) -> Option<&Path> {
        self.statfs_path
            .as_deref()
            .or_else(|| self.mount_path.parent())
    }

    /// The `fuser` options this configuration describes.
    pub fn options(&self) -> Vec<MountOption> {
        let mut options = vec![
            MountOption::FSName("nzbvfs".into()),
            MountOption::Subtype("nzbvfs".into()),
            MountOption::NoDev,
            MountOption::NoSuid,
        ];
        if self.allow_other {
            options.push(MountOption::AllowOther);
        }
        if self.auto_unmount {
            options.push(MountOption::AutoUnmount);
        }
        if self.default_permissions {
            options.push(MountOption::DefaultPermissions);
        }
        options
    }
}

impl fmt::Display for MountConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (uid={} gid={} allow_other={} auto_unmount={} default_permissions={} read_timeout={:?} max_reads={})",
            self.mount_path.display(),
            self.uid,
            self.gid,
            self.allow_other,
            self.auto_unmount,
            self.default_permissions,
            self.read_timeout,
            self.max_reads,
        )
    }
}

/// Mount the catalogue and serve it until SIGTERM/SIGINT.
///
/// The caller supplies its runtime [`Handle`](tokio::runtime::Handle); this
/// function never builds or owns a runtime. The blocking `Session::run` loop
/// is handed to `spawn_blocking` on that handle, so the caller's reactor stays
/// free. On either signal the session is unmounted; `fusermount3 -u` is tried
/// afterwards as a fallback for a mount that is still present. The filesystem
/// is read-only apart from catalogue path metadata.
pub async fn mount<S>(
    catalog: Catalog,
    engine: std::sync::Arc<Engine<S>>,
    config: MountConfig,
    handle: tokio::runtime::Handle,
) -> io::Result<()>
where
    S: ByteSource + 'static,
{
    if !config.mount_path.is_dir() {
        // A killed container leaves its FUSE mount behind: the path still
        // exists but stat fails with ENOTCONN, so `is_dir` is false and every
        // restart would fail the same way, with no way back that does not
        // need host access. The mount belongs to the uid this process runs
        // as, so a lazy unmount clears it; with nothing mounted the call is
        // an error that is deliberately ignored.
        clear_stale_mount(&config.mount_path);
    }
    if !config.mount_path.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "mount path {} is not a directory",
                config.mount_path.display()
            ),
        ));
    }
    if !Path::new("/dev/fuse").exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "/dev/fuse is absent: this host cannot mount FUSE filesystems",
        ));
    }

    let filesystem = FuseFs::new(catalog, engine, config.clone(), handle.clone());
    let mut session = Session::new(filesystem, &config.mount_path, &config.options())?;
    log::info!("nzbvfs: mounted at {config}");

    let unmounter = session.unmount_callable();
    spawn_signal_unmounter(unmounter, handle.clone());

    let result = handle.spawn_blocking(move || session.run()).await;
    unmount_fallback(&config.mount_path);
    let result = result
        .map_err(|error| io::Error::other(format!("nzbvfs: FUSE session task failed: {error}")))?;
    log::info!("nzbvfs: unmounted from {}", config.mount_path.display());
    result
}

/// Try to unmount a mountpoint that a previous process left behind.
///
/// `fusermount3` refuses a mount owned by another user, and that refusal is
/// fine: it means this process has nothing it may clear, and the caller's
/// `is_dir` check reports the real problem. Nothing here is fatal.
fn clear_stale_mount(mount_path: &Path) {
    match std::process::Command::new("fusermount3")
        .arg("-u")
        .arg("-z")
        .arg(mount_path)
        .status()
    {
        Ok(status) if status.success() => {
            log::info!("nzbvfs: cleared a stale mount at {}", mount_path.display());
        }
        Ok(_) => {}
        Err(error) => log::debug!(
            "nzbvfs: could not run fusermount3 for {}: {error}",
            mount_path.display()
        ),
    }
}

fn spawn_signal_unmounter(mut unmounter: SessionUnmounter, handle: tokio::runtime::Handle) {
    handle.spawn(async move {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(error) => {
                log::error!("nzbvfs: cannot watch SIGTERM: {error}");
                return;
            }
        };
        let mut interrupt = match signal(SignalKind::interrupt()) {
            Ok(signal) => signal,
            Err(error) => {
                log::error!("nzbvfs: cannot watch SIGINT: {error}");
                return;
            }
        };
        tokio::select! {
            _ = terminate.recv() => log::info!("nzbvfs: SIGTERM, unmounting"),
            _ = interrupt.recv() => log::info!("nzbvfs: SIGINT, unmounting"),
        }
        if let Err(error) = unmounter.unmount() {
            log::debug!("nzbvfs: session unmount returned: {error}");
        }
    });
}

/// Best-effort `fusermount3 -u` (then `fusermount -u`) after the session loop
/// has ended. The process's own unmount normally wins; this cleans up the
/// case where the kernel dropped the session but left the mount point busy.
fn unmount_fallback(path: &Path) {
    for binary in ["fusermount3", "fusermount"] {
        let status = Command::new(binary)
            .arg("-u")
            .arg("-z")
            .arg(OsStr::new(path))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        match status {
            Ok(status) if status.success() => {
                log::debug!("nzbvfs: {binary} -u {} succeeded", path.display());
                return;
            }
            Ok(_) => {}
            Err(error) => log::debug!("nzbvfs: cannot run {binary}: {error}"),
        }
    }
}
