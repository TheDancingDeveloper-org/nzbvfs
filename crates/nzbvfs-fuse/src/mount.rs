//! Mount configuration and the blocking `mount()` entry point.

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
}

impl Default for MountConfig {
    fn default() -> Self {
        MountConfig {
            mount_path: PathBuf::from("/mnt/nzbvfs"),
            uid: 1000,
            gid: 1000,
            allow_other: true,
            auto_unmount: true,
            default_permissions: true,
            read_timeout: Duration::from_secs(120),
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
            "{} (uid={} gid={} allow_other={} auto_unmount={} default_permissions={} read_timeout={:?})",
            self.mount_path.display(),
            self.uid,
            self.gid,
            self.allow_other,
            self.auto_unmount,
            self.default_permissions,
            self.read_timeout,
        )
    }
}

/// Mount the catalogue and serve it until SIGTERM/SIGINT.
///
/// The call blocks while mounted. On either signal the session is unmounted;
/// `fusermount3 -u` is tried afterwards as a fallback for a mount that is still
/// present. The filesystem is read-only apart from catalogue path metadata.
pub fn mount<S>(
    catalog: Catalog,
    engine: std::sync::Arc<Engine<S>>,
    config: MountConfig,
) -> io::Result<()>
where
    S: ByteSource + 'static,
{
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

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("nzbvfs-fuse")
        .enable_all()
        .build()?;
    let filesystem = FuseFs::new(catalog, engine, config.clone(), runtime.handle().clone());
    let mut session = Session::new(filesystem, &config.mount_path, &config.options())?;
    log::info!("nzbvfs: mounted at {config}");

    let unmounter = session.unmount_callable();
    spawn_signal_unmounter(unmounter);

    let result = session.run();
    drop(session);
    unmount_fallback(&config.mount_path);
    drop(runtime);
    log::info!("nzbvfs: unmounted from {}", config.mount_path.display());
    result
}

fn spawn_signal_unmounter(mut unmounter: SessionUnmounter) {
    let spawned = std::thread::Builder::new()
        .name("nzbvfs-signals".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            let runtime = match runtime {
                Ok(runtime) => runtime,
                Err(error) => {
                    log::error!("nzbvfs: cannot start signal watcher: {error}");
                    return;
                }
            };
            runtime.block_on(async {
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
            });
            if let Err(error) = unmounter.unmount() {
                log::debug!("nzbvfs: session unmount returned: {error}");
            }
        });
    if let Err(error) = spawned {
        log::error!("nzbvfs: cannot start signal watcher: {error}");
    }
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
