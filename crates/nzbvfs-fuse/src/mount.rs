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
    /// How long the kernel may cache the attributes and directory entries of
    /// catalogue files (WI-4488). A file's size and mtime are fixed at intake
    /// and a rename done through the mount drops the entry, so this can be
    /// long. A file removed from the catalogue behind the mount's back stays
    /// visible for up to this long; opening it then fails with `ENOENT`.
    pub attr_ttl: Duration,
    /// How long the kernel may cache directories and scratch files. A
    /// directory's mtime moves when a release lands beneath it, so this is
    /// short: a new release is visible within this time even to a caller that
    /// holds the old attributes. New names are visible at once, because a
    /// failed lookup is never cached.
    pub dir_ttl: Duration,
    /// Threads serving `lookup`, `getattr`, `readdir` and `open`. `1` serves
    /// them on the session thread, as before WI-4488.
    pub threads: usize,
    /// Kernel readahead to ask for, in bytes. Also written to the mount's
    /// `read_ahead_kb` in sysfs after mounting, because the kernel caps the
    /// negotiated value at that setting (128 KiB by default).
    pub read_ahead_bytes: u32,
}

/// Default number of metadata threads.
pub const DEFAULT_THREADS: usize = 4;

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
            attr_ttl: crate::fs::DEFAULT_ATTR_TTL,
            dir_ttl: crate::fs::TTL,
            threads: DEFAULT_THREADS,
            read_ahead_bytes: crate::fs::DEFAULT_READ_AHEAD,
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

    /// How long the kernel may cache the attributes of an entry of `kind`:
    /// [`attr_ttl`](Self::attr_ttl) for a catalogue file, [`dir_ttl`](Self::dir_ttl)
    /// for a directory.
    pub fn ttl_for(&self, kind: nzbvfs_catalog::EntryKind) -> Duration {
        match kind {
            nzbvfs_catalog::EntryKind::File => self.attr_ttl,
            nzbvfs_catalog::EntryKind::Dir => self.dir_ttl,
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
            "{} (uid={} gid={} allow_other={} auto_unmount={} default_permissions={} read_timeout={:?} max_reads={} attr_ttl={:?} dir_ttl={:?} threads={} read_ahead={})",
            self.mount_path.display(),
            self.uid,
            self.gid,
            self.allow_other,
            self.auto_unmount,
            self.default_permissions,
            self.read_timeout,
            self.max_reads,
            self.attr_ttl,
            self.dir_ttl,
            self.threads,
            self.read_ahead_bytes,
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

    // Resolve the mount root *before* the session exists. `canonicalize` lstats
    // the path, and once the FUSE mount is up that lstat becomes a getattr that
    // only the (not yet running) session loop can answer: it would hang here.
    let canonical_root = config
        .mount_path
        .canonicalize()
        .unwrap_or_else(|_| config.mount_path.clone());

    let filesystem = FuseFs::new(catalog, engine, config.clone(), handle.clone());
    let mut session = Session::new(filesystem, &config.mount_path, &config.options())?;
    log::info!("nzbvfs: mounted at {config}");

    let unmounter = session.unmount_callable();
    spawn_signal_unmounter(unmounter, handle.clone());

    // The sysfs write touches only /proc and /sys, never the mount root, but it
    // still runs on a thread of its own, after the loop below has started.
    let read_ahead_kib = config.read_ahead_bytes / 1024;
    let result_task = handle.spawn_blocking(move || session.run());
    handle.spawn_blocking(move || set_bdi_read_ahead(&canonical_root, read_ahead_kib));
    let result = result_task.await;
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

/// Raise the mount's `read_ahead_kb` in sysfs to `kib`.
///
/// `mount_path` must already be canonical: this function must not touch the
/// mount root (no `canonicalize`, `stat` or `read_dir`), because that is a FUSE
/// request and the caller may not have a running session loop yet.
///
/// The kernel caps the readahead a FUSE mount negotiates at the backing
/// device's `read_ahead_kb`, which starts at 128 KiB whatever the filesystem
/// asked for in `FUSE_INIT`. Writing the setting after the mount lifts the
/// cap. It needs a writable `/sys`: Docker mounts it read-only, so a failure
/// is logged as a warning and the mount carries on (see docs/operations.md
/// for the host-side one-shot that does the same).
fn set_bdi_read_ahead(mount_path: &Path, kib: u32) {
    let mountinfo = match std::fs::read_to_string("/proc/self/mountinfo") {
        Ok(text) => text,
        Err(error) => {
            log::warn!("nzbvfs: cannot read /proc/self/mountinfo, readahead left as is: {error}");
            return;
        }
    };
    let canonical = mount_path;
    let Some(device) = mountinfo_device(&mountinfo, canonical) else {
        log::warn!(
            "nzbvfs: {} is not in /proc/self/mountinfo, readahead left as is",
            canonical.display()
        );
        return;
    };
    let file = Path::new("/sys/class/bdi")
        .join(&device)
        .join("read_ahead_kb");
    let before = std::fs::read_to_string(&file)
        .ok()
        .map(|text| text.trim().to_string());
    match std::fs::write(&file, kib.to_string()) {
        Ok(()) => {
            let after = std::fs::read_to_string(&file)
                .ok()
                .map(|text| text.trim().to_string());
            log::info!(
                "nzbvfs: bdi {device} read_ahead_kb {} -> {} (wanted {kib})",
                before.as_deref().unwrap_or("?"),
                after.as_deref().unwrap_or("?"),
            );
        }
        Err(error) => log::warn!(
            "nzbvfs: cannot set {} to {kib} (now {}): {error}; kernel readahead stays \
             capped at that value. Set it from the host, e.g. \
             `echo {kib} > {}`",
            file.display(),
            before.as_deref().unwrap_or("?"),
            file.display(),
        ),
    }
}

/// The `major:minor` of the mount at `path`, from `/proc/self/mountinfo`
/// text. The last matching line wins, so a mount stacked over another is the
/// one found.
fn mountinfo_device(mountinfo: &str, path: &Path) -> Option<String> {
    let wanted = path.to_str()?;
    mountinfo
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let device = fields.nth(2)?;
            let mount_point = fields.nth(1)?;
            (unescape_mountinfo(mount_point) == wanted).then(|| device.to_string())
        })
        .next_back()
}

/// Undo mountinfo's octal escapes (`\040` is a space).
fn unescape_mountinfo(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\'
            && let Some(digits) = field.get(index + 1..index + 4)
            && let Ok(value) = u8::from_str_radix(digits, 8)
        {
            out.push(value);
            index += 4;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mountinfo_names_the_device_of_a_mount() {
        let text = "36 25 0:44 / /mnt/nzbvfs rw,nosuid - fuse.nzbvfs nzbvfs rw\n\
                    37 25 0:45 / /mnt/with\\040space rw - fuse.nzbvfs nzbvfs rw\n";
        assert_eq!(
            mountinfo_device(text, Path::new("/mnt/nzbvfs")).as_deref(),
            Some("0:44")
        );
        assert_eq!(
            mountinfo_device(text, Path::new("/mnt/with space")).as_deref(),
            Some("0:45")
        );
        assert_eq!(mountinfo_device(text, Path::new("/mnt/other")), None);
    }
}
