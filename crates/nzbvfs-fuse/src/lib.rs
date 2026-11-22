//! Read-only FUSE filesystem over the catalogue, with metadata-only rename.
//!
//! The mount is a view of the catalogue's `ready` rows: every leaf is a file
//! whose size and mtime are the values stored at intake, and every ancestor is
//! a directory. Reads go to [`Engine::read_at`](nzbvfs_engine::Engine); nothing
//! on this path fetches, mutates or republishes a release.
//!
//! Metadata operations exist so Sonarr can use the mount as its import root:
//!
//! - `rename` within the mount rewrites the catalogue `path` only (file
//!   contents are never copied). A destination on another filesystem is
//!   rejected by the kernel with `EXDEV` before FUSE is asked; the filesystem
//!   also refuses a destination inode it does not know with `EXDEV`.
//! - `mkdir` is allowed as an empty, metadata-only row.
//! - `unlink` and `rmdir` remove catalogue rows.
//! - `write`, `create`, `setattr` and write-opens return `EROFS`.
//! - `statfs` reports the filesystem of [`MountConfig::statfs_path`] — the
//!   decoded-segment cache — so a consumer that checks free space before
//!   writing sees the real store. A zeroed reply makes Sonarr reject every
//!   release as "exceeding available disk space"; the mount itself holds no
//!   bytes and an import is a rename.
//!
//! Read errors follow the design's mapping: a missing article is `EIO`, a
//! timeout is `EAGAIN` once for that release/offset and `EIO` afterwards, and
//! every failure is logged at debug with the release id and offset.
//!
//! # Mount options
//!
//! [`MountConfig`] carries everything the process needs to mount:
//!
//! - `mount_path` — the host directory the filesystem appears at.
//! - `uid` / `gid` — the owner reported by `getattr` (1000/1000 by default,
//!   matching the container user that runs Sonarr and Plex).
//! - `allow_other` — pass `allow_other` so Plex and Sonarr can see a mount
//!   owned by the service user. A non-root mount needs `user_allow_other` in
//!   `/etc/fuse.conf`.
//! - `auto_unmount` — let `fusermount3` tear the mount down when the process
//!   exits, including a crash.
//! - `default_permissions` — let the kernel enforce the 0755/0644 modes the
//!   filesystem reports. The filesystem still returns `EROFS` for every write
//!   attempt; this option only stops a caller earlier when it lacks read
//!   permission.
//! - `statfs_path` — the directory whose filesystem `statfs` reports. `None`
//!   falls back to the mount point's parent.
//!
//! [`mount`] installs SIGTERM/SIGINT handling, unmounts cleanly on either
//! signal (falling back to `fusermount3 -u`) and returns.
//!
//! T11 (`tests/t11_fuse.rs`) mounts this in-process. It skips only when
//! `/dev/fuse` is absent; any mount failure on a host that has the device is a
//! test failure.

mod dispatch;
mod fs;
mod mount;

pub use dispatch::{DEFAULT_MAX_READS, MetaPool, ReadPool};
pub use fs::{DEFAULT_ATTR_TTL, DEFAULT_READ_AHEAD, FuseFs, TTL};
pub use mount::{MountConfig, mount};
