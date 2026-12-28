# Operations

How to run the nzbvfs MVP1 stack on Node B, verify it, and roll it back. The
layout rule and the traps behind it are in `docs/internal/design/mvp1-design.md` §3.5 and
the POC overview §6–7; this page is the operator-facing half.

## Catalogue paths are mount-relative

The filesystem serves the mount root as `/`, and `readdir`/`lookup` answer
against catalogue paths directly. A row therefore never carries the host mount
prefix: a completed release is stored at `/complete/tv/<release>/<file>`, not
`/mnt/nzbvfs/complete/tv/<release>/<file>`.

The SAB side still reports `storage` and `outputPath` as absolute
`/mnt/nzbvfs/...`, because that is the path `sonarr-nzb` opens. It converts on
the way out; the catalogue stays relative.

Rows written before this rule (and any catalogue moved under a different mount)
are repaired once at startup: `rebind_mount_prefix` strips the configured
`NZBVFS_MOUNT` from every member and directory in one transaction, and is a
no-op on a catalogue that is already relative. If a member is missing from
Sonarr's view, check `stat` and `readdir` on the mount before suspecting
Sonarr — a prefixed row is invisible to both.

## statfs reports the cache, not the mount

`*arr` refuse a grab whose destination reports no free space ("Importing after
download will exceed available disk space"). The mount holds no bytes of its
own — import is a rename — so `statfs` reports the filesystem that actually
grows: the decoded-segment cache directory (`NZBVFS_CACHE`), or the
catalogue's directory when no cache is configured. On this deployment that is
the `4tnvme` array, which is also where `state/` lives.

A path that cannot be measured reports zeros rather than a guess. If Sonarr
starts refusing every release again, `df -h /mnt/nzbvfs` from inside
`sonarr-nzb` is the first check: real numbers mean the mount is healthy.

## The *arr write probe

The mount is read-only: a `create`, `open(O_WRONLY)`, `write` or `setattr` on
a catalogue path returns `EROFS`. The one exception is the root-folder probe
Sonarr, Radarr and Prowlarr run when a folder is added: each writes
`<app>_write_test.txt` into the folder it is checking and unlinks it again.
Those three names are accepted into an in-memory buffer capped at 64 KiB and
dropped on `unlink`; nothing is written to the store and no other name is
writable. Without it the apps report the folder as "not writable by user
'abc'" even though the import rename works.

## FUSE tuning

Set in the container environment; all optional (WI-4488).

| Variable | Default | Meaning |
| --- | --- | --- |
| `NZBVFS_ATTR_TTL_SECS` | 300 | How long the kernel caches attributes and entries of catalogue files. A member's size and mtime are fixed at intake and a rename through the mount drops the entry, so this is long. A file removed from the catalogue behind the mount's back stays visible for up to this long (opening it fails `ENOENT`). |
| `NZBVFS_DIR_TTL_SECS` | 1 | The same for directories, which change when a release lands. A new release is visible within this time. New names are visible at once: a failed lookup is never cached. |
| `NZBVFS_FUSE_THREADS` | 4 | Worker threads for `lookup`, `getattr`, `readdir` and `open`. `1` serves them on the FUSE session thread, as before. |
| `NZBVFS_READAHEAD_KIB` | 4096 | Kernel readahead, in KiB. |
| `NZBVFS_PREFETCH_MAX_WINDOW_MIB` | 16 | Cap on one stream's readahead window (was 64). |

**Page cache.** Members are opened with `FOPEN_KEEP_CACHE`, so the kernel
keeps a file's pages across opens. A member can change under its path (a
re-grab of the same release replaces the row; a repair rewrites its layout) and
the inode is keyed by path, so the mount guards against stale pages three ways:

1. `FUSE_AUTO_INVAL_DATA` is requested at init, so the kernel drops the pages
   when a refreshed attribute shows a different size or mtime.
2. `open` remembers a fingerprint of each member row (id, size, mtime, layout).
   The first open after it changes is answered *without* `FOPEN_KEEP_CACHE`,
   which makes the kernel drop the pages. This also catches a same-size,
   same-mtime replacement.
3. Scratch files (the *arr write probes) are opened without the flag.

Not covered: a member replaced while a handle is held open and its attributes
are still cached keeps its old pages until the next attribute refresh (at most
`NZBVFS_ATTR_TTL_SECS`) or re-open. The mount sends no `notify_inval_inode`:
the catalogue is changed by other components that have no hook into it.

**Threads.** `fuser` 0.16 has one request loop and no cloned `/dev/fuse` worker
loops, so metadata requests are handed to a small worker pool and answered from
there, the way reads already are (WI-4442). The catalogue is one SQLite
connection behind a mutex and `stat`/`list_dir` rebuild the namespace per call,
so parallel catalogue calls still take turns inside the catalogue; the pool
stops one slow call parking the session thread, and the long attribute TTL
keeps most calls from reaching the catalogue at all. Making the catalogue read
concurrently is separate work.

**Kernel readahead cap.** The kernel caps a FUSE mount's readahead at the
mount's `read_ahead_kb` in `/sys/class/bdi/<major:minor>/read_ahead_kb`, 128
by default, whatever `FUSE_INIT` asked for (the log showed `max_readahead`
negotiated at 128 KiB against 4 MiB requested). After mounting, nzbvfs writes
`NZBVFS_READAHEAD_KIB` there and logs `bdi <dev> read_ahead_kb <old> -> <new>`.
Docker usually mounts `/sys` read-only, and then the write fails with a
warning (`cannot set /sys/class/bdi/.../read_ahead_kb`) and the mount carries
on at 128 KiB. Either mount `/sys` writable for the container, or set it from
the host after the container is up, with a one-shot like `mount-guard`:

```sh
dev=$(findmnt -no MAJ:MIN /mnt/nzbvfs)   # the host path of the mount
echo 4096 > /sys/class/bdi/$dev/read_ahead_kb
```

## Image pins

`image.yml` builds each image, loads it locally, and runs a smoke test as the
image's runtime user before anything is pushed: `nzbvfs` must run as `abc`
(`--reset-audit-breaker` exits 0), `arr-sync` must answer `--version` as 65532,
and `nzbvfs-bench` must answer `--help` as 1000. A failed smoke test fails the
job and nothing reaches GHCR. nzbvfs does not build or use an
nntp-proxy image; production dials the providers directly.

An ops pin to a new `sha-<commit>` is made only after that smoke test has
passed for the commit. A tag that exists on GHCR is not proof the image starts;
the job's green smoke step is. A build whose binary is not executable (for
example mode 0700 from a `umask 077` in the build RUN) is what this gate
exists to stop: `nzbvfs` then crash-loops with `Permission denied` and takes
the FUSE mount down with it (WI-4477).

## Playability audit

The auditor (WI-4449) checks every ready member for article presence and
publishes the verdicts for arr-sync (WI-4450). It is off until enabled.

Environment (read by the `nzbvfs` process):

| Name | Default | Meaning |
|---|---|---|
| `NZBVFS_AUDIT` | off | `1` starts the auditor. Anything else leaves it off. |
| `NZBVFS_AUDIT_CONCURRENCY` | `2` | STAT checks in flight. |
| `NZBVFS_AUDIT_RATE` | `200` | STAT checks per second. |

The auditor never pauses for streams (WI-4507); it runs at a small fixed
concurrency at the read-ahead class, so playback's urgent fetches go first, and
it never uses the prefetch budget. A playback read that ends in a missing article
marks its member `suspect` and due for a full audit at once, whether or
not the auditor is enabled.

States (per member, as `/api/health/members` and `nzbvfs_audit_members`
report them):

- `unchecked`: never audited.
- `healthy`: a full audit found nothing missing.
- `degraded`: damaged, but the PAR2 recovery still present covers it. A
  degraded member gets a full audit every 7 days.
- `suspect`: one bad audit, or a playback miss. Not yet published as bad.
- `unplayable`: confirmed by two full audits at least 6 hours apart, or
  more damage than PAR2 can repair, or a missing article in a release with
  no PAR2. Only this state is `confirmed: true`.

Unknown answers (timeouts, auth or protocol errors) are never counted as
missing. An audit where more than 2% of answers are unknown is inconclusive
and changes nothing.

Circuit breaker: when more than 5% of members (and at least 20) turn bad
within 24 hours, the auditor stops publishing new `unplayable` verdicts,
sets `nzbvfs_audit_tripped` to `1`, and waits. Arr-sync acts on nothing
while it is tripped.

Resetting the breaker, once someone has looked at why it tripped:

    NZBVFS_CATALOGUE=/path/to/catalogue.sqlite nzbvfs --reset-audit-breaker

(or `NZBVFS_CONFIG` to find `catalogue.sqlite` beside the config file). The
running process reads the latch on every pass, so no restart is needed.

Endpoint, for arr-sync:

    GET /api/health/members?state=unplayable&since=1795219200
    X-Api-Key: <NZBVFS_API_KEY>

`state` is one of the five states above; `since` is unix seconds and keeps
rows checked at or after it. The response is
`{"tripped": bool, "members": [...]}`. Each member has `path` (absolute on
the mount, as Sonarr sees it), `state`, `confirmed`, `checked_at`,
`full_checked_at`, `clean_full_audits`, `first_clean_at`,
`segments_missing` and `reason`. Times are RFC 3339 UTC. A missing or wrong
key is HTTP 401; a bad filter is HTTP 400.

Health entries are matched to Sonarr files by exact `path`. So nzbvfs and
`sonarr-nzb` must see the share at the same path (`/mnt/nzbvfs`, as above).
If the two paths differ, no entry ever matches, and arr-sync probes and swaps
(WI-4453) wait forever without an error.

Metrics (on `/metrics`): `nzbvfs_audit_members{state}`,
`nzbvfs_audit_checks_total{outcome="present|missing|unknown"}`,
`nzbvfs_audit_tripped` and `nzbvfs_audit_paused`.

## Plex folder refresh

Off by default. Set `NZBVFS_PLEX_URL` and nzbvfs-ready asks Plex to refresh
only the folder it published, renamed or removed (`/Movies/<title>` or
`/TV/<show>`), instead of waiting for a full library scan. A folder is queued
when it changes, sent once after the delay and a quiet debounce window however
often it was queued, as `GET {url}/library/sections/{id}/refresh?path=...` with
the token in the `X-Plex-Token` header (never in the URL or the logs). A failed
refresh is retried a few times, then dropped with a warning naming the path.

Plex accepts a refresh during a full library scan but can lose it, so due
folders wait until `GET {url}/activities` lists no library scan. A scan of any
library holds every folder, with no time limit, so new titles can wait an hour
or more for a large scan to end (`plex refresh holding` and `plex refresh
resuming` in the log). A folder changed during the wait waits the full delay
again. The reconcile pass finds missing titles, not missing episodes of a show
Plex already has.

| Variable | Meaning | Default |
| --- | --- | --- |
| `NZBVFS_PLEX_URL` | Plex base URL, e.g. `http://plex:32400`. Unset: off. | off |
| `NZBVFS_PLEX_TOKEN` or `NZBVFS_PLEX_TOKEN_FILE` | The Plex token, or a file holding it (required with the URL). | none |
| `NZBVFS_PLEX_SECTIONS` | Top-level folder to section id, `Movies=13,TV=14`. Unlisted folders are not refreshed. | none (required) |
| `NZBVFS_PLEX_PATH_PREFIX` | Where Plex sees the ready tree. | `/mnt/nzbvfs-ready/ready` |
| `NZBVFS_PLEX_DELAY_SECS` | Wait after a folder is first queued. Keep it above rclone's `--dir-cache-time` (15 min) so Plex sees the folder. | `960` |
| `NZBVFS_PLEX_DEBOUNCE_SECS` | A folder is sent only after this long without being queued again. | `30` |
| `NZBVFS_PLEX_RETRY_SECS` | Wait before retrying a failed refresh. | `60` |
| `NZBVFS_PLEX_MAX_ATTEMPTS` | Attempts per folder, the first included. | `3` |
| `NZBVFS_PLEX_TIMEOUT_SECS` | Per-request timeout. | `30` |

## Password-protected releases

nzbvfs serves stored RAR5 releases protected with `rar -p` (member data
encrypted) or `rar -hp` (headers encrypted too). The password comes from the
NZB head, `<meta type="password">…</meta>`, which indexers fill in; there is
nothing to configure.

- No password in the NZB: intake fails with `Unsupported` (`… the NZB carries
  no password`) and the grab is failed, as for any unsupported release.
- Wrong password: intake fails with `InvalidLayout` (`RAR5 password does not
  match the archive`). Retrying will not help.
- A wrong password is refused by the archive's password-check value. That
  value is optional in the format; when an archived set omits it (unrar always
  writes one), a wrong password is not caught at intake and the reads return
  the wrong bytes instead of an error. Such a set should be re-grabbed.
- An encrypted set probes the head of every volume, not just the first, second
  and last. The member is one CBC stream across volumes; the layout keeps each
  volume's chaining value (the previous volume's last ciphertext block) so a
  read never leaves its own volume.
- Reads decrypt only the 16-byte blocks they cover, plus the block before, so
  a seek costs the same as on a plain release.
- RAR4 encryption and compressed members stay unsupported.

The stored layout (format version 3) keeps only the KDF inputs — the salt and
the iteration count — plus the archive's public password-check value. It never
holds the derived key. A restart re-derives the key from the password in the
stored NZB, once per release: the catalogue row keeps both halves, so a reopen
needs no NNTP and nothing typed in. A wrong or missing password is refused
against the check value rather than served as garbage.

The stored NZB still carries the password in plain text and the catalogue file
is `0600`, so treat a catalogue backup as secret. Layouts written by older
builds still load: a version 1 layout describes a plain release, and a version
2 layout has the key it stored ignored and re-derived the same way.

## Log lines for promtail

Per-title lines are `key=value`, one line each. Nothing logs per article. The
keys are for following one title across layers: promtail should lift them as
structured metadata or extracted fields, never as stream labels (a title or
release name in a label multiplies the series count).

nzbvfs (`nzbvfs-sab`, `nzbvfs-engine`, `nzbvfs-fuse`):

| Line | Level | Keys |
|---|---|---|
| `nzbvfs: intake title_id=<n> release=<name>` | info | one per NZB accepted |
| `nzbvfs: audit verdict title_id=<n> release=<name> state=<state>` | info | only when the audited state changes |
| `nzbvfs: repair attempt release=<name> volume=<par2 volume> segment=<n>` | debug | one per repair started; a re-read of a damaged title repeats it |
| `nzbvfs: repair outcome release=<name> volume=<par2 volume> segment=<n> outcome=repaired blocks=<n>` | info | once per (volume, segment) per release session; later repairs of the same segment log at debug |
| `nzbvfs: repair outcome ... outcome=failed reason=<debug>` | debug | one per repair that fails; a re-read of a damaged title repeats it |
| `nzbvfs: open title_id=<n> release=<name>: ...` and `nzbvfs: read title_id=<n> release=<name> offset=... len=...` | debug/warn | FUSE open, read, slow read and failed read |

`state` is one of `unchecked`, `healthy`, `degraded`, `suspect`, `unplayable`.
Repair lines carry `release` but no `title_id`: a repair session belongs to a
release, not to one title.

A release name is free text and may contain spaces, so a promtail `regex` stage
for it must stop at the next key. This pattern is written against the lines
above but is not yet tested against promtail (Go RE2, no lookahead):

```yaml
- regex:
    expression: 'release=(?P<release>.*?)(?: (?:offset|len|volume|segment|outcome|state|blocks|reason)=|$)'
```

arr-sync (`tools/arr-sync`): the swap and probe lines carry
`series=<series key> episode=S<ss>E<ee> release=<name>`, where `series` is the
Sonarr key (`tvdb:<id>`) and `release` is the directory nzbvfs reports for the
title. A probe line logged before its NZB file is found says `release=-`.
Ownership lines keep their existing format and carry no release. arr-sync has
no `title_id`: nzbvfs does not publish one in its health API, so correlate
arr-sync with nzbvfs on `release`.


## Upgrade notes

- Startup now refuses a relative or `/` `mount.path` (and a `/`
  `mount.complete_dir`). The error names the setting, not its value. Set an
  absolute path other than `/`, for example `/mnt/nzbvfs`.

Deployment-specific procedures (layout of host paths, start order, verification, rollback,
troubleshooting and secrets handling) are kept in the maintainers' internal documentation.
