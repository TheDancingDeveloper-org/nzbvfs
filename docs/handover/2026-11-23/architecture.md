# Architecture

> **Superseded where it overlaps by [`docs/current/`](../../current/).** Written 2026-11-23 as a maintainer handover; kept as history. Where this page and `docs/current/` disagree, `docs/current/` wins (production has moved on from the `63287433` pin described here).

## Data path (today)

```
Sonarr/Radarr --(SAB API: addfile/history)--> nzbvfs-sab --> catalogue (sqlite, nzbvfs-catalog)
                                                              | NZB -> release -> members (nzbvfs-nzb)
Plex/ffprobe --read(path, off, len)--> FUSE (nzbvfs-fuse) or HTTP/WebDAV (nzbvfs-http, flag)
        --> engine (nzbvfs-engine): member -> archive layout (RAR/zip/7z via Atlas) -> article index
        --> prefetch pool / read priority --> fetcher + segment cache (nzbvfs-cache)
        --> article source (nzbvfs-article): Atlas | a4f-nntp | nzb-nntp  --> nntp-proxy --> providers
        <-- yEnc decode + CRC check (PAR2 repair via par-rs when needed)
```

## Crates

| Crate | Role | Notes |
| --- | --- | --- |
| `nzbvfs-nzb` | NZB parse into releases, files and segments | |
| `nzbvfs-article` | The article-source trait (`fetch`, `exists`), three implementations, miss cache, telemetry | `atlas.rs`, `a4f.rs`, `nzb_nntp.rs`. Selected by `NZBVFS_NNTP_CLIENT` (default atlas in code; production sets nzb-nntp). |
| `nzbvfs-engine` | Archive layouts, seekable members, open and read, **read-ahead scheduling** (`prefetch.rs`, `volume.rs`), probe pass | The scheduling lives here; see performance-history.md. |
| `nzbvfs-cache` | Decoded-segment cache (memory plus disk, LRU), single-flight fetcher | |
| `nzbvfs-catalog` | sqlite catalogue: titles, releases, members, exact sizes, release names | |
| `nzbvfs-fuse` | fuser 0.16 filesystem. KEEP_CACHE with AUTO_INVAL_DATA, attr/entry TTLs, multi-threaded dispatch | Kernel read-ahead stays at 128 KiB because `/sys` is read-only in the container (known gap). |
| `nzbvfs-http` | **POC**: a read-only WebDAV and HTTP-range server for an rclone mount | `NZBVFS_HTTP_LISTEN`. A token is required for any non-loopback bind. Design: `docs/design/http-serving.md`. |
| `nzbvfs-sab` | SABnzbd-compatible API | History is newest-first (fixed WI-4484). |
| `nzbvfs` | The binary: env config, wiring, startup logs | |
| `tools/arr-sync` | Per-episode ownership between the disk Sonarr and the nzb Sonarr, swap and probe | Production runs dry-run. Disk writes are gated. |
| `tools/bench` | Plex-free multi-stream bench | The oversight A/B harness is separate (operations-and-testing.md). |

External dependencies, pinned by git rev:
- **Atlas** (Appz4Fun, `zip` feature);
- **par-rs**;
- **a4f-nntp** (Appz4Fun, extracted from RustyGet);
- **nzb-nntp** (the rustnzb monorepo, `crates/nzb-nntp`);
- **nntmux-yenc**;
- **zipfast**, a private patch.

## Deployment (today)

- **Node B (winrarhost), Docker, ops repo `personal/nzbvfs`:**
  - nzbvfs mounts FUSE at `/mnt/4tnvme/nzbvfs/mnt`;
  - consumers bind the parent;
  - a mount-guard one-shot clears stale mounts;
  - the SAB API is on `:8085`.
- **k3s (personal-arr):**
  - sonarr-nzb and radarr-nzb (the nzb arrs);
  - **nntp-proxy** (xbmc4lyfe/nntp-proxy @ e19d097, hybrid mode, about 236 warm connections, at 80% of each provider's allowance);
  - exporters;
  - promtail for pod logs.
- **Plex** (Docker on Node B) has a TESTING library over the nzbvfs mount.
- **Observability:**
  - Prometheus scrapes nzbvfs, the proxy and the arrs;
  - Loki collects logs from every layer;
  - generated Grafana dashboards per layer, in the Media folder.

## Direction (decided, in progress): HTTP/WebDAV plus rclone

PMS must read a filesystem (G2), but our container shouldn't own a privileged FUSE mount (G3). So:
- nzbvfs serves the catalogue over HTTP Range and read-only WebDAV (`nzbvfs-http`);
- the Plex host mounts it with rclone, the zurg model, cross-platform through WinFsp and macFUSE;
- rclone's chunked, parallel reads give large early requests;
- nzbvfs's own read-ahead runs server-side.

In-app FUSE stays the default until a FUSE-vs-rclone A/B passes (WI-4500). Alternatives we considered and rejected:
- NFS (Linux-centric, hard-mount hangs);
- SMB (no mature Rust server);
- a synthesized NBD block device (needs root on the Plex host);
- replacing PMS rex-style (rex reimplements the PMS API; not an option for us).

## Lessons from rex (debridmediamanager/rex) that we adopted

- **Never read cold bytes for scans or probes.** nzbvfs now probes once at intake and caches the ranges ffprobe reads (WI-4498, `docs/probe-cache.md`).
- **Sizes must be exact.** Clients hang or truncate on a wrong size. Every reported size is now the exact decoded length (WI-4499, `docs/member-sizes.md`).
