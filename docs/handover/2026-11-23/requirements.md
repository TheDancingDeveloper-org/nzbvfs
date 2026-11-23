# Requirements

These come from the operator, mostly stated during 2026-11-21/22. The "Why" column is the reasoning we were given or the
evidence behind each requirement.

## Goals

| # | Requirement | Why / detail |
| --- | --- | --- |
| G1 | **12 simultaneous streams** from cold, Usenet-backed files | The household target. Worst case 12 × 2160p ≈ 36–96 MB/s sustained. A single stream needs ~3–8 MB/s. |
| G2 | **Plex Media Server stays the media server.** Plex reads files by path. | We will not ship our own PMS-compatible server (see the rex comparison in architecture.md). nzbvfs must present a filesystem PMS can read. |
| G3 | **An all-in-one (AIO) app**: one binary or container, not a multi-app compose stack | Simple install for any user. This pushes toward no privileged FUSE in our container (HTTP/WebDAV plus rclone, see architecture.md). |
| G4 | **Works out of the box** for any user, provider and region | Nothing in scheduling may be tuned to our latency or provider. Prefer closed-loop control on observable state (buffer ahead) with hard floors, and test across a latency sweep (e.g. 50 ms / 1 s / 3 s) with the same defaults. |
| G5 | **NZBs only on disk** until something is played | Disk use is bounded by what's being watched, not by library size. Metadata-sized caches are fine (the probe cache, about 1 MiB per file). Pinning or pre-warming whole libraries is not. |
| G6 | Sonarr/Radarr integration through a **SABnzbd-compatible API** | The arr apps grab NZBs into nzbvfs as if it were SABnzbd, then import from the mount. |
| G7 | **Playback starts fast and seeks work** | Open to first byte under 2 s at p95. Seeks must not hang. |

## Hard constraints

- **Pilot safety:**
  - nothing on disk is touched;
  - no content goes to the legacy (disk) Sonarr or Radarr;
  - arr-sync stays in dry-run;
  - every disk-Sonarr write sits behind `ARR_SYNC_ALLOW_DISK_WRITES` (default false).
- **Never restart Plex** without an operator window.
- **Licensing:**
  - nzbvfs is GPL-3.0;
  - a4f-nntp is GPL-2.0-or-later (compatible);
  - nzb-nntp is MIT;
  - zipfast is under the maintainer's Section 7 grant and must never be public (`docs/licensing.md`).
- **Nothing is published to crates.io.**
- **Production images only from CI** (provenance). Bench images may be built locally but are never deployed.

## Non-goals (decided)

| Item | Decision and why |
| --- | --- |
| A userspace NFS server POC | Dropped. Warm FUSE reads are about 330 MiB/s, so FUSE is not the bottleneck. NFS would not change cold throughput. |
| Our own PMS replacement (rex model) | Rejected (G2). |
| Pinning or pre-warming file heads across the library | Rejected (G5): ~30 MB × tens of thousands of files is far too much. A bounded "pre-warm the next episode" is still open (WI-4491). |
| Pipelining as the throughput lever | Measured slower (performance-history.md). |
