# nzbvfs: current state, target state and backlog — 2026-11-19 (evening)

Supersedes the "open failure" sections of `handover-2026-11-19.md` (§4, §4a).
Measurements are in `perf.md` and on issue #32.

## 1. How a read flows (the architecture in one picture)

```
Plex read()
 └─ kernel FUSE              mount only: turns file reads into requests
     └─ fuser session        ONE thread; each request blocks until served
         └─ FuseFs::read     runtime.block_on(member.read_at)
             └─ Member       member offset → RAR volume span, AES decrypt
                 └─ Volume   offset → article; readahead (new); repair
                     └─ Fetcher   hot set → segment cache (file + SQLite) → single-flight
                         └─ atlas Pool.background_read(ONE article)   ← all downloading
```

FUSE is the mount and nothing else. Atlas does every download. What limits
throughput is the engine's request pattern between them: how many articles it
asks atlas for, and how far ahead.

## 2. Current state (deployed on Node B)

Image `ghcr.io/thedancingdeveloper-org/nzbvfs@sha256:78d06f1febc0…`
(`:wi32-ce7df1ab`), built by hand from graft `backlog-1` and deployed through
Komodo stack `nzbvfs`.

| Area | State |
| --- | --- |
| Mount, catalogue, SAB API, import | Working. The Expanse S06 is in Plex. |
| Warm reads (cached) | **0.5–1.0 GB/s** buffered, 0.7–2.0 GB/s `O_DIRECT` (was 7 MB/s). Floor: plain file on 4tnvme 1.2–1.7 GB/s. |
| Cold reads (Usenet) | **7.4–8.1 MB/s** (was 0.6). A stream needs ~2.5 MB/s. |
| Readahead | 4 → 64 MiB window, 16 concurrent fetches engine-wide. |
| Logging | `env_logger`, filter `NZBVFS_LOG`/`RUST_LOG`, default `info`; `warn` on reads slower than 5 s. |
| Playback in Plex | **Not yet retested** after the fixes. |

Landed on graft `backlog-1`, **not yet reviewed, batched or on `main`**:

| Changeset | Change |
| --- | --- |
| `ce003884b8781` | Logging; slow-read warn; fuser `abi-7-28` (reads above 128 KiB); cache index on WAL + `synchronous=NORMAL`; no fsync per decoded segment; 16-segment in-memory hot set |
| `ce7df1abc0f23` | Bounded readahead on the cold read path (`NZBVFS_PREFETCH_CONCURRENCY`, default 16) |

### Known defects and risks

- **Single-threaded FUSE session.** One stuck request froze the whole mount on
  2026-11-19 (7 kernel requests waiting, daemon idle, `/health` hung on its own
  `metadata()` of the mount). Cause unconfirmed: no stack was obtainable and
  there was no logging at the time.
- **Stale mount on every deploy.** Each deploy leaves the new container at
  `Created` until `fusermount3 -uz /mnt/4tnvme/nzbvfs/mnt` and a start (#36).
  Plex and sonarr-nzb need a restart after every nzbvfs restart.
- **`/health` touches the mount synchronously** (`api.rs` `std::fs::metadata`),
  so a hung session makes health hang instead of report.
- **Compose passes a fixed env list**: `NZBVFS_LOG` and
  `NZBVFS_PREFETCH_CONCURRENCY` cannot be set without an ops change.
- **Orphan cache**: `cache/data/` (16 GB, atlas `nxv_store` format) from an
  earlier build, outside the 4 GiB budget. Unused since 2026-11-18.
- **Image CI** cannot publish (#33); deploys use hand-built images.
- **Session access**: agent sessions cannot deploy through Komodo (key not in
  the brokered manifest); the `graft-dev` tailnet address refuses 17888 (an
  SSH tunnel to the ClusterIP works).

## 3. Target state

Decisions recorded on 2026-11-19:

- **Keep FUSE** as the mount; fix the engine. (A userspace NFS server and
  WebDAV + rclone were considered and not chosen.)
- **Keep streaming windows** and the 4 GiB cache. Whole-release download on
  stream start was considered and not chosen.

Target:

| Area | Target |
| --- | --- |
| Cold reads | Most of what atlas sustains on this line with the pool's 45–100 connections; at minimum several streams at once with headroom. The ceiling is to be measured (B1). |
| Request pattern | The engine keeps atlas saturated within a playback window: many articles in flight, a window sized by throughput, not 16 one-article reads. |
| Fetch path | Decode and cache write never stall the next fetch. |
| FUSE | Multi-threaded session: one slow request cannot freeze the mount; Plex analysis does not queue behind playback. |
| Operations | Deploys need no manual mount clearing; `/health` reports a hung mount instead of hanging; image CI publishes. |
| Observability | Per-article latency and fetch/cache counters on `/metrics`. |
| Playback | Operator-confirmed playback of S06 in Plex, including seeks (N10 done-when 2). |

## 4. Backlog (assumed work, in order)

Each item is small enough for one land unless noted.

### A. Prove and measure (do first)

| # | Item | Done when | Issue |
| --- | --- | --- | --- |
| A1 | Operator playback test of S06 in Plex on the current build | Plays and seeks, or the failure is captured in the logs | #12, #32 |
| A2 | Ops: pass `NZBVFS_LOG` and `NZBVFS_PREFETCH_CONCURRENCY` through compose | Both settable in the Komodo stack env | #39 |
| A3 | Concurrency sweep 16 / 32 / 64 on cold sequential reads | Throughput curve recorded in `perf.md`; scaling limit identified | #32 |
| A4 | Raw atlas benchmark on Node B outside nzbvfs | The line's ceiling with N connections is known | #40 |
| A5 | Per-article timing: where the ~1.2 s per article goes (connect, BODY, decode, cache write) | Breakdown recorded | #32, #35 |

### B. Throughput (the engine)

| # | Item | Done when | Issue |
| --- | --- | --- | --- |
| B1 | Scale readahead to the pool: concurrency from the pool's connection count, window sized by measured throughput | Cold sequential reaches the A4 ceiling or a documented limit | #32 |
| B2 | Take yEnc decode and the cache write off the fetch path (blocking pool / channel) | No tokio worker blocks on file I/O or SQLite | #32 |
| B3 | Fetch/cache counters and per-article latency on `/metrics` | Exposed and graphed | #35 |
| B4 | Seek behaviour: cancel or deprioritise readahead for an abandoned window | A seek gets its first bytes in under ~2 s cold | #41 |

### C. Robustness (FUSE and operations)

| # | Item | Done when | Issue |
| --- | --- | --- | --- |
| C1 | Multi-threaded FUSE session (or async dispatch off the session thread) | A slow read does not block other requests; test with a stalled source | #42 |
| C2 | `/health` checks the mount without a blocking call into it (timeout or session liveness) | A hung session reports unhealthy, not a hang | #43 |
| C3 | Clear the stale mount before a deploy (pre-deploy hook) | A Komodo deploy needs no manual step | #36 |
| C4 | Image CI publishes to GHCR | `image` job green on `main` | #33 |
| C5 | Delete the orphan `cache/data/` (16 GB) | Operator OK, then removed | #44 |
| C6 | Catalogue rebind uniqueness conflict | Startup survives the conflict | #34 |

### D. Format coverage (correctness, not speed)

| # | Item | Done when | Issue |
| --- | --- | --- | --- |
| D1 | Evaluate zipfast (`map`, `MemberReader`, `probe`) as a replacement for `rar_layout`, `rar5_crypt` and `classify` | Recommendation with a coverage and risk comparison | #45 |
| D2 | Harden the RAR walker (if D1 does not replace it) | #24 done-when | #24 |
| D3 | Radarr pair: movie categories, sync, compose | #14 done-when | #14 |

### E. Process

| # | Item | Done when |
| --- | --- | --- |
| E1 | Review and batch `ce003884b8781` + `ce7df1abc0f23` (and later lands) to `main` | Batch PR reviewed (Opus, low) and landed with `land-pr` |
| E2 | Session access: Komodo key as an `ondemand` manifest line; fix the `graft-dev` tailnet address (#46) | Sessions deploy and reach graft without a tunnel |

### Not planned (decided 2026-11-19)

- par-rs streaming repair (`StreamingParSession`): useful only when the whole
  release flows through; not with streaming windows. Revisit if that decision
  changes.
- Replacing FUSE with NFS or WebDAV + rclone.
- Whole-release download on stream start; cache sized to releases.
