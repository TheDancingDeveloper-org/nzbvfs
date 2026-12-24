# nzbvfs

An all-in-one, SABnzbd-compatible, NZB-backed virtual filesystem for Plex and
Sonarr. Sonarr grabs an NZB and hands it to nzbvfs as if it were SABnzbd.
nzbvfs checks that the release is complete, then publishes its files on a FUSE
mount. Plex and Sonarr read them like any other media, and each read is served
by fetching the needed Usenet articles on demand.

**Only NZBs are stored on disk.** Disk use is bounded by what is being watched
(a segment cache, 4 GiB in production) and a small metadata cache, not by the
size of the library.

Everything below describes the system as it is on `main`. The detail is in
`docs/current/`:

| Doc | What it covers |
| --- | --- |
| [`docs/current/design.md`](docs/current/design.md) | Components, the data flow from Sonarr grab to NNTP, archives, repair, the auditor, the catalogue, arr-sync |
| [`docs/current/findings.md`](docs/current/findings.md) | What we measured and learned, with numbers, and the policy for incomplete releases |
| [`docs/current/operations.md`](docs/current/operations.md) | Deploy, rollback, bench scripts, metrics, verification |
| [`docs/design/`](docs/design/README.md) | Target designs (not yet implemented): product target and in-app GUI |

Older docs (`docs/internal/handover-2026-11-19*.md`, `docs/internal/state-and-plan-2026-11-19.md`,
`docs/internal/handover/2026-11-23/`) are kept as history; where they overlap with
`docs/current/` they say so and `docs/current/` wins.

## Layout

| Path | What it is |
| --- | --- |
| `crates/nzbvfs-nzb` | NZB parsing into a release of files and segments |
| `crates/nzbvfs-article` | the article-source trait, three NNTP clients, the fetch-priority wrapper, yEnc decode, telemetry |
| `crates/nzbvfs-engine` | archive layouts, seekable members, open and read, read-ahead scheduling, PAR2 repair, the intake completeness check, the auditor |
| `crates/nzbvfs-cache` | decoded-segment cache and single-flight fetcher |
| `crates/nzbvfs-catalog` | sqlite catalogue of members, layouts, health and release names (schema v6) |
| `crates/nzbvfs-fuse` | the FUSE filesystem over the catalogue |
| `crates/nzbvfs-http` | read-only HTTP/WebDAV server for an rclone mount (proof of concept, off by default) |
| `crates/nzbvfs-sab` | the SABnzbd-compatible API, `/health`, `/metrics` and the audit publication |
| `crates/nzbvfs-fixture` | a fake NNTP server and RAR/7z/NZB builders for tests |
| `crates/nzbvfs` | the binary that wires them together |
| `tools/arr-sync` | per-episode ownership between the nzb Sonarr and the legacy disk Sonarr, with fail-back |
| `tools/bench` | Plex-free multi-stream playback benchmark |

## Release formats

What the engine serves from an NZB, as stored (uncompressed) members:

| Format | Layout |
| --- | --- |
| Plain files | one chunk per posted file |
| RAR4 and RAR5, single or multi-volume (`.partNN.rar`, `.rNN`) | stored members; RAR5 AES-256 with the NZB password |
| 7z, single (`.7z`) or split (`.7z.001`, `.7z.002`, ...) | stored (Copy) members mapped to byte ranges across the volumes with zipfast's member map; several members are allowed |

Compressed or encrypted 7z members, encrypted 7z headers and a split set with
a missing volume are refused at intake, and the SAB Failed message names the
reason. ZIP is not served yet. RAR is walked in-house; moving it to zipfast is
a later decision.

## Quick start

The reference stack is `deploy/compose/compose.yaml`. It runs nzbvfs against
your Usenet provider directly (no NNTP proxy), and every setting comes from one
env file, so nothing needs the GUI. Needs Docker with Compose v2, `/dev/fuse`,
and a Linux host.

Prepare once:

```sh
cd deploy/compose
cp .env.example .env          # fill in every <placeholder>; make keys with: openssl rand -hex 16
mkdir -p data/mnt data/cache data/state
sudo mount --bind data/mnt data/mnt && sudo mount --make-rshared data/mnt
```

The last line makes the host directory a shared mount, so the FUSE mount nzbvfs
creates inside its container is visible in the arr containers. (If your data
directory already sits on a shared mount, skip it.)

### Streaming mode (default)

nzbvfs plus one Sonarr. Sonarr is wired to nzbvfs as its SABnzbd client and
gets its root folder from the env file; sync is off and there is no disk
fallback. A release that cannot be streamed is reported Failed and Sonarr grabs
another.

```sh
docker compose --env-file .env up -d --wait
docker compose --env-file .env --profile radarr up -d --wait   # optional: add Radarr
```

Open Sonarr at `http://127.0.0.1:8989`, add your indexers and a series, and
grab. Files appear under `/mnt/nzbvfs/complete/tv/<release>/` and import by
rename. Point Plex at the same mount, at the same path.

### Existing-library mode

You keep your own Sonarr/Radarr and their disk library, untouched. The
`nzb-arr` profile adds a second Sonarr and Radarr (ports 8990 and 7879), wired
to nzbvfs the same way:

```sh
docker compose --env-file .env --profile nzb-arr up -d --wait
```

Add your indexers to the nzb instances (they do not copy settings from your
existing arr yet). The in-app sync that moves episodes between the two arrs
is a separate, flagged feature and is not part of this stack.

### Checking it works (T13)

`deploy/compose/smoke-t13.sh <small.nzb>` is the documented manual run of the
compose smoke test: it brings the streaming stack up, checks the Sonarr
download client, submits an NZB and reads the first MiB of the published file
from inside the Sonarr container. It needs a real provider and an NZB the
provider still has.

### Single container

nzbvfs alone, with `docker run`: it needs `/dev/fuse` and `CAP_SYS_ADMIN` to
mount. Keep the mount, the cache and the state in sibling directories, never the
cache or state inside the mount (mounting over the parent would hide the
catalogue):

```
/srv/nzbvfs/mnt     the FUSE mount (empty until nzbvfs mounts it)
/srv/nzbvfs/cache   decoded segments
/srv/nzbvfs/state   catalogue.sqlite and the probe cache
```

```sh
docker run -d --name nzbvfs \
  --device /dev/fuse --cap-add SYS_ADMIN \
  -v /srv/nzbvfs:/srv/nzbvfs \
  -e NZBVFS_USENET_SERVERS='[{"host":"news.example.com","port":563,"username":"u","password":"p","ssl":true,"connections":50}]' \
  -e NZBVFS_MOUNT=/srv/nzbvfs/mnt \
  -e NZBVFS_COMPLETE_DIR=/complete \
  -e NZBVFS_CACHE_DIR=/srv/nzbvfs/cache \
  -e NZBVFS_CACHE_BYTES=4294967296 \
  -e NZBVFS_CATALOGUE=/srv/nzbvfs/state/catalogue.sqlite \
  -e NZBVFS_CATEGORIES=tv,movies \
  -e NZBVFS_API_KEY=change-me \
  -e NZBVFS_LISTEN=0.0.0.0:8085 -p 8085:8085 \
  -e NZBVFS_FETCH_PRIORITY=1 \
  -e NZBVFS_NNTP_CLIENT=nzb-nntp -e NZBVFS_NNTP_PIPELINE=1 \
  ghcr.io/thedancingdeveloper-org/nzbvfs:main
```

The host side of the mount must be visible to the containers that read it
(Sonarr, Plex). `deploy/README.md` has the minimal throwaway run.

The image is `deploy/Dockerfile`; `deploy/entrypoint.sh` turns the environment
into the JSON config the binary reads. The production stack lives in the ops
repo (`personal/nzbvfs`); `docs/current/operations.md` describes it.

Then point Sonarr at it:

1. Add a **SABnzbd** download client: the nzbvfs host and port, the API key,
   category `tv`.
2. Set the Sonarr root folder, the SAB complete directory and Plex's library
   path to the **same mount**. This is the one rule that is easy to break. If
   they sit on different mounts, import becomes a copy instead of a rename.
   Plex and Sonarr must see the mount at the same path nzbvfs reports
   (`/mnt/nzbvfs` in our stack), because audit results are matched to Sonarr
   files by exact path.
3. Sonarr grabs an NZB, nzbvfs checks it, and the files appear under
   `complete/tv/<release>/`. Sonarr imports by rename. Plex scans the library.

## Configuration

nzbvfs reads one JSON file named by `NZBVFS_CONFIG` (usenet servers, cache
directory and budget, mount point, complete directory, uid/gid) and then these
environment variables. The container entrypoint builds the JSON from the
`NZBVFS_USENET_SERVERS`, `NZBVFS_COMPLETE_DIR`, `NZBVFS_MOUNT`,
`NZBVFS_CACHE_DIR`, `NZBVFS_CACHE_BYTES`, `NZBVFS_UID` and `NZBVFS_GID`
variables, so you rarely write the file by hand.

"Production" means what Node B sets in ops `personal/nzbvfs`. A default here is
the default in code, which is not always what we run. Sources: the binary's
`crates/nzbvfs/src/main.rs`, `deploy/entrypoint.sh`, and the variable's own
module where noted.

### Container and process

| Variable | Default | What it does |
| --- | --- | --- |
| `NZBVFS_USENET_SERVERS` | required | JSON array of servers: `host`, `port`, `username`, `password`, optional `ssl`, `connections`, `priority`, `compress`, `index`, `key`, `fallback`. Read by `entrypoint.sh`. |
| `NZBVFS_COMPLETE_DIR` | required | Directory on the mount where finished releases appear (`/complete`). `entrypoint.sh`. |
| `NZBVFS_CONFIG` | `/run/nzbvfs/config.json` in the image | Path of the JSON config. The entrypoint writes it (mode 0600). |
| `NZBVFS_MOUNT` | `/mnt/nzbvfs` in the image | FUSE mount point. Overrides the config's `fuse.mountpoint`. |
| `NZBVFS_CACHE_DIR` | `/var/cache/nzbvfs` in the image | Decoded-segment cache directory. `entrypoint.sh`. |
| `NZBVFS_CACHE` | config `cache.dir` | Overrides the cache directory in the binary. |
| `NZBVFS_CACHE_BYTES` | `268435456` (256 MiB) | Cache budget in bytes. Production uses 4 GiB. Without a cache there is no read-ahead. |
| `NZBVFS_CATALOGUE` | `/var/lib/nzbvfs/catalogue.sqlite` in the image; else `catalogue.sqlite` beside the config | The sqlite catalogue. |
| `NZBVFS_UID`, `NZBVFS_GID` | `1000` | Owner of files on the mount. |
| `NZBVFS_LOG` | `info` | Log filter (env_logger syntax); `RUST_LOG` is the fallback. |

### SAB API and intake

| Variable | Default | What it does |
| --- | --- | --- |
| `NZBVFS_API_KEY` | unset | Turns the SAB API on. Without it nzbvfs only mounts. Also the key for `/api/health/members`. |
| `NZBVFS_LISTEN` | `0.0.0.0:8080` | SAB API listen address (production `:8085`). |
| `NZBVFS_CATEGORIES` | none (only `*`) | `tv,movies` or `tv:tv,movies:films`: category and its directory under the complete dir. |
| `NZBVFS_INTAKE_CONCURRENCY` | `min(64, connections/4)`, at least 1 | STATs in flight during the intake completeness check. |

### Article fetch and read-ahead

| Variable | Default | What it does |
| --- | --- | --- |
| `NZBVFS_NNTP_CLIENT` | `atlas` | Article client: `atlas`, `a4f` or `nzb-nntp`. Production: `nzb-nntp`. Atlas still does repair, RAR and zip. |
| `NZBVFS_NNTP_PIPELINE` | `4` | Requests in flight per connection for `nzb-nntp`. Production: `1`. Pipelining measured slower. |
| `NZBVFS_NNTP_STAT_DEPTH` | `64` | STATs one `nzb-nntp` lane sends before reading replies (1..=100), independent of the BODY pipeline. |
| `NZBVFS_FETCH_PRIORITY` | off | `1` puts the priority wrapper in front of the client: urgent reads before read-ahead, a startup set on open, and a burst at the first read. Production: on. |
| `NZBVFS_STREAM_FIRST` | off | `1` puts a requested stream ahead of background reads of the served tree (implies `NZBVFS_FETCH_PRIORITY`): read-ahead of files Plex reports playing (`/status/sessions`, needs `NZBVFS_PLEX_URL`) or just requested goes first; older unplayed files, such as library analysis, use idle slots only. A read someone waits on is never delayed. |
| `NZBVFS_STREAM_SCANNER_ADDRS` | unset | Comma-separated client IPs that run library analysis as well as playback (the Plex host). Any other client is a viewer and is never put behind. Unset: analysis is only ranked behind while Plex reports a stream playing. |
| `NZBVFS_STREAM_NEW_SECS` | 60 | How long after its first read a file counts as just requested. |
| `NZBVFS_STREAM_SUSTAINED_MIB` | 256 | A file read this far without a pause counts as a stream with no Plex session (for example an Ether viewer). |
| `NZBVFS_STARTUP_ARTICLES` | `4` | With priority on: how many articles after the one read are urgent on open. |
| `NZBVFS_PREFETCH_CONCURRENCY` | `192` (0 without a cache) | Engine-wide read-ahead fetches in flight. |
| `NZBVFS_PREFETCH_MAX_WINDOW_MIB` | `256` | Cap on one stream's read-ahead window. Production sets 64. (The comment above the constant in `main.rs` still says 16; the value is 256.) |
| `NZBVFS_STREAM_INFLIGHT` | `128` | Most articles one stream keeps in flight. |
| `NZBVFS_STREAM_WINDOW_FLOOR_MIB` | `64` | Smallest window a sequential run gets. |
| `NZBVFS_STREAM_MIN_INFLIGHT` | `4` | Hard floor of in-flight articles per active stream. Read in `prefetch.rs`. |
| `NZBVFS_STREAM_BUFFER_SECS` | `10` | Seconds of a stream's read rate its buffer is steered to hold. Read in `prefetch.rs`. |
| `NZBVFS_BURST_HEAD_MIB` | `32` | Open-time head burst. |
| `NZBVFS_BURST_TAIL_MIB` | `4` (`1` with fair share) | Open-time tail burst. |
| `NZBVFS_FAIR_SHARE` | off | Per-stream fair-share scheduler (WI-4497). It halved real throughput twice; leave it off. |

### Repair, probe cache, auditor

| Variable | Default | What it does |
| --- | --- | --- |
| `NZBVFS_REPAIR_MAX_BLOCKS_PER_HOUR` | `64` | PAR2 repair block budget per hour. |
| `NZBVFS_REPAIR_DEADLINE_MS` | `2000` | How long a read waits for a repair before failing. |
| `NZBVFS_REPAIR_MEMORY_MIB` | `256` | Memory a streamed repair (a set over 512 MiB) may track; peak memory is bounded by this, not by release size. |
| `NZBVFS_REPAIR_FETCH_WINDOW` | `16` | Articles a streamed repair fetches at once; sets its staging slices. |
| `NZBVFS_PROBE_TOTAL_MIB` | `4096` | Probe-cache bound. `0` turns the cache off. |
| `NZBVFS_PROBE_MEMBER_KIB` | `2048` | Most the probe cache keeps per member. |
| `NZBVFS_PROBE_DIR` | `probe-cache/` beside the catalogue | Probe-cache directory. |
| `NZBVFS_AUDIT` | off | `1` starts the playability auditor. |
| `NZBVFS_AUDIT_CONCURRENCY` | `2` | Auditor STATs in flight (its guaranteed budget). |
| `NZBVFS_AUDIT_RATE` | `200` | Auditor checks per second. |
| `NZBVFS_AUDIT_BACKFILL` | on | With the auditor on: run the one-off completeness check over every member not yet visited. `0` skips it. |
| `NZBVFS_WAL_CHECKPOINT_SECS` | `300` | Catalogue WAL truncating checkpoint interval. |

### FUSE

| Variable | Default | What it does |
| --- | --- | --- |
| `NZBVFS_ATTR_TTL_SECS` | `300` | Kernel attribute/entry cache for files (they are immutable). |
| `NZBVFS_DIR_TTL_SECS` | `1` | The same for directories. |
| `NZBVFS_FUSE_THREADS` | `4` | FUSE dispatch threads. |
| `NZBVFS_READAHEAD_KIB` | `4096` | Kernel read-ahead written to the mount's BDI. Fails (and warns) when `/sys` is read-only; the mount stays at 128 KiB. |

### HTTP/WebDAV (proof of concept)

| Variable | Default | What it does |
| --- | --- | --- |
| `NZBVFS_HTTP_LISTEN` | unset (off) | Serve the catalogue read-only over HTTP Range and WebDAV, for an rclone mount. |
| `NZBVFS_HTTP_TOKEN` | unset | Shared secret (bearer, or Basic password). Required for any non-loopback listen address. |
| `NZBVFS_HTTP_CHUNK_KIB` | `1024` | Read step. |
| `NZBVFS_HTTP_MAX_CONNECTIONS` | `256` | Connection cap. |

### arr-sync (`tools/arr-sync`)

All from the environment; it never writes anything in dry-run.

| Variable | Default | What it does |
| --- | --- | --- |
| `SONARR_DISK_URL`, `SONARR_DISK_API_KEY` | required | The legacy (disk) Sonarr. |
| `SONARR_NZB_URL`, `SONARR_NZB_API_KEY` | required | The nzb Sonarr. |
| `RADARR_DISK_*`, `RADARR_NZB_*` | with `ARR_SYNC_ENABLE_RADARR` | Radarr pair. The Radarr cycle is a stub (issue #14). |
| `NZBVFS_URL`, `NZBVFS_API_KEY` | required when swaps or fail-back are on | nzbvfs base URL and key, for `/api/health/members`. |
| `ARR_SYNC_DRY_RUN` | `true` | `false` writes (`--apply` too). |
| `ARR_SYNC_ALLOW_DISK_WRITES` | `false` | Second gate: with apply on, `false` skips every write to the legacy Sonarr. |
| `ARR_SYNC_INTERVAL_SECONDS` | `60` | Seconds between cycles. |
| `ARR_SYNC_TAG_DISK`, `ARR_SYNC_TAG_NZB` | `owner:disk`, `owner:nzb` | Owner tags. Must differ. |
| `ARR_SYNC_SWAP_TO_DISK` | `false` | Swap confirmed-unplayable episodes to the legacy Sonarr after the 48 h re-grab window. |
| `ARR_SYNC_SWAP_TO_NZB` | `false` | Probe disk episodes on Usenet and swap them when every gate passes. Deletes the disk copy. |
| `ARR_SYNC_FALLBACK_FAILURES` | `2` | Fail an episode back to the legacy Sonarr after this many failed grabs (`0` = off). |
| `ARR_SYNC_FALLBACK_NO_RELEASE_HOURS` | `24` | ...or when no new release was grabbed this long after a failure (`0` = off). |
| `ARR_SYNC_MAX_SWAPS_PER_DAY` | `20` | Daily cap, counted per direction (swap, fail-back). |
| `ARR_SYNC_PROBES_PER_DAY` | `3` | Disk episodes probed per UTC day. |
| `ARR_SYNC_REQUIRE_RECYCLE_BIN` | `1` | Refuse a disk delete unless the legacy Sonarr has a recycle bin. |
| `ARR_SYNC_NZB_ROOT_FOLDER`, `ARR_SYNC_NZB_QUALITY_PROFILE_ID` | required with swap-to-nzb; first profile | Where a series added to the nzb Sonarr goes. |
| `ARR_SYNC_DISK_ROOT_FOLDER`, `ARR_SYNC_DISK_QUALITY_PROFILE_ID` | first root / profile | The same for the legacy Sonarr. |
| `ARR_SYNC_STATE` | `arr-sync-state.sqlite` | Durable swap state. |
| `ARR_SYNC_METRICS_PORT` | `0` (image: `8089`) | `/metrics` and `/health`; `0` disables. |
| `ARR_SYNC_HTTP_TIMEOUT_SECONDS` | `30` | Per request. |
| `ARR_SYNC_LOG_LEVEL` | `INFO` | Python log level. |

(`NZBVFS_FIXTURE_LATENCY_MS`, `NZBVFS_RECORD_FIXTURE` and `NZBVFS_CATALOG_TEST_*`
belong to the test fixture and tests, not to the service.)

## Current status

`incubating`. The pipeline works end to end in production on Node B, and the
household target is 12 simultaneous streams.

- **Production** serves the library through FUSE and the SAB API with the
  nzb-nntp client (depth 1), fetch priority on, the 4 GiB cache, and the
  auditor on. arr-sync runs in dry-run with disk writes gated off.
- **Playback**: in the realistic 12-viewer bench (seed 3) median start is
  1.8 s, title switch 2.4 s and seek 3.1 s. The stall figure (19.5% of viewing
  time) is not yet trusted. See `docs/current/findings.md`.
- **Incomplete releases** were the main cause of read errors. Since WI-4506 the
  intake check fails them so Sonarr re-grabs, and since WI-4507 the auditor
  covers the whole library. arr-sync fails an episode back to the legacy
  Sonarr when releases keep failing (WI-4508, gated off in production).
- **Open**: issues #14 (Radarr pair), #24 (RAR walker hardening), #44 (delete
  the 16 GB orphan cache after the operator agrees), #45 (zipfast evaluation),
  #54 (SAB jobs pending at restart are never resumed), #55 (cold-rewind bench).
  Known gap: `/api/health/members?state=` does not accept `unrecoverable`
  (`crates/nzbvfs-sab/src/api.rs`, `HEALTH_STATES`); arr-sync reads every
  member instead.

## Building

```sh
cargo test --workspace      # unit, fixture and FUSE tests, no network
cargo build --release -p nzbvfs
ruff check tools/arr-sync && pytest tools/arr-sync
```

The toolchain is pinned in `rust-toolchain.toml` because Atlas is edition 2024
and must be built with the same compiler. Atlas and par-rs are pinned
revisions in `Cargo.toml`; a feature branch never moves them. Licence:
GPL-3.0-only (`docs/licensing.md`).
