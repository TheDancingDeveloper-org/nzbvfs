# nzbvfs MVP1 design (2026-11-18)

nzbvfs streams Usenet releases to Plex as ordinary files, fed by Sonarr/Radarr.
It reimplements the Go/Ether POC (`~/Working/scratch-nzbvfs-plex/POC-OVERVIEW.md`)
in Rust on Atlas's libraries. Decision record:
`~/Working/notes/nzbvfs-mvp1-decisions-2026-11-18.md`.

## 1. Scope

In (operator, 2026-11-18):

- Rust core; Atlas dependencies first, estate crates only where Atlas has
  nothing, new code only where neither has it (operator, 2026-11-18).
- SABnzbd-compatible intake from Sonarr v4 (Radarr follows within MVP1).
- Native FUSE mount on Node B, propagated into the existing `plex` Docker
  container. No rclone, no WebDAV in MVP1.
- Two Sonarr (later two Radarr) instances, per-series ownership, Python sync
  service.
- Self-healing in two milestones: M1 failover + verification, M2 in-stream
  PAR2 block repair.
- Private GitHub repo, GPL-3.0-only, own Vogt project, graft landing,
  compose stack on Node B via ops repo + Komodo.

Out: moving Plex to any other host or to k3s; per-episode ownership split;
WebDAV surface; write support beyond metadata renames; Plex library changes
beyond a path under an existing root.

## 2. Facts the design rests on

Atlas, pinned `31a87c43536602bfecd7203ea8bb146134edf6f7` (2026-11-17), Rust
1.100, edition 2024, GPL-3.0-only, binary crate with `pub mod` surface in
`src/lib.rs`.

| Need | Atlas has | Where |
|---|---|---|
| NNTP pool: TLS, auth, health, bans, hedging, rate limits, retries | yes | `src/nntp.rs` `Pool::new(&[UsenetServer])`, `fetch_body`, `fetch_body_capped`, `background_body`, `with_body_tries`, `with_deadlines` (`:2372`, `:4482`, `:3166`) |
| Server config shape | yes | `src/config.rs:63` `UsenetServer { host, port, ssl, username, password, connections }` |
| yEnc decode + header forensics | yes | `nntmux-yenc` (git pin `8dade08c`), `docs/research/yenc-header-forensics/` |
| RAR4/RAR5 header parsing, encryption detection | names only | `src/archive/rar.rs` `list`, `Rar5Header::detect_encryption`; `InnerFile` has name/size/crc/mtime, **no data offsets** (`src/archive/mod.rs:172`) |
| 7z start block, ZIP ranged reads | yes | `src/archive/sevenz.rs` `Start{offset,size,crc}`, `src/archive/ranged.rs` `Posted::read(offset, buf, fetch)` |
| PAR2 inspect, inventory, CRC algebra, verifier | yes | `src/parity.rs` over `par-rs` git pin `4e91c872` |
| PAR2 block repair | yes, in par-rs | `par-rs/src/repair.rs` `repair_slices`, `repair_selected_slices`; streaming API in `stream.rs`/`streaming.rs` |
| NZB **reader** | **no** (writer only, `src/nzb.rs` `NzbBuild`) | nzbvfs writes it |
| Seekable member across split RAR volumes | **no** | nzbvfs writes it |
| Decoded-segment cache, readahead | **no** | nzbvfs writes it |
| FUSE | **no** | `fuser` crate |
| SABnzbd API | Atlas vendors SABnzbd source for reference only (`SABnzbd-5.0.4/`) | nzbvfs writes it |

Estate crates that overlap and are **not** used by default (operator
preference): `nzbdav-rs` (`nzbdav-stream`, `nzbdav-rar`, `sab_api`),
`rust-par2`, `rust-yenc-simd`, `nzb-nntp`. They are reference material for
the SAB API surface and the seekable stream; code is not copied without a
licence note (all MIT, compatible with GPL-3.0).

Atlas build facts that matter:

- `default = ["ac3"]` pulls `filmcraft-ac3`; nzbvfs depends with
  `default-features = false`.
- Atlas's `[patch.crates-io] tiny_http = { path = "vendor/tiny_http" }`
  (`Cargo.toml:95`) does **not** apply to a dependent workspace. Our workspace
  must carry the same patch pointing at the git rev's `vendor/tiny_http`, or
  Atlas's `web` module fails to build. Item N0 proves this out first.
- Atlas's heavy deps (ratatui, symphonia, rusqlite bundled, media clients)
  ride along. Accepted for MVP1; trimming via Atlas features is an upstream
  request, not nzbvfs work.

Node B facts: Plex is Docker container `plex` (`lscr.io/linuxserver/plex`),
host network, PUID 1000, bind `/mnt/data3/TV3` → `/mnt/TV3`, TV library id 2
already has root `/mnt/TV3`. `/mnt/data3` propagation `shared`; Docker binds
are recursive at container start, so **mount before (re)starting Plex**.
`/dev/fuse` is 0666; `/etc/fuse.conf` has `user_allow_other`. NVMe at
`/mnt/4tnvme`. Cadastre lookups returned 403 (scope `mcp`) in the design
session; facts above are from the POC and direct SSH on 2026-11-18.

## 3. Architecture

```
Sonarr-nzb ──SAB API──▶ nzbvfs-sab ──▶ catalogue (sqlite) ──▶ nzbvfs-fuse ──▶ /mnt/data3/TV3/nzbvfs ──▶ Plex
                                            │                      │
                                            ▼                      ▼ ReadAt
                                     nzbvfs-engine: NZB → files → volume layout → seekable member
                                            │
                                     segment cache (NVMe) ◀── article layer (atlas::nntp::Pool, yEnc, CRC, failover, [M2] PAR2 repair)
                                            │
                                         Usenet
arr-sync (Python) ◀──▶ Sonarr-disk, Sonarr-nzb  (per-series ownership)
```

Crates in one cargo workspace (`nzbvfs/`):

| Crate | Role |
|---|---|
| `nzbvfs-nzb` | NZB reader: files, segments (message-id, number, bytes), subject, poster, date, groups. quick-xml. |
| `nzbvfs-article` | `ArticleSource` trait; `AtlasArticleSource` over `atlas::nntp::Pool`; yEnc decode with the extents-over-size rule; CRC verify; miss cache; provider failover. M2 adds PAR2 repair here. |
| `nzbvfs-cache` | Durable decoded-segment cache on disk, budgeted LRU, keyed by message-id hash. Readahead scheduler. |
| `nzbvfs-engine` | NZB → `Release` → `Member` (`MediaSource`: `read_at`, `size`, `name`). Volume layout inference for RAR4/5 stored sets, 7z stored, ZIP stored, plain files. Size invariant check. Lazy open, LRU of open members. |
| `nzbvfs-catalog` | sqlite (rusqlite, same version Atlas pins) of titles: path, NZB blob, member index, size, mtime, state, rename map. |
| `nzbvfs-fuse` | `fuser` read-only filesystem over the catalogue with metadata-only rename/move. |
| `nzbvfs-sab` | SABnzbd-compatible HTTP API (axum) for Sonarr/Radarr. |
| `nzbvfs` (bin) | wiring, config, health endpoint, metrics. |
| `nzbvfs-fixture` (bin, dev) | mock NNTP server + NZB/RAR/PAR2 fixture generator. |
| `tools/arr-sync/` | Python 3.12 sync service, its own tests. |

### 3.1 Article layer (`nzbvfs-article`)

```rust
pub trait ArticleSource: Send + Sync {
    async fn fetch(&self, id: &MessageId, hint: SizeHint) -> Result<Decoded, ArticleError>;
}
pub struct Decoded { pub begin: u64, pub end: u64, pub data: Bytes, pub crc_ok: Option<bool>, pub meta: YencMeta }
```

- Backed by `atlas::nntp::Pool` built from `atlas::config::UsenetServer`s;
  `with_body_tries`, `with_deadlines`, `background_body` for prefetch.
- yEnc via `nntmux-yenc`. **Rule (POC §6):** `=ypart begin/end` are
  authoritative; a `=ybegin size`/`name`/`total` that contradicts them is
  discarded, extents are kept, and an extent beyond a sanity bound
  (configurable, default 2 GiB per article) is an error.
- Verification: yEnc trailer CRC32 when present; else `atlas::parity::file_crc`
  folding when a PAR2 inventory is known. A CRC mismatch is a miss, not data.
- Failover: a miss on one server tries the next by priority; a server that
  returns `430` for an id is recorded in a miss cache (id, server, until) so
  the pool is not hammered. Errors carry which servers were tried.
- Errors: `Missing { tried }`, `Corrupt { crc_expected, crc_got }`,
  `Timeout`, `Auth`, `Protocol`. Nothing else leaks as `anyhow`.

### 3.2 Segment cache and readahead (`nzbvfs-cache`)

- Directory of decoded segments: `cache/<xx>/<hash>` with a small header
  (message-id, begin, end, crc). Budget in bytes; LRU by last access kept in
  a sqlite index so a restart keeps the cache. Eviction runs when over
  budget, never on the read path.
- `Fetcher` combines cache and `ArticleSource`: `get(id)` returns from cache
  or fetches, dedups concurrent requests for one id, and writes through.
- Readahead: after a read at member offset `o`, schedule the segments covering
  `[o+len, o+len+window)` where `window` grows from `ReadAheadMin` (4 MiB) to
  `ReadAheadMax` (64 MiB) while reads stay sequential and resets on a seek.
  **Spans volume boundaries** (POC §10.3): the engine hands the cache a flat
  list of (volume, segment) in member order.

### 3.3 Engine (`nzbvfs-engine`)

Opening a release:

1. Parse NZB (`nzbvfs-nzb`). Group files by subject/yEnc name into: PAR2 set
   (`atlas::parity::par2_name`, `is_base_par2`), archive volumes
   (`.rar`, `.rNN`, `.partNN.rar`, `.7z.NNN`, `.zip`), plain media, other.
2. For archive sets fetch the first article of the first volume (`fetch_head`
   through the article layer) and run `atlas::archive::rar::list` /
   `sevenz::start` / `zip` to learn inner names, stored-vs-compressed, and
   encryption. Compressed or encrypted → `Unsupported` (reported to Sonarr as
   failed; see §3.5).
3. Volume layout: for each volume, the data offset of the member's chunk and
   its length. Atlas's RAR parser does not expose block offsets, so
   `nzbvfs-engine::rar_layout` walks RAR4/5 block headers from the volume's
   first article (and last article for the end-of-archive block) to compute
   `(data_start, data_len)` per volume. Probe first, second and last volumes;
   assume uniform middles; fall back to walking every volume's head if the
   sums disagree (POC §5). Each volume's yEnc extents give the volume length.
4. Build `Member { name, size, chunks: Vec<Chunk{volume, data_start, len, segments}> }`.
   `read_at(off, buf)` maps `off` → chunk → segments → `Fetcher::get`.
5. **Size invariant (POC §10.4):** `size` must equal the sum of chunk lengths,
   and every volume's yEnc extents must sum to that volume's length seen in
   the RAR headers. Mismatch → `OpenError::SizeMismatch` and the title is not
   published. Never a silent guess.

Lazy open: `Engine::open(release_id)` is memoised in an LRU of `max_open`
members (default 64); the catalogue stores the layout so a reopen after
restart costs no NNTP. Opening at intake (SAB `addfile`) is what learns size
and layout; the FUSE layer only ever reads stored layouts.

### 3.4 Catalogue and FUSE (`nzbvfs-catalog`, `nzbvfs-fuse`)

Catalogue row: `id, path, nzb_blob, member_index, size, mtime, layout_json,
state (pending|ready|failed), sab_nzo_id, category, error`. Directories are
derived from paths, every ancestor of every leaf (POC §4.3 regression).

FUSE (`fuser`, `allow_other`, `default_permissions`, uid/gid 1000 by config):

- `lookup/getattr/readdir/open/read/release` over ready rows. `getattr` size =
  stored size, mtime = stored mtime (stable). `read` → `Engine::read_at`.
- `rename` within the mount: updates `path` only. This is what lets Sonarr
  "move" a completed download into its series folder when the import root is
  on the same mount. `unlink`/`rmdir` remove the row (Sonarr deletes on
  upgrade). `write`, `create`, `mkdir` → `EROFS` except `mkdir` (allowed,
  metadata only, Sonarr creates season folders).
- Read errors map: `Missing` → `EIO`, timeout → `EAGAIN` once then `EIO`.
  Every error is logged with release id and offset.

### 3.5 SABnzbd-compatible API (`nzbvfs-sab`)

Sonarr talks SABnzbd through `api?mode=...&apikey=...&output=json`. Modes
implemented: `version`, `get_config` (categories with dirs, `misc.complete_dir`),
`queue` (with `nzo_ids`, `delete`), `history` (with `delete`, `failed_only`),
`addfile` (multipart), `addurl`, `fullstatus`, `pause`/`resume` (no-ops).

Flow for `addfile`:

1. Store NZB, create catalogue row `pending`, return `nzo_id`; the queue
   shows it `Downloading` with `mb`/`mbleft` from the NZB sizes.
2. Background: `Engine::open`. Success → row `ready`, path
   `<complete_dir>/<category>/<release-name>/<member-name>`, history entry
   `Completed` with `storage` set to that path. Failure (unsupported,
   missing, size mismatch) → history `Failed` with `fail_message`, so Sonarr
   blocklists the release and grabs another.
3. Sonarr imports: it sees the completed path on the mount (same path inside
   the Sonarr container via a shared bind), renames into its root folder
   (metadata rename, §3.4), then calls `history delete` → row kept, nzo
   forgotten.

Paths: `complete_dir` is a directory **on the mount** and Sonarr-nzb's root
folder is a sibling directory **on the same mount**, so the import is a
rename, not a copy. Both are configured in compose and documented.

### 3.6 Sync service (`tools/arr-sync`, Python)

Per-series ownership between `sonarr-disk` and `sonarr-nzb` (same for Radarr
in N14):

- Source of truth: a series exists in exactly one instance. Ownership tag
  `owner:disk` / `owner:nzb` is written on the owning side.
- Every cycle (default 60 s): list series on both; a series present on both
  is a **conflict**: keep the one with files on disk (disk instance wins),
  unmonitor and remove it from the other with `deleteFiles=false`, log and
  expose a metric. New series added to either side get the owner tag.
- Mirrors nothing else in MVP1 (no quality profile sync). Dry-run flag
  defaults on until the operator flips it in compose.
- Tests against recorded Sonarr v4 API JSON fixtures; no live calls in CI.

### 3.7 Deployment (compose on Node B, ops repo)

Stack `nzbvfs` in ops `personal/nzbvfs/`:

- `nzbvfs`: image from the repo's CI (GHCR, private), `devices: /dev/fuse`,
  `cap_add: SYS_ADMIN`, `security_opt: apparmor:unconfined`, bind
  `/mnt/data3/TV3/nzbvfs:/mnt/vfs:rshared`, cache bind
  `/mnt/4tnvme/nzbvfs/cache`, config from env + Infisical-materialised
  secrets file (0600), healthcheck `GET /health` which also stats the mount.
- `sonarr-disk`, `sonarr-nzb` (linuxserver, separate configs), `arr-sync`.
  Radarr pair added in N14.
- Ordering: `sonarr-nzb` and the Plex restart runbook depend on `nzbvfs`
  healthy. Plex is **not** in this stack; the runbook says: start nzbvfs,
  confirm mount, `docker restart plex`, verify with
  `docker exec -u abc plex ls /mnt/TV3/nzbvfs`.
- Secrets: provider credentials and Sonarr API keys from Infisical via the
  stack's existing pattern; never in the repo.

## 4. Error cases

| Case | Behaviour |
|---|---|
| Article missing on all servers at open | `Failed` history, Sonarr grabs another |
| Article missing during playback | M1: `EIO` for that read, logged, title marked `degraded`; M2: PAR2 repair of the block from recovery slices, then serve |
| yEnc `size` randomised | extents win, metadata dropped, open succeeds (fixture N1 has this case) |
| Compressed or encrypted archive | `Unsupported`, `Failed` history with reason |
| Size invariant fails | `Failed`, never published |
| Cache disk full | eviction to budget; if the write still fails, serve from memory and alarm |
| Provider auth failure | server marked down, others tried; health endpoint reports it |
| Sonarr rename to a path outside the mount | `EXDEV`; Sonarr falls back to copy, which fails on `EROFS`; docs make the same-mount layout mandatory |
| nzbvfs restart with Plex running | mount re-established at the same path; Plex sees files again after FUSE reconnect (verified in N12; if not, the runbook restart applies) |

## 5. Tests (numbered)

- T1 NZB reader: parse the fixture NZB and a real obfuscated NZB; segments ordered, bytes summed.
- T2 yEnc extents rule: randomised `size` articles decode; absurd extent rejected.
- T3 Article failover: server A 430 → server B serves; miss cache consulted.
- T4 CRC mismatch is a miss, not data.
- T5 Cache: write-through, LRU eviction to budget, survives process restart.
- T6 Readahead: sequential reads grow the window; a seek resets it; window spans a volume boundary.
- T7 RAR5 layout: 3-volume stored set from the fixture → chunks with correct offsets; byte-exact member via `read_at` against the source file.
- T8 RAR4 layout, 7z stored, plain file: same byte-exact check.
- T9 Size invariant: a fixture with a short last volume fails open.
- T10 Catalogue: every ancestor directory of every leaf is listable and stat-able.
- T11 FUSE (integration, needs `/dev/fuse`; skipped without): mount, `ls -R`, `stat` sizes, `dd` ranged reads match, `mv` within mount succeeds, `cp` in fails `EROFS`.
- T12 SAB API: `version`, `get_config`, `addfile` → queue → history completed with storage path; failed open → history failed.
- T13 SAB API contract: Sonarr's actual request shapes (recorded) are accepted.
- T14 arr-sync: conflict resolution (disk wins), tagging, dry-run makes no writes.
- T15 E2E on Node B: Sonarr-nzb grabs a real release → appears in Plex → `Part size` equals member size → plays.
- T16 (M2) Damaged fixture: one article removed → PAR2 repair restores the block → `read_at` byte-exact.

## 6. Work items

Model: Opus for N2, N4, N6, N13 (correctness-heavy, binary formats); Sonnet
for the rest. Reviewer per `worker-brief`. All land through the project's
graft line; N0 is a direct PR because the line does not exist yet. N11 lands
in the ops repo as a PR (exempt from graft).

### N0 Repo and workspace bootstrap

Files: `Cargo.toml` (workspace), `crates/*/Cargo.toml` stubs, `AGENTS.md`,
`LICENSE` (GPL-3.0-only), `.github/workflows/ci.yml`, `rust-toolchain.toml`.
Depends on: none.
Done when:
1. Private repo `TheDancingDeveloper-org/nzbvfs` exists with `main` protected and the Vogt project linked.
2. Workspace depends on `atlas` by git rev `31a87c43…` with `default-features = false`, and on `par-rs` at `4e91c872…`; the `tiny_http` patch is replicated so `cargo check --workspace` passes.
3. CI runs `cargo check`, `clippy -D warnings`, `cargo nextest run` on push; required check named in branch protection.
4. `AGENTS.md` records the Atlas-first dependency rule, the pin, and the test recipe.
5. Toolchain pinned to the channel Atlas needs (1.100).

### N1 No-network fixture

Files: `crates/nzbvfs-fixture/`.
Depends on: N0.
Done when:
1. A mock NNTP server (TCP, `BODY`/`ARTICLE`/`STAT`, auth, one or more "servers" with configurable missing ids) runs in-process and as a binary.
2. Generator takes a media file and emits: plain yEnc post; RAR5 stored 3-volume set; RAR4 stored set; 7z stored; each with a PAR2 set (par-rs `create`), and the NZB for each.
3. Option to randomise `=ybegin size/name/total` per article (POC §6 case) and to drop or corrupt chosen articles.
4. Writes a ready nzbvfs config pointing at the mock server.
5. Tests T1 fixture half, and a smoke test that the generated RAR opens with `atlas::archive::rar::list`.

### N2 NZB reader and article layer

Files: `crates/nzbvfs-nzb/`, `crates/nzbvfs-article/`.
Depends on: N1.
Done when:
1. `nzbvfs-nzb` parses files, segments, groups, subject, poster, date; T1.
2. `ArticleSource` trait and `AtlasArticleSource` over `atlas::nntp::Pool` with priorities and failover; T3.
3. yEnc decode via `nntmux-yenc` with the extents-over-size rule and sanity bound; T2.
4. CRC verification and typed errors; T4.
5. Miss cache with TTL; metrics counters for fetch, miss, retry, failover.

### N3 Segment cache and readahead

Files: `crates/nzbvfs-cache/`.
Depends on: N2.
Done when:
1. On-disk decoded-segment store with budget and LRU index that survives restart; T5.
2. `Fetcher` dedups concurrent fetches for one id and writes through.
3. Readahead scheduler with growing window, seek reset, and a flat segment list so it spans volumes; T6.
4. Eviction never runs on the read path (measured in a test with a tiny budget).
5. Cache dir permissions 0700; a full disk degrades, never panics.

### N4 Engine: layouts and seekable member

Files: `crates/nzbvfs-engine/`.
Depends on: N3.
Done when:
1. Release classification (PAR2, archive volumes, plain, other) from NZB names and first-article sniffing with Atlas `archive` and `parity`.
2. RAR4/RAR5 block walker giving `(data_start, data_len)` per volume; layout inference probe-first-second-last with full-walk fallback; T7, T8.
3. `Member::read_at` byte-exact across volume boundaries; 7z stored and plain supported; compressed/encrypted → `Unsupported`.
4. Size invariant enforced; T9.
5. Lazy open with LRU of open members and a serialisable layout for the catalogue.

### N5 Catalogue

Files: `crates/nzbvfs-catalog/`.
Depends on: N4.
Done when:
1. sqlite schema (rows per §3.4) with migrations; rusqlite at Atlas's version.
2. Directory derivation covers every ancestor; T10.
3. Rename, unlink, mkdir as metadata operations with path uniqueness.
4. Layout stored on `ready`; reopen after restart uses it with zero NNTP (test with the mock server counting requests).
5. State transitions `pending → ready|failed` with error text.

### N6 FUSE filesystem

Files: `crates/nzbvfs-fuse/`, `crates/nzbvfs/src/main.rs` (mount wiring).
Depends on: N5.
Done when:
1. `fuser` filesystem exposing the catalogue read-only with real sizes and stable mtimes.
2. `rename` and `mkdir` within the mount as metadata; writes `EROFS`; rename out `EXDEV`.
3. `read` → `Engine::read_at` with error mapping per §3.4 and per-read logging at debug.
4. T11 integration test, skipped cleanly when `/dev/fuse` is absent; CI job on a runner that has it.
5. Mount options documented: `allow_other`, uid/gid, `auto_unmount`; clean unmount on SIGTERM.

### N7 SABnzbd-compatible API

Files: `crates/nzbvfs-sab/`, `crates/nzbvfs/src/` (server wiring, config).
Depends on: N5 (can run in parallel with N6).
Done when:
1. Modes `version`, `get_config`, `queue`, `history`, `addfile`, `addurl`, `fullstatus`, `pause`, `resume` with `apikey` auth and `output=json`.
2. `addfile` → pending row → background open → `ready` with history `Completed` and `storage`, or `Failed` with reason; T12.
3. Recorded Sonarr v4 request shapes accepted; T13.
4. Categories map to subdirectories under `complete_dir` on the mount.
5. `/health` reports pool state, mount state, cache fill; `/metrics` Prometheus.

### N8 arr-sync service

Files: `tools/arr-sync/` (pyproject, `arr_sync/`, `tests/`).
Depends on: none (parallel with N2–N7).
Done when:
1. Reads both Sonarr instances, applies the ownership rule (§3.6), tags owners.
2. Conflict: disk wins; the nzb side is unmonitored and removed without deleting files; one log line and a counter per conflict.
3. `--dry-run` default on; `--apply` writes.
4. T14 against recorded API fixtures; `ruff` and `pytest` in CI.
5. Dockerfile, env-driven config, Radarr endpoints stubbed behind a flag for N14.

### N9 Compose stack and ops deployment

Files: ops repo `personal/nzbvfs/` (compose, env template, README), nzbvfs `deploy/` (Dockerfile, healthcheck).
Depends on: N6, N7, N8.
Done when:
1. Dockerfile builds a static-ish image with `fusermount3`; CI pushes to private GHCR on `main`.
2. Compose per §3.7 with FUSE device, caps, `rshared` bind, NVMe cache, healthchecks, restart policy.
3. Secrets from Infisical through the stack's env pattern; no secret in the repo; config file written 0600 at start.
4. Komodo stack `nzbvfs` deploys on Node B; `sonarr-nzb` reaches `nzbvfs` SAB API and sees the completed path.
5. Runbook: start order, Plex restart, verification as uid `abc`, rollback (stop stack, unmount, restart Plex).

### N10 End-to-end on Node B and docs

Files: `docs/` in nzbvfs, runbook in ops.
Depends on: N9.
Done when:
1. One real series added in `sonarr-nzb` grabs, completes in nzbvfs, imports by rename, and Plex scans it under `/mnt/TV3/nzbvfs` (T15).
2. Plex `Part size` equals the member size; playback of one episode confirmed by the operator.
3. Measured: open time, scan time, sequential MB/s, seek latency, amplification; recorded in `docs/perf.md` next to the POC numbers.
4. `README.md` and `docs/operations.md` cover config, layout rule (same mount for complete dir and root folder), and troubleshooting.
5. Open issues from the run raised as Vogt items.

### N11 (M2) In-stream PAR2 repair

Files: `crates/nzbvfs-article/` (repair), `crates/nzbvfs-engine/` (recovery set discovery).
Depends on: N10.
Done when:
1. At open, the PAR2 set is inventoried (`atlas::parity::inventory`) and recovery volumes located; `usable_recovery` recorded.
2. A `Missing`/`Corrupt` segment during `read_at` triggers block repair via par-rs `repair_selected_slices` from the needed recovery slices and the surrounding good blocks; result written to the cache.
3. Repair is bounded (max blocks per title per hour) and reported in metrics and the title's state.
4. T16 on the damaged fixture, byte-exact.
5. No repair path blocks the FUSE read thread beyond a configurable deadline; past it, `EIO` with the repair continuing in the background.

### N12 (within MVP1) Radarr

Files: `crates/nzbvfs-sab/` (movie categories), `tools/arr-sync/`, ops compose.
Depends on: N10.
Done when:
1. `radarr-disk` and `radarr-nzb` in the compose stack with the same mount rules.
2. arr-sync applies per-movie ownership with the same conflict rule; tests.
3. Movie category path layout in the SAB API; Radarr v5 request shapes recorded and tested.
4. One real movie end to end into Plex's movie library (its root must contain the mount path; documented).
5. Docs updated.

Dependency graph: N0 → N1 → N2 → N3 → N4 → N5 → {N6, N7} → N9 → N10 → {N11, N12}; N8 parallel from the start, joins at N9.

## 7. Operator decisions

- **Q1 Sonarr import layout.** Recommendation: `complete_dir` and Sonarr-nzb's root folder are two directories on the nzbvfs mount, so import is a metadata rename (§3.5). Alternative: Sonarr imports by hardlink/symlink into a disk root; FUSE would need to fake hardlinks, and Plex would need another root. More work, no benefit.
- **Q2 Atlas dependency tree.** Recommendation: accept the full Atlas crate for MVP1 (longer builds, bigger image) and ask upstream for library features later. Alternative: fork-and-trim now, which the operator ruled against on 2026-11-18.
- **Q3 Unsupported releases.** Recommendation: compressed or encrypted archives fail at intake so Sonarr grabs another release. Alternative: support RAR compressed members by full extraction into the cache, which reintroduces download-in-full.
- **Q4 Plex library.** Recommendation: use the existing TV root `/mnt/TV3` and the `nzbvfs/` subdirectory, no new library (POC §7). Alternative: a dedicated "TV (Usenet)" library, cleaner separation but a second library for users to browse.

**Decided (operator, 2026-11-18): Q1 rename within the mount; Q2 accept the full Atlas tree; Q3 fail at intake; Q4 existing TV root `/mnt/TV3`.**
