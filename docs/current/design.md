# nzbvfs: detailed design (current state)

Written 2026-11-23 against `main` at `bfcb04c`. It describes what the code does
now; paths are relative to the repository root. The measurements behind the
choices are in [findings.md](findings.md), and how to run it is in
[operations.md](operations.md). It supersedes the architecture section of
`docs/internal/handover/2026-11-23/` where they overlap.

## 1. What it is

nzbvfs presents Usenet releases as ordinary read-only files. Sonarr thinks it
is talking to SABnzbd. Plex reads the resulting files from a FUSE mount. Only
the NZB is stored (inside the catalogue); article bytes are fetched when
something reads them, and kept in a bounded cache.

Goals that shaped it (from the operator): 12 simultaneous streams from cold;
Plex stays the media server; one app that works out of the box for any
provider; NZBs only on disk; Sonarr/Radarr through a SAB-compatible API; fast
starts and working seeks.

## 2. Components

```mermaid
flowchart LR
  Sonarr[Sonarr nzb] -- "SAB API: addfile, queue, history" --> SAB
  subgraph nzbvfs process
    SAB[nzbvfs-sab] --> ENG[nzbvfs-engine]
    SAB --> CAT[(nzbvfs-catalog\nsqlite)]
    FUSE[nzbvfs-fuse] --> CAT
    FUSE --> ENG
    HTTP[nzbvfs-http POC] --> ENG
    ENG --> PRI[priority wrapper]
    PRI --> FET[cache Fetcher\nnzbvfs-cache]
    FET --> CLI[NNTP client\nnzb-nntp / a4f / Atlas]
    AUD[auditor] --> ENG
    AUD --> CAT
  end
  Plex -- "read(path, off, len)" --> FUSE
  CLI -- "direct, 80% of each allowance" --> PROV[Usenet providers]
  ARR[arr-sync] -- "GET /api/health/members" --> SAB
  ARR --> Sonarr
  ARR --> SonarrDisk[legacy Sonarr disk]
```

| Crate | Role |
| --- | --- |
| `crates/nzbvfs-nzb` | Parses an NZB into files and segments (`nzb.rs`). |
| `crates/nzbvfs-article` | `ArticleSource` trait (`fetch`, `exists`); three clients (`atlas.rs`, `a4f.rs`, `nzb_nntp.rs`); the fetch-priority wrapper (`priority.rs`); yEnc decode (`yenc.rs`); miss cache and telemetry (`telemetry.rs`). |
| `crates/nzbvfs-engine` | Archive layouts and seekable members (`open.rs`, `rar_layout.rs`, `rar5_crypt.rs`, `classify.rs`, `volume.rs`); read-ahead scheduling (`prefetch.rs`, `volume.rs`); PAR2 repair (`recovery.rs`); probe ranges (`probe.rs`); intake completeness (`completeness.rs`); the auditor (`audit.rs`). |
| `crates/nzbvfs-cache` | Decoded-segment cache (memory and disk, LRU) and a single-flight `Fetcher` (`store.rs`). Also the sink for repaired blocks. |
| `crates/nzbvfs-catalog` | The sqlite catalogue: members, layouts, health, directories (`catalog.rs`, `health.rs`, `migrate.rs`). |
| `crates/nzbvfs-fuse` | Read-only FUSE filesystem (`fs.rs`, `mount.rs`). |
| `crates/nzbvfs-http` | Read-only HTTP Range and WebDAV (`server.rs`), for an rclone mount. A proof of concept behind `NZBVFS_HTTP_LISTEN`. |
| `crates/nzbvfs-sab` | The SAB API (`api.rs`, `http.rs`), `/health`, `/metrics`, `/api/health/members`. |
| `crates/nzbvfs` | `main.rs`: environment, wiring, startup logs. |
| `tools/arr-sync` | Python. Per-episode ownership, swap and fail-back between two Sonarrs. |
| `tools/bench` | Python. Plex-free multi-stream playback benchmark. |

External code, pinned by git revision: Atlas (RAR/zip/7z listing, PAR2
inspection, the Atlas NNTP client), par-rs (repair arithmetic), a4f-nntp,
nzb-nntp, nntmux-yenc. Atlas and par-rs are never bumped in a feature change.

## 3. Data flow: a grab to a played frame

```mermaid
sequenceDiagram
  participant S as Sonarr
  participant A as SAB API
  participant E as Engine
  participant C as Catalogue
  participant N as NNTP (proxy, providers)
  participant P as Plex / FUSE
  S->>A: addfile (NZB)
  A->>C: insert pending row (.nzo-ID), NZB blob
  A-->>S: nzo_id (queue: Downloading)
  A->>E: open_named (layout, exact sizes, probe ranges, PAR2 discovery)
  E->>N: first/last articles, RAR heads, PAR2 index
  A->>N: STAT every article (completeness check)
  alt unrecoverable
    A->>C: row failed (fail_message)
    S->>A: history shows Failed
    S->>S: blocklist release, search again
  else complete or recoverable
    A->>C: publish_release (all members ready in one transaction)
    S->>S: history Completed, import by rename
    P->>C: readdir, stat (exact sizes)
    P->>E: read(path, off, len)
    E->>N: urgent fetch, then read-ahead
    E-->>P: bytes
  end
```

### 3.1 Intake (`crates/nzbvfs-sab/src/api.rs`)

`addfile` and `addurl` call `enqueue`: parse the NZB (an unusable NZB fails the
call), choose a release directory under the category (suffixing `-1`, `-2` on a
collision), insert one `pending` row at `<release>/.nzo-<id>`, and run
`run_open` on a blocking task. The queue shows the job as Downloading with 0%
until it finishes. `queue` and `history` are built from catalogue rows, not
memory, and history is newest first.

`run_open` does three things in order:

1. `Engine::open_named` builds the layout: classifies the files, walks the RAR
   headers, resolves exact member sizes, records the probe ranges and
   discovers the PAR2 set (sections 5 and 6).
2. **The completeness check** (WI-4506, `crates/nzbvfs-engine/src/completeness.rs`)
   STATs every data article of every member's volumes and every PAR2 recovery
   article, `NZBVFS_INTAKE_CONCURRENCY` at a time, at the Readahead class so
   playback is never queued behind it. The job stays pending while this runs,
   so Sonarr waits for the verdict. `assess` returns:
   - **Complete**: no data article missing.
   - **Degraded**: articles missing but the PAR2 set can rebuild them. It
     requires that every damaged volume is covered by name or by length, that
     the blocks needed (each missing article's bytes in blocks, plus one for a
     straddled edge) fit in the recovery blocks still present, and, for a set
     above `REPAIR_MAX_BYTES` (512 MiB) that is repaired by streaming, that
     `StreamSettings::plan_repair` accepts the damage (section 6).
   - **Unrecoverable**: anything else. The row becomes `failed` with a
     `fail_message` such as `N articles missing, M recoverable (no PAR2 set)`,
     and SAB history reports `Failed`. Sonarr blocklists the release and
     searches again.
   - **Inconclusive**: more than 2% of STAT answers were Unknown (timeouts,
     auth, protocol). The job proceeds as it did before the check existed.
3. `publish_release` turns every member's row `ready` in one transaction, so
   history never shows half a release. The intake verdict is also written to
   `member_health` (`healthy`, or `degraded` for a recoverable release), so the
   auditor does not repeat it.

The STATs go through the same priority wrapper as everything else, capped
(`min(16, connections/4)`), after a first version starved playback
(commit `4f9352d`).

### 3.2 Catalogue and FUSE

The mount serves the catalogue as a read-only tree (section 8). `getattr`
returns the exact member size. Reads call `Member::read_at`, which consults the
probe cache first, then the segment cache and the article layer. A write probe
(`<app>_write_test.txt`, 64 KiB, in memory) is accepted because Sonarr and
Radarr test root folders that way. `statfs` reports the cache directory's
filesystem, because Sonarr refuses a destination that reports no free space.
At start the mount clears a stale registration of its own mount point
(`crates/nzbvfs-fuse/src/mount.rs`, `clear_stale_mount`).

FUSE tuning (WI-4488): `KEEP_CACHE` with `AUTO_INVAL_DATA` (files are
immutable), a 300 s attribute TTL and 1 s directory TTL, four dispatch threads,
and a request for 4 MiB kernel read-ahead that fails when `/sys` is read-only
(the mount then stays at 128 KiB).

### 3.3 Read-ahead (`crates/nzbvfs-engine/src/prefetch.rs`, `volume.rs`)

Each volume a stream reads has a **lane**: a queue of planned article fetches.
One feeder task per non-empty lane takes a permit from a shared FIFO semaphore
(`NZBVFS_PREFETCH_CONCURRENCY`, 192), starts the lane's next fetch and queues
again, so permits go round-robin between streams and a stream alone gets all of
them. Details:

- **Window.** A sequential run's window grows with bytes consumed, from a floor
  of 64 MiB (`NZBVFS_STREAM_WINDOW_FLOOR_MIB`) to a cap
  (`NZBVFS_PREFETCH_MAX_WINDOW_MIB`; the code default is 256, production
  runs 64). Each stream keeps at most `NZBVFS_STREAM_INFLIGHT` (128) articles in
  flight, and at least `NZBVFS_STREAM_MIN_INFLIGHT` (4). With fair share off
  (the default) the per-stream cap is `min(stream_inflight, capacity/streams)`.
- **Nearest first.** Planned fetches are ordered by distance from the read
  position. A seek drops the old backlog (`nzbvfs_prefetch_dropped_total`) and
  aborts running read-ahead so its connection and permit return; bytes fetched
  and then abandoned are counted by cause (seek, close, burst).
- **Reads first.** While a read waits on an article of its own, no new prefetch
  starts once 4 are in flight (`READ_PRIORITY_BOUND`).
- **Open burst (WI-4503).** With `NZBVFS_FETCH_PRIORITY` on, the first read of
  a volume plans a head burst (32 MiB) and a tail burst (4 MiB) at that read
  position, so a player's early probing is already in flight.
- **Startup set (WI-4504).** Of the burst, only the read's own article and the
  next `NZBVFS_STARTUP_ARTICLES` (4, about 3 MB) are *urgent*, ordered oldest
  open first. The rest of the head and the tail are read-ahead. While any
  open's startup set is undispatched, other lanes' non-startup read-ahead
  stands back. Queue classes, urgent first: `CLASS_STARTUP`, `CLASS_BURST`
  (tail), `CLASS_HEAD`, `CLASS_STREAM`. With the flag off the plan is the
  pre-WI-4504 one.
- **Window sizing** also uses a smoothed article latency (floor 1.5 s initial)
  and the stream's measured read rate; the buffer target is
  `NZBVFS_STREAM_BUFFER_SECS` (10) of that rate.

### 3.4 The article layer (`crates/nzbvfs-article`)

```mermaid
flowchart TB
  R[engine read / prefetch / auditor / intake] --> W
  subgraph W[PriorityArticleSource, when NZBVFS_FETCH_PRIORITY=1]
    U[urgent: straight through] --> B
    Q[read-ahead queue] -->|admitted under cap| B
  end
  B[Backend: Fetcher with segment cache] --> CL[nzb-nntp lanes]
  CL -- direct --> PR[providers]
```

- **`ArticleSource`** has `fetch(id, hint)` and `exists(id)` (STAT).
- **Clients** (`NZBVFS_NNTP_CLIENT`): `nzb-nntp` (production), `a4f`, `atlas`
  (code default). nzb-nntp runs *lanes*: one connection plus a pipeline per lane
  serving a shared queue, opened on demand up to each provider's connection
  count (`crates/nzbvfs-article/src/nzb_nntp.rs`). Every 220 reply's message-id
  is checked against its request; a desync is an error, never bytes. A STAT
  is never pipelined behind an ARTICLE (WI-4505, a live bug that could read
  leftover body bytes as a STAT answer).
- **Cache.** With a cache configured, the client sits behind `Fetcher`, which
  keeps decoded segments and collapses concurrent requests for one article.
- **Priority wrapper** (`priority.rs`, WI-4501). Two classes. A request is
  **urgent** unless its task was tagged read-ahead with `with_class`. Urgent
  requests go to the client at once. **Read-ahead** waits in the wrapper's queue
  and is admitted while fewer than `cap` read-ahead requests are in flight.
  `slots` is the sum of provider connections (times the pipeline depth for
  nzb-nntp). `cap` is `slots - reserve` while any urgent request is in flight,
  and `slots` otherwise, so no connection idles. The **reserve** is 10% of the
  slots, at least 2. An urgent request for an article that is queued as
  read-ahead *promotes* it (they share one fetch); dropping a queued read-ahead
  future removes it unfetched. Intake STATs and the auditor are tagged
  read-ahead.
- **Repair hook.** A segment that cannot be fetched or fails its CRC can be
  rebuilt by PAR2 (section 6), and the rebuilt block is written back through the
  cache as a `RepairSink`.

### 3.5 Providers (direct mode)

Production runs nzb-nntp in direct provider mode (WI-4522): the client dials
each provider itself, with `NZBVFS_USENET_SERVERS` set and
`NZBVFS_USENET_SERVERS_VIA_PROXY` unset. Each provider is capped at 80% of its
`connections` allowance (`max(1, connections*80/100)`), the same cap the retired
nntp-proxy applied (80, 80, 40, 36 across the four Frugal backends). All four
are in one tier, so articles spread by connection cap. Measured first byte is
about 0.7–0.9 s on every backend whatever the distance. Startup logs one
`direct provider ... cap` line per provider and `provider mode: direct`.
nntp-proxy is retired; nzbvfs neither uses nor requires it (findings.md
section 3 has the history).

## 4. Archives

Members are read in place; nothing is extracted. `classify.rs` decides what
each NZB file is (plain media, RAR volume, 7z, zip, PAR2, other).

- **Plain files.** Size is the last article's `=ypart` end. The NZB's byte
  count and `=ybegin size` are never used (`docs/member-sizes.md`).
- **RAR4 and RAR5, stored only** (`rar_layout.rs`). The walker finds each
  volume's data offset and length, verifies header CRCs, and refuses compressed
  members and RAR4 encryption before any read. RAR5 `-hp` (encrypted headers
  and data) is supported with the NZB's password (`rar5_crypt.rs`); the member
  size is the declared size minus the last part's AES padding.
- **Exact sizes.** A member's size is the sum of its volumes' data areas, checked
  against the header's declared whole-member size. A set with more than two
  volumes probes only the first, second and last volume and assumes the middle
  volumes match the second. That shortcut is used only when the first header
  declares the whole size and the sum agrees. When the header declares none
  (RAR5 "unknown size"), or the sum disagrees, every volume's head is walked;
  encrypted sets always are. A size is exact or the open fails.
  Known hardening gaps are in issue #24 (RAR4 directory entries, the RAR4
  large-file flag in the end walk, middle-volume checks).
- **7z and zip.** Stored members via Atlas; 7z's header size is checked against
  the packed stream and yEnc extents.
- **Probe cache** (`probe.rs`, `docs/probe-cache.md`). At intake the engine
  records, once, the byte ranges a media probe reads: head 512 KiB, tail 128 KiB,
  and the Matroska SeekHead/Info/Tracks/Cues/Tags/Chapters or the MP4 box headers
  with `ftyp` and `moov`. They are stored per member under `NZBVFS_PROBE_DIR`
  (at most 2 MiB each, 4 GiB overall, about 1 MiB per member in practice, LRU),
  apart from the segment cache. A later read that falls wholly inside a stored
  range needs no article. This is why a Plex scan costs no cold fetches.
  `ffprobe` is not run; an in-tree parser records the ranges.

## 5. Failure model of a read

A fetch that returns Missing on every server, or a CRC failure, goes to repair
if the release has a PAR2 set; otherwise the read fails with an I/O error. A
playback read that ends in a missing article marks the member `suspect` and due
for a full audit at once, whether or not the auditor is enabled.

## 6. PAR2 repair and its limits (`crates/nzbvfs-engine/src/recovery.rs`)

- **Discovery** at open, best effort: the PAR2 index (at most 8 MiB) and enough
  of each recovery volume (256 MiB across volumes) to count whole recovery
  slices. The layout stores `ParityLayout` (set id, block size, usable slices,
  file names, sizes, first-slice numbers, the 16 KiB MD5 per file), so a reopen
  needs no NNTP. A release with no PAR2, or an unreadable index, opens as if
  repair did not exist.
- **Unit of repair** is the posted volume, because PAR2 covers what the poster
  uploaded: a RAR member's bytes are repaired by repairing the RAR volume.
- **Matching.** PAR2 files are matched to volumes by name, or by length and the
  16 KiB hash when several share a length (WI-4502); recovered slices are
  verified against the PAR2 checksums before use.
- **Two paths.** A set of at most `REPAIR_MAX_BYTES` (512 MiB) is repaired in
  memory. A larger one is repaired by **streaming** (`repair_streamed`): every
  slice is folded into a bank of syndromes as it streams past, the recovery
  slices are read a volume at a time, and the damaged slices are solved
  `STREAM_SOLVE_GROUP` (16) at a time. Peak memory scales with the block size
  and the fetch window, not the release size, and is bounded by
  `NZBVFS_REPAIR_MEMORY_MIB`.
- **Limits.**
  - `NZBVFS_REPAIR_MEMORY_MIB` = 256: what a streamed repair may track (the
    syndrome bank, recovery slices in flight, staging slices, solver output
    and the damaged articles' buffers).
  - `NZBVFS_REPAIR_FETCH_WINDOW` = 16: articles fetched at once by a streamed
    repair; it sets the staging slices (`2 * window + 2`).
  - `RECOVERY_TOTAL_CAP` = 256 MiB of recovery data held per in-memory repair.
  - `NZBVFS_REPAIR_MAX_BLOCKS_PER_HOUR` = 64 blocks an hour in total.
  - `NZBVFS_REPAIR_DEADLINE_MS` = 2000 ms: a read does not wait longer.
  - One repair per session at a time; at most two background repairs run at
    once across the process.
  - Repair rebuilds *missing or damaged articles' windows*, not whole files.
  - A streamed repair writes back one missing article from its neighbours'
    extents, so the run of missing articles around the repair target must be
    a single article. Runs elsewhere are solved as part of the repair.
- **One rule at intake and repair.** `StreamSettings::plan_repair` decides
  whether the damage fits: the blocks needed, the buffers for the damaged
  articles and the largest recovery volume against the memory budget, and
  whether the target's run is a single article. `assess` and
  `repair_streamed` both call it with the same inputs, so intake does not
  accept a release that repair then refuses, nor refuse one repair can solve.
  A release the rule refuses is `Unrecoverable` at intake (`damage exceeds the
  streamed repair budget`, or `adjacent articles are missing around the
  repair target`).
- **Sampled intake.** For a release with a PAR2 set the intake STATs a sample
  first (the first and last article of each volume and every N-th). A clean
  sample passes for a release of any size, because a repair that is needed
  later is bounded by the budget above, not by the release size. Any sampled
  miss escalates to the full check, and `assess` then rules on all the damage
  found. A release with no PAR2 set is always checked in full.
- **Background repair and `repair_jobs`.** A Degraded intake queues a repair
  at the Background fetch class and records it in the `repair_jobs` table
  (one row per release: the volume and segment it starts at, state `queued`,
  `repaired` or `failed`, a failure kind, a detail and an attempt count). A
  restart re-drives every `queued` job (`resume_repairs`). Outcomes:
  - `repaired`: done.
  - `failed` with a kind (`not_covered`, `geometry`, `too_large`, `repair`,
    `unverified`, `open`, ...): final. When no repair session covers the
    volume, the job is recorded `failed` / `not_covered` with the reason, so
    the Degraded member is never left without a record.
  - **Busy** (another repair, such as a play-time one, holds the release): the
    task waits for it up to three times (an hour each). If it is still busy
    the job stays `queued` with kind `busy` and the next resume re-drives it;
    it is not a failure.
  - **Budget** (the hourly block limit): temporary. The job stays `queued`
    with kind `budget`, the task waits out the window (an hour) and retries,
    up to three times, after which the next resume re-drives it.

## 7. The auditor (`crates/nzbvfs-engine/src/audit.rs`)

Off unless `NZBVFS_AUDIT=1`. It keeps `member_health` current and publishes it
for arr-sync. The decision logic is pure functions over `Health`, `Tally`
and `Job`; `run_once` and `backfill_once` are the thin drivers.

- **Cadence.** A *sample* audit every 7 days: STAT the first, the last and 32
  spread data articles, and fetch two in full. A sample miss escalates to a
  full audit at once. A *full* audit every 90 days: STAT every data and PAR2
  recovery article. A degraded member gets a full audit every 7 days. A
  suspect member is rechecked after 6 hours.
- **Health states** (`HealthState`): `unchecked`, `healthy`, `degraded`
  (damaged but repairable), `suspect` (one bad audit or a playback miss),
  `unplayable` (confirmed by two full audits at least 6 hours apart, or beyond
  repair, or a miss with no PAR2), and `unrecoverable` (the backfill's
  completeness check found damage PAR2 cannot rebuild; arr-sync fails these
  back). Unknown answers never count as missing; an audit with more than 2%
  Unknown is inconclusive and changes nothing.
- **Budget (WI-4507).** The auditor used to pause whenever any stream was
  active, and with imports and playback almost always running only 12 of 97
  library files had an audit record on 2026-11-23. Now it never pauses. It runs
  `NZBVFS_AUDIT_CONCURRENCY` (2) STATs at a time, at the read-ahead class, so
  playback's urgent fetches go first while the audit still progresses, at a
  gate of `NZBVFS_AUDIT_RATE` (200) checks a second.
- **Ordering.** `AuditStore::due` returns ready members never audited first,
  then oldest `checked_at` (`crates/nzbvfs-catalog/src/health.rs`), eight per
  batch.
- **Backfill.** At start (unless `NZBVFS_AUDIT_BACKFILL=0`) the auditor runs
  `backfill_once` over every ready member not yet visited, never-audited first,
  using the intake completeness check and sharing one report per layout. It
  resumes after a restart and finishes when none remain, then the regular loop
  begins. Unrecoverable members are logged (`audit unrecoverable`).
- **Circuit breaker.** If at least 20 members were audited in 24 hours and more
  than 5% newly turned bad, the auditor latches the breaker, stops publishing new
  `unplayable` verdicts and arr-sync acts on nothing. Reset with
  `nzbvfs --reset-audit-breaker`.
- **Publication.** `GET /api/health/members?state=&since=` with the API key
  returns `{"tripped": bool, "members": [...]}` with absolute mount paths and the
  release name. The `state` filter accepts the first five states only; it does
  not accept `unrecoverable` (`HEALTH_STATES` in `crates/nzbvfs-sab/src/api.rs`),
  so arr-sync reads all members and filters itself.
- **Metrics.** `nzbvfs_audit_members{state}`, `nzbvfs_audit_members_audited`,
  `nzbvfs_audit_members_total`, `nzbvfs_audit_coverage`,
  `nzbvfs_audit_queue_length`, `nzbvfs_audit_checks_total{outcome}`,
  `nzbvfs_audit_tripped`.

## 8. The catalogue (`crates/nzbvfs-catalog`)

One sqlite file behind a mutex-guarded connection (`catalog.rs`); `stat` and
`list_dir` build the namespace per call. Schema version **6**
(`migrate.rs`, forward-only, one row per applied version in
`schema_migrations`; a database newer than the binary is refused):

| Version | Migration | Adds |
| --- | --- | --- |
| 1 | `0001_initial.sql` | `members` (path, NZB blob, member index, size, mtime, `layout_json`, state `pending`/`ready`/`failed`, SAB job id, category, error), `directories`, and triggers that keep a path from being both a file and a directory |
| 2 | `0002_sab.sql` | an index on the SAB job id, and `sab_forgotten` (jobs removed from the queue or history) |
| 3 | `0003_rebind_conflicts.sql` | `rebind_conflicts`, the record of rows dropped when stripping a mount prefix |
| 4 | `0004_member_health.sql` | `member_health` (state, check times, segment and block counts, clean-audit streak, reason) and `audit_breaker` |
| 5 | `0005_release_name.sql` | `members.release_name`, backfilled from sibling rows or the path |
| 6 | `0006_unrecoverable_backfill.sql` | rebuilds `member_health` with the `unrecoverable` state and a `backfilled_at` column |

Rules: paths are **mount-relative** (`/complete/tv/<release>/<file>`); the
SAB side converts to absolute on the way out. `rebind_mount_prefix` repairs
older rows at start. A `ready` row has a layout, a `pending` or `failed` row
does not (a CHECK enforces it).

**WAL (WI-4509).** On 2026-11-23 the `-wal` file was 271 MB beside a 270 MB
database, because sqlite cannot reset a WAL while any reader holds it. Now:
`journal_size_limit` is 64 MiB, `PRAGMA wal_checkpoint(TRUNCATE)` runs at open
and every `NZBVFS_WAL_CHECKPOINT_SECS` (300), a checkpoint blocked by a reader
logs a warning, and `nzbvfs_catalogue_wal_bytes` exposes the size. The database
is large because every member row carries its NZB blob; that is the "only NZBs
on disk" rule.

## 9. arr-sync (`tools/arr-sync/arr_sync`)

A Python service that runs one cycle every `ARR_SYNC_INTERVAL_SECONDS` between
the **nzb Sonarr** (backed by nzbvfs) and the **legacy disk Sonarr**. Radarr is
a stub (`radarr.py`, issue #14).

```mermaid
stateDiagram-v2
  [*] --> OwnedByNzb
  OwnedByNzb --> Regrab: auditor says unplayable (confirmed)
  Regrab --> OwnedByNzb: healthy replacement within 48 h (healed)
  Regrab --> OwnedByDisk: 48 h with none
  OwnedByNzb --> OwnedByDisk: fail-back (completeness failures, no release, unrecoverable)
  OwnedByDisk --> Probe: up to 3 probes a day
  Probe --> OwnedByNzb: all gates pass, disk copy deleted
  Probe --> OwnedByDisk: dropped after 30 days or a failed gate
  OwnedByDisk --> [*]
```

- **Ownership** (`ownership.py`). Per episode, not per series. A series on one
  instance is tagged `owner:disk` or `owner:nzb`; a series on both keeps its
  tags and is never deleted. An episode monitored on both is resolved: if the
  disk instance has a file the nzb copy is unmonitored, otherwise the disk copy
  is. Probes are exempt. It logs `episode-resolved` and counts it.
- **Swap to disk** (`swap.py`, the "B2 swap", WI-4452). For a *confirmed
  unplayable* title: mark the grab failed in the nzb Sonarr so it blocklists
  the release and searches again; wait up to 48 hours for a replacement whose
  audit is `healthy`; if none, add the series to the disk Sonarr
  unmonitored, monitor the episode there, unmonitor it on nzb, search, and
  delete the nzb file once the disk file imports. The episode is then locked for
  30 days.
- **Fail-back** (WI-4508, direction `fallback`). An episode the nzb Sonarr
  cannot complete goes to the legacy Sonarr without the 48 h wait. Three
  triggers: its grabs failed (completeness) `ARR_SYNC_FALLBACK_FAILURES`
  times (2), or no further release was grabbed within
  `ARR_SYNC_FALLBACK_NO_RELEASE_HOURS` (24) of the last failure, or the
  auditor marked its library member `unrecoverable`. The action is the same disk
  move, behind the same gate.
- **Move to Usenet** (`probe.py`). A few disk-owned episodes a day are probed on
  Usenet; the disk file is deleted only if the nzb file is imported, its quality is
  equal or better, it is `healthy` on three full audits spanning at least 21
  days, and a final sample audit is healthy. The delete needs a recycle bin on
  the disk Sonarr (`ARR_SYNC_REQUIRE_RECYCLE_BIN`).
- **Gates.** *Dry-run* is the default: reads everything, performs no POST, PUT or
  DELETE, and creates no state file. *`ARR_SYNC_ALLOW_DISK_WRITES`* (default
  false) is a second gate: with apply on and it off, only the nzb Sonarr is
  written; every disk write is skipped, logged
  (`skipped disk write (ARR_SYNC_ALLOW_DISK_WRITES=false)`) and counted. The gate
  is in one place, `GatedSonarrClient._request` (`sonarr.py`), so no path
  bypasses it. A swap or fail-back needs a healthy health read (it fails closed on
  a malformed response) and does nothing while the audit breaker is tripped.
- **Persistent state** (`state.py`, `ARR_SYNC_STATE`, sqlite). `swaps` holds one
  row per episode (direction, recorded step, the Sonarr ids the next step needs,
  deadline, last error, release, reason), `locks` the 30-day hold, and
  `swap_starts` the daily counts for `ARR_SYNC_MAX_SWAPS_PER_DAY`. A step is
  recorded before the next runs; every step checks Sonarr first, so a restart
  resumes at the recorded step and a repeat does nothing it already did.

## 10. Deployment shape

Node B runs the nzbvfs container (FUSE at `<mount>`, SAB API on
`:8085`) from the deployment repository. k3s runs `sonarr-nzb`, the proxy and
exporters. Plex runs in Docker on Node B with a test library over the mount.
Prometheus, Loki and Grafana observe every layer. The direction of travel is
HTTP/WebDAV plus rclone (`docs/design/http-serving.md`), so the app need not own
a privileged FUSE mount; FUSE stays the default until a FUSE-versus-rclone A/B
passes.
