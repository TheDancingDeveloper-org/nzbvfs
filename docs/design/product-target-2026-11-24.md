# nzbvfs product target design and backlog

Date: 2026-11-24. Decided with the operator. Status: target design, not yet implemented. Parent work item: WI-4535. Companion doc: [`gui-2026-11-24.md`](gui-2026-11-24.md).

## 1. Goal

nzbvfs has shown it works. The target is an open-source product an ordinary user can run easily: one app, a GUI that shows what is going on, and a clear path for people who already have a large library on disk.

## 2. Decisions taken (operator, 2026-11-24)

| # | Decision |
|---|---|
| D1 | Sonarr and Radarr stay. nzbvfs does not replace them (no metadata or library management of its own). **Amended 2026-11-24 (WI-4573):** nzbvfs may search Prowlarr itself and filter by the arr's quality profile to keep backup candidates, read-only towards the arrs. See `multi-candidate-2026-11-24.md`. |
| D2 | "On disk" and "streamable" side by side is done with **two arr instances and the sync mechanism**. |
| D3 | No symlink library. |
| D4 | The FUSE mount stays a dedicated, streamable-only mount. It does not serve disk files. |
| D5 | Users are never asked to migrate an existing library. The existing arr and its files stay where they are. |
| D6 | The sync function (today the Python `tools/arr-sync` sidecar) is **brought into the app**. |
| D7 | Sync sits behind a **feature flag that turns it off completely**. |
| D8 | **Sonarr v4 and v5 are both supported.** The operator's Sonarr is already v5. |
| D9 | The app needs a real GUI. |
| D10 | FUSE is the shipped default mount; HTTP/WebDAV plus rclone is documented for Windows and macOS. |
| D11 | The nzb Sonarr/Radarr instances ship as an optional profile in the one compose file. |
| D12 | The stack must run from provided config values alone; no wizard step is required. |

Options discussed and rejected: a single Sonarr with a symlink library (D3); a single Sonarr with the nzbvfs mount also serving disk files (D4, D5); a single Sonarr with two root folders (per-series only, no per-episode mixing); a download forwarder to SABnzbd behind nzbvfs (parked, see Q4).

## 3. Facts the design rests on

- nzbvfs itself needs only one Sonarr. It is a SABnzbd-compatible download client (`crates/nzbvfs-sab`) and Sonarr imports by rename inside the mount (`docs/current/design.md`, import sequence).
- `tools/arr-sync` (Python) holds all two-instance logic: per-episode ownership, swap to disk, fail-back, and the disk-to-Usenet probe (`tools/arr-sync/README.md`).
- arr-sync calls `/api/v3` only (`arr_sync/sonarr.py`, `API_PATH`). Its tests use recorded Sonarr v4 payloads (`tests/fixtures/sonarr_v4/`).
- Upstream Sonarr on 2026-11-24: latest stable v4.0.20; v5 is pre-release (v5.0.0.3041). The v5 source carries both `Sonarr.Api.V3` and `Sonarr.Api.V5`. `/api/v3` is the one API both versions have.
- arr-sync has only run in dry-run in production. Its write paths have never made a real change. Radarr ownership is a stub (`arr_sync/radarr.py`, issue #14).
- A failed intake already reports `Failed` through the SAB API, so Sonarr blocklists and re-grabs (WI-4506, WI-4533).
- Production reaches Usenet through direct provider mode (WI-4522), each provider capped at 80% of its allowance. nntp-proxy is retired (2026-11-27).
- The zipfast source (7z support, WI-4516) is private, and par-rs upstream moved to a private repository (WI-4458). The project licence is GPL-3.0-only.

Not verified when this was written: that every `/api/v3` call arr-sync makes behaves the same on Sonarr v5; Radarr's current versions; where the GUI's HTTP routes best live in the crate layout.

## 4. Target design

### 4.1 Two run modes

| Mode | For whom | What runs | Sync |
|---|---|---|---|
| **Streaming** (default) | New users, or users happy to stream everything nzbvfs manages | nzbvfs + one Sonarr/Radarr | off |
| **Existing library** | Users with a disk library they keep | nzbvfs + the user's existing arr (untouched) + a second "nzb" arr | on |

Streaming mode has no disk fallback. A release that cannot be streamed is reported failed and Sonarr grabs another. If none works, the episode stays missing, as with any download client.

In existing-library mode the user's current arr and files are not changed until they move up the sync ladder (4.3).

### 4.2 Sync inside the app

The Python sidecar is ported to Rust and runs as a task inside nzbvfs.

- **Arr client.** One client on `/api/v3`, behind a small trait so an `/api/v5` backend can be added when upstream retires v3. Radarr uses the same layer.
- **Version detection.** On start the client reads each instance's system status, logs the version, exposes it to the GUI, and refuses anything older than v4. A pair may be mixed (for example disk on v4, nzb on v5).
- **Ownership.** Per-episode ownership as today: an episode is monitored on exactly one instance. Series on both instances are never deleted.
- **Swaps.** The three flows keep their current rules and guards:
  1. swap an unplayable episode to disk (re-grab, 48-hour wait, then disk);
  2. fail-back for an episode Usenet cannot complete;
  3. move a disk episode to Usenet after the probe gates (three healthy audits over 21 days, quality equal or better, recycle bin required).
- **State.** Swap state moves from the sidecar's own sqlite file into the nzbvfs catalogue database, with each step recorded before the next runs.
- **Health input.** The sidecar reads `/api/health/members` over HTTP. In the app this becomes a direct call, keeping the fail-closed rule: no clear health answer, no swap.

### 4.3 The sync flag

- A master switch, **default off**.
- **Off means absent:** no sync task, no connection to any arr, no arr URLs or keys required, no sync tables written, and no sync pages in the GUI.
- The existing gates stay underneath, as a ladder:

  | Step | Setting | Effect |
  |---|---|---|
  | 0 | sync off | plain one-instance product |
  | 1 | sync on, dry-run | reads both instances, logs what it would do |
  | 2 | apply | writes to the nzb instance only |
  | 3 | allow disk writes | may change the disk instance |
  | 4 | swap to disk / swap to Usenet | each enabled separately |

- **Turning it off mid-flight** stops every swap at its recorded step and leaves both instances as they are. Turning it back on resumes.

### 4.4 Sonarr v4 and v5

- All calls go through `/api/v3`.
- The test suite runs the same cases against recorded payloads from both versions (`sonarr_v4/` exists; `sonarr_v5/` is recorded from the operator's instance, GET requests only).
- Write calls (monitor, add series, mark failed, delete file, search) are tested against throwaway v4 and v5 instances before writes are enabled anywhere real.
- A scheduled CI job runs the read cases against the newest v5 pre-release, because v5 can still change.

### 4.5 GUI

A web UI embedded in the nzbvfs binary; no extra container. See [`gui-2026-11-24.md`](gui-2026-11-24.md) for the decided design.

### 4.6 Works out of the box

- One compose file. The second arr instances are an optional profile, already wired to nzbvfs as their download client.
- The stack comes up fully working from an env file alone; the wizard is optional.
- At setup, quality profiles, indexers and naming can be copied from the existing arr to the nzb arr, so the user gives one URL and API key per existing arr.
- Direct provider mode is the product default and production; nntp-proxy is retired (WI-4522, WI-4871).

### 4.7 Open-source readiness

Before the repository goes public: every dependency must be buildable from public source under a GPL-compatible licence (zipfast and par-rs are the two known problems; the operator is asking their maintainer for approval), secrets and estate hostnames must be out of the tree and its history, and the README must describe the two modes.

## 5. Error cases

1. An arr is unreachable or returns an error: the sync cycle stops, records the error on the swap, and retries next cycle. No partial step is repeated blindly; each step checks the arr first.
2. An arr reports a version older than v4, or no version: sync refuses to start and says so in the log and the GUI. The rest of nzbvfs runs.
3. Health data is missing or malformed: no swap acts (fail closed).
4. The flag is turned off during a swap: the swap stays at its recorded step.
5. The disk arr has no recycle bin: the disk delete is refused and counted.
6. A v3 response changes shape on a new v5 build: the client fails the call with a clear parse error instead of acting on partial data; the scheduled CI job is meant to catch this first.
7. Sync on, but only one instance configured: a configuration error at start, not a silent no-op.

## 6. Tests

| # | Test |
|---|---|
| T1 | Arr client against recorded v4 and v5 payloads: every read call parses. |
| T2 | Version detection: v4, v5, mixed pair, too old, missing. |
| T3 | Write gate: with disk writes off, no request reaches the disk instance. |
| T4 | Ownership planner: the Python suite's cases (`test_ownership.py`) ported one for one. |
| T5 | Flag off: no arr connection attempted, no sync tables touched, no sync routes served. |
| T6 | Flag turned off mid-swap, then on: the swap resumes at its recorded step with no repeated write. |
| T7 | Swap to disk and fail-back: the Python cases (`test_swap.py`, `test_fallback.py`) ported. |
| T8 | Disk-to-Usenet probe: gates and the cancel path (`test_probe.py`, `test_disk_gate.py`) ported. |
| T9 | Radarr ownership cases. |
| T10 | Status API: each endpoint's JSON shape, and that sync endpoints return 404 when the flag is off. |
| T11 | Dry-run parity: Rust sync and the Python sidecar produce the same planned actions against the estate for a week. |
| T12 | Live write test on throwaway v4 and v5 instances. |
| T13 | Compose smoke test: fresh start to a playable file with one Sonarr, without opening the GUI. |

## 7. Work items

Each item's files, dependencies and done-when list are in its Vogt item.

| Stream | Item | Ref | Depends on |
|---|---|---|---|
| Sync | S1 Arr client on /api/v3, v4/v5 detection, disk write gate | WI-4536 | none |
| Sync | S2 Record Sonarr v5 fixtures (GET only) | WI-4537 | S1 |
| Sync | S3 Ownership planner and sync task, dry-run only | WI-4538 | S1 |
| Sync | S4 Master flag, ladder settings, state in the catalogue | WI-4539 | S3 |
| Sync | S5 Swap to disk and fail-back | WI-4540 | S4 |
| Sync | S6 Disk-to-Usenet probe | WI-4541 | S5 |
| Sync | S7 Radarr ownership (issue #14) | WI-4542 | S4 |
| Sync | S8 Parity run, live write test, retire the sidecar | WI-4543 | S2, S6, S7 |
| GUI | G1 GUI design | WI-4544 | none |
| GUI | G2 Status API | WI-4545 | G1 |
| GUI | G2b Settings storage and Settings page | WI-4552 | G2 |
| GUI | G3 Status, Queue and history, Library pages | WI-4546 | G2 |
| GUI | G4 Setup wizard | WI-4547 | G3, G2b |
| GUI | G5 Sync page | WI-4548 | G3, S4 |
| Packaging | P1 Compose bundle and quick start | WI-4549 | none |
| Packaging | P2 Copy settings from the existing arr to the nzb arr | WI-4550 | S1 |
| Packaging | P3 Open-source readiness review | WI-4551 | none |

Workers and reviewers follow the project policy (Codex on DeepSeek, Opus low review; Opus review for S5, S6, G2b and P3, which touch data deletion, secrets or licensing).

## 8. Operator decisions

- **Q1. Private dependencies (zipfast, par-rs).** Pending: the operator is asking the maintainer for approval to use them. P3 records the outcome.
- **Q2. Mount for the shipped product.** Decided: FUSE (D10).
- **Q3. GUI technology.** Decided: server-rendered HTML with htmx.
- **Q4. Download forwarder to SABnzbd.** Parked. It only helps single-instance users and needs somewhere to serve the file, which D3 and D4 rule out.
- **Q5. Second arr instances in the compose file.** Decided: optional profile (D11).
