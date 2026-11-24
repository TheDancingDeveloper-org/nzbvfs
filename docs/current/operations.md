# Operations (current state)

Written 2026-11-23. How changes reach production, how to roll back, how to
benchmark, what to watch, and how to check it is healthy. The environment
variables are in the repository `README.md`. This supersedes
`docs/handover/2026-11-23/operations-and-testing.md` and the stale parts of
`docs/operations.md` (noted below).

## 1. How a change lands

Product changes land through graft, not by hand-pushed branches.

1. A worker (a Vogt session, one work item each) lands on the graft line
   `backlog-1` with `g land` and stops.
2. When the backlog has no relevant work in flight, oversight cuts **one batch
   PR** (`graft-mirror pr-batch backlog-1 --base main --config
   /etc/graft/pr-batch/nzbvfs.toml`). One open batch at a time.
3. The batch is reviewed (Opus for engine, HTTP, auth or data-path changes;
   Sonnet at low effort otherwise). Every blocker goes back to its author; the
   batch is closed, fixed and re-cut.
4. `land-pr --method rebase` merges it once the required checks pass:
   `check`, `fuse`, `bench`, `arr-sync` (about 25 minutes).
5. CI builds the images (`.github/workflows/image.yml`, tags `main` and
   `sha-<full sha>`, about 20 minutes). Wait for them by pulling from the
   registry on Node B, not by polling the GitHub API (the rate limit is shared).

Documentation PRs such as this one are the exception and merge directly.

## 2. Deploy

The stack is `personal/nzbvfs` in the ops repo (Forgejo `indexarr/ops`); Komodo
deploys it on Node B.

- **Pins and environment** live in `personal/nzbvfs/docker-compose.yml`. A change
  is a PR on the ops repo; CI runs `ops-deploy-dry-run`. Merging redeploys the
  stack and the container restarts on the new pin.
- **The stale mount.** Recreating the container drops its FUSE session but
  leaves the host mount point registered, and the next container cannot bind it
  (`transport endpoint is not connected`). A one-shot **mount-guard** in the
  stack (ops #726) lazily unmounts the mount point only on ENOTCONN, and leaves
  a healthy mount alone. It cleared the stale mount unattended on every deploy
  since it was added, so a deploy is one step. The binary also clears its own
  stale mount at start (`clear_stale_mount`, `crates/nzbvfs-fuse/src/mount.rs`).
  Manual fallback, as uid 1000 on Node B:
  `ssh winrarhost 'fusermount3 -uz /mnt/4tnvme/nzbvfs/mnt'`.
- **Consumers.** Sonarr (k3s, `apps/personal-arr/sonarr-nzb.yaml`) and Plex must
  bind the *parent* directory `/mnt/4tnvme/nzbvfs` with mount propagation, so a
  new mount appears inside them. The handover reports this verified six times on
  11-22 and that Plex is not restarted by deploys. **This is not confirmed in this
  repository** (issue #53), and `docs/operations.md` still tells operators to
  restart `sonarr-nzb` and Plex after a deploy. Until #53 is closed, check from
  inside both after each deploy (section 5) and restart `sonarr-nzb` if it
  reports `Socket not connected`. Never restart Plex without an operator window.
- **After each deploy check:** the container is healthy; `ls` of the library
  works; the startup log shows the client, the concurrency and window
  (`article fetch client`, `prefetch concurrency`, `fetch priority on`); arr-sync
  still says `dry_run=True`; and one cold read is measured.

Production settings that differ from the code defaults: nzb-nntp client at
depth 1, fetch priority on, the window at 64 MiB, the 4 GiB cache, the auditor
on, and the proxy as the NNTP server.

## 3. Rollback

1. Revert the pin (and any env change) with a new ops PR; merging redeploys. It
   was used once, ops #763 (fair share v1).
2. If the whole stack must stop: stop it (the container unmounts on SIGTERM; a
   killed one leaves a stale mount the guard clears), scale `sonarr-nzb` to
   zero so it stops holding the mount, and restart Plex in an operator window so
   its view falls back to the plain directory.
3. Nothing under the mount is data of record. The catalogue is
   `/mnt/4tnvme/nzbvfs/state/catalogue.sqlite` and the decoded cache is
   `/mnt/4tnvme/nzbvfs/cache`; both survive a stack stop. A catalogue is
   forward-migrated on start, and a binary older than the schema (v6) refuses
   to open it, so a rollback across a schema change needs a catalogue backup.
4. `NZBVFS_FETCH_PRIORITY=0`, `NZBVFS_AUDIT=0` and arr-sync's dry-run are
   instant, env-only rollbacks of the newer behaviour.

## 4. Bench scripts

### The repository harness: `tools/bench`

A simulated player: N streams, each with a startup burst, a buffer topped up at
the file's bitrate, and optional seeks. A stream passes if it never runs dry.

```sh
python -m nzbvfs_bench plan --mount /mnt/nzbvfs --out /out --duration 300  # writes nothing
python -m nzbvfs_bench run  --mount /mnt/nzbvfs --out /out --duration 300
python -m nzbvfs_bench list --mount /mnt/nzbvfs --out /out                 # the catalogue
tools/bench/scripts/ramp.sh 2 4 8 12     # a ramp; one shared cold-offset ledger
```

Seek kinds are `none`, `scrub` (cold jumps, mostly forward) and `back` (about 30 s
rewind, served from cache). Exit codes: 0 pass, 1 an underrun or failed stream,
2 configuration or no cold range left, 3 aborted. Each stream reserves a window
of its file in `<out>/ledger.json` so later runs stay cold; when it runs dry use
`ledger show|backup|prune|reset`. Runbook: `docs/bench.md`. It runs as a Job
(fresh pod per run) on k3s and is unaffected by mount staleness.

### Oversight harnesses on Node B (not in the repository)

- `/mnt/4tnvme/nzbvfs-bench-ab12o.sh <client> <proxy|direct> <depth> <conns>`:
  the throughput A/B. Environment: `IMG` (image digest or local tag), `OFF`
  (start offset in MiB), `MIB` (MiB per reader), `FAIR` (`NZBVFS_FAIR_SHARE`).
  It starts a **throwaway nzbvfs container** per run with an empty cache, a
  catalogue copy, its own mount and the auditor off, runs 1 reader x 64 MiB and
  then 12 readers x `MIB` at `OFF + i x 37` MiB, and prints delivered MiB/s, the
  slowest stream, fetched MB/s, over-fetch and per-article time from `/metrics`
  deltas. Direct mode reads provider credentials from a 0600 file deleted after
  each run.
- `/mnt/4tnvme/nzbvfs-bench-paced.sh`: 12 bitrate-paced readers, each buffering
  2 s, for startup and stall.
- `/mnt/4tnvme/nzbvfs-bench-realistic.sh` and `.py`: the 12-viewer household
  bench (staggered starts, title switches, seeks, a 50-file pool, real bitrates,
  `--seed`).
- `/mnt/4tnvme/nzbvfs-bench-build.sh <tag>`: builds a local `nzbvfs-bench:<tag>`
  image from a source tarball with the production Dockerfile and a cargo cache,
  for a regression signal in minutes instead of about 45 of CI. The image is
  never pushed or deployed. It waits on the Appz4Fun read token becoming
  fetchable by sessions.

Rules: alternate old and new; fresh offsets inside the file; the same
connection cap for every variant; scheduling changes ship only if new is at
least as good as old on total *and* slowest stream.

## 5. Verifying

```sh
# the mount is the nzbvfs FUSE filesystem, not a stale one
ssh winrarhost 'mount | grep /mnt/4tnvme/nzbvfs/mnt'
ssh winrarhost 'df -h /mnt/4tnvme/nzbvfs/mnt'        # real numbers, not zeros

# the API answers
curl -s http://192.168.1.75:8085/health
curl -s 'http://192.168.1.75:8085/api?mode=version&output=json'

# consumers see the same tree (a dead mount says "Transport endpoint is not connected")
kubectl -n personal-arr exec deploy/sonarr-nzb -- ls /mnt/nzbvfs/complete/tv
docker exec -u abc plex ls /mnt/nzbvfs

# a catalogue and WAL that look sane
ls -l /mnt/4tnvme/nzbvfs/state/                       # catalogue.sqlite, -wal under about 64 MiB
```

Audit health for arr-sync:

```sh
curl -s -H "X-Api-Key: $KEY" 'http://192.168.1.75:8085/api/health/members?state=unplayable'
```

Reset a tripped audit breaker after looking at why:
`NZBVFS_CATALOGUE=/path/catalogue.sqlite nzbvfs --reset-audit-breaker`.

Two statements in `docs/operations.md` were out of date after WI-4507 and are
corrected there: the auditor no longer pauses while a stream is active (see
design.md section 7), and `NZBVFS_AUDIT_CONCURRENCY` defaults to 2, not 4.

## 6. Metrics

`/metrics` is served on the SAB API listener (Prometheus text). Counters reset on
restart. The families, by layer:

| Layer | Metrics |
| --- | --- |
| Fetch | `nzbvfs_fetch_latency_seconds`, `nzbvfs_fetches_in_flight`, `nzbvfs_provider_fetches_total{provider,outcome}`, `nzbvfs_nntp_pipeline_depth` |
| Priority wrapper | `nzbvfs_fetch_queue_wait_seconds` (by class), `nzbvfs_fetch_priority_promotions_total`, `nzbvfs_fetch_priority_cancellations_total` |
| Read path | `nzbvfs_open_to_first_byte_seconds` (and the open-to-startup-set histogram from WI-4504), `nzbvfs_read_wait_seconds`, `nzbvfs_read_phase_seconds` |
| Streams | `nzbvfs_stream_in_flight`, `nzbvfs_stream_cap`, `nzbvfs_stream_share`, `nzbvfs_stream_delivered_bytes_per_second`, `nzbvfs_prefetch_wasted_by_cause_bytes_total{cause}`, `nzbvfs_scaling_bytes_total`, `nzbvfs_scaling_seconds_total` |
| Repair | `nzbvfs_repair_attempts_total`, `_succeeded_`, `_failed_`, `_blocks_`, `_bytes_`, `_budget_denied_`, `_deadline_exceeded_`, `_too_large_` (all `_total`) |
| SAB | `nzbvfs_sab_requests_total`, `nzbvfs_sab_opens_total`, `nzbvfs_sab_failures_total`, `nzbvfs_sab_bytes_served_total` |
| Auditor | `nzbvfs_audit_members{state}`, `nzbvfs_audit_members_audited`, `nzbvfs_audit_members_total`, `nzbvfs_audit_coverage`, `nzbvfs_audit_queue_length`, `nzbvfs_audit_checks_total{outcome}`, `nzbvfs_audit_tripped` |
| Catalogue | `nzbvfs_catalogue_wal_bytes` |

The cache and read-ahead counters (`nzbvfs_cache_*`, `nzbvfs_prefetch_*`,
`nzbvfs_readahead_*`, `nzbvfs_articles_*`) are documented in
`docs/operations.md`. arr-sync serves its own `/metrics` on
`ARR_SYNC_METRICS_PORT` (8089 in the image): swap outcomes, resolved episodes,
`arr_sync_disk_writes_skipped_total`, `arr_sync_swap_refused_total`.

Repair settings: `NZBVFS_REPAIR_MEMORY_MIB` (256) bounds a streamed repair's
memory and `NZBVFS_REPAIR_FETCH_WINDOW` (16) its concurrent fetches; see
design section 6. Background repairs are recorded in the catalogue's
`repair_jobs` table: `queued` jobs (including those deferred as `busy` or
`budget`) are re-driven on restart, `failed` ones carry a kind. To see them:
`SELECT nzo_id, state, failure, detail, attempts FROM repair_jobs WHERE state != 'repaired';`.
A sampled-clean release passes intake whatever its size; a damaged one that
the sample misses is caught by the full check, or at play time by the
bounded repair.

What to watch: `nzbvfs_audit_coverage` (should reach 1.0), `nzbvfs_audit_tripped`
(0), `nzbvfs_catalogue_wal_bytes` (bounded), `nzbvfs_repair_too_large_total`,
`nzbvfs_sab_failures_total` (failed intakes are expected for incomplete
releases), and queue wait for the urgent class (about one article time).

Prometheus scrapes nzbvfs, the proxy (per-backend first byte, pool size) and the
arrs; Loki holds logs from every layer (`layer`, `app`, `release` labels);
Grafana has generated per-layer dashboards in the Media folder and a journey
dashboard that follows one release through every layer. Useful log lines:
`nzbvfs: intake check ... verdict=`, `nzbvfs: audit verdict ... state=`,
`nzbvfs: audit unrecoverable`, `nzbvfs: audit backfill finished`.

## 7. Known operational gaps

- Issue #53: consumer mount propagation unconfirmed.
- Issue #54: a SAB job pending at restart is never resumed (stuck "Downloading
  0%"); the intake completeness check lengthens that window.
- Issue #44: a 16 GB orphan store at `/mnt/4tnvme/nzbvfs/cache/data/` is awaiting
  the operator's OK to delete.
- The catalogue holds every NZB blob and was 270 MB on 2026-11-23; the WAL is now
  bounded.
