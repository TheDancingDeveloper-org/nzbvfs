# Operations (current state)

Written 2026-11-23. How changes reach production, how to roll back, how to
benchmark, what to watch, and how to check it is healthy. The environment
variables are in the repository `README.md`. This supersedes
`docs/internal/handover/2026-11-23/operations-and-testing.md` and the stale parts of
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
