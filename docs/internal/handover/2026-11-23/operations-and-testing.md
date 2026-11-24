# Operations and testing

> **Superseded where it overlaps by [`docs/current/`](../../current/).** Written 2026-11-23 as a maintainer handover; kept as history. Where this page and `docs/current/` disagree, `docs/current/` wins (production has moved on from the `63287433` pin described here).

## How changes land

1. Workers (Vogt sessions, one work item each) land on the graft line `backlog-1` with `g land`. They don't push git branches.
2. Oversight cuts a **batch PR** (`graft-mirror pr-batch backlog-1 --base main --config /etc/graft/pr-batch/nzbvfs.toml`).
   Only one batch is open at a time.
3. Every batch gets a review. Opus reviews engine, HTTP and data-path changes; Haiku reviews small test-only ones.
   - **Every blocker goes back to the author**, test-coverage blockers included. We close the batch, fix, and cut a new batch.
   - Merge with `land-pr --method rebase`, which waits for the required checks (`check`, `fuse`, `bench`, `arr-sync`; about 25 min).
4. CI builds the images (`image.yml`, tag `sha-<full sha>`, about 20 min). We wait for them by pulling from the registry on Node B, not by polling the GitHub API (the account's API rate limit is shared).

## How production changes

- **Pins and env** live in ops `personal/nzbvfs/docker-compose.yml`. Each change is a PR on Forgejo `indexarr/ops`; CI runs `ops-deploy-dry-run`.
- **Merging deploys:** Woodpecker and Komodo redeploy the stack, and the container restarts with the new pin.
- **After each deploy:**
  - the container is healthy;
  - `ls` of the library works;
  - the startup log shows the client, concurrency and window;
  - arr-sync still says `dry_run=True`;
  - one cold read is measured.
- **Rollback** is the previous pin in a new ops PR. It was used once, ops #763.
- **Plex is never restarted** by these deploys. Consumers bind the parent directory of the mount, so they survive nzbvfs restarts (verified six times on 11-22).

## The bench harness (the gate for scheduling changes)

`/mnt/4tnvme/nzbvfs-bench-ab12o.sh <client> <proxy|direct> <depth> <conns>` on Node B, with environment:
- `IMG` (image digest or local tag), `OFF` (start offset in MiB), `MIB` (MiB per reader), `FAIR` (`NZBVFS_FAIR_SHARE`).

How it works:
- **Instance:** a throwaway nzbvfs container per run, with an empty cache, a catalogue copy, its own mount and the auditor off. It's deleted afterwards.
- **Workload:** 1 reader × 64 MiB, then 12 readers × `MIB` on fixed files, at `OFF + i×37` MiB.
- **Output:** delivered MiB/s, the slowest stream, fetched MB/s, over-fetch, and per-article time, from `/metrics` deltas.
- **Direct mode** reads provider credentials from a 0600 file that's deleted after each run.

Rules we learned the hard way:
- **Alternate** old and new (old, new, new, old).
- **Never reuse offsets.** Providers cache recently fetched articles and return them about 4× faster.
- **Keep offsets inside the files.** A run past EOF reads nothing and looks impossibly fast.
- **Use the same connection cap for every variant.**
- **A scheduling change ships only if new ≥ old on both total and slowest stream.** Unit tests on the fake source are necessary but not sufficient.

## Local bench builds (being set up)

`/mnt/4tnvme/nzbvfs-bench-build.sh <tag>` builds `nzbvfs-bench:<tag>` from a source tarball on Node B:
- it uses the production Dockerfile plus persistent cargo caches;
- the Appz4Fun read token is a BuildKit secret only;
- the image is never pushed or deployed.

The aim is a regression signal in minutes rather than about 45 minutes of CI. It waits on the token being fetchable by sessions (ops #764 plus a copy into Infisical apps/prod).

## Observability

- **Prometheus:** nzbvfs `/metrics` (fetches, latency, cache, prefetch useful/wasted, per-stream stats), nntp-proxy (per-backend first byte, pool), exporters for the arrs and Plex.
- **Loki:** logs from Docker and k3s pods, with `layer`, `app` and `release` labels.
- **Grafana:** generated per-layer dashboards in the Media folder, plus a journey dashboard that follows one release through every layer.
