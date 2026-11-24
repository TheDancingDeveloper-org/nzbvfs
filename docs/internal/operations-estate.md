# Operations: estate-specific material

Internal. Hostnames, LAN addresses, host paths, Komodo and Infisical details moved out of
`docs/operations.md` and `docs/current/operations.md` for the open-source export (WI-4554).

## From docs/operations.md

## The layout rule

Three paths name the same FUSE mount, and nothing else may sit between them:

| Where | Path |
| --- | --- |
| Node B host (compose bind source, Plex bind source) | `/mnt/4tnvme/nzbvfs/mnt` |
| inside `nzbvfs` and `sonarr-nzb` | `/mnt/nzbvfs` |
| Plex, `sonarrv4` (the disk instance) | `/mnt/nzbvfs` |

`cache/` and `state/` sit *beside* `mnt/`, not inside it
(`/mnt/4tnvme/nzbvfs/{mnt,cache,state}`): mounting the FUSE filesystem over the
parent would hide `catalogue.sqlite` and make the mount recursive. Import is
then a rename inside one filesystem, so Sonarr never copies a release and Plex
never waits for one.

Anything that breaks that — a second root, a hardlink import, a bind mount of a
subdirectory under a different parent — turns every import back into a full
copy. Keep the three paths on one mount.

## Start order

1. The nzbvfs stack (`personal/nzbvfs` in the ops repo) comes up first: it
   creates the FUSE mount at `/mnt/4tnvme/nzbvfs/mnt` and serves the SAB API on
   `192.168.1.75:8085`.
2. `sonarr-nzb` (`apps/personal-arr/sonarr-nzb.yaml`) comes second. It mounts
   the catalogue with `mountPropagation: HostToContainer`, so it must be
   scheduled after the mount exists; it retries a missing path on its own.
3. Plex needs one restart after the mount appears, because its bind of
   `/mnt/4tnvme/nzbvfs/mnt` was created before the submount existed.

### Deploying

Recreating the `nzbvfs` container drops its FUSE session but leaves the host
mountpoint registered, and the *new* container could not bind
`stat /mnt/4tnvme/nzbvfs/mnt: transport endpoint is not connected`. A one-shot
mount-guard in the stack (ops #726, issue #36) now lazily unmounts the mount
point only on that error and leaves a healthy mount alone, so a deploy is one
step. The manual clear is the fallback, as uid 1000 on Node B:

```sh
ssh winrarhost 'fusermount3 -uz /mnt/4tnvme/nzbvfs/mnt'
```

After the container is healthy, check that `sonarr-nzb` and Plex can still list
the mount. A pod that held the dead connection reports `Socket not connected` on
every path until it is restarted (issue #53 tracks making that unnecessary).
See `docs/current/operations.md` for the current procedure.

The stack must not point at a host path that is some other filesystem (an
rclone or network mount). The container mounts FUSE on that path, and docker
will refuse the bind or, worse, hide the other tree.

## Verification

```sh
# the mount is the nzbvfs FUSE filesystem, not a stale one
ssh winrarhost 'mount | grep /mnt/4tnvme/nzbvfs/mnt'

# real free space, not zeros
ssh winrarhost 'df -h /mnt/4tnvme/nzbvfs/mnt'

# the API answers
curl -s http://192.168.1.75:8085/health
curl -s 'http://192.168.1.75:8085/api?mode=version&output=json'

# the catalogue is visible from the Sonarr side
kubectl -n personal-arr exec deploy/sonarr-nzb -- ls /mnt/nzbvfs/complete/tv

# Sonarr agrees the root folder is usable and has space
kubectl -n personal-arr exec deploy/sonarr-nzb -- \
  curl -s -H "X-Api-Key: $KEY" http://127.0.0.1:8989/api/v3/rootfolder

# Plex sees the same tree, as its own uid
docker exec -u abc plex ls /mnt/nzbvfs
```

`/metrics` is served on the SAB API listener and reports Prometheus text:
SAB request counters, the repair counters (see the N11 section of the design
for what each one means), and the article-fetch, cache and readahead counters
below. All counters are per process and reset on restart.

| Metric | Type | Meaning |
|---|---|---|
| `nzbvfs_articles_requested_total{client}` | counter | Article fetches requested from the providers |
| `nzbvfs_articles_fetched_total{client}` | counter | Fetches that returned decoded bytes |
| `nzbvfs_articles_failed_total{client}` | counter | Fetches that ended in an error |
| `nzbvfs_fetch_bytes_total{client}` | counter | Decoded article bytes fetched |
| `nzbvfs_fetch_latency_seconds{client}` | histogram | Time to fetch one article, across providers |
| `nzbvfs_fetches_in_flight{client}` | gauge | Article fetches running now |
| `nzbvfs_provider_fetches_total{provider,outcome}` | counter | Attempts per provider; `outcome` is `ok`, `missing` or `failed` |
| `nzbvfs_cache_hits_total` | counter | Segment reads served from the cache |
| `nzbvfs_cache_misses_total` | counter | Segment reads the cache could not serve |
| `nzbvfs_cache_evictions_total` | counter | Segments evicted to stay inside the budget |
| `nzbvfs_readahead_plans_total` | counter | Readahead windows planned |
| `nzbvfs_readahead_segments_consumed_total` | counter | Planned readahead segments taken up and fetched |
| `nzbvfs_prefetch_capacity` | gauge | Background readahead fetches allowed at once (`NZBVFS_PREFETCH_CONCURRENCY`) |
| `nzbvfs_prefetch_queued` | gauge | Planned readahead fetches waiting, across all streams |
| `nzbvfs_prefetch_in_flight` | gauge | Background readahead fetches running now |
| `nzbvfs_prefetch_streams_waiting` | gauge | Streams with readahead queued; permits go round-robin between them |
| `nzbvfs_prefetch_dropped_total` | counter | Planned readahead fetches dropped because their stream seeked away |

The article-fetch series carry `client="atlas"` or `client="a4f"`, the NNTP
client that served the fetch. `NZBVFS_NNTP_CLIENT=atlas|a4f` selects it
(default `atlas`); `a4f` is RustyGet's `a4f-nntp` client, for the A/B in
WI-4493. It reads the same `NZBVFS_USENET_SERVERS` (`connections` becomes
its per-server connection cap, `priority` its failover level). Atlas still
serves repair, RAR and zip either way.

The cache counters stay at zero when no cache is configured, and the
prefetch gauges do too, since readahead runs only with a cache.

`NZBVFS_PREFETCH_MAX_WINDOW_MIB` (code default 256; this page predates that) caps each stream's window.
`NZBVFS_PREFETCH_CONCURRENCY` (code default 192) is one budget shared by every
open stream. Each stream queues its own readahead and holds at most one
place in line for the next permit, so N streams each get about 1/N of the
budget and a stream reading alone gets all of it. `queued` divided by
`streams_waiting` is the average backlog per stream; a stream that seeks
drops its old backlog (`dropped_total`). FUSE reads themselves are served
concurrently, up to 64 at once, and do not use this budget.

## Rollback

1. Stop the stack. The container unmounts on SIGTERM; if it was killed, the
   next start clears the stale mount by itself.
2. Scale `sonarr-nzb` to zero so it stops holding config SQLite and the mount.
3. Restart Plex again so its view falls back to the plain directory.
4. Nothing under `/mnt/4tnvme/nzbvfs/mnt` is data of record: that path is
   the mount, empty once the filesystem is gone. The catalogue is
   `/mnt/4tnvme/nzbvfs/state/catalogue.sqlite` and the decoded cache is
   `/mnt/4tnvme/nzbvfs/cache`. Both survive a stack stop.

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| `mount path … is not a directory`, container restarts | a previous container was killed and left a stale FUSE mount | clear it on the host before deploying: `fusermount3 -uz /mnt/4tnvme/nzbvfs/mnt` as uid 1000. The binary clears it on start, but docker must be able to `stat` the path first |
| `stat /mnt/4tnvme/nzbvfs/mnt: permission denied` at start | another FUSE mount owned by a different uid occupies the path, or a previous attempt left a half-created tree owned by root | unmount it as its owner, then start the stack |
| `Compose Up` fails with `transport endpoint is not connected` | the mountpoint from the previous container is still registered and the mount-guard did not clear it | `fusermount3 -uz /mnt/4tnvme/nzbvfs/mnt`, then redeploy; see "Deploying" |
| a pod sees `Socket not connected` under `/mnt/nzbvfs` | the pod held the old FUSE session across a container recreate | `kubectl -n personal-arr rollout restart deploy/sonarr-nzb`, restart Plex |
| Sonarr: "No files found are eligible for import" | catalogue rows carry the host mount prefix, or the pod is on a dead session | check `ls /mnt/nzbvfs/complete/tv` from the pod; a prefixed catalogue is repaired at startup, a dead session by a restart |
| Sonarr "import failed", destination on a different device | the layout rule above is broken | point the root folder at the mount |
| Plex shows an empty `nzbvfs/` | Plex started before the mount | restart Plex |
| `arr-sync: SONARR_…_API_KEY is required` | the stack environment has no key for that Sonarr | copy the key from the instance's `config.xml` into the stack environment |

## Secrets

The stack environment is the only place credentials live: `NZBVFS_USENET_SERVERS`
(JSON array), `NZBVFS_API_KEY`, and the two Sonarr keys, all from Infisical
`apps/prod`. Nothing secret belongs in this repository or in the compose file.


## From docs/current/operations.md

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

## 7. Known operational gaps

- Issue #53: consumer mount propagation unconfirmed.
- Issue #54: a SAB job pending at restart is never resumed (stuck "Downloading
  0%"); the intake completeness check lengthens that window.
- Issue #44: a 16 GB orphan store at `/mnt/4tnvme/nzbvfs/cache/data/` is awaiting
  the operator's OK to delete.
- The catalogue holds every NZB blob and was 270 MB on 2026-11-23; the WAL is now
  bounded.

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
