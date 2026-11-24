# Handover — 2026-11-19 (evening session)

For the next session on nzbvfs. Read this first, then
`docs/state-and-plan-2026-11-19.md` (state, target, backlog) and issue #32.
This supersedes §4 and §4a of `handover-2026-11-19.md`; §6–§9 of that file
(landing, deploying, environment, traps) still apply except where noted here.

## 1. Where things stand

- **Deployed** on Node B: image
  `ghcr.io/thedancingdeveloper-org/nzbvfs@sha256:78d06f1febc0…` (`:wi32-ce7df1ab`,
  also `:main`), built by hand from graft `backlog-1` (image CI is broken, #33).
  Container healthy, mount `fuse.nzbvfs`, sonarr-nzb and Plex restarted after it.
- **Measured** (one stream, `dd` on Node B):

  | Read | Before today | Now |
  | --- | --- | --- |
  | Warm (cached) | 7 MB/s | 0.5–1.0 GB/s (0.7–2.0 GB/s `O_DIRECT`) |
  | Cold (Usenet) | 0.6 MB/s | 7.4–8.1 MB/s |
  | Stream needs | ~2.5 MB/s | |

- **Plex playback has not been retested** since the fixes. That is the first
  thing to do (backlog A1).
- **On graft `backlog-1`, not reviewed, not batched, not on `main`:**

  | Changeset | Change |
  | --- | --- |
  | `ce003884b8781` | Logging (`env_logger`, `NZBVFS_LOG`); slow-read warn (>5 s); fuser `abi-7-28`; cache index on WAL + `synchronous=NORMAL`; no fsync per segment; 16-segment hot set |
  | `ce7df1abc0f23` | Bounded readahead (4→64 MiB window, `NZBVFS_PREFETCH_CONCURRENCY` default 16) |
  | `c5673608f51e8` | `docs/state-and-plan-2026-11-19.md` |
  | (this land) | This handover; issue numbers filled into the plan |

  All code lands passed the full workspace tests (153 passed, 0 failed),
  clippy `-D warnings`, and fmt. New tests were shown to fail without their fix
  (`nzbvfs-cache/tests/hot.rs`, `volume::prefetch_tests`).

## 2. Decisions made today (operator)

- **Keep FUSE** as the mount; fix the engine. NFS and WebDAV + rclone were
  considered and rejected.
- **Keep streaming windows and the 4 GiB cache.** Whole-release download on
  stream start was considered and rejected.
- par-rs streaming repair is not planned (needs the whole release to flow).
- zipfast is worth evaluating for the archive layer (#45), not for speed.

## 3. The key finding

FUSE is only the mount; atlas does all downloading. Throughput is set by the
engine's request pattern: it asks atlas for one article per call
(`Pool::background_read`), and readahead now keeps only 16 in flight. Cold
throughput ≈ concurrency × per-article rate (16 × ~0.5 MB/s ≈ 8 MB/s). Atlas's
public `Pool` API has per-article reads and no batch call found, so the lever is
our concurrency and window size, against a pool of 45–100 connections.
~1.2 s per ~740 KB article is itself unexplained (backlog A5).

## 4. Next steps, in order

1. **A1** — operator plays S06 in Plex (seek too); read `docker logs nzbvfs`
   for `slow read` warnings.
2. **A2 (#39)** — ops PR: add `NZBVFS_LOG` and `NZBVFS_PREFETCH_CONCURRENCY` to
   `personal/nzbvfs/docker-compose.yml`. Not CODEOWNERS; merge yourself once
   green; the merge deploys.
3. **A3** — concurrency sweep 16/32/64 on never-read ranges; record in `perf.md`.
4. **A4 (#40), A5** — raw atlas benchmark; per-article timing.
5. **E1** — cut the batch PR for the lands above (`graft-mirror pr-batch`),
   Opus-low review, `land-pr`. Only once no more #32 work is in flight.

Then backlog B (throughput) and C (robustness, especially C1 #42 the
single-threaded session and C2 #43 `/health`).

## 5. Traps found today

- **Every deploy sticks at `Created`.** The old FUSE mount stays attached.
  After a Komodo deploy: `ssh winrarhost 'fusermount3 -uz /mnt/4tnvme/nzbvfs/mnt; docker start nzbvfs'`,
  wait for healthy, then restart sonarr-nzb (`ssh winrarhost1 'sudo -n k3s kubectl -n personal-arr rollout restart deploy/sonarr-nzb'`)
  and Plex (`ssh winrarhost 'docker restart plex'`). #36 automates the first part.
- **A hung mount freezes everything**, including `/health` (it stats the mount
  synchronously) and anything that touches the container in dockerd.
  **Never `docker cp` / `docker inspect` / `--pid=container:` against a hung
  nzbvfs**: it wedges dockerd's lock on that container. To recover: kill the
  host PID (`pgrep -x nzbvfs`, same uid), `fusermount3 -uz`, `docker start`.
  For a stack while hung: a sidecar with `--pid=host --cap-add SYS_PTRACE`
  and a binary taken from the image via `docker create` + `docker cp`, not
  from the running container.
- **Agent sessions can't deploy through Komodo** (brokered mode;
  `HOMELAB_KOMODO_API_KEY` not in the manifest, #46). Ask the operator to click
  Deploy on stack `nzbvfs`.
- **`graft-dev` tailnet address refuses 17888** (#46). Tunnel instead:
  `ssh -f -N -L 127.0.0.1:17888:10.43.44.113:17888 winrarhost1`, then
  `GRAFT_ENDPOINT=http://127.0.0.1:17888`. graft needs the Bash sandbox off.
- **Mint a graft token** with land scope (no nzbvfs token persists in a fresh
  home):
  `ssh winrarhost1 sudo -n k3s kubectl -n graft-dev exec -i deploy/graft-dev -c graft-server -- graft-server admin token mint --subject <who> --scope repo:nzbvfs:read --scope repo:nzbvfs:write --scope repo:nzbvfs:drafts --scope repo:nzbvfs:land:backlog-1 --ttl 604800 --kind human > <0600 file>`.
- **Session homes are wiped on engine restarts.** Keep clones and tokens under
  `~/Working/Active/` (it persists); this session used
  `~/Working/Active/.agent-tmp/nzbvfs/`. Commit to graft as soon as tests pass.
- **Build the image** on Node B (logged in to ghcr.io): tar the clone
  (excluding `target/`, `.graft/`) to `~/nzbvfs-build` on winrarhost, then
  `docker build -f deploy/Dockerfile -t ghcr.io/thedancingdeveloper-org/nzbvfs:<tag> -t …:main . && docker push …`.
- **The Vogt mirror of `nzbvfs` is stale**: it stops at #28 and shows issues
  closed today as open. Don't create native Vogt items (a write-back would
  duplicate GitHub issues); GitHub issues are the source of truth.
- `cargo test` here runs nextest through an alias; grep for `FAIL`, not only
  `test result`.
- The 4 GiB segment cache fills quickly (Plex analysis after a restart), so a
  range read earlier can be cold again later: measure on never-read ranges.

## 6. Housekeeping left

- Orphan `cache/data/` (16 GB) awaits operator OK to delete (#44).
- `~/nzbvfs-dbg` and `~/nzbvfs-build` on winrarhost are scratch; safe to remove.
- The superseded graft workspace drafts (`c527c0f596a6b` and earlier) were
  never landed; ignore them.
