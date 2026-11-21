# arr-sync

Per-episode ownership between the two Sonarr instances in the nzbvfs stack.
A series may exist on both instances. An episode is monitored on exactly one
of them, and that instance owns it.

- A series on only one instance is tagged by where it lives: `owner:disk` on
  `sonarr-disk`, `owner:nzb` on `sonarr-nzb`. The owner tag says where new
  episodes start.
- A series on both instances is left alone: its tags are kept and it is never
  deleted.
- An episode monitored on both instances (and not a probe) is resolved. If the
  disk instance has a file, the nzb copy is unmonitored. Otherwise the disk copy
  is unmonitored. One log line (`episode-resolved`) and one
  `episodes_resolved_total` increment are emitted per episode.

Probes are nzb episode ids passed to `PairSyncer(probes=...)`; a probe is never
resolved. Nothing in this version fills that set. The swap work (WI-4453) will
read it from its state file.

One log line (`shared`) and one `shared_series_total` increment are emitted per
series on both instances per cycle.

`SonarrClient` also gains the episode calls the swap work needs (`list_episodes`,
`list_episode_files`, `set_episode_monitored`, `delete_episode_file`,
`add_series` unmonitored, `search_episodes`, `mark_grab_failed`). Planning uses
only the episode reads and `set_episode_monitored`.

## Safety

Dry-run is the default. A cycle in dry-run reads both instances and logs what
it would change, but performs no `POST`, `PUT` or `DELETE`. Writing requires
`--apply` (or `ARR_SYNC_DRY_RUN=false`).

Tests never call Sonarr. They run the real client against recorded Sonarr v4
API payloads in `tests/fixtures/sonarr_v4/`.

## Configuration

All configuration comes from the environment; there are no secrets in the
repository.

| Variable | Default | Meaning |
|---|---|---|
| `SONARR_DISK_URL` | required | Base URL, including any base path (e.g. `http://sonarr-disk:8989/sonarr`) |
| `SONARR_DISK_API_KEY` | required | Sonarr API key |
| `SONARR_NZB_URL` | required | Base URL of the nzb instance |
| `SONARR_NZB_API_KEY` | required | Sonarr API key |
| `ARR_SYNC_DRY_RUN` | `true` | `false` writes; `--apply` overrides |
| `ARR_SYNC_INTERVAL_SECONDS` | `60` | Seconds between cycles |
| `ARR_SYNC_TAG_DISK` | `owner:disk` | Owner tag for the disk instance |
| `ARR_SYNC_TAG_NZB` | `owner:nzb` | Owner tag for the nzb instance |
| `ARR_SYNC_METRICS_PORT` | `0` | Prometheus/health port; `0` disables the listener |
| `ARR_SYNC_HTTP_TIMEOUT_SECONDS` | `30` | Per-request timeout |
| `ARR_SYNC_LOG_LEVEL` | `INFO` | Python log level |
| `ARR_SYNC_ENABLE_RADARR` | `false` | Build the Radarr pair; ownership lands in N12 |
| `RADARR_DISK_URL` / `RADARR_DISK_API_KEY` | when enabled | Radarr disk instance |
| `RADARR_NZB_URL` / `RADARR_NZB_API_KEY` | when enabled | Radarr nzb instance |
| `ARR_SYNC_SWAP_TO_DISK` | `false` | Swap confirmed unplayable episodes from Usenet to disk (see below) |
| `NZBVFS_URL` / `NZBVFS_API_KEY` | when swaps are on | nzbvfs base URL and API key, for `GET /api/health/members` |
| `ARR_SYNC_STATE` | `arr-sync-state.sqlite` | sqlite file holding swaps in progress, locks and daily counts |
| `ARR_SYNC_MAX_SWAPS_PER_DAY` | `20` | Disk swaps started per UTC day |
| `ARR_SYNC_DISK_ROOT_FOLDER` | first root folder on sonarr-disk | Root folder for a series added to sonarr-disk |
| `ARR_SYNC_DISK_QUALITY_PROFILE_ID` | first quality profile on sonarr-disk | Profile for a series added to sonarr-disk |

## Swapping an unplayable episode to disk

Off by default. With `ARR_SYNC_SWAP_TO_DISK=true`, each cycle reads nzbvfs
health (`/api/health/members`). The read fails closed: a response without a
boolean `tripped` or without a `members` list is an error, and no swap acts.
If nzbvfs reports `tripped`, nothing acts that cycle.

For a confirmed `unplayable` title, the episode on sonarr-nzb moves through
these recorded steps:

1. **Re-grab.** The grab is marked failed in sonarr-nzb, so Sonarr blocklists
   the release and searches again.
2. **Wait up to 48 hours** for a new nzb file whose sample audit is `healthy`
   and was checked after the re-grab. A healthy replacement ends the swap with
   outcome `healed`, and nothing touches disk.
3. **Disk.** On expiry the series is added to sonarr-disk unmonitored if it is
   absent, the episode is monitored there, unmonitored in sonarr-nzb, and a
   search runs on disk. The nzb entry stays visible until the disk file is
   imported.
4. **Finish.** When the disk file is imported, the nzb file is deleted and the
   episode is locked for 30 days (outcome `swapped`).

Each step is written to the state file before the next one runs. A restart
resumes at the recorded step, and a step repeats safely: it checks Sonarr first
and does nothing it already did. A Sonarr or health error stops the rest of
the cycle and is recorded on the swap as `last_error`.

Dry-run (the default) reads everything and writes nothing: no Sonarr write, and
no state file is created.

Once a disk swap has started, the daily cap (`ARR_SYNC_MAX_SWAPS_PER_DAY`) is
checked; over the cap, the swap waits and is retried next cycle.

Not yet covered: moving a disk episode back to Usenet (WI-4453).

## Running

```bash
export SONARR_DISK_URL=http://sonarr-disk:8989
export SONARR_DISK_API_KEY="$(cat /run/secrets/sonarr_disk_key)"
export SONARR_NZB_URL=http://sonarr-nzb:8989
export SONARR_NZB_API_KEY="$(cat /run/secrets/sonarr_nzb_key)"

arr-sync --once              # dry-run, one cycle
arr-sync --once --apply      # write, one cycle
arr-sync                     # serve, dry-run until ARR_SYNC_DRY_RUN=false
```

`GET /metrics` (Prometheus text) and `GET /health` are served when
`ARR_SYNC_METRICS_PORT` is non-zero. The Docker image sets it to `8089`.

## Checks

From the repository root:

```bash
ruff check tools/arr-sync
ruff format --check tools/arr-sync
pytest tools/arr-sync
```

## Docker

```bash
docker build -t nzbvfs-arr-sync tools/arr-sync
docker run --rm -e SONARR_DISK_URL=... nzbvfs-arr-sync --once
```
