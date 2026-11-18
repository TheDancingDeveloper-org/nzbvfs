# arr-sync

Per-series ownership between the two Sonarr instances in the nzbvfs stack.
A series belongs to exactly one instance:

- only on `sonarr-disk` -> tagged `owner:disk`
- only on `sonarr-nzb` -> tagged `owner:nzb`
- on both -> a conflict: disk wins. The disk copy is tagged `owner:disk`;
  the nzb copy is unmonitored and deleted with `deleteFiles=false`.

One log line and one `conflicts_total` counter increment are emitted per
conflict per cycle.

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
