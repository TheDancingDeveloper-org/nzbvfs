# nzbvfs container image

`deploy/Dockerfile` builds the `nzbvfs` binary on `rust:1.100.0-bookworm` and
ships it on `debian:bookworm-slim` with `fuse3`. `.github/workflows/image.yml`
publishes `ghcr.io/thedancingdeveloper-org/nzbvfs` as `:main` and
`:sha-<commit>` from pushes to `main`; the job is not a required check.

## Environment

The binary reads one JSON config file. The entrypoint builds it from the
environment, writes it to `$NZBVFS_CONFIG` with mode 0600, and then execs
`/usr/local/bin/nzbvfs`.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `NZBVFS_USENET_SERVERS` | yes | — | JSON array of `{host, port, username, password, ssl?, connections?, priority?}` |
| `NZBVFS_COMPLETE_DIR` | yes | — | download directory inside the mount |
| `NZBVFS_MOUNT` | no | `/mnt/nzbvfs` | FUSE mount point |
| `NZBVFS_CACHE_DIR` | no | `/var/cache/nzbvfs` | decoded-segment cache directory |
| `NZBVFS_CACHE_BYTES` | no | `268435456` | cache budget in bytes |
| `NZBVFS_UID` / `NZBVFS_GID` | no | `1000` | uid/gid the mount reports |
| `NZBVFS_CONFIG` | no | `/run/nzbvfs/config.json` | where the config is written |
| `NZBVFS_CATALOGUE` | no | `/var/lib/nzbvfs/catalogue.sqlite` | SQLite catalogue |
| `NZBVFS_API_KEY` | no | — | enables the SAB API; read by the binary, never written to the config |
| `NZBVFS_LISTEN` | no | `0.0.0.0:8080` | SAB API listen address |
| `NZBVFS_PREFETCH_MAX_WINDOW_MIB` | no | `16` | cap on one stream's readahead window, in MiB (was 64) |
| `NZBVFS_ATTR_TTL_SECS` | no | `300` | kernel cache lifetime of catalogue file attributes and entries |
| `NZBVFS_DIR_TTL_SECS` | no | `1` | kernel cache lifetime of directories; a new release is visible within this |
| `NZBVFS_FUSE_THREADS` | no | `4` | threads serving `lookup`/`getattr`/`readdir`/`open`; `1` = session thread only |
| `NZBVFS_READAHEAD_KIB` | no | `4096` | kernel readahead requested at mount and written to the mount's `read_ahead_kb` |

`NZBVFS_USENET_SERVERS` must be a JSON array whose entries carry `host`,
`port`, `username` and `password`; anything else is refused at startup. The
entrypoint never prints that value or the assembled file.

`/health` is served by the SAB API, so it only answers when
`NZBVFS_API_KEY` is set; the image's `HEALTHCHECK` polls it on port 8080 and
expects HTTP 200 once the mount is present.

## Running it

The compose stack supplies the two FUSE requirements; the image does not grant
them itself: `/dev/fuse` must be passed through (`--device /dev/fuse`) and the
container needs `CAP_SYS_ADMIN` (`--cap-add SYS_ADMIN`).

Build and run against a throwaway provider entry:

```sh
docker build -f deploy/Dockerfile -t nzbvfs:test .
docker run --rm \
  --device /dev/fuse --cap-add SYS_ADMIN \
  -e NZBVFS_USENET_SERVERS='[{"host":"news.example","port":563,"username":"u","password":"p","ssl":true}]' \
  -e NZBVFS_COMPLETE_DIR=/complete \
  -e NZBVFS_API_KEY="$SAB_API_KEY" \
  -v "$PWD/complete:/complete" \
  -v nzbvfs-cache:/var/cache/nzbvfs \
  -v nzbvfs-state:/var/lib/nzbvfs \
  -p 8080:8080 \
  nzbvfs:test
```

To test a hand-written config instead of the environment contract, bypass the
entrypoint and mount the file read-only. The file may contain a password, so
keep it out of the repository:

```sh
docker run --rm \
  --device /dev/fuse --cap-add SYS_ADMIN \
  --entrypoint /usr/local/bin/nzbvfs \
  -e NZBVFS_API_KEY="$SAB_API_KEY" \
  -v "$PWD/test-config.json:/run/nzbvfs/config.json:ro" \
  nzbvfs:test
```

## Compose stack

`deploy/compose/` holds the reference compose file (streaming mode by default,
the nzb arr instances under the `nzb-arr` profile), `.env.example`, and the
T13 smoke script. See the README quick start.
