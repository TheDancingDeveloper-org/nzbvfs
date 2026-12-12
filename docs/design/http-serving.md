# Serving the library over HTTP/WebDAV for an rclone mount (WI-4500)

Status: design plus POC (`crates/nzbvfs-http`, behind `NZBVFS_HTTP_LISTEN`).
FUSE stays the default until the A/B in section 9 passes.

## 1. Decision and goals

Operator decision, 2026-11-22 (option A): Plex Media Server must keep reading
files from a filesystem, but nzbvfs stops owning that mount. nzbvfs serves the
catalogue over **HTTP with `Range` and read-only WebDAV (`PROPFIND`)**. The
Plex/arr host mounts it with **rclone** (`rclone mount :webdav:`), the zurg
model.

Goals:

- An all-in-one app that needs **no privileges**: no `/dev/fuse`, no
  `SYS_ADMIN`, no `rshared` propagation, no mount guard.
- Cross-platform: Linux, Windows (WinFsp), macOS.
- Latency absorbed by rclone's VFS chunked/parallel reads plus nzbvfs's
  buffer-driven read-ahead (WI-4497).
- Works out of the box: one documented mount line, no latency-sensitive tuning.

Not in scope: removing FUSE, replacing Plex Media Server, NFS/SMB/NBD.

## 2. Shape

```
Plex / arr host                         nzbvfs (AIO, unprivileged)
┌──────────────────────┐   HTTP/1.1    ┌─────────────────────────────────┐
│ rclone mount :webdav:│ ───────────▶  │ nzbvfs-http                     │
│  VFS cache, chunked  │  PROPFIND,    │   Library trait                 │
│  parallel reads      │  GET Range    │     └ CatalogLibrary            │
└──────────────────────┘               │         Catalog::stat/list_dir  │
        │ filesystem                   │         Engine::reopen_named    │
        ▼                              │         Member::read_at ─▶ NNTP │
      Plex                             └─────────────────────────────────┘
```

- New crate `crates/nzbvfs-http`. It depends on `nzbvfs-catalog` and
  `nzbvfs-engine` only. `nzbvfs-fuse` and `nzbvfs-engine` are unchanged.
- `Library`/`FileReader` are a small trait seam (`stat`, `list`, `open`,
  `read_at`). `CatalogLibrary<S>` is the real implementation and makes the same
  calls `nzbvfs-fuse` makes: `Catalog::stat`, `list_dir`, `member`;
  `Engine::reopen_named` (password from the NZB blob only when the release is
  not already open); `Member::read_at`. A missing article marks the title
  suspect for the auditor, as the FUSE read does. The seam lets the conformance
  tests run against a fake in-memory catalogue.
- `crates/nzbvfs/src/main.rs` starts the server when `NZBVFS_HTTP_LISTEN` is
  set (one isolated block before the FUSE mount). Unset, nothing changes.
  The POC runs *beside* FUSE; running HTTP without a `fuse` section (so no
  mount at all) is a follow-up, see section 10.
- The server is hand-rolled on `tokio::net` (as `nzbvfs-sab` is), so the
  dependency graph stays at the workspace pin. Unlike the SAB server it keeps
  connections alive: rclone issues many small requests per file.

## 3. The tree

The same tree FUSE shows: catalogue paths, rooted at `/` (`/complete/<cat>/
<release>/<file>`, `/library/...`). Only `ready` rows are files; ancestors and
explicit `mkdir` rows are collections. Names are percent-encoded in `href`s.
Request paths are percent-decoded, then normalised: `.` and empty components
are dropped, `..` and NUL are refused with `400`.

### 3.1 The ready tree (`/ready`, WI-5512)

With `NZBVFS_READY_URL` set, `crates/nzbvfs-ready` follows nzbvault's Ready
API (`/ready`, `/ready/changes` from the stored sequence) and publishes each
bound slot in the catalogue's own `ready_*` tables (schema v10; never the SAB
`members` rows). The server lists it under `/ready`, at Ether's paths, so a PMS
library keeps its paths across the cutover:

- `/ready/Movies/<Title> (<Year>)/<Title> (<Year>).<ext>`
- `/ready/TV/<Show>/Season NN/<Show> - SxxEyy.<ext>`

Names follow Ether's `libpath.Safe` and `readyExt`. Two titles that would
share a directory (compared without case) get ` [tmdb-<id>]` (or tvdb/imdb)
on the one bound second. Sizes
are the member's exact size from the layout, never nzbvault's estimate.

A rebind swaps the path in one transaction. A path that has a reader open, or
had one within `READY_REBIND_GRACE` (30 s, so rclone's next ranged request
counts as the same read), keeps serving the old member, with the old size in
`stat` and listings; once idle it serves the new binding. An unrecoverable NZB
is not published and is reported to `/ready/feedback` (reason `health`).
Obfuscated postings get their real file names from the PAR2 set before the
engine opens them.

Settings: `NZBVFS_READY_TOKEN_FILE` (read token, required),
`NZBVFS_READY_FEEDBACK_TOKEN_FILE` (verifier token; default the read token),
`NZBVFS_READY_INTERVAL_SECS` (30), `NZBVFS_READY_PAGE_LIMIT` (500),
`NZBVFS_READY_OPEN_CONCURRENCY` (2), `NZBVFS_READY_INTAKE_CONCURRENCY` (8),
`NZBVFS_READY_RETRY_SECS` (60), `NZBVFS_READY_TIMEOUT_SECS` (60).

### 3.2 Connection budget (WI-5520, ED-11)

With `NZBVFS_BUDGET_URL` set (atlas client only), nzbvfs shares each provider
account with the verifier through nzbvault's arbiter (nzbvault
`docs/connection-budget.md`, v1). Per server it reports its demand: urgent
and read-ahead requests in flight and queued, plus a keep-warm of 2 for 5 s
after a reader's last request, capped at the configured connections. Intake
and background work only asks for a trickle of 1 while nothing else does. It
sends `PUT /budget/demand` (TTL 10 s) at least every 2 s while active, and at
once when a request finds no socket granted. When it goes idle it sends one
report of zeros and then stops. It reads `GET /budget/allowance?holder=engine`
and keeps the sockets in use per server at or below the grant. A rising grant
admits waiters (urgent, then read-ahead, then intake, then background). A
falling grant admits nothing new and closes idle sockets. If nzbvault is
unreachable, answers an error (such as `422`) or answers a version other than
1, every server gets `NZBVFS_BUDGET_FLOOR` (default 8) so playback still
starts. Token: `NZBVFS_BUDGET_TOKEN_FILE`, else the ready feedback token,
else the ready read token. `NZBVFS_BUDGET_TIMEOUT_SECS` (2) is the timeout for
each request. Metrics: `nzbvfs_budget_demand`, `nzbvfs_budget_grant`,
`nzbvfs_budget_sockets{state="in_use"|"open"}`, `nzbvfs_budget_waiting`,
`nzbvfs_budget_source`, `nzbvfs_budget_reports_total`.

## 4. Wire behaviour

| Method | Behaviour |
| --- | --- |
| `OPTIONS` | `200`, `DAV: 1`, `Allow: OPTIONS, GET, HEAD, PROPFIND`. |
| `PROPFIND` | `Depth: 0` and `1` give `207` multistatus: `displayname`, `getlastmodified`, `resourcetype`, and for files `getcontentlength`, `getcontenttype`, `getetag`. The requested property set is ignored; the full live set is always returned. No `Depth` (infinity) is `403` with `propfind-finite-depth`. Unknown path `404`. |
| `GET` | `200` whole file, or `206` for **one** `bytes=` range (`a-b`, `a-`, `-n`). Several ranges, a bad syntax or another unit are ignored (whole file), which RFC 9110 allows. A start past the end, or `-0`, is `416` with `Content-Range: bytes */size`. |
| `HEAD` | The `GET` headers with no body and no engine read. |
| anything else | `405` with `Allow`. The server is read-only (but see section 8). |

- **Exact length.** `Content-Length` is the catalogue size (exact since
  WI-4499) and is sent before the body. A read that fails before the first byte
  is a clean `502` (permanent: article missing, bad layout) or `503` with
  `Retry-After` (timeout, repair running); the first chunk is read before the
  status line is written. A failure part-way closes the connection, so the
  client sees a short body rather than a wrong one.
- **Validators.** `ETag: "<size hex>-<mtime hex>"`, strong and stable: a file
  never changes in place, and a rename moves the row without changing either.
  `Last-Modified` is the stored mtime. `Accept-Ranges: bytes`. `If-None-Match`
  gives `304`; `If-Range` (ETag or date) keeps or drops the range.
- **Streaming.** Bodies are written in `NZBVFS_HTTP_CHUNK_KIB` steps (default
  1 MiB) and the next chunk is read from the engine while the current one is
  written to the socket, so the engine and the socket overlap.
- **Keep-alive** with a 60 s idle timeout and at most
  `NZBVFS_HTTP_MAX_CONNECTIONS` (256) connections.
- **No TLS, no HTTP/2.** Use the tailnet or a reverse proxy.

### Auth and exposure

- `NZBVFS_HTTP_TOKEN` set: every request, `OPTIONS` included, needs
  `Authorization: Bearer <token>` or HTTP Basic with the token as the
  password (any user name). Compared in constant time. `401` otherwise.
- **No peer-IP trust.** An address is not authentication: nothing is served
  because the client "looks like" the LAN, so a published port is never open
  by accident. With a token every request needs it, from loopback or
  anywhere else.
- Unset or empty, and `NZBVFS_HTTP_LISTEN` **not a loopback address**
  (`0.0.0.0`, a LAN IP, `[::]`): nzbvfs **refuses to start** with an error
  naming `NZBVFS_HTTP_LISTEN` and `NZBVFS_HTTP_TOKEN`.
- Unset or empty, and a loopback listener (`127.0.0.1`, `[::1]`): it serves
  without authentication and logs once that it is unauthenticated, loopback
  only. Any local process can read the catalogue, which is the point of that
  mode (a same-host rclone).
- In a container, bind `0.0.0.0` and set a token, e.g.
  `NZBVFS_HTTP_LISTEN=0.0.0.0:8081 NZBVFS_HTTP_TOKEN=<secret>`. rclone passes
  it with `--webdav-bearer-token` (as in section 6) or as basic auth
  (`--webdav-user x --webdav-pass "$(rclone obscure "$TOKEN")"`; the token is
  the password, any user name). The token is never logged. There is no TLS:
  use the tailnet or a reverse proxy off the host.

## 5. How a read reaches the engine

One ranged `GET` is one sequential read stream on one `Member`: the engine sees
a run of `read_at` calls at increasing offsets, which is the shape its
buffer-driven read-ahead (WI-4497) already follows for FUSE. rclone's parallel
chunk streams are several such runs on one file; the engine's read
priority/fairness between streams applies unchanged because the HTTP path adds
no queue of its own.

FUSE stops a release's prefetch when its last handle closes. A ranged HTTP
client opens and closes constantly, so `CatalogLibrary` waits 5 s after the
last reader of a release goes away before it calls `stop_prefetch`; a request
that arrives in the gap keeps the window.

The catalogue calls (`stat`, `list_dir`) run on blocking threads. Note that
`Catalog::stat` and `list_dir` rebuild the namespace per call; with a large
library a short rclone `--dir-cache-time` multiplies that cost, which is one
reason the shipped value is not tiny (section 6).

## 6. rclone defaults (the shipped mount line)

```sh
rclone mount :webdav: /mnt/nzbvfs \
  --webdav-url http://nzbvfs:8081 \
  --webdav-vendor other \
  --webdav-bearer-token "$NZBVFS_HTTP_TOKEN" \
  --read-only --allow-other \
  --vfs-cache-mode full \
  --vfs-cache-max-size 50G --vfs-cache-max-age 1h \
  --vfs-read-chunk-size 32M --vfs-read-chunk-size-limit off \
  --vfs-read-chunk-streams 4 \
  --vfs-read-ahead 256M \
  --buffer-size 32M \
  --dir-cache-time 30s --attr-timeout 30s \
  --no-modtime --no-checksum
```

Rationale (the values are by size, never by time, so they hold from 50 ms to
3 s article latency):

- `--vfs-cache-mode full`: reads land in a sparse local file, so seeks inside
  what was read are free and Plex's repeated head/tail probes of a title are
  served locally. `off`/`minimal` would reopen the HTTP stream on every seek,
  paying the article latency each time.
- `--vfs-read-chunk-size 32M` with `-limit off`: each `GET` is a 32 MiB range
  that doubles as rclone reads on. The server streams the range as it reads it,
  so a large range costs nothing in time-to-first-byte (the first byte waits
  only for the first 1 MiB chunk).
- `--vfs-read-chunk-streams 4` and `--vfs-read-ahead 256M`: four parallel
  ranges keep several streams in flight over a slow provider, and the 256 MiB
  window is sized to cover several seconds of a 2160p remux (up to ~100 Mbit/s)
  at the slowest latency. Needs rclone 1.67 or later.
- `--dir-cache-time 30s`: new releases appear within half a minute, and Plex
  scans do not re-list every directory (each listing costs a namespace rebuild,
  section 5). `--attr-timeout 30s` matches.
- `--no-modtime --no-checksum`: WebDAV `other` has no checksums; skip the
  extra work.

**Unverified.** These values come from rclone's documentation and the zurg
deployments, not from a run: rclone is not installable in the build pod, so the
conformance test that drives rclone skips there. Section 9's A/B is where they
are confirmed or changed; treat them as a starting point until then, and check
`--vfs-read-chunk-streams` against the installed rclone version.

### Containers

- **Sidecar (works today).** Run rclone in its own container with
  `--cap-add SYS_ADMIN --device /dev/fuse --security-opt apparmor:unconfined`
  and its mount published to the host with `:rshared` propagation
  (`-v /mnt/nzbvfs:/mnt/nzbvfs:rshared`); Plex and the arr containers bind the
  same host path (`:rslave`). The privileges move from nzbvfs to a small rclone
  container and are no longer part of the AIO app.
- **Docker volume plugin (no privileged container).** The managed
  `rclone/docker-volume-rclone` plugin does the mount on the host and gives
  containers a plain volume, so Plex needs no capability and no propagation.
  Pass the same options as plugin volume options (`type=webdav`,
  `webdav-url`, `vfs-cache-mode`, ...). Preferred where the plugin is allowed.

### Windows and macOS

- **Windows:** install WinFsp and rclone; mount to a drive letter, e.g.
  `rclone mount :webdav: X: --webdav-url ... --network-mode` plus the flags
  above. Run as a service with NSSM or the Task Scheduler.
- **macOS:** `rclone mount` needs macFUSE or FUSE-T. `rclone nfsmount` (1.65+)
  needs neither and is the lowest-friction option.
- **Linux without FUSE** (rootless, no `/dev/fuse`): `rclone nfsmount` as well.

## 7. Try the POC

```sh
NZBVFS_HTTP_LISTEN=0.0.0.0:8081 NZBVFS_HTTP_TOKEN=secret nzbvfs
curl -s -u x:secret -X PROPFIND -H 'Depth: 1' http://127.0.0.1:8081/complete/
curl -s -u x:secret -r 1000000-1000099 http://127.0.0.1:8081/complete/tv/Show/ep1.mkv | wc -c
```

Settings: `NZBVFS_HTTP_LISTEN`, `NZBVFS_HTTP_TOKEN`, `NZBVFS_HTTP_CHUNK_KIB`
(1024), `NZBVFS_HTTP_MAX_CONNECTIONS` (256).

Tests: `cargo nextest run -p nzbvfs-http` runs the conformance suite against a
fake catalogue (PROPFIND depth 0/1, byte-exact ranges, HEAD size equals bytes
read, 416, validators and conditionals, keep-alive, auth, concurrent readers),
a test that drives `CatalogLibrary` over the mock NNTP fixture, and, when
`rclone` is on `PATH`, `rclone lsjson` and `rclone cat --offset --count`
against the server.

## 8. Follow-up: SAB API, arr-sync and catalogue paths (item 4)

Not implemented in the POC; the decision to make is what Sonarr/Radarr see and
how import maps.

- **Paths.** Sonarr and Radarr see the *rclone mount path* on their host. The
  SAB side keeps reporting `/mnt/nzbvfs/complete/...` (`mount_path`), so the
  arr host mounts rclone at the same path, or uses Remote Path Mapping.
  Catalogue paths stay mount-relative.
- **Import.** Today Sonarr imports by renaming `complete/` into `library/`,
  which FUSE turns into a catalogue-only `rename`; no bytes move. On a read-only
  WebDAV mount that rename fails, Sonarr falls back to copying, and a 60 GB
  copy through the provider is the worst outcome.
- **Recommendation (Recommended): server-side write verbs, catalogue only.**
  Add `MOVE`, `MKCOL` and `DELETE` (and an in-memory `PUT`/`DELETE` for the
  `sonarr_write_test.txt` root-folder probe), mapped to the same
  `Catalog::rename`/`mkdir`/`unlink`/`rmdir` and scratch rules `nzbvfs-fuse`
  uses. rclone's VFS turns a rename into a WebDAV `MOVE`, so an import stays a
  metadata operation. `Allow` and the `405`s then change for those verbs only,
  behind the same token. The alternative, pointing Sonarr's completed-download
  handling straight at `library/` and disabling the move, avoids new verbs but
  changes the arr-sync flow and the SAB contract; not recommended.
- rclone's directory cache holds the old listing for `--dir-cache-time` after
  a change made elsewhere (a SAB completion); its own renames update it at once.

## 9. Follow-up: probe cache and the A/B (items 3 and 5)

- **Probe cache (WI-4498).** HTTP reads go through `Member::read_at` like FUSE
  reads, so whatever WI-4498 puts in the engine applies unchanged. If it lands
  in the FUSE layer instead, `CatalogReader::read_at` is the one place to hook
  the same cache for HTTP.
- **A/B, oversight-run.** The 12-reader harness against (a) FUSE and (b)
  rclone-mount-over-HTTP, on the same build, cold data and the same injected
  latency; plus a single-reader start time and seek-to-play on a 2160p file.
  Pass: rclone path at least FUSE on total throughput and on the slowest
  stream, start under 2 s. The shipped mount line (section 6) is the arm under
  test; any change to it is recorded with the run.

## 10. Known gaps and open questions

- No HTTP-only mode: the POC starts beside the FUSE mount, so the process still
  needs the `fuse` section. An `NZBVFS_FUSE=0` switch is the follow-up that
  delivers the no-privilege AIO goal.
- No metrics for the HTTP path (requests, bytes, 416s, aborted bodies).
- First-chunk gate: headers wait for the first 1 MiB. A smaller first chunk
  (64 to 256 KiB) would cut time-to-first-byte; measure in the A/B before
  adding a knob.
- `PROPFIND` ignores the requested property set. Clients that ask for
  properties we do not have get them silently omitted rather than a `404`
  propstat.
- Multi-range requests are served as the whole file.
