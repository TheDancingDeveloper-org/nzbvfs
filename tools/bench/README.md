# nzbvfs-bench

A simulated-player benchmark for the nzbvfs FUSE mount. It plays N streams, one
per file, the way a media player would: a startup burst, then a buffer topped up
at the file's bitrate, with optional seeks. A stream passes when it never runs
out of buffer. The design is WI-4429 (sections 3.2, 3.7, 3.8, 3.10).

B1 is the core player, the runner, the report and the CI tests. B2 adds release
discovery with a catalogue cache, the bitrate from ffprobe (or a fixed flag), the
seeded cold-offset ledger, and the `/health` pre-flight with `/metrics` scraped
before, during and after the run. The design is WI-4429 (sections 3.3 to 3.5).

## Usage

```sh
# Pick 12 releases from the mount (discovery), plan first, then run.
python -m nzbvfs_bench plan --mount /mnt/nzbvfs --out /out --duration 300
python -m nzbvfs_bench run  --mount /mnt/nzbvfs --out /out --duration 300

# Or name the files yourself (one stream each; discovery is skipped).
python -m nzbvfs_bench run --files /mnt/nzbvfs/library/a.mkv /mnt/nzbvfs/library/b.mkv \
  --bitrate-mbps 20 --duration 300 --out /out

python -m nzbvfs_bench list --mount /mnt/nzbvfs --out /out   # the catalogue
```

Three commands: `run` plays the streams and writes a report; `plan` prints what a
run would read and writes nothing; `list` prints the release catalogue.

One stream starts per file, `--stagger` seconds after the previous one. Each
option also reads a `NZBVFS_BENCH_*` environment variable (for example
`NZBVFS_BENCH_DURATION`, `NZBVFS_BENCH_OUT`, `NZBVFS_BENCH_MOUNT`, `NZBVFS_BENCH_API`);
the flag wins.

| Option | Default | Meaning |
|---|---|---|
| `--files PATH...` | (discovery) | Play these files, one stream each, instead of discovering |
| `--streams` | 12 | Releases to pick by discovery; fewer than this exits 2 |
| `--seed` | 0 | Seeds the release order, the ledger offsets and the seek targets |
| `--refresh` | off | Walk the mount again instead of using `catalogue.json` |
| `--bitrate-mbps` | 20 | Fixed content bitrate, Mbit/s (used when ffprobe cannot say) |
| `--bitrate-scale` | 1.0 | Multiplier on the bitrate, to measure headroom |
| `--bitrate-source` | auto | `auto`: ffprobe, else the flag; `flag`: never probe |
| `--duration` | 300 | Seconds each stream plays |
| `--chunk` | 1MiB | Read size; at most 16MiB |
| `--buffer-ahead` | 30s | Buffer kept ahead of playback |
| `--startup` | 4s | Startup burst |
| `--resume` | 2s | Buffer needed to resume after a stall |
| `--seek` | none | `none`, `scrub` (2 or 3 seeded jumps), `back` (30 s back, once) or `back-random` (cold rewind, below) |
| `--stagger` | 1s | Delay between stream starts |
| `--api` | `$NZBVFS_BENCH_API`, else off | The nzbvfs API (e.g. `http://<host>:<port>`) for `/health` and `/metrics`; `""` turns it off |
| `--metrics-interval` | 10s | How often `/metrics` is scraped during the run |
| `--out` | nzbvfs-bench-out | Output directory; must not be under `--mount` |
| `--mount` | /mnt/nzbvfs | The mount under test |
| `--roots` | `$NZBVFS_BENCH_ROOTS`, else auto | Comma-separated directories under `--mount` to walk (`list`, `plan`, `run`); see Discovery |

## The sequential-unpaced pattern (WI-4485)

The paced player reads at the content bitrate, so it cannot show a read path that
is slow per block. `--pattern sequential-unpaced` is the dd-like case: one file, one
range read back to back in `--chunk` blocks, with no pacing, then `--seeks` random
seeks timed to their first 64 KiB.

```sh
python -m nzbvfs_bench run --pattern sequential-unpaced --files /mnt/nzbvfs/library/x.mkv \
  --chunk 1MiB --span 8MiB --offset 3000MiB --seeks 20 --out /out
```

| Option | Default | Meaning |
|---|---|---|
| `--chunk` | 1MiB | Block size for the sequential reads: 128 KiB to 1 MiB |
| `--span` | 8MiB | Bytes read back to back, stopping at end of file |
| `--offset` | seeded | Where the read starts, block-aligned; default is a seeded offset from `--seed` |
| `--seeks` | 20 | Random seeks timed after the pass (seeded from `--seed`) |

It takes exactly one `--files` path. It does not reserve ledger ranges or probe
ffprobe, so choose an offset nothing has read since the cache was cold, or the
numbers are warm. The report is `sequential-<UTC stamp>.json` in `--out`, with MB/s,
read p50/p95 and seek TTFB p50/p95. The default `--pattern paced` is unchanged.

## Discovery and the catalogue (§3.3)

Discovery walks `library/` and `complete/` under the mount for `.mkv`, `.mp4`,
`.m4v` and `.avi` files of at least 200 MB, skipping names containing `sample` (and
`sample` directories). Under `library/` each episode file is its own release, so a
season folder with 15 episodes gives 15 candidates (WI-4446). Under `complete/` each
release directory keeps only its largest file. The walk
is cached in `<out>/catalogue.json` for that mount; a cached catalogue is trusted
until `--refresh`, so a release imported since then is found only after a refresh.
An empty walk is not cached. The order is a seeded hash of each path, so the same
seed picks the same releases. Fewer releases than `--streams` exits 2.

When neither `library/` nor `complete/` exists, discovery walks `Movies/` and `TV/`
instead, each qualifying file its own release, as under `library/` (WI-5164). This
covers a non-nzbvfs mount such as a read-only `rclone mount :webdav:`. `--roots`
(or `NZBVFS_BENCH_ROOTS`) names the directories to walk explicitly; each is treated
like `library/` except `complete`, which keeps its per-directory rule. The catalogue
cache is keyed on the mount and the roots.

```sh
# rclone/WebDAV mount with Movies/ and TV/; no nzbvfs API to scrape
python -m nzbvfs_bench list --mount /mnt/4tnvme/nzbvfs/ether --out /out
python -m nzbvfs_bench run  --mount /mnt/4tnvme/nzbvfs/ether --out /out --api "" \
    --roots Movies,TV --duration 300
```

## Bitrate (§3.3)

In `auto` mode each file is probed with `ffprobe -show_entries format=bit_rate`,
with a 60 s timeout. The probe reads the file's head and tail, so the ledger keeps
cold reads out of those parts. A probe that fails, times out or prints no bit rate
falls back to `--bitrate-mbps` for that file. `--bitrate-scale` multiplies either
source. Each stream reports `bitrate_source` (`ffprobe` or `flag`); the config
reports the mode.

## The cold-offset ledger (§3.4)

Each stream reserves a window before it reads: duration x bitrate x 1.1, plus
64 MiB of prefetch overshoot, capped at the allowed span. Offsets are drawn from the
2 % to 98 % part of a file, with seeded choice, and never overlap an earlier
reservation. `<out>/ledger.json` is written before the first read, so a run that dies
mid-way still leaves its ranges reserved. The ledger is shared by runs in the same
`--out`. A run holds an exclusive `flock` on `<out>/ledger.lock`; a second run exits 2.
The harness never wipes the cache. A file whose reservations are full falls to the
next release. An explicit `--files` entry with no room exits 2.

`plan` prints each stream's bitrate, source, start offset, window and room left,
then the total reserved window in GB as an estimate.

`ledger show|backup|prune|reset --out <dir>` inspects and resets the ledger. Every
change backs `ledger.json` up first to `ledger.json.bak-<UTC stamp>`, and a write
refuses while a run holds the lock. `reset --file PATH` forgets one file only. The
full procedure is in [`docs/bench.md`](../../docs/bench.md).

## /health and /metrics (§3.5)

Before the run, `/health` must answer `status: ok`, `mount.mounted: true` and
`pool.state: configured`; otherwise the run exits 2. If the API is unreachable, that
is a warning and the run goes on. `/metrics` is read before the streams start, every
`--metrics-interval`, and after they stop. The report records:

- `health`: `before`, `after` and `warnings`.
- `metrics`: `level`, `before`, `after`, `delta` (the change in every
  `_total` counter), `timeline`, `cache_hit_ratio` (warning over 10 %),
  `amplification` (fetched bytes over the streams' bytes) and `warnings`.

`level` is `sab+repair` on today's API (SAB and repair counters only), or
`fetch+cache` once #35 adds fetch and cache counters, or `none` if neither is seen.
Without cache counters, a stream whose first byte is under 50 ms is flagged
`suspect_warm`. The fetch and cache counter names the scrape reads are not verified
against #35, which is still open; they are set in one place in `metrics.py`.

## Output

Each run writes `<out>/runs/<run-id>/`:

- `report.json`: report v1 (`schema`, `schema_version`, `run`, `config`,
  `environment`, `aggregate`, `streams`, plus `discovery`, `health` and `metrics`,
  which are null when discovery or the scrape did not run).
- `streams.jsonl`: a snapshot of every stream, written every 10 s and at the end.

The run also prints the summary table, then the report between
`----- BEGIN NZBVFS-BENCH REPORT -----` and `----- END -----`, so the pod log
carries the full result.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Every stream passed: no underrun, no failed read sequence |
| 1 | At least one stream had an underrun, or failed (for example, startup never completed, or five reads failed in a row) |
| 2 | Bad configuration or an unreadable file, `--out` under the mount, too few releases, a `/health` refusal, a busy ledger, or a file with no cold range left |
| 3 | Aborted: the harness deadline, SIGTERM or SIGINT, or the mount was lost (ENOTCONN). The report is still written, marked partial |

The harness deadline is the stream duration plus 120 s.

## Model

- One thread per stream. Reads are blocking `os.pread` of `--chunk` bytes, one
  read in flight.
- `buffered = fetched - played`, in seconds of content. Playback advances only
  while the stream is playing.
- Startup: read until `--startup` is buffered. TTFB is the first read's latency.
- Steady: read while the buffer is under `--buffer-ahead`; otherwise sleep until
  it drains to that level.
- Underruns are exact. A stall begins at the start time of the read, plus the
  buffer that read started with (the moment the buffer runs out). It ends when a
  read brings the buffer back to `--resume`. The report records each stall (`at_s`, `duration_s`).
  Accounting holds exactly: `played_s + underrun_s` equals the time after startup.
- Errors: EAGAIN is retried once. EIO and other errnos count, and that chunk is
  skipped (its bytes never reach the buffer). Five failed reads in a row fail the
  stream. ENOTCONN aborts the run with exit code 3.
- Seeks are user actions. A seek discards the buffer and measures startup again;
  the seek latency is recorded.
- `--seek back-random` (WI-4444) is the cold rewind. Each stream's ledger window grows
  by a lead of 1800 s of content. Playback starts after the lead, and 2 or 3 seeded
  jumps land 120 s to 1800 s of content behind the origin, inside the lead that nothing
  has read, so the target is outside the cache. A jump never re-reads a chunk. The
  report gives each seek `latency_s` (seek until playback resumes), `distance_s`, and
  `underruns_after` / `underrun_s_after` (stalls up to the next seek).
- Reads wrap to a random unread chunk at end of file.

## Safety

- Files are opened `O_RDONLY`. The mount may be read; nothing is written to it.
- `--out` may not equal or sit under `--mount`.
- Every run has a wall-clock deadline (duration plus 120 s).
- Chunks are capped at 16 MiB, because nzbvfs refuses larger FUSE requests.

## Not yet built

- `--direct` (O_DIRECT). Plex reads buffered, and the default is buffered.
- The container image and the k3s Job (B3).
- The fetch and cache counters on `/metrics`: they are #35, still open.

## Tests

```sh
ruff check tools/bench
ruff format --check tools/bench
pytest tools/bench
```

The player tests run on a virtual clock. Their assertions are about outcomes
(underrun times, errno counts, seek targets), not timing. The real-time tests
(T6) use 12 sparse files, read through a paced reader. They wait on events set
by the code under test, never on fixed sleeps.

B2 tests: `test_discover.py` (T8 discovery, the catalogue and seed order; T9 the
ffprobe seam, its fallback and the scale), `test_ledger.py` (T10 offsets, the head
and tail, falling over, write-before-read, the lock), `test_metrics.py` (T11 the
`/health` gate, both counter formats, degrading, deltas, the hit ratio, a scraped
run), and `test_cli_b2.py` (exit 2 on a `/health` refusal, a warning on an
unreachable API, `plan` writes nothing). ffprobe and the API are fakes, and the HTTP
used is a local `http.server`.

The library has no third-party dependencies. It requires Python 3.12 or later.
