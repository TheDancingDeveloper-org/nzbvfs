# Playback benchmark runbook (tools/bench)

The benchmark plays N simulated streams against the nzbvfs mount, the way a media player
would, and reports whether any stream ran out of buffer. The code and the flag reference
are in [`tools/bench/README.md`](../tools/bench/README.md). This page is the procedure:
how to run a ramp again, and what to do when the cold-offset ledger runs dry (WI-4446).

## Running it

From `tools/bench`, with the package installed or on `PYTHONPATH`:

```sh
python -m nzbvfs_bench plan --mount /mnt/nzbvfs --out /out --duration 300   # writes nothing
python -m nzbvfs_bench run  --mount /mnt/nzbvfs --out /out --duration 300
python -m nzbvfs_bench list --mount /mnt/nzbvfs --out /out                  # the catalogue
```

Exit codes: 0 every stream passed, 1 an underrun or a failed stream, 2 configuration
(bad value, `--out` under the mount, too few releases, a `/health` refusal, a busy
ledger, or no cold range left), 3 aborted (deadline, signal, or the mount was lost).

## Discovery

Discovery walks `library/` and `complete/` under the mount for video files of at least
200 MB, skipping names containing `sample`.

- `library/`: each episode file is its own release. A season folder with 15 episodes gives
  15 candidates. (Before WI-4446 the largest file per directory was kept, so such a folder
  collapsed to one or two releases and `run` failed with "found 1 releases … 4 are needed".)
- `complete/<category>/<release>/`: each release directory keeps only its largest file.

If you still see too few releases, check the mount and then `list --refresh`: a cached
catalogue is trusted until `--refresh`.

## The report's metrics level

The report's `metrics` block has a `level` field:

- `fetch+cache`: the #35 fetch and cache counters are on `/metrics`.
- `sab+repair`: only the SAB and repair counters (today's API).
- `none`: no counters seen, or no scrape. (`null` in the report means no scrape was
  configured at all, for example `--api ""`.)

Before WI-4446 the key was `metrics_level`, so a reader of `metrics.level` got null. If
`level` is `none` on a build that has the counters, check `--api` and that `/metrics`
answers 200.

## The cold-offset ledger

Each stream reserves a window of its file before it reads, and later runs in the same
`--out` never reserve the same bytes. The state is `<out>/ledger.json`. The harness never
wipes the cache, so the ledger is what keeps a run cold. Smaller or lower-bitrate files
use up their room in two or three runs, and then a run fails with:

```
no cold range left in the ledger for <path>; `ledger reset --out <out>` backs it up and starts again
```

or `only N of M releases have a cold range left in the ledger`.

### Commands

All four take `--out DIR` (default `$NZBVFS_BENCH_OUT`, else `nzbvfs-bench-out`). Run them
where the out directory is mounted, for example the bench pod's volume.

| Command | What it does |
|---|---|
| `python -m nzbvfs_bench ledger show --out DIR` | Counts of files, reserved windows and read ranges, with their bytes. Writes nothing. |
| `python -m nzbvfs_bench ledger backup --out DIR` | Copies `ledger.json` to `ledger.json.bak-<UTC stamp>` beside it. |
| `python -m nzbvfs_bench ledger prune --out DIR` | Drops files that are no longer on disk. Backs up first, and writes no backup when nothing is missing. |
| `python -m nzbvfs_bench ledger reset --out DIR` | Backs up the raw file, then forgets every reservation and read range. Also replaces a ledger that no longer parses. |
| `python -m nzbvfs_bench ledger reset --out DIR --file PATH` | As above, for one file only. Repeat `--file` for several. |

Every write takes `ledger.lock`, so it refuses (exit 2) while a run holds the lock. Stop
the run first, then do the change.

### Procedure: when a ramp stops with "no cold range left"

1. Confirm no run is active (`ledger show` works; a write would refuse if one were).
2. `ledger show --out DIR` to see how much is reserved and which files are full.
3. If the files are gone from the mount, `ledger prune --out DIR`.
4. Otherwise `ledger reset --out DIR` (or `--file` for the full ones only). The backup
   printed is the state before the reset; keep it until the next ramp is read.
5. Rerun the ramp. A reset makes bytes read by earlier runs available again, so those
   reads can be warm if the nzbvfs cache still holds them. Reset only once the cache has
   turned over (see "Not automatic").

Restore a backup by copying it over `ledger.json` while no run is active.

### Not automatic

There is no reset policy tied to cache churn. A reset is a deliberate act, because it lets
later runs read bytes that may still be cached. Before resetting, check on `/metrics` that
the fetched bytes since the reads you want to reuse exceed the cache budget (`/health`
reports the budget). Reserving smaller windows per stream is also not done: it changes
what a stream measures, so it is an operator decision.

## Ramp

`tools/bench/scripts/ramp.sh` runs the benchmark at each stream count in turn, against one
out directory, so the steps share one ledger:

```sh
cd tools/bench
NZBVFS_BENCH_OUT=/out NZBVFS_BENCH_MOUNT=/mnt/nzbvfs NZBVFS_BENCH_DURATION=300 \
  scripts/ramp.sh 2 4 8 12
```

- Steps are the arguments, else `$STEPS`, else `2 4 8 12`. The seed is fixed, so the steps
  are nested: step N plays the first N releases of the seeded order.
- Settings come from the `NZBVFS_BENCH_*` variables the CLI reads (`OUT`, `MOUNT`, `API`,
  `DURATION`, `BITRATE_MBPS`, `SEED`, ...). Flags are not passed through.
- Exit 0 and 1 from a step go on to the next step. Exit 2 or 3 stops the ramp and the script
  exits with that code. Read the message before you rerun: exit 2 with "no cold range left"
  is the ledger case above.
- Override the command with `BENCH=...` (default `python3 -m nzbvfs_bench`).

Each step writes its own `runs/<run-id>/report.json` under `OUT`.

## Checks

From `tools/bench`:

```sh
python -m pytest              # the tests (test_ramp.py runs scripts/ramp.sh with a fake bench)
ruff check .                  # the lint, with the project's rules in pyproject.toml
```

Both must pass before a land.
