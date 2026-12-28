# Performance

Measured behaviour of the MVP1 stack, beside the POC baseline. The POC is
`~/Working/scratch-nzbvfs-plex/POC-OVERVIEW.md` §8; the implementation is this
repository.

## Measurement, 2026-11-19

Stack `nzbvfs` on Node B, image
`ghcr.io/thedancingdeveloper-org/nzbvfs:main`, digest
`sha256:7f1a57c12b9186d9c2cf0db7cd037883d0ed723891ab53abe8ad3b8de25b1c7b`,
built from `8703802f76bf`. Source: *The Expanse* S06E03, 6854 segments, one
4.9 GB member. Method: `dd` on the host mount `<mount>`, one
reader, block size and offsets as listed, box otherwise idle. "Warm" means the
bytes were already in the 4 GiB decoded-segment cache; "cold" means the first
read of that range.

| Read | Time | Rate |
| --- | --- | --- |
| warm 32 MiB at 3000 MiB | 1.14 s | ~29 MB/s |
| cold 32 MiB at 3000 MiB | 93.6 s | ~0.36 MB/s |
| cold 1 MiB at 4500 MiB (time to first byte) | 4.12 s | — |
| cold 4 MiB at ~260 MiB | 22.8 s | ~0.18 MB/s |

Rates are decimal MB/s (10^6 bytes/s); read sizes are MiB.

A cold `ls -la` of the six-member season directory also took tens of seconds
(roughly 40 s, not instrumented). Metadata cost is not separately measured.

## POC baseline (POC §8)

Single client, one provider, 8 NNTP connections, NVMe cache:

| Measurement | POC |
| --- | --- |
| Sequential read | 64 MB in 16.0 s → 4.18 MB/s (~33 Mbps) |
| Usenet amplification, sequential | 1.44× |
| Mid-file seek (offset 4 GiB), 32 MB | 40.4 s → 0.83 MB/s |
| Content bitrate (comparison) | ~2.5 MB/s (19.6 Mbps video + 768 kbps audio) |

## Reading the two side by side

- Warm reads are ~7× the POC's sequential rate, but they are served from the
  local cache and say nothing about Usenet.
- Cold reads are 12–23× slower than the POC and 7–14× below the content
  bitrate, so playback cannot be sustained. This is the open defect (#32).
- The first byte arrives in 4.1 s at a 4.5 GiB offset. The POC has no
  first-byte figure, so this is not comparable to its seek number; the stall
  is sustained throughput, not the first read.
- The POC copied whole 200 MB volumes (1.44× amplification). This
  implementation fetches decoded segments on demand, so amplification should
  be lower, but no reliable number exists yet: `/metrics` has no fetch
  counters (#35).

## Cold sequential reads: findings and open cause (WI-4485)

This replaces the 2026-11-19 "known causes" list. Two of its four items no longer
hold. Prefetch is issued, and fetches run in parallel. The rest is measured, not
fixed.

### Before-numbers (cold sequential, 2026-11-22)

Node B, `<mount>`, nzbvfs `621770e8` via the nntp-proxy, prefetch
concurrency 64, cold ranges, one `dd` reader:

| Read | Time | Rate |
| --- | --- | --- |
| cold `dd bs=1M count=8` (library file, 2160p) | 18.5 s | ~0.43 MB/s |
| cold 8 MiB, skip=1800 (*The Pitt*) | 3.46 s | ~2.4 MB/s |
| cold `dd bs=1M count=8 skip=2500` (*Paradise* S01E05) | 12.66 s | ~0.63 MB/s |
| first 64 KiB, warm | 0.02 s | — |
| last 64 KiB, cold | 0.9 s | — |

Metadata is not the limit: `readdir` of 62 directories 0.03 s, `readdir`+`stat`
0.98 s (~16 ms per entry), one `stat` 0.03 s. A 2160p stream needs about 3–8 MB/s.

Counters for the 8 MiB read (*The Pitt*, skip=1800), from `/metrics` deltas:

- **Readahead amplification 10.4×.** `articles_fetched` +114, `fetch_bytes`
  +86.9 MB, for 8 MiB of reads. Aggregate fetch rate was 25.1 MB/s.
- **Per-article latency 1.58 s** (fetch latency sum/count: 180.1 s / 114). The
  proxy's own first byte is ~0.78–1.0 s per backend.
- **Cache hits +1413, misses +62.**
- **Locate steps: `read_locate_fetches` +1413 for 64 reads**, about 22 locate
  fetches per 128 KiB read. All of these were cache hits, but each costs a step.

Sampled every 200 ms during the 12.66 s `dd`: `nzbvfs_fetches_in_flight` peaked
at 65 (mean 13.3), and `nntp_proxy_client_sessions_active` at 65. Fetches are
parallel. Per-backend first-byte averages were ~0.96 s (backends 0 and 1), ~0.78 s
(2) and ~1.0 s (3).

### What this rules out

- **Serial fetching.** Concurrency was 64 in flight during the read. The earlier
  "one article at a time" reading is wrong for prefetch.
- **Prefetch not engaging.** Readahead plans and issues fetches; the amplification
  above is their cost.

### Open: why the read waits

With 64 fetches in flight at ~1 s each, raw capacity should be well above
0.63 MB/s, so the reader is starved for another reason. Candidates, not yet
separated by measurement:

1. Prefetch fetches segments too far ahead, or in the wrong order, so the read's
   own next article queues behind them (no read priority over readahead).
2. Completed prefetches are not used by the read path. Check cache hits during
   a sequential read against the articles it actually needs.
3. The segment-to-offset mapping makes each 128 KiB–1 MiB read need an article
   that was not in the prefetch window (the ~22 locate steps point here).

Item 1 of WI-4485 (the bench and these numbers) is in place. The sequential
bench is `python -m nzbvfs_bench run --pattern sequential-unpaced` (see
`tools/bench/README.md`). The fix and its after-numbers come with items 2–4.

### Not re-measured since 2026-11-19

From the source, not yet verified:

- Every decoded segment is `write_all` + `sync_all` in
  `crates/nzbvfs-cache/src/store.rs`, one fsync per ~740 KB article. The decoded
  cache is regenerable, not data of record.

## Caveats

- One stream, one sample per row, one source. Not a distribution.
- "Cold" means absent from the decoded cache; the host page cache was not
  dropped between rows.
- The 512 KiB isolation round (to separate first-article setup cost from
  steady state) was started and aborted; there is no per-article latency
  number yet.
- These numbers predate any throughput fix. This page is rewritten with the
  post-fix numbers when #32 lands; the POC table above is the target.

## Concurrency sweep (A3, 2026-11-19)

Image `:wi32-ce7df1ab` (bounded readahead). A side container on Node B
(`nzbvfs-sweep`, same image, copy of the live catalogue, its own empty 4 GiB
cache, live stack untouched) at each `NZBVFS_PREFETCH_CONCURRENCY`. Read:
`dd bs=1M skip=2048 count=1024` (1 GiB sequential from 2 GiB) of
`The Expanse S06E05 … HONE)-1.mkv`, cache cleared before each run, so every
byte is cold. The live nzbvfs shared the provider pool during the runs.

| Concurrency | Time | Cold throughput | `slow read` warnings |
| --- | --- | --- | --- |
| 16 (default) | 120.7 s | 8.9 MB/s | 1 |
| 32 | 51.1 s | 21.0 MB/s | 0 |
| 64 | 34.2 s | 31.4 MB/s | 0 |

- Scaling is near-linear from 16 to 32 (2.4×) and tails off at 64 (1.5× over
  32), so the limit is above 64 but the per-article rate is no longer the
  only factor: pool size (45–100 connections), provider limits, or the 64 MiB
  readahead window are the candidates (A4, A5, B1).
- 16 matches the earlier live measurement (7.4–8.1 MB/s), so the side
  container is representative.
- A 2160p stream needs ~2.5 MB/s; 32 gives ~8× headroom on cold reads.
- One sample per row, one file, one source.

## Baseline 2026-11-21: Plex-free multi-stream bench

Harness `tools/bench` run as a k3s Job (from the deployment repository) on
Node B, reading the live FUSE mount. Each step: N simulated players, 600 s,
seed 42, seek none (last step: scrub, 2–3 seeks per stream), each stream paced
at its file's ffprobe bitrate and kept 30 s ahead; pass = zero underruns.
Reads are cold: a seeded offset ledger keeps every run off ranges read before
(it was reset once, before r12, after the 4 GiB cache had cycled several
times). Files are distinct episodes (Slow Horses, The Expanse), 2160p.

### Before the concurrency fix (nzbvfs `sha-cdbaec26654c`)

| Streams | Result | Per stream | Underruns / stalled | TTFB | Aggregate |
| --- | --- | --- | --- | --- | --- |
| 1 | pass | 1.92 MB/s | 0 | 27.2 s | 1.92 MB/s |
| 4 | **all fail** | 0.36–0.45 MB/s | 47–86 / 277–452 s | 12.6–14.8 s | ≈1.5 MB/s |

Total throughput fell as streams were added: FUSE requests were served one
at a time and one prefetch pool was shared unfairly (WI-4442).

### After the concurrency fix (nzbvfs `sha-0fad455d6d88`, WI-4442)

Concurrent FUSE reads through a bounded pool, round-robin prefetch per
stream, readahead runs that survive out-of-order reads.

| Step | Streams | Pass | Aggregate | Read p99 | Notes |
| --- | --- | --- | --- | --- | --- |
| r1 | 1 | 1/1 | 0.87 MB/s | 0.31 s | TTFB 0.93 s (was 27 s) |
| r4 | 4 | 4/4 | 5.74 MB/s | 0.99 s | 2 × 0.9 MB/s + 2 × 1.9 MB/s streams |
| r8 | 8 | 7/8 | 8.63 MB/s | 1.87 s | the one 2.5 MB/s stream stalled 58 s |
| r12 | 12 | 5/12 | 10.54 MB/s | 3.40 s | all five 2.67 MB/s streams stalled ~380 s |
| r12s | 12 (scrub) | 3/12 | 11.28 MB/s | 5.41 s | high-bitrate streams stalled 314–343 s |

No failed articles at any step; Usenet amplification 0.93–1.15; cache hit
ratio 0.76–0.87.

### What limits 12 streams now

- **A host-wide ceiling of ≈10.5–11.3 MB/s.** It matches the prefetch cap:
  16 concurrent fetches × ≈0.74 MB per article ÷ ≈1.1 s per article
  ≈ 10.7 MB/s. The A3 sweep above (16 → 64: 8.9 → 31.4 MB/s for one stream)
  points the same way.
- **Equal shares, not bitrate shares.** Round-robin gives each stream the same
  number of fetches, so at 12 streams every stream gets ≈0.9–1.0 MB/s: enough
  for the ~0.8 MB/s episodes, starving the ~2.7 MB/s ones.
- 12 × 2160p at ~2.5 MB/s needs ≈30 MB/s aggregate.

Next: raise `NZBVFS_PREFETCH_CONCURRENCY` (A3 suggests 64), weight the
prefetch budget by each stream's read rate, and re-run the ramp.

### After prefetch 64 (ops #731, WI-4443)

Same image as the previous table (`sha-0fad455d6d88`), with
`NZBVFS_PREFETCH_CONCURRENCY` raised from 16 to 64 (provider pool
100/100/50/45 connections). Same harness, 600 s per step, seed 42; Slow
Horses episodes first (7 at ~0.8 MB/s, 5 high-bitrate at ~2.7 MB/s). The cold
ledger was reset before p4 and before p12, each time after the 4 GiB cache had
cycled several times.

| Step | Streams | Pass | Aggregate | Read p99 | Articles failed | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| p4 | 4 | 4/4 | 3.65 MB/s | 0.36 s | 0 | low-bitrate files only |
| p8 | 8 | **8/8** | 8.93 MB/s | 0.82 s | 14 | the 2.77 MB/s stream now holds (was a 58 s stall) |
| p12 | 12 | **11/12** | **20.04 MB/s** | 0.55 s | 303 | one 2.9 s stall; all five ~2.7 MB/s streams held |
| p12s | 12 (scrub) | 10/12 | 22.14 MB/s | 1.99 s | 216 | stalls of 14.6 s and 6.0 s; seek recovery mostly 1–6 s, worst 11 s |

- Raising the cap removed the ≈11 MB/s ceiling: aggregate roughly doubled and
  every high-bitrate stream kept up, without bitrate-weighted sharing.
- The remaining stalls are short and coincide with article fetch failures,
  which appear only at 12 streams (0–14 at ≤8 streams, 216–303 at 12).
- Not tested here: backward seeks. `--seek back` (≈30 s rewind, cache path) was
  not run. The cold rewind beyond the cache is under
  [Cold rewind, 12 streams](#cold-rewind-12-streams-2026-11-28-gh-55) below.

### Cold rewind, 12 streams, 2026-11-28 (GH-55)

`tools/bench` with `--seek back-random`: each stream starts after an unread
lead of 1800 s of content and makes 2 or 3 seeded jumps, 120 s to 1800 s back,
into bytes nothing has read. Every jump is a re-fetch from Usenet, not a cache
hit. 12 streams, 600 s, seed 1, `NZBVFS_FAIR_SHARE=1`, direct provider mode,
Plex idle.

| Measure | Cold rewind | No seeks, same setup (leg B) |
| --- | --- | --- |
| Streams passed | 8/12 | 12/12 |
| Aggregate | 26.4 MB/s | 27.6 MB/s |
| Underruns | 20 (138.8 s in all) | 0 |
| Seeks | 28 | — |
| Seek to playback resumed, p50 / p95 / max | 3.51 / 8.21 / 9.35 s | — |

| Failed stream | Underruns | Stalled |
| --- | --- | --- |
| The.Pitt.S01E06 | 10 | 70.2 s |
| Lioness.2023.S02E02 | 5 | 39.4 s |
| Slow.Horses.S06E01 | 4 | 28.8 s |
| The.Pitt.S01E04 | 1 | 0.33 s |

- All 20 underruns come after a seek. The jump itself completes in seconds;
  readahead then does not rebuild the window fast enough and playback stalls
  again. That is not fixed: WI-4928.
- The two columns are not the same set of releases (the rewind run refreshed
  the catalogue), so compare them loosely.
- Only 12 streams were run in this mode, not 1, 4 and 8.
- The figures come from the run's record (WI-4444). The raw report was on the
  bench volume, which no longer exists.

### Cold seek reads hang playback (WI-4457)

Operator report, 2026-11-22 ~00:38Z: a skip forward in Plex hung the stream.
The log shows one cold 128 KiB read at offset 470220800 taking 6.71 s (and the
next block also 6.71 s), with no errors and no later reads of that release.
Other cold reads in the same window took 5.1–6.0 s. Bench: 10/12 pass with
seeks against 11/12 without.

**Cause (not yet confirmed by a measurement).** Read in the code:

- A seek starts a new run. It cleared the lane's *queued* fetches, but not the
  fetches already *running* for the old position. Up to
  `NZBVFS_PREFETCH_CONCURRENCY` (64 in prod) of those can be in flight, each
  holding a provider connection for its whole BODY.
- The seek read goes straight to the article source, not through the lane, so it
  waits in the provider connection queue behind them. The new window was also
  queued in the same instant, so it competed for the same connections.
- `Volume::locate` walks serially when the estimated article is one off. Each
  step is a full article fetch the read waits for.

Whether connection contention, single-article latency or the serial walk
accounts for the 5–7 s is not settled: the provider pool has 100 connections
against 64 prefetches, so contention may not be the whole story. The telemetry
below is there to settle it.

**Change.**

- `prefetch.rs`: a lane records its started fetches. `Lane::clear` aborts them
  (a seek, or a closed volume). An abort drops the fetch's budget permit and its
  in-flight count through a guard, and `PrefetchStats::cancelled` counts them.
- `volume.rs`: a seek's readahead is queued after the seek's own article has
  arrived, so the window does not take connections from it. Continuing reads
  queue as before.
- Telemetry (`nzbvfs-article`): `nzbvfs_read_phase_seconds{phase=decode|cache_insert|locate}`
  (sum and count), and `nzbvfs_read_locate_fetches_total`. Locate fetches above
  the locate count are serial walking.
- `nzbvfs_prefetch_cancelled_total` on `/metrics`.

Not separable here: connection checkout against the wire time. Atlas's
`background_read` does both inside one call, so
`nzbvfs_fetch_latency_seconds` still covers both.

**Tests.** `volume::prefetch_tests::a_seek_aborts_the_stale_window_and_reads_at_once`
uses a two-connection source where stale articles hold a connection for three
seconds. A seek must complete within one second and must report cancellations.
`prefetch::tests` has two lane tests, run against the same file as the code:
`abort_returns_the_permits_and_the_in_flight_count` (aborting a lane's running
fetches returns every pool permit and brings the in-flight count to zero, and
the planned fetch that never started is dropped) and
`dropping_a_lane_aborts_its_running_fetches` (dropping a `Lane` aborts its
running fetches and returns their permits).

**Verified.** On backlog-1 at c94109c4d94a9 with the changes rebased: `cargo check
--workspace` and `cargo clippy --workspace -- -D warnings` pass;
`cargo nextest run -p nzbvfs-article -p nzbvfs-cache -p nzbvfs-engine` passes
115/115, including the new seek test.

**Bench, before and after: not measured.** The seek scenario needs a live
FUSE mount and a provider, which the build pod cannot reach. Record on the
next prod run:

- `nzbvfs_prefetch_cancelled_total` rate during a seek;
- `nzbvfs_read_phase_seconds` sum/count for `locate` and `decode`;
- `nzbvfs_read_locate_fetches_total` minus the locate count;
- `python -m nzbvfs_bench run --seek scrub` cold-seek p95, before and after.

Target: cold seek read p95 under 2 s.

## FUSE layer: page cache, TTLs, threads (WI-4488)

Warm FUSE reads measured 100–330 MiB/s on 2026-11-22, so FUSE is not the
cold-read bottleneck (WI-4485). These changes target Plex's open, scan and seek
behaviour and metadata latency (readdir+stat about 16 ms per entry).

**Changes.**

- `open` returns `FOPEN_KEEP_CACHE` for catalogue members; the page cache
  survives re-opens. `FUSE_AUTO_INVAL_DATA` is requested, and the first open
  after a member row changes is answered without the flag. There is no
  `notify_inval_inode`; see "FUSE tuning" in operations.md for the exact rule
  and its one gap.
- Catalogue files get a 300 s attribute/entry TTL (`NZBVFS_ATTR_TTL_SECS`);
  directories keep 1 s (`NZBVFS_DIR_TTL_SECS`), so a new release appears
  within a second.
- `lookup`, `getattr`, `readdir` and `open` run on `NZBVFS_FUSE_THREADS`
  (default 4) workers. Chosen over cloned `/dev/fuse` fds because fuser 0.16
  has no worker loops (its `Session::run` is one loop, and its docs point to
  spawning for concurrency) and an upgrade would be its own item.
  `NZBVFS_FUSE_THREADS=1` is the old behaviour.
- After mounting, the mount's `read_ahead_kb` in sysfs is set to
  `NZBVFS_READAHEAD_KIB` (4096), because the kernel capped the negotiated
  readahead at 128 KiB.
- `NZBVFS_PREFETCH_MAX_WINDOW_MIB` default 64 -> 16.

**Verified.** `cargo nextest run -p nzbvfs-fuse -p nzbvfs`, clippy
`-D warnings` and fmt (see the commit). The unit test
`open_replies_with_keep_cache_and_drops_it_after_a_replace` runs everywhere and
checks `FOPEN_KEEP_CACHE` through `Inner::open_inner`. The mount tests (`t11`,
`ttl_and_threads`, `mount_entry`) skip where `/dev/fuse` is absent. The build
pod has none, and **neither does the CI runner**, so the CI `fuse` job passes
with them skipped; it emits a `::warning::` annotation saying so. A runner with
`/dev/fuse` and a job that fails on a skip are tracked in WI-4492. Until then
oversight verifies the mount path (mount, TTL, threads) on Node B after deploy.

**Moved to WI-4492:** the done-when "N parallel stats with a slow catalogue take
about one stat's time", and the fuse-capable CI runner.

**Before/after on Node B: not measured.** Record on the next prod run, with
the same files before and after:

| Measure | Before | After |
| --- | --- | --- |
| readdir+stat per entry (ms) | ~16 | |
| re-open TTFB, same file (ms) | | |
| warm `dd` (MiB/s) | 100–330 | |
| cold `dd` (MiB/s) | | |
| negotiated `max_readahead` in the init log | 131072 | |

Catalogue caveat: `Catalog::stat` and `list_dir` rebuild the whole namespace
under the connection mutex on every call. Worker threads keep a slow call off
the session thread, but parallel catalogue calls still serialise there. The
long TTL is what cuts the call count; making the catalogue read concurrently
or caching its namespace is separate work.

Honesty note: because of that mutex, "N parallel stats take about one stat's
time" is **not** claimed or tested for catalogue-bound calls (moved to WI-4492). The pool test
(`dispatch.rs`) shows the worker pool itself runs slow jobs in parallel; the
FuseFs test (`ttl_and_threads.rs`) shows parallel stats through the catalogue
all succeed, with no timing claim.

## WI-4490: open burst, rate-sized stream window, budget sharing

What changed (engine `prefetch.rs`, `volume.rs`, `audit.rs`; `main.rs` env):

- **Open burst.** The first read of a volume queues its tail (default 4 MiB,
  `NZBVFS_BURST_TAIL_MIB`) and head (default 32 MiB, `NZBVFS_BURST_HEAD_MIB`)
  at once, ahead of any window, beside the read's own article. The tail is exempt
  from the read-priority gate and survives a seek; the head is dropped by a
  seek like any readahead. Nothing is pinned: the articles live in the
  ordinary segment cache and are evicted with it. `0` turns an end off.
- **Stream window.** A run that has consumed 1 MiB is "clearly sequential".
  Its window becomes `max(floor, read rate x article latency x 3)`, capped by
  `NZBVFS_PREFETCH_MAX_WINDOW_MIB` (default 256, was 16). The floor is
  `NZBVFS_STREAM_WINDOW_FLOOR_MIB` (default 64). The read rate is a recent
  (>= 0.5 s) sample, and article latency is a smoothed measure of prefetch
  fetches (cache hits under 20 ms ignored). A new or seeked run still starts
  at 4 MiB, so seeks don't over-fetch.
- **In-flight caps.** `NZBVFS_STREAM_INFLIGHT` (default 128) caps one stream;
  with several streams each gets at most `capacity / streams`.
  `NZBVFS_PREFETCH_CONCURRENCY` default raised 16 -> 192 (the engine-wide
  budget; stay under the provider connection total).
- **Auditor yields.** Each audit check waits while a sequential stream has
  read in the last 5 s (`STREAM_ACTIVITY`), on top of the existing 30 s
  pause after any read. Checks already in flight finish.

New metrics: `nzbvfs_open_to_first_byte_seconds` (histogram),
`nzbvfs_stream_in_flight{rank}` and `nzbvfs_stream_delivered_bytes_per_second{rank}`
(busiest 16), `nzbvfs_prefetch_wasted_bytes_total`,
`nzbvfs_article_latency_microseconds`.

**Finding the knee.** `nzbvfs_scaling_bytes_total{inflight_from}` and
`nzbvfs_scaling_seconds_total{inflight_from}` are sampled once a second:
bytes fetched while the background in-flight count sat in each 16-wide
bucket. `bytes / seconds` per bucket is the fetch rate at that in-flight
level; run a load and read it, e.g.
`sum by (inflight_from) (increase(nzbvfs_scaling_bytes_total[10m])) / sum by (inflight_from) (increase(nzbvfs_scaling_seconds_total[10m]))`.
Where it stops rising is the knee. (It counts background fetches only, and
the bytes are all fetches in the interval.)

Tests (virtual time, 1.5 s per article, one shared 100 MB/s link, 0.75 MB
articles): one sequential reader sustains >= 30 MB/s; head-read TTFB is under
two article latencies and a tail read after it needs under half of one; two
streams read within 1.5x of each other and together exceed 30 MB/s; a stream
never exceeds its in-flight cap; the auditor gate holds while a stream is
active.

Node B acceptance (oversight, to fill in):

| Measure | Target | Result |
| --- | --- | --- |
| cold `dd` 1 MiB x 64, one reader | >= 30 MB/s | |
| open-to-first-byte p95 | < 2 s | |
| amplification (fetched / delivered) | < 1.5x | |
| knee (in-flight where fetch rate flattens) | | |

## WI-4497: fair share of fetch slots and less over-fetch

Evidence (WI-4496 A/B): 12 cold readers got 0.6–2.2 MiB/s for the slowest
stream and fetched about 2× the bytes they delivered (amp 1.85–2.43).

Where the 2× came from (12 readers × 32 MiB, fake source, 1 s per article,
24 MB/s shared wire; test `twelve_readers_share_fairly_and_over_fetch_little`):

- Articles in flight when a stream ends: the window floor was 64 MiB and every
  stream held its whole 1/N share of slots (16 of 192) however slowly it read.
  Fetches queue on the saturated provider, so the extra slots added latency,
  not rate, and were all abandoned at close. This was the bulk of it.
- The 4 MiB tail burst per open (12% at 32 MiB per stream).
- Seek waste and duplicate fetches did not show up (`wasted_seek_bytes` 0;
  the source is single-flight).

Changes:

- A stream's in-flight cap is its 1/N share (`capacity / N`) at most. Once its
  average read rate is known (from the first article's arrival, so the round
  trip is not counted), the cap is the slots that rate keeps busy at the
  *unloaded* article latency (low end of recent samples, not the queued
  average), 1.125× plus one. A stream that needs more than 1/N may take slots
  the other streams' rates leave unneeded, so a 2160p stream gets more than a
  1080p one but never starves it. An unmeasured stream takes at most 8 slots
  while others are busy; a lone stream still uses everything.
- The readahead window is bounded by the same share (cap × ~768 KiB, never
  below 4 MiB) when several streams are active.
- Defaults: window floor 64 → 16 MiB (`NZBVFS_STREAM_WINDOW_FLOOR_MIB`), tail
  burst 4 → 1 MiB (`NZBVFS_BURST_TAIL_MIB`), window safety factor 3 → 2.
- Metrics: `nzbvfs_prefetch_wasted_by_cause_bytes_total{cause=seek|close|burst}`,
  `nzbvfs_stream_cap{rank}`, `nzbvfs_stream_share{rank}` beside the existing
  per-stream delivered rate.

Result in the fake-source test: slowest stream ≥ 0.7× the mean, amp ≤ 1.3.
Not yet measured on Node B (`nzbvfs-bench-ab12.sh nzb-nntp proxy 1 120`).
Related: WI-4445 (fetch failures at 12 streams) is not addressed here beyond
lower in-flight load per stream; the failure causes are not investigated.

## nntp-proxy A/B: proxy vs direct, 2026-11-22

Question: does routing article fetches through `nntp-proxy` cost throughput
against direct provider connections? Sources: the handover pages
[nntp-and-proxy.md](internal/handover/2026-11-23/nntp-and-proxy.md) and
[performance-history.md](internal/handover/2026-11-23/performance-history.md)
(timeline row "Controlled proxy vs direct"), and the current summary in
[current/findings.md](current/findings.md) section 3.

Method: Node B against the real providers (Frugal), on the throwaway bench
instance (same image, empty cache, catalogue copy, auditor off). Equal
connection counts on both paths (59 connections in the controlled re-run),
fresh never-read offsets inside the files, variants alternated, cold reads
through FUSE with `dd bs=1M`.

Numbers, as recorded:

| Comparison | Result |
| --- | --- |
| Proxy vs direct, equal connections | Proxy as fast or faster than direct (no per-run figures recorded in the handover pages) |
| Client matrix through the proxy (12 readers x 32 MiB, cold, depth 1) | nzb-nntp 26.0 MiB/s delivered, a4f 17.7, Atlas 12.9 |
| Controlled re-run through the proxy (59 connections, alternated) | nzb-nntp 17–23 MiB/s, a4f 17–20 MiB/s |
| Warm proxy connections | About 200 TLS-authenticated idle connections, so no per-article TLS or AUTH |
| Retracted figure | "Direct 26 MiB/s" was provider caching (re-read articles, about 4x faster), not direct throughput |

Conclusion: the proxy is as fast or faster than direct connections. The
proxy stays. Production runs nzb-nntp at depth 1 (ops #760, 63287433).

Caveats: one source and one sample per row. The proxy-vs-direct run figures
were not kept in the handover pages, so only the conclusion is recorded here.
