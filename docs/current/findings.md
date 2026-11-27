# Findings to date

Written 2026-11-23. Every number was measured on Node B against the real
providers unless it says otherwise. Sources: the work-item comments (WI-4485,
WI-4490, WI-4493, WI-4496, WI-4497, WI-4503, WI-4504, WI-4507),
`docs/internal/handover/2026-11-23/performance-history.md` and `nntp-and-proxy.md`, and
`docs/perf.md`. Design context is in [design.md](design.md).

Method rules we learned (details in [operations.md](operations.md)): alternate
old and new runs (old, new, new, old); never reuse offsets, because providers
serve recently fetched articles about 4x faster; keep offsets inside the file;
use the same connection cap for every variant; a scheduling change ships only if
the bench shows new at least as good as old on both total and slowest stream.
Unit tests on the fake source are necessary, not sufficient.

## 1. FUSE is not the bottleneck

Warm reads through FUSE run at **100–330 MiB/s**. Everything slow is cold
article fetch. This is why a userspace NFS server was dropped as a non-goal: it
would not change cold throughput. FUSE tuning (WI-4488: kernel page cache across
opens, long attribute TTLs, threaded dispatch) fixed metadata cost, not
throughput. One gap remains: the kernel read-ahead stays at 128 KiB where `/sys`
is read-only in the container.

## 2. Provider first-byte latency and caching

- A cold article takes about **1.0–1.8 s to first byte**, the same with every
  client and path. A re-read (provider-cached) article takes **0.4–0.6 s**.
- Connections are warm once open: nzb-nntp keeps its lanes open, so there is no
  per-article TLS or AUTH. Each new instance pays it once at start. (Measured
  through the proxy, 2026-11, the proxy's roughly 200 idle connections avoided
  that cost, which partly explained why direct once looked slower.)
- Scaling past about 60 connections bought little with the schedulers we had.
- Provider caching fooled us once: "direct 26 MiB/s" was re-read articles. Hence
  fresh offsets.

## 3. Direct provider mode; regions

Production reaches the providers directly (WI-4522), each capped at 80% of its
allowance. The earlier proxy comparison (equal connections, fresh offsets,
alternated, 2026-11-22; see perf.md) found `nntp-proxy` as fast or faster than
direct. The operator retired it anyway, so nzbvfs neither uses nor requires it (2026-11-27).

Providers from Node B in Australia (Frugal):

| Backend | Server | Round trip | Cap | Share of bytes | Average first byte |
| --- | --- | --- | --- | --- | --- |
| nzbvfs-0 | aunews | 17 ms | 80 | 35% | 0.89 s |
| nzbvfs-1 | asnews | 116 ms | 80 | 33% | 0.87 s |
| nzbvfs-2 | eunews | 261 ms | 40 | 16% | 0.74 s |
| nzbvfs-3 | bonus (US) | 274 ms | 36 | 17% | 0.72 s |

First byte is **not driven by distance**; it is server-side lookup time. All four
backends sit in one tier, so about a third of bytes come from EU and US servers.
Distance probably lengthens each article's transfer instead, but the retired proxy
had no per-backend total-time metric, so that is unconfirmed. We do not hand-tier
servers by region (the app must work out of the box); weighting by measured
delivered rate is an open question.

Client comparison (12 cold readers, 32 MiB each, depth 1 unless noted, through
the proxy with 120 connections, measured 2026-11, before direct mode):

| Client | 1 reader | 12 readers, total | Slowest | Per article |
| --- | --- | --- | --- | --- |
| Atlas | 10.4 MiB/s | 12.9 MiB/s | 1.07 | 1.26 s |
| a4f-nntp | 12.9 | 17.7 | 1.47 | 0.97 s |
| nzb-nntp | 6.3 | 26.0 | 2.16 | 1.17 s |

The controlled re-run (59 connections each, fresh offsets, alternated) put
nzb-nntp and a4f close together (17–23 and 17–20 MiB/s), both well ahead of
Atlas; the 2x gap in the first table was partly run order. Production switched
to **nzb-nntp at depth 1** (ops #760, `63287433`). a4f has the lowest per-article
latency and remains a credible choice.

## 4. Pipelining is slower

Per-article time grows with pipeline depth, through the proxy and direct alike
(nzb-nntp, 12 readers, measured through the proxy with 120 connections, 2026-11):

| Depth | 1 reader | 12 readers, total | Slowest | Per article |
| --- | --- | --- | --- | --- |
| 1 | 6.3 MiB/s | 26.0 MiB/s | 2.16 | 1.17 s |
| 4 | 5.7 | 14.0 | 1.16 | 3.01 s |
| 8 | 3.0 | 7.5 | 0.63 | 6.04 s |

Time per article grows about linearly with depth, so the servers seem to answer
pipelined commands one after another. Reference: rustnzb downloads at 45–92 MB/s
(typically about 70) on the same host and providers with depth 4, so its speed
likely comes from connection use and scheduling, not pipelining. Production
runs depth 1 (`NZBVFS_NNTP_PIPELINE=1`), although the code default is 4.

## 5. Cold sequential throughput over time

| When | Change | Result |
| --- | --- | --- |
| 11-22 a.m. | Baseline | One cold reader 0.43–2.4 MB/s; over-fetch 10.4x; about 22 locate steps per 128 KiB read |
| 11-22 | WI-4485 (batch #64): window grows by bytes consumed, read priority, nearest-first, locate estimate from the nearest known span | One reader 1.5–4.4 MiB/s; over-fetch 2.1–4.7x; locate steps 0.5–1.5 per read |
| 11-22 | WI-4488 default window 64 to 16 MiB | One reader 1.8 MiB/s (hurt); window back to 64 MiB by env (ops #757): **6.9 MiB/s** |
| 11-22 | Prefetch concurrency 64 to 192 | One reader unchanged; 16 readers: 34 MB/s fetched at 233 of 236 proxy sessions (about 0.15 MB/s per connection) |
| 11-22 | WI-4490 open burst | Open to first 64 KiB 1.6 s; one reader 3.4–6.7 MiB/s (no gain) |

Today: one cold reader gets about **3–9 MiB/s**; twelve cold readers get about
**30–42 MiB/s in total** with the slowest stream at **2.5–3.6 MiB/s**. That is
short of 12 x 2160p, which needs 36–96 MB/s sustained, but real households do not
hit that worst case (section 8). Over-fetch fell from 10.4x to about 1.4–1.6x at
12 readers.

## 6. Fair share regressed, twice

WI-4497 tried to share fetch slots per stream by buffer-driven demand. Both
versions passed "new at least as good as old" on the unit-test fake and lost
about 40–50% in the real bench:

| Version | Alternated A/B total | Slowest stream | Outcome |
| --- | --- | --- | --- |
| v1: buffer-driven demand, floor 4 in flight, window floor 16 MiB | **18 vs 30–33 MiB/s** | 1.5 vs 2.5–2.7 | Rolled back (ops #763) |
| Rework: work-conserving weighted max-min, multiplicative ramp, window floor 64 MiB | **18.6–21.8 vs 36.3–42.6 MiB/s** | 1.6–1.8 vs 3.0–3.6 | Not deployed |

Over-fetch did fall (about 1.24–1.34x) but at half the throughput. The code is
kept behind `NZBVFS_FAIR_SHARE` (default off), made identical to `63287433`
when off. Three out-of-scope changes had also done damage and were caught only
by a flag-off parity review: window floor 64 to 16 MiB, burst tail 4 to 1 MiB,
window safety 3 to 2. Conclusion: the fake source does not model per-connection
rate caps, proxy queueing or nzb-nntp lane behaviour, so scheduling changes are
gated on the real bench.

## 7. The fetch-priority gains

The fix that worked sits where requests are dispatched, not in per-stream
sharing: urgent before read-ahead (WI-4501), the burst at the first read's
offset (WI-4503), and a small urgent startup set (WI-4504). See
[design.md](design.md) section 3.3 and 3.4.

Paced 12-stream bench (12 readers at 6 MB/s, each buffering 2 s of media
before playing), fresh offsets:

| Build | Startup p50 | Notes |
| --- | --- | --- |
| `17495f42`, no priority (WI-4503) | **16.4 s** (max 18.7 s) | 9 of 12 streams stalled, 42 s of stall in 60 s. Mixed 6/2 MB/s: p50 14.8 s, 7 streams stalled |
| no priority, a later run (WI-4504 text) | 13.4–15.9 s | |
| `0fd1df8e`, `NZBVFS_FETCH_PRIORITY=1` (WI-4504 text) | **7.3–7.5 s** | target is under 2 s |
| `d1591b65`, adds startup set | not benched under this profile | see section 8 for the realistic bench |

So priority roughly halved startup time. The startup set was written to attack
the remaining 12 x 32 MiB "urgent" head bursts; WI-4504's own paced A/B is
recorded as still to run, and the realistic bench below is a different
workload, so the two are not a like-for-like before and after. Reviewer note
kept open: while any open's startup set is undispatched, playing lanes' read-ahead
stands back, so a storm of opens could starve buffers. Watch stall figures.

## 8. Realistic 12-viewer bench

Production `d1591b65` (fetch priority on), 2026-11-23 about 02:50Z. 12 viewers
ramped over 120 s, a 50-file pool, 600 s, **seed 3**, per-file bitrates (size
over 50 minutes; the opening demand is 19.4 MB/s, about half of capacity).
Harness: The "realistic" household bench script, run on the host (not in the
repository).

| Event | n | p50 | p95 | max |
| --- | --- | --- | --- | --- |
| start | 12 | **1.8 s** | 12.0 s | 12.0 s |
| title switch | 20 | **2.4 s** | 5.9 s | 5.9 s (1 never) |
| seek of 2–10 min | 32 | **3.1 s** | 9.2 s | 11.5 s (1 never) |

- **Stalls (0.3 s or longer):** 19.5% of viewing time, p95 2.7 s. **Not yet
  trusted:** demand was about half of capacity, so a stall rate that high is
  suspect. The next run cross-checks against nzbvfs's read-wait metrics.
- Seeds 1 and 2 used a fixed 6 MB/s for 2160p (2–3x real demand) and a harness
  that re-opened on "continue". Disregard their stall figures.
- The target in the requirements is open to first byte under 2 s at p95. p50
  start meets it; p95 (12 s) does not.
- The earlier Plex-free ramp (`docs/perf.md`, "After prefetch 64") passed 8 of
  8 streams, and 11 of 12 at 12 streams; the failures coincided with article
  fetch failures that appear only at 12 streams (issue #52). The realistic run
  attributes its remaining read errors to incomplete releases (next section),
  not fetch failures.

## 9. Incomplete releases

**Read errors in the realistic bench were incomplete releases, not fetch
failures.** The failing files were Landman S2 HONE (E01, E03, E04, E07), Paradise
S01E06 (ZeroTwo) and Lioness S02E07 (Vyndros): articles are simply gone from
Usenet.

- Before WI-4507 the auditor could not find them. It paused whenever any stream
  was active (`nzbvfs_audit_paused 1`), so **only 12 of 97 library files had an
  audit record**, and one audit log line appeared in 24 hours.
- WI-4506 (deployed) checks completeness at intake. WI-4507 gave the auditor a
  guaranteed small budget, never-audited-first ordering and a backfill over the
  library; the target on Node B is 97 of 97 audited. WI-4508 makes arr-sync
  fail such episodes back to the legacy Sonarr.
- Open caveat in the intake rule: it sums the length of every used volume
  against the 512 MiB repair cap, so a large release with any missing article is
  failed rather than repaired ([design.md](design.md) section 6).

## 10. Policy for an incomplete release

1. **At intake**, a release that is missing articles its PAR2 set cannot
   rebuild is reported to Sonarr as a failed download. Sonarr blocklists it and
   **retries with another NZB** automatically.
2. A release that is missing articles but recoverable is published, and marked
   `degraded` so the auditor rechecks it every 7 days.
3. After **two failed grabs** (`ARR_SYNC_FALLBACK_FAILURES`), or **24 hours**
   without a further release after a failure
   (`ARR_SYNC_FALLBACK_NO_RELEASE_HOURS`), or when the auditor marks a library
   file `unrecoverable`, arr-sync **fails the episode back to the legacy
   Sonarr** (monitor and search there, unmonitor on nzb).
4. The legacy write is gated by `ARR_SYNC_ALLOW_DISK_WRITES` (default false) and
   dry-run, so in production the plan is only logged until the operator enables
   it. A confirmed-unplayable library file still gets the 48 hour re-grab window
   before the disk move.

## 11. What is not known

- The realistic bench's stall figure.
- Whether weighting servers by measured delivered rate would beat one flat tier.
- How RustyGet or NZBGet share connections across many on-demand readers
  (open question 1 in `docs/internal/handover/2026-11-23/open-questions.md`).
- Cold-rewind seek behaviour (issue #55).
