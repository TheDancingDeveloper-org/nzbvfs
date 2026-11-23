# Performance history, 2026-11-21 to 2026-11-23

> **Superseded where it overlaps by [`docs/current/`](../../current/).** Written 2026-11-23 as a maintainer handover; kept as history. Where this page and `docs/current/` disagree, `docs/current/` wins (production has moved on from the `63287433` pin described here).

Every number below was measured on Node B against the real providers, through FUSE with `dd bs=1M` unless noted.
"12 readers" means 12 cold readers on different files, 32 or 64 MiB each. We report the total delivered and the
slowest single stream. From 2026-11-22 evening on, A/Bs run on a **throwaway bench instance**: the same image,
an empty cache, a catalogue copy, the auditor off. Variants are **alternated** (old, new, new, old) on **fresh, never-read
offsets inside the files**, because provider-side caching makes re-read articles about 4× faster and that fooled us once.

## Timeline

| When | Change | Result | Kept? |
| --- | --- | --- | --- |
| 11-22 a.m. | Baseline (Atlas via the proxy) | One cold reader **0.43–2.4 MB/s**. Over-fetch **10.4×**. ~22 locate steps per 128 KiB read. | — |
| 11-22 | WI-4485 / batch #64: window grows by bytes consumed, read priority, nearest-first prefetch, locate estimate from the nearest known span, FUSE init sizing | One reader 1.5–4.4 MiB/s, over-fetch 2.1–4.7×, locate steps ~0.5–1.5 per read | Yes |
| 11-22 | WI-4488: KEEP_CACHE with AUTO_INVAL_DATA, attr/entry TTLs, multi-threaded FUSE dispatch, BDI read-ahead raise (fails: `/sys` is read-only), **default window 64 → 16 MiB** | The window change hurt: one reader 1.8 MiB/s | Yes, but the window went back to 64 MiB by env (ops #757): one reader **6.9 MiB/s** |
| 11-22 | Env: prefetch concurrency 64 → 192 | One reader unchanged. 16 readers: 34 MB/s fetched at 233 of 236 proxy sessions (~0.15 MB/s per connection) | Yes (harmless) |
| 11-22 | WI-4490: open-time head/tail burst, rate-sized stream window, the auditor yields to streams | Open to first 64 KiB **1.6 s**. One reader 3.4–6.7 MiB/s (no gain) | Yes |
| 11-22 | WI-4493 / WI-4496: client A/B (Atlas, a4f, nzb-nntp), depths 1/4/8, proxy vs direct | See nntp-and-proxy.md. nzb-nntp at depth 1 is best at 12 readers. Pipelining is slower everywhere. | Production switched to **nzb-nntp depth 1** (ops #760, 63287433) |
| 11-22 | Controlled proxy vs direct (equal connections, fresh offsets, alternated) | The proxy is **as fast or faster** than direct. The earlier "direct 26 MiB/s" was provider caching. | The proxy stays |
| 11-22 | WI-4497 v1: per-stream fair share with buffer-driven demand (±1 ramp), floor of 4 in flight, window floor 16 MiB | Alternated A/B: **18 vs 30–33 MiB/s** total, slowest 1.5 vs 2.5–2.7 | **Rolled back** (ops #763) |
| 11-22 | WI-4497 rework: work-conserving weighted max-min, multiplicative ramp, floor from the buffer target, window floor 64 MiB | Alternated A/B: **18.6–21.8 vs 36.3–42.6 MiB/s**, slowest 1.6–1.8 vs 3.0–3.6 | **Not deployed** |
| 11-23 | WI-4497 behind `NZBVFS_FAIR_SHARE` (default off). Off made identical to 63287433 (lane cap `min(stream_inflight, capacity/streams)`, burst tail 4 MiB, WINDOW_SAFETY 3, no share clamp) | Parity A/B pending at the time of writing | — |

## What we learned

1. **FUSE is not the bottleneck.** Warm reads through FUSE are 100–330 MiB/s. Everything cold is article fetch.
2. **The cold floor is the provider's time to first byte, about 1.0–1.8 s per article.** It is the same with every client and path. Re-read (cached) articles take about 0.4–0.6 s.
3. **Connections are already warm.** The proxy holds about 200 TLS-authenticated idle connections, so there is no per-article TLS. In direct mode each new instance pays TLS and AUTH setup, which partly explains why direct looked slower.
4. **Pipelining is slower** in our pattern: per-article time grows with depth, through the proxy and direct alike.
5. **Scaling past about 60 connections buys little** with the current schedulers.
6. **Our unit-test fake source does not model real throughput.** Both WI-4497 versions passed "new ≥ old" tests on the fake and lost about 40–50% in the real bench. We now gate scheduling changes on the bench A/B, not on unit tests alone. The fake probably misses per-connection rate caps, proxy queueing and nzb-nntp lane behaviour.
7. **Changes outside the intended scope did damage:** the window floor 64 → 16 MiB, the burst tail 4 → 1 MiB, WINDOW_SAFETY 3 → 2. The flag-off parity review caught them.

## Over-fetch

Over-fetch (bytes fetched ÷ bytes delivered) fell from 10.4× to about 1.4–1.6× with the old scheduler at 12 readers. The fair-share
versions reached about 1.24–1.34×, but at half the throughput.
