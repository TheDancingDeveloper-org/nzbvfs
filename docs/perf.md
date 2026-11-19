# Performance

Measured behaviour of the MVP1 stack, beside the POC baseline. The POC is
`~/Working/scratch-nzbvfs-plex/POC-OVERVIEW.md` §8; the implementation is this
repository.

## Measurement, 2026-11-19

Stack `nzbvfs` on Node B, image
`ghcr.io/thedancingdeveloper-org/nzbvfs:main`, digest
`sha256:7f1a57c12b9186d9c2cf0db7cd037883d0ed723891ab53abe8ad3b8de25b1c7b`,
built from `8703802f76bf`. Source: *The Expanse* S06E03, 6854 segments, one
4.9 GB member. Method: `dd` on the host mount `/mnt/4tnvme/nzbvfs/mnt`, one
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

## What is known about the cause

From the source, not yet fixed:

1. Every decoded segment is `write_all` + `sync_all` in
   `crates/nzbvfs-cache/src/store.rs` — one fsync per ~740 KB article. The
   decoded cache is regenerable, not data of record.
2. Articles are fetched one at a time: `Volume::read_at` → `locate` →
   `fetch_with_repair` awaits each `Fetcher::get`; there is no concurrency in
   cache, engine or article.
3. `Readahead::after_read` plans a 4→64 MiB window, but nothing outside
   `readahead.rs` and its tests consumes the plan, so no prefetch is issued.
4. Provider pools allow 45–100 connections; one read uses one at a time.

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
