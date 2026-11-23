# NNTP clients, nntp-proxy and providers

> **Superseded where it overlaps by [`docs/current/`](../../current/).** Written 2026-11-23 as a maintainer handover; kept as history. Where this page and `docs/current/` disagree, `docs/current/` wins (production has moved on from the `63287433` pin described here).

## Clients under test (all behind the same article-source trait)

| Client | Source @ rev | How nzbvfs uses it | Code |
| --- | --- | --- | --- |
| Atlas | `Appz4Fun/Atlas` @ d162ce18 (`zip`) | One `atlas::nntp::Pool` per server (`Pool::new(&[server])`, Atlas `src/nntp.rs:2372`). `background_read(id, max, BackgroundRead::Raw)` (`src/nntp.rs:3192`, `:3271`) with `with_body_patience(ZERO)` and `with_body_tries(deadline, 0)` (`:2667`, `:2675`). Raw ARTICLE because the BODY path drops the `=ypart` extents. | `crates/nzbvfs-article/src/atlas.rs:105-154` |
| a4f-nntp | `Appz4Fun/a4f-nntp` @ 69f818cb (our extract of RustyGet@959503c, async tokio wrapper) | `Pool::fetch_with` / `exists_with` (`src/pool.rs:84`, `:102`): a semaphore permit (`:70`, `:179`), reuse or open a connection (`:182-198`), one `BODY` per round trip (`src/conn.rs:174-179`), SIMD yEnc via nntmux-yenc | `crates/nzbvfs-article/src/a4f.rs` |
| nzb-nntp | `TheDancingDeveloper-org/rustnzb` `crates/nzb-nntp` @ 77c75d43 (v0.2.27; rustnzb's client) | Lanes: one connection plus a `Pipeline` (`src/pipeline.rs:44-64`) serving a shared queue, opened on demand up to the provider's connection count (`src/pool.rs:85-120`). Every 220 reply's message-id is checked against its request; a desync is an error, never bytes. | `crates/nzbvfs-article/src/nzb_nntp.rs:14-32` |

## Results (12 readers × 32 MiB, cold, depth 1 unless noted)

| Client / path | 1 reader | 12 readers delivered | Slowest | Fetched | Per article |
| --- | --- | --- | --- | --- | --- |
| Atlas / proxy 120 | 10.4 MiB/s | 12.9 MiB/s | 1.07 | 32 MB/s | 1.26 s |
| a4f / proxy 120 | 12.9 | 17.7 | 1.47 | 44 | 0.97 s |
| nzb-nntp / proxy 120 | 6.3 | 26.0 | 2.16 | 57 | 1.17 s |
| nzb-nntp / proxy 120 / depth 4 | 5.7 | 14.0 | 1.16 | 32 | 3.01 s |
| nzb-nntp / proxy 120 / depth 8 | 3.0 | 7.5 | 0.63 | 16 | 6.04 s |

The controlled re-run (59 connections on both paths, fresh offsets, alternated) put **nzb-nntp and a4f close together**
through the proxy (17–23 vs 17–20 MiB/s), both well ahead of Atlas. The 2× gap in the first table was partly run order.
Production runs nzb-nntp depth 1. a4f remains a credible choice and has the lowest per-article latency.

## nntp-proxy

- `xbmc4lyfe/nntp-proxy` @ e19d097, built by nzbvfs CI (`.github/workflows/image.yml:194-203`), mode `hybrid`.
- Caps are 80% of each provider allowance: 80, 80, 40 and 36 connections, 236 in total.
- **It is not a throughput bug.** Under controlled conditions the proxy matched or beat direct connections.
- It keeps about 200 warm, authenticated connections, so there are no per-article handshakes.
- All four backends are in **tier 0**, so articles spread by connection cap and about a third come from EU/US servers.

## Providers and regions (Frugal, from Node B in Australia)

| Backend | Server | Round trip | Cap | Share of bytes | Avg first byte |
| --- | --- | --- | --- | --- | --- |
| nzbvfs-0 | aunews | 17 ms | 80 | 35% | 0.89 s |
| nzbvfs-1 | asnews | 116 ms | 80 | 33% | 0.87 s |
| nzbvfs-2 | eunews | 261 ms | 40 | 16% | 0.74 s |
| nzbvfs-3 | bonus (US) | 274 ms | 36 | 17% | 0.72 s |

**First byte is not driven by distance**: it is server-side lookup time. Distance probably lengthens each article's
transfer instead. The proxy has no per-backend total-time metric, so that is unconfirmed. Per G4 (out of the box) we don't plan to
hand-tier servers by region. Automatic weighting by measured delivered rate is an open question.

## Reference point

rustnzb downloads at 45–92 MB/s (typically about 70) on the same host, providers and budget, with nzb-nntp at pipelining depth 4.
Our depth-4 runs were slower, so its speed likely comes from connection use and scheduling rather than pipelining.
