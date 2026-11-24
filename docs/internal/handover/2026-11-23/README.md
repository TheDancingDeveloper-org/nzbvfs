# nzbvfs maintainer handover, 2026-11-23

> **Superseded where it overlaps by [`docs/current/`](../../current/).** Written 2026-11-23 as a maintainer handover; kept as history. Where this page and `docs/current/` disagree, `docs/current/` wins (production has moved on from the `63287433` pin described here).

This is for the maintainer's review. It covers what nzbvfs is for, how it is built, what we tried in the
week to 2026-11-23, what worked and what didn't, and the open questions we'd value your view on. Earlier
snapshots, `docs/handover-2026-11-19.md` and `-19b.md`, cover the MVP1 build-up. This set supersedes them for
current state.

| Doc | What it covers |
| --- | --- |
| [requirements.md](requirements.md) | The operator's goals and hard constraints (12 streams, all-in-one app, NZBs only, out of the box) |
| [architecture.md](architecture.md) | Crates, data path from NZB to Plex, the deployment today and the direction (HTTP/WebDAV plus rclone) |
| [performance-history.md](performance-history.md) | Every throughput attempt, with numbers: what helped, what regressed, what was rolled back |
| [nntp-and-proxy.md](nntp-and-proxy.md) | The NNTP client A/B (Atlas, a4f-nntp, nzb-nntp), nntp-proxy findings, provider latency and regions |
| [operations-and-testing.md](operations-and-testing.md) | How changes land, deploy and roll back; the bench harness; the review gates we use |
| [open-questions.md](open-questions.md) | What we'd like you to look at, in priority order |

## State in one paragraph

Production (Node B, ops `personal/nzbvfs`) runs **63287433**:
- nzb-nntp article client at depth 1, through nntp-proxy;
- prefetch concurrency 192, read-ahead window 64 MiB;
- auditor on, arr-sync in dry-run.

One cold reader gets about 3–9 MiB/s. Twelve cold readers get about 30–42 MiB/s in total, with the slowest stream at about 2.5–3.6 MiB/s. That falls short of the 12 × 2160p target.

Since 63287433, `main` has gained:
- exact member sizes, including a multi-part RAR fix (WI-4499);
- a probe-range cache filled at intake (WI-4498);
- an HTTP/WebDAV read-only POC behind a flag (WI-4500);
- a fair-share fetch scheduler (WI-4497). It **regressed real throughput twice**, so it is now behind `NZBVFS_FAIR_SHARE`, default off. Off reproduces 63287433's scheduling exactly.

The next deploy ships those fixes with fair share off, after an A/B confirms parity.

## Where the code and evidence are

- **Code:** `TheDancingDeveloper-org/nzbvfs` `main`. Work lands on the graft line `backlog-1` and reaches `main` in reviewed batch PRs.
- **Work items** (Vogt, project `nzbvfs`):
  - WI-4485, WI-4490, WI-4497: throughput;
  - WI-4493, WI-4496: NNTP client A/B;
  - WI-4498: probe cache;
  - WI-4499: exact sizes;
  - WI-4500: HTTP serving.
  Each has the measured tables in its comments.
- **Client and proxy audit with code references:** `nntp-and-proxy.md` (here). The longer working copy is `vogt-estate/notes/nzbvfs-nntp-client-audit-2026-11-22.md`.
