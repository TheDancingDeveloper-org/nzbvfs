# nzbvfs

Usenet releases as ordinary files: a SABnzbd-compatible intake and a native
FUSE mount that streams articles on demand, so Plex reads them like any other
media.

## Status

`incubating` — MVP1 in progress. Design: `design/mvp1-design.md`. Current
state, evidence and the open queue: `docs/handover/2026-11-23/README.md`
(maintainer handover: requirements, architecture, performance history, open questions).

## Layout

| Path | What it is |
| --- | --- |
| `crates/nzbvfs-nzb` | NZB parsing into a release of articles |
| `crates/nzbvfs-article` | article fetch over `atlas::nntp`, yEnc decode, PAR2 repair |
| `crates/nzbvfs-engine` | archive layouts, seekable members, open/read |
| `crates/nzbvfs-cache` | decoded-segment cache and readahead |
| `crates/nzbvfs-catalog` | sqlite catalogue of titles, releases and members |
| `crates/nzbvfs-fuse` | the FUSE filesystem served over the catalogue |
| `crates/nzbvfs-sab` | SABnzbd-compatible API for Sonarr and Radarr |
| `crates/nzbvfs` | the binary that wires them together |
| `tools/arr-sync` | per-series ownership between two Sonarr instances |

## Running it

The stack runs on Node B through the ops repo (`personal/nzbvfs`) and Komodo;
`docs/operations.md` covers the start order, verification and rollback, and
`docs/perf.md` records measured behaviour against the POC numbers.

The one rule that is easy to break: the SAB complete directory, Sonarr's root
folder and Plex's library path must all be the same mount, so import is a
rename rather than a copy.

## Building

```sh
cargo test --workspace      # unit, fixture and FUSE tests, no network
cargo build --release -p nzbvfs
```

The toolchain is pinned in `rust-toolchain.toml` (1.100.0) because Atlas is
edition 2024 and must be built with the same compiler. Atlas and par-rs are
pinned revisions in `Cargo.toml`; a feature branch never moves them.
