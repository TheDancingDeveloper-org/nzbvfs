# nzbvfs: MVP1 decision record (2026-11-18)

Source POC: `~/Working/scratch-nzbvfs-plex/POC-OVERVIEW.md` (Go bridge on Ether,
verified end to end on Node B). nzbvfs is its reimplementation on Atlas.

## Findings that shaped the decisions

- Atlas (https://github.com/Appz4Fun/Atlas) is Rust, GPL-3.0-only, a binary
  crate with a public `lib.rs`. Pin: `31a87c43536602bfecd7203ea8bb146134edf6f7`
  (2026-11-17). Rust toolchain 1.100, edition 2024.
- Atlas gives us: NNTP pool (`src/nntp.rs`: health, bans, hedging, token
  buckets, TLS), yEnc (`nntmux-yenc` + `docs/research/yenc-header-forensics`),
  RAR4/RAR5/7z/ZIP header parsing (`src/archive/`), ranged reads of files posted
  whole (`src/archive/ranged.rs`, zipview), PAR2 via `par_rs` (`src/parity.rs`:
  inspect, inventory, CRC algebra, verify, usable recovery count).
- Atlas does NOT give us: NZB -> seekable member across split RAR volumes,
  a decoded-segment cache, readahead, or PAR2 block reconstruction. Ether did.
  That streaming engine is the main new build.
- Plex runs as Docker container `plex` on Node B (`winrarhost`, 100.92.54.45),
  not on k3s. The k3s node `winrarhost1` (100.100.75.109) is a different
  machine. Node B has `/dev/fuse` 0666 and `user_allow_other` in fuse.conf.
- Linking Atlas as a crate makes nzbvfs GPL-3.0.

## Decisions (operator, 2026-11-18)

1. Core: new Rust crate depending on Atlas by pinned git rev, using its nntp,
   yenc, archive and parity modules. We write the seekable-member engine,
   segment cache and readahead.
2. Intake: nzbvfs emulates the SABnzbd API as a download client. Sonarr/Radarr
   push the NZB; nzbvfs opens it and reports complete with a path in the mount.
3. Plex surface: native FUSE in Rust. One container with `/dev/fuse` and
   `SYS_ADMIN`; mount before (re)starting Plex so the recursive bind picks it up
   (POC §7). WebDAV kept only as an optional debug surface.
4. Ownership: per series / per movie. A title lives in the on-disk instance or
   the nzbvfs instance, never both. The Python sync service prevents double-adds
   and mirrors monitored state between the two Sonarrs (and later Radarrs).
5. Self-healing: phase 1 = provider failover, retries, hedging, CRC verification
   against yEnc/PAR2 metadata, clear errors. Phase 2 (MVP1 milestone 2) =
   in-stream PAR2 block repair using par-rs (Atlas's pinned rev 4e91c872
   already has `repair_slices` and a streaming repair API).
6. Home: new PRIVATE GitHub repo (GPL-3.0), own Vogt project, graft line,
   standard delivery process.
7. Deploy: Docker compose stack on Node B via the ops repo and Komodo, beside
   the `plex` stack. Mount under `/mnt/data3/TV3/nzbvfs`, segment cache on
   `/mnt/4tnvme/nzbvfs/cache`. Provider credentials from Infisical at deploy.
8. Scope: TV via Sonarr v4 first; Radarr follows within MVP1.
9. Sync service in Python (may not be kept long term).
10. Dependency rule: Atlas's dependencies first where feasible; the estate's
    own crates (nzbdav-rs, rust-par2, rust-yenc-simd, nzb-nntp) are reference
    only (operator, 2026-11-18).

Design: `~/Working/notes/nzbvfs-design-2026-11-18.md`.

## Open points for the design doc (not blocking)

- Sonarr import on a read-only vfs: Sonarr completes an import by moving or
  hardlinking the file into the library root. The vfs must accept
  metadata-only rename/move within the mount, or the mount itself must be the
  library root so no move is needed. Decide in design.
- Lazy open with a bounded LRU of open sources (POC §10.2) is a must, not a
  nice-to-have, once Sonarr can add hundreds of titles.
- Size invariant check at open: cross-check member size against `=ypart`
  extents (POC §6, §10.4). Hard error, never a silent mismatch.
- Build the no-network fixture first (mock NNTP + NZB generator, POC §4.5).
- Atlas pulls heavy deps (ratatui, symphonia, Postgres, media APIs). Check
  whether features can trim the build before accepting the full tree.
