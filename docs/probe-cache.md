# Probe cache (WI-4498)

At intake (`Engine::open_named`) the engine reads, once, the byte ranges a
media probe reads and stores them in a small probe cache; later reads that fall
wholly inside a stored range (FUSE and nzbvfs-http both go through
`Member::read_at`) are served without fetching an article.

- **Ranges.** Head (512 KiB), tail (128 KiB), plus container index: Matroska
  SeekHead/Info/Tracks/Cues/Tags/Chapters (Cues located through the SeekHead)
  and MP4 box headers with `ftyp`/`moov` in full. `ffprobe` is **not** run and
  is not in the image; the in-tree parser (`nzbvfs-engine/src/probe.rs`) records
  the ranges instead, so no Dockerfile change is needed.
- **Bounds.** At most `NZBVFS_PROBE_MEMBER_KIB` per member (default 2048) and
  `NZBVFS_PROBE_TOTAL_MIB` overall (default 4096; `0` disables). Least recently
  used members are evicted. Separate from the segment cache, so streaming never
  evicts it. Startup logs the expected disk use (about 1 MiB per ready member).
- **Location.** `NZBVFS_PROBE_DIR`, default `probe-cache/` beside the catalogue;
  one file per member, written atomically, index reloaded on start.
- **Limits.** A read only hits when one stored range covers all of it, so a
  kernel readahead larger than the stored range falls through to articles.
  Releases catalogued before this change have no record until re-imported.
