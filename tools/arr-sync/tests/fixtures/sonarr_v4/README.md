# Sonarr v4 API fixtures

**Episode fixtures are hand-written, not recordings.** `episodes_disk.json`,
`episodes_nzb.json` and `episodefiles_disk.json` were written to the Sonarr v4
`EpisodeResource` and `EpisodeFileResource` shape, for Breaking Bad only
(disk series 1, nzb series 4), to exercise the per-episode rule. They have not
been checked against a live Sonarr. Replace them with a dump from a v4 instance
(`GET /api/v3/episode?seriesId=…` and `/episodefile?seriesId=…`) when one is
available; the tests must keep passing unchanged.

The four series and tag files below are verbatim recordings of `GET /api/v3/series` and
`GET /api/v3/tag` from two throwaway **Sonarr 4.0.20.3014** instances
(`lscr.io/linuxserver/sonarr:latest`, 2026-11-19), not hand-built payloads. Every
field v4 returns is kept, so a `PUT /api/v3/series/{id}` built from one of these
objects carries a complete `SeriesResource`.

Nothing from a real library is here. The recording instances were empty
containers: the shows are public TVDB entries added through
`/api/v3/series/lookup?term=tvdb:<id>`, and the episode files behind
`statistics` were two-second generated clips (`ffmpeg -f lavfi testsrc` +
`sine`) written into `Season 01` and imported with a `RescanSeries` command.
The library data is therefore real in shape and genuinely indexed, while the
media itself is synthetic. Paths are the containers' own `/tv` root folder.

## The recorded pair

Both instances hold the same three tags, created in this order, so ids agree:
`owner:disk` = 1, `owner:nzb` = 2, `tv` = 3.

| File | Instance | Series (local id, TVDB id, tags, files) |
|---|---|---|
| `series_disk.json` | sonarr-disk | Breaking Bad (1, 81189, `[]`, 3 files) · The Expanse (2, 280619, `[owner:nzb]`, 2) · Fringe (3, 82066, `[tv]`, 1) · Dark (4, 334824, `[owner:disk]`, 2) |
| `series_nzb.json` | sonarr-nzb | Severance (1, 371980, `[tv]`, 0) · Foundation (2, 366972, `[owner:disk]`, 0, unmonitored) · Silo (3, 403245, `[owner:nzb]`, 0) · Breaking Bad (4, 81189, `[owner:nzb]`, 0) |
| `tags_disk.json` | sonarr-disk | the three tags above |
| `tags_nzb.json` | sonarr-nzb | the three tags above |

The two instances number their series independently, so Breaking Bad is disk
id 1 and nzb id 4: it is the same series only because `tvdbId` matches. That is
the cross-instance identity rule under test. The shared series is now kept on
both sides; `test_apply_never_deletes_or_updates_the_shared_series` checks that
nothing is written to either copy.

The pair covers one case each: a series on both sides (3 files against 0; kept), a
disk series carrying the other side's stale tag, a disk series untagged apart
from `tv`, an already-owned disk series, an nzb-only series, an nzb series
carrying the disk tag while unmonitored, and an already-owned nzb series.

## Re-recording

Run two Sonarr v4 containers, add a root folder, create the three tags, add the
series through the lookup endpoint with the tags above, import a couple of
generated episodes per disk-side series, then dump the endpoints unmodified:

```bash
curl -s "$BASE/api/v3/series" -H "X-Api-Key: $KEY" | jq . > series_disk.json
curl -s "$BASE/api/v3/tag"    -H "X-Api-Key: $KEY" | jq . > tags_disk.json
```

`jq .` only reformats; it must not filter. A fixture that drops fields is what
this recording replaced.
