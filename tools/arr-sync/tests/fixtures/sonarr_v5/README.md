# Sonarr v5 API fixtures

Recorded with GET requests from two throwaway **Sonarr 5.0.0.2941** containers
(`linuxserver/sonarr`, 2026-11-25) run as pods in a temporary k8s namespace and
deleted afterwards. The dumps are unmodified `GET /api/v3/...` output, only
reformatted with `jq .`. No real arr was written to, and no real library is
involved: the shows are public TVDB entries added through
`/api/v3/series/lookup?term=tvdb:<id>`, and the episode files are 64 KiB random
placeholder files rescanned with `RescanSeries`. Hostnames and API keys do not
appear in the data (the key of the throwaway containers was a fixed dummy).

Same payload set and series layout as `../sonarr_v4/`, except:

- The episode and episodefile files are real recordings (v4's are hand-written).
  `episodes_*.json` are `GET /api/v3/episode?seriesId=1` (disk) and `?seriesId=4`
  (nzb); `episodefiles_disk.json` is `GET /api/v3/episodefile?seriesId=1`.
- Tags are `owner-disk` = 1, `owner-nzb` = 2, `tv` = 3 (see difference 1).

## v4 vs v5 differences seen on /api/v3

1. `POST /api/v3/tag` rejects `owner:disk`: "Allowed characters a-z, 0-9 and -"
   (regex `^[a-z0-9-]+$`). The v4 fixtures carry `owner:*` labels, so tag labels
   with a colon cannot be created on v5. The v5 recording uses `owner-disk` and
   `owner-nzb`. Anything that creates or matches the colon labels needs this
   handled.
2. `GET /series` adds fields: `cleanOriginalTitle`, `language`, `originalTitle`,
   `seasonType`, `seasonTypes`, `translations`; it drops `previousAiring`.
3. `GET /episode` drops `absoluteEpisodeNumber` (when empty) and `finaleType`
   (when empty); no field the arr client reads changed.
4. `GET /episodefile`: same field set as v4 apart from `releaseGroup` and
   `sceneName`, which are absent when empty.
5. `GET /system/status` reports `version` `5.0.0.2941`, `appName` `Sonarr`.
6. `/api/v3` still serves all of the above; no path changed.

Not checked: write endpoints (by design), `/history`, `/config/mediamanagement`
(moved to `/api/v5/settings/mediamanagement` in v5, see WI-4537 comments).
