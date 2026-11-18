# Sonarr v4 API fixtures

These are recordings of Sonarr v4's `GET /api/v3/series` and `GET /api/v3/tag`
payloads, reduced to the fields arr-sync consumes. The envelope and field names
match the v4 `SeriesResource` and `TagResource` models (the v4 server serves
them under `/api/v3`).

Identifiers, titles, paths and statistics are synthetic so no library data is
carried in the repository; the shape, types and tag semantics are the recorded
shape. Tests feed these files to a fixture transport, so no live Sonarr is
contacted.

| File | Instance | Purpose |
|---|---|---|
| `series_disk.json` | sonarr-disk | conflict, stale tag, untagged, already owned |
| `series_nzb.json` | sonarr-nzb | same conflict, untagged, stale tag, already owned |
| `tags_disk.json` | sonarr-disk | `owner:disk`, `owner:nzb`, unrelated `tv` |
| `tags_nzb.json` | sonarr-nzb | the same tag table on the second instance |
