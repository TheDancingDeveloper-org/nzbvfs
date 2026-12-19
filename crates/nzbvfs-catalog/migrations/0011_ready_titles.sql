-- WI-5816: one ready slot per title. A feed that lists releases (not titles),
-- such as nzb-explorer, can offer several healthy releases of one film or
-- episode. Every one is kept here as a candidate; the syncer binds the best
-- one at the title's path and keeps the rest as ranked standbys.

-- One release offered for a title. `slot` is the upstream slot (the release
-- id); `title_key` names the title (`movie:tmdb:N`, `tv:tvdb:N`, ...) and
-- `episode` the episode within it (`S01E02`, empty for a movie), so a title's
-- candidates are the rows sharing both. `item_json` is the upstream item.
CREATE TABLE ready_candidates (
    slot TEXT PRIMARY KEY,
    title_key TEXT NOT NULL,
    episode TEXT NOT NULL DEFAULT '',
    item_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX ready_candidates_title ON ready_candidates(title_key, episode);

-- External ids the feed has shown to name one title: a release carrying both
-- an imdb and a tmdb id links `imdb:tt...` to `tmdb:N`, so imdb-only and
-- tmdb-only releases of one film share a key.
CREATE TABLE ready_id_links (
    media TEXT NOT NULL,
    alias TEXT NOT NULL,
    canonical TEXT NOT NULL,
    PRIMARY KEY (media, alias)
);
