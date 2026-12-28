-- GH-169: the folder a title was last published under. A folder's name was
-- only known while something in it was bound, so a title whose last release
-- left the feed came back under whatever its next release was called, and Plex
-- kept a dead path. Rows outlive their bindings; one per title key.
CREATE TABLE ready_title_dirs (
    title_key TEXT PRIMARY KEY,
    dir TEXT NOT NULL
);

-- Remember what is published now. Where a title has several folders, the one
-- with the most files (then the shortest name) is its folder, as in
-- `ready_title_dir`.
INSERT OR IGNORE INTO ready_title_dirs (title_key, dir)
SELECT title_key, dir FROM (
    SELECT title_key, dir, COUNT(*) AS files FROM (
        SELECT title_key,
               root || substr(rest, 1, instr(rest, '/') - 1) AS dir
        FROM (
            SELECT title_key, '/Movies/' AS root, substr(path, 9) AS rest
            FROM ready_slots WHERE substr(path, 1, 8) = '/Movies/'
            UNION ALL
            SELECT title_key, '/TV/' AS root, substr(path, 5) AS rest
            FROM ready_slots WHERE substr(path, 1, 4) = '/TV/'
        )
        WHERE instr(rest, '/') > 1
    )
    GROUP BY title_key, dir
)
ORDER BY title_key, files DESC, length(dir), dir;
