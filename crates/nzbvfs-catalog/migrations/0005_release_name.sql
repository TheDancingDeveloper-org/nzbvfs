-- The release a member belongs to, by the name SABnzbd reports for it: the
-- release directory chosen at intake (WI-4486). It is stored rather than read
-- from the path, because the path is not a stable release name. A season pack
-- keeps its files under `Season 1/`, and an import renames the path.
--
-- NULL on rows written before this migration; readers fall back to the
-- directory the member sits in for those.
ALTER TABLE members ADD COLUMN release_name TEXT;
