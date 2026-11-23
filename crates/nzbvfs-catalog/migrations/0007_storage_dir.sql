-- WI-4513: the job's storage directory as SABnzbd reports it in history,
-- fixed at intake. It is stored rather than derived from the member path,
-- because an import moves the member (into /library) and the derivation then
-- names a directory that never existed.
--
-- NULL on rows written before this migration. Readers derive the directory
-- from the path for those while the member is still in place, and treat a
-- member that has left the release directory as imported.
ALTER TABLE members ADD COLUMN storage_dir TEXT;
