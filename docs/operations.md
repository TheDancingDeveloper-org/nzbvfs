# Operations

How to run the nzbvfs MVP1 stack on Node B, verify it, and roll it back. The
layout rule and the traps behind it are in `design/mvp1-design.md` §3.5 and
the POC overview §6–7; this page is the operator-facing half.

## The layout rule

The SAB `complete_dir`, `sonarr-nzb`'s root folder and Plex's library must all
be **the same mount**: `/mnt/data3/TV3/nzbvfs` on the host, `/mnt/TV3/nzbvfs`
inside the nzbvfs container and `/mnt/vfs` inside `sonarr-nzb`. Import is then
a rename inside one filesystem, so Sonarr never copies a release and Plex
never waits for one.

Anything that breaks that — a second root, a hardlink import, a bind mount of a
subdirectory under a different parent — turns every import back into a full
copy. Keep the three paths on one mount.

## The *arr write probe

The mount is read-only: a `create`, `open(O_WRONLY)`, `write` or `setattr` on
a catalogue path returns `EROFS`. The one exception is the root-folder probe
Sonarr, Radarr and Prowlarr run when a folder is added: each writes
`<app>_write_test.txt` into the folder it is checking and unlinks it again.
Those three names are accepted into an in-memory buffer capped at 64 KiB and
dropped on `unlink`; nothing is written to the store and no other name is
writable. Without it the apps report the folder as "not writable by user
'abc'" even though the import rename works.

## Start order

1. The nzbvfs stack (`personal/nzbvfs` in the ops repo) comes up first: it
   creates the FUSE mount at `/mnt/data3/TV3/nzbvfs` and serves the SAB API on
   `192.168.1.75:8085`.
2. `sonarr-nzb` (`apps/personal-arr/sonarr-nzb.yaml`) comes second. It mounts
   the catalogue with `mountPropagation: HostToContainer`, so it must be
   scheduled after the mount exists; it retries a missing path on its own.
3. Plex needs one restart after the mount appears, because its bind of
   `/mnt/data3/TV3` was created before the submount existed.

The stack must not be started on a host whose `/mnt/data3/TV3/nzbvfs` is some
other filesystem (an rclone or network mount). The container mounts FUSE on
that path, and docker will refuse the bind or, worse, hide the other tree.

## Verification

```sh
# the mount is the nzbvfs FUSE filesystem, not a stale one
ssh winrarhost 'mount | grep /mnt/data3/TV3/nzbvfs'

# the API answers
curl -s http://192.168.1.75:8085/health
curl -s 'http://192.168.1.75:8085/api?mode=version&output=json'

# the catalogue is visible from the Sonarr side
kubectl -n personal-arr exec deploy/sonarr-nzb -- ls /mnt/vfs/complete

# Plex sees the same tree, as its own uid
docker exec -u abc plex ls /mnt/TV3/nzbvfs
```

`/metrics` reports repair and read counters; see the N11 section of the design
for what each counter means.

## Rollback

1. Stop the stack. The container unmounts on SIGTERM; if it was killed, the
   next start clears the stale mount by itself.
2. Scale `sonarr-nzb` to zero so it stops holding config SQLite and the mount.
3. Restart Plex again so its view falls back to the plain directory.
4. Nothing in `/mnt/data3/TV3/nzbvfs` is data of record: the catalogue is
   `/mnt/4tnvme/nzbvfs/state/catalogue.sqlite` and the decoded cache is
   `/mnt/4tnvme/nzbvfs/cache`. Both survive a stack stop.

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| `mount path … is not a directory`, container restarts | a previous container was killed and left a stale FUSE mount | the current image clears it on start; if an older image is deployed, `fusermount3 -uz /mnt/data3/TV3/nzbvfs` as uid 1000 |
| `stat /mnt/data3/TV3/nzbvfs: permission denied` at start | another FUSE mount owned by a different uid occupies the path | unmount it as its owner, then start the stack |
| Sonarr "import failed", destination on a different device | the layout rule above is broken | point the root folder at the mount |
| Plex shows an empty `nzbvfs/` | Plex started before the mount | restart Plex |
| `arr-sync: SONARR_…_API_KEY is required` | the stack environment has no key for that Sonarr | copy the key from the instance's `config.xml` into the stack environment |

## Password-protected releases

nzbvfs serves stored RAR5 releases protected with `rar -p` (member data
encrypted) or `rar -hp` (headers encrypted too). The password comes from the
NZB head, `<meta type="password">…</meta>`, which indexers fill in; there is
nothing to configure.

- No password in the NZB: intake fails with `Unsupported` (`… the NZB carries
  no password`) and the grab is failed, as for any unsupported release.
- Wrong password: intake fails with `InvalidLayout` (`RAR5 password does not
  match the archive`). Retrying will not help.
- A wrong password is refused by the archive's password-check value. That
  value is optional in the format; when an archived set omits it (unrar always
  writes one), a wrong password is not caught at intake and the reads return
  the wrong bytes instead of an error. Such a set should be re-grabbed.
- An encrypted set probes the head of every volume, not just the first, second
  and last. The member is one CBC stream across volumes; the layout keeps each
  volume's chaining value (the previous volume's last ciphertext block) so a
  read never leaves its own volume.
- Reads decrypt only the 16-byte blocks they cover, plus the block before, so
  a seek costs the same as on a plain release.
- RAR4 encryption and compressed members stay unsupported.

The stored layout (format version 3) keeps only the KDF inputs — the salt and
the iteration count — plus the archive's public password-check value. It never
holds the derived key. A restart re-derives the key from the password in the
stored NZB, once per release: the catalogue row keeps both halves, so a reopen
needs no NNTP and nothing typed in. A wrong or missing password is refused
against the check value rather than served as garbage.

The stored NZB still carries the password in plain text and the catalogue file
is `0600`, so treat a catalogue backup as secret. Layouts written by older
builds still load: a version 1 layout describes a plain release, and a version
2 layout has the key it stored ignored and re-derived the same way.

## Secrets

The stack environment is the only place credentials live: `NZBVFS_USENET_SERVERS`
(JSON array), `NZBVFS_API_KEY`, and the two Sonarr keys, all from Infisical
`apps/prod`. Nothing secret belongs in this repository or in the compose file.
