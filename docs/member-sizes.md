# Member sizes are exact decoded lengths (WI-4499)

A reported size that is slightly off hangs a client (too large) or truncates
the file and marks it watched (too small), so every size nzbvfs reports is the
decoded byte count, never an NZB or encoded-size estimate.

## Where a size comes from

| Container | Member size | Source |
|---|---|---|
| Plain | `last article's =ypart end` | yEnc `=ypart`, not `=ybegin size` and not the NZB `bytes` |
| RAR4/RAR5, stored | sum of every volume's data area | the RAR file headers, checked against the header's declared whole-member size |
| RAR5, encrypted | declared size, minus the last part's AES padding | header; refused if it is absent |
| 7z, stored | the 7z header's member size, checked against the packed stream and yEnc extents | 7z header |

The NZB's `encoded_bytes` is only a hint for which article to fetch first.

## First-fetch resolution

The size is resolved while the release is opened (`Engine::open`), before a
catalogue row can become `ready`. A first/last article fetch and the RAR head
probes happen there. Nothing reports a size earlier:

- `Catalog::mark_ready` stores the layout's `member.size` as the row size.
  Pending rows hold the NZB total as a placeholder, but `stat` and listings
  only return `ready` rows.
- A RAR set with more than two volumes probes the first, second and last
  volumes and assumes the unprobed middle volumes match volume 2. That
  assumption is only used when the first header declares the whole-member size
  and the sum agrees with it. When the header declares no size (RAR5
  "unpacked size unknown"), or the sum disagrees, every volume's head is
  walked, so a size is never a guess. Encrypted sets always walk every volume.

## Where it is reported

- FUSE `getattr`, and the size on an open handle.
- HTTP `Content-Length` (HEAD/GET), PROPFIND `getcontentlength`, and the total
  in a 206 `Content-Range` / 416 `bytes */N`.
- SAB history/queue `bytes` for ready members (sum of member sizes). A failed
  job reports the NZB's total, which is a job size, not a member size.
- Catalogue rows (`members.size`).

FUSE open and HTTP open refuse a row whose size differs from the layout's
member size instead of serving a size the reads cannot match.

## Tests

`nzbvfs-engine/tests/layouts.rs` (`wi4499_*`), `nzbvfs-http/tests/catalog_engine.rs`
and `nzbvfs-fuse/src/fs.rs` read each member to EOF on the fixture source and
assert bytes read equals the reported size, for plain, multi-part RAR4/RAR5,
hex-named volumes and a season pack. The FUSE test drives the in-crate
getattr/open path because `/dev/fuse` is not available in worker pods.

## Not supported

Archive volumes whose names carry no archive extension (a bare hex name) are
classified "other" by name and are not opened; this predates WI-4499.
