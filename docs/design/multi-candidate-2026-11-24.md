# Multi-candidate availability and the arr-role pivot

Status: scoped, stage 1 approved, not started. Raised by the operator on 2026-11-24. Parent
work item: WI-4572. This doc extends `product-target-2026-11-24.md` and
proposes an amendment to its decision D1.

## 1. Goal

Maximise the chance that an episode or movie plays. nzbvfs keeps several
candidate releases for each one and falls down the list when a candidate
fails. A candidate costs only an NZB and a health record, because nothing is
downloaded.

The operator's requirements:

- (a) A user adds a show or movie much as in Sonarr/Radarr.
- (b) A user sets a minimum and maximum quality, compatible with
  Sonarr/Radarr quality profiles.
- (c) Prowlarr is the search interface.
- Flow: a search runs, Prowlarr returns results, nzbvfs captures every
  candidate inside the quality range and language, and indexes them.

## 2. What Plex allows

Plex ties a library item to one file and analyses it once (size, duration,
streams, container index). The client (direct play) and the transcoder both
read by byte offset. Bytes of a different encode at the same offsets are
garbage, and Plex has no way to be told "continue at 23:10 on another file".
So a mid-stream swap is invisible only between byte-identical copies.

NeNeTeePee-Stream-Kodi can switch mid-playback because it owns the player and
a stream proxy, and even it switches only to an alternate with the "same
length, matching sampled fingerprints".

Failover tiers, in order of value:

| Tier | Between | When | What the viewer sees |
|---|---|---|---|
| 1 | Sibling postings of the same release (same inner file) | Mid-stream, per missing article | Nothing |
| 2 | Different releases | While nobody plays the item | Nothing; Plex re-analyses one item |
| 3 | Different releases | After a read fails for good | An error; pressing play resumes at the same time |

Not planned: a live remux so sources could switch at keyframes (a transcoder
behind a fixed-size file), and exposing candidates as Plex "versions" (Plex
does not fall between versions by itself).

## 3. Decision: D1 amended for stage 1

D1 said nzbvfs has "no indexer search, metadata or quality logic of its own".
This work needs search and quality filtering.

**Decided by the operator on 2026-11-24 (Q1, WI-4573): amend D1 for stage 1
only.** Sonarr/Radarr stay and own the library. nzbvfs searches Prowlarr
itself and filters by the arr's quality profile, read-only towards the arrs.
Full replacement (stage 2) stays parked. Rejected: replacing the arrs now;
keeping D1 unchanged (candidates only from what Sonarr grabs).

## 4. Stages

**Stage 1, stream M.** Sonarr/Radarr still decide what is wanted and hold the
quality profiles. nzbvfs reads them (GET only, nzb instances), searches
Prowlarr itself, keeps candidate sets and does tiers 1–3. Everything sits
behind `candidates.enabled`, default off, off means absent (the D7 rule).
The collector has its own ladder: off, dry-run, apply.

**Stage 2, stream N.** Native add-a-show/movie, metadata and monitoring. One
design item (N1) only, parked until stage 1's report (M9).

## 5. Design points

- **Slot and candidates.** A slot is one episode or movie and owns the
  library path. It has ranked candidates, exactly one active. A candidate is
  either ingested or "remembered" (a search result kept for a later grab).
- **Siblings.** Two candidates are siblings when size and N sampled hashes of
  the main inner file match. Siblings that reference the same article
  message-ids are the same posting and add nothing.
- **Tier 1.** The engine maps a byte range of the inner file onto the
  sibling's articles and serves it when the active candidate's article is
  missing everywhere. One sample is re-verified before the first use.
- **Tiers 2 and 3.** The existing suspect re-check and audit drive demotion.
  A slot open by a stream is never swapped. After a promotion nzbvfs issues
  the smallest Plex refresh for that item and asks the nzb arr to rescan,
  under the sync ladder's write gate.
- **Grab budget.** Indexers cap API hits and grabs. The collector grabs K−1
  diverse backups (different poster, indexer, group, age) and remembers the
  rest. K comes from the M0a spike.
- **Quality.** A release-name parser maps onto Sonarr/Radarr quality names, so
  an arr profile applies as-is. Custom formats are out of scope in stage 1 and
  are the main compatibility gap.

## 6. Error cases

- Sibling turns out not to be identical: relation removed, read fails as today.
- Every candidate exhausted: the slot reports Failed and the arr re-grabs.
- Indexer budget spent: typed error, no sleep, collector stops for the day.
- Flag turned off: active candidates keep serving; no search, no promotion.
- Promotion while the arr write gate is off: no arr call; the arr's file
  record is stale until the gate opens.

## 7. Work items

| Ref | Item | Depends on |
|---|---|---|
| WI-4573 | Q1 Decision: amend D1 | |
| WI-4574 | M0a Spike: how often siblings and alternates exist (200 items) | |
| WI-4575 | M0b Spike: Plex behaviour when the file behind a path changes | |
| WI-4576 | M1 Catalogue: candidate sets and the flag | Q1 |
| WI-4577 | M2 Same-release fingerprint and sibling groups | M1 |
| WI-4578 | M3 Engine: mid-read sibling fallback (tier 1) | M2 |
| WI-4579 | M4 Promotion (tiers 2 and 3) | M1, M0b |
| WI-4580 | M5 Prowlarr client crate with budgets | Q1 |
| WI-4581 | M6 Release parser and quality filter | Q1, M0a |
| WI-4582 | M7 Candidate collector | M1, M5, M6 |
| WI-4583 | M8 GUI and status API | M1 |
| WI-4584 | M9 Two-week availability report | M3, M4, M7 |
| WI-4585 | N1 Design: native add/monitor, NGMS reuse survey (parked, p4) | |

Can start now: M0a, M0b. After Q1: M1, M5, M6 in parallel (different crates).
M3 is reviewed by Opus (data integrity of served bytes).

## 8. Not verified

- How often true sibling postings exist (M0a). If rare, tier 1 is worth
  little and M2/M3 should be dropped.
- That Plex re-analyses a changed file from a per-item call and keeps resume
  position (M0b).
- That Sonarr accepts a rescan when the file behind an imported path changes
  size and quality (checked in M4).
- NGMS (StackArr) code has not been read; its reuse value is part of N1. It
  has been quiet since 2026-09-07 and its CI fails on head.
- NeNeTeePee-Stream-Kodi was read from its README only.

## 9. Constraints

No writes to the legacy Sonarr/Radarr. Never restart Plex without an operator
window. Production images only from CI.
