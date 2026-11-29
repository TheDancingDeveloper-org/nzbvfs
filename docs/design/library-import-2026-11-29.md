# Library import: mirror the existing library into the nzb arrs

Date: 2026-11-29. Decided with the operator. Status: target design, not yet implemented. Work item: WI-4936 (parent WI-4535). Extends [`product-target-2026-11-24.md`](product-target-2026-11-24.md) §4.2 and §4.6.

## 1. Problem

In existing-library mode, the nzb Sonarr and Radarr start empty. Nothing in nzbvfs fills them. The probe only adds a few episodes a day, and only for Sonarr. An "add everything" through the arrs' own import lists would be undone by ownership: an episode or movie monitored on both instances, with a file on disk, gets unmonitored on nzb.

## 2. Decisions (operator, 2026-11-29)

| # | Decision |
|---|---|
| L1 | The import makes a **streamable mirror**. Every disk title also exists on the nzb arr. Disk keeps its files and is never written (the disk gate stays closed). |
| L2 | Mirrored titles are a **mirror set** recorded in the catalogue. The ownership planner skips them, the same way it skips probes. Every other title keeps the one-owner rule. |
| L3 | Mirroring **continues**. A mirrored series stays monitored on nzb, so new episodes arrive on both sides. A "follow new" setting also mirrors titles added to disk later. |
| L4 | Entries are added **without searching**. Searches then run up to a **daily cap**, with progress kept in the catalogue and resumed after a restart. The caps can be changed in the GUI (Settings and Sync pages). |
| L5 | It lives **in Rust, beside the settings copy** (`nzbvfs-sync`, `nzbvfs-arr`). It runs on request, is idempotent, and sits behind the sync master flag. The Python sidecar gets no import work (D6). |
| L6 | **Quality profiles map by name** from disk to the profiles the settings copy (WI-4550) created. The root folder is the configured nzb library root. A title whose profile is missing is reported, not guessed. |
| L7 | **Plex sees mirrored titles twice.** The nzbvfs mount stays its own Plex library (D4). nzbvfs does not touch Plex. |

## 3. Shape

1. **Plan** (reads only): list the series and movies on disk, match them to the nzb instance by tvdb or tmdb id, and work out what is to add, already present, or blocked (missing profile).
2. **Add**: create the missing entries on nzb, monitored, with search off. Record each one in the mirror set before the next is added.
3. **Search**: each cycle, search the oldest pending mirror items, up to the remaining daily cap (counted per arr, per UTC day). Indexer budgets (`nzbvfs-indexer`) and provider allowance caps still apply underneath.
4. **Follow new**: when the setting is on, the sync cycle plans and adds disk titles that are not yet mirrored.

Dry-run (ladder step 1) runs the plan and reports it. Apply (step 2) adds and searches on nzb only. No step needs disk writes.

## 4. Error cases

- A disk or nzb arr error stops that cycle's import. It is recorded, and the next cycle retries. Already-added items are not added again.
- A missing profile, or a root folder outside the mount: the title is reported and skipped.
- Turning the sync flag off stops the import at its recorded step. Turning it back on resumes it.
- Removing a title from the mirror set (GUI) gives it back to normal ownership on the next cycle.

## 5. Work breakdown

| Item | Depends on |
|---|---|
| I1 Arr: add series or movie from a disk record (monitored, no search), batched search; v4/v5 fixtures | S1, S7 |
| I2 Import planner and mirror set in the catalogue; planner exemption for episodes and movies | I1, WI-4550 |
| I3 Daily-cap search scheduler with catalogue state, resumable; follow-new | I2 |
| I4 API and GUI: start, progress, caps, follow-new, remove from mirror | I3, G2b, G5 |
