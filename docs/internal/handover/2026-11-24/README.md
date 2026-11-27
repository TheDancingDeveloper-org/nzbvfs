# Handover: product direction and backlog, 2026-11-24

This records a design discussion with the operator on 2026-11-24. No code
changed. It produced a target design, a GUI design and a backlog in Vogt
(dev instance). Work item refs below are Vogt dev refs.

## What was decided

nzbvfs becomes an open-source product that an ordinary user can run.

| Topic | Decision |
|---|---|
| Sonarr/Radarr | They stay. nzbvfs does not replace them. |
| Disk and streamable together | Two arr instances plus the sync mechanism. No symlinks, no disk files on the FUSE mount, no library migration. |
| Sync | The Python `tools/arr-sync` sidecar is ported into the app, behind a master flag that is off by default. Off means absent. |
| Sonarr versions | v4 and v5 both supported, through `/api/v3`. |
| Mount | FUSE is the shipped default. HTTP/WebDAV plus rclone is documented for Windows and macOS. |
| Packaging | One compose file; the second arr instances are an optional profile. The stack must run from config values alone. |
| GUI | Embedded in the binary: server-rendered HTML with htmx, arr-style look, live status home page, no login. |

Two run modes follow from this:

- **Streaming** (default): nzbvfs plus one Sonarr/Radarr, sync off. A release
  that cannot be streamed is reported failed and Sonarr grabs another.
- **Existing library**: the user's existing arr untouched, plus a second nzb
  arr, with sync on.

Full designs:

- [`docs/design/product-target-2026-11-24.md`](../../../design/product-target-2026-11-24.md)
- [`docs/design/gui-2026-11-24.md`](../../../design/gui-2026-11-24.md)

## Backlog

Parent item: **WI-4535**. Each child holds its files, dependencies and
done-when list.

| Stream | Item | Ref | Depends on |
|---|---|---|---|
| Sync | S1 Arr client on `/api/v3`, v4/v5 detection, disk write gate | WI-4536 | none |
| Sync | S2 Record Sonarr v5 fixtures (GET only) | WI-4537 | S1 |
| Sync | S3 Ownership planner and sync task, dry-run only | WI-4538 | S1 |
| Sync | S4 Master flag, ladder settings, state in the catalogue | WI-4539 | S3 |
| Sync | S5 Swap to disk and fail-back | WI-4540 | S4 |
| Sync | S6 Disk-to-Usenet probe | WI-4541 | S5 |
| Sync | S7 Radarr ownership (issue #14) | WI-4542 | S4 |
| Sync | S8 Parity run, live write test, retire the sidecar | WI-4543 | S2, S6, S7 |
| GUI | G1 GUI design | WI-4544 | none |
| GUI | G2 Status API | WI-4545 | G1 |
| GUI | G2b Settings storage and Settings page | WI-4552 | G2 |
| GUI | G3 Status, Queue and history, Library pages | WI-4546 | G2 |
| GUI | G4 Setup wizard | WI-4547 | G3, G2b |
| GUI | G5 Sync page | WI-4548 | G3, S4 |
| Packaging | P1 Compose bundle and quick start | WI-4549 | none |
| Packaging | P2 Copy settings from the existing arr to the nzb arr | WI-4550 | S1 |
| Packaging | P3 Open-source readiness review | WI-4551 | none |
| Docs | Land the design docs under `docs/design/` | WI-4553 | none |

## What to do next

1. **Merge this branch.** It lands the two design docs and this handover,
   which completes WI-4553.
2. **Close G1 (WI-4544)** once the operator confirms the GUI design.
3. **Start the items with no dependencies:** S1 (WI-4536), P1 (WI-4549) and
   P3 (WI-4551). G2 (WI-4545) follows G1.
4. **Create a Vogt initiative** and attach WI-4535 to WI-4553. The session
   that raised them could not create one.

## Waiting on someone

- **zipfast and par-rs.** Both are private and block an open-source release.
  The operator is asking their maintainer for approval to use them. Record
  the answer on P3 (WI-4551).

## Not yet verified

- That every `/api/v3` call arr-sync makes behaves the same on Sonarr v5.
  S2 checks this.
- arr-sync's write paths. Production has only run it in dry-run, on either
  Sonarr version. S8 tests writes on throwaway instances.
- Radarr's current versions and API. S7 checks first.
- What the FUSE crate can report as the "client" of a stream. It sees a
  process, not a network address.
- That the engine exposes per-stream connections and buffer level.
- That pausing intake leaves jobs queued in Sonarr's view, not failed.

## Constraints that still apply

- Nothing is written to the legacy Sonarr or Radarr; arr-sync stays dry-run
  until S8.
- Never restart Plex without an operator window.
- Production images come only from CI.
- `design/` is not edited by workers.
