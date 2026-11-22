# Vendored par-rs

- **Origin:** `Appz4Fun/par-rs`, formerly `xbmc4lyfe/par-rs` (moved to a private repository; CI can no longer fetch it anonymously).
- **Commit:** `4e91c872882a2e39bb95a96b7dcfc14a6c8959fc` (the revision Atlas pins).
- **Date vendored:** 2026-11-22.
- **Contents:** the crate only: `Cargo.toml`, `src/` and `README.md`. The upstream `.github`, `bench`, `docs`, `scripts`, `tests`, `examples`, `justfile` and `.vale` files are not vendored; the crate's build does not need them.
- **Licence:** no upstream licence file. The crate's `Cargo.toml` declares `GPL-2.0-or-later`. Vendored with operator approval (2026-11-22).

## How it is wired

- Root `Cargo.toml`: `par-rs = { path = "vendor/par-rs", default-features = false }` in `[workspace.dependencies]`.
- `exclude` lists `vendor/par-rs`, so the vendored crate is not a workspace member and its tests, examples and lints are not run by the workspace checks.
- `[patch."https://github.com/xbmc4lyfe/par-rs"]` points Atlas's own `par-rs` git dependency (same URL and revision) at this path, so the lock file has no `par-rs` git source.

## Updating

Do not edit `src/` in place to change behaviour. A new revision is a new vendoring: replace the contents from the upstream archive at the new commit, update the commit and date above, and move the Atlas pin in the same item (a pin move is its own item).
