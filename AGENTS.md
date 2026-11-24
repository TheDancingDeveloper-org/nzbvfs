# nzbvfs — agent guidance

An nzbvfs worker reads this, `docs/internal/design/mvp1-design.md`, and its Vogt item before
editing anything.

## Dependency rule: Atlas first

`atlas` is the library for NNTP, archive reading, PAR2 and probing. Use it
rather than re-implementing. The workspace pins:

- `atlas` — git `https://github.com/Appz4Fun/Atlas`, rev
  `31a87c43536602bfecd7203ea8bb146134edf6f7`, `default-features = false`.
- `par-rs` — git `https://github.com/Appz4Fun/par-rs` (private; CI reads it
  with the read-only `APPZ4FUN_CI_READ_TOKEN`), rev
  `4e91c872882a2e39bb95a96b7dcfc14a6c8959fc`.
- `nntmux-yenc` — git `https://github.com/xbmc4lyfe/newznab-tmux`, rev
  `8dade08ca0372e046af2bd9d3040e23a47379bd4`.

Pinned in `[workspace.dependencies]`. Crates take them with
`atlas.workspace = true`. **A feature item never bumps the Atlas pin**; a pin
move is its own item with its own review.

The estate crates `nzbdav-rs`, `rust-par2`, `rust-yenc-simd` and `nzb-nntp`
are reference reading only. Do not depend on them.

### The tiny_http patch

Atlas ships a patched `tiny_http` at `vendor/tiny_http` and patches
crates.io for it. `[patch]` is honoured only from the workspace root, so this
workspace carries the same patch (`Cargo.toml`, `[patch.crates-io]`) against
its copy at `vendor/tiny_http`. Atlas's `web` code does not build without it.
Keep the two in step if the pin ever moves.

## Toolchain

`rust-toolchain.toml` pins `1.100.0` because Atlas needs it. Do not raise it
in a feature item.

## Checks

Run from the workspace root:

```bash
cargo check --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo nextest run -p <touched crate>
```

Use `CARGO_BUILD_JOBS=4` on shared hosts; CI needs no cap.
`tools/arr-sync` (Python) uses `ruff check tools/arr-sync` and
`pytest tools/arr-sync`.

## Working rules

- Workers do not edit `docs/internal/design/`. It holds the design and decision records;
  raise a change to them as a separate item for a person to decide.
- One item per branch, `wi-<n>-<slug>` off `main`. Push the branch and stop;
  do not open or merge the PR, and do not poll CI.
- Conventional commit prefixes (`feat:`, `fix:`, `test:`, `docs:`, `chore:`).
- GPL-3.0-only. Private repository.
- Never print tokens or write credentials into the tree.
