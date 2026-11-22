# Licensing notes

nzbvfs is GPL-3.0-only (see `LICENSE`), with one Section 7 linking exception
at the end of that file.

## zipfast and zip-container (RPL-1.5, private)

Atlas's `zip` feature links `zipfast`, `zipview` and `zip-container` from the
private `Appz4Fun/zipfast` repository. They are used under the licensor's
"Personal Non-Commercial License Grant & Linking Exception":

- Licensor: Allen Swackhamer (`xbmc4lyfe`). Grantee: `thedancingdeveloper`.
  Effective and accepted 2026-11-22. Recorded on Vogt WI-4469.
- Allowed: use, modify and link in nzbvfs, and distribute compiled binaries
  free of charge without zipfast source.
- Not allowed: any commercial use or paid hosting; publishing zipfast source
  (public repo, public CI logs, public vendored tree); passing rights to
  third parties; relicensing.
- Breach terminates the grant, and every copy (local, CI, vendored) must be
  deleted.

Consequences for this repository:

- This repository, its CI and its mirror (`Appz4Fun/nzbvfs`) must stay
  private while the `zip` feature is enabled.
- Never vendor zipfast. CI fetches it with `APPZ4FUN_CI_READ_TOKEN`.
- Before making nzbvfs public, turn the Atlas `zip` feature off again (the
  `nzbvfs/zip-optional` Atlas branch supports that) and remove the Section 7
  exception.

par-rs and nntmux-yenc are the licensor's GPL libraries. The grant adds a
linking exception for them with zipfast.
