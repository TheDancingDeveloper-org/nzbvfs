# CI

## How changes land

See the workspace delivery process (`.claude/rules/delivery-process.md`):
trunk-based on `main`, small batches through the merge queue, required checks
small and deterministic (target 10-15 minutes).

## The `check` job (required)

Steps: fmt, `cargo check`, clippy `-D warnings`, nextest.

### Scope by event (WI-4843)

Batch 98 passed every step and was still cancelled at the old 45-minute limit
while Swatinem/rust-cache saved, on a runner where kache was degraded and the
build ran fully cold. The fix is structural:

| Event | Scope | Cache | Timeout |
| --- | --- | --- | --- |
| `pull_request` | touched crates plus their reverse dependencies | restore only | 30 min |
| `merge_group`, `workflow_dispatch` | `--workspace` | restore and save | 60 min |

- `ci/changed-crates.sh <base> [head]` prints `-p a -p b ...`, `--workspace`, or
  nothing. It reads workspace dependencies from `crates/*/Cargo.toml` (cargo
  metadata would need the private git dependencies). Docs, `tools/`, `deploy/`
  and Markdown changes select nothing, and only fmt runs. Any other change
  outside `crates/<name>/` (Cargo.lock, toolchain, vendor, ci, workflows) or
  to a crate's `Cargo.toml` selects the whole workspace, as does any doubt.
- fmt always checks the whole workspace (it is cheap).
- Every gate (fmt, check, clippy `-D warnings`, nextest) still runs on the full
  workspace in the merge queue, so a PR-scope miss cannot reach `main`.
- `save-if` keeps the cache upload out of PR runs; the merge queue run, which
  has the larger budget, writes it for the next cold start.
- The timeouts are a backstop, not the fix. Runner-side kache remote reads
  (WI-4834) and the ci-k8s runner group stay separate work.
