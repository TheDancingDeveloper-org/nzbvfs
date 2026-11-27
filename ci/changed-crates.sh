#!/usr/bin/env bash
# Print the cargo package selection for the required `check` job.
#
# Usage: ci/changed-crates.sh <base-sha> [head-sha]
#
# Output (one line, shell-safe):
#   --workspace            when anything outside crates/<name>/ changed, or a
#                          crate's Cargo.toml changed, or the diff is unusable
#   -p a -p b ...          the touched crates plus every workspace crate that
#                          depends on them (reverse dependencies)
#   (empty)                nothing buildable changed (docs-only etc.)
#
# Conservative by design: any doubt selects the whole workspace.
set -euo pipefail

base="${1:?base sha required}"
head="${2:-HEAD}"

if ! files=$(git diff --name-only "$base...$head" 2>/dev/null); then
  echo "--workspace"
  exit 0
fi

touched=()
while IFS= read -r f; do
  [ -z "$f" ] && continue
  case "$f" in
    crates/*/Cargo.toml) echo "--workspace"; exit 0 ;;
    crates/*/*) touched+=("$(cut -d/ -f2 <<<"$f")") ;;
    docs/*|*.md|LICENSE|THIRD-PARTY-NOTICES|tools/*|deploy/*) ;;  # no Rust build impact
    *) echo "--workspace"; exit 0 ;;  # Cargo.lock, toolchain, vendor, ci, workflows, ...
  esac
done <<<"$files"

[ ${#touched[@]} -eq 0 ] && exit 0

# Reverse dependencies among workspace crates, read from the manifests (cargo
# metadata would need the private git dependencies, i.e. credentials).
declare -A deps   # crate -> space-separated workspace crates it depends on
for toml in crates/*/Cargo.toml; do
  name=$(basename "$(dirname "$toml")")
  deps[$name]=$(grep -oE '^nzbvfs[A-Za-z0-9_-]*' "$toml" | grep -vx "$name" | sort -u | tr '\n' ' ' || true)
done

declare -A sel
for t in "${touched[@]}"; do
  [ -n "${deps[$t]+x}" ] || { echo "--workspace"; exit 0; }
  sel[$t]=1
done
changed=1
while [ $changed -eq 1 ]; do
  changed=0
  for c in "${!deps[@]}"; do
    [ -n "${sel[$c]:-}" ] && continue
    for d in ${deps[$c]}; do
      if [ -n "${sel[$d]:-}" ]; then sel[$c]=1; changed=1; break; fi
    done
  done
done
out=()
for c in $(printf '%s\n' "${!sel[@]}" | sort); do out+=("-p" "$c"); done
echo "${out[*]}"
