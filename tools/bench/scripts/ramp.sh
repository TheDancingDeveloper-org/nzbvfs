#!/bin/sh
# Ramp the playback benchmark through a list of stream counts (WI-4446).
#
# Each step is one `run` at a higher --streams. Every step shares one output directory, so
# they share one cold-offset ledger: a later step reads ranges no earlier step read. The
# seed is fixed, so the steps are nested (step N plays the first N releases in the order).
#
# Usage:   scripts/ramp.sh [STREAMS ...]     (default: $STEPS, else "2 4 8 12")
# Options: every NZBVFS_BENCH_* variable the CLI reads (OUT, MOUNT, API, DURATION,
#          BITRATE_MBPS, SEED, ...). Flags are not passed through; set the variables.
# Override the command with BENCH (default: python3 -m nzbvfs_bench).
#
# Exit status of a step: 0 (pass) and 1 (an underrun or a failed stream) let the ramp go on,
# which is what a ramp is for. 2 (configuration, a /health refusal, or no cold range left in
# the ledger) and 3 (aborted) stop it, and the script exits with that code. Read
# docs/bench.md before rerunning a stopped ramp.
set -eu

BENCH=${BENCH:-python3 -m nzbvfs_bench}
OUT=${NZBVFS_BENCH_OUT:-nzbvfs-bench-out}
if [ "$#" -gt 0 ]; then
    STEPS="$*"
else
    STEPS=${STEPS:-"2 4 8 12"}
fi

for streams in $STEPS; do
    echo "ramp step: $streams streams (out $OUT)"
    set +e
    $BENCH run --streams "$streams" --out "$OUT"
    code=$?
    set -e
    case "$code" in
        0 | 1)
            echo "ramp step $streams: exit $code, continuing"
            ;;
        *)
            echo "ramp step $streams: exit $code, stopping the ramp" >&2
            exit "$code"
            ;;
    esac
done
echo "ramp finished: $STEPS"
