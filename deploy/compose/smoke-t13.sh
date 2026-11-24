#!/bin/sh
# T13: compose smoke test, fresh start to a readable file with one Sonarr and
# no GUI step. Manual run; needs a real provider in .env and one small NZB
# the provider still has.
#
#   ./smoke-t13.sh path/to/small.nzb
#
# Starts the streaming stack, checks nzbvfs is healthy and Sonarr has the
# nzbvfs download client, submits the NZB as category tv, waits for it to
# complete, then reads the first MiB of the published file from inside the
# Sonarr container (the path Sonarr and Plex use).
set -eu
cd "$(dirname "$0")"
nzb=${1:?usage: smoke-t13.sh path/to/small.nzb}
[ -f .env ] || { echo "T13: copy .env.example to .env and fill it in" >&2; exit 1; }
set -a; . ./.env; set +a
dc="docker compose --env-file .env"
fail() { echo "T13 FAIL: $*" >&2; exit 1; }

$dc up -d --wait || fail "stack did not become healthy"

# Sonarr is wired: the one-shot wire job exited 0 and the client is listed.
n=$(printf 'header = "X-Api-Key: %s"\n' "$SONARR_API_KEY" \
    | curl -fsS -K - "http://127.0.0.1:${SONARR_PORT:-8989}/api/v3/downloadclient" \
    | jq '[.[] | select(.name == "nzbvfs")] | length')
[ "$n" = 1 ] || fail "Sonarr has no nzbvfs download client"

# Submit the NZB through the SAB API, as Sonarr would.
base="http://127.0.0.1:${NZBVFS_PORT:-8080}/api"
printf 'url = "%s"\nform = "mode=addfile"\nform = "cat=tv"\nform = "output=json"\nform = "apikey=%s"\nform = "name=@%s"\n' \
    "$base" "$NZBVFS_API_KEY" "$nzb" | curl -fsS -K - >/dev/null || fail "addfile refused"

# Wait up to 5 minutes for the history entry.
i=0; storage=
while [ $i -lt 60 ]; do
    h=$(curl -fsS "$base?mode=history&output=json&apikey=$NZBVFS_API_KEY")
    st=$(printf '%s' "$h" | jq -r '.history.slots[0].status // empty')
    [ "$st" = Failed ] && fail "nzbvfs reported the release Failed"
    if [ "$st" = Completed ]; then storage=$(printf '%s' "$h" | jq -r '.history.slots[0].storage'); break; fi
    i=$((i + 1)); sleep 5
done
[ -n "$storage" ] || fail "release did not complete in time"

# Read a media file from inside the Sonarr container.
f=$($dc exec -T sonarr sh -c "find '$storage' -type f | head -n 1")
[ -n "$f" ] || fail "no file under $storage in the Sonarr container"
bytes=$($dc exec -T sonarr sh -c "head -c 1048576 '$f' | wc -c")
[ "$bytes" -gt 0 ] || fail "read 0 bytes from $f"
echo "T13 PASS: read $bytes bytes from $f"
