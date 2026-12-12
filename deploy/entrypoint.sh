#!/bin/sh
# Assemble the single JSON config the binary reads from the container's
# environment, then become the binary. Passwords are never echoed: the
# environment array and the assembled file are both kept out of the log.
set -eu

: "${NZBVFS_CONFIG:?NZBVFS_CONFIG is not set}"

servers=${NZBVFS_USENET_SERVERS:-}
if [ -z "$servers" ]; then
    echo "nzbvfs: NZBVFS_USENET_SERVERS is required" >&2
    exit 1
fi
if ! printf '%s' "$servers" \
    | jq -e 'type == "array" and all(.[];
        type == "object"
        and (.host | type == "string" and length > 0)
        and (.port | type == "number" and . >= 1 and . <= 65535 and . == floor)
        and (.username | type == "string")
        and (.password | type == "string"))' >/dev/null 2>&1; then
    echo "nzbvfs: NZBVFS_USENET_SERVERS must be a JSON array of server objects with host, port, username and password" >&2
    exit 1
fi

# NZBVFS_NO_FUSE=1 (WI-5530): headless HTTP/WebDAV, no mount, so the fuse
# section is optional and is written only when NZBVFS_COMPLETE_DIR is set.
no_fuse=0
case $(printf '%s' "${NZBVFS_NO_FUSE:-}" | tr '[:upper:]' '[:lower:]') in
    1|true|yes) no_fuse=1 ;;
esac

complete_dir=${NZBVFS_COMPLETE_DIR:-}
if [ -z "$complete_dir" ] && [ "$no_fuse" != 1 ]; then
    echo "nzbvfs: NZBVFS_COMPLETE_DIR is required" >&2
    exit 1
fi

mount=${NZBVFS_MOUNT:-/mnt/nzbvfs}
cache_dir=${NZBVFS_CACHE_DIR:-/var/cache/nzbvfs}
cache_bytes=${NZBVFS_CACHE_BYTES:-268435456}
uid=${NZBVFS_UID:-1000}
gid=${NZBVFS_GID:-1000}

case $cache_bytes in
    ''|*[!0-9]*)
        echo "nzbvfs: NZBVFS_CACHE_BYTES must be a whole number of bytes" >&2
        exit 1
        ;;
esac
case $uid in
    ''|*[!0-9]*)
        echo "nzbvfs: NZBVFS_UID must be a numeric uid" >&2
        exit 1
        ;;
esac
case $gid in
    ''|*[!0-9]*)
        echo "nzbvfs: NZBVFS_GID must be a numeric gid" >&2
        exit 1
        ;;
esac

config_dir=$(dirname "$NZBVFS_CONFIG")
mkdir -p "$config_dir"

umask 077
tmp="$NZBVFS_CONFIG.tmp.$$"
trap 'rm -f "$tmp"' 0 1 2 15

if ! jq -n \
    --argjson servers "$servers" \
    --arg complete_dir "$complete_dir" \
    --arg mountpoint "$mount" \
    --arg cache_dir "$cache_dir" \
    --argjson cache_bytes "$cache_bytes" \
    --argjson uid "$uid" \
    --argjson gid "$gid" \
    '{
        usenet: { servers: $servers },
        cache: { dir: $cache_dir, budget_bytes: $cache_bytes }
    } + if $complete_dir == "" then {} else {
        fuse: {
            mountpoint: $mountpoint,
            complete_dir: $complete_dir,
            uid: $uid,
            gid: $gid
        }
    } end' >"$tmp" 2>/dev/null; then
    echo "nzbvfs: could not assemble the configuration" >&2
    exit 1
fi

mv "$tmp" "$NZBVFS_CONFIG"
chmod 600 "$NZBVFS_CONFIG"

# The binary defaults the catalogue to catalogue.sqlite beside the config,
# which is /run and therefore ephemeral. Keep the image's state directory in
# use unless the deployment overrides it.
export NZBVFS_CATALOGUE="${NZBVFS_CATALOGUE:-/var/lib/nzbvfs/catalogue.sqlite}"

echo "nzbvfs: configuration written to $NZBVFS_CONFIG" >&2
exec /usr/local/bin/nzbvfs
