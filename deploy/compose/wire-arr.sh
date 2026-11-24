#!/bin/sh
# One-shot: register nzbvfs as a SABnzbd download client in a Sonarr/Radarr
# instance and create its root folder. Idempotent. Never prints API keys.
# Inputs (environment): ARR_KIND (sonarr|radarr), ARR_URL, ARR_API_KEY,
# ARR_CATEGORY, ARR_ROOT_FOLDER, SAB_HOST, SAB_PORT, SAB_API_KEY.
set -eu

for v in ARR_KIND ARR_URL ARR_API_KEY ARR_CATEGORY ARR_ROOT_FOLDER SAB_HOST SAB_PORT SAB_API_KEY; do
    eval "val=\${$v:-}"
    [ -n "$val" ] || { echo "wire-arr: $v is required" >&2; exit 1; }
done

case $ARR_KIND in
    sonarr) cat_field=tvCategory ;;
    radarr) cat_field=movieCategory ;;
    *) echo "wire-arr: ARR_KIND must be sonarr or radarr" >&2; exit 1 ;;
esac

# Keep the key out of argv: pass it as a curl config on stdin.
api() { # method path [json-body]
    method=$1; path=$2; body=${3:-}
    if [ -n "$body" ]; then
        printf 'header = "X-Api-Key: %s"\n' "$ARR_API_KEY" \
            | curl -fsS -K - -X "$method" -H 'Content-Type: application/json' \
                -d "$body" "$ARR_URL/api/v3/$path"
    else
        printf 'header = "X-Api-Key: %s"\n' "$ARR_API_KEY" \
            | curl -fsS -K - -X "$method" "$ARR_URL/api/v3/$path"
    fi
}

name=nzbvfs
if api GET downloadclient | jq -e --arg n "$name" 'any(.[]; .name == $n)' >/dev/null; then
    echo "wire-arr: download client '$name' already present in $ARR_KIND"
else
    body=$(jq -n --arg n "$name" --arg host "$SAB_HOST" --argjson port "$SAB_PORT" \
        --arg key "$SAB_API_KEY" --arg cf "$cat_field" --arg cat "$ARR_CATEGORY" '{
            name: $n, enable: true, protocol: "usenet", priority: 1,
            implementation: "Sabnzbd", configContract: "SabnzbdSettings",
            removeCompletedDownloads: true, removeFailedDownloads: true,
            fields: [
                {name: "host", value: $host}, {name: "port", value: $port},
                {name: "useSsl", value: false}, {name: "apiKey", value: $key},
                {name: $cf, value: $cat}
            ]}')
    api POST downloadclient "$body" >/dev/null
    echo "wire-arr: added download client '$name' to $ARR_KIND"
fi

if api GET rootfolder | jq -e --arg p "$ARR_ROOT_FOLDER" 'any(.[]; .path == $p)' >/dev/null; then
    echo "wire-arr: root folder $ARR_ROOT_FOLDER already present"
else
    api POST rootfolder "$(jq -n --arg p "$ARR_ROOT_FOLDER" '{path: $p}')" >/dev/null
    echo "wire-arr: added root folder $ARR_ROOT_FOLDER"
fi
