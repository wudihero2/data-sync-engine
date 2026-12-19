#!/usr/bin/env bash
# Check conditional writes and race 20 writers against one ETag in a disposable key.
set -euo pipefail
url="${DSE_S3_ENDPOINT:?}/${DSE_S3_BUCKET:?}/dse-cas-test-$$-$RANDOM"
tmp=$(mktemp -d)
request() {
    local name=$1
    shift
    curl -sS --max-time 30 -o "$tmp/$name.body" -D "$tmp/$name.hdr" -w '%{http_code}' \
        --aws-sigv4 "aws:amz:us-east-1:s3" --user "${DSE_S3_ACCESS_KEY:?}:${DSE_S3_SECRET_KEY:?}" "$@" "$url"
}
cleanup() {
    local rc=$?
    if [[ -f $tmp/created ]]; then
        code=$(request cleanup -X DELETE) || rc=1
        [[ $code == 204 || $code == 200 ]] || rc=1
    fi
    rm -rf "$tmp"
    exit "$rc"
}
trap cleanup EXIT
expect() {
    local expected=$1 name=$2 code
    shift 2
    code=$(request "$name" "$@")
    echo "$name HTTP $code (expected $expected)"
    [[ $code == "$expected" ]]
}
etag() {
    awk 'tolower($1) == "etag:" {sub(/\r$/, "", $2); print $2}' "$tmp/$1.hdr"
}
expect 200 create -X PUT -H 'If-None-Match: *' --data-binary v1
touch "$tmp/created"
expect 412 duplicate -X PUT -H 'If-None-Match: *' --data-binary v1b
expect 200 first -I
old=$(etag first)
[[ -n $old ]]
expect 200 replace -X PUT -H "If-Match: $old" --data-binary v2
expect 412 stale -X PUT -H "If-Match: $old" --data-binary v3
expect 412 bogus -X PUT -H 'If-Match: "bogus"' --data-binary v4
expect 200 read
[[ $(cat "$tmp/read.body") == v2 ]]
tag=$(etag read)
[[ -n $tag ]]
for i in {1..20}; do
    request "race$i" -X PUT -H "If-Match: $tag" --data-binary "race$i" >"$tmp/$i" &
done
wait
winner=
for i in {1..20}; do
    case $(cat "$tmp/$i") in
        200) [[ -z $winner ]] || { echo "Multiple winners" >&2; exit 1; }; winner="race$i" ;;
        412) ;;
        *) echo "Unexpected race response for writer $i" >&2; exit 1 ;;
    esac
done
expect 200 final
[[ -n $winner && $(cat "$tmp/final.body") == "$winner" ]]
echo "Exactly one winner ($winner), content verified"
