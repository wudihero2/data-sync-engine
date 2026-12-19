#!/usr/bin/env bash
# Usage: DSE_S3_ENDPOINT=... DSE_S3_BUCKET=... DSE_S3_ACCESS_KEY=... DSE_S3_SECRET_KEY=... scripts/s3-cas-check.sh
# (credentials come from the environment, never from arguments, so they do not show in ps)
# Tests S3 conditional writes: If-None-Match: * and If-Match: <etag>, plus a concurrent race.
set -u
EP=${DSE_S3_ENDPOINT:?}; B=${DSE_S3_BUCKET:?}; AK=${DSE_S3_ACCESS_KEY:?}; SK=${DSE_S3_SECRET_KEY:?}
K="dse-cas-test-$$-$RANDOM"
req() { # method key extra-headers... ; prints http code
  local m=$1 k=$2; shift 2
  curl -s -o /tmp/s3cas.body -D /tmp/s3cas.hdr -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$AK:$SK" \
    -X "$m" "$@" "$EP/$B/$k"
}
etag() { grep -i '^etag:' /tmp/s3cas.hdr | tr -d '\r' | awk '{print $2}'; }
echo "1 create If-None-Match:* (new)      -> $(req PUT $K -H 'If-None-Match: *' --data-binary v1)"
echo "2 create If-None-Match:* (exists)   -> $(req PUT $K -H 'If-None-Match: *' --data-binary v1b)  (want 412)"
req HEAD $K -I >/dev/null; E=$(etag); echo "  etag=$E"
echo "3 overwrite If-Match:<etag> (match) -> $(req PUT $K -H "If-Match: $E" --data-binary v2)"
echo "4 overwrite If-Match:<old> (stale)  -> $(req PUT $K -H "If-Match: $E" --data-binary v3)  (want 412)"
echo "5 overwrite If-Match:\"bogus\"        -> $(req PUT $K -H 'If-Match: "bogus"' --data-binary v4)  (want 412)"
req GET $K >/dev/null; echo "  content now: $(cat /tmp/s3cas.body)  (want v2)"
req HEAD $K -I >/dev/null; E=$(etag)
# Race: 20 concurrent writers with the same etag; exactly one should win.
ok=0; for i in $(seq 1 20); do
  ( c=$(curl -s -o /dev/null -w '%{http_code}' --aws-sigv4 "aws:amz:us-east-1:s3" --user "$AK:$SK" -X PUT -H "If-Match: $E" --data-binary "race$i" "$EP/$B/$K"); echo $c > /tmp/s3cas.r$i ) &
done; wait
for i in $(seq 1 20); do [[ $(cat /tmp/s3cas.r$i) == 200 ]] && ok=$((ok+1)); done
echo "6 race: 20 writers same If-Match    -> $ok succeeded  (want 1)"
req GET $K >/dev/null; echo "  content now: $(cat /tmp/s3cas.body)"
req DELETE $K >/dev/null; rm -f /tmp/s3cas.r* /tmp/s3cas.body /tmp/s3cas.hdr
