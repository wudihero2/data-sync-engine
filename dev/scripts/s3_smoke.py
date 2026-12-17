#!/usr/bin/env python3
"""Minimal AWS SigV4 S3 smoke check (pure Python stdlib, no extra packages).

Verifies:
  1. Target bucket exists (HEAD /{bucket})
  2. PutObject (PUT /{bucket}/.dse-healthcheck-...)
  3. ListObjectsV2 (GET /{bucket}?list-type=2&prefix=...) includes the probe key
  4. GetObject (GET /{bucket}/...) returns the exact probe payload
  5. DeleteObject (DELETE /{bucket}/...) cleans up the probe object
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid


def sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def get_signature_key(secret_key: str, date_stamp: str, region: str, service: str) -> bytes:
    k_date = sign(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = sign(k_date, region)
    k_service = sign(k_region, service)
    return sign(k_service, "aws4_request")


def s3_request(
    endpoint: str,
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    query: dict[str, str] | None = None,
    body: bytes = b"",
    region: str = "us-east-1",
) -> tuple[int, bytes]:
    parsed = urllib.parse.urlparse(endpoint)
    host = parsed.netloc
    now = dt.datetime.now(dt.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    payload_hash = hashlib.sha256(body).hexdigest()
    canonical_uri = urllib.parse.quote(path, safe="/-_.~")
    canonical_querystring = ""
    if query:
        items = sorted(query.items())
        canonical_querystring = "&".join(
            f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
            for k, v in items
        )

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [method, canonical_uri, canonical_querystring, canonical_headers, signed_headers, payload_hash]
    )

    algorithm = "AWS4-HMAC-SHA256"
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            algorithm,
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )

    signing_key = get_signature_key(secret_key, date_stamp, region, "s3")
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    authorization = (
        f"{algorithm} Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    url = f"{parsed.scheme}://{host}{canonical_uri}"
    if canonical_querystring:
        url = f"{url}?{canonical_querystring}"

    req = urllib.request.Request(
        url,
        data=body if method in ("PUT", "POST") else None,
        method=method,
        headers={
            "Host": host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
            "Authorization": authorization,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return 0, str(exc).encode("utf-8")


def main() -> int:
    endpoint = os.environ.get("DSE_S3_ENDPOINT", "http://127.0.0.1:19000").rstrip("/")
    bucket = os.environ.get("DSE_S3_BUCKET", "dse-state")
    access_key = os.environ.get("DSE_S3_ACCESS_KEY", "dseadmin")
    secret_key = os.environ.get("DSE_S3_SECRET_KEY", "dse_s3_secret_key")

    # 1. Verify bucket exists
    status, _ = s3_request(endpoint, access_key, secret_key, "HEAD", f"/{bucket}")
    if status != 200:
        print(f"HEAD /{bucket} failed: HTTP {status}", file=sys.stderr)
        return 1

    probe_key = f".dse-healthcheck-{uuid.uuid4().hex[:12]}"
    probe_body = f"dse-s3-ok-{uuid.uuid4().hex}".encode("utf-8")

    # 2. PutObject
    status, data = s3_request(
        endpoint, access_key, secret_key, "PUT", f"/{bucket}/{probe_key}", body=probe_body
    )
    if status not in (200, 201):
        print(f"PUT /{bucket}/{probe_key} failed: HTTP {status} {data!r}", file=sys.stderr)
        return 1

    try:
        # 3. ListObjectsV2
        status, list_xml = s3_request(
            endpoint,
            access_key,
            secret_key,
            "GET",
            f"/{bucket}",
            query={"list-type": "2", "prefix": probe_key},
        )
        if status != 200 or probe_key.encode("utf-8") not in list_xml:
            print(f"LIST /{bucket} failed: HTTP {status} key={probe_key} xml={list_xml[:200]!r}", file=sys.stderr)
            return 1

        # 4. GetObject
        status, got = s3_request(
            endpoint, access_key, secret_key, "GET", f"/{bucket}/{probe_key}"
        )
        if status != 200 or got != probe_body:
            print(f"GET /{bucket}/{probe_key} mismatch: HTTP {status} got={got!r}", file=sys.stderr)
            return 1
    finally:
        # 5. Best-effort cleanup
        s3_request(endpoint, access_key, secret_key, "DELETE", f"/{bucket}/{probe_key}")

    print(f"bucket={bucket} put/list/get=ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
