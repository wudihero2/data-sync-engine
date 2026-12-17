#!/usr/bin/env python3
"""Shared Doris SQL & Stream Load helpers for Stage 0 verification spikes."""

from __future__ import annotations

import base64
import http.client
import json
import math
import subprocess
import time
import urllib.parse
from typing import Any

DORIS_FE_CONTAINER = "doris-fe"
DORIS_FE_HOST = "127.0.0.1"
DORIS_FE_HTTP_PORT = 8030
DORIS_BE_HTTP_PORT = 8040
DORIS_USER = "root"
DORIS_PASS = ""
SPIKE_DB = "dse_spike"


def doris_sql(sql: str, db: str | None = None, raw: bool = False) -> str:
    cmd = [
        "docker",
        "exec",
        "-i",
        DORIS_FE_CONTAINER,
        "mysql",
        "-h",
        "127.0.0.1",
        "-P",
        "9030",
        "-u",
        DORIS_USER,
        "--batch",
    ]
    if raw:
        cmd.append("--skip-column-names")
    if db:
        cmd.extend(["-D", db])
    proc = subprocess.run(cmd, input=sql, text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(f"Doris SQL failed (rc={proc.returncode}):\nSQL: {sql}\nSTDERR: {proc.stderr}")
    return proc.stdout


def doris_sql_timed(sql: str, db: str | None = None, raw: bool = False) -> tuple[str, float]:
    t0 = time.perf_counter()
    out = doris_sql(sql, db=db, raw=raw)
    return out, time.perf_counter() - t0


def ensure_spike_db() -> None:
    doris_sql(f"CREATE DATABASE IF NOT EXISTS `{SPIKE_DB}`;")


def stream_load(
    table: str,
    payload: bytes,
    headers: dict[str, str] | None = None,
    db: str = SPIKE_DB,
    timeout: float = 120.0,
    chunk_delay: float = 0.0,
    chunk_size: int = 65536,
) -> tuple[int, dict[str, Any], float]:
    """Execute a Doris Stream Load against FE (8030) and follow 307 redirect to BE (8040)."""
    auth = base64.b64encode(f"{DORIS_USER}:{DORIS_PASS}".encode()).decode()
    req_headers: dict[str, str] = {
        "Authorization": f"Basic {auth}",
        "Expect": "100-continue",
    }
    if headers:
        req_headers.update(headers)

    path = f"/api/{db}/{table}/_stream_load"
    t0 = time.perf_counter()

    # Step 1: Ask FE for 307 redirect location (no body sent yet, matching curl --location-trusted)
    fe_conn = http.client.HTTPConnection(DORIS_FE_HOST, DORIS_FE_HTTP_PORT, timeout=timeout)
    try:
        fe_headers = dict(req_headers)
        fe_headers["Content-Length"] = "0"
        fe_conn.request("PUT", path, body=b"", headers=fe_headers)
        fe_resp = fe_conn.getresponse()
        fe_body = fe_resp.read()
        if fe_resp.status not in (307, 302, 301):
            elapsed = time.perf_counter() - t0
            try:
                parsed = json.loads(fe_body.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                parsed = {"raw": fe_body.decode("utf-8", errors="replace")}
            return fe_resp.status, parsed, elapsed
        loc = fe_resp.getheader("Location")
        if not loc:
            raise RuntimeError(f"Redirect without Location header: status={fe_resp.status}")
    finally:
        fe_conn.close()

    # Step 2: Rewrite internal container BE IP (172.30.80.3:8040) to 127.0.0.1:8040
    parsed_loc = urllib.parse.urlparse(loc)
    be_port = parsed_loc.port or DORIS_BE_HTTP_PORT
    be_path = parsed_loc.path + (f"?{parsed_loc.query}" if parsed_loc.query else "")

    be_conn = http.client.HTTPConnection("127.0.0.1", be_port, timeout=timeout)
    try:
        be_headers = dict(req_headers)
        be_headers.pop("Expect", None)
        be_headers["Content-Length"] = str(len(payload))
        be_conn.putrequest("PUT", be_path)
        for k, v in be_headers.items():
            be_conn.putheader(k, v)
        be_conn.endheaders()

        if chunk_delay > 0:
            for offset in range(0, len(payload), chunk_size):
                be_conn.send(payload[offset : offset + chunk_size])
                time.sleep(chunk_delay)
        else:
            be_conn.send(payload)

        be_resp = be_conn.getresponse()
        raw_body = be_resp.read()
        elapsed = time.perf_counter() - t0
        try:
            data = json.loads(raw_body.decode("utf-8", errors="replace"))
        except json.JSONDecodeError:
            data = {"raw": raw_body.decode("utf-8", errors="replace")}
        return be_resp.status, data, elapsed
    finally:
        be_conn.close()


def be_http_get_json(path: str) -> Any:
    conn = http.client.HTTPConnection("127.0.0.1", DORIS_BE_HTTP_PORT, timeout=15)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", errors="replace")
        return json.loads(body)
    finally:
        conn.close()


def summarize_latencies_ms(values_s: list[float]) -> dict[str, float]:
    ms = sorted(v * 1000.0 for v in values_s)
    n = len(ms)
    if n == 0:
        return {}

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, math.ceil(p / 100.0 * n) - 1))
        return round(ms[idx], 2)

    return {
        "count": n,
        "min_ms": round(ms[0], 2),
        "p50_ms": pct(50),
        "p95_ms": pct(95),
        "p99_ms": pct(99),
        "max_ms": round(ms[-1], 2),
        "mean_ms": round(sum(ms) / n, 2),
    }
