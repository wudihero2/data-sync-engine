#!/usr/bin/env python3
"""Turn the CSV of scripts/oracle-load-profile.sh into the Oracle load profile JSON.

Each V$SQL child cursor is folded into one statement entry keyed by a stable identity:

* ``dse:<name>`` when the text carries a fixed ``/* dse:<name> */`` tag, otherwise
* ``sql:<hash>`` of the normalized text: whitespace collapsed, the random parts of the
  disposable test namespaces (``DSE_IT_<R>_``, random table suffixes) replaced, so the same
  builder gives the same key on every run.

Several SQL_IDs can share a key (the same statement against differently named random
tables); their counters are summed, so per-execution figures stay comparable.
"""

from __future__ import annotations

import argparse
import csv
import datetime as _dt
import hashlib
import io
import json
import re
import sys

PROFILE_VERSION = 1

TAG_RE = re.compile(r"/\*\s*dse:([A-Za-z0-9_.:\-]{1,64})\s*\*/")
WS_RE = re.compile(r"\s+")
# Disposable namespaces made by with-oracle-users.sh and the tests.
NORMALIZE = [
    # with-oracle-users.sh accounts: DSE_IT_<6 random>_{MFG,RD,DBA}
    (re.compile(r"\bDSE_IT_[A-Z0-9]{6}_([A-Z]{2,4})\b"), r"DSE_IT_#_\1"),
    # Lowercase account prefix in test alias markers (e.g. dse_it_<6>_rd_<ts>_plain).
    (re.compile(r"\bdse_it_[a-z0-9]{6}_([a-z]{2,4})(?=_|\b)"), r"dse_it_#_\1"),
    # Random suffixes of test objects: `_` + a hex (or decimal) run of at least 6
    # characters with a digit in it (DSE_IT_TCU_Q_C1D10806, T_1234_998877).
    (re.compile(r"_(?=[0-9A-Fa-f]*[0-9])[0-9A-Fa-f]{6,}(?![0-9A-Za-z$#])"), "_#"),
    # System-generated partition / constraint names.
    (re.compile(r"\bSYS_([PC])[0-9]+\b"), r"SYS_\1#"),
    # Collapse "A" . "B" spacing.
    (re.compile(r'"\s*\.\s*"'), '"."'),
]
NUM_FIELDS = (
    "executions",
    "parse_calls",
    "loads",
    "invalidations",
    "buffer_gets",
    "disk_reads",
    "cpu_time_us",
    "elapsed_time_us",
    "rows_processed",
)
CSV_TO_FIELD = {
    "EXECUTIONS": "executions",
    "PARSE_CALLS": "parse_calls",
    "LOADS": "loads",
    "INVALIDATIONS": "invalidations",
    "BUFFER_GETS": "buffer_gets",
    "DISK_READS": "disk_reads",
    "CPU_TIME": "cpu_time_us",
    "ELAPSED_TIME": "elapsed_time_us",
    "ROWS_PROCESSED": "rows_processed",
}
SAMPLE_CHARS = 400
# Recursive SQL the optimizer issues on the parsing user's behalf (dynamic sampling).
# Its text carries sampled literals, so it is counted but not keyed.
RECURSIVE_MARKERS = ("/* OPT_DYN_SAMP */", "/* DS_SVC */")


def normalize_text(text: str) -> str:
    out = WS_RE.sub(" ", text or "").strip()
    for rx, repl in NORMALIZE:
        out = rx.sub(repl, out)
    return out


def statement_key(text: str) -> str:
    m = TAG_RE.search(text or "")
    if m:
        return "dse:" + m.group(1)
    norm = normalize_text(text)
    return "sql:" + hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]


def normalize_plan(plan: str) -> str:
    return ";".join(normalize_text(op) for op in (plan or "").split(";") if op.strip())


def _int(v: str) -> int:
    v = (v or "").strip()
    if not v:
        return 0
    try:
        return int(v)
    except ValueError:
        return int(float(v))


def read_rows(csv_text: str) -> list[dict]:
    """Parse sqlplus ``SET MARKUP CSV ON QUOTE ON`` output (header line first)."""
    lines = [ln for ln in csv_text.splitlines() if ln.strip()]
    start = next((i for i, ln in enumerate(lines) if ln.startswith('"SQL_ID"')), None)
    if start is None:
        if any(ln.strip() for ln in lines):
            raise ValueError("no CSV header in sqlplus output: " + " | ".join(lines[:3]))
        return []
    reader = csv.DictReader(io.StringIO("\n".join(lines[start:])))
    return [r for r in reader if r.get("SQL_ID") and r["SQL_ID"] != "SQL_ID"]


def merge_samples(samples: list[list[dict]]) -> list[dict]:
    """Union of periodic snapshots: per child cursor, the row with the most executions
    (counters only grow while a cursor lives). Cursors of tables a test dropped can leave
    the shared pool before the step ends; an earlier sample still has them."""
    best: dict[tuple, dict] = {}
    for rows in samples:
        for r in rows:
            k = (r.get("CHILD_ADDRESS", ""), r.get("SQL_ID", ""), r.get("CHILD_NUMBER", ""))
            old = best.get(k)
            if old is None or (_int(r.get("EXECUTIONS")), _int(r.get("PARSE_CALLS"))) >= (
                _int(old.get("EXECUTIONS")),
                _int(old.get("PARSE_CALLS")),
            ):
                best[k] = r
    return list(best.values())


def subtract_snapshot(before: list[dict], after: list[dict]) -> list[dict]:
    """Per child cursor (CHILD_ADDRESS, SQL_ID, CHILD_NUMBER): the counters accumulated
    since `before`. Cursors that neither executed nor parsed in between are dropped; a
    cursor that was reloaded (counters went down) counts from zero."""
    def key(r):
        return (r.get("CHILD_ADDRESS", ""), r.get("SQL_ID", ""), r.get("CHILD_NUMBER", ""))

    base = {key(r): r for r in before}
    out = []
    for r in after:
        b = base.get(key(r))
        d = dict(r)
        if b is not None and all(_int(r.get(c)) >= _int(b.get(c)) for c in CSV_TO_FIELD):
            for c in CSV_TO_FIELD:
                d[c] = str(_int(r.get(c)) - _int(b.get(c)))
        if _int(d.get("EXECUTIONS")) == 0 and _int(d.get("PARSE_CALLS")) == 0:
            continue
        out.append(d)
    return out


def build_profile(rows: list[dict], *, chunk: str = "", schemas: str = "", max_rows: int = 0,
                  query_seconds: int = 0, captured_at: str | None = None) -> dict:
    stmts: dict[str, dict] = {}
    recursive = 0
    for r in rows:
        text = r.get("SQL_TEXT", "")
        if any(m in text for m in RECURSIVE_MARKERS):
            recursive += 1
            continue
        key = statement_key(text)
        s = stmts.setdefault(
            key,
            {
                "sample_text": normalize_text(text)[:SAMPLE_CHARS],
                "command_type": _int(r.get("COMMAND_TYPE", "0")),
                "children": 0,
                **{f: 0 for f in NUM_FIELDS},
                "plans": [],
                "modules": [],
                "_sql_ids": set(),
                "_fms": {},
            },
        )
        s["children"] += 1
        for col, field in CSV_TO_FIELD.items():
            s[field] += _int(r.get(col, "0"))
        sql_id = r["SQL_ID"]
        s["_sql_ids"].add(sql_id)
        fms = (r.get("FMS") or "0").strip()
        if fms and fms != "0":
            s["_fms"].setdefault(fms, set()).add(sql_id)
        plan = normalize_plan(r.get("PLAN_OPS", ""))
        if plan and plan not in s["plans"]:
            s["plans"].append(plan)
        mod = (r.get("MODULE") or "-").strip()
        if mod != "dse":
            mod = "other"  # default program names carry a per-build hash
        if mod not in s["modules"]:
            s["modules"].append(mod)
    out = {}
    for key in sorted(stmts):
        s = stmts[key]
        s["sql_id_count"] = len(s.pop("_sql_ids"))
        fms = s.pop("_fms")
        # Literal variation: one FORCE_MATCHING_SIGNATURE, several SQL_IDs.
        s["max_sql_ids_per_fms"] = max((len(v) for v in fms.values()), default=0)
        s["plans"].sort()
        s["modules"].sort()
        out[key] = s
    return {
        "version": PROFILE_VERSION,
        "chunk": chunk,
        "captured_at": captured_at
        or _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "schemas": [x for x in schemas.split(",") if x],
        "cursor_rows": len(rows),
        "recursive_rows_skipped": recursive,
        "truncated": bool(max_rows) and len(rows) >= max_rows,
        "query_seconds": query_seconds,
        "statements": out,
    }


def combine_profiles(profiles: list[dict], chunk: str) -> dict:
    """Sum the profiles of several steps of one chunk (each step gets fresh users)."""
    out: dict[str, dict] = {}
    for p in profiles:
        for key, s in p.get("statements", {}).items():
            if key not in out:
                out[key] = json.loads(json.dumps(s))
                continue
            o = out[key]
            for f in NUM_FIELDS + ("children", "sql_id_count"):
                o[f] = o.get(f, 0) + s.get(f, 0)
            o["max_sql_ids_per_fms"] = max(o.get("max_sql_ids_per_fms", 0), s.get("max_sql_ids_per_fms", 0))
            o["plans"] = sorted(set(o.get("plans", [])) | set(s.get("plans", [])))
            o["modules"] = sorted(set(o.get("modules", [])) | set(s.get("modules", [])))
    return {
        "version": PROFILE_VERSION,
        "chunk": chunk,
        "captured_at": max((p.get("captured_at", "") for p in profiles), default=""),
        "schemas": [x for p in profiles for x in p.get("schemas", [])],
        "cursor_rows": sum(p.get("cursor_rows", 0) for p in profiles),
        "recursive_rows_skipped": sum(p.get("recursive_rows_skipped", 0) for p in profiles),
        "truncated": any(p.get("truncated") for p in profiles),
        "query_seconds": sum(p.get("query_seconds", 0) for p in profiles),
        "statements": dict(sorted(out.items())),
    }


def merge_profiles(profiles: list[dict]) -> dict:
    """Merge chunk profiles into one baseline: ``{"chunks": {chunk: profile}}``."""
    chunks = {}
    for p in profiles:
        name = p.get("chunk") or f"chunk{len(chunks)}"
        chunks[name] = p
    return {"version": PROFILE_VERSION, "chunks": dict(sorted(chunks.items()))}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd")
    ap.add_argument("--chunk", default="")
    ap.add_argument("--schemas", default="")
    ap.add_argument("--max-rows", type=int, default=0)
    ap.add_argument("--query-seconds", type=int, default=0)
    ap.add_argument("--before", help="raw CSV snapshot taken before the step (delta mode)")
    ap.add_argument("--samples", nargs="*", default=[], help="raw CSV snapshots taken during the step")
    m = sub.add_parser("merge", help="merge chunk profiles into a baseline file")
    m.add_argument("profiles", nargs="+")
    c = sub.add_parser("combine", help="sum the step profiles of one chunk")
    c.add_argument("--name", required=True)
    c.add_argument("profiles", nargs="+")
    args = ap.parse_args(argv)
    if args.cmd in ("merge", "combine"):
        profiles = []
        for path in args.profiles:
            with open(path, encoding="utf-8") as f:
                profiles.append(json.load(f))
        if args.cmd == "merge":
            result = merge_profiles(profiles)
        else:
            result = combine_profiles(profiles, args.name)
        json.dump(result, sys.stdout, indent=1, sort_keys=True)
        sys.stdout.write("\n")
        return 0
    rows = read_rows(sys.stdin.read())
    if args.samples:
        samples = []
        for path in args.samples:
            with open(path, encoding="utf-8") as f:
                try:
                    samples.append(read_rows(f.read()))
                except ValueError:
                    continue  # a sample cut short by the end of the step
        rows = merge_samples(samples + [rows])
    if args.before:
        with open(args.before, encoding="utf-8") as f:
            rows = subtract_snapshot(read_rows(f.read()), rows)
    prof = build_profile(rows, chunk=args.chunk, schemas=args.schemas,
                         max_rows=args.max_rows, query_seconds=args.query_seconds)
    json.dump(prof, sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
