#!/usr/bin/env python3
"""Compare two Oracle load profiles (scripts/oracle-load-profile.sh output, or a baseline
made of several chunk profiles) and flag statements that load Oracle more.

Usage:
  scripts/oracle-load-diff.py BASE.json NEW.json [--chunk NAME] [--all] [--json]

Flags (exit code 1 when any is raised):
  GETS      buffer gets per execution > 2x the base and at least --gets-floor more
  CPU       CPU us per execution > 3x the base and at least --cpu-floor-us (10 ms) more,
            judged only with --cpu-min-execs (5) executions on both sides (the VM is noisy:
            two runs of the same code differ up to 10x on statements run 2-3 times)
  FULLSCAN  a plan gained TABLE ACCESS FULL / INDEX FAST FULL SCAN on an object the base
            plan reached with an index range/unique/skip scan or by ROWID
  NEW       a statement with no baseline entry
  LITERAL   several SQL_IDs under one FORCE_MATCHING_SIGNATURE where the base had none
            (texts differ only in literals: a missing bind)

Statements with fewer than --min-execs executions on either side are reported but not
flagged for GETS (one cold execution says little). A GETS rise that comes with more hard
parses per execution is noted, not flagged: the parse's recursive gets are charged to the
cursor. Hard parses (V$SQL LOADS) and
rows per execution are shown for review. Exit code 2 on bad input.
"""

from __future__ import annotations

import argparse
import json
import sys

FULL_OPS = ("TABLE ACCESS FULL ", "INDEX FAST FULL SCAN ")
INDEXED_OPS = (
    "INDEX RANGE SCAN ",
    "INDEX UNIQUE SCAN ",
    "INDEX SKIP SCAN ",
    "INDEX RANGE SCAN DESCENDING ",
    "INDEX FULL SCAN ",
    "TABLE ACCESS BY INDEX ROWID ",
    "TABLE ACCESS BY INDEX ROWID BATCHED ",
    "TABLE ACCESS BY USER ROWID ",
    "TABLE ACCESS BY ROWID RANGE ",
)
DEFAULTS = {
    "gets_ratio": 2.0,
    "gets_floor": 50.0,
    "cpu_ratio": 3.0,
    "cpu_floor_us": 10000.0,
    "min_execs": 2,
    "cpu_min_execs": 5,
}


def per_exec(s: dict, field: str) -> float:
    ex = s.get("executions", 0) or 0
    return (s.get(field, 0) or 0) / ex if ex else 0.0


def _ops(plans: list[str], prefixes: tuple[str, ...]) -> dict[str, str]:
    """object -> plan step, for steps that start with one of `prefixes`."""
    out = {}
    for plan in plans or []:
        for step in plan.split(";"):
            for pre in prefixes:
                if step.startswith(pre):
                    obj = step[len(pre):].strip()
                    if obj:
                        out.setdefault(obj, step)
    return out


def _is_dictionary(obj: str) -> bool:
    # Plan objects are OWNER.NAME. Dictionary (SYS) plans of catalog views change with
    # adaptive plans and are judged by their buffer gets, not by full scans of X$/OBJ$.
    return obj.startswith("SYS.") or "." not in obj


def plan_regressions(base_plans: list[str], new_plans: list[str]) -> list[str]:
    """Full-scan steps of `new_plans` on non-dictionary objects that the base never scanned
    fully, when the base plan used index or ROWID access."""
    if not base_plans:
        return []
    base_full = set(_ops(base_plans, FULL_OPS))
    if not _ops(base_plans, INDEXED_OPS):
        return []
    return [
        step
        for obj, step in sorted(_ops(new_plans, FULL_OPS).items())
        if obj not in base_full and not _is_dictionary(obj)
    ]


def chunks_of(profile: dict) -> dict[str, dict]:
    if "chunks" in profile:
        return profile["chunks"]
    if "statements" in profile:
        return {profile.get("chunk") or "-": profile}
    raise ValueError("not an Oracle load profile (no 'chunks' or 'statements')")


def compare_statements(base: dict, new: dict, opts: dict | None = None) -> list[dict]:
    """Rows for one chunk: base/new are `statements` maps."""
    o = {**DEFAULTS, **(opts or {})}
    rows = []
    for key in sorted(set(base) | set(new)):
        b, n = base.get(key), new.get(key)
        row = {"key": key, "flags": [], "text": ((n or b).get("sample_text") or "")[:90]}
        for side, s in (("base", b), ("new", n)):
            if s is None:
                row[side] = None
                continue
            row[side] = {
                "executions": s.get("executions", 0),
                "gets_per_exec": per_exec(s, "buffer_gets"),
                "cpu_us_per_exec": per_exec(s, "cpu_time_us"),
                "rows_per_exec": per_exec(s, "rows_processed"),
                "loads": s.get("loads", 0),
                "parse_calls": s.get("parse_calls", 0),
                "plans": s.get("plans", []),
                "max_sql_ids_per_fms": s.get("max_sql_ids_per_fms", 0),
            }
        if n is None:
            row["status"] = "gone"
            rows.append(row)
            continue
        if b is None:
            row["status"] = "new"
            row["flags"].append("NEW")
            if n.get("max_sql_ids_per_fms", 0) > 1:
                row["flags"].append("LITERAL")
            rows.append(row)
            continue
        row["status"] = "both"
        bs, ns = row["base"], row["new"]
        enough = bs["executions"] >= o["min_execs"] and ns["executions"] >= o["min_execs"]
        bg, ng = bs["gets_per_exec"], ns["gets_per_exec"]
        if enough and ng > o["gets_ratio"] * bg and ng - bg >= o["gets_floor"]:
            # A hard parse's recursive dictionary gets are charged to the cursor. When hard
            # parses per execution rose too (shared pool churn between runs), the rise is
            # the parse, not the plan: note it, and judge the hard parses instead.
            if ns["loads"] * bs["executions"] > bs["loads"] * ns["executions"]:
                row["notes"] = ["gets rose with hard parses"]
            else:
                row["flags"].append("GETS")
        bc, nc = bs["cpu_us_per_exec"], ns["cpu_us_per_exec"]
        cpu_enough = min(bs["executions"], ns["executions"]) >= o["cpu_min_execs"]
        if cpu_enough and nc > o["cpu_ratio"] * bc and nc - bc >= o["cpu_floor_us"]:
            row["flags"].append("CPU")
        reg = plan_regressions(b.get("plans", []), n.get("plans", []))
        if reg:
            row["flags"].append("FULLSCAN")
            row["plan_regressions"] = reg
        if n.get("max_sql_ids_per_fms", 0) > 1 and b.get("max_sql_ids_per_fms", 0) <= 1:
            row["flags"].append("LITERAL")
        rows.append(row)
    return rows


def compare(base_profile: dict, new_profile: dict, opts: dict | None = None,
            chunk: str | None = None) -> dict[str, list[dict]]:
    base_chunks, new_chunks = chunks_of(base_profile), chunks_of(new_profile)
    names = [chunk] if chunk else sorted(new_chunks)
    out = {}
    for name in names:
        if name not in new_chunks:
            raise ValueError(f"chunk '{name}' not in the new profile")
        base_stmts = base_chunks.get(name, {}).get("statements", {})
        out[name] = compare_statements(base_stmts, new_chunks[name]["statements"], opts)
    return out


def _fmt(v: float) -> str:
    if v >= 100:
        return f"{v:.0f}"
    if v >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def _side(s: dict | None) -> list[str]:
    if s is None:
        return ["-"] * 5
    return [str(s["executions"]), _fmt(s["gets_per_exec"]), _fmt(s["cpu_us_per_exec"]),
            _fmt(s["rows_per_exec"]), str(s["loads"])]


def render(result: dict[str, list[dict]], show_all: bool = False) -> str:
    lines = []
    for chunk, rows in result.items():
        flagged = [r for r in rows if r["flags"]]
        lines.append(f"## Oracle load diff: {chunk}")
        lines.append("")
        lines.append(
            f"{len(rows)} statements ({sum(r['status'] == 'new' for r in rows)} new, "
            f"{sum(r['status'] == 'gone' for r in rows)} gone), {len(flagged)} flagged."
        )
        lines.append("")
        shown = rows if show_all else flagged
        if not shown:
            continue
        lines.append("| flags | statement | exec b/n | gets/exec b/n | CPU us/exec b/n | rows/exec b/n | hard parses b/n | plan (new) | text |")
        lines.append("|---|---|---|---|---|---|---|---|---|")
        for r in shown:
            b, n = _side(r["base"]), _side(r["new"])
            plan = ""
            if r.get("plan_regressions"):
                plan = "+" + ", +".join(r["plan_regressions"])
            elif r["new"] and r["new"]["plans"]:
                plan = r["new"]["plans"][0][:80]
            text = r["text"].replace("|", "\\|")
            if r.get("notes"):
                text = "(" + "; ".join(r["notes"]) + ") " + text
            lines.append(
                f"| {' '.join(r['flags']) or 'ok'} | `{r['key']}` | {b[0]}/{n[0]} | {b[1]}/{n[1]} | "
                f"{b[2]}/{n[2]} | {b[3]}/{n[3]} | {b[4]}/{n[4]} | {plan.replace('|', '/')} | {text} |"
            )
        lines.append("")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("base")
    ap.add_argument("new")
    ap.add_argument("--chunk", help="compare only this chunk")
    ap.add_argument("--all", action="store_true", help="list every statement, not only flagged ones")
    ap.add_argument("--json", action="store_true", help="print the comparison as JSON")
    ap.add_argument("--gets-ratio", type=float, default=DEFAULTS["gets_ratio"])
    ap.add_argument("--gets-floor", type=float, default=DEFAULTS["gets_floor"])
    ap.add_argument("--cpu-ratio", type=float, default=DEFAULTS["cpu_ratio"])
    ap.add_argument("--cpu-floor-us", type=float, default=DEFAULTS["cpu_floor_us"])
    ap.add_argument("--min-execs", type=int, default=DEFAULTS["min_execs"])
    ap.add_argument("--cpu-min-execs", type=int, default=DEFAULTS["cpu_min_execs"])
    args = ap.parse_args(argv)
    try:
        with open(args.base, encoding="utf-8") as f:
            base = json.load(f)
        with open(args.new, encoding="utf-8") as f:
            new = json.load(f)
        opts = {
            "gets_ratio": args.gets_ratio,
            "gets_floor": args.gets_floor,
            "cpu_ratio": args.cpu_ratio,
            "cpu_floor_us": args.cpu_floor_us,
            "min_execs": args.min_execs,
            "cpu_min_execs": args.cpu_min_execs,
        }
        result = compare(base, new, opts, args.chunk)
    except (OSError, ValueError, KeyError) as e:
        print(f"oracle-load-diff: {e}", file=sys.stderr)
        return 2
    if args.json:
        json.dump(result, sys.stdout, indent=1, sort_keys=True)
        sys.stdout.write("\n")
    else:
        sys.stdout.write(render(result, args.all))
    return 1 if any(r["flags"] for rows in result.values() for r in rows) else 0


if __name__ == "__main__":
    sys.exit(main())
