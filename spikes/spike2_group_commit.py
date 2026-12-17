#!/usr/bin/env python3
"""Spike 2: Group commit sync_mode in Doris 4.1.5.

Tests:
  1. group_commit: sync_mode with group_commit_interval_ms = 1000 and 2000 (50 loads each):
     - Immediate visibility right after HTTP 200 response
     - Latency distribution (min / p50 / p95 / p99 / max / mean)
  2. 2PC (two_phase_commit: true) + group_commit: sync_mode -> confirm rejection & exact error
  3. Custom label header + group_commit: sync_mode -> confirm behaviour & exact response
  4. Version count growth over 200 small loads:
     - WITH group_commit: sync_mode (concurrent bursts of 10 workers x 20 loads = 200 loads)
     - WITHOUT group_commit (200 small loads)
     Checked via SHOW TABLETS and BE /api/compaction/show API.
"""

from __future__ import annotations

import concurrent.futures
import json
import sys
import time
import uuid

from common import (
    SPIKE_DB,
    be_http_get_json,
    doris_sql,
    ensure_spike_db,
    stream_load,
    summarize_latencies_ms,
)


def create_gc_table(table: str, interval_ms: int | None) -> None:
    doris_sql(f"DROP TABLE IF EXISTS `{SPIKE_DB}`.`{table}` FORCE;")
    props = ['"replication_num" = "1"']
    if interval_ms is not None:
        props.append(f'"group_commit_interval_ms" = "{interval_ms}"')
    ddl = f"""
    CREATE TABLE `{SPIKE_DB}`.`{table}` (
        id  BIGINT NOT NULL,
        val VARCHAR(64)
    )
    DUPLICATE KEY(id)
    DISTRIBUTED BY HASH(id) BUCKETS 1
    PROPERTIES (
        {", ".join(props)}
    );
    """
    doris_sql(ddl)


def get_tablet_versions(table: str) -> dict:
    out = doris_sql(f"SHOW TABLETS FROM `{SPIKE_DB}`.`{table}`;")
    lines = [ln.split("\t") for ln in out.strip().splitlines() if ln]
    header = lines[0]
    rows = [dict(zip(header, r)) for r in lines[1:]]
    tablet_id = rows[0]["TabletId"]
    comp = be_http_get_json(f"/api/compaction/show?tablet_id={tablet_id}")
    return {
        "tablet_id": tablet_id,
        "tablet_version": int(rows[0].get("Version", -1)),
        "show_tablets_version_count": int(rows[0].get("VersionCount", -1)),
        "compaction_rowsets_count": len(comp.get("rowsets", [])) if isinstance(comp, dict) else -1,
        "compaction_status": comp.get("status") if isinstance(comp, dict) else None,
        "compaction_cumulative_point": comp.get("cumulative point") if isinstance(comp, dict) else None,
    }


def run_50_sync_loads(table: str, interval_ms: int, count: int = 50) -> dict:
    create_gc_table(table, interval_ms)
    latencies: list[float] = []
    immediate_visible = 0
    failures = 0

    for i in range(1, count + 1):
        status, resp, elapsed = stream_load(
            table,
            f"{i},v{i}\n".encode(),
            headers={
                "column_separator": ",",
                "columns": "id,val",
                "group_commit": "sync_mode",
            },
        )
        latencies.append(elapsed)
        if status != 200 or resp.get("Status") != "Success":
            failures += 1
            continue
        # Immediately query after HTTP 200 response
        cnt = int(
            doris_sql(
                f"SELECT COUNT(*) FROM `{SPIKE_DB}`.`{table}` WHERE id = {i};",
                raw=True,
            ).strip()
        )
        if cnt == 1:
            immediate_visible += 1

    total_rows = int(doris_sql(f"SELECT COUNT(*) FROM `{SPIKE_DB}`.`{table}`;", raw=True).strip())
    return {
        "table": table,
        "group_commit_interval_ms": interval_ms,
        "loads": count,
        "failures": failures,
        "immediate_visible_count": immediate_visible,
        "total_rows": total_rows,
        "latency_ms": summarize_latencies_ms(latencies),
        "tablet_after": get_tablet_versions(table),
    }


def run_200_loads_comparison() -> dict:
    # A) 200 small loads WITHOUT group commit (10 concurrent workers x 20 loads)
    create_gc_table("spike2_ver_off", None)
    # B) 200 small loads WITH group_commit: sync_mode (10 concurrent workers x 20 loads, interval=1000ms)
    create_gc_table("spike2_ver_gc", 1000)

    def do_loads(table: str, use_gc: bool) -> dict:
        latencies: list[float] = []
        errors: list[str] = []

        def worker(wid: int) -> None:
            for seq in range(20):
                row_id = wid * 1000 + seq
                hdrs = {"column_separator": ",", "columns": "id,val"}
                if use_gc:
                    hdrs["group_commit"] = "sync_mode"
                else:
                    hdrs["label"] = f"s2_off_{wid}_{seq}_{uuid.uuid4().hex[:6]}"
                st, resp, el = stream_load(table, f"{row_id},w{wid}_{seq}\n".encode(), headers=hdrs)
                latencies.append(el)
                if st != 200 or resp.get("Status") != "Success":
                    errors.append(f"http={st} status={resp.get('Status')} msg={resp.get('Message')}")

        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(worker, w) for w in range(10)]
            for f in futs:
                f.result()
        wall = round(time.perf_counter() - t0, 3)

        rows = int(doris_sql(f"SELECT COUNT(*) FROM `{SPIKE_DB}`.`{table}`;", raw=True).strip())
        return {
            "table": table,
            "use_group_commit": use_gc,
            "loads": 200,
            "concurrency": 10,
            "wall_seconds": wall,
            "rows": rows,
            "error_count": len(errors),
            "sample_errors": errors[:3],
            "latency_ms": summarize_latencies_ms(latencies),
            "tablet_after": get_tablet_versions(table),
        }

    off_res = do_loads("spike2_ver_off", False)
    gc_res = do_loads("spike2_ver_gc", True)
    return {"without_group_commit": off_res, "with_group_commit_sync": gc_res}


def main() -> int:
    ensure_spike_db()

    # 1. Test 2PC + group_commit and custom label + group_commit first (fast)
    create_gc_table("spike2_edge", 1000)

    st_2pc, resp_2pc, _ = stream_load(
        "spike2_edge",
        b"1,twopc_test\n",
        headers={
            "column_separator": ",",
            "columns": "id,val",
            "group_commit": "sync_mode",
            "two_phase_commit": "true",
        },
    )

    custom_label = f"custom_gc_lbl_{uuid.uuid4().hex[:8]}"
    st_lbl, resp_lbl, _ = stream_load(
        "spike2_edge",
        b"2,custom_label_test\n",
        headers={
            "column_separator": ",",
            "columns": "id,val",
            "group_commit": "sync_mode",
            "label": custom_label,
        },
    )

    # 2. 50 sequential sync_mode loads for interval 1000ms and 2000ms
    res_1000 = run_50_sync_loads("spike2_gc_1000", 1000, count=50)
    res_2000 = run_50_sync_loads("spike2_gc_2000", 2000, count=50)

    # 3. 200 small loads version count comparison
    res_ver = run_200_loads_comparison()

    report = {
        "twopc_plus_group_commit": {"http": st_2pc, "response": resp_2pc},
        "custom_label_plus_group_commit": {
            "requested_label": custom_label,
            "http": st_lbl,
            "response": resp_lbl,
        },
        "sync_50_interval_1000ms": res_1000,
        "sync_50_interval_2000ms": res_2000,
        "version_growth_200_loads": res_ver,
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
