#!/usr/bin/env python3
"""Spike 3: ALTER TABLE a REPLACE WITH TABLE b PROPERTIES('swap'='true').

Tests:
  1. Atomicity under continuous SELECT COUNT(*) reader loop on `a` during swap.
  2. Sequence column property (`function_column.sequence_col`) preserved & functional after swap.
  3. VIEW defined on `a` (like `raw_v`): does it follow the name `a` to the new table or stick to old?
  4. In-flight long `INSERT INTO a SELECT ...` during swap: which physical table ends up with the rows?
  5. In-flight slow Stream Load into `a` during swap: which physical table ends up with the rows?
"""

from __future__ import annotations

import json
import sys
import threading
import time
import uuid

from common import SPIKE_DB, doris_sql, ensure_spike_db, stream_load


def create_mow_table(name: str) -> None:
    doris_sql(f"DROP TABLE IF EXISTS `{SPIKE_DB}`.`{name}` FORCE;")
    doris_sql(
        f"""
        CREATE TABLE `{SPIKE_DB}`.`{name}` (
            id    BIGINT NOT NULL,
            tag   VARCHAR(32) NOT NULL,
            __seq LARGEINT NOT NULL
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "function_column.sequence_col" = "__seq"
        );
        """
    )


def test_atomic_swap_view_and_seq() -> dict:
    doris_sql(f"DROP VIEW IF EXISTS `{SPIKE_DB}`.spike3_v_a;")
    create_mow_table("spike3_a")
    create_mow_table("spike3_b")

    # Populate a (100 rows, tag='old_a') and b (200 rows, tag='new_b')
    csv_a = "\n".join(f"{i},old_a,100" for i in range(1, 101)) + "\n"
    csv_b = "\n".join(f"{i},new_b,200" for i in range(1, 201)) + "\n"
    stream_load("spike3_a", csv_a.encode(), {"column_separator": ",", "columns": "id,tag,__seq"})
    stream_load("spike3_b", csv_b.encode(), {"column_separator": ",", "columns": "id,tag,__seq"})

    doris_sql(
        f"CREATE VIEW `{SPIKE_DB}`.spike3_v_a AS SELECT id, tag, __seq FROM `{SPIKE_DB}`.spike3_a;"
    )

    view_before = doris_sql(
        f"SELECT COUNT(*), MIN(tag), MAX(tag) FROM `{SPIKE_DB}`.spike3_v_a;", raw=True
    ).strip().split("\t")

    # Background reader loop on `a` during swap
    stop_evt = threading.Event()
    observed: list[tuple[str, str, str]] = []
    reader_errors: list[str] = []

    def reader() -> None:
        while not stop_evt.is_set():
            try:
                line = doris_sql(
                    f"SELECT COUNT(*), MIN(tag), MAX(tag) FROM `{SPIKE_DB}`.spike3_a;",
                    raw=True,
                ).strip()
                observed.append(tuple(line.split("\t")))
            except Exception as exc:
                reader_errors.append(str(exc))

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    time.sleep(0.3)

    t0 = time.perf_counter()
    doris_sql(
        f"ALTER TABLE `{SPIKE_DB}`.spike3_a REPLACE WITH TABLE spike3_b PROPERTIES('swap' = 'true');"
    )
    swap_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    time.sleep(0.3)
    stop_evt.set()
    t.join(timeout=5)

    distinct_states = sorted(set(observed))
    transitions = 0
    for i in range(1, len(observed)):
        if observed[i] != observed[i - 1]:
            transitions += 1

    # Check both table names after swap
    a_after = doris_sql(
        f"SELECT COUNT(*), MIN(tag), MAX(tag) FROM `{SPIKE_DB}`.spike3_a;", raw=True
    ).strip().split("\t")
    b_after = doris_sql(
        f"SELECT COUNT(*), MIN(tag), MAX(tag) FROM `{SPIKE_DB}`.spike3_b;", raw=True
    ).strip().split("\t")

    # Check VIEW after swap
    view_after = doris_sql(
        f"SELECT COUNT(*), MIN(tag), MAX(tag) FROM `{SPIKE_DB}`.spike3_v_a;", raw=True
    ).strip().split("\t")
    show_create_view = doris_sql(f"SHOW CREATE VIEW `{SPIKE_DB}`.spike3_v_a;", raw=True).strip()

    # Check sequence_col preserved on `a` (and functional!)
    ddl_a = doris_sql(f"SHOW CREATE TABLE `{SPIKE_DB}`.spike3_a;", raw=True)
    seq_prop_present = '"function_column.sequence_col" = "__seq"' in ddl_a
    # Try writing stale __seq=50 for id=1 (currently __seq=200, tag='new_b') -> must keep 'new_b'
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike3_a VALUES (1, 'stale_after_swap', 50);")
    # Try writing newer __seq=300 for id=2 -> must update to 'fresh_after_swap'
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike3_a VALUES (2, 'fresh_after_swap', 300);")
    seq_check = [
        line.split("\t")
        for line in doris_sql(
            f"SELECT id, tag, CAST(__seq AS STRING) FROM `{SPIKE_DB}`.spike3_a WHERE id IN (1, 2) ORDER BY id;",
            raw=True,
        )
        .strip()
        .splitlines()
    ]

    return {
        "swap_latency_ms": swap_ms,
        "reader_samples": len(observed),
        "reader_errors": reader_errors,
        "reader_distinct_states": [list(s) for s in distinct_states],
        "reader_state_transitions": transitions,
        "a_after": a_after,
        "b_after": b_after,
        "view_before": view_before,
        "view_after": view_after,
        "view_followed_name": view_after == a_after,
        "show_create_view": show_create_view,
        "sequence_col_property_preserved": seq_prop_present,
        "sequence_col_behavior_after_swap": seq_check,
    }


def test_inflight_insert_during_swap() -> dict:
    create_mow_table("spike3_ins_a")
    create_mow_table("spike3_ins_b")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike3_ins_a VALUES (1, 'orig_a', 10);")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike3_ins_b VALUES (2, 'orig_b', 10);")

    ins_result: dict = {}

    def run_insert() -> None:
        t0 = time.perf_counter()
        try:
            # Hold INSERT open for ~2s via SLEEP(2) on row 0 so swap completes mid-flight
            doris_sql(
                f"""
                INSERT INTO `{SPIKE_DB}`.spike3_ins_a
                SELECT number + 1000, 'inflight_insert', 500
                FROM numbers("number" = "1000")
                WHERE SLEEP(CASE WHEN number = 0 THEN 2 ELSE 0 END) = 1 OR number > 0;
                """
            )
            ins_result["status"] = "succeeded"
        except Exception as exc:
            ins_result["status"] = "failed"
            ins_result["error"] = str(exc)
        ins_result["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)

    th = threading.Thread(target=run_insert)
    th.start()
    time.sleep(0.5)
    t_sw = time.perf_counter()
    swap_err = None
    try:
        doris_sql(
            f"ALTER TABLE `{SPIKE_DB}`.spike3_ins_a REPLACE WITH TABLE spike3_ins_b PROPERTIES('swap' = 'true');"
        )
    except Exception as exc:
        swap_err = str(exc)
    swap_ms = round((time.perf_counter() - t_sw) * 1000.0, 2)
    th.join(timeout=60)

    a_counts = doris_sql(
        f"SELECT tag, COUNT(*) FROM `{SPIKE_DB}`.spike3_ins_a GROUP BY tag ORDER BY tag;",
        raw=True,
    ).strip().splitlines()
    b_counts = doris_sql(
        f"SELECT tag, COUNT(*) FROM `{SPIKE_DB}`.spike3_ins_b GROUP BY tag ORDER BY tag;",
        raw=True,
    ).strip().splitlines()

    return {
        "insert_result": ins_result,
        "swap_ms": swap_ms,
        "swap_error": swap_err,
        "table_a_after_swap_counts": a_counts,
        "table_b_after_swap_counts": b_counts,
    }


def test_inflight_stream_load_during_swap() -> dict:
    create_mow_table("spike3_sl_a")
    create_mow_table("spike3_sl_b")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike3_sl_a VALUES (1, 'orig_a', 10);")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike3_sl_b VALUES (2, 'orig_b', 10);")

    # Build a ~400 KB CSV payload sent slowly in 20 chunks x 0.1s (~2 seconds total)
    payload = ("\n".join(f"{10000 + i},inflight_sl,500" for i in range(15000)) + "\n").encode()
    sl_result: dict = {}

    def run_sl() -> None:
        st, resp, el = stream_load(
            "spike3_sl_a",
            payload,
            headers={
                "column_separator": ",",
                "columns": "id,tag,__seq",
                "label": f"s3_inflight_sl_{uuid.uuid4().hex[:8]}",
            },
            chunk_delay=0.1,
            chunk_size=max(1024, len(payload) // 20),
        )
        sl_result["http"] = st
        sl_result["response"] = resp
        sl_result["elapsed_ms"] = round(el * 1000.0, 2)

    th = threading.Thread(target=run_sl)
    th.start()
    # Wait ~0.6s so Stream Load has already started txn & streaming chunks to BE, then swap!
    time.sleep(0.6)
    t_sw = time.perf_counter()
    swap_err = None
    try:
        doris_sql(
            f"ALTER TABLE `{SPIKE_DB}`.spike3_sl_a REPLACE WITH TABLE spike3_sl_b PROPERTIES('swap' = 'true');"
        )
    except Exception as exc:
        swap_err = str(exc)
    swap_ms = round((time.perf_counter() - t_sw) * 1000.0, 2)
    th.join(timeout=60)

    a_counts = doris_sql(
        f"SELECT tag, COUNT(*) FROM `{SPIKE_DB}`.spike3_sl_a GROUP BY tag ORDER BY tag;",
        raw=True,
    ).strip().splitlines()
    b_counts = doris_sql(
        f"SELECT tag, COUNT(*) FROM `{SPIKE_DB}`.spike3_sl_b GROUP BY tag ORDER BY tag;",
        raw=True,
    ).strip().splitlines()

    return {
        "stream_load_result": sl_result,
        "swap_ms": swap_ms,
        "swap_error": swap_err,
        "table_a_after_swap_counts": a_counts,
        "table_b_after_swap_counts": b_counts,
    }


def main() -> int:
    ensure_spike_db()
    out = {
        "atomic_swap_view_and_seq": test_atomic_swap_view_and_seq(),
        "inflight_insert_during_swap": test_inflight_insert_during_swap(),
        "inflight_stream_load_during_swap": test_inflight_stream_load_during_swap(),
    }
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
