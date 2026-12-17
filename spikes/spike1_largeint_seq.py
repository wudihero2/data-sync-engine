#!/usr/bin/env python3
"""Spike 1: LARGEINT as function_column.sequence_col in Doris 4.1.5 UNIQUE MOW."""

from __future__ import annotations

import json
import sys
import uuid

from common import SPIKE_DB, doris_sql, ensure_spike_db, stream_load


def test_sequence_type(col_type: str, table: str, values: list[tuple[int, int, str]]) -> dict:
    """Create UNIQUE MOW table with col_type sequence column and test ordering semantics."""
    doris_sql(f"DROP TABLE IF EXISTS `{SPIKE_DB}`.`{table}` FORCE;")
    ddl = f"""
    CREATE TABLE `{SPIKE_DB}`.`{table}` (
        id    BIGINT NOT NULL,
        val   VARCHAR(64),
        __seq {col_type} NOT NULL
    )
    UNIQUE KEY(id)
    DISTRIBUTED BY HASH(id) BUCKETS 2
    PROPERTIES (
        "replication_num" = "1",
        "enable_unique_key_merge_on_write" = "true",
        "function_column.sequence_col" = "__seq"
    );
    """
    result: dict = {"col_type": col_type, "create_ok": False}
    try:
        doris_sql(ddl)
        result["create_ok"] = True
    except Exception as exc:
        result["create_error"] = str(exc)
        return result

    # 1. INSERT out-of-order: write high seq first, then lower seq -> high must win
    hi_seq = values[-1][1]
    mid_seq = values[len(values) // 2][1]
    lo_seq = values[0][1]

    doris_sql(f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES (1, 'insert_hi', {hi_seq});")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES (1, 'insert_lo_later', {lo_seq});")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES (1, 'insert_mid_later', {mid_seq});")

    # 2. Stream Load out-of-order across two loads: high seq first, lower seq second
    csv_hi = "\n".join(f"{k},{label},{seq}" for k, seq, label in values[::-1]) + "\n"
    st1, resp1, _ = stream_load(
        table,
        csv_hi.encode(),
        headers={
            "column_separator": ",",
            "columns": "id,val,__seq",
            "label": f"s1_{table}_hi_{uuid.uuid4().hex[:8]}",
        },
    )
    # Now send smaller sequences for the same keys in a second Stream Load
    csv_lo = "\n".join(f"{k},{label}_stale,{seq - 1}" for k, seq, label in values if seq > 0) + "\n"
    st2, resp2, _ = stream_load(
        table,
        csv_lo.encode(),
        headers={
            "column_separator": ",",
            "columns": "id,val,__seq",
            "label": f"s1_{table}_lo_{uuid.uuid4().hex[:8]}",
        },
    )

    # 3. Equal sequence test: two separate writes with exact same __seq -> does later win?
    eq_seq = values[-2][1]
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES (900, 'eq_first_insert', {eq_seq});")
    doris_sql(f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES (900, 'eq_second_insert', {eq_seq});")

    st3, resp3, _ = stream_load(
        table,
        f"901,eq_first_sl,{eq_seq}\n".encode(),
        headers={
            "column_separator": ",",
            "columns": "id,val,__seq",
            "label": f"s1_{table}_eq1_{uuid.uuid4().hex[:8]}",
        },
    )
    st4, resp4, _ = stream_load(
        table,
        f"901,eq_second_sl,{eq_seq}\n".encode(),
        headers={
            "column_separator": ",",
            "columns": "id,val,__seq",
            "label": f"s1_{table}_eq2_{uuid.uuid4().hex[:8]}",
        },
    )

    # 4. Same-batch out-of-order + equal sequence via Stream Load
    csv_same = (
        f"902,same_batch_hi,{hi_seq}\n"
        f"902,same_batch_lo,{lo_seq}\n"
        f"903,same_batch_eq_1,{eq_seq}\n"
        f"903,same_batch_eq_2,{eq_seq}\n"
    )
    st5, resp5, _ = stream_load(
        table,
        csv_same.encode(),
        headers={
            "column_separator": ",",
            "columns": "id,val,__seq",
            "label": f"s1_{table}_same_{uuid.uuid4().hex[:8]}",
        },
    )

    rows_raw = doris_sql(
        f"SELECT id, val, CAST(__seq AS STRING) FROM `{SPIKE_DB}`.`{table}` ORDER BY id;",
        raw=True,
    ).strip()
    rows = [line.split("\t") for line in rows_raw.splitlines() if line]

    result.update(
        {
            "stream_loads": [
                {"step": "hi", "http": st1, "status": resp1.get("Status"), "msg": resp1.get("Message")},
                {"step": "lo_stale", "http": st2, "status": resp2.get("Status"), "msg": resp2.get("Message")},
                {"step": "eq1", "http": st3, "status": resp3.get("Status")},
                {"step": "eq2", "http": st4, "status": resp4.get("Status")},
                {"step": "same_batch", "http": st5, "status": resp5.get("Status")},
            ],
            "rows": rows,
        }
    )
    return result


def main() -> int:
    ensure_spike_db()

    # Design 4.1 formula: epoch * 2^96 + serial * 2^32 + sub
    two_64 = 1 << 64
    two_96 = 1 << 96
    two_126 = 1 << 126

    largeint_cases = [
        (10, 100, "small_100"),
        (20, two_64 + 1, "above_2p64"),
        (30, two_64 + 999999999, "above_2p64_plus"),
        (40, (1 * two_96) + (1234567890123 * (1 << 32)) + 0, "epoch1_B"),
        (50, (1 * two_96) + (1234567890123 * (1 << 32)) + 1, "epoch1_U"),
        (60, two_126 - 1000, "near_2p126_a"),
        (70, two_126, "at_2p126"),
    ]
    # Also explicitly test B (sub=0) vs U (sub=1) on the SAME key (id=45)
    res_largeint = test_sequence_type("LARGEINT", "spike1_largeint", largeint_cases)

    if res_largeint["create_ok"]:
        b_seq = (1 * two_96) + (9876543210 * (1 << 32)) + 0
        u_seq = (1 * two_96) + (9876543210 * (1 << 32)) + 1
        # Write U first, then B later -> U must win
        doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike1_largeint VALUES (45, 'U_row', {u_seq});")
        doris_sql(f"INSERT INTO `{SPIKE_DB}`.spike1_largeint VALUES (45, 'B_row_late', {b_seq});")
        bu_row = doris_sql(
            f"SELECT id, val, CAST(__seq AS STRING) FROM `{SPIKE_DB}`.spike1_largeint WHERE id = 45;",
            raw=True,
        ).strip()
        res_largeint["b_vs_u_same_serial"] = bu_row.split("\t") if bu_row else []

    out = {"largeint": res_largeint}

    if not res_largeint["create_ok"]:
        bigint_cases = [
            (10, 100, "small_100"),
            (20, (1 << 48) + 1, "epoch1_lo"),
            (30, (1 << 62) - 10, "near_2p62"),
            (40, (1 << 62), "at_2p62"),
        ]
        out["bigint_fallback"] = test_sequence_type("BIGINT", "spike1_bigint", bigint_cases)

    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
