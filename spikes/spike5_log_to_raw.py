#!/usr/bin/env python3
"""Spike 5: Log -> raw apply at scale (1M log rows + 100k batch range) in Doris 4.1.5.

Builds:
  - dse_spike.spike5_log  (DUPLICATE KEY, VARIANT json_payload, 1,000,000 rows in 10 batches)
  - dse_spike.spike5_raw_100k (UNIQUE MOW with LARGEINT __seq, applied for batch 1 = 100k rows)
  - dse_spike.spike5_raw_1m   (UNIQUE MOW with LARGEINT __seq, applied for batches 1..10 = 1M rows)

Verifies Doris apply SQL (docs/schema.md 3.1) against an exact Python reference state.
"""

from __future__ import annotations

import json
import random
import sys
import time
import uuid
from decimal import Decimal

from common import SPIKE_DB, doris_sql, doris_sql_timed, ensure_spike_db, stream_load

STATUSES = ("ACTIVE", "HOLD", "RUN", "WAIT", "DONE")


def create_tables() -> None:
    for tbl in ("spike5_log", "spike5_raw_100k", "spike5_raw_1m"):
        doris_sql(f"DROP TABLE IF EXISTS `{SPIKE_DB}`.`{tbl}` FORCE;")

    doris_sql(
        f"""
        CREATE TABLE `{SPIKE_DB}`.spike5_log (
            __cdc_date        DATE         NOT NULL,
            __serial_id       BIGINT       NOT NULL,
            __op              CHAR(1)      NOT NULL,
            __cdc_created_at  DATETIME(6)  NOT NULL,
            __src             VARCHAR(16)  NOT NULL,
            __epoch           INT          NOT NULL,
            __seq             LARGEINT     NOT NULL,
            __batch_id        BIGINT       NOT NULL,
            __split_id        BIGINT       NULL,
            __job_id          BIGINT       NOT NULL,
            __worker          VARCHAR(64)  NOT NULL,
            __label           VARCHAR(128) NOT NULL,
            __log_id          BIGINT       NOT NULL,
            __extracted_at    DATETIME(6)  NOT NULL,
            __ingested_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
            json_payload      VARIANT      NOT NULL
        )
        DUPLICATE KEY (__cdc_date, __serial_id)
        PARTITION BY RANGE (__cdc_date) (
            PARTITION p20261201 VALUES [('2026-12-01'), ('2026-12-02')),
            PARTITION p20261202 VALUES [('2026-12-02'), ('2026-12-03')),
            PARTITION p20261203 VALUES [('2026-12-03'), ('2026-12-04')),
            PARTITION p20261204 VALUES [('2026-12-04'), ('2026-12-05')),
            PARTITION p20261205 VALUES [('2026-12-05'), ('2026-12-06')),
            PARTITION p20261206 VALUES [('2026-12-06'), ('2026-12-07')),
            PARTITION p20261207 VALUES [('2026-12-07'), ('2026-12-08')),
            PARTITION p20261208 VALUES [('2026-12-08'), ('2026-12-09')),
            PARTITION p20261209 VALUES [('2026-12-09'), ('2026-12-10')),
            PARTITION p20261210 VALUES [('2026-12-10'), ('2026-12-11'))
        )
        DISTRIBUTED BY HASH (__serial_id) BUCKETS 8
        PROPERTIES ("replication_num" = "1");
        """
    )

    for raw_tbl in ("spike5_raw_100k", "spike5_raw_1m"):
        doris_sql(
            f"""
            CREATE TABLE `{SPIKE_DB}`.`{raw_tbl}` (
                LOT_ID              VARCHAR(64)    NOT NULL,
                SEQ_NO              INT            NOT NULL,
                QTY                 DECIMAL(18,4)  NULL,
                STATUS              VARCHAR(16)    NULL,
                UPDATED_AT          DATETIME(6)    NULL,
                __serial_id         BIGINT         NULL,
                __op                CHAR(1)        NULL,
                __cdc_created_at    DATETIME(6)    NULL,
                __src               VARCHAR(16)    NOT NULL,
                __epoch             INT            NOT NULL,
                __log_id            BIGINT         NULL,
                __batch_id          BIGINT         NULL,
                __ingested_at       DATETIME(6)    NULL,
                __seq               LARGEINT       NOT NULL,
                __mode              VARCHAR(16)    NOT NULL,
                __job_id            BIGINT         NOT NULL,
                __split_id          BIGINT         NULL,
                __worker            VARCHAR(64)    NOT NULL,
                __extracted_at      DATETIME(6)    NOT NULL,
                __is_deleted        TINYINT        NOT NULL DEFAULT 0,
                __deleted_at        DATETIME(6)    NULL,
                __write_id          BIGINT         NOT NULL,
                __written_at        DATETIME(6)    NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
            )
            UNIQUE KEY (LOT_ID, SEQ_NO)
            DISTRIBUTED BY HASH (LOT_ID) BUCKETS 8
            PROPERTIES (
                "replication_num" = "1",
                "enable_unique_key_merge_on_write" = "true",
                "function_column.sequence_col" = "__seq"
            );
            """
        )


def encode_seq(epoch: int, serial_id: int, op: str) -> int:
    sub = 1 if op == "U" else 0
    return (epoch << 96) + (serial_id << 32) + sub


def apply_sql(target_table: str, batch_lo: int, batch_hi: int, min_date: str, write_id_base: int) -> dict:
    # Step 1: I / U / D (deduplicated per key by max __seq within batch range)
    sql_iud = f"""
    INSERT INTO `{SPIKE_DB}`.`{target_table}`
        (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT,
         __serial_id, __op, __cdc_created_at, __src, __epoch,
         __log_id, __batch_id, __ingested_at,
         __seq, __mode, __job_id, __worker, __extracted_at,
         __is_deleted, __deleted_at, __write_id)
    SELECT
        CAST(json_payload['LOT_ID'] AS VARCHAR(64)),
        CAST(json_payload['SEQ_NO'] AS INT),
        CAST(json_payload['QTY'] AS DECIMAL(18,4)),
        CAST(json_payload['STATUS'] AS VARCHAR(16)),
        CAST(json_payload['UPDATED_AT'] AS DATETIME(6)),
        __serial_id, __op, __cdc_created_at, __src, __epoch,
        __log_id, __batch_id, __ingested_at,
        __seq, 'cdc', 100, 'spike-worker', __extracted_at,
        IF(__op = 'D', 1, 0),
        IF(__op = 'D', __cdc_created_at, NULL),
        {write_id_base} + rn2
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(json_payload['LOT_ID'] AS VARCHAR(64)),
                             CAST(json_payload['SEQ_NO'] AS INT)
                ORDER BY __seq DESC
            ) AS rn,
            ROW_NUMBER() OVER () AS rn2
        FROM `{SPIKE_DB}`.spike5_log
        WHERE __batch_id BETWEEN {batch_lo} AND {batch_hi}
          AND __cdc_date >= '{min_date}'
          AND __op IN ('I', 'U', 'D')
    ) t
    WHERE rn = 1;
    """

    # Step 2: B whose UK differs from matching U (same __serial_id) -> soft-delete old UK
    sql_bu_uk = f"""
    INSERT INTO `{SPIKE_DB}`.`{target_table}`
        (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT,
         __serial_id, __op, __cdc_created_at, __src, __epoch,
         __log_id, __batch_id, __ingested_at,
         __seq, __mode, __job_id, __worker, __extracted_at,
         __is_deleted, __deleted_at, __write_id)
    SELECT
        b_lot_id, b_seq_no, b_qty, b_status, b_updated_at,
        __serial_id, 'B', __cdc_created_at, __src, __epoch,
        __log_id, __batch_id, __ingested_at,
        __seq, 'cdc', 100, 'spike-worker', __extracted_at,
        1, __cdc_created_at,
        {write_id_base + 10_000_000} + rn2
    FROM (
        SELECT
            CAST(b.json_payload['LOT_ID'] AS VARCHAR(64)) AS b_lot_id,
            CAST(b.json_payload['SEQ_NO'] AS INT) AS b_seq_no,
            CAST(b.json_payload['QTY'] AS DECIMAL(18,4)) AS b_qty,
            CAST(b.json_payload['STATUS'] AS VARCHAR(16)) AS b_status,
            CAST(b.json_payload['UPDATED_AT'] AS DATETIME(6)) AS b_updated_at,
            b.__serial_id, b.__cdc_created_at, b.__src, b.__epoch,
            b.__log_id, b.__batch_id, b.__ingested_at,
            b.__seq, b.__extracted_at,
            ROW_NUMBER() OVER (
                PARTITION BY CAST(b.json_payload['LOT_ID'] AS VARCHAR(64)),
                             CAST(b.json_payload['SEQ_NO'] AS INT)
                ORDER BY b.__seq DESC
            ) AS rn,
            ROW_NUMBER() OVER () AS rn2
        FROM `{SPIKE_DB}`.spike5_log b
        JOIN `{SPIKE_DB}`.spike5_log u
          ON u.__serial_id = b.__serial_id
         AND u.__op = 'U'
         AND u.__batch_id BETWEEN {batch_lo} AND {batch_hi}
         AND u.__cdc_date >= '{min_date}'
        WHERE b.__op = 'B'
          AND b.__batch_id BETWEEN {batch_lo} AND {batch_hi}
          AND b.__cdc_date >= '{min_date}'
          AND (CAST(b.json_payload['LOT_ID'] AS VARCHAR(64)) <> CAST(u.json_payload['LOT_ID'] AS VARCHAR(64))
               OR CAST(b.json_payload['SEQ_NO'] AS INT) <> CAST(u.json_payload['SEQ_NO'] AS INT))
    ) t
    WHERE rn = 1;
    """

    _, t_iud = doris_sql_timed(sql_iud)
    _, t_bu = doris_sql_timed(sql_bu_uk)
    return {
        "iud_seconds": round(t_iud, 3),
        "bu_uk_seconds": round(t_bu, 3),
        "total_seconds": round(t_iud + t_bu, 3),
    }


def summarize_ref(ref: dict[tuple[str, int], tuple[int, int, str, str]]) -> dict:
    total_rows = len(ref)
    active_rows = 0
    deleted_rows = 0
    active_qty = Decimal("0")
    all_qty = Decimal("0")
    seq_sum = 0
    for (_lot, _seq_no), (seq, is_del, qty_s, _status) in ref.items():
        q = Decimal(qty_s)
        all_qty += q
        seq_sum += seq
        if is_del == 0:
            active_rows += 1
            active_qty += q
        else:
            deleted_rows += 1
    return {
        "total_rows": total_rows,
        "active_rows": active_rows,
        "deleted_rows": deleted_rows,
        "active_qty_sum": str(active_qty.quantize(Decimal("0.0001"))),
        "all_qty_sum": str(all_qty.quantize(Decimal("0.0001"))),
        "seq_sum": str(seq_sum),
    }


def summarize_doris(table: str) -> dict:
    line = doris_sql(
        f"""
        SELECT
            COUNT(*),
            SUM(IF(__is_deleted = 0, 1, 0)),
            SUM(IF(__is_deleted = 1, 1, 0)),
            CAST(SUM(IF(__is_deleted = 0, QTY, 0)) AS STRING),
            CAST(SUM(QTY) AS STRING),
            CAST(SUM(__seq) AS STRING)
        FROM `{SPIKE_DB}`.`{table}`;
        """,
        raw=True,
    ).strip()
    parts = line.split("\t")
    return {
        "total_rows": int(parts[0]),
        "active_rows": int(parts[1]),
        "deleted_rows": int(parts[2]),
        "active_qty_sum": parts[3],
        "all_qty_sum": parts[4],
        "seq_sum": parts[5],
    }


def main() -> int:
    ensure_spike_db()
    create_tables()

    rng = random.Random(42)
    num_batches = 10
    rows_per_batch = 100_000  # 1,000,000 total log rows
    # Per batch: 10,000 B/U pairs (= 20,000 rows = 20%), 70,000 I, 10,000 D
    bu_pairs_per_batch = 10_000
    uk_change_per_batch = 2_500  # 25% of B/U pairs change UK (25,000 total UK changes)
    inserts_per_batch = 70_000
    deletes_per_batch = 10_000

    # Reference state: (LOT_ID, SEQ_NO) -> (seq, is_deleted, qty_str, status)
    ref_state: dict[tuple[str, int], tuple[int, int, str, str]] = {}
    ref_batch1: dict[tuple[str, int], tuple[int, int, str, str]] | None = None

    # Live keys pool for realistic U/UK-change/D
    live_keys: list[tuple[str, int]] = []
    live_set: set[tuple[str, int]] = set()
    next_lot_num = 1
    serial_id = 0
    log_id = 0

    load_seconds_total = 0.0
    total_log_rows = 0
    total_uk_changes = 0
    total_bu_pairs = 0
    total_dups = 0

    def apply_ref(key: tuple[str, int], seq: int, is_del: int, qty_s: str, status: str) -> None:
        cur = ref_state.get(key)
        if cur is None or seq >= cur[0]:
            ref_state[key] = (seq, is_del, qty_s, status)

    def make_log_line(
        batch_id: int,
        cdc_date: str,
        ser: int,
        op: str,
        lid: int,
        lot_id: str,
        seq_no: int,
        qty_s: str,
        status: str,
    ) -> str:
        ts = f"{cdc_date} 12:00:00.000000"
        seq = encode_seq(0, ser, op)
        obj = {
            "__cdc_date": cdc_date,
            "__serial_id": ser,
            "__op": op,
            "__cdc_created_at": ts,
            "__src": "MFGA",
            "__epoch": 0,
            "__seq": str(seq),
            "__batch_id": batch_id,
            "__split_id": None,
            "__job_id": 1,
            "__worker": "gen-1",
            "__label": f"b{batch_id}",
            "__log_id": lid,
            "__extracted_at": ts,
            "json_payload": {
                "LOT_ID": lot_id,
                "SEQ_NO": seq_no,
                "QTY": qty_s,
                "STATUS": status,
                "UPDATED_AT": ts,
            },
        }
        return json.dumps(obj, separators=(",", ":"))

    for batch_id in range(1, num_batches + 1):
        cdc_date = f"2026-12-{batch_id:02d}"
        lines: list[str] = []

        # 1. Inserts (70,000)
        for _ in range(inserts_per_batch):
            serial_id += 1
            log_id += 1
            lot_id = f"LOT-{next_lot_num:07d}"
            next_lot_num += 1
            seq_no = 1
            qty_s = f"{rng.randint(100, 500000) / 100:.4f}"
            status = STATUSES[serial_id % len(STATUSES)]
            key = (lot_id, seq_no)
            live_keys.append(key)
            live_set.add(key)
            apply_ref(key, encode_seq(0, serial_id, "I"), 0, qty_s, status)
            lines.append(make_log_line(batch_id, cdc_date, serial_id, "I", log_id, lot_id, seq_no, qty_s, status))

        # 2. B/U pairs (10,000 pairs = 20,000 rows; 2,500 UK changes)
        for idx in range(bu_pairs_per_batch):
            serial_id += 1
            k_idx = rng.randrange(len(live_keys))
            old_lot, old_seq_no = live_keys[k_idx]
            old_entry = ref_state[(old_lot, old_seq_no)]
            old_qty, old_status = old_entry[2], old_entry[3]

            new_qty = f"{rng.randint(100, 500000) / 100:.4f}"
            new_status = STATUSES[(serial_id + 1) % len(STATUSES)]
            is_uk_change = idx < uk_change_per_batch
            if is_uk_change:
                new_seq_no = old_seq_no + 1
                while (old_lot, new_seq_no) in live_set:
                    new_seq_no += 1
                live_set.discard((old_lot, old_seq_no))
                live_set.add((old_lot, new_seq_no))
                live_keys[k_idx] = (old_lot, new_seq_no)
                total_uk_changes += 1
            else:
                new_seq_no = old_seq_no

            log_id += 1
            b_line = make_log_line(batch_id, cdc_date, serial_id, "B", log_id, old_lot, old_seq_no, old_qty, old_status)
            log_id += 1
            u_line = make_log_line(batch_id, cdc_date, serial_id, "U", log_id, old_lot, new_seq_no, new_qty, new_status)
            lines.append(b_line)
            lines.append(u_line)
            total_bu_pairs += 1

            # Also emit 10 exact duplicate B/U pairs per batch to validate at-least-once dedup
            if idx < 10:
                lines.append(b_line)
                lines.append(u_line)
                total_dups += 2

            if is_uk_change:
                apply_ref((old_lot, old_seq_no), encode_seq(0, serial_id, "B"), 1, old_qty, old_status)
            apply_ref((old_lot, new_seq_no), encode_seq(0, serial_id, "U"), 0, new_qty, new_status)

        # 3. Deletes (10,000)
        for _ in range(deletes_per_batch):
            serial_id += 1
            log_id += 1
            k_idx = rng.randrange(len(live_keys))
            lot_id, seq_no = live_keys.pop(k_idx)
            live_set.discard((lot_id, seq_no))
            entry = ref_state[(lot_id, seq_no)]
            apply_ref((lot_id, seq_no), encode_seq(0, serial_id, "D"), 1, entry[2], entry[3])
            lines.append(make_log_line(batch_id, cdc_date, serial_id, "D", log_id, lot_id, seq_no, entry[2], entry[3]))

        # Load this batch (~100k rows) via NDJSON Stream Load
        payload = ("\n".join(lines) + "\n").encode("utf-8")
        st, resp, el = stream_load(
            "spike5_log",
            payload,
            headers={
                "format": "json",
                "read_json_by_line": "true",
                "label": f"s5_b{batch_id}_{uuid.uuid4().hex[:8]}",
            },
            timeout=180.0,
        )
        if st != 200 or resp.get("Status") != "Success":
            raise RuntimeError(f"Batch {batch_id} Stream Load failed: http={st} resp={resp}")
        load_seconds_total += el
        total_log_rows += len(lines)

        if batch_id == 1:
            ref_batch1 = dict(ref_state)

    log_count_db = int(doris_sql(f"SELECT COUNT(*) FROM `{SPIKE_DB}`.spike5_log;", raw=True).strip())

    # Apply 100k batch (batch 1 only)
    timing_100k = apply_sql("spike5_raw_100k", 1, 1, "2026-12-01", 1_000_000)
    doris_100k = summarize_doris("spike5_raw_100k")
    ref_100k_sum = summarize_ref(ref_batch1 or {})

    # Apply full 1M log rows (batches 1..10)
    timing_1m = apply_sql("spike5_raw_1m", 1, 10, "2026-12-01", 2_000_000)
    doris_1m = summarize_doris("spike5_raw_1m")
    ref_1m_sum = summarize_ref(ref_state)

    # Also test incremental batch-by-batch apply into a second table (optional sanity: already verified via 100k & 1M)
    report = {
        "dataset": {
            "batches": num_batches,
            "rows_per_batch_nominal": rows_per_batch,
            "total_log_rows_loaded": total_log_rows,
            "total_log_rows_in_doris": log_count_db,
            "bu_pairs": total_bu_pairs,
            "uk_changes": total_uk_changes,
            "duplicate_log_rows": total_dups,
            "stream_load_total_seconds": round(load_seconds_total, 3),
        },
        "apply_100k_batch": {
            "timing": timing_100k,
            "doris": doris_100k,
            "python_ref": ref_100k_sum,
            "exact_match": doris_100k == ref_100k_sum,
        },
        "apply_1m_full": {
            "timing": timing_1m,
            "doris": doris_1m,
            "python_ref": ref_1m_sum,
            "exact_match": doris_1m == ref_1m_sum,
        },
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
