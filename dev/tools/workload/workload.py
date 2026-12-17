#!/usr/bin/env python3
"""Oracle workload generator for doris-sync-engine dev/test environment.

Uses python-oracledb in thin mode (no Oracle Instant Client required).

Modes:
  - bulk:       Bulk load N rows into one or all sample tables.
  - continuous: Continuous random I/U/D (including UK-changing updates) at a target rate.
  - long-tx:    Hold an uncommitted transaction for X seconds, then commit (or rollback).
  - rollback:   Perform DML that consumes CDC sequence IDs and explicitly rollback.

Every mode supports a deterministic --seed and emits a JSON summary to stdout
(and optionally to --summary-out) so automated tests can assert on exact results.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import sys
import time
from typing import Any

import oracledb

SUPPORTED_TABLES = ("LOT_HIST", "WORK_ORDER", "EQP_PARAM", "PROD_TXN", "RECIPE_IOT")
CDC_TABLES = {"LOT_HIST", "WORK_ORDER", "PROD_TXN"}
STATUSES = ("ACTIVE", "HOLD", "RUN", "WAIT", "DONE")
STEPS = ("LITHO", "ETCH", "CMP", "CVD", "IMP", "TEST")
PRODUCTS = ("PRD-A100", "PRD-B200", "PRD-C300", "PRD-D400")
UNITS = ("C", "mTorr", "sccm", "W", "rpm")


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def validate_ident(name: str) -> str:
    upper = name.strip().upper()
    if not upper or not all(c.isalnum() or c == "_" for c in upper):
        raise ValueError(f"Invalid Oracle identifier: {name!r}")
    return upper


def connect_oracle(dsn: str, user: str, password: str) -> oracledb.Connection:
    assert oracledb.is_thin_mode(), "Expected python-oracledb thin mode"
    return oracledb.connect(user=user, password=password, dsn=dsn)


def query_row_count(cur: oracledb.Cursor, schema: str, table: str) -> int:
    cur.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
    return int(cur.fetchone()[0])


def query_cdc_max_serial(cur: oracledb.Cursor, schema: str, table: str) -> int | None:
    if table not in CDC_TABLES:
        return None
    cur.execute(f"SELECT MAX(SERIAL_ID) FROM {schema}.{table}_CDC")
    val = cur.fetchone()[0]
    return int(val) if val is not None else None


def query_cdc_serials_after(
    cur: oracledb.Cursor, schema: str, table: str, after_serial: int
) -> list[int]:
    if table not in CDC_TABLES:
        return []
    cur.execute(
        f"SELECT DISTINCT SERIAL_ID FROM {schema}.{table}_CDC "
        f"WHERE SERIAL_ID > :1 ORDER BY SERIAL_ID",
        [after_serial],
    )
    return [int(row[0]) for row in cur.fetchall()]


def make_timestamp(rng: random.Random, base_dt: dt.datetime, offset_max_sec: int = 86400 * 30) -> dt.datetime:
    return base_dt + dt.timedelta(
        seconds=rng.randint(0, offset_max_sec),
        microseconds=rng.randint(0, 999999),
    )


def gen_bulk_rows(
    table: str, count: int, start_id: int, rng: random.Random, base_dt: dt.datetime
) -> tuple[str, list[tuple[Any, ...]]]:
    rows: list[tuple[Any, ...]] = []
    if table == "LOT_HIST":
        sql = (
            "INSERT INTO {schema}.LOT_HIST "
            "(LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) "
            "VALUES (:1, :2, :3, :4, :5, :6)"
        )
        for i in range(start_id, start_id + count):
            lot_id = f"LOT-{i:08d}"
            seq_no = 1
            qty = round(rng.uniform(1.0, 500.0), 4)
            status = rng.choice(STATUSES)
            step = rng.choice(STEPS)
            ts = make_timestamp(rng, base_dt)
            rows.append((lot_id, seq_no, qty, status, step, ts))
        return sql, rows

    if table == "WORK_ORDER":
        sql = (
            "INSERT INTO {schema}.WORK_ORDER "
            "(ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) "
            "VALUES (:1, :2, :3, :4, :5, :6, :7)"
        )
        for i in range(start_id, start_id + count):
            ts = make_timestamp(rng, base_dt)
            rows.append(
                (
                    i,
                    f"LOT-{i:08d}",
                    rng.choice(PRODUCTS),
                    round(rng.uniform(10.0, 1000.0), 2),
                    rng.choice(STATUSES),
                    ts,
                    ts + dt.timedelta(minutes=rng.randint(1, 120)),
                )
            )
        return sql, rows

    if table == "EQP_PARAM":
        sql = (
            "INSERT INTO {schema}.EQP_PARAM "
            "(PARAM_ID, EQP_ID, PARAM_NAME, PARAM_VALUE, UNIT, LAST_UPDATE_TIME) "
            "VALUES (:1, :2, :3, :4, :5, :6)"
        )
        for i in range(start_id, start_id + count):
            ts = make_timestamp(rng, base_dt)
            rows.append(
                (
                    i,
                    f"EQP-{rng.randint(1, 50):03d}",
                    f"PARAM_{rng.randint(1, 20):02d}",
                    round(rng.uniform(0.0, 1000.0), 6),
                    rng.choice(UNITS),
                    ts,
                )
            )
        return sql, rows

    if table == "PROD_TXN":
        sql = (
            "INSERT INTO {schema}.PROD_TXN "
            "(TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT) "
            "VALUES (:1, :2, :3, :4, :5, :6, :7)"
        )
        start_date = dt.date(2025, 12, 15)
        for i in range(start_id, start_id + count):
            txn_date = start_date + dt.timedelta(days=rng.randint(0, 110))
            ts = make_timestamp(rng, base_dt)
            rows.append(
                (
                    i,
                    txn_date,
                    f"LOT-{rng.randint(1, max(1, count)):08d}",
                    f"EQP-{rng.randint(1, 50):03d}",
                    round(rng.uniform(1.0, 50000.0), 4),
                    rng.choice(STATUSES),
                    ts,
                )
            )
        return sql, rows

    if table == "RECIPE_IOT":
        sql = (
            "INSERT INTO {schema}.RECIPE_IOT "
            "(RECIPE_ID, STEP_NO, RECIPE_NAME, TARGET_TEMP, DURATION_SEC, UPDATED_AT) "
            "VALUES (:1, :2, :3, :4, :5, :6)"
        )
        for i in range(start_id, start_id + count):
            recipe_id = ((i - 1) // 10) + 1
            step_no = ((i - 1) % 10) + 1
            ts = make_timestamp(rng, base_dt)
            rows.append(
                (
                    recipe_id,
                    step_no,
                    f"RCP-{recipe_id:05d}",
                    round(rng.uniform(20.0, 950.0), 2),
                    rng.randint(30, 3600),
                    ts,
                )
            )
        return sql, rows

    raise ValueError(f"Unsupported table: {table}")


def run_bulk(conn: oracledb.Connection, args: argparse.Namespace, schema: str) -> dict[str, Any]:
    rng = random.Random(args.seed)
    base_dt = dt.datetime(2026, 1, 1, 0, 0, 0)
    tables = list(SUPPORTED_TABLES) if args.table.upper() == "ALL" else [validate_ident(args.table)]
    for t in tables:
        if t not in SUPPORTED_TABLES:
            raise ValueError(f"Unsupported table {t}; choose from {SUPPORTED_TABLES} or ALL")

    per_table: dict[str, Any] = {}
    total_inserts = 0
    committed_txns = 0

    with conn.cursor() as cur:
        for table in tables:
            before_ser = query_cdc_max_serial(cur, schema, table)
            sql_tpl, rows = gen_bulk_rows(table, args.rows, args.start_id, rng, base_dt)
            sql = sql_tpl.format(schema=schema)

            for offset in range(0, len(rows), args.batch_size):
                chunk = rows[offset : offset + args.batch_size]
                cur.executemany(sql, chunk)
                conn.commit()
                committed_txns += 1
                total_inserts += len(chunk)

            if args.analyze:
                cur.callproc("DBMS_STATS.GATHER_TABLE_STATS", [schema, table])

            after_ser = query_cdc_max_serial(cur, schema, table)
            per_table[table] = {
                "inserted": len(rows),
                "final_row_count": query_row_count(cur, schema, table),
                "cdc_serial_before": before_ser,
                "cdc_serial_after": after_ser,
            }

    return {
        "operations": {
            "inserts": total_inserts,
            "updates": 0,
            "uk_updates": 0,
            "deletes": 0,
            "total_ops": total_inserts,
            "committed_txns": committed_txns,
            "rolled_back_txns": 0,
        },
        "tables": per_table,
    }


def load_existing_keys(cur: oracledb.Cursor, schema: str, table: str, limit: int = 50000) -> list[tuple[Any, ...]]:
    if table == "LOT_HIST":
        cur.execute(f"SELECT LOT_ID, SEQ_NO FROM {schema}.LOT_HIST FETCH FIRST :1 ROWS ONLY", [limit])
    elif table == "WORK_ORDER":
        cur.execute(f"SELECT ORDER_ID FROM {schema}.WORK_ORDER FETCH FIRST :1 ROWS ONLY", [limit])
    elif table == "EQP_PARAM":
        cur.execute(f"SELECT PARAM_ID FROM {schema}.EQP_PARAM FETCH FIRST :1 ROWS ONLY", [limit])
    elif table == "PROD_TXN":
        cur.execute(f"SELECT TXN_ID, TXN_DATE FROM {schema}.PROD_TXN FETCH FIRST :1 ROWS ONLY", [limit])
    elif table == "RECIPE_IOT":
        cur.execute(f"SELECT RECIPE_ID, STEP_NO FROM {schema}.RECIPE_IOT FETCH FIRST :1 ROWS ONLY", [limit])
    else:
        raise ValueError(f"Unsupported table: {table}")
    return [tuple(r) for r in cur.fetchall()]


def run_continuous(conn: oracledb.Connection, args: argparse.Namespace, schema: str) -> dict[str, Any]:
    table = validate_ident(args.table)
    if table not in SUPPORTED_TABLES:
        raise ValueError(f"Unsupported table {table}; choose from {SUPPORTED_TABLES}")

    rng = random.Random(args.seed)
    base_dt = dt.datetime(2026, 2, 1, 0, 0, 0)

    weights = [
        ("insert", args.insert_weight),
        ("update", args.update_weight),
        ("uk_update", args.uk_update_weight),
        ("delete", args.delete_weight),
    ]
    total_weight = sum(w for _, w in weights)
    if total_weight <= 0:
        raise ValueError("Sum of operation weights must be > 0")
    op_names = [name for name, _ in weights]
    op_weights = [w for _, w in weights]

    counts = {
        "inserts": 0,
        "updates": 0,
        "uk_updates": 0,
        "deletes": 0,
        "total_ops": 0,
        "committed_txns": 0,
        "rolled_back_txns": 0,
    }
    uk_change_samples: list[dict[str, Any]] = []

    with conn.cursor() as cur:
        before_ser = query_cdc_max_serial(cur, schema, table)
        keys = load_existing_keys(cur, schema, table)
        key_set = set(keys)
        next_id = max(len(keys) + 1, 100000)

        def next_unique_key() -> tuple[Any, ...]:
            nonlocal next_id
            while True:
                next_id += 1
                if table == "LOT_HIST":
                    k: tuple[Any, ...] = (f"LOT-W{args.seed}-{next_id:08d}", 1)
                elif table == "WORK_ORDER":
                    k = (next_id,)
                elif table == "EQP_PARAM":
                    k = (next_id,)
                elif table == "PROD_TXN":
                    k = (next_id, dt.date(2026, 1, 1) + dt.timedelta(days=rng.randint(0, 90)))
                else:  # RECIPE_IOT
                    k = (next_id, 1)
                if k not in key_set:
                    return k

        def do_insert() -> None:
            k = next_unique_key()
            ts = make_timestamp(rng, base_dt)
            if table == "LOT_HIST":
                cur.execute(
                    f"INSERT INTO {schema}.LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) "
                    f"VALUES (:1, :2, :3, :4, :5, :6)",
                    [k[0], k[1], round(rng.uniform(1.0, 500.0), 4), rng.choice(STATUSES), rng.choice(STEPS), ts],
                )
            elif table == "WORK_ORDER":
                cur.execute(
                    f"INSERT INTO {schema}.WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) "
                    f"VALUES (:1, :2, :3, :4, :5, :6, :7)",
                    [k[0], f"LOT-{k[0]:08d}", rng.choice(PRODUCTS), round(rng.uniform(10.0, 999.0), 2), rng.choice(STATUSES), ts, ts],
                )
            elif table == "EQP_PARAM":
                cur.execute(
                    f"INSERT INTO {schema}.EQP_PARAM (PARAM_ID, EQP_ID, PARAM_NAME, PARAM_VALUE, UNIT, LAST_UPDATE_TIME) "
                    f"VALUES (:1, :2, :3, :4, :5, :6)",
                    [k[0], f"EQP-{rng.randint(1, 50):03d}", f"PARAM_{rng.randint(1, 20):02d}", round(rng.uniform(0.0, 999.0), 6), rng.choice(UNITS), ts],
                )
            elif table == "PROD_TXN":
                cur.execute(
                    f"INSERT INTO {schema}.PROD_TXN (TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT) "
                    f"VALUES (:1, :2, :3, :4, :5, :6, :7)",
                    [k[0], k[1], f"LOT-{k[0]:08d}", f"EQP-{rng.randint(1, 50):03d}", round(rng.uniform(1.0, 50000.0), 4), rng.choice(STATUSES), ts],
                )
            else:
                cur.execute(
                    f"INSERT INTO {schema}.RECIPE_IOT (RECIPE_ID, STEP_NO, RECIPE_NAME, TARGET_TEMP, DURATION_SEC, UPDATED_AT) "
                    f"VALUES (:1, :2, :3, :4, :5, :6)",
                    [k[0], k[1], f"RCP-{k[0]:05d}", round(rng.uniform(20.0, 950.0), 2), rng.randint(30, 3600), ts],
                )
            keys.append(k)
            key_set.add(k)
            counts["inserts"] += 1

        def do_update() -> None:
            idx = rng.randrange(len(keys))
            k = keys[idx]
            ts = make_timestamp(rng, base_dt)
            if table == "LOT_HIST":
                cur.execute(
                    f"UPDATE {schema}.LOT_HIST SET QTY = :1, STATUS = :2, UPDATED_AT = :3 "
                    f"WHERE LOT_ID = :4 AND SEQ_NO = :5",
                    [round(rng.uniform(1.0, 500.0), 4), rng.choice(STATUSES), ts, k[0], k[1]],
                )
            elif table == "WORK_ORDER":
                cur.execute(
                    f"UPDATE {schema}.WORK_ORDER SET PLAN_QTY = :1, STATUS = :2, UPDATED_AT = :3 "
                    f"WHERE ORDER_ID = :4",
                    [round(rng.uniform(10.0, 999.0), 2), rng.choice(STATUSES), ts, k[0]],
                )
            elif table == "EQP_PARAM":
                cur.execute(
                    f"UPDATE {schema}.EQP_PARAM SET PARAM_VALUE = :1, LAST_UPDATE_TIME = :2 "
                    f"WHERE PARAM_ID = :3",
                    [round(rng.uniform(0.0, 999.0), 6), ts, k[0]],
                )
            elif table == "PROD_TXN":
                cur.execute(
                    f"UPDATE {schema}.PROD_TXN SET AMOUNT = :1, STATUS = :2, UPDATED_AT = :3 "
                    f"WHERE TXN_ID = :4 AND TXN_DATE = :5",
                    [round(rng.uniform(1.0, 50000.0), 4), rng.choice(STATUSES), ts, k[0], k[1]],
                )
            else:
                cur.execute(
                    f"UPDATE {schema}.RECIPE_IOT SET TARGET_TEMP = :1, UPDATED_AT = :2 "
                    f"WHERE RECIPE_ID = :3 AND STEP_NO = :4",
                    [round(rng.uniform(20.0, 950.0), 2), ts, k[0], k[1]],
                )
            counts["updates"] += 1

        def do_uk_update() -> None:
            nonlocal next_id
            idx = rng.randrange(len(keys))
            old_k = keys[idx]
            ts = make_timestamp(rng, base_dt)
            if table == "LOT_HIST":
                new_seq = int(old_k[1]) + rng.randint(1, 50)
                while (old_k[0], new_seq) in key_set:
                    new_seq += 1
                new_k: tuple[Any, ...] = (old_k[0], new_seq)
                cur.execute(
                    f"UPDATE {schema}.LOT_HIST SET SEQ_NO = :1, STATUS = :2, UPDATED_AT = :3 "
                    f"WHERE LOT_ID = :4 AND SEQ_NO = :5",
                    [new_k[1], rng.choice(STATUSES), ts, old_k[0], old_k[1]],
                )
            elif table == "WORK_ORDER":
                new_k = next_unique_key()
                cur.execute(
                    f"UPDATE {schema}.WORK_ORDER SET ORDER_ID = :1, UPDATED_AT = :2 WHERE ORDER_ID = :3",
                    [new_k[0], ts, old_k[0]],
                )
            elif table == "EQP_PARAM":
                new_k = next_unique_key()
                cur.execute(
                    f"UPDATE {schema}.EQP_PARAM SET PARAM_ID = :1, LAST_UPDATE_TIME = :2 WHERE PARAM_ID = :3",
                    [new_k[0], ts, old_k[0]],
                )
            elif table == "PROD_TXN":
                old_date = old_k[1].date() if isinstance(old_k[1], dt.datetime) else old_k[1]
                new_date = old_date + dt.timedelta(days=rng.randint(1, 35))
                while (old_k[0], new_date) in key_set:
                    new_date += dt.timedelta(days=1)
                new_k = (old_k[0], new_date)
                cur.execute(
                    f"UPDATE {schema}.PROD_TXN SET TXN_DATE = :1, UPDATED_AT = :2 "
                    f"WHERE TXN_ID = :3 AND TXN_DATE = :4",
                    [new_k[1], ts, old_k[0], old_k[1]],
                )
            else:
                new_step = int(old_k[1]) + 1
                while (old_k[0], new_step) in key_set:
                    new_step += 1
                new_k = (old_k[0], new_step)
                cur.execute(
                    f"UPDATE {schema}.RECIPE_IOT SET STEP_NO = :1, UPDATED_AT = :2 "
                    f"WHERE RECIPE_ID = :3 AND STEP_NO = :4",
                    [new_k[1], ts, old_k[0], old_k[1]],
                )

            key_set.discard(old_k)
            key_set.add(new_k)
            keys[idx] = new_k
            counts["uk_updates"] += 1
            if len(uk_change_samples) < 10:
                uk_change_samples.append({"old": [str(x) for x in old_k], "new": [str(x) for x in new_k]})

        def do_delete() -> None:
            idx = rng.randrange(len(keys))
            k = keys.pop(idx)
            key_set.discard(k)
            if table == "LOT_HIST":
                cur.execute(f"DELETE FROM {schema}.LOT_HIST WHERE LOT_ID = :1 AND SEQ_NO = :2", [k[0], k[1]])
            elif table == "WORK_ORDER":
                cur.execute(f"DELETE FROM {schema}.WORK_ORDER WHERE ORDER_ID = :1", [k[0]])
            elif table == "EQP_PARAM":
                cur.execute(f"DELETE FROM {schema}.EQP_PARAM WHERE PARAM_ID = :1", [k[0]])
            elif table == "PROD_TXN":
                cur.execute(f"DELETE FROM {schema}.PROD_TXN WHERE TXN_ID = :1 AND TXN_DATE = :2", [k[0], k[1]])
            else:
                cur.execute(f"DELETE FROM {schema}.RECIPE_IOT WHERE RECIPE_ID = :1 AND STEP_NO = :2", [k[0], k[1]])
            counts["deletes"] += 1

        start_mono = time.monotonic()
        end_mono = start_mono + args.duration if args.duration is not None else None
        pending = 0

        while True:
            if args.ops is not None and counts["total_ops"] >= args.ops:
                break
            if end_mono is not None and time.monotonic() >= end_mono:
                break

            op = "insert" if not keys else rng.choices(op_names, weights=op_weights, k=1)[0]
            if op == "insert":
                do_insert()
            elif op == "update":
                do_update()
            elif op == "uk_update":
                do_uk_update()
            else:
                do_delete()

            counts["total_ops"] += 1
            pending += 1

            if pending >= args.commit_every:
                conn.commit()
                counts["committed_txns"] += 1
                pending = 0

            if args.rate > 0:
                target_elapsed = counts["total_ops"] / args.rate
                now_elapsed = time.monotonic() - start_mono
                if target_elapsed > now_elapsed:
                    sleep_for = target_elapsed - now_elapsed
                    if end_mono is not None:
                        sleep_for = min(sleep_for, max(0.0, end_mono - time.monotonic()))
                    if sleep_for > 0:
                        time.sleep(sleep_for)

        if pending > 0:
            conn.commit()
            counts["committed_txns"] += 1

        elapsed = max(1e-6, time.monotonic() - start_mono)
        after_ser = query_cdc_max_serial(cur, schema, table)
        final_rows = query_row_count(cur, schema, table)

    return {
        "operations": counts,
        "target_rate_ops_per_sec": args.rate,
        "achieved_ops_per_sec": round(counts["total_ops"] / elapsed, 2),
        "uk_change_samples": uk_change_samples,
        "cdc_serial_before": before_ser,
        "cdc_serial_after": after_ser,
        "final_row_count": final_rows,
    }


def insert_synthetic_rows(
    cur: oracledb.Cursor,
    schema: str,
    table: str,
    count: int,
    prefix: str,
    rng: random.Random,
) -> list[list[str]]:
    base_dt = dt.datetime(2026, 3, 1, 0, 0, 0)
    inserted_keys: list[list[str]] = []
    # Use a deterministic high offset derived from rng so repeated runs don't collide
    base_id = rng.randint(10_000_000, 90_000_000)

    for idx in range(count):
        rid = base_id + idx
        ts = make_timestamp(rng, base_dt)
        if table == "LOT_HIST":
            lot_id = f"{prefix}-{rid}"
            seq_no = 1
            cur.execute(
                f"INSERT INTO {schema}.LOT_HIST (LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT) "
                f"VALUES (:1, :2, :3, :4, :5, :6)",
                [lot_id, seq_no, round(rng.uniform(1.0, 500.0), 4), "HOLD", "TEST", ts],
            )
            inserted_keys.append([lot_id, str(seq_no)])
        elif table == "WORK_ORDER":
            cur.execute(
                f"INSERT INTO {schema}.WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) "
                f"VALUES (:1, :2, :3, :4, :5, :6, :7)",
                [rid, f"{prefix}-{rid}", rng.choice(PRODUCTS), 100.0, "HOLD", ts, ts],
            )
            inserted_keys.append([str(rid)])
        elif table == "PROD_TXN":
            txn_date = dt.date(2026, 2, 15)
            cur.execute(
                f"INSERT INTO {schema}.PROD_TXN (TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT) "
                f"VALUES (:1, :2, :3, :4, :5, :6, :7)",
                [rid, txn_date, f"{prefix}-{rid}", "EQP-001", 99.5, "HOLD", ts],
            )
            inserted_keys.append([str(rid), txn_date.isoformat()])
        else:
            raise ValueError(f"Mode requires a CDC-enabled table ({sorted(CDC_TABLES)}), got {table}")
    return inserted_keys


def run_long_tx(conn: oracledb.Connection, args: argparse.Namespace, schema: str) -> dict[str, Any]:
    table = validate_ident(args.table)
    rng = random.Random(args.seed)

    with conn.cursor() as cur:
        before_ser = query_cdc_max_serial(cur, schema, table) or 0
        keys = insert_synthetic_rows(cur, schema, table, args.ops, f"LONGTX-S{args.seed}", rng)
        allocated_serials = query_cdc_serials_after(cur, schema, table, before_ser)

        hold_start = time.monotonic()
        time.sleep(args.hold_seconds)
        held_seconds = round(time.monotonic() - hold_start, 3)

        if args.rollback:
            conn.rollback()
            action = "rolled_back"
            committed = 0
            rolled_back = 1
        else:
            conn.commit()
            action = "committed"
            committed = 1
            rolled_back = 0

        final_rows = query_row_count(cur, schema, table)

    return {
        "operations": {
            "inserts": args.ops,
            "updates": 0,
            "uk_updates": 0,
            "deletes": 0,
            "total_ops": args.ops,
            "committed_txns": committed,
            "rolled_back_txns": rolled_back,
        },
        "hold_seconds_requested": args.hold_seconds,
        "hold_seconds_actual": held_seconds,
        "action": action,
        "keys": keys,
        "allocated_serial_ids": allocated_serials,
        "final_row_count": final_rows,
    }


def run_rollback(conn: oracledb.Connection, args: argparse.Namespace, schema: str) -> dict[str, Any]:
    table = validate_ident(args.table)
    rng = random.Random(args.seed)

    with conn.cursor() as cur:
        before_ser = query_cdc_max_serial(cur, schema, table) or 0
        keys = insert_synthetic_rows(cur, schema, table, args.ops, f"ROLLBACK-S{args.seed}", rng)
        allocated_serials = query_cdc_serials_after(cur, schema, table, before_ser)

        conn.rollback()

        remaining = []
        if table in CDC_TABLES and allocated_serials:
            placeholders = ",".join(f":{i + 1}" for i in range(len(allocated_serials)))
            cur.execute(
                f"SELECT SERIAL_ID FROM {schema}.{table}_CDC WHERE SERIAL_ID IN ({placeholders})",
                allocated_serials,
            )
            remaining = [int(r[0]) for r in cur.fetchall()]

        final_rows = query_row_count(cur, schema, table)

    return {
        "operations": {
            "inserts": args.ops,
            "updates": 0,
            "uk_updates": 0,
            "deletes": 0,
            "total_ops": args.ops,
            "committed_txns": 0,
            "rolled_back_txns": 1,
        },
        "keys": keys,
        "rolled_back_serial_ids": allocated_serials,
        "verified_absent_after_rollback": len(remaining) == 0,
        "final_row_count": final_rows,
    }


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Oracle workload generator for doris-sync-engine (python-oracledb thin mode)."
    )
    p.add_argument(
        "--dsn",
        default=os.environ.get("DSE_ORACLE_DSN", os.environ.get("ORACLE_DSN", "127.0.0.1:11521/MFGA")),
        help="Oracle thin DSN (default: 127.0.0.1:11521/MFGA)",
    )
    p.add_argument(
        "--user",
        default=os.environ.get("DSE_ORACLE_USER", "MFG"),
        help="Oracle username (default: MFG)",
    )
    p.add_argument(
        "--password",
        default=os.environ.get("ORACLE_OWNER_PASSWORD", "dse_owner"),
        help="Oracle password (default: env ORACLE_OWNER_PASSWORD or dse_owner)",
    )
    p.add_argument(
        "--schema",
        default=None,
        help="Target schema name (defaults to --user)",
    )
    p.add_argument(
        "--table",
        default="LOT_HIST",
        help="Target table: LOT_HIST, WORK_ORDER, EQP_PARAM, PROD_TXN, RECIPE_IOT (or ALL for bulk)",
    )
    p.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic PRNG seed (default: 42)",
    )
    p.add_argument(
        "--summary-out",
        default=None,
        help="Optional path to write JSON summary",
    )

    sub = p.add_subparsers(dest="mode", required=True)

    p_bulk = sub.add_parser("bulk", help="Bulk load N rows")
    p_bulk.add_argument("--rows", type=int, default=1000, help="Number of rows per table (default: 1000)")
    p_bulk.add_argument("--batch-size", type=int, default=500, help="Rows per commit batch (default: 500)")
    p_bulk.add_argument("--start-id", type=int, default=1, help="Starting ID offset (default: 1)")
    p_bulk.add_argument("--analyze", action="store_true", help="Gather table stats after bulk load")

    p_cont = sub.add_parser("continuous", help="Continuous random I/U/D (including UK updates) at target rate")
    p_cont.add_argument("--rate", type=float, default=10.0, help="Target ops/sec (0 = unthrottled, default: 10)")
    p_cont.add_argument("--duration", type=float, default=10.0, help="Run duration in seconds (default: 10)")
    p_cont.add_argument("--ops", type=int, default=None, help="Stop after N operations (overrides/caps --duration)")
    p_cont.add_argument("--commit-every", type=int, default=1, help="Commit every N operations (default: 1)")
    p_cont.add_argument("--insert-weight", type=float, default=0.35)
    p_cont.add_argument("--update-weight", type=float, default=0.35)
    p_cont.add_argument("--uk-update-weight", type=float, default=0.15)
    p_cont.add_argument("--delete-weight", type=float, default=0.15)

    p_long = sub.add_parser("long-tx", help="Hold an uncommitted transaction for X seconds")
    p_long.add_argument("--hold-seconds", type=float, default=5.0, help="Seconds to hold uncommitted (default: 5)")
    p_long.add_argument("--ops", type=int, default=1, help="Rows to insert inside the held transaction (default: 1)")
    p_long.add_argument("--rollback", action="store_true", help="Rollback instead of commit after holding")

    p_rb = sub.add_parser("rollback", help="Perform DML and explicitly rollback to create CDC sequence holes")
    p_rb.add_argument("--ops", type=int, default=3, help="Rows to insert before rollback (default: 3)")

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    schema = validate_ident(args.schema or args.user)

    started_at = utc_now_iso()
    t0 = time.monotonic()

    conn = connect_oracle(args.dsn, args.user, args.password)
    try:
        if args.mode == "bulk":
            details = run_bulk(conn, args, schema)
        elif args.mode == "continuous":
            details = run_continuous(conn, args, schema)
        elif args.mode == "long-tx":
            details = run_long_tx(conn, args, schema)
        elif args.mode == "rollback":
            details = run_rollback(conn, args, schema)
        else:
            raise ValueError(f"Unknown mode: {args.mode}")
    finally:
        conn.close()

    elapsed = round(time.monotonic() - t0, 3)
    summary: dict[str, Any] = {
        "status": "ok",
        "mode": args.mode,
        "seed": args.seed,
        "dsn": args.dsn,
        "schema": schema,
        "table": args.table.upper(),
        "thin_mode": oracledb.is_thin_mode(),
        "started_at": started_at,
        "finished_at": utc_now_iso(),
        "elapsed_seconds": elapsed,
        **details,
    }

    payload = json.dumps(summary, indent=2)
    if args.summary_out:
        with open(args.summary_out, "w", encoding="utf-8") as f:
            f.write(payload + "\n")
    print(payload)
    return 0


if __name__ == "__main__":
    sys.exit(main())
