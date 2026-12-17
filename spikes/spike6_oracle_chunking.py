#!/usr/bin/env python3
"""Spike 6: Oracle chunking with SAMPLE BLOCK + NTILE(32) ROWID boundaries (ALL_* only).

Runs against existing Oracle Free 23 (127.0.0.1:1521/FREEPDB1):
  1. Creates DSE_SPIKE_OWNER and DSE_SPIKE_READER (NO DBA_* access, ONLY SELECT + ALL_*).
  2. Populates DSE_SPIKE_OWNER.BIG_HEAP with 10,000,000 rows (configurable via --rows).
  3. As DSE_SPIKE_READER:
     - Verifies ALL_TABLES works and DBA_TABLES / DBA_EXTENTS raise ORA-00942.
     - Times full table scan.
     - Times SAMPLE (1) (row sampling).
     - Times SAMPLE BLOCK (p) targeting ~500,000 rows.
     - Computes 32 half-open ROWID boundaries via NTILE(32) OVER (ORDER BY ROWID) on SAMPLE BLOCK (p).
     - Measures actual row count of every one of the 32 ranges (min, max, mean, stddev, CV, sum == N).
     - Verifies DBMS_XPLAN.DISPLAY shows TABLE ACCESS BY ROWID RANGE.
  4. Leaves cleanup to explicit cleanup or --drop flag (run cleanup at end of spikes).
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import subprocess
import sys
import time

import oracledb

ORACLE_CONTAINER = "oracle"
ORACLE_DSN = "127.0.0.1:1521/FREEPDB1"
OWNER_USER = "DSE_SPIKE_OWNER"
OWNER_PASS = "dse_spike_owner_pw"
READER_USER = "DSE_SPIKE_READER"
READER_PASS = "dse_spike_reader_pw"


def run_sysdba_sql(sql: str) -> str:
    proc = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            ORACLE_CONTAINER,
            "sqlplus",
            "-s",
            "sys/oracle@//localhost:1521/FREEPDB1",
            "as",
            "sysdba",
        ],
        input=sql,
        text=True,
        capture_output=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"SYSDBA SQL failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}")
    return proc.stdout


def setup_users_and_table(target_rows: int) -> dict:
    # Drop any leftover DSE_SPIKE users first
    run_sysdba_sql(
        f"""
        SET SERVEROUTPUT ON
        BEGIN
            FOR u IN (SELECT username FROM dba_users WHERE username IN ('{OWNER_USER}', '{READER_USER}')) LOOP
                EXECUTE IMMEDIATE 'DROP USER ' || u.username || ' CASCADE';
            END LOOP;
        END;
        /
        WHENEVER SQLERROR EXIT SQL.SQLCODE
        CREATE USER {OWNER_USER} IDENTIFIED BY "{OWNER_PASS}"
            DEFAULT TABLESPACE USERS TEMPORARY TABLESPACE TEMP QUOTA UNLIMITED ON USERS;
        GRANT CREATE SESSION, CREATE TABLE TO {OWNER_USER};

        CREATE USER {READER_USER} IDENTIFIED BY "{READER_PASS}"
            DEFAULT TABLESPACE USERS TEMPORARY TABLESPACE TEMP;
        GRANT CREATE SESSION TO {READER_USER};
        EXIT;
        """
    )

    assert oracledb.is_thin_mode()
    conn = oracledb.connect(user=OWNER_USER, password=OWNER_PASS, dsn=ORACLE_DSN)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE BIG_HEAP (
                    ID      NUMBER(12) NOT NULL,
                    GRP     NUMBER(6)  NOT NULL,
                    VAL     NUMBER(14,2) NOT NULL,
                    PAYLOAD VARCHAR2(40) NOT NULL
                ) NOLOGGING
                """
            )
            # Load in 1,000,000-row APPEND chunks to keep undo/temp tiny and progress deterministic
            chunk = 1_000_000
            t0 = time.perf_counter()
            loaded = 0
            while loaded < target_rows:
                batch = min(chunk, target_rows - loaded)
                cur.execute(
                    """
                    INSERT /*+ APPEND */ INTO BIG_HEAP
                    WITH g1 AS (SELECT LEVEL l FROM dual CONNECT BY LEVEL <= 1000),
                         g2 AS (SELECT (a.l - 1) * 1000 + b.l AS n FROM g1 a CROSS JOIN g1 b)
                    SELECT :base + n,
                           MOD(n, 5000),
                           ROUND(MOD(n * 1.37, 10000), 2),
                           'ROW-' || LPAD(TO_CHAR(:base + n), 10, '0') || '-PAYLOAD-DATA'
                    FROM g2
                    WHERE n <= :batch
                    """,
                    {"base": loaded, "batch": batch},
                )
                conn.commit()
                loaded += batch
            load_s = round(time.perf_counter() - t0, 3)

            t_st = time.perf_counter()
            cur.callproc("DBMS_STATS.GATHER_TABLE_STATS", [OWNER_USER, "BIG_HEAP"])
            stats_s = round(time.perf_counter() - t_st, 3)
    finally:
        conn.close()

    # Grant ONLY SELECT on BIG_HEAP to DSE_SPIKE_READER (NO DBA_* privileges!)
    # Also create a private PLAN_TABLE for READER? Wait: Oracle has a public synonym PLAN_TABLE (SYS.PLAN_TABLE$)
    # accessible to all users with CREATE SESSION! We'll verify EXPLAIN PLAN works as DSE_SPIKE_READER.
    run_sysdba_sql(
        f"""
        WHENEVER SQLERROR EXIT SQL.SQLCODE
        GRANT SELECT ON {OWNER_USER}.BIG_HEAP TO {READER_USER};
        EXIT;
        """
    )

    return {"target_rows": target_rows, "load_seconds": load_s, "gather_stats_seconds": stats_s}


def run_as_reader(num_chunks: int = 32, target_sample_rows: int = 500_000) -> dict:
    assert oracledb.is_thin_mode()
    conn = oracledb.connect(user=READER_USER, password=READER_PASS, dsn=ORACLE_DSN)
    try:
        with conn.cursor() as cur:
            # 1. Confirm ALL_TABLES works and DBA_* views are denied
            cur.execute(
                """
                SELECT num_rows, blocks, avg_row_len
                FROM all_tables
                WHERE owner = :1 AND table_name = 'BIG_HEAP'
                """,
                [OWNER_USER],
            )
            num_rows, blocks, avg_row_len = cur.fetchone()

            dba_denied = {}
            for view in ("DBA_TABLES", "DBA_EXTENTS"):
                try:
                    cur.execute(f"SELECT COUNT(*) FROM {view} WHERE ROWNUM = 1")
                    dba_denied[view] = "UNEXPECTED_ACCESS"
                except oracledb.DatabaseError as exc:
                    dba_denied[view] = str(exc).splitlines()[0]

            # 2. Time full scan
            t0 = time.perf_counter()
            cur.execute(f"SELECT COUNT(*), SUM(val) FROM {OWNER_USER}.BIG_HEAP")
            full_cnt, full_sum = cur.fetchone()
            full_scan_s = round(time.perf_counter() - t0, 3)

            # 3. Time SAMPLE (1) (row sampling)
            t0 = time.perf_counter()
            cur.execute(f"SELECT COUNT(*) FROM {OWNER_USER}.BIG_HEAP SAMPLE (1) SEED (7)")
            sample_row_cnt = int(cur.fetchone()[0])
            sample_row_s = round(time.perf_counter() - t0, 3)

            # 4. Choose p for ~500k rows and time SAMPLE BLOCK (p)
            p_pct = round(min(99.99, max(0.01, (target_sample_rows / max(1, num_rows)) * 100.0)), 4)
            t0 = time.perf_counter()
            cur.execute(f"SELECT COUNT(*) FROM {OWNER_USER}.BIG_HEAP SAMPLE BLOCK ({p_pct}) SEED (7)")
            sample_blk_cnt = int(cur.fetchone()[0])
            sample_blk_s = round(time.perf_counter() - t0, 3)

            # 5. Compute 32 ROWID boundaries via NTILE(32) over SAMPLE BLOCK (p)
            # Note: ORDER BY ROWID and MIN(rid) operate on native binary ROWID order (not ASCII ROWIDTOCHAR).
            t0 = time.perf_counter()
            cur.execute(
                f"""
                SELECT ROWIDTOCHAR(MIN(rid))
                FROM (
                    SELECT ROWID AS rid,
                           NTILE({num_chunks}) OVER (ORDER BY ROWID) AS nt
                    FROM {OWNER_USER}.BIG_HEAP SAMPLE BLOCK ({p_pct}) SEED (7)
                )
                GROUP BY nt
                ORDER BY nt
                """
            )
            all_bucket_mins = [r[0] for r in cur.fetchall()]
            ntile_s = round(time.perf_counter() - t0, 3)

            # 32 half-open ranges need 31 internal split points: b[1] .. b[31]
            # Range 0: ROWID < b[1]
            # Range i (1..30): ROWID >= b[i] AND ROWID < b[i+1]
            # Range 31: ROWID >= b[31]
            split_points = all_bucket_mins[1:]
            assert len(split_points) == num_chunks - 1, f"Expected {num_chunks - 1} splits, got {len(split_points)}"

            # 6. Measure actual row count of each half-open ROWID range
            t0 = time.perf_counter()
            chunk_counts: list[int] = []
            for idx in range(num_chunks):
                if idx == 0:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {OWNER_USER}.BIG_HEAP WHERE ROWID < CHARTOROWID(:hi)",
                        {"hi": split_points[0]},
                    )
                elif idx == num_chunks - 1:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {OWNER_USER}.BIG_HEAP WHERE ROWID >= CHARTOROWID(:lo)",
                        {"lo": split_points[-1]},
                    )
                else:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {OWNER_USER}.BIG_HEAP "
                        f"WHERE ROWID >= CHARTOROWID(:lo) AND ROWID < CHARTOROWID(:hi)",
                        {"lo": split_points[idx - 1], "hi": split_points[idx]},
                    )
                chunk_counts.append(int(cur.fetchone()[0]))
            verify_ranges_s = round(time.perf_counter() - t0, 3)

            mean_c = statistics.mean(chunk_counts)
            stdev_c = statistics.pstdev(chunk_counts)
            cv = stdev_c / mean_c if mean_c > 0 else 0.0

            # 7. Check execution plan with DBMS_XPLAN.DISPLAY as DSE_SPIKE_READER
            cur.execute(
                f"""
                EXPLAIN PLAN FOR
                SELECT /*+ DSE_SPIKE_RANGE */ COUNT(*)
                FROM {OWNER_USER}.BIG_HEAP
                WHERE ROWID >= CHARTOROWID(:lo) AND ROWID < CHARTOROWID(:hi)
                """,
                {"lo": split_points[0], "hi": split_points[1]},
            )
            cur.execute("SELECT PLAN_TABLE_OUTPUT FROM TABLE(DBMS_XPLAN.DISPLAY(NULL, NULL, 'BASIC +PREDICATE'))")
            xplan_lines = [r[0] for r in cur.fetchall()]
            uses_rowid_range = any("TABLE ACCESS BY ROWID RANGE" in ln for ln in xplan_lines)

            return {
                "all_tables_stats": {
                    "num_rows": int(num_rows),
                    "blocks": int(blocks),
                    "avg_row_len": int(avg_row_len),
                    "approx_size_mb": round(int(blocks) * 8192 / (1024 * 1024), 1),
                },
                "dba_views_denied": dba_denied,
                "timings_seconds": {
                    "full_scan": full_scan_s,
                    "sample_row_1pct": sample_row_s,
                    "sample_block_count": sample_blk_s,
                    "sample_block_ntile32": ntile_s,
                    "all_32_ranges_serial_verify": verify_ranges_s,
                },
                "counts": {
                    "full_scan_rows": int(full_cnt),
                    "full_scan_sum_val": float(full_sum),
                    "sample_row_1pct_rows": sample_row_cnt,
                    "sample_block_pct": p_pct,
                    "sample_block_rows": sample_blk_cnt,
                },
                "rowid_chunks_32": {
                    "num_chunks": num_chunks,
                    "sum_of_chunks": sum(chunk_counts),
                    "matches_full_scan": sum(chunk_counts) == int(full_cnt),
                    "min_rows": min(chunk_counts),
                    "max_rows": max(chunk_counts),
                    "mean_rows": round(mean_c, 1),
                    "stddev_rows": round(stdev_c, 1),
                    "cv": round(cv, 4),
                    "max_to_mean_ratio": round(max(chunk_counts) / mean_c, 3) if mean_c > 0 else 0,
                    "per_chunk_counts": chunk_counts,
                },
                "xplan_uses_table_access_by_rowid_range": uses_rowid_range,
                "xplan_output": xplan_lines,
            }
    finally:
        conn.close()


def drop_spike_users() -> int:
    out = run_sysdba_sql(
        f"""
        WHENEVER SQLERROR EXIT SQL.SQLCODE
        DROP USER {READER_USER} CASCADE;
        DROP USER {OWNER_USER} CASCADE;
        SET PAGESIZE 0 FEEDBACK OFF
        SELECT COUNT(*) FROM dba_users WHERE username LIKE 'DSE_SPIKE%';
        EXIT;
        """
    )
    nums = [int(tok) for tok in out.split() if tok.isdigit()]
    return nums[-1] if nums else -1


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=10_000_000)
    p.add_argument("--chunks", type=int, default=32)
    p.add_argument("--keep", action="store_true", help="Do not drop DSE_SPIKE users after run")
    args = p.parse_args()

    setup_info = setup_users_and_table(args.rows)
    reader_info = run_as_reader(num_chunks=args.chunks)
    remaining = None if args.keep else drop_spike_users()

    print(
        json.dumps(
            {
                "setup": setup_info,
                "reader_results": reader_info,
                "remaining_dse_spike_users": remaining,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
