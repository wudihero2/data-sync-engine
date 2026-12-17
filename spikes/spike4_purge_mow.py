#!/usr/bin/env python3
"""Spike 4: Purge operations on a range-partitioned UNIQUE MOW table with sequence column.

Tests:
  1. DELETE FROM ... WHERE dt < x (lightweight delete): correctness, timing, and later upserts
     with LOWER, EQUAL, and HIGHER __seq values.
  2. ALTER TABLE ... TRUNCATE PARTITION: correctness, timing, and later upserts with LOWER __seq.
  3. ALTER TABLE ... DROP PARTITION: correctness, timing, and later upsert into dropped vs live partition.
"""

from __future__ import annotations

import json
import sys

from common import SPIKE_DB, doris_sql, doris_sql_timed, ensure_spike_db


def main() -> int:
    ensure_spike_db()
    table = "spike4_purge_mow"
    doris_sql(f"DROP TABLE IF EXISTS `{SPIKE_DB}`.`{table}` FORCE;")
    doris_sql(
        f"""
        CREATE TABLE `{SPIKE_DB}`.`{table}` (
            dt    DATE NOT NULL,
            id    BIGINT NOT NULL,
            val   VARCHAR(32),
            __seq LARGEINT NOT NULL
        )
        UNIQUE KEY(dt, id)
        PARTITION BY RANGE(dt) (
            PARTITION p20261201 VALUES [('2026-12-01'), ('2026-12-02')),
            PARTITION p20261202 VALUES [('2026-12-02'), ('2026-12-03')),
            PARTITION p20261203 VALUES [('2026-12-03'), ('2026-12-04')),
            PARTITION p20261204 VALUES [('2026-12-04'), ('2026-12-05')),
            PARTITION p20261205 VALUES [('2026-12-05'), ('2026-12-06'))
        )
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "function_column.sequence_col" = "__seq"
        );
        """
    )

    # Seed 50,000 rows per partition (250,000 rows total), initial __seq = 1000
    _, seed_s = doris_sql_timed(
        f"""
        INSERT INTO `{SPIKE_DB}`.`{table}`
        SELECT
            DATE_ADD('2026-12-01', CAST(FLOOR(number / 50000) AS INT)) AS dt,
            MOD(number, 50000) + 1 AS id,
            'init' AS val,
            1000 AS __seq
        FROM numbers("number" = "250000");
        """
    )

    counts_initial = doris_sql(
        f"SELECT dt, COUNT(*) FROM `{SPIKE_DB}`.`{table}` GROUP BY dt ORDER BY dt;", raw=True
    ).strip().splitlines()

    # 1) Lightweight DELETE on 2026-12-01 (50,000 rows)
    _, delete_s = doris_sql_timed(
        f"DELETE FROM `{SPIKE_DB}`.`{table}` WHERE dt < '2026-12-02';"
    )
    count_p1_after_del = int(
        doris_sql(
            f"SELECT COUNT(*) FROM `{SPIKE_DB}`.`{table}` WHERE dt = '2026-12-01';", raw=True
        ).strip()
    )
    # Test later upserts into deleted keys (id=1 lower seq 500, id=2 equal seq 1000, id=3 higher seq 1500, id=999999 new key seq 100)
    doris_sql(
        f"""
        INSERT INTO `{SPIKE_DB}`.`{table}` VALUES
            ('2026-12-01', 1, 'reinsert_lower_seq', 500),
            ('2026-12-01', 2, 'reinsert_equal_seq', 1000),
            ('2026-12-01', 3, 'reinsert_higher_seq', 1500),
            ('2026-12-01', 999999, 'new_key_low_seq', 100);
        """
    )
    reinsert_after_delete = [
        ln.split("\t")
        for ln in doris_sql(
            f"SELECT dt, id, val, CAST(__seq AS STRING) FROM `{SPIKE_DB}`.`{table}` WHERE dt = '2026-12-01' ORDER BY id;",
            raw=True,
        )
        .strip()
        .splitlines()
    ]

    # 2) TRUNCATE TABLE ... PARTITION (p20261202) (50,000 rows)
    _, truncate_s = doris_sql_timed(
        f"TRUNCATE TABLE `{SPIKE_DB}`.`{table}` PARTITION (p20261202);"
    )
    count_p2_after_trunc = int(
        doris_sql(
            f"SELECT COUNT(*) FROM `{SPIKE_DB}`.`{table}` WHERE dt = '2026-12-02';", raw=True
        ).strip()
    )
    # Upsert id=1 with LOWER seq (500 < original 1000) into truncated partition
    doris_sql(
        f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES ('2026-12-02', 1, 'after_trunc_low_seq', 500);"
    )
    reinsert_after_trunc = [
        ln.split("\t")
        for ln in doris_sql(
            f"SELECT dt, id, val, CAST(__seq AS STRING) FROM `{SPIKE_DB}`.`{table}` WHERE dt = '2026-12-02' ORDER BY id;",
            raw=True,
        )
        .strip()
        .splitlines()
    ]

    # 3) DROP PARTITION p20261203 (50,000 rows)
    _, drop_s = doris_sql_timed(
        f"ALTER TABLE `{SPIKE_DB}`.`{table}` DROP PARTITION p20261203 FORCE;"
    )
    partitions_after_drop = [
        ln.split("\t")[1]
        for ln in doris_sql(f"SHOW PARTITIONS FROM `{SPIKE_DB}`.`{table}`;", raw=True)
        .strip()
        .splitlines()
    ]
    # Upsert into dropped partition -> expect error; upsert into remaining p20261204 -> expect success
    dropped_upsert_err = None
    try:
        doris_sql(
            f"INSERT INTO `{SPIKE_DB}`.`{table}` VALUES ('2026-12-03', 1, 'into_dropped', 2000);"
        )
    except Exception as exc:
        dropped_upsert_err = str(exc).splitlines()[-1]

    doris_sql(
        f"""
        INSERT INTO `{SPIKE_DB}`.`{table}` VALUES
            ('2026-12-04', 1, 'live_stale_seq', 500),
            ('2026-12-04', 2, 'live_newer_seq', 2000);
        """
    )
    live_upsert_check = [
        ln.split("\t")
        for ln in doris_sql(
            f"SELECT dt, id, val, CAST(__seq AS STRING) FROM `{SPIKE_DB}`.`{table}` WHERE dt = '2026-12-04' AND id IN (1, 2) ORDER BY id;",
            raw=True,
        )
        .strip()
        .splitlines()
    ]

    report = {
        "rows_per_partition": 50000,
        "seed_seconds": round(seed_s, 3),
        "counts_initial": counts_initial,
        "lightweight_delete": {
            "elapsed_ms": round(delete_s * 1000.0, 2),
            "count_after_delete": count_p1_after_del,
            "reinsert_after_delete": reinsert_after_delete,
        },
        "truncate_partition": {
            "elapsed_ms": round(truncate_s * 1000.0, 2),
            "count_after_truncate": count_p2_after_trunc,
            "reinsert_after_truncate_low_seq": reinsert_after_trunc,
        },
        "drop_partition": {
            "elapsed_ms": round(drop_s * 1000.0, 2),
            "remaining_partitions": partitions_after_drop,
            "upsert_into_dropped_partition_error": dropped_upsert_err,
            "live_partition_seq_check": live_upsert_check,
        },
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
