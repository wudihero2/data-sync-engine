#!/usr/bin/env python3
"""
Doris 4.1.5 FE parse/plan load spike:
  (a) COM_QUERY with literal values varying per call
  (b) COM_STMT_PREPARE + COM_STMT_EXECUTE (server-side prepared statements)
  (c) COM_QUERY with fixed SQL text (SQL cache enabled vs disabled)

Also probes prepared-statement support and type caveats (UNIQUE KEY MOW point
lookup, LARGEINT, DATETIME(6), DUPLICATE KEY range scan, INSERT..SELECT).

Uses only Python 3 stdlib (raw MySQL wire protocol) and connects strictly to
127.0.0.1:9030 (MySQL) and 127.0.0.1:8030 (/metrics). All data lives in a
random dse_it_prep_<hex> database that is dropped on exit.
"""

import argparse
import concurrent.futures
import datetime
import hashlib
import os
import re
import socket
import statistics
import struct
import subprocess
import sys
import time
import urllib.request

HOST = os.environ.get("DSE_DORIS_HOST", "127.0.0.1")
PORT = int(os.environ.get("DSE_DORIS_PORT", "9030"))
HTTP_PORT = int(os.environ.get("DSE_DORIS_HTTP_PORT", "8030"))
USER = os.environ.get("DSE_DORIS_USER", "root")
PASS = os.environ.get("DSE_DORIS_PASS", "")
DOCKER_CTX = os.environ.get("DSE_DOCKER_CONTEXT", "colima-qemu")

# MySQL protocol constants
COM_QUIT = 0x01
COM_QUERY = 0x03
COM_STMT_PREPARE = 0x16
COM_STMT_EXECUTE = 0x17
COM_STMT_CLOSE = 0x19

MYSQL_TYPE_LONGLONG = 0x08
MYSQL_TYPE_DATETIME = 0x0C
MYSQL_TYPE_DATE = 0x0A
MYSQL_TYPE_VAR_STRING = 0xFD


def _lenenc_int(val: int) -> bytes:
    if val < 251:
        return bytes([val])
    if val < (1 << 16):
        return b"\xfc" + struct.pack("<H", val)
    if val < (1 << 24):
        return b"\xfd" + struct.pack("<I", val)[:3]
    return b"\xfe" + struct.pack("<Q", val)


def _read_lenenc_int(buf: bytes, pos: int):
    b0 = buf[pos]
    if b0 < 251:
        return b0, pos + 1
    if b0 == 0xFC:
        return struct.unpack_from("<H", buf, pos + 1)[0], pos + 3
    if b0 == 0xFD:
        raw = buf[pos + 1 : pos + 4] + b"\x00"
        return struct.unpack("<I", raw)[0], pos + 4
    if b0 == 0xFE:
        return struct.unpack_from("<Q", buf, pos + 1)[0], pos + 9
    raise RuntimeError(f"unexpected lenenc marker 0x{b0:02x}")


def _native_password_scramble(password: str, salt: bytes) -> bytes:
    if not password:
        return b""
    p = password.encode("utf-8")
    h1 = hashlib.sha1(p).digest()
    h2 = hashlib.sha1(h1).digest()
    h3 = hashlib.sha1(salt[:20] + h2).digest()
    return bytes(a ^ b for a, b in zip(h1, h3))


class MySqlWireConn:
    """Minimal MySQL 5.7+ wire protocol client supporting COM_QUERY and COM_STMT_*."""

    def __init__(self, host: str, port: int, user: str, password: str):
        self.sock = socket.create_connection((host, port), timeout=30.0)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._buf = bytearray()
        self._handshake(user, password)

    def _recv_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF from Doris FE")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _read_packet(self):
        hdr = self._recv_exact(4)
        length = hdr[0] | (hdr[1] << 8) | (hdr[2] << 16)
        seq = hdr[3]
        payload = self._recv_exact(length)
        return seq, payload

    def _write_packet(self, seq: int, payload: bytes):
        length = len(payload)
        hdr = bytes([length & 0xFF, (length >> 8) & 0xFF, (length >> 16) & 0xFF, seq & 0xFF])
        self.sock.sendall(hdr + payload)

    def _handshake(self, user: str, password: str):
        seq, pkt = self._read_packet()
        if pkt[0] == 0xFF:
            raise RuntimeError(f"handshake error: {pkt[3:].decode('utf-8', 'replace')}")
        pos = 1
        end = pkt.index(0, pos)
        self.server_version = pkt[pos:end].decode("utf-8", "replace")
        pos = end + 1
        # conn_id (4) + salt1 (8) + filler (1)
        pos += 4
        salt1 = pkt[pos : pos + 8]
        pos += 9
        cap_low = struct.unpack_from("<H", pkt, pos)[0]
        pos += 2
        salt2 = b""
        if pos < len(pkt):
            pos += 1  # charset
            pos += 2  # status
            cap_high = struct.unpack_from("<H", pkt, pos)[0]
            pos += 2
            auth_len = pkt[pos]
            pos += 1
            pos += 10  # reserved
            if cap_low & 0x8000:  # CLIENT_SECURE_CONNECTION
                s2_len = max(13, auth_len - 8)
                salt2 = pkt[pos : pos + s2_len].rstrip(b"\x00")
        salt = salt1 + salt2
        auth_resp = _native_password_scramble(password, salt)
        # CLIENT_LONG_PASSWORD | CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_TRANSACTIONS
        caps = 0x00000001 | 0x00000200 | 0x00008000 | 0x00002000
        body = (
            struct.pack("<IIB", caps, 16 * 1024 * 1024, 45)
            + b"\x00" * 23
            + user.encode("utf-8")
            + b"\x00"
            + bytes([len(auth_resp)])
            + auth_resp
        )
        self._write_packet(seq + 1, body)
        _, resp = self._read_packet()
        if resp[0] == 0xFF:
            code = struct.unpack_from("<H", resp, 1)[0]
            msg = resp[9:].decode("utf-8", "replace")
            raise RuntimeError(f"auth failed ({code}): {msg}")

    def close(self):
        try:
            self._write_packet(0, bytes([COM_QUIT]))
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def query(self, sql: str):
        """Send COM_QUERY and drain result set; returns list of rows (text strings)."""
        self._write_packet(0, bytes([COM_QUERY]) + sql.encode("utf-8"))
        _, pkt = self._read_packet()
        b0 = pkt[0]
        if b0 == 0x00:
            return []  # OK
        if b0 == 0xFF:
            code = struct.unpack_from("<H", pkt, 1)[0]
            msg = pkt[9:].decode("utf-8", "replace")
            raise RuntimeError(f"query error {code}: {msg} | SQL={sql[:200]}")
        col_count, _ = _read_lenenc_int(pkt, 0)
        for _ in range(col_count):
            self._read_packet()  # column def
        _, eof = self._read_packet()
        if eof[0] != 0xFE:
            raise RuntimeError(f"expected EOF after columns, got 0x{eof[0]:02x}")
        rows = []
        while True:
            _, rp = self._read_packet()
            if rp[0] == 0xFE and len(rp) < 9:
                break
            if rp[0] == 0xFF:
                code = struct.unpack_from("<H", rp, 1)[0]
                msg = rp[9:].decode("utf-8", "replace")
                raise RuntimeError(f"row error {code}: {msg}")
            row = []
            pos = 0
            for _ in range(col_count):
                if rp[pos] == 0xFB:
                    row.append(None)
                    pos += 1
                else:
                    slen, pos = _read_lenenc_int(rp, pos)
                    row.append(rp[pos : pos + slen].decode("utf-8", "replace"))
                    pos += slen
            rows.append(row)
        return rows

    def prepare(self, sql: str):
        """Send COM_STMT_PREPARE; returns (stmt_id, num_cols, num_params)."""
        self._write_packet(0, bytes([COM_STMT_PREPARE]) + sql.encode("utf-8"))
        _, pkt = self._read_packet()
        if pkt[0] == 0xFF:
            code = struct.unpack_from("<H", pkt, 1)[0]
            msg = pkt[9:].decode("utf-8", "replace")
            raise RuntimeError(f"prepare error {code}: {msg} | SQL={sql[:200]}")
        if pkt[0] != 0x00:
            raise RuntimeError(f"unexpected prepare response 0x{pkt[0]:02x}")
        stmt_id, num_cols, num_params = struct.unpack_from("<IHH", pkt, 1)
        if num_params > 0:
            for _ in range(num_params):
                self._read_packet()
            self._read_packet()  # EOF
        if num_cols > 0:
            for _ in range(num_cols):
                self._read_packet()
            self._read_packet()  # EOF
        return stmt_id, num_cols, num_params

    def execute_prepared(self, stmt_id: int, params: list):
        """Send COM_STMT_EXECUTE with typed binary params; returns row count & raw row payloads."""
        # header: cmd(1) + stmt_id(4) + flags(1) + iter_count(4)
        body = bytearray(struct.pack("<BIBI", COM_STMT_EXECUTE, stmt_id, 0, 1))
        if params:
            null_bitmap_len = (len(params) + 7) // 8
            null_bitmap = bytearray(null_bitmap_len)
            types = bytearray()
            values = bytearray()
            for i, p in enumerate(params):
                if p is None:
                    null_bitmap[i // 8] |= 1 << (i % 8)
                    types.extend(struct.pack("<BB", MYSQL_TYPE_VAR_STRING, 0))
                elif isinstance(p, int):
                    types.extend(struct.pack("<BB", MYSQL_TYPE_LONGLONG, 0))
                    values.extend(struct.pack("<q", p))
                elif isinstance(p, datetime.datetime):
                    types.extend(struct.pack("<BB", MYSQL_TYPE_DATETIME, 0))
                    if p.microsecond:
                        values.extend(
                            struct.pack(
                                "<BHBBBBBI",
                                11,
                                p.year,
                                p.month,
                                p.day,
                                p.hour,
                                p.minute,
                                p.second,
                                p.microsecond,
                            )
                        )
                    else:
                        values.extend(
                            struct.pack(
                                "<BHBBBBB",
                                7,
                                p.year,
                                p.month,
                                p.day,
                                p.hour,
                                p.minute,
                                p.second,
                            )
                        )
                elif isinstance(p, datetime.date):
                    types.extend(struct.pack("<BB", MYSQL_TYPE_DATE, 0))
                    values.extend(struct.pack("<BHBB", 4, p.year, p.month, p.day))
                elif isinstance(p, str):
                    enc = p.encode("utf-8")
                    types.extend(struct.pack("<BB", MYSQL_TYPE_VAR_STRING, 0))
                    values.extend(_lenenc_int(len(enc)) + enc)
                else:
                    raise TypeError(f"unsupported param type {type(p)}")
            body.extend(null_bitmap)
            body.append(1)  # new_params_bound_flag
            body.extend(types)
            body.extend(values)
        self._write_packet(0, bytes(body))
        _, pkt = self._read_packet()
        b0 = pkt[0]
        if b0 == 0x00:
            return 0, []  # OK (DML)
        if b0 == 0xFF:
            code = struct.unpack_from("<H", pkt, 1)[0]
            msg = pkt[9:].decode("utf-8", "replace")
            raise RuntimeError(f"execute error {code}: {msg}")
        col_count, _ = _read_lenenc_int(pkt, 0)
        for _ in range(col_count):
            self._read_packet()  # column def
        _, eof = self._read_packet()
        if eof[0] != 0xFE:
            raise RuntimeError(f"expected EOF after columns, got 0x{eof[0]:02x}")
        row_count = 0
        raw_rows = []
        while True:
            _, rp = self._read_packet()
            if rp[0] == 0xFE and len(rp) < 9:
                break
            if rp[0] == 0xFF:
                code = struct.unpack_from("<H", rp, 1)[0]
                msg = rp[9:].decode("utf-8", "replace")
                raise RuntimeError(f"binary row error {code}: {msg}")
            row_count += 1
            if row_count <= 2:
                raw_rows.append(rp)
        return row_count, raw_rows

    def close_stmt(self, stmt_id: int):
        self._write_packet(0, struct.pack("<BI", COM_STMT_CLOSE, stmt_id))


def read_cgroup_cpu_usec(container: str) -> dict:
    out = subprocess.check_output(
        ["docker", "--context", DOCKER_CTX, "exec", container, "cat", "/sys/fs/cgroup/cpu.stat"],
        text=True,
    )
    res = {}
    for line in out.splitlines():
        k, v = line.split()
        res[k] = int(v)
    return res


def read_fe_metrics() -> dict:
    with urllib.request.urlopen(f"http://{HOST}:{HTTP_PORT}/metrics", timeout=10) as r:
        text = r.read().decode("utf-8", "replace")
    wanted = {}
    for line in text.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        if line.startswith(
            (
                "doris_fe_query_total ",
                "doris_fe_query_olap_table ",
                "doris_fe_query_err ",
                "doris_fe_sql_cache_hit ",
                "doris_fe_sql_cache_num ",
                "doris_fe_sql_cache_added ",
                'jvm_heap_size_bytes{type="used"}',
            )
        ):
            k, v = line.rsplit(" ", 1)
            wanted[k] = float(v)
    return wanted


def read_docker_mem() -> dict:
    out = subprocess.check_output(
        [
            "docker",
            "--context",
            DOCKER_CTX,
            "stats",
            "--no-stream",
            "--format",
            "{{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}",
            "doris-fe",
            "doris-be",
        ],
        text=True,
    )
    res = {}
    for line in out.strip().splitlines():
        name, mem, cpu = line.split("\t")
        res[name] = (mem, cpu)
    return res


def check_fe_mem_safety():
    m = read_fe_metrics()
    heap_gib = m.get('jvm_heap_size_bytes{type="used"}', 0.0) / (1024**3)
    ds = read_docker_mem()
    fe_mem_str = ds["doris-fe"][0]
    m_gib = re.search(r"([0-9.]+)GiB", fe_mem_str.split("/")[0])
    if m_gib and float(m_gib.group(1)) > 3.0:
        raise RuntimeError(f"ABORT: doris-fe memory {fe_mem_str} exceeded 3.0 GiB safety cap")
    return fe_mem_str, heap_gib


def bench(label: str, iters: int, fn):
    fe_mem_before, heap_before = check_fe_mem_safety()
    fe_cpu0 = read_cgroup_cpu_usec("doris-fe")
    be_cpu0 = read_cgroup_cpu_usec("doris-be")
    m0 = read_fe_metrics()

    lats_us = []
    t0 = time.perf_counter()
    for i in range(iters):
        q0 = time.perf_counter()
        fn(i)
        lats_us.append((time.perf_counter() - q0) * 1e6)
    elapsed_s = time.perf_counter() - t0

    fe_cpu1 = read_cgroup_cpu_usec("doris-fe")
    be_cpu1 = read_cgroup_cpu_usec("doris-be")
    m1 = read_fe_metrics()
    fe_mem_after, heap_after = check_fe_mem_safety()

    fe_cpu_ms = (fe_cpu1["usage_usec"] - fe_cpu0["usage_usec"]) / 1000.0
    fe_user_ms = (fe_cpu1["user_usec"] - fe_cpu0["user_usec"]) / 1000.0
    be_cpu_ms = (be_cpu1["usage_usec"] - be_cpu0["usage_usec"]) / 1000.0
    lats_us.sort()
    p50 = lats_us[int(0.50 * len(lats_us))]
    p95 = lats_us[int(0.95 * len(lats_us))]
    p99 = lats_us[int(0.99 * len(lats_us))]
    qps = iters / elapsed_s
    sql_cache_hits = int(m1.get("doris_fe_sql_cache_hit", 0) - m0.get("doris_fe_sql_cache_hit", 0))
    olap_q = int(m1.get("doris_fe_query_olap_table", 0) - m0.get("doris_fe_query_olap_table", 0))
    err_q = int(m1.get("doris_fe_query_err", 0) - m0.get("doris_fe_query_err", 0))

    print(
        f"RESULT | {label:42s} | iters={iters:5d} | wall={elapsed_s:6.2f}s | "
        f"qps={qps:7.1f} | p50={p50:6.0f}us p95={p95:6.0f}us p99={p99:6.0f}us | "
        f"FE_CPU={fe_cpu_ms:7.1f}ms ({fe_cpu_ms*1000/iters:6.1f}us/q, user={fe_user_ms:6.1f}ms) | "
        f"BE_CPU={be_cpu_ms:7.1f}ms ({be_cpu_ms*1000/iters:6.1f}us/q) | "
        f"cache_hit={sql_cache_hits:5d} olap_q={olap_q:5d} err={err_q} | "
        f"FE_mem={fe_mem_after.split('/')[0].strip()} heap={heap_after:.2f}GiB",
        flush=True,
    )


def bench_concurrent(label: str, iters: int, concurrency: int, worker_fn):
    """Run `iters` total executions split across `concurrency` connections."""
    fe_mem_before, heap_before = check_fe_mem_safety()
    fe_cpu0 = read_cgroup_cpu_usec("doris-fe")
    be_cpu0 = read_cgroup_cpu_usec("doris-be")
    m0 = read_fe_metrics()

    per_worker = [iters // concurrency + (1 if w < iters % concurrency else 0) for w in range(concurrency)]
    t0 = time.perf_counter()
    lats_us = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as ex:
        futs = [ex.submit(worker_fn, w, per_worker[w]) for w in range(concurrency)]
        for f in futs:
            lats_us.extend(f.result())
    elapsed_s = time.perf_counter() - t0

    fe_cpu1 = read_cgroup_cpu_usec("doris-fe")
    be_cpu1 = read_cgroup_cpu_usec("doris-be")
    m1 = read_fe_metrics()
    fe_mem_after, heap_after = check_fe_mem_safety()

    fe_cpu_ms = (fe_cpu1["usage_usec"] - fe_cpu0["usage_usec"]) / 1000.0
    fe_user_ms = (fe_cpu1["user_usec"] - fe_cpu0["user_usec"]) / 1000.0
    be_cpu_ms = (be_cpu1["usage_usec"] - be_cpu0["usage_usec"]) / 1000.0
    lats_us.sort()
    p50 = lats_us[int(0.50 * len(lats_us))]
    p95 = lats_us[int(0.95 * len(lats_us))]
    p99 = lats_us[int(0.99 * len(lats_us))]
    qps = iters / elapsed_s
    sql_cache_hits = int(m1.get("doris_fe_sql_cache_hit", 0) - m0.get("doris_fe_sql_cache_hit", 0))
    olap_q = int(m1.get("doris_fe_query_olap_table", 0) - m0.get("doris_fe_query_olap_table", 0))
    err_q = int(m1.get("doris_fe_query_err", 0) - m0.get("doris_fe_query_err", 0))

    print(
        f"RESULT | {label:42s} | c={concurrency:2d} n={iters:5d} | wall={elapsed_s:6.2f}s | "
        f"qps={qps:7.1f} | p50={p50:6.0f}us p95={p95:6.0f}us p99={p99:6.0f}us | "
        f"FE_CPU={fe_cpu_ms:8.1f}ms ({fe_cpu_ms*1000/iters:6.1f}us/q, user={fe_user_ms:7.1f}ms) | "
        f"BE_CPU={be_cpu_ms:8.1f}ms ({be_cpu_ms*1000/iters:6.1f}us/q) | "
        f"cache_hit={sql_cache_hits:5d} olap_q={olap_q:5d} err={err_q} | "
        f"FE_mem={fe_mem_after.split('/')[0].strip()} heap={heap_after:.2f}GiB",
        flush=True,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--iters", type=int, default=2000)
    ap.add_argument("--concurrency", type=int, default=8)
    args = ap.parse_args()
    iters = args.iters
    conc = max(1, args.concurrency)

    db = f"dse_it_prep_{os.urandom(4).hex()}"
    conn = MySqlWireConn(HOST, PORT, USER, PASS)
    print(f"[setup] Connected to Doris FE {HOST}:{PORT} (wire={conn.server_version}), db={db}", flush=True)

    try:
        conn.query(f"CREATE DATABASE `{db}`")
        conn.query(f"USE `{db}`")

        # 1) UNIQUE KEY MOW checkpoint table (mirrors dse-state-doris dse_checkpoint)
        #    Note: store_row_column = true enables Doris short-circuit point lookup!
        #    We create BOTH a standard MOW table (as DSE currently creates it) and a row-store MOW table.
        conn.query(
            f"""
            CREATE TABLE `{db}`.`dse_checkpoint` (
                `table_name` VARCHAR(256) NOT NULL,
                `token` BIGINT NOT NULL,
                `write_seq` LARGEINT NOT NULL,
                `state_json` STRING NOT NULL,
                `updated_at` DATETIME(6) NOT NULL
            ) UNIQUE KEY(`table_name`)
            DISTRIBUTED BY HASH(`table_name`) BUCKETS 4
            PROPERTIES (
                "replication_num" = "1",
                "enable_unique_key_merge_on_write" = "true"
            )
            """
        )
        conn.query(
            f"""
            CREATE TABLE `{db}`.`dse_checkpoint_rowstore` (
                `table_name` VARCHAR(256) NOT NULL,
                `token` BIGINT NOT NULL,
                `write_seq` LARGEINT NOT NULL,
                `state_json` STRING NOT NULL,
                `updated_at` DATETIME(6) NOT NULL
            ) UNIQUE KEY(`table_name`)
            DISTRIBUTED BY HASH(`table_name`) BUCKETS 4
            PROPERTIES (
                "replication_num" = "1",
                "enable_unique_key_merge_on_write" = "true",
                "store_row_column" = "true"
            )
            """
        )

        # 2) DUPLICATE KEY log table (mirrors dse-sink-doris log table + time-capture cdc_rowid)
        conn.query(
            f"""
            CREATE TABLE `{db}`.`cdc_log` (
                `__cdc_date` DATE NOT NULL,
                `__batch_id` BIGINT NOT NULL,
                `__epoch` INT NOT NULL,
                `__serial_id` BIGINT NOT NULL,
                `__cdc_created_at` DATETIME(6) NOT NULL,
                `__cdc_rowid` VARCHAR(32) NOT NULL,
                `__op` VARCHAR(1) NOT NULL
            ) DUPLICATE KEY(`__cdc_date`, `__batch_id`, `__epoch`, `__serial_id`)
            DISTRIBUTED BY HASH(`__batch_id`) BUCKETS 4
            PROPERTIES ("replication_num" = "1")
            """
        )

        # Seed 300 checkpoint rows and 2,000 log rows
        vals = []
        for i in range(300):
            seq = (1 << 70) + i  # > 64-bit to test LARGEINT!
            vals.append(
                f"('mfg__tbl_{i:03d}', 1, {seq}, '{{\"hw\":{i*100}}}', '2026-12-23 00:00:00.{i:06d}')"
            )
        conn.query(f"INSERT INTO `{db}`.`dse_checkpoint` VALUES " + ", ".join(vals))
        conn.query(f"INSERT INTO `{db}`.`dse_checkpoint_rowstore` VALUES " + ", ".join(vals))

        log_vals = []
        for b in range(1, 201):
            minute = (b - 1) % 60
            for r in range(10):
                sid = b * 100 + r
                log_vals.append(
                    f"('2026-12-23', {b}, 1, {sid}, '2026-12-23 00:{minute:02d}:{r:02d}.123456', 'AAATQrAAYAAAA{b:04d}{r}', 'I')"
                )
        for off in range(0, len(log_vals), 500):
            conn.query(f"INSERT INTO `{db}`.`cdc_log` VALUES " + ", ".join(log_vals[off : off + 500]))

        # --- Correctness & Caveat Probes ---
        print("\n=== PROBES: Server-side Prepared Statement Support & Caveats ===", flush=True)
        probes = [
            (
                "MOW point lookup (no rowstore)",
                f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint` WHERE `table_name` = ?",
                ["mfg__tbl_042"],
            ),
            (
                "MOW point lookup raw LARGEINT",
                f"SELECT `state_json`, `write_seq` FROM `{db}`.`dse_checkpoint` WHERE `table_name` = ?",
                ["mfg__tbl_042"],
            ),
            (
                "MOW point lookup (store_row_column=true)",
                f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint_rowstore` WHERE `table_name` = ?",
                ["mfg__tbl_042"],
            ),
            (
                "MOW WHERE LARGEINT param (str)",
                f"SELECT `table_name` FROM `{db}`.`dse_checkpoint` WHERE `write_seq` = ?",
                [str((1 << 70) + 42)],
            ),
            (
                "MOW WHERE DATETIME(6) param (binary)",
                f"SELECT `table_name` FROM `{db}`.`dse_checkpoint` WHERE `updated_at` = ?",
                [datetime.datetime(2026, 12, 23, 0, 0, 0, 42)],
            ),
            (
                "MOW WHERE DATETIME(6) param (str)",
                f"SELECT `table_name` FROM `{db}`.`dse_checkpoint` WHERE `updated_at` = ?",
                ["2026-12-23 00:00:00.000042"],
            ),
            (
                "Log range count (apply::count_sql)",
                f"SELECT COUNT(*) FROM `{db}`.`cdc_log` WHERE `__batch_id` >= ? AND `__batch_id` <= ?",
                [10, 12],
            ),
            (
                "Log rowids in range (DATETIME(6) binary)",
                f"SELECT DISTINCT `__cdc_rowid` FROM `{db}`.`cdc_log` WHERE `__cdc_date` >= ? AND `__cdc_created_at` >= ? AND `__cdc_created_at` < ?",
                [
                    datetime.date(2026, 12, 23),
                    datetime.datetime(2026, 12, 23, 0, 5, 0, 0),
                    datetime.datetime(2026, 12, 23, 0, 6, 0, 0),
                ],
            ),
            (
                "Log rowids in range (DATETIME(6) str)",
                f"SELECT DISTINCT `__cdc_rowid` FROM `{db}`.`cdc_log` WHERE `__cdc_date` >= ? AND `__cdc_created_at` >= ? AND `__cdc_created_at` < ?",
                ["2026-12-23", "2026-12-23 00:05:00.000000", "2026-12-23 00:06:00.000000"],
            ),
            (
                "MOW IN (4 binds) point lookup",
                f"SELECT `table_name` FROM `{db}`.`dse_checkpoint` WHERE `table_name` IN (?, ?, ?, ?)",
                ["mfg__tbl_001", "mfg__tbl_002", "mfg__tbl_003", "mfg__tbl_004"],
            ),
            (
                "INSERT INTO ... SELECT prepared",
                f"INSERT INTO `{db}`.`dse_checkpoint` SELECT `table_name`, `token`, `write_seq`, `state_json`, `updated_at` FROM `{db}`.`dse_checkpoint` WHERE `table_name` = ?",
                ["mfg__tbl_999_nonexistent"],
            ),
        ]
        for name, sql, params in probes:
            try:
                sid, ncols, nparams = conn.prepare(sql)
                rc, _ = conn.execute_prepared(sid, params)
                conn.close_stmt(sid)
                print(f"  PROBE OK   | {name:42s} | cols={ncols} params={nparams} rows={rc}", flush=True)
            except Exception as e:
                print(f"  PROBE FAIL | {name:42s} | {e}", flush=True)

        # Check EXPLAIN SHORT-CIRCUIT on rowstore vs non-rowstore
        for tbl in ("dse_checkpoint", "dse_checkpoint_rowstore"):
            ex = conn.query(
                f"EXPLAIN SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`{tbl}` WHERE `table_name` = 'mfg__tbl_042'"
            )
            short = any("SHORT-CIRCUIT" in str(r).upper() for r in ex)
            print(f"  EXPLAIN    | {tbl:30s} | short_circuit={short}", flush=True)

        # --- Benchmarks ---
        print(f"\n=== BENCHMARKS ({iters} executions each, concurrency={conc}) ===", flush=True)

        def run_query_worker(sql_fn, sql_cache: bool):
            def _w(wid: int, n: int):
                c = MySqlWireConn(HOST, PORT, USER, PASS)
                try:
                    c.query(f"USE `{db}`")
                    c.query(f"SET enable_sql_cache = {'true' if sql_cache else 'false'}")
                    lats = []
                    base = wid * n
                    for i in range(n):
                        t0 = time.perf_counter()
                        c.query(sql_fn(base + i))
                        lats.append((time.perf_counter() - t0) * 1e6)
                    return lats
                finally:
                    c.close()
            return _w

        def run_prep_worker(prep_sql: str, param_fn, sql_cache: bool = False):
            def _w(wid: int, n: int):
                c = MySqlWireConn(HOST, PORT, USER, PASS)
                try:
                    c.query(f"USE `{db}`")
                    c.query(f"SET enable_sql_cache = {'true' if sql_cache else 'false'}")
                    sid, _, _ = c.prepare(prep_sql)
                    try:
                        lats = []
                        base = wid * n
                        for i in range(n):
                            t0 = time.perf_counter()
                            c.execute_prepared(sid, param_fn(base + i))
                            lats.append((time.perf_counter() - t0) * 1e6)
                        return lats
                    finally:
                        c.close_stmt(sid)
                finally:
                    c.close()
            return _w

        # Query 1: MOW point lookup (DorisStateStore::load / DorisConfigStore::get)
        bench_concurrent(
            "Q1a MOW lookup | literal-vary | cache=off",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint` WHERE `table_name` = 'mfg__tbl_{i % 300:03d}'",
                sql_cache=False,
            ),
        )
        bench_concurrent(
            "Q1c MOW lookup | literal-300  | cache=on",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint` WHERE `table_name` = 'mfg__tbl_{i % 300:03d}'",
                sql_cache=True,
            ),
        )
        bench_concurrent(
            "Q1c2 MOW lookup| fixed-text   | cache=on",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint` WHERE `table_name` = 'mfg__tbl_042'",
                sql_cache=True,
            ),
        )
        bench_concurrent(
            "Q1b MOW lookup | prepared     | cache=off",
            iters,
            conc,
            run_prep_worker(
                f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint` WHERE `table_name` = ?",
                lambda i: [f"mfg__tbl_{i % 300:03d}"],
            ),
        )
        bench_concurrent(
            "Q1b+ MOW rowstr| prepared     | cache=off",
            iters,
            conc,
            run_prep_worker(
                f"SELECT `state_json`, CAST(`write_seq` AS STRING) FROM `{db}`.`dse_checkpoint_rowstore` WHERE `table_name` = ?",
                lambda i: [f"mfg__tbl_{i % 300:03d}"],
            ),
        )

        # Query 2: apply::count_sql (per-batch COUNT(*) on DUPLICATE KEY log table)
        bench_concurrent(
            "Q2a log count  | literal-vary | cache=off",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT COUNT(*) FROM `{db}`.`cdc_log` WHERE `__batch_id` >= {(i % 200) + 1} AND `__batch_id` <= {(i % 200) + 1}",
                sql_cache=False,
            ),
        )
        bench_concurrent(
            "Q2c log count  | fixed-text   | cache=on",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT COUNT(*) FROM `{db}`.`cdc_log` WHERE `__batch_id` >= 10 AND `__batch_id` <= 10",
                sql_cache=True,
            ),
        )
        bench_concurrent(
            "Q2b log count  | prepared     | cache=off",
            iters,
            conc,
            run_prep_worker(
                f"SELECT COUNT(*) FROM `{db}`.`cdc_log` WHERE `__batch_id` >= ? AND `__batch_id` <= ?",
                lambda i: [(i % 200) + 1, (i % 200) + 1],
            ),
        )

        # Query 3: log_rowids_in_range (time-capture settlement backfill lookup)
        bench_concurrent(
            "Q3a log rowids | literal-vary | cache=off",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT DISTINCT `__cdc_rowid` FROM `{db}`.`cdc_log` WHERE `__cdc_date` >= '2026-12-23' AND `__cdc_created_at` >= '2026-12-23 00:{i % 60:02d}:00.000000' AND `__cdc_created_at` < '2026-12-23 00:{i % 60:02d}:59.999999'",
                sql_cache=False,
            ),
        )
        bench_concurrent(
            "Q3c log rowids | fixed-text   | cache=on",
            iters,
            conc,
            run_query_worker(
                lambda i: f"SELECT DISTINCT `__cdc_rowid` FROM `{db}`.`cdc_log` WHERE `__cdc_date` >= '2026-12-23' AND `__cdc_created_at` >= '2026-12-23 00:05:00.000000' AND `__cdc_created_at` < '2026-12-23 00:05:59.999999'",
                sql_cache=True,
            ),
        )
        bench_concurrent(
            "Q3b log rowids | prepared     | cache=off",
            iters,
            conc,
            run_prep_worker(
                f"SELECT DISTINCT `__cdc_rowid` FROM `{db}`.`cdc_log` WHERE `__cdc_date` >= ? AND `__cdc_created_at` >= ? AND `__cdc_created_at` < ?",
                lambda i: [
                    "2026-12-23",
                    f"2026-12-23 00:{i % 60:02d}:00.000000",
                    f"2026-12-23 00:{i % 60:02d}:59.999999",
                ],
            ),
        )

    finally:
        print(f"\n[cleanup] Dropping `{db}`...", flush=True)
        try:
            conn.query(f"DROP DATABASE IF EXISTS `{db}`")
        except Exception as e:
            print(f"[cleanup] drop failed: {e}", file=sys.stderr)
        conn.close()


if __name__ == "__main__":
    main()
