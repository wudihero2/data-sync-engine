#!/usr/bin/env bash
# Run the end-to-end operator-flow system test (`crates/dse-systest`) using the real compiled
# binaries (`dse-server`, `dse-worker`, `dse` CLI) inside the Oracle container runner
# (`dev/it/run-oracle-it.sh`), respecting the container IT lock and 4g memory cap.
#
# Modes:
#   Default (no --scale): runs Scenarios 1 & 2 (`operator_flow_it`) with two Oracle schemas.
#   --scale             : runs the multi-table scale benchmark (`scale_it`) with a single
#                         throwaway Oracle schema and a continuous host-side Docker/VM memory
#                         guard that halts the workload if doris-be exceeds 90% of
#                         their memory limit or VM available RAM drops below 1536 MiB.
#   --datainit          : runs the large-table DataInit benchmark (`dse-bench` test
#                         `datainit_it`, release build) with the same host monitor; the guard
#                         trips at 90% of the doris-fe/doris-be limit, VM MemAvailable below
#                         1536 MiB, or Mac free disk below DSE_BENCH_MIN_DISK_GIB (default 15).
#                         Options: --rows N (default 1000000), --splits "8,16,32".
#
# Scale options (or matching DSE_SCALE_* env vars):
#   --tables N          Number of CDC tables (default: 300, env: DSE_SCALE_TABLES)
#   --rate N            Total target write rate in rows/s (default: 200, env: DSE_SCALE_RATE_RPS)
#   --duration N        Steady-state workload duration in seconds (default: 600, env: DSE_SCALE_DURATION_SECS)
#   --workers N         Number of dse-worker processes (default: 3, env: DSE_SCALE_WORKERS)
#   --kill-at N         Seconds into workload to SIGKILL one worker (default: duration/2, env: DSE_SCALE_KILL_AT_SECS)
#   --report PATH       Optional path on host to write the generated Markdown scale report
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

SCALE_MODE=0
DATAINIT_MODE=0
TC_SOAK_MODE=0
DATAINIT_ROWS="${DSE_DATAINIT_ROWS:-1000000}"
DATAINIT_SPLITS="${DSE_DATAINIT_SPLITS:-8,16,32}"
SCALE_TABLES="${DSE_SCALE_TABLES:-300}"
SCALE_RATE_RPS="${DSE_SCALE_RATE_RPS:-200}"
SCALE_DURATION_SECS="${DSE_SCALE_DURATION_SECS:-600}"
SCALE_WORKERS="${DSE_SCALE_WORKERS:-3}"
SCALE_KILL_AT_SECS="${DSE_SCALE_KILL_AT_SECS:-}"
SCALE_REPORT_PATH="${DSE_SCALE_REPORT_PATH:-}"
EXTRA_ARGS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --scale)
            SCALE_MODE=1
            shift
            ;;
        --datainit)
            DATAINIT_MODE=1
            shift
            ;;
        --tc-soak)
            TC_SOAK_MODE=1
            shift
            ;;
        --rows)
            DATAINIT_ROWS="$2"
            shift 2
            ;;
        --splits)
            DATAINIT_SPLITS="$2"
            shift 2
            ;;
        --tables)
            SCALE_TABLES="$2"
            shift 2
            ;;
        --rate)
            SCALE_RATE_RPS="$2"
            shift 2
            ;;
        --duration)
            SCALE_DURATION_SECS="$2"
            shift 2
            ;;
        --workers)
            SCALE_WORKERS="$2"
            shift 2
            ;;
        --kill-at)
            SCALE_KILL_AT_SECS="$2"
            shift 2
            ;;
        --report)
            SCALE_REPORT_PATH="$2"
            shift 2
            ;;
        --)
            shift
            EXTRA_ARGS+=("$@")
            break
            ;;
        *)
            EXTRA_ARGS+=("$1")
            shift
            ;;
    esac
done

if [[ -z ${CARGO_HOME:-} && -d .cargo-home ]]; then
    export CARGO_HOME="$PWD/.cargo-home"
fi

[[ -f dev/.env ]] || { echo 'Required dev/.env is missing' >&2; exit 1; }
set -a
source dev/.env
set +a

export DSE_IT_REQUIRED=1
export DSE_PG_URL
if [[ -z ${DSE_PG_URL:-} ]]; then
    DSE_PG_URL="$(python3 -c 'import os,urllib.parse as u; e=os.environ; print("postgresql://"+u.quote(e["POSTGRES_USER"],safe="")+":"+u.quote(e["POSTGRES_PASSWORD"],safe="")+"@127.0.0.1:"+e.get("POSTGRES_PORT","15432")+"/"+u.quote(e["POSTGRES_DB"],safe=""))')"
fi
export DSE_S3_ENDPOINT DSE_S3_BUCKET DSE_S3_ACCESS_KEY DSE_S3_SECRET_KEY

if [[ ${DSE_IT_USE_DEV_ORACLE:-0} == 1 ]]; then
    export DSE_IT_ORACLE_CONTAINER="${DSE_IT_ORACLE_CONTAINER:-dse-oracle}"
    export DSE_IT_ORACLE_PDB="${DSE_IT_ORACLE_PDB:-MFGA}"
    export DSE_IT_ORACLE_HOST="${DSE_IT_ORACLE_HOST:-oracle}"
    export DSE_ORACLE_IT_NETWORK="${DSE_ORACLE_IT_NETWORK:-dse_dse-net}"
else
    export DSE_IT_ORACLE_CONTAINER="${DSE_IT_ORACLE_CONTAINER:-oracle}"
    export DSE_IT_ORACLE_PDB="${DSE_IT_ORACLE_PDB:-FREEPDB1}"
    export DSE_IT_ORACLE_HOST="${DSE_IT_ORACLE_HOST:-oracle}"
    export DSE_ORACLE_IT_NETWORK="${DSE_ORACLE_IT_NETWORK:-test_doris_pipeline_pipeline}"
fi

# Health-check existing PG, S3, and Doris services without starting or modifying containers.
dev/scripts/health.sh postgres s3

if [[ -n ${DSE_DORIS_ENV_FILE:-} ]]; then
    set -a
    source "$DSE_DORIS_ENV_FILE"
    set +a
fi
export DSE_DORIS_MYSQL_HOST="${DSE_DORIS_MYSQL_HOST:-127.0.0.1}"
export DSE_DORIS_MYSQL_PORT="${DSE_DORIS_MYSQL_PORT:-9030}"
export DSE_DORIS_FE_HTTP="${DSE_DORIS_FE_HTTP:-http://127.0.0.1:8030}"
export DSE_DORIS_FE_MYSQL="${DSE_DORIS_MYSQL_HOST}:${DSE_DORIS_MYSQL_PORT}"
export DSE_DORIS_USER="${DSE_DORIS_USER:-root}"
export DSE_DORIS_PASSWORD="${DSE_DORIS_PASSWORD-}"

curl --fail --silent --show-error "${DSE_DORIS_FE_HTTP}/api/bootstrap" >/dev/null
python3 -c 'import os,socket; host,port=os.environ["DSE_DORIS_FE_MYSQL"].rsplit(":",1); socket.create_connection((host,int(port)),timeout=5).close()'

image="${DSE_ORACLE_IT_IMAGE:-dse-oracle-it:dev}"
network="${DSE_ORACLE_IT_NETWORK:-test_doris_pipeline_pipeline}"
if ! docker image inspect "$image" >/dev/null 2>&1 || ! docker network inspect "$network" >/dev/null 2>&1 || ! docker container inspect "$DSE_IT_ORACLE_CONTAINER" >/dev/null 2>&1; then
    echo "ERROR: Local test image '$image', network '$network', or Oracle container '$DSE_IT_ORACLE_CONTAINER' is missing." >&2
    exit 1
fi

export DSE_ORACLE_IT_NETWORK="$network"
if [[ $network == test_doris_pipeline_pipeline ]]; then
    default_doris_host="doris-fe"
else
    default_doris_host="host.docker.internal"
fi
export DSE_DORIS_MYSQL_HOST="${DSE_DORIS_CONTAINER_HOST:-$default_doris_host}"
export DSE_DORIS_FE_MYSQL="${DSE_DORIS_MYSQL_HOST}:${DSE_DORIS_MYSQL_PORT}"
export DSE_DORIS_FE_HTTP="${DSE_DORIS_CONTAINER_HTTP:-${DSE_DORIS_FE_HTTP/127.0.0.1/$DSE_DORIS_MYSQL_HOST}}"
export DSE_S3_ENDPOINT="${DSE_S3_ENDPOINT/127.0.0.1/host.docker.internal}"
DSE_PG_URL="$(python3 -c 'import os; print(os.environ["DSE_PG_URL"].replace("@127.0.0.1:","@host.docker.internal:"))')"
export DSE_PG_URL

if [[ $TC_SOAK_MODE -eq 1 ]]; then
    export DSE_IT_TC_SOAK=1
    TC_CHAOS_DIR_NAME=""
    TC_CHAOS_WATCHER_PID=""
    if [[ -n ${DSE_IT_TC_SOAK_CHAOS_PAUSE_DORIS_SECS:-} && ${DSE_IT_TC_SOAK_CHAOS_PAUSE_DORIS_SECS} -gt 0 ]]; then
        TC_CHAOS_DIR_NAME=".tc-soak-chaos-$$"
        TC_CHAOS_HOST_DIR="$PWD/$TC_CHAOS_DIR_NAME"
        mkdir -p "$TC_CHAOS_HOST_DIR"
        export DSE_IT_TC_SOAK_CHAOS_DIR="/host-src/$TC_CHAOS_DIR_NAME"
        cleanup_tc_soak() {
            if [[ -n ${TC_CHAOS_WATCHER_PID:-} ]]; then
                kill "$TC_CHAOS_WATCHER_PID" 2>/dev/null || true
                wait "$TC_CHAOS_WATCHER_PID" 2>/dev/null || true
            fi
            docker --context colima-qemu unpause doris-be >/dev/null 2>&1 || true
            rm -rf "$TC_CHAOS_HOST_DIR"
        }
        trap cleanup_tc_soak EXIT
        (
            req="$TC_CHAOS_HOST_DIR/pause_doris_be"
            done_f="$TC_CHAOS_HOST_DIR/pause_doris_be.done"
            while [[ ! -f $req ]]; do
                sleep 0.2
            done
            secs="$(tr -dc '0-9' < "$req")"
            secs="${secs:-5}"
            (( secs > 10 )) && secs=10
            echo "[tc-soak-host] pausing doris-be for ${secs}s..." >&2
            docker --context colima-qemu pause doris-be
            sleep "$secs"
            docker --context colima-qemu unpause doris-be
            echo "[tc-soak-host] unpaused doris-be" >&2
            touch "$done_f"
        ) &
        TC_CHAOS_WATCHER_PID=$!
    fi
    crates/dse-source-oracle/it/with-oracle-users.sh \
        dev/it/run-oracle-it.sh dse-systest -- --test tc_soak_it -- --test-threads=1 --nocapture ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
    exit $?
fi

if [[ $SCALE_MODE -eq 0 && $DATAINIT_MODE -eq 0 ]]; then
    exec crates/dse-source-oracle/it/with-oracle-users.sh \
        crates/dse-pipeline/it/as-mfgb.sh \
        crates/dse-source-oracle/it/with-oracle-users.sh \
        dev/it/run-oracle-it.sh dse-systest -- --test operator_flow_it -- --test-threads=1 --nocapture ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
fi

# ---------------------------------------------------------------------------
# Scale mode (`--scale`): host-side Docker/VM memory monitor + guard
# ---------------------------------------------------------------------------
SCALE_DIR_NAME=".scale-tmp-$$"
SCALE_HOST_DIR="$PWD/$SCALE_DIR_NAME"
SCALE_CONT_DIR="/host-src/$SCALE_DIR_NAME"
mkdir -p "$SCALE_HOST_DIR"
if [[ $DATAINIT_MODE -eq 1 ]]; then
    export DSE_SCALE_MEM_PCT_LIMIT="${DSE_SCALE_MEM_PCT_LIMIT:-90}"
    export DSE_MONITOR_MIN_DISK_GIB="${DSE_BENCH_MIN_DISK_GIB:-15}"
fi

MONITOR_PID=""
cleanup_scale() {
    if [[ -n ${MONITOR_PID:-} ]]; then
        kill "$MONITOR_PID" 2>/dev/null || true
        wait "$MONITOR_PID" 2>/dev/null || true
    fi
    rm -rf "$SCALE_HOST_DIR"
}
trap cleanup_scale EXIT

# Start host-side container memory & VM free-memory monitor (polls every 2s).
# doris-be has `mem_limit = 7G` in be.conf (90% = 6451 MiB); doris-fe has `-Xmx2048m` with no
# FE memory remains recorded; the stop conditions are BE effective limit and VM headroom.
# VM MemAvailable floor defaults to 1536 MiB.
python3 - "$SCALE_HOST_DIR" "$DSE_IT_ORACLE_CONTAINER" <<'PYEOF' &
import json
import os
import re
import subprocess
import sys
import time

out_dir = sys.argv[1]
oracle_ctr = sys.argv[2]
stats_path = os.path.join(out_dir, "docker-stats.jsonl")
stop_path = os.path.join(out_dir, "STOP_MEMORY")

pct_limit = float(os.environ.get("DSE_SCALE_MEM_PCT_LIMIT", "90"))
be_limit_mib = float(os.environ.get("DSE_SCALE_DORIS_BE_LIMIT_MIB", "7168"))
fe_limit_mib = float(os.environ.get("DSE_SCALE_DORIS_FE_LIMIT_MIB", "4608"))
vm_min_avail_mib = float(os.environ.get("DSE_SCALE_VM_MIN_AVAIL_MIB", "1536"))
# Optional floor for free disk on the host (the Docker VM disk grows on it); 0 = off.
min_disk_gib = float(os.environ.get("DSE_MONITOR_MIN_DISK_GIB", "0"))

containers = ["doris-fe", "doris-be", oracle_ctr, "dse-postgres"]

def to_mib(s: str) -> float:
    s = s.strip()
    m = re.match(r"^([0-9.]+)\s*([A-Za-z]+)$", s)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).lower()
    if unit in ("b",):
        return val / (1024.0 * 1024.0)
    if unit in ("kib", "kb", "k"):
        return val / 1024.0
    if unit in ("mib", "mb", "m"):
        return val
    if unit in ("gib", "gb", "g"):
        return val * 1024.0
    if unit in ("tib", "tb", "t"):
        return val * 1024.0 * 1024.0
    return val

def read_vm_meminfo():
    try:
        res = subprocess.run(
            ["docker", "exec", "doris-fe", "head", "-n", "5", "/proc/meminfo"],
            capture_output=True, text=True, timeout=5
        )
        if res.returncode != 0:
            return None, None
        total = avail = None
        for line in res.stdout.splitlines():
            if line.startswith("MemTotal:"):
                total = float(line.split()[1]) / 1024.0
            elif line.startswith("MemAvailable:"):
                avail = float(line.split()[1]) / 1024.0
        return total, avail
    except Exception:
        return None, None

stopped = False
while True:
    ts_ms = int(time.time() * 1000)
    rec = {"ts_ms": ts_ms, "containers": {}}
    vm_total, vm_avail = read_vm_meminfo()
    if vm_total is not None:
        rec["vm_total_mib"] = round(vm_total, 1)
    if vm_avail is not None:
        rec["vm_avail_mib"] = round(vm_avail, 1)
    st = os.statvfs("/")
    host_free_gib = st.f_bavail * st.f_frsize / (1024.0 ** 3)
    rec["host_free_gib"] = round(host_free_gib, 2)

    try:
        res = subprocess.run(
            [
                "docker", "stats", "--no-stream",
                "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}",
                *containers,
            ],
            capture_output=True, text=True, timeout=8
        )
        if res.returncode == 0:
            for line in res.stdout.splitlines():
                parts = line.strip().split("|")
                if len(parts) != 4:
                    continue
                name, cpu_s, mem_s, pct_s = parts
                try:
                    cpu_pct = float(cpu_s.rstrip("%").strip())
                except ValueError:
                    cpu_pct = 0.0
                try:
                    docker_mem_pct = float(pct_s.rstrip("%").strip())
                except ValueError:
                    docker_mem_pct = 0.0
                usage_parts = mem_s.split("/")
                rss_mib = to_mib(usage_parts[0]) if len(usage_parts) >= 1 else 0.0
                docker_lim_mib = to_mib(usage_parts[1]) if len(usage_parts) >= 2 else 0.0

                eff_limit_mib = docker_lim_mib
                if name == "doris-be" and (eff_limit_mib <= 0 or be_limit_mib < eff_limit_mib):
                    eff_limit_mib = be_limit_mib
                elif name == "doris-fe" and (eff_limit_mib <= 0 or fe_limit_mib < eff_limit_mib):
                    eff_limit_mib = fe_limit_mib
                eff_pct = (rss_mib / eff_limit_mib * 100.0) if eff_limit_mib > 0 else docker_mem_pct

                rec["containers"][name] = {
                    "cpu_pct": round(cpu_pct, 2),
                    "rss_mib": round(rss_mib, 1),
                    "docker_limit_mib": round(docker_lim_mib, 1),
                    "effective_limit_mib": round(eff_limit_mib, 1),
                    "effective_mem_pct": round(eff_pct, 2),
                    "docker_mem_pct": round(docker_mem_pct, 2),
                }
    except Exception:
        pass

    try:
        with open(stats_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
    except Exception:
        pass

    if not stopped:
        reasons = []
        for cname in ("doris-be",):
            c = rec["containers"].get(cname)
            if c:
                if c["effective_mem_pct"] >= pct_limit:
                    reasons.append(
                        f"{cname} memory {c['rss_mib']:.0f} MiB "
                        f"({c['effective_mem_pct']:.1f}% of {c['effective_limit_mib']:.0f} MiB limit, "
                        f"docker {c['docker_mem_pct']:.1f}%) >= {pct_limit:.0f}%"
                    )
        if vm_avail is not None and vm_avail < vm_min_avail_mib:
            reasons.append(
                f"Docker VM MemAvailable {vm_avail:.0f} MiB < {vm_min_avail_mib:.0f} MiB floor"
            )
        if min_disk_gib > 0 and host_free_gib < min_disk_gib:
            reasons.append(f"host free disk {host_free_gib:.1f} GiB < {min_disk_gib:.0f} GiB floor")
        if reasons:
            reason_str = "; ".join(reasons)
            sys.stderr.write(f"[scale-mem-guard] TRIPPED: {reason_str}\n")
            sys.stderr.flush()
            try:
                with open(stop_path, "w", encoding="utf-8") as f:
                    f.write(reason_str + "\n")
            except Exception:
                pass
            stopped = True

    time.sleep(2.0)
PYEOF
MONITOR_PID=$!

if [[ $DATAINIT_MODE -eq 1 ]]; then
    export DSE_IT_DATAINIT_RUN=1
    export DSE_IT_DATAINIT_ROWS="$DATAINIT_ROWS"
    export DSE_IT_DATAINIT_SPLITS="$DATAINIT_SPLITS"
    export DSE_IT_BENCH_DIR="$SCALE_CONT_DIR"
    export DSE_IT_BENCH_VM_MIN_AVAIL_MIB="${DSE_SCALE_VM_MIN_AVAIL_MIB:-1536}"
    status=0
    crates/dse-source-oracle/it/with-oracle-users.sh \
        dev/it/run-oracle-it.sh dse-bench -- --release --test datainit_it -- --test-threads=1 --nocapture ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"} \
        || status=$?
    if [[ -f "$SCALE_HOST_DIR/docker-stats.jsonl" ]]; then
        python3 - "$SCALE_HOST_DIR/docker-stats.jsonl" <<'PYEOF' || true
import json, sys
mx, low = {}, None
for line in open(sys.argv[1]):
    try:
        r = json.loads(line)
    except ValueError:
        continue
    for n, c in r.get("containers", {}).items():
        mx[n] = max(mx.get(n, 0), c.get("rss_mib", 0))
    if "host_free_gib" in r:
        low = r["host_free_gib"] if low is None else min(low, r["host_free_gib"])
print("[systest --datainit] container max RSS MiB:", {k: round(v) for k, v in mx.items()}, "min host free GiB:", low)
PYEOF
    fi
    if [[ -n $SCALE_REPORT_PATH && -f "$SCALE_HOST_DIR/report.md" ]]; then
        mkdir -p "$(dirname "$SCALE_REPORT_PATH")"
        cp "$SCALE_HOST_DIR/report.md" "$SCALE_REPORT_PATH"
        echo "[systest --datainit] wrote report to $SCALE_REPORT_PATH"
    fi
    exit "$status"
fi

export DSE_IT_SCALE_RUN=1
export DSE_IT_SCALE_TABLES="$SCALE_TABLES"
export DSE_IT_SCALE_RATE_RPS="$SCALE_RATE_RPS"
export DSE_IT_SCALE_DURATION_SECS="$SCALE_DURATION_SECS"
export DSE_IT_SCALE_WORKERS="$SCALE_WORKERS"
if [[ -n $SCALE_KILL_AT_SECS ]]; then
    export DSE_IT_SCALE_KILL_AT_SECS="$SCALE_KILL_AT_SECS"
fi
export DSE_IT_SCALE_DIR="$SCALE_CONT_DIR"
export DSE_IT_SCALE_VM_MIN_AVAIL_MIB="${DSE_SCALE_VM_MIN_AVAIL_MIB:-1536}"

status=0
crates/dse-source-oracle/it/with-oracle-users.sh \
    dev/it/run-oracle-it.sh dse-systest -- --test scale_it -- --test-threads=1 --nocapture ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"} \
    || status=$?

if [[ -n $SCALE_REPORT_PATH && -f "$SCALE_HOST_DIR/report.md" ]]; then
    mkdir -p "$(dirname "$SCALE_REPORT_PATH")"
    cp "$SCALE_HOST_DIR/report.md" "$SCALE_REPORT_PATH"
    echo "[systest --scale] wrote report to $SCALE_REPORT_PATH"
fi

exit "$status"
