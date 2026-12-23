# data-sync-engine Local Dev / Test Environment (`dev/`)

Reproducible, scriptable local stack for integration, correctness, and performance testing of `data-sync-engine`.

Compose project name is fixed to **`dse`**, all container names are prefixed **`dse-`**, the Docker network uses a dedicated non-overlapping subnet (`172.30.90.0/24`), and **all host ports are bound to `127.0.0.1` only**.

> **S3 object store note:** Production uses the company's MinIO deployment. Because MinIO removed its public Docker Hub images (`minio/minio`, `minio/mc`) and gated `quay.io/minio/*` behind authentication, local development uses **`chrislusf/seaweedfs:latest`** running in S3 gateway mode (`service: s3`) for S3 API compatibility with static dev credentials and bucket `dse-state`.

---

## 1. Services & Ports

All ports bind exclusively to `127.0.0.1` so they do not expose services to the LAN and do not collide with existing local stacks (`test_doris_pipeline`, `pitr-lab`).

| Service | Container | Image | Host Endpoint (`127.0.0.1` only) | Profile |
|---|---|---|---|---|
| `oracle` | `dse-oracle` | `gvenzl/oracle-free:23-slim` | `127.0.0.1:11521` (PDBs: `MFGA`, `MFGB`, `MES`) | default |
| `doris-fe` | `dse-doris-fe` | `apache/doris:fe-4.1.5` | HTTP `127.0.0.1:18030`, MySQL `127.0.0.1:19030` | default |
| `doris-be` | `dse-doris-be` | `apache/doris:be-4.1.5` | HTTP `127.0.0.1:18040` | default |
| `doris-init` | `dse-doris-init` | `apache/doris:fe-4.1.5` | one-shot init (databases + user `dse`) | default |
| `be2` | `dse-doris-be2` | `apache/doris:be-4.1.5` | HTTP `127.0.0.1:18041` | `multi-be` |
| `be3` | `dse-doris-be3` | `apache/doris:be-4.1.5` | HTTP `127.0.0.1:18042` | `multi-be` |
| `postgres` | `dse-postgres` | `postgres:18` | `127.0.0.1:15432` (db `dse`, user `dse`, TZ `UTC`) | default |
| `s3` | `dse-s3` | `chrislusf/seaweedfs:latest` | S3 API `127.0.0.1:19000`, Filer UI `127.0.0.1:19001` | default |
| `s3-init` | `dse-s3-init` | `chrislusf/seaweedfs:latest` | one-shot init (creates bucket `dse-state`) | default |

---

## 2. Memory Budget

Default profile container limits sum to **7.0 GiB (7,168 MiB)** steady state:

| Service | Container `mem_limit` | Internal Tuning | Notes |
|---|---:|---|---|
| `oracle` | `2560m` (2.50 GiB) | Oracle Free 23 default SGA 1.5G + PGA 0.5G | Above Oracle Free's 2 GB minimum check |
| `doris-fe` | `1408m` (1.38 GiB) | JVM `-Xmx1024m -Xms512m` | Leaves ~384m for metaspace / off-heap |
| `doris-be` | `2560m` (2.50 GiB) | `mem_limit = 2G`, `enable_java_support = false` | Disabling embedded JVM saves ~1–2 GiB |
| `postgres` | `2g` | `max_connections=400`, `shared_buffers=512MB`, `effective_cache_size=1GB`, `work_mem=8MB` | Raised 2026-12-19 for scale tests (was 384m, 100 connections) |
| `s3` | `768m` (0.75 GiB) | SeaweedFS single-node S3 + filer | Idle ~210 MiB; 256m OOM-killed under chaos_it s3 (2026-12-19) |
| `doris-init` / `s3-init` | `128m` each | Transient one-shot | Exit immediately after init |
| **Default Total** | **7,168 MiB (7.0 GiB)** | | Fits alongside light host workloads |
| `be2` + `be3` (`multi-be`) | `+4096m` (+4.0 GiB) | `mem_limit = 1600M`, `enable_java_support = false` | Full `multi-be` total: **11.0 GiB** |

> **Colima 16 GiB note:** If other heavy stacks (e.g. `test_doris_pipeline` Oracle + Doris taking ~9 GiB) are already running in the same 16 GiB Colima VM, stop them before starting the full `dse` stack, or start only lightweight services (`./dev/scripts/up.sh postgres s3 s3-init`).

---

## 3. Oracle Architecture: PDBs vs. Schemas

**Decision: Three dedicated PDBs (`MFGA`, `MFGB`, `MES`).**

- **Reason:** Verified on `gvenzl/oracle-free:23-slim` (Oracle AI Database 26ai Free Release 23.26.4.0.0) that `max_pdbs = 18` (allowing up to 16 user PDBs in addition to `CDB$ROOT` and `PDB$SEED`). The image natively supports `ORACLE_DATABASE=MFGA,MFGB,MES`, creating each PDB with its own `USERS` tablespace, opening it `READ WRITE`, saving its open state across restarts, and registering independent listener services (`//127.0.0.1:11521/MFGA`, `MFGB`, `MES`).
- **Schema layout per PDB:**
  - `MFGA` and `MFGB` (source group `mfg`, active-active mirror): owner schema **`MFG`** with identical table names (`MFG.LOT_HIST`, etc.) and independent sequences/triggers — accurately modeling `SwitchSource` (`MFGA` ↔ `MFGB`).
  - `MES` (source group `mes`): owner schema **`MES`** (`MES.LOT_HIST`, etc.).
- **Sample tables in every source:**
  1. `LOT_HIST` — composite UK `(LOT_ID, SEQ_NO)` + CDC (`LOT_HIST_CDC`, `SEQ_LOT_HIST_CDC`, `TRG_LOT_HIST_CDC`)
  2. `WORK_ORDER` — single `NUMBER(12)` PK `(ORDER_ID)` + CDC (`WORK_ORDER_CDC`, `SEQ_WORK_ORDER_CDC`, `TRG_WORK_ORDER_CDC`)
  3. `EQP_PARAM` — `LAST_UPDATE_TIME` watermark column (indexed) for batch incremental sync
  4. `PROD_TXN` — range-partitioned by `TXN_DATE` (monthly interval, `ENABLE ROW MOVEMENT`) + CDC (`PROD_TXN_CDC`, `SEQ_PROD_TXN_CDC`, `TRG_PROD_TXN_CDC`)
  5. `RECIPE_IOT` — Index-Organized Table (`ORGANIZATION INDEX`) for index-split testing
- **CDC table & trigger behavior (`LOT_HIST_CDC`, `WORK_ORDER_CDC`, `PROD_TXN_CDC`):**
  - All source columns + `SERIAL_ID NUMBER(19)`, `CDC_CREATED_AT TIMESTAMP(6)`, `OP_TYPE CHAR(1)` (`I`/`B`/`U`/`D`).
  - No PK; B-tree index on `SERIAL_ID`; daily interval-partitioned on `CDC_CREATED_AT` (`INTERVAL (NUMTODSINTERVAL(1, 'DAY'))`) to test `TRUNCATE PARTITION ... UPDATE GLOBAL INDEXES`.
  - Sequences use `ORDER CACHE 20`.
  - Row-level `AFTER` triggers: `INSERT` writes `I` (`:NEW`), `DELETE` writes `D` (`:OLD`), `UPDATE` calls `NEXTVAL` **once** and writes `B` (`:OLD`) + `U` (`:NEW`) with the same `SERIAL_ID`.
- **Oracle users per PDB:**
  - `DSE_READER`: `SELECT` on all 5 source tables + 3 CDC tables and `ALL_*` dictionary views only (no `DBA_*` access, mirroring production).
  - `DSE_READER_DBA`: same `SELECT` grants plus `SELECT_CATALOG_ROLE` (for testing `DBA_*` → `ALL_*` fallback).

---

## 4. Quick Start

Credentials live in `dev/.env` (gitignored). All scripts automatically copy `dev/.env.example` to `dev/.env` if missing.

### Start the stack
```sh
# Full default stack (~7.0 GiB)
./dev/scripts/up.sh

# Full stack + multi-BE Doris profile (be2, be3; ~11.0 GiB)
./dev/scripts/up.sh --profile multi-be

# Start only lightweight metadata/state services (~0.6 GiB)
./dev/scripts/up.sh postgres s3 s3-init
```

### Health check
```sh
# Check all default endpoints (exits non-zero if any endpoint is down)
./dev/scripts/health.sh

# Check specific services only
./dev/scripts/health.sh postgres s3

# Include multi-BE nodes
./dev/scripts/health.sh --profile multi-be
```
`health.sh` verifies Oracle, Doris FE HTTP/MySQL, Doris BE(s), PostgreSQL (`pg_isready` + version), and S3 (`readyz`, filer port, bucket `dse-state` existence + SigV4 `put`/`list`/`get`/`delete` round trip).

### Stop & Reset
```sh
# Stop containers (preserves dse volumes)
./dev/scripts/down.sh

# Stop containers and remove ONLY dse project volumes (interactive confirmation)
./dev/scripts/reset.sh

# Non-interactive reset (CI / scripts)
./dev/scripts/reset.sh --yes
```

---

## 5. Workload Generator (`dev/tools/workload/`)

Uses `python-oracledb` in **thin mode** inside a repo-local venv (`dev/tools/workload/.venv`, gitignored).

### One-time venv setup
```sh
./dev/tools/workload/setup_venv.sh
```

### Running workload modes
Every mode supports `--seed <int>` for deterministic reproduction and prints a JSON summary to stdout (and optionally `--summary-out <path>`).

```sh
WL="dev/tools/workload/.venv/bin/python dev/tools/workload/workload.py"
CONN="--dsn 127.0.0.1:11521/MFGA --user MFG --password dse_owner"

# 1. Bulk load N rows (supports LOT_HIST, WORK_ORDER, EQP_PARAM, PROD_TXN, RECIPE_IOT, or ALL)
$WL $CONN --table ALL --seed 42 bulk --rows 1000 --batch-size 500 --analyze

# 2. Continuous random I/U/D (including UK-changing updates) at target ops/sec
$WL $CONN --table LOT_HIST --seed 123 continuous --rate 25 --duration 30

# 3. Long-transaction holder (keeps uncommitted CDC SERIAL_IDs open for X seconds, then commits)
$WL $CONN --table LOT_HIST --seed 7 long-tx --hold-seconds 15 --ops 2

# 4. Explicit rollback (consumes CDC SERIAL_IDs and rolls back to create permanent sequence holes)
$WL $CONN --table LOT_HIST --seed 9 rollback --ops 3
```

---

## 6. Default Dev Credentials & Connection Info

See [`dev/.env.example`](.env.example) for the complete list of dev-only defaults:

- **Oracle (`MFGA` / `MFGB` / `MES`)**:
  - DSNs: `127.0.0.1:11521/MFGA`, `127.0.0.1:11521/MFGB`, `127.0.0.1:11521/MES`
  - Owner: `MFG` (in `MFGA`/`MFGB`) / `MES` (in `MES`), password `dse_owner`
  - Readers: `DSE_READER` / `dse_reader`, `DSE_READER_DBA` / `dse_reader_dba`
- **Doris**:
  - HTTP: `http://127.0.0.1:18030` (FE), `http://127.0.0.1:18040` (BE)
  - MySQL: `127.0.0.1:19030`, user `dse`, password `dse_doris_pass`
  - Databases: `log`, `raw`, `raw_v`, `dse_meta`, `dse_test`
- **PostgreSQL 18**:
  - `postgres://dse:dse_pg_pass@127.0.0.1:15432/dse` (timezone `UTC`)
- **S3 (SeaweedFS)**:
  - `DSE_S3_ENDPOINT=http://127.0.0.1:19000`
  - `DSE_S3_BUCKET=dse-state`
  - `DSE_S3_ACCESS_KEY=dseadmin`
  - `DSE_S3_SECRET_KEY=dse_s3_secret_key`

---

## 7. Running Oracle Integration Tests in a Linux Container (`dev/it/run-oracle-it.sh`)

macOS arm64 does not ship a native Oracle Instant Client 19/23 `libclntsh.dylib` for ODPI-C (`oracle` crate). Use [`dev/it/run-oracle-it.sh`](it/run-oracle-it.sh) to run `cargo test --features it` inside a throwaway Linux container from dse's own image `dse-oracle-it:dev`, which includes Rust and Oracle Instant Client 23 (`/opt/oracle/ic23`).

### 7.1 Build the image once

```sh
./dev/it/build-image.sh        # docker build -t dse-oracle-it:dev dev/it
```

[`dev/it/Dockerfile`](it/Dockerfile) is a Linux arm64 image: `rust:1.95.0-slim-bookworm` (the workspace `rust-version`) plus Oracle Instant Client 23.26.4 Basic Light for ARM64, downloaded from Oracle's public URL in a separate build stage and checked against the SHA-256 recorded in the Dockerfile, with `libaio1`, `pkg-config`, `make`, `zlib1g-dev` and `libsqlite3-dev` for the build scripts and `LD_LIBRARY_PATH=/opt/oracle/ic23`. Base images are pinned by arm64 digest. Rebuild only when the Dockerfile changes (for example to bump the Rust or Instant Client version: update the version, URL and SHA-256 from Oracle's download page together). The build leaves the download stage as an untagged image; it is not removed automatically.

### 7.2 Run the tests

Easiest with throwaway Oracle users (created in the running `oracle` container and dropped afterwards):

```sh
pgrep -f scale_it; pgrep -f run-oracle-it   # both should print nothing
DSE_IT_REQUIRED=1 crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-source-oracle
```

Or with explicit credentials:

```sh
DSE_ORACLE_DSN=oracle:1521/FREEPDB1 \
DSE_ORACLE_USER=DSE_IT_READER \
DSE_ORACLE_PASSWORD=<reader_pw> \
DSE_ORACLE_DBA_USER=DSE_IT_READER_DBA \
DSE_ORACLE_DBA_PASSWORD=<dba_pw> \
DSE_ORACLE_OWNER=DSE_IT_MFG \
DSE_ORACLE_OWNER_PASSWORD=<owner_pw> \
./dev/it/run-oracle-it.sh dse-source-oracle
```

Notes:
- **Local image only**: requires the local `dse-oracle-it:dev` image (override with `DSE_ORACLE_IT_IMAGE`) and fails cleanly if it is missing, pointing at `dev/it/build-image.sh` — it never pulls or builds images.
- **One run at a time**: a lock directory (`$TMPDIR/dse-oracle-it.lock`) serialises container IT runs; the container is capped at `--memory 4g` (`DSE_IT_CONTAINER_MEMORY`) with `CARGO_BUILD_JOBS=3` (`DSE_IT_BUILD_JOBS`), runs with `--rm`, and publishes no ports.
- **Isolated volumes**: mounts named Docker volumes `dse-it-target` (`CARGO_TARGET_DIR=/tmp/dse-it-target`) and `dse-cargo-registry` (`/usr/local/cargo/registry`), so cargo never builds into the host `target/` directory or `~/.cargo/registry`. The worktree is mounted at `/host-src` and mirrored by content into the volume's `workspace/` at `/src` (`dev/it/docker-run.sh`, `dev/it/in-workspace.sh`), so builds from different worktrees never reuse each other's stale crates; see docs/testing.md "Container build cache". Docker recreates a missing volume automatically (for example after `dse-it-target` was removed to save disk); the next run then rebuilds the workspace from scratch, which takes several minutes.
- **Mandatory execution**: always sets `DSE_IT_REQUIRED=1`, so missing required variables fail loudly rather than skipping tests.
- **Env var passthrough**: automatically forwards every set variable matching `DSE_ORACLE_*`, `DSE_DORIS_*`, `DSE_S3_*`, `DSE_IT_*`, and `DSE_PG_URL` (printing only variable names, never secret values).
- **In-container network addresses**: inside the throwaway container, services are reached over the Docker network rather than `127.0.0.1`. When running cross-engine tests (such as `dse-dq`), pass container hostnames — for example on `test_doris_pipeline_pipeline`: `DSE_ORACLE_DSN=oracle:1521/FREEPDB1`, `DSE_DORIS_MYSQL_HOST=doris-fe`, `DSE_DORIS_MYSQL_PORT=9030`, `DSE_DORIS_FE_HTTP=http://doris-fe:8030` (or `dse-oracle`, `dse-doris-fe`, `dse-postgres` on `dse_dse-net`).
- **Extra arguments**: pass additional flags after `--`, e.g. `./dev/it/run-oracle-it.sh dse-source-oracle -- --test oracle_it -- --test-threads=1`.
- **Network**: auto-detects `test_doris_pipeline_pipeline` or `dse_dse-net` (override with `DSE_ORACLE_IT_NETWORK`).
