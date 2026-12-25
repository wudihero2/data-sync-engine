# 快速入門：在開發環境把一張 Oracle 表同步到 Doris

這份文件從一台只有 repository 的機器開始，用開發環境（`dev/`）的 Oracle、Doris、PostgreSQL，把一張 Oracle 表（`LOT_HIST`）同步到 Doris，再依序做 DataInit、SwitchSource、Purge 預覽、DQ，最後看指標。

文中只用真實的指令：`dse-server`、`dse-worker` 與 `dse` CLI。標成 ` ```sh quickstart ` 的程式區塊會由 `crates/dse-systest/tests/quickstart_it.rs` 逐行執行（見[最後一節](#這份文件如何驗證)），所以文件和程式不會各說各話。

## 0. 前置條件

- Docker（macOS 用 Colima 即可）、Rust toolchain（版本見 `rust-toolchain.toml`）。
- **Oracle Instant Client**：`dse-worker` 讀 Oracle 需要它。macOS host 不安裝；請在 Linux 主機，或在 dse 的 Linux image `dse-oracle-it:dev`（`dev/it/build-image.sh` 建一次）裡跑 worker。`dse-server` 與 `dse` CLI 不需要 Instant Client。

## 1. 啟動開發環境

```sh
cp dev/.env.example dev/.env      # 第一次才需要；密碼只放在 dev/.env，不進版控
./dev/scripts/up.sh
./dev/scripts/health.sh
```

開發環境的預設值（見 `dev/.env.example`）：

| 服務 | 位址 | 說明 |
|---|---|---|
| Oracle | `127.0.0.1:11521/MFGA` | 來源；`dev/init/oracle/sql/source_schema.sql` 建立範例表 `LOT_HIST` 與 CDC 表 `LOT_HIST_CDC`、sequence、trigger |
| Doris FE | `127.0.0.1:19030`（MySQL 協定） | 目的地；使用者 `root` |
| PostgreSQL | `127.0.0.1:15432` | 中繼資料、協調與狀態儲存 |

建置三個執行檔：

```sh
cargo build --release --bin dse-server --bin dse-worker --bin dse
export PATH="$PWD/target/release:$PATH"
```

## 2. 設定變數

以下的 `${...}` 都是一般 shell 變數。所有資料都放在一個自己的命名空間 `${NS}`（PG schema 與 Doris database 都用它當前綴），做完可以整個刪掉。

| 變數 | 意義 | 開發環境的值 |
|---|---|---|
| `NS` | 命名空間，必須以 `dse_it_` 開頭 | 例如 `dse_it_qs_$(date +%s)` |
| `SERVER_PORT` / `WORKER_PORT` | server 與 worker health 埠 | `8080` / `9464` |
| `PG_SCHEMA` | PG schema | `${NS}` |
| `ORACLE_DSN` | Oracle DSN | `127.0.0.1:11521/MFGA` |
| `ORACLE_USER` / `ORACLE_OWNER` | MFGA 讀取帳號 / 表的 owner | `DSE_READER` / `MFG` |
| `ORACLE_MFGB_USER` / `ORACLE_MFGB_OWNER` | SwitchSource 目標（MFGB）的讀取帳號 / owner | 另一組有相同 `LOT_HIST` 的帳號 |
| `ORACLE_TZ` | Oracle 伺服器時區（IANA 名稱） | `UTC` |
| `ADMIN_TOKEN_FILE` / `APPROVER_TOKEN_FILE` | 存 token 的檔案 | `~/.dse/admin.token` / `~/.dse/approver.token` |
| `CONFIG_FILE` | 第 5 步的設定檔 | `./quickstart.yaml` |

```sh
export NS=dse_it_qs_$(date +%s) SERVER_PORT=8080 WORKER_PORT=9464 PG_SCHEMA=$NS
export ORACLE_DSN=127.0.0.1:11521/MFGA ORACLE_USER=DSE_READER ORACLE_OWNER=MFG ORACLE_TZ=UTC
export ORACLE_MFGB_USER=... ORACLE_MFGB_OWNER=...
export ADMIN_TOKEN_FILE=~/.dse/admin.token APPROVER_TOKEN_FILE=~/.dse/approver.token CONFIG_FILE=./quickstart.yaml
export DSE_SERVER=http://127.0.0.1:$SERVER_PORT

# 連線資訊與密碼一律走環境變數，不放在指令列（ps 看得到）。
export DSE_PG_URL='postgres://dse:<POSTGRES_PASSWORD>@127.0.0.1:15432/dse'
export DSE_DORIS_MYSQL_HOST=127.0.0.1 DSE_DORIS_MYSQL_PORT=19030 DSE_DORIS_USER=root DSE_DORIS_PASSWORD='<DORIS_PASSWORD>'
export DSE_DORIS_LOG_DB=${NS}_log DSE_DORIS_RAW_DB=${NS}_raw DSE_DORIS_RAW_V_DB=${NS}_v DSE_DORIS_REPLICATION_NUM=1 DSE_DORIS_BUCKETS=1
export DSE_ORACLE_PASSWORD='<MFGA 讀取帳號密碼>' DSE_ORACLE_MFGB_PASSWORD='<MFGB 讀取帳號密碼>'
export DSE_BOOTSTRAP_ADMIN_PASSWORD='<自訂>' DSE_APPROVER_PASSWORD='<自訂>'

# worker 只讀環境變數
export DSE_WORKER_ID=worker-1 DSE_WORKER_HOST=127.0.0.1 DSE_WORKER_HEALTH_BIND=127.0.0.1:$WORKER_PORT
export DSE_COORD_MODE=pg DSE_STATE_STORE_MODE=pg DSE_PG_SCHEMA=$PG_SCHEMA DSE_PG_URL_SECRET_REF=env:DSE_PG_URL
```

dse 不會自己建立 Doris database，先建好三個（log、raw、view）：

```sh
mysql -h127.0.0.1 -P19030 -uroot -p -e "CREATE DATABASE ${NS}_log; CREATE DATABASE ${NS}_raw; CREATE DATABASE ${NS}_v"
```

## 3. 啟動 dse-server 與 dse-worker

各開一個終端機（都要先載入第 2 步的變數）。server 第一次啟動會在 `${PG_SCHEMA}` 建表，並建立 `admin` 帳號（密碼取自 `DSE_BOOTSTRAP_ADMIN_PASSWORD`）。

```sh quickstart
dse-server --bind 127.0.0.1:${SERVER_PORT} --store-mode pg --pg-schema ${PG_SCHEMA} --bootstrap-admin admin
```

```sh quickstart
dse-worker
```

確認兩者都活著：`curl -fsS $DSE_SERVER/healthz`、`curl -fsS http://127.0.0.1:$WORKER_PORT/readyz`。

## 4. 帳號與 token

區塊裡行尾的 `#> ...` 是給驗證測試的提示，對 shell 只是註解。

先用 admin 的密碼替自己發一張 token。輸出裡的 `plaintext` 只顯示一次，請存到 `${ADMIN_TOKEN_FILE}`（`chmod 600`）。危險動作（DataInit、SwitchSource、Purge）需要兩個人：一個人送出，另一個 approver 核准，所以再建一個 approver，讓它用自己的密碼發 token。

```sh quickstart
dse token create --username admin --password-env DSE_BOOTSTRAP_ADMIN_PASSWORD --name admin-cli --expires-days 7 --json  #> save-token ADMIN_TOKEN_FILE
dse --token-file ${ADMIN_TOKEN_FILE} users create --username approver1 --password-env DSE_APPROVER_PASSWORD --role approver
dse token create --username approver1 --password-env DSE_APPROVER_PASSWORD --name approver-cli --role approver --expires-days 7 --json  #> save-token APPROVER_TOKEN_FILE
```

## 5. 匯入設定（來源、表、排程）

把下面的內容存成 `${CONFIG_FILE}`，並把 `${...}` 換成實際值。兩個來源在同一個 `source_group`（`mfg`），之後才能 SwitchSource。三個排程的 cron 都設成一年一次，本文用 `schedules run-now` 手動觸發。

```yaml quickstart-config
sources:
  - name: ora_mfga
    kind: oracle
    source_group: mfg
    dsn: ${ORACLE_DSN}
    username: ${ORACLE_USER}
    secret_ref: env:DSE_ORACLE_PASSWORD
    timezone: ${ORACLE_TZ}
    change_probe: false
    enabled: true
    default_owner: ${ORACLE_OWNER}
  - name: ora_mfgb
    kind: oracle
    source_group: mfg
    dsn: ${ORACLE_DSN}
    username: ${ORACLE_MFGB_USER}
    secret_ref: env:DSE_ORACLE_MFGB_PASSWORD
    timezone: ${ORACLE_TZ}
    change_probe: false
    enabled: true
    default_owner: ${ORACLE_MFGB_OWNER}
tables:
  - name: lot_hist
    source: ora_mfga
    mode: cdc
    src_table: ${ORACLE_OWNER}.LOT_HIST
    cdc_table: ${ORACLE_OWNER}.LOT_HIST_CDC
    uk_cols: [LOT_ID, SEQ_NO]
    seq_column: null
    group_commit: "off"
    two_phase_commit: false
    paused: false
schedules:
  - name: cdc_lot_hist
    sync_table: lot_hist
    job_kind: cdc_stream
    cron: "0 0 1 1 *"
    timezone: UTC
    misfire_policy: skip
    overlap_policy: skip
    paused: false
  - name: dq_lot_hist
    sync_table: lot_hist
    job_kind: dq
    cron: "0 0 1 1 *"
    timezone: UTC
    misfire_policy: skip
    overlap_policy: skip
    paused: false
    params:
      checks: [source_vs_raw_count, source_vs_raw_fingerprint, cdc_vs_log]
      segments: 8
```

不加 `--yes` 只會印出差異（dry run），有待套用的變更時以非零結束；確認後加 `--yes` 套用。

```sh quickstart
dse --token-file ${ADMIN_TOKEN_FILE} config import ${CONFIG_FILE}  #> expect-fail
dse --token-file ${ADMIN_TOKEN_FILE} config import ${CONFIG_FILE} --yes
dse --token-file ${ADMIN_TOKEN_FILE} sources list
```

## 6. 建立 Doris 表並開始 CDC

`tables bootstrap` 在 `${NS}_log`、`${NS}_raw`、`${NS}_v` 建 log 表、raw 表與 view，並檢查來源與 CDC 表。之後觸發 `cdc_stream` 排程，worker 會取得這張表的 lease 開始串流。

```sh quickstart
dse --token-file ${ADMIN_TOKEN_FILE} tables bootstrap lot_hist
dse --token-file ${ADMIN_TOKEN_FILE} tables show lot_hist
dse --token-file ${ADMIN_TOKEN_FILE} schedules run-now cdc_lot_hist
dse --token-file ${ADMIN_TOKEN_FILE} cluster
```

此時在 Oracle 對 `${ORACLE_OWNER}.LOT_HIST` 新增或修改資料，幾秒內就會出現在 Doris 的 `${NS}_v.lot_hist`。

## 7. DataInit（全量初始化，兩人核准）

DataInit 把 Oracle 目前的全表讀進新表，再和線上的 raw 表交換。送出後得到申請編號，由 approver 核准；核准即執行，WorkQueue 上的 job id 是 `1000000000000 + 申請編號`，可用 `jobs list` 看進度直到 `done`。

```sh quickstart
dse --token-file ${ADMIN_TOKEN_FILE} approvals submit --action datainit --table lot_hist --reason "quickstart datainit" --params '{"parallelism":2}' --json  #> capture DATAINIT_ID=id
dse --token-file ${APPROVER_TOKEN_FILE} approvals approve ${DATAINIT_ID} --note "approved"
dse --token-file ${ADMIN_TOKEN_FILE} jobs list --json  #> until-job-done DATAINIT_ID
```

## 8. SwitchSource（切換到 MFGB）

輕量切換（`light`）把串流從 `ora_mfga` 改接 `ora_mfgb`，會回捲一段時間重放，不需要重新全量。

```sh quickstart
dse --token-file ${ADMIN_TOKEN_FILE} approvals submit --action switch_source --table lot_hist --reason "quickstart switch" --params '{"target_source":"ora_mfgb","mode":"light"}' --json  #> capture SWITCH_ID=id
dse --token-file ${APPROVER_TOKEN_FILE} approvals approve ${SWITCH_ID} --note "approved"
dse --token-file ${ADMIN_TOKEN_FILE} jobs list --json  #> until-job-done SWITCH_ID
dse --token-file ${ADMIN_TOKEN_FILE} approvals list
```

## 9. Purge 預覽

預覽會列出會刪掉的分區與估計列數，不會刪任何東西；真的要刪時，用 `approvals submit --action purge` 走同樣的兩人核准。

```sh quickstart
dse --token-file ${ADMIN_TOKEN_FILE} purge preview --table lot_hist --target log --method drop_partition --reason "quickstart preview" --params '{"retention_days":2}'
```

## 10. DQ

觸發 DQ 排程，執行三項檢查：來源與 raw 的筆數、指紋，以及 CDC 與 log 的對帳。

```sh quickstart
dse --token-file ${ADMIN_TOKEN_FILE} schedules run-now dq_lot_hist
dse --token-file ${ADMIN_TOKEN_FILE} audit tail
```

結果在 worker 的 `/metrics`：`dse_dq_status{table="lot_hist",check="..."}`，0 是通過，1 落後，2 不一致，3 錯誤，4 無法判定。

```sh
curl -fsS http://127.0.0.1:$WORKER_PORT/metrics | grep dse_dq_status
```

## 11. 指標

- server（`$DSE_SERVER/metrics`）：`dse_table_lag_seconds`、`dse_table_holes`、`dse_table_suspect_holes`、`dse_table_queue_depth`、`dse_work_queue_depth` 等。
- worker（`http://127.0.0.1:$WORKER_PORT/metrics`）：DQ 結果、寫入 guard、DataInit 與套用的計時等；k8s 協調模式下還有 `dse_leader{mode="k8s"}` 與 `dse_leader_term`。

```sh
curl -fsS $DSE_SERVER/metrics | grep -E 'dse_table_(lag_seconds|holes|suspect_holes)'
curl -fsS http://127.0.0.1:$WORKER_PORT/metrics | head -50
```

告警規則與儀表板見 `deploy/helm/dse`，處理方式見 [runbook](runbook.md)。

## 12. 清理

停掉 `dse-worker` 與 `dse-server`（Ctrl-C），再刪掉這個命名空間的資料：

```sh
psql "$DSE_PG_URL" -c "DROP SCHEMA \"$NS\" CASCADE"
mysql -h127.0.0.1 -P19030 -uroot -p -e "DROP DATABASE ${NS}_log; DROP DATABASE ${NS}_raw; DROP DATABASE ${NS}_v"
rm -f "$ADMIN_TOKEN_FILE" "$APPROVER_TOKEN_FILE" "$CONFIG_FILE"
```

## 這份文件如何驗證

`crates/dse-systest/tests/quickstart_it.rs` 讀這份文件，只解析標成 ` ```sh quickstart ` 與 ` ```yaml quickstart-config ` 的區塊：

- 每一行以不經 shell 的方式切成 argv，程式只能是 `dse`、`dse-server` 或 `dse-worker`，其他任何內容都讓測試失敗。
- `${...}` 換成測試自己產生的值：隨機的 `dse_it_*` 命名空間、`127.0.0.1` 上的隨機埠、由 `with-oracle-users.sh` 建立的隨機 `DSE_IT_*` Oracle 帳號。密碼只從環境變數傳入。
- `dse-server`、`dse-worker` 在背景執行，等 `/healthz`、`/readyz` 通過才繼續。
- `#>` 提示的意思：`save-token` 把輸出的 `plaintext` 存進 token 檔；`capture` 從 JSON 輸出取值；`until-job-done` 重跑同一行直到該 job 完成；`expect-fail` 表示該行應以非零結束。
- 開始前，測試建立三個 Doris database（同第 2 步最後的 `mysql` 指令），並在兩個來源寫入相同的資料。跑完 DQ 後，等 worker `/metrics` 的三項 `dse_dq_status` 都是 0，再比對 Doris `${NS}_v.lot_hist` 與 MFGB 的筆數，並檢查 server `/metrics` 有這張表的指標。
- 不論成功或失敗，最後都會停掉行程，刪掉 PG schema 與 `dse_it_*` Doris database；Oracle 帳號由 `with-oracle-users.sh` 在結束時刪除。

執行方式：需要第 1 步的開發環境與 `dse-oracle-it:dev` image，環境變數的準備（`DSE_PG_URL`、`DSE_DORIS_*`，以及容器內改用 `host.docker.internal` 或 `doris-fe`）和 `scripts/systest.sh` 的預設模式相同，只是把 `--test operator_flow_it` 換成 `--test quickstart_it`，並設定 `DSE_IT_QUICKSTART=1`（沒有設定時測試直接略過，避免 `check.sh` 誤跑）：

```sh
DSE_IT_QUICKSTART=1 \
crates/dse-source-oracle/it/with-oracle-users.sh \
  crates/dse-pipeline/it/as-mfgb.sh \
  crates/dse-source-oracle/it/with-oracle-users.sh \
  dev/it/run-oracle-it.sh dse-systest -- --test quickstart_it -- --nocapture
```
