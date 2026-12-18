# doris-sync-engine

把公司三台 Oracle（MFGA、MFGB、MES）的資料同步到 Doris 的 Rust 引擎，附網頁主控台。目標是取代現有的 CDC runner 和 cdc-console，成為 all-in-one 的最終版本。

> 狀態（2026-12-19）：引擎、Oracle 與 Doris adapter、pipeline、協調與狀態後端、主控台、CLI 都已實作，真 binary 的系統測試（DataInit、SIGKILL failover、MFGA → MFGB 切換、purge、reconcile）與 300 表規模測試已通過；仍在驗收，尚未宣告可正式上線。未開始：3000 表測試、公司環境連跑一週、Keycloak SSO、逐頁 Playwright、一億筆效能基準。完整階段狀態見 [roadmap](docs/roadmap.md)，設計討論見 [open-questions](docs/open-questions.md)。

## 一句話

```
Oracle 來源表 ──trigger──▶ CDC 表（SERIAL_ID 遞增；I / B / U / D）
      │                         │ CDC：依 SERIAL_ID 拉取（高水位 + 缺號）
      │                         ▼
      │          Doris log（bronze）：只新增、允許重複、json_payload VARIANT
      │                         │ 套用：在 Doris 內部，依 __batch_id，key + __seq 去重
      │                         ▼
      ├──批次增量（水位欄位）──▶ Doris raw（silver）：UNIQUE KEY、軟刪除 ──▶ raw_v（view，給使用者）
      └──批次整表（切塊平行）──▶ raw 的 shadow 表 ──原子交換──▶ raw
```

旁邊還有：**指標**（Prometheus）、**資料品質**（排程、只告警）、**網頁主控台**（風格沿用 pitr-console 和 cdc-console）。

## 同步模式與動作

每張目標表在同一時間**只綁定一個來源**（MFGA、MFGB 或 MES）和**一種模式**。

| 模式 | 來源 | 寫到 | 適用 |
|---|---|---|---|
| CDC | Oracle CDC 表 | log → raw | 有 trigger 的表，延遲平常 30 秒內、最多 1 分鐘 |
| 批次增量 | Oracle 來源表（依水位欄位） | raw | 有可靠「最後修改時間」欄位的表 |
| 批次整表 | Oracle 來源表（切塊平行） | raw（換表） | 小表，或需要定期完整覆蓋的表 |

| 動作 | 說明 |
|---|---|
| DataInit | 建新表、原子交換、保留備份表；三種模式共用；使用者查詢不中斷 |
| SwitchSource | 換來源（例如 MFGA → MFGB）：輕量做法（往前 30 分鐘重播）或完整 DataInit |
| Replay | 從 Doris log、Oracle CDC 表或 Oracle 來源表重新套用；起點由使用者在介面上選 |
| Reconcile | 依號碼區間比對 Oracle CDC 表和 Doris log，對不上就重抓（缺號的安全網） |
| DQ | 排程比對來源和 raw，只告警 |
| Purge | 清 Oracle CDC 表、Doris log 和 raw 的舊資料 |

所有工作都可以設定排程（cron + 時區）、立刻執行、暫停 / 恢復。

## 文件

| 文件 | 內容 |
|---|---|
| [docs/quickstart.md](docs/quickstart.md) | 快速入門：在開發環境從零把一張 Oracle 表同步到 Doris（server、worker、CLI、設定匯入、DataInit、SwitchSource、Purge 預覽、DQ、指標） |
| [docs/design.md](docs/design.md) | 同步邏輯：CDC、缺號、`__seq`、套用、切塊、批次、DataInit、SwitchSource、Replay、Purge、DQ、主控台 |
| [docs/architecture.md](docs/architecture.md) | 分散式架構：通用介面（plugin）、Enumerator / Reader、兩種協調實作、狀態儲存、排程、容量估算、GooseDB 借鑑 |
| [docs/schema.md](docs/schema.md) | Doris 表（log、raw、view）和 PG 實作的中繼資料表 DDL |
| [docs/roadmap.md](docs/roadmap.md) | 分階段做法、crate 規劃、測試情境、測試環境 |
| [docs/open-questions.md](docs/open-questions.md) | 問題、你的回答、每一輪討論的紀錄 |

## 現有程式的定位

`test_doris_pipeline` 裡的 ora2doris、oradq、cdc-console，以及 pitr-console 的 CSS，都是 **POC**：參考它們驗證過的做法，但**不直接搬程式碼**。新專案用 Cargo workspace 重新設計，先定介面，再把驗證過的邏輯搬進對應的 crate（見 [roadmap.md](docs/roadmap.md)）。

## 現有 crate map

以下每列對應目前 `crates/` 中的一個 crate；有程式碼不代表全部上線驗收已完成。

| Crate | 職責 |
|---|---|
| `dse-core` | 共用 traits、Arrow batch、序號、排程邏輯、metadata 名稱映射與 conformance suites |
| `dse-engine` | generic TableSchema、composite UK、CDC/批次/DataInit/Replay 狀態機、write gate 與模擬測試 |
| `dse-source-oracle` | OCI source、字典解析、型別映射、切塊規劃、CDC 讀取與 Oracle purge guard |
| `dse-sink-doris` | Stream Load、encoder、DDL、LogSink/RawWriter/RawApplier、swap 與 metadata rename |
| `dse-coord-local` | 單機記憶體協調、可注入時鐘與測試後端 |
| `dse-coord-pg` | PostgreSQL lease、work queue、trigger dedup、並行限制、設定與 worker registry |
| `dse-coord-k8s` | Kubernetes Lease 選主、leader 協調服務與內部 RPC |
| `dse-state-pg` | PostgreSQL fenced checkpoint 與交易式 batch 寫入 |
| `dse-state-doris` | Doris checkpoint 與單一 leader 寫入的 ConfigStore |
| `dse-state-s3` | OpenDAL append-only checkpoint、讀取時 fencing 與物件 GC |
| `dse-jobs` | server、CLI、worker 共用的版本化 JobSpec 與工作合約 |
| `dse-worker` | worker process、heartbeat、排程、JobExecutor、DQ/Purge 執行與 probes |
| `dse-dq` | 來源/raw、CDC/log 的筆數與 fingerprint 比較、差異明細與 lag 分類 |
| `dse-reconcile` | Oracle CDC 與 Doris log 的分桶缺口偵測、checksum 與修復規劃 |
| `dse-purge-doris` | Doris purge 執行與 swap 備份表保留期限管理 |
| `dse-ops` | SecretProvider、Webhook/SMTP 通知、重試、去重、告警目錄與 Prometheus 告警清單 |
| `dse-server` | axum/askama 主控台、API、登入、RBAC、稽核、雙人覆核與 metrics |
| `dse-cli` | 設定與工作操作的命令列入口 |
| `dse-bench` | 來源讀取與多表/CDC probe benchmark 工具 |
| `dse-pipeline` | 真 Oracle 與 Doris 的 adapter、table bootstrap、各工作（CDC、DataInit、SwitchSource、Replay、Reconcile、rename）的 runner |
| `dse-systest` | 用真 binary（server、worker、CLI）跑的操作流程系統測試與規模測試 |

## 開發與驗證

從 repository 根目錄執行：

```sh
./scripts/check.sh
./scripts/it.sh
./scripts/helm-check.sh
```

- `check.sh`：依序跑 `cargo fmt --check`、workspace/all-targets/all-features clippy（`-D warnings`）與 all-features tests；未提供外部服務環境時，部分 IT 可略過，因此不能取代 `it.sh`。
- `it.sh`：讀取 `dev/.env`、檢查既有服務、設定 `DSE_IT_REQUIRED=1`，在 host 跑 PG、S3、Doris 與一般 worker suites；Oracle-dependent suites 經 `dev/it/run-oracle-it.sh` 在 Linux container 執行，最後印出 suite exit-code 表，失敗回傳非零。包含 `dse-source-oracle`、`dse-dq`、`dse-reconcile`、worker 的 DQ/Purge E2E，以及存在時的 `dse-pipeline`。
- `helm-check.sh`：需要現有 Helm CLI，對 `deploy/helm/dse` 跑 lint、template 與 manifest 檢查，涵蓋 PG、K8s/MinIO、KEDA；不連線叢集、不部署。

`check.sh` 與 `it.sh` 在未設定 `CARGO_HOME` 且 `.cargo-home` 存在時，使用 gitignored 的 repo-local Cargo home，避免和其他專案競爭 registry lock。手動執行 Cargo 時可使用：

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p dse-core
```

macOS host 不安裝 Oracle Instant Client；Oracle 測試在 dse 自己的 Linux image `dse-oracle-it:dev`（`dev/it/Dockerfile`，Rust 1.95 + Instant Client 23，先用 `dev/it/build-image.sh` 建一次）裡跑，並加入指定的 Docker network。缺少 image/network 時不自動下載或建立，required 模式會回報失敗。服務憑證只從環境或 `dev/.env` 載入，不寫進版控；Doris 可用 `DSE_DORIS_*` 覆寫，僅在明確設定 `DSE_DORIS_ENV_FILE` 時載入額外檔案。開發 S3 endpoint 是 SeaweedFS；正式部署仍以公司 MinIO 為目標。

目前 workspace 的 K8s rustls provider 測試修正仍在進行，新的整合 runner 尚待修正後完整重跑；本頁不宣稱所有檢查已綠燈。
