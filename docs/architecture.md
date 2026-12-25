# 分散式架構

> 2026-12-18 依 [open-questions.md](open-questions.md) 的十次討論整理。同步邏輯見 [design.md](design.md)。

## 1. 這個工作的性質

| | Flink / Arroyo | data-sync-engine |
|---|---|---|
| 工作單位 | 一條 dataflow，算子之間一直傳資料 | **幾百到幾千張表，各自獨立** |
| shuffle | 一直在傳 | **不需要**（第 9 節） |
| 狀態 | 很大（視窗、join），checkpoint 到 S3 | **很小**：每張表幾 KB（水位、缺號、split 進度） |
| 正確性靠什麼 | checkpoint barrier + 2PC sink | log 至少一次 + raw 依 key 與 `__seq` 冪等套用 + 原子換表 |
| 延遲目標 | 毫秒到秒 | 平常 30 秒內，最多 1 分鐘 |

所以需要的不是 dataflow 執行引擎，而是**可靠的分散式工作排程 + 可以平行的資料搬運**。

## 2. 全貌

```
       ┌── K8s Deployment：dse-server（主控台、API、/metrics）──┐
       └──┬────────────────────────────────────────────────────┘
          │
          │  ┌── K8s Deployment：dse-worker（N 個 pod）────────────────────────┐
          │  │   Enumerator（持有幾張表的規劃權）                               │
          │  │   Reader（領 split 搬資料）、Scheduler 迴圈、/metrics、內部 API  │
          │  │   其中一個 pod 是 leader：PG 模式只負責重新平衡；k8s/s3 模式負責協調│
          │  └───────┬───────────────────────────────┬─────────────────────────┘
          ▼          ▼ 協調（LeaseStore、WorkQueue、  │ 資料
                       TriggerDedup、StateStore）     ▼
     PG（預設）／ K8s Lease + 記憶體        Oracle MFGA/MFGB/MES ──▶ Doris log / raw / raw_v
     StateStore：PG ／ Doris ／ MinIO
```

- 拆成 `dse-server`（主控台與 API）與 `dse-worker`（資料搬運、排程與協調）兩種 Deployment，各自可以任意加減副本。
- 資料只走「Oracle → 某個 worker pod 的 Reader → Doris」，pod 之間不傳資料。

## 3. Enumerator / Reader（所有工作共用的模型）

這是 Flink 新版 Source（FLIP-27）的 SplitEnumerator / SourceReader 模型，也是 GooseDB 的 morsel 概念。

| 角色 | 每個工作幾個 | 做什麼 | 放在哪 |
|---|---|---|---|
| Enumerator | 1 | 切出 split、持有狀態（水位、缺號、哪些 split 完成） | 一個「黏著工作」，透過 `LeaseStore` 由某個 pod 持有，可以換手 |
| Reader | 0..N | 領 split → 讀 → 轉換 → 寫入 → 回報 | 任何 pod，透過 `WorkQueue` 領 |

| 工作 | split 是什麼 |
|---|---|
| CdcStream | 每一輪新出現的號碼區間 + 缺號清單（量小由 enumerator 自己讀） |
| BatchIncr | 水位區間；量大時再依 ROWID / index 細切 |
| Full / DataInit | ROWID 或 index 區間 |
| Replay / Reconcile | 號碼區間或批次區間 |

- 和**叢集角色**（leader / worker）是不同層級：Enumerator / Reader 是「工作內」的角色，leader 是「pod 間」的角色。
- Enumerator **不放在 leader 上**，分散在各 pod，避免 leader 成為負擔或單點。
- 狀態只有 enumerator 一個人寫，所以不需要分散式鎖；平行的 reader 不會互相影響，因為 log 只新增、raw 靠 `__seq`。

## 4. 通用介面（plugin）

目標：之後可以加更多來源、目的地、協調方式、狀態儲存和 transform。第一版用 Rust trait + 編譯時註冊（Cargo feature），動態載入（WASM）等真的需要再做。

### 4.1 資料路徑

```
Source ──RecordBatch──▶ Transform × n ──RecordBatch──▶ Encoder ──bytes──▶ Sink
```

| 介面 | 職責 | 第一版實作 |
|---|---|---|
| `Source` | 產生 Arrow `RecordBatch`；宣告能力：可切塊、CDC 串流、增量、`Retention` | Oracle 來源表、Oracle CDC 表 |
| `Transform` | `RecordBatch → RecordBatch`，線性串接 | 內建：改名、轉型、遮罩、過濾、計算欄位（Q47）；之後可加 DataFusion SQL 表達式、WASM |
| `Encoder` | Sink 的傳輸格式（屬於 Sink，CSV 不是 transform） | CSV、CSV + zstd、JSON |
| `Sink` | 寫入；宣告能力：2PC、group commit、原子換表、sequence column、`apply_log_to_raw`、`Retention` | Doris |

- **快速路徑：** 沒有設定 transform，而且 Source 和 Sink 都支援時，直接走「OCI → CSV」，不轉 Arrow（ora2doris 第 4 項實測：多一層轉換就吃掉效能）。
- `apply_log_to_raw` 是 Sink 的能力，在 Doris 內部用 SQL 做；換成沒有這個能力的 Sink 時，退回由引擎處理。
- **背壓：** fetch → encode → sink 之間用「位元組額度」控制（credit-based），不是用筆數，避免記憶體爆掉。

### 4.2 協調與狀態

先定義**語意**，PG 只是其中一種實作：

| 介面 | 語意 |
|---|---|
| `LeaderElection` | 選出一個 leader，附 fencing token |
| `LeaseStore` | 以 key 為單位的租約（例如「表 X 的 enumerator」）：取得、續約、到期，附 fencing token |
| `WorkQueue` | 放入 split；`lease(worker, n, ttl)`；`renew`；`complete` / `fail`。同一個 split 同時只有一個持有者，到期後可被別人領 |
| `TriggerDedup` | 同一個排程的同一個觸發時間只產生一次工作 |
| `ConcurrencyLimiter` | 每個 Oracle 來源、每個 Doris 叢集的全域並行上限 |
| `StateStore` | checkpoint 的讀寫；寫入帶 fencing token，舊的持有者寫不進去；支援增量快照（只寫有變動的表） |

另外有 `ConfigStore`（主控台的設定、帳號、稽核，見第 6.1 節）。

其他介面：`DqCheck`、`SecretProvider`（環境變數、檔案、K8s Secret）、`Notifier`（Webhook、SMTP）。排程沒有獨立的 `Scheduler` trait，直接由 worker 內的 `crates/dse-worker/src/scheduler.rs` 實作。

**每個介面都有一套一致性測試（conformance test）**，所有實作都要通過，例如「同時只有一個 leader」「過期就交出」「舊 token 寫不進去」。

## 5. 協調的兩種實作（第一版都做）

| 面向 | 共用資料庫型（PG，**預設**） | leader 記憶體型（K8s Lease） |
|---|---|---|
| 狀態放哪 | PG，每個動作都是一筆交易，隨時持久化 | leader 記憶體，每 N 秒（預設 5）存一份完整快照到 meta store（使用 metaStore 後端的 checkpoint 介面），見 5.3 |
| pod 關係 | 對等，各自找 PG（`FOR UPDATE SKIP LOCKED`） | 主從，worker 透過內部 API 向 leader 領工作 |
| leader 做什麼 | 只負責重新平衡（掛掉時系統照常運作） | 佇列、lease、排程都在 leader |
| leader 掛掉 | 不影響 | 選出新 leader 前（約 10～15 秒）協調停擺；新 leader 讀快照，再等一段寬限期（預設：工作 lease TTL + 5 秒）讓 worker 回報手上的工作，期間不分派新工作，然後對照 ConfigStore 補齊 cdc_stream，才恢復分派。已經在跑的照跑 |
| 外部依賴掛掉 | PG 掛掉 = 協調停擺 → PG 要做 HA（例如 Patroni） | K8s API 掛掉 = 選不了主 |
| 腦裂 | 不存在（鎖由資料庫保證） | 要處理：所有寫入帶 fencing token，到期判斷預留時鐘誤差 |
| 實作難度 | 低 | 高 |
| 額外組件 | PG | 只要 K8s + 放快照的地方 |

- 先做 PG 型（Q40、Q45），再做 leader 型；兩者用同一套一致性測試，證明介面沒有綁死 PG。
- 單機開發：`LeaderElection` 用單機實作（不選主）。

### 5.1 K8s Lease 是什麼

K8s 內建的 `coordination.k8s.io/v1 Lease` 物件，記著持有者、期限、上次續約時間。各 pod 用 `resourceVersion` 做 compare-and-swap 搶著更新，只有一個會成功；持有者每幾秒續約，過期後別人可以接手。底層是 K8s 的 etcd（Raft），等於借用現成的共識機制。Rust 用 kube-rs 實作。

### 5.2 為什麼不自己跑 Raft、不用 RocksDB

- Raft：等於自己做一個資料庫（StatefulSet、PV、至少 3 台、成員變更）。為了幾 KB 的狀態不值得，K8s 已經有 etcd。
- RocksDB：適合大狀態；我們每張表只有幾 KB，而且用本機磁碟就要 PV，pod 就不再是無狀態。

### 5.3 換 leader 不掉工作（K8s 與 S3 協調模式）

實作在 `dse-coord-k8s` 的 `takeover.rs`、`leader_state.rs`，worker 在開始選主前挑選 metaStore 後端。

1. **快照**。工作入列、完成、失敗和新的排程觸發都先寫入 metaStore，成功後才回覆。leader 也每 N 秒（`DSE_K8S_SNAPSHOT_INTERVAL_SECS`，預設 5）和正常卸任時刷新快照，保留存活中的 lease 和併發槽。快照寫入同一個 `.dse-meta-leader-snapshot`，使用任期作為 fencing token，不增加設定版本。寫入失敗或中途取消時，當前 leader 停止提供協調服務，避免遲到的寫入覆蓋後續已確認的狀態。
2. **接手**。新 leader 成功讀取並寫入本任期的快照後才接受佇列操作。若讀取失敗，繼續重試且不派工。寬限期內仍接受入列，但不分派（預設為工作 lease TTL + 5 秒）。worker 可透過 `/internal/v1/work/resubmit` 回報舊的未完成項目和 token。較大的 token 或新任期發出的 lease 優先，已完成的工作不會因回報而重開。
3. **對帳**。寬限期過後，若讀到前任的快照，就對照 ConfigStore。每張有未暫停的 `cdc_stream` 排程的 CDC 表都要剛好一個未完成的 cdc_stream 項目，缺的補上（id 依排程名與任期決定，重跑不會重複）。暫停的表仍需要 worker 持有租約並等待恢復。全新叢集沒有東西要接，不對帳。
4. **一表一流**：設定了對帳後，leader 拒絕替已有未完成 cdc_stream 的表再入列第二個（回 `Conflict`，排程器視為已入列）。回報的項目若和另一個沒人持有的同表項目衝突，回報的勝出，另一個標成完成；若另一個有人持有，回報的被拒。
5. **worker 端**：續約失敗若是暫時性的（例如換 leader 中途沒有 leader 可以轉送），worker 保留項目並繼續重試；只有被 fencing 擋下（`StaleToken`/`NotFound`）才算失去 lease，這時會請該表的 CDC 在下一個安全點收尾，避免和接手的 worker 同時跑。

佇列快照保留最近 24 小時的 cron 觸發和已完成工作，未完成工作不受此期限影響。持久化的截止時間只前進，即使換 leader 或時鐘倒退，過期的 cron 工作也不能再入列，觸發也不能再被取得。排程回看上限為 23 小時，預設 1 小時。手動和核准工作沒有可用來拒絕重送的 cron 時間，快照移除它們時會把已完成的 ID 單獨封存於 metaStore，因此重送仍會被拒絕。快照讀取卡住時告警 `DseLeaderSnapshotLoading`，處理方式見 [runbook 3.1](runbook.md#31-prometheus-告警helm-monitoringprometheusrule)。

## 6. StateStore 的三種實作（第一版都做）

| 實作 | 存放方式 | fencing |
|---|---|---|
| PG（**預設**） | 一張表一列 | `WHERE (token, write_seq) <= (EXCLUDED.token, EXCLUDED.write_seq)`（同一個持有者的遲到寫入也會被 `write_seq` 擋掉） |
| Doris | UNIQUE KEY 表，一張表一列 | 把 `write_seq`（LARGEINT：高 64 位為 `token`、低 63 位為單調寫入序號）當 `sequence_col`，大的才生效 |
| S3（公司用 MinIO，Q53） | **只新增、不覆蓋**：每次存成新物件 `checkpoints/{表}/{token:020}-{序號:020}.json`；讀取時取 (token, 序號) 最大的那個；定期清舊物件 | 讀取時決定：舊持有者 token 小，寫了也不會被讀到；不需要條件寫入 |

- 正確性不靠 checkpoint，靠 log 至少一次 + raw 冪等套用。checkpoint 只是讓重啟時少重播一點，落後也不會錯。
- S3 實作的前提：列出物件的結果要即時一致（AWS S3、MinIO 都是）。
- S3 實作用 **OpenDAL**（重試、逾時、指標 layer 現成；測試用 `memory` / `fs` 後端），參考 slatedb 的 `slatedb-txn-obj`。

### 6.1 主控台的設定放在哪（ConfigStore）

設定、帳號、稽核這類資料**一定要持久化**，跟 checkpoint 的性質不同，所以另外定義 `ConfigStore` 介面。**兩種模式都不會只放在記憶體。**

| 資料 | 寫入頻率 | PG 模式 | leader 記憶體模式 |
|---|---|---|---|
| 設定：來源、同步表（綁定、模式、凍結的中繼資料命名 `meta_columns` 與版次、cfg）、全域中繼資料命名組態、排程 | 低（人在主控台或 CLI 改） | PG | Doris 的 `dse_meta` database |
| 帳號、角色、雙人覆核紀錄、中繼資料命名修訂歷史（`dse_meta_column_revision`，只新增） | 低 | PG | `dse_meta` |
| 稽核紀錄（只能新增） | 低 | PG | `dse_meta`（DUPLICATE KEY 表，只新增） |
| 工作歷史 `job_run`、DQ 結果 `dq_result` | 中 | PG | `dse_meta` |
| checkpoint | 高 | StateStore（預設 PG，可選 Doris / MinIO） | StateStore（Doris 或 MinIO） |
| 租約、split 佇列、排程觸發紀錄 | 高 | PG | **leader 記憶體** + 定期快照到 meta store（5.3） |
| 密碼 | — | 都不存，用 K8s Secret（`SecretProvider`） | 同左 |
| 指標 | — | 各 pod 的 `/metrics`，由 Prometheus 收 | 同左 |

**兩種模式下，主控台改設定的流程：**

- **PG 模式：** 任何 pod 的主控台直接寫 PG。用 `version` 欄位做樂觀鎖：兩個人同時改同一張表的設定，後送出的會收到「已被別人修改」。其他 pod 每 2～5 秒輪詢 `config_version`，變了就重新載入（`ConfigStore.watch()`；第一版不用 `LISTEN / NOTIFY`，之後可以在 PG 實作裡加上去加速）。
- **leader 記憶體模式：** Doris 沒有 row lock，不能讓每個 pod 各自寫。所以任何 pod 收到主控台的修改，都轉給 **leader**（內部 API）。leader 是唯一的寫入者：檢查 `version` → 寫進 `dse_meta` → 更新自己記憶體裡的設定 → 遞增 `config_version`，其他 pod 輪詢到就重新載入。leader 換手時，新的 leader 從 `dse_meta` 讀回全部設定。
- **協調模式與存放處各自選擇（2026-12-19 決策）：** 協調（`pg` | `k8s` | `s3` | `local`）只負責選主、租約、工作佇列與並行名額；`metaStore`（設定、帳號、API token、雙人覆核、登入 session）、`auditStore`（稽核，只新增）、`stateStore`（checkpoint）各自從 `pg` | `doris` | `s3` | `sqlite` 選擇，`auditStore` 預設跟 `metaStore` 相同。`sqlite` 與 `local` 只用於單機。任何角色選 `pg` 都需要 PG URL，不需要 ConfigMap 或 CRD。

  | 協調 | meta 寫入者 | 多個 server replica |
  |---|---|---|
  | `k8s` | **leader**：config 走 leader 轉送的 `ConfigStore`，稽核、session、token、覆核也走同一條內部 RPC（`/internal/v1/console/op`，帶 term 防舊任期）；server 是只當 client 的節點 | 可以，任何 meta 後端都只有一個寫入者 |
  | `pg` + meta `pg` | 各 pod 直接寫，靠 row lock 與 `version` 樂觀鎖 | 可以 |
  | `pg` + meta `s3`（支援 `If-Match` / `If-None-Match`） | 各 pod 直接寫，靠條件寫入 | 可以 |
  | `pg` + meta `doris`，或不支援條件寫入的 `s3` | 沒有 leader，用 PG 當鎖：每筆寫入先取得 `ConcurrencyLimiter` 範圍 `meta:write` 的唯一名額（短 TTL 的 PG 租約），讀取、檢查、寫入後釋放；取不到就失敗，不會無鎖寫入（`dse_core::meta_lock`） | 可以 |
  | `s3` | 以 S3 條件寫入選主和續約，任期衍生 fencing token。沿用第 5.3 節的 leader 記憶體佇列、RPC、快照和接手。詳見 [S3 選主](deploy.md#44-s3-選主docker-或實體機) | 可以 |
  | `local` | 設定 `DSE_SQLITE_PATH` 時，同機的 server 與 worker 以 SQLite WAL 共用選主、租約、佇列、觸發去重、並行名額、worker 註冊與預設的三種儲存。每次寫入使用 `BEGIN IMMEDIATE` 交易。未設定路徑時預設為行程內記憶體 | 限單機各一個行程，僅限本機磁碟 |

  **已知限制：Doris 的寫入無法 fencing。** 不論 leader 的 Lease 還是 `meta:write` 的 PG 租約，都只決定「誰該寫」，Doris（與不支援條件寫入的 S3）不會拒絕過期持有者的寫入。一個寫入者若在檢查之後、寫入之前被凍結（GC 停頓、VM 暫停、網路分割）超過租約或鎖的 TTL，醒來時仍可能落下**一筆**遲到的寫入，而新的持有者已經在寫。兩種協調模式都有這個可能。讀取端依賴版本檢查：設定的每筆寫入帶 `version`，下一次寫入會因版本不符而衝突，`config_version` 遞增讓各 pod 重新載入；稽核的 id 可能因此重複一筆。PG（row lock）與支援條件寫入的 S3（`If-Match`）沒有這個問題，需要嚴格保證時請選它們。


- 兩種模式都提供 CLI（`dse config export / import` 與 `dse meta show / history / set-profile / rename`）匯出 / 匯入 YAML（包含全域 `meta_profile` 與各表凍結映射），方便備份、搬環境或做版本控管；既有表的 `meta_columns` 不可直接透過 `config import` 改寫，必須走 `dse meta rename` 的預覽與雙人覆核流程。

## 7. 排程

- 所有工作都可以設定：cron 表達式 + IANA 時區、立即執行、暫停 / 恢復。
- 排程設定（`cron`、`tz`、`misfire_policy`、`overlap_policy`）存在 **ConfigStore**（PG 實作存於 `dse_config` 的 `schedule:{name}`）；執行期間的 `next_fire_at`、`last_fire_at` 和觸發紀錄由 `TriggerDedup` 的實作管理（PG 實作見 schema.md 的 `dse_fire`）。StateStore 只放 checkpoint。
- **PG 實作：** 每個 pod 都跑排程迴圈（像 Airflow 2 的多 scheduler），每秒用 `FOR UPDATE SKIP LOCKED` 搶到期的排程，透過 `TriggerDedup`（唯一鍵 `(schedule_id, 預定時間)`）確保只觸發一次，沒有單點。
- **leader 型實作：** 只有 leader 排程；換手期間錯過的觸發照 misfire 規則補跑。
- 下一次時間用 `croner`（或 `cron`）+ `chrono-tz` 計算。
- **misfire（停機時錯過）：** 補跑一次（預設，Q46）／ 跳過。
- **overlap（上一次還沒跑完）：** 跳過（預設）／ 排隊 ／ 取消舊的。

> Airflow 多台 scheduler 也是靠 metadata DB 的 `SKIP LOCKED` 協調（所以只支援 PG、MySQL 8），它需要多台是因為要解析大量 DAG。我們的排程很輕，多台的目的只是高可用。

## 8. 工作種類

| 工作 | 觸發 | 說明 |
|---|---|---|
| CdcStream | 綁定為 CDC 就一直存在（黏著） | design 第 2 節 |
| Apply | CdcStream 內部 | log → raw，依批次條件（design 2.5） |
| BatchIncr | 排程 | design 第 6 節 |
| Full = 規劃 → FullChunk × N → FullFinalize | 排程 / 手動 | design 第 7 節 |
| DataInit | 手動（雙人覆核） | design 第 8 節 |
| SwitchSource | 手動（雙人覆核） | design 第 9 節 |
| Replay | 手動（雙人覆核） | design 第 10 節 |
| RenameMetaColumns | 手動（雙人覆核） | 驗證來源欄位撞名與 creation-only 限制後，於表獨佔寫入閘門下執行 Doris 中繼資料欄位更名、重建 `raw_v` 並寫入新版本修訂紀錄（schema 1.1 節） |
| Reconcile | 排程（需手動建立，建議每 1～5 分鐘，另可建每日全天排程） | design 2.3 |
| DQ | 排程 | design 13.1 |
| Purge | 排程 | design 第 11 節 |

所有工作都可以暫停 / 恢復（Q35）：暫停時 lease 不放、checkpoint 不前進。

### 8.1 故障處理

| 情況 | 結果 |
|---|---|
| Reader 掛掉 | split 的租約到期 → 別的 pod 領走重做；重複寫入 log 是允許的，raw 冪等 |
| Enumerator 的 pod 掛掉 | 表的租約到期（約 15 秒）→ 別的 pod 接手，從 StateStore 讀 checkpoint 繼續 |
| 殭屍 pod（租約過期但還在跑） | fencing token 過期 → 寫 checkpoint 被拒絕，自己停止 |
| leader 掛掉 | PG 型：不影響，只是暫停重新平衡；leader 型：見第 5 節 |
| 優雅停機（`SIGTERM`） | 停止領新工作，做完手上的批次再放掉租約 |

### 8.2 CDC 遇到 Doris 記憶體限額

收到 `MEM_LIMIT_EXCEEDED` 時，AIMD 先逐次把批次減半。到最小批次後預設再試 3 次，第一次退避 2 秒，之後每次加倍（預設 2、4、8 秒），每次最多等 30 秒。退避期間保留未寫入的批次，且不向來源讀取新資料。所有重試都失敗才暫停表，工作續租但不再讀取 CDC，checkpoint 停在已持久化的位置。若 worker 換手，尚未寫入的資料從來源 CDC 依 checkpoint 和 holes 重新讀取。

OOM 暫停的次數與下次恢復時間跟 `paused` 一起存於 `sync_table`。目前持有租約的 worker 在期限到了之後，先用版本檢查確認仍是 OOM 暫停，再從最小批次恢復。預設冷卻為 10、20、40 分鐘，第 4 次發 critical 告警並等待人工恢復。自動冷卻的告警依序為 info、warning、critical，後續維持 critical。告警包含次數與下次嘗試時間。任何成功的 CDC log 寫入會清除連續失敗次數。由操作員暫停的表沒有恢復期限，原本在冷卻中的表也可以用暫停操作取消自動恢復。

Worker 的 `doris_pipeline` 設定與環境變數：

| 設定 | 環境變數 | 預設 |
|---|---|---|
| `aimd_floor_retries` | `DSE_PIPELINE_AIMD_FLOOR_RETRIES` | 3 |
| `aimd_floor_backoff_secs` | `DSE_PIPELINE_AIMD_FLOOR_BACKOFF_SECS` | 2 |
| `oom_cooldown_secs` | `DSE_PIPELINE_OOM_COOLDOWN_SECS` | 600 |
| `oom_max_pauses` | `DSE_PIPELINE_OOM_MAX_PAUSES` | 4（達門檻的那次須手動恢復） |

## 9. 不需要 shuffle

shuffle（依 key 把資料重新分到各節點）是 join、聚合才需要的。我們每個 split 都是「來源一段 → 目的地」各自獨立：

- 依 key 去重：Doris 的 UNIQUE KEY + sequence column。
- 同一個 key 的先後：`__seq`。
- 分到各 tablet：Doris 內部處理。

之後量很大時，可以考慮「依 tablet 所在的 BE 直接送」（類似 GooseDB 直接 TCP shuffle 的概念），省掉 Doris 內部轉送，目前不需要。

## 10. 容量與擴展（第九次討論）

| 環節 | 300 張 | 3,000 張 | 上限大概 |
|---|---|---|---|
| 協調：leader 型 RPC | 180 次/秒 | 1,800 次/秒 | 幾萬張表 |
| 協調：PG 型交易 | 180 次/秒 | 1,800 次/秒 | 1～2 萬張表 |
| **Oracle 輪詢** | 60 次/秒 | 600 次/秒 | **真正的瓶頸** |
| **Doris 寫入次數** | 60 次/秒 | 600 次/秒 | **真正的瓶頸**（版本數、compaction、`-235`） |

- 降低 Oracle 和 Doris 負擔的手段：輪詢間隔依活躍度調整、變更偵測（選配）、批次合併、group commit `sync`（選配）。
- **設計目標：3,000 張表、平常 30 秒內**，並做壓力測試。
- 全域並行上限（`ConcurrencyLimiter`）：每個 Oracle 來源同時幾條連線、每個 Doris 叢集同時幾個寫入、同時進行 DataInit 的表數（預設 2）。
- 多台 BE 時，自動找 BE 並依負載分配寫入（ora2doris 第 1 項）。

## 11. K8s 部署

| 物件 | 內容 |
|---|---|
| `Deployment dse-server` / `dse-worker` | server 跑主控台與 API，worker 跑資料搬運與排程（副本 2～N，`terminationGracePeriodSeconds` 設長一點，讓手上的批次做完） |
| HPA / KEDA | 依「待處理 split 數」和「CDC 延遲」擴縮 |
| `PodDisruptionBudget` | 升級時至少留一個 pod |
| `Lease` | leader 型實作用 |
| PG | 公司現有的（HA） |
| MinIO | StateStore 選用 |
| Secret | Oracle、Doris、PG、MinIO 的帳密 |

## 12. 借鑑 GooseDB

| 借了什麼 | 用在哪 | 狀態 |
|---|---|---|
| GSS 動態工作租約、大塊細切 | split 分派 | ora2doris 第 2 項已實測 |
| fail-fast 取消、並行 2PC | Sink | 第 3 項已實測 |
| 自動找 BE、依負載路由、准入控制 | Sink、`ConcurrencyLimiter` | 第 1 項已實測 |
| morsel 執行 | Enumerator / Reader 模型 | 設計 |
| credit-based 背壓 | fetch → encode → sink | 設計 |
| 依目的地自動選壓縮 | Doris 遠端時開 CSV + zstd（第 4 項：寫入那段快 15%、傳輸量約 1/6） | 設計 |
| AQE（執行中調整） | 依實際速度調整 split 大小；批次大小 AIMD | 設計 |
| autoscaler API | 建議副本數、可安全縮掉的 pod | 設計 |

不借的：shuffle（不需要）、NVMe 多層快取（不重複讀同一份資料）、查詢最佳化器。

## 13. 為什麼不直接用 Flink 或 Arroyo

| | 問題 |
|---|---|
| Flink CDC | 要讀 redo log（LogMiner），DBA 不允許 |
| Flink + JDBC 輪詢 trigger 表 | 幾百張表不好管；換表、DataInit、Replay 這類批次動作不是串流模型擅長的；要另外維運 JVM 叢集 |
| Arroyo | 沒有 Oracle connector，也沒有換表、重建這類批次流程 |

借用的概念：Flink 的 SplitEnumerator / SourceReader、K8s HA 的 Lease；Arroyo 的 leader 管理與排程；Doris 的原子換表。
