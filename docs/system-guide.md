# 系統流程指南：每個功能用到哪些儲存

這份文件從主控台的功能出發，說明每個操作背後讀寫哪些持久儲存，以及儲存掛掉或 worker 換手時會發生什麼事。設計理由見 [architecture.md](architecture.md) 和 [design.md](design.md)，部署設定見 [deploy.md](deploy.md)。內容以 2026-12-23 的程式（`acaaa3a`）為準。

## 0. 先看全貌：三類儲存 + 資料本身

DSE 有三種「角色」需要持久儲存，每個角色可以各自選後端：

| 角色 | 存什麼 | 可選後端 | 設定 |
|---|---|---|---|
| **協調**（coordination） | 誰是 leader、租約、工作佇列、排程觸發紀錄、並行名額、worker 心跳 | `pg`、`k8s`（Lease）、`s3`、`local`（SQLite 或記憶體） | `DSE_COORD_MODE`（server 也相容舊名 `DSE_STORE_MODE`） |
| **metaStore**（ConfigStore + 主控台資料） | 設定、帳號、API token、雙人覆核、登入 session、中繼資料欄位修訂、各種「先記意圖再動手」的紀錄 | `pg`、`doris`、`s3`、`sqlite`、`local`（僅單機記憶體） | `DSE_META_STORE_MODE` |
| **auditStore** | 稽核紀錄（只新增） | 同 metaStore，預設跟 metaStore 相同 | `DSE_AUDIT_STORE_MODE` |
| **stateStore** | 每張表的 checkpoint | `pg`、`doris`、`s3`、`sqlite`、`local`（僅單機記憶體） | `DSE_STATE_STORE_MODE` |

另外兩種不是 metadata，但同樣是持久資料：

- **Doris 裡的資料表**：每張同步表有 `log`（CDC 變更紀錄）、`raw`（目前狀態）、`raw_v`（給使用者查的 view），DataInit 時還有 `X__shadow`。**正確性靠這裡**：變更先寫進 log，再冪等地套用到 raw。checkpoint 只是讓重啟時少重播一點。
- **密碼**：不存在任何 DSE 的儲存裡。設定只記「去哪拿」，由 `SecretProvider` 在執行時從環境變數（`env:`）、檔案（`file:`）或 K8s Secret 讀。

不需要持久化的（丟了安全，重啟後重新算）：AIMD 批次大小、重試退避、告警去重和退避、重平衡冷卻時間、記憶體裡的設定快取。

### 0.1 各協調模式的組合

| 協調 | 適合 | 協調狀態放哪 | 預設 metaStore | metaStore 寫入者 |
|---|---|---|---|---|
| `pg`（設了 `DSE_PG_URL` 時 server 預設） | 正式環境、有 PG | PG 的表，每個動作一筆交易 | `pg` | 各 pod 直接寫（PG 靠 row lock + `version`；Doris 或不支援條件寫入的 S3 先拿 PG 的 `meta:write` 鎖） |
| `k8s` | 不想多一個 PG | leader 記憶體，每次變動先寫快照到 metaStore 後端才回覆 | `doris` | 只有 leader，其他 pod 經內部 RPC 轉給 leader |
| `s3` | Docker 或實體機、沒有 K8s 和 PG | 同 k8s，選主改用 S3 條件寫入 | `s3` | 只有 leader |
| `local`（worker 預設；未設 `DSE_PG_URL` 時 server 預設） | 單機開發、小規模 | 同一個 SQLite 檔（WAL，設 `DSE_SQLITE_PATH`），server 和 worker 共用；未設路徑則純記憶體 | 有 `DSE_SQLITE_PATH` 時為 `sqlite`，否則 `local` | 單機，SQLite 交易 |

## 1. 協調層存了什麼

### 1.1 PG 模式（`dse-coord-pg`）

| 物件 | 內容 | 用在哪 |
|---|---|---|
| `dse_fence`（SEQUENCE） | 全域遞增的 fencing token 序號（`nextval('dse_fence')`） | 擋掉租約過期但還在跑的舊持有者 |
| `dse_lease` | key、持有者、token、到期時間。key 有 `leader`（選主）、`work:{id}`（工作）、`lease:{名稱}`（一般租約，例如表的 enumerator、表級維護鎖 `table:{名稱}:maintenance`、換表協調鎖 `table:{名稱}:write:swap`）、`slot:{長度}:{scope}:{序號}`（並行名額） | 所有「同一時間只能一個人做」的事 |
| `dse_work` | 工作項目（split 的 JSON、估計列數、`done`） | 工作佇列。做完的保留 `done=true`，同一個 id 再入列會回 `Conflict`，所以不會重跑 |
| `dse_fire` | `(排程名, 觸發時間)` | 排程去重：同一次觸發只認領一次 |
| `dse_scope` | 並行名額的範圍和上限 | 寫入閘門（`table:{名稱}:write`）、Doris/Oracle 並行上限（`doris:{叢集}` 等）、單寫者鎖（`meta:write`） |
| `dse_worker` | worker 註冊和心跳 | 主控台的叢集頁、重平衡 |

所有 pod 對等，用 `FOR UPDATE SKIP LOCKED` 搶工作。PG 交易設定 `idle_in_transaction_session_timeout = 5s`。PG 掛掉 = 協調停擺（已經在跑的 CDC 會在租約到期後停），所以正式環境 PG 要做 HA。

### 1.2 local 模式（`dse-store-sqlite`）

表和 PG 一樣（`dse_fence`、`dse_lease`、`dse_work`、`dse_fire`、`dse_scope`、`dse_worker`，其中 `dse_fence` 在 SQLite 是單列資料表），放在 `DSE_SQLITE_PATH` 指的檔案。每次寫入用 `BEGIN IMMEDIATE`。只能同一台機器，server 和 worker 共用同一個檔。沒設定路徑時全部在記憶體，重啟就沒了（只適合測試）。

### 1.3 k8s 模式（`dse-coord-k8s`）

| 東西 | 放在哪 | 內容 |
|---|---|---|
| 選主 | K8s `coordination.k8s.io/v1 Lease` 物件 | 持有者、到期、任期（term）。任期就是 fencing token |
| 工作佇列、租約、排程觸發、並行名額 | **leader 記憶體** | 和 PG 的那幾張表一樣的資料 |
| leader 快照與歸檔 | metaStore 後端的 `StateStore`（非 `ConfigStore`，避免寫快照時遞增 `config_version`），表名 key 為 `.dse-meta-leader-snapshot`、過期手動/覆核工作歸檔為 `.dse-meta-finished-work-{id}`（舊版依序回退讀舊 `stateStore` 的 `.dse-leader-snapshot`、再回退讀 `ConfigStore` 的 `coord:leader_snapshot`） | 上面那些記憶體狀態，加上 leader 任期 |

流程：

1. worker 透過內部 API（帶 `x-dse-leader-term` header 與 bearer secret）向 leader 入列、領工作、續約、回報完成。
2. **入列、完成、失敗、回報舊工作（resubmit）、新的排程觸發**：leader 先寫快照到 metaStore 後端，成功才回覆。寫失敗或被取消就直接下台，避免晚到的舊快照蓋掉之後已確認的狀態（2026-12-20，`8d32d2a`）。
3. 另外每 `DSE_K8S_SNAPSHOT_INTERVAL_SECS`（預設 5 秒）和正常卸任時也寫一次，用來更新 lease 到期時間這類常變的資料。
4. **換 leader**：新 leader 讀快照 → 用自己的任期重寫一次（擋掉舊 leader）→ 寬限期（工作 lease TTL + 5 秒）只收入列不派工，等 worker 回報手上的工作 → 對照 metaStore 補齊每個已啟用 `cdc_stream` 排程的工作 → 開始派工。快照讀不到就一直不派工（寧可停也不出錯）。
5. 主控台的寫入也都轉給 leader：`ConfigStore` 寫入（設定、帳號等）走 `/internal/v1/config/put`，四張主控台表（稽核、session、token、覆核）走 `/internal/v1/console/op`，兩者都帶任期防止舊 leader 寫入。

### 1.4 s3 模式

選主改用 S3（或 MinIO）的條件寫入，其他跟 k8s 模式一樣（leader 記憶體 + 快照）。

| 物件 | 內容 |
|---|---|
| `leader.json` | 協議標記與狀態：`If-Match` CAS 模式下初始為 `null`，選主後寫入 `{seq, record}`（目前 leader、任期、到期時間）；只建立不覆蓋模式下固定為字串 `journal` |
| `terms/{序號:020}.json` | 只有在不支援 `If-Match` 的儲存上使用：每次續約或搶主都建立下一個序號，搶到同一個序號的人贏 |

- 啟動時用 20 個寫入者同時搶同一個物件，自我檢查儲存是否真的支援條件寫入。
- journal 模式保留最後 16 個序號，最舊的落後最新的 32 個以上就清掉。清理需要 LIST 結果即時一致（AWS S3、MinIO 都是）。
- 從還沒有清理功能的舊版升級時，要先把舊節點全部停掉。

## 2. metaStore 存了什麼

metaStore 是 key-value 加版本號（`version`）的樂觀鎖，加上四張主控台資料表（或前綴）。四種持久化後端的實體位置：

| 後端 | 位置 |
|---|---|
| PG | `dse_config`（key, value JSON, version）、`dse_config_version`（全域設定版本號）、`dse_meta_column_revision`（只新增 trigger），以及主控台表 `dse_audit`（只新增 trigger，同時擋下 `UPDATE`／`DELETE`／`TRUNCATE`）、`dse_approval`、`dse_session`、`dse_api_token` |
| Doris | `dse_meta` database 的 `dse_config`、`dse_config_meta`、`dse_blob_chunk`，以及 `dse_audit`、`dse_approval`、`dse_session`、`dse_api_token`。其中 6 張點查詢 MOW 表（`dse_checkpoint`、`dse_config`、`dse_config_meta`、`dse_approval`、`dse_session`、`dse_api_token`）建表時啟用 `"store_row_column" = "true"`，搭配 prepared `exec_first` 走 Doris FE `SHORT-CIRCUIT` 路徑（既有舊表於啟動時透過 `SHOW CREATE TABLE` 冪等檢查並 `ALTER TABLE ... SET ("store_row_column" = "true")` 升級） |
| S3 | `DSE_S3_META_PREFIX`（預設 `dse-meta/`）下：`config/e/<key>.json`、`config/version.json`，以及主控台前綴 `approvals/`、`audit/`、`sessions/`、`tokens/` |
| SQLite | `dse_config`、`dse_config_version`、`dse_audit`（只新增 trigger）、`dse_approval`、`dse_session`、`dse_api_token` |

### 2.1 ConfigStore key 一覽

| key | 內容 | 誰寫 | 誰讀 |
|---|---|---|---|
| `index:sources`、`index:sync_tables`、`index:schedules`、`index:notification_channels` | 各類設定的名稱索引清單 | 主控台新增設定時 | 主控台列表、worker |
| `source:{名稱}` | 來源（Oracle/Doris 連線參照、時區、類型） | 主控台「來源」頁、API、config import | worker 建立來源連線 |
| `sync_table:{名稱}` | 同步表：綁定的來源、模式（`cdc` / `batch_incr` / `batch_full`）、凍結的中繼資料欄位命名、暫停旗標與 `oom_pause`（次數與自動恢復時間） | 主控台「同步表」頁、API、OOM 暫停與自動恢復、改名流程 | 持有該表的 worker（輪詢暫停旗標與設定）、主控台 |
| `table_bootstrap:{名稱}` | 新表或手動 bootstrap 的 Doris 初始化與漂移檢查結果 | 主控台建表、`POST /api/v1/tables/{name}/bootstrap` | 主控台「同步表」頁、API |
| `schedule:{名稱}` | 排程：cron、時區、misfire 和 overlap 規則、暫停 | 主控台「排程」頁、API | 每個 worker 的排程迴圈、`CdcTableReconciler` |
| `schedule-progress:{名稱}` | 排程評估到哪裡、對應的排程版本。一般 CAS 項目，但寫入**不遞增**全域 `config_version`（`PROGRESS_KEY_PREFIX`），所以每次觸發的進度寫入不會讓各 worker 重載設定快取；key 與舊版相同，無需遷移 | 排程迴圈 | 排程迴圈（重啟後接續） |
| `notify_channel:{名稱}` | 通知管道（Email、Teams、Webhook）設定 | 主控台「通知」頁、API | Notifier |
| `meta_columns:global_profile` | 全域中繼資料欄位命名 | 主控台「中繼資料」頁、API | 新建的表 |
| `meta:column_revisions:{表}`、`meta_columns:revisions:{表}` | 每張表中繼資料欄位改名的歷史（只新增）。PG 另存於 `dse_meta_column_revision` 表；Doris/S3/SQLite 存在 `meta:column_revisions:{表}`；worker 執行改名時也會寫 `meta_columns:revisions:{表}` | 建表、改名流程 | 主控台、worker |
| `auth:users_index`、`auth:user:{帳號}` | 帳號清單、帳號密碼雜湊、角色、啟用狀態 | 主控台「使用者」頁、API、bootstrap admin | 登入、授權 |
| `auth:oidc_identity:{...}` | OIDC 身分對應到的帳號 | OIDC 登入 | 登入 |
| `approval:{id}` | 核准或緊急執行時的 `ApprovalRecord`（含工作參數的 SHA-256 摘要），在工作入列前寫入 | 主控台核准／緊急執行 | worker 執行前 fail-closed 驗證，防偽造入列 |
| `dse-pipeline:table:{表}` | 表的跨行程控制紀錄：各 epoch 起始序號、舊串流涵蓋點、中繼資料欄位名稱、排隊中的 `ControlOp` 指令（SwitchSource、rewind、重讀序號、改名；保留最近 32 筆完成紀錄） | pipeline runner、串流持有者 | 串流持有者（輪詢指令）、Reconcile、SwitchSource、Purge |
| `purge_guard:{表}` | 各層（`log`、`raw`）與各 epoch 已清理的時間／序號下界（單調遞增） | Purge（在實際刪資料前先寫） | Replay／Reconcile 保護檢查、主控台預覽 |
| `backup-drop:{job_id}:{表}:{archive}`、`backup-drop-pending:{表}` | 「準備刪除哪個備份表」的意圖和待處理索引 | DataInit 備份輪替 | 下一次輪替（中斷時接著做） |
| `coord:leader_snapshot`（舊版相容） | 舊版 k8s/s3 leader 快照 key（現行版改存於 metaStore 後端的 `StateStore`，見 1.3） | 舊版 leader | 新 leader 回退讀取 |

### 2.2 主控台資料（不在 key-value 裡，各自一張表或一個前綴）

| 資料 | 內容 | 特性 |
|---|---|---|
| 稽核 `dse_audit`（auditStore） | 誰、何時、做了什麼 | 只新增 |
| 雙人覆核 `dse_approval` | 申請、預覽結果、核准或拒絕、緊急通道 | 危險操作都要走這裡，預設 7 天逾期（`DSE_APPROVAL_TTL_DAYS`） |
| 登入 session `dse_session` | session token 雜湊、帳號、CSRF token、到期 | 登出直接刪除，背景定期清理過期（預設每 600 秒） |
| API token `dse_api_token` | token 的雜湊、擁有者、角色、到期、`last_used_at`、撤銷 | 明文 `dse_tok_...` 只在建立當下顯示一次；預設 90 天、上限 365 天（`DSE_TOKEN_MAX_TTL_DAYS`） |

### 2.3 設定變更怎麼傳到每個 pod

1. 主控台寫入時帶 `version`，版本不符就回「已被別人修改」。
2. 寫成功後遞增全域設定版本號（`config_version`）。
3. worker 各迴圈定期讀一次 `config_version`（例如排程迴圈預設每秒、enumerator 輪詢預設 `poll_interval_ms = 200ms`，控制紀錄亦有版本快取），版本變了才重新載入設定。
4. k8s 和 s3 模式下，第 1、2 步由 leader 做（`/internal/v1/config/put`），其他 pod 只是轉送。

## 3. stateStore 存了什麼（checkpoint）

每張同步表一筆 `TableCheckpointState`：

| 欄位 | 意思 |
|---|---|
| `source_name`、`epoch` | 目前讀哪個來源、第幾代。SwitchSource 時 epoch 加 1 |
| `hw` | 高水位：讀到的最大序號（`__seq` 是 LARGEINT） |
| `holes` | 序號缺口，每個附第一次看到的時間。缺口**永遠不丟**，逾時只標成可疑 |
| `last_batch_id` | 寫進 log 的最後一批 |
| `applied_batch_id` | 套用到 raw 的最後一批 |
| `coverage_ms`、`incr_watermark_ms` | 來源涵蓋時間（CDC）與批次增量水位 |
| `rewind_apply_barrier` | 倒退重播的界線 |
| `switch_hole`、`switch_hole_audit` | SwitchSource 的缺口範圍、截止時間，以及最近 16 筆關閉紀錄 |

| 後端 | 存法 | fencing（擋舊持有者與遲到寫入） |
|---|---|---|
| PG | `dse_checkpoint`，一張表一列；5ms 收集視窗批次寫入，交易閒置逾時 5 秒 | `WHERE (token, write_seq) <= (EXCLUDED.token, EXCLUDED.write_seq)`（同一個持有者的遲到寫入也會被 `write_seq` 擋掉） |
| Doris | `dse_meta.dse_checkpoint` UNIQUE KEY MOW 表（啟用 `"store_row_column" = "true"` 供點查詢走 `SHORT-CIRCUIT`），一張表一列；寫入以 200 ms 視窗批次合併（每條 `<= 64` 列、`<= 256 KiB`） | `write_seq`（LARGEINT：高 64 位為 `token`、低 63 位為單調寫入序號）當 `sequence_col`，大的才生效（舊版以 `token` 為 `sequence_col` 的表仍相容並記警告） |
| S3 | 只新增：`checkpoints/{表}/{token:020}-{序號:020}.json`，讀最大的那個；每次寫入時順手清舊的，預設保留 10 份 | 讀取時決定，舊 token 寫了也讀不到 |
| SQLite | `dse_checkpoint` | 交易內比對 `(token, write_seq)` |

checkpoint 多筆一起寫（批次寫入），落後不會錯，只是重啟時多重播一點。

## 4. 主控台功能 → 背後的儲存

以下每個功能都列出：做了什麼、讀寫哪些儲存、出事時會怎樣。

### 4.1 登入、登出、語言

| 動作 | 路徑 | 儲存 |
|---|---|---|
| 帳號密碼登入 | `GET/POST /login` | 讀 `auth:user:{帳號}`，寫 `dse_session`，寫稽核 |
| OIDC 登入 | `/auth/oidc/login`、`/auth/oidc/callback` | 讀寫 `auth:oidc_identity:*`、`dse_session`、稽核 |
| 登出 | `POST /logout` | 刪除 `dse_session` 紀錄，寫稽核 |
| 切換語言 | `/lang/{lang}` | 只寫 cookie，不碰儲存 |

API 呼叫用 `Authorization: Bearer dse_tok_...`，每次比對 `dse_api_token` 並更新 `last_used_at`（在 k8s/s3 模式下該更新經 leader 寫入）。`dse-cli` 預設停用 HTTP redirect（`redirect(Policy::none())`），避免 bearer token 隨轉址外洩；API 500 `Backend` 錯誤回應會遮罩 URL 帳密與 `password`/`secret`/`token`/`api_key` 值（完整訊息只寫入伺服器日誌）。

### 4.2 總覽、叢集、工作

| 頁面 | 路徑 | 讀什麼 |
|---|---|---|
| 總覽 | `/` | 設定（metaStore）、worker 心跳、工作佇列 |
| 叢集 | `/cluster`、`/api/v1/cluster` | 協調層的 `dse_worker`（或 leader 記憶體）、誰是 leader |
| 工作 | `/jobs`、`/api/v1/jobs`、`POST /api/v1/jobs/{id}/rerun` | 協調層的工作佇列（待做、執行中、完成）以及各自租約：`/jobs` 顯示最近 200 筆；`/api/v1/jobs` 預設回傳 500 筆（上限 5000，含租約清單）；失敗的工作可經 `POST /api/v1/jobs/{id}/rerun` 重新排入執行 |

這些頁面只讀不寫。k8s 和 s3 模式下，資料來自 leader（經內部 API）。

### 4.3 來源（`/sources`）

- 新增／編輯：`POST /sources`、`POST /sources/{name}/edit`、`GET/POST /api/v1/sources`、`GET /api/v1/sources/{name}` → 寫 `source:{名稱}`（帶 version）、新增時更新 `index:sources`、遞增設定版本號、寫稽核。
- 密碼不在這裡：設定只存 secret 參照，worker 連線時由 `SecretProvider` 讀。
- worker 在下一次輪詢到設定版本號時重新載入，之後新建的來源連線用新設定。

### 4.4 同步表（`/tables`）

| 動作 | 儲存 |
|---|---|
| 新增：`POST /tables`、`POST /api/v1/tables` | 寫 `sync_table:{名稱}`、`index:sync_tables`、初始第 1 版中繼資料欄位修訂紀錄（`dse_meta_column_revision` 或 `meta:column_revisions:{名稱}`）；若 server 有設定 bootstrapper 則同步寫 `table_bootstrap:{名稱}`；遞增版本號、寫稽核 |
| 編輯：`POST /tables/{name}/edit` | 更新 `sync_table:{名稱}`（帶 version）、遞增版本號、寫稽核 |
| 初始化檢查：`POST /api/v1/tables/{name}/bootstrap` | 執行 Doris 建表／漂移檢查，寫 `table_bootstrap:{名稱}`、寫稽核 |
| 暫停：`POST /tables/{name}/pause` | 用 CAS 把暫停旗標寫進 `sync_table:{名稱}`（並清掉自動恢復時間），寫稽核。k8s/s3 模式轉給 leader |
| 恢復：`POST /tables/{name}/resume` | 清掉暫停旗標，寫稽核 |
| API 暫停／恢復：`POST /api/v1/tables/{name}/pause`、`/resume`（CLI：`dse tables pause|resume`） | 與主控台按鈕相同語意（operator 以上），稽核 `table.pause`／`table.resume` |
| 建 CDC 表時的預設對帳排程 | 建表（主控台、`POST /api/v1/tables`、`dse tables create`）時為 `cdc` 模式的表建立 `{表}_reconcile_5m` 與 `{表}_reconcile_daily`，並寫 `schedule.create` 稽核。時間由表名的穩定雜湊錯開：5 分鐘的那條在每 5 分鐘內的第 0～4 分鐘、第 0～59 秒觸發，每日的那條在 03:00～03:59 UTC 之間觸發。5 分鐘排程**沒有** `window_minutes`：只有沒給時間窗的對帳會建立並推進對帳浮水印（time 模式的 Oracle CDC purge 要等這個浮水印），並從浮水印往後接續。Doris log 的 `cdc_date` 範圍由資料位置決定、不看時鐘：以 Oracle 在起點序號與高水位序號的 `CREATED_AT`（各一次 `SERIAL_ID` 索引探測，`FETCH FIRST 1 ROWS ONLY`，只用 bind）前後各留 2 天；起點到高水位相隔超過 7 天時，本次只比到起點後 7 天為止，卡住的表每次只開有限個分區。**假設與後備**：日期範圍假設 `CREATED_AT` 大致隨 `SERIAL_ID` 遞增（誤差 2 天內；Oracle RAC 的 sequence 請用 `ORDER`）。起點與高水位兩次探測的時間不必依序（取較小與較大者），上界只在本次被 7 天上限截斷時才加。即使假設不成立也不會誤判：日期範圍內的比對若回報缺少 key，會只針對這些 key 用已登錄的 Doris key 查詢（不帶日期條件、分批、有界）再查一次整個 log，只有仍然找不到的 key 才送去補讀；沒有缺少時不多花任何查詢；再查最多 4 個 Doris 語句（每句最多 256 個序號範圍），超過的 key 不送去補讀、報告標為截斷、浮水印停在它們之前，並記 warn 日誌與指標 `dse_reconcile_recheck_capped_total{table}`；存檔前還有一道硬性檢查：浮水印不得超過任何仍缺少、未解決或未檢查的序號，否則不存檔（warn 加指標 `dse_reconcile_watermark_guard_trips_total{table}`）（有日期範圍的對帳在沒設 `max_keys` 時也最多取 10,000 個 key）；找到的會記 warn 日誌 `date-pruned reconcile reported keys missing that the log holds outside the date bounds`。每日排程是 `window_minutes=1440` 加 `clamp_to_retention`，保留期短於一天時從已清除的界線開始，不會每天失敗。已存在的排程不會被覆蓋（可重複執行）；API 加 `?default_reconcile=false`、CLI 加 `--no-default-reconcile`、主控台勾選「不建立預設對帳排程」可關閉。**舊版建立的 `{表}_reconcile_5m` 帶有 `window_minutes=5`，浮水印不會初始化：請編輯該排程移除 `params`。** |
| 查看：`GET /api/v1/tables`、`GET /api/v1/tables/{name}` | 讀設定、`table_bootstrap:{名稱}`、checkpoint（stateStore）、租約持有者 |

註：CDC 表的 `cdc_stream` 工作由對應的排程（`schedule:{名稱}`）或 k8s/s3 換主時的 `CdcTableReconciler` 負責入列，建表／編輯本身不會直接入列工作。每張表可選擇設定 `max_wait_ms`（200 ms～60 秒），控制 CDC 小批次寫進 Doris 的最長等待時間；解析優先順序為單表 `max_wait_ms` > worker 全域環境變數 `DSE_PIPELINE_MAX_WAIT_MS` > 預設 2000 ms（2 秒）。

**實體配置（`layout`：raw 分區與 log 保留天數）**：

- **新增表（`POST /tables`）**：表單提供選填的 **raw 分區欄位**（`raw_partition_column`）、**raw 分區粒度**（`raw_partition_granularity`：`day` 或 `month`）與 **log 保留天數**（`log_retention_days`：`1..=3650`）。驗證與 API 共用同一套規則（`TableLayout::validate_layout`）：分區欄位必須是 `uk_cols` 之一且型別為 `DATE`／`DATETIME`，保留天數須介於 `1..=3650`。建表時若設定 `log_retention_days`，會冪等建立排程 `{表名}-log-retention`（`schedule:{表名}-log-retention`，每日 03:17 UTC 對 `log` 層執行 `drop_partition`）。
- **編輯表（`POST /tables/{name}/edit`）**：當 bootstrap 已記錄該表的 `DATE`／`DATETIME` 唯一鍵欄位（`table_bootstrap:{表名}` 的 `date_uk_cols`）時，raw 分區欄位會顯示下拉選單，否則為可驗證的文字輸入。`layout` 屬於身分層級欄位，修改後**不會**直接寫入 `sync_table:{名稱}`，而是送出 `UpdateTableIdentity` 雙人覆核申請（`dse_approval`）。另一人核准後更新 `sync_table:{名稱}`，並自動建立或更新 `{表名}-log-retention` 排程；既有 `raw` 表不會立即被改動，新分區將於下一次 `DataInit` 套用（見 `docs/runbook.md` 2.3.1 節）。
- **表詳情／中繼資料頁（`GET /tables/{name}/meta`）**：顯示目前的 `layout`（raw 分區欄位與粒度、log 保留天數）以及對應的 log 保留排程名稱（`{表名}-log-retention`）。

**CDC 擷取模式（`cdc_capture`）**：CDC 表預設是 `serial` 模式（queue table 有 `SERIAL_ID` 序號，靠缺號追蹤保證不漏）。queue table 不能用 sequence 時，可以改用 `time` 模式（時間擷取）：

- queue table 只需要 `CDC_CREATED_AT`（要有索引）、`OP_TYPE`，可選 `CDC_SCN`。trigger 範本在 `dev/spikes/cdc-time-capture/templates/`：PK 不會變的表用只記 `U` 的範本，PK 可能變的表用「改到 PK 才記 `B`」的範本。
- 引擎每輪用一條語句讀 Oracle 時間和 `MAX(CDC_CREATED_AT)`，有新資料才依時間範圍讀取；每隔 `sweep_interval_secs` 做一次只讀索引的分鐘桶 `COUNT`，把晚 commit 的列用 ROWID 補抓回來。結算窗口（`settle_window_secs`，預設 2 小時）要大於最長的交易。
- 結算窗口內**不能刪除或搬移**（`MOVE`／`SHRINK`）queue table 的列。發現筆數變少時，該表暫停並發出 `DSE-013` 告警。
- 切換方式：`dse tables cdc-capture <表> --mode time`（或 `POST /api/v1/tables/{name}/cdc-capture`）。切換前會先檢查 queue table 的索引和 Doris log 的 `cdc_rowid` 欄位；缺欄位時請先跑 `dse meta add-missing`。切換後重新啟動該表的 CDC stream，serial → time 會自動重新建立基準（世代 +1，重抓一個結算窗口）。不能從 time 換回 serial。改模式、改 SCN 欄位或調小結算窗口需要雙人覆核（`--reason`，建立 `UpdateTableIdentity` 覆核單）；其他參數單人可調。
- 切換前先跑只讀的乾跑：`dse tables migrate-plan <表>`（對應 `GET /api/v1/tables/{name}/migrate-plan`；檢查索引、`cdc_rowid`、DST、serial 落後與缺號，並列出與 DBA 換 trigger 的完整順序，不改任何東西）；完整程序見 `docs/runbook.md` 第 7 節。
- `CDC_CREATED_AT` 是不帶時區的 `TIMESTAMP`／`DATE`，而來源時區有日光節約時：
  - 結算窗口至少要 75 分鐘（`settle_window_secs ≥ 4500`），才蓋得住秋天回撥重複的那一小時；
  - 沒有 `CDC_SCN` 時，切換會被拒絕，因為同一個 key 跨回撥的變更可能排反。若確定接受這個風險，可以加 `--accept-dst-fallback-risk`。這需要雙人覆核，並會亮 `dse_table_dst_fallback_risk_accepted` 指標。
  - 建議改用 `TIMESTAMP WITH TIME ZONE`，或加上 `CDC_SCN`。
- time 表支援 DataInit 與 SwitchSource（新來源從一個結算窗口前重新擷取）。改 `cdc_capture` 後，執行中的 stream 約 30 秒內會自己在 checkpoint 邊界重啟套用。時間版 Purge 要等時間版對帳寫入同一世代的 `reconciled_through` 浮水印後才會執行，所以第一次 purge 前、以及每次 SwitchSource 或 rebaseline 後，都要先跑一次 Reconcile。DQ 與主控台顯示仍是號碼版。細節見 [CDC 時間擷取](cdc-time-capture.md) 7.8～7.11 節。

暫停不會放掉租約：持有這張表的 worker 輪詢暫停旗標，看到就停在安全點，checkpoint 不前進，資料留在 log。

**OOM 暫停與自動恢復**：Doris 回 `MEM_LIMIT_EXCEEDED` 時，引擎把批次砍半（AIMD）。縮到最小值後會先退避重試 3 次（起始 2 秒、指數退避上限 30 秒）；仍失敗就把 `paused = true` 和 `oom_pause`（`count`、`resume_at_ms`）寫進 `sync_table:{名稱}` 並告警。暫停狀態存在 metaStore，所以換 worker 或換 leader 都還在。冷卻時間預設 10 分鐘（`600s`），連續失敗時冷卻加倍，到第 4 次（`max_pauses = 4`）不再設 `resume_at_ms`，停在手動恢復；自動恢復成功後會重設次數。人工暫停不帶 `resume_at_ms`，永遠不會自動恢復。

### 4.5 中繼資料欄位（`/meta`、`/tables/{name}/meta`）

| 動作 | 儲存 |
|---|---|
| 看全域命名：`GET /meta`、`GET /api/v1/meta/profile` | 讀 `meta_columns:global_profile` |
| 改全域命名：`POST /meta/profile`、`POST /api/v1/meta/profile` | 寫 `meta_columns:global_profile`、稽核。只影響之後新建的表 |
| 看表命名與歷史：`GET /tables/{name}/meta`、`GET /api/v1/meta/tables/{name}`、`GET /api/v1/meta/tables/{name}/history` | 讀 `sync_table:{名稱}` 與修訂歷史 |
| 預覽改名：`POST /tables/{name}/meta/preview`、`POST /api/v1/meta/tables/{name}/rename/preview` | 讀設定、檢查來源欄位撞名與 `cdc_date`（分區欄位僅建表時可改名，其餘欄位可改名） |
| 送出改名：`POST /tables/{name}/meta/rename`、`POST /api/v1/meta/tables/{name}/rename` | 建立雙人覆核申請（`dse_approval`）。核准後才排入 `RenameMetaColumns` 工作 |
| 補齊選用 log 欄位：`POST /api/v1/meta/tables/{name}/add-missing`、`dse meta add-missing` | 送出 `RenameMetaColumns`（`target = "add_missing"`），經雙人覆核與表獨佔寫入閘門，以 Doris light schema change 冪等補上舊 `log` 表缺少的選用欄位（例如 `cdc_rowid`），不異動 `raw` 與 `raw_v`；若舊表缺 `cdc_rowid`，寫入前置檢查會拒絕並指引執行此作業 |

改名工作的流程：拿表獨佔寫入閘門 → Doris 改欄位名（`log`、`raw`、`shadow`）、重建 `raw_v` → 更新 `sync_table:{名稱}`、`dse-pipeline:table:{名稱}` 與修訂歷史（`meta_columns:revisions:{名稱}` 及 `meta_revisions`）。DDL 和設定更新無法在同一個交易裡，所以中斷後重試會用同一個工作 id，並檢查新舊名稱，不會重做 DDL。

### 4.6 排程（`/schedules`）

| 動作 | 儲存 |
|---|---|
| 新增／編輯：`POST /schedules`、`POST /schedules/{name}/edit`、`GET/POST /api/v1/schedules` | 寫 `schedule:{名稱}`（新增時更新 `index:schedules`）、版本號、稽核 |
| 暫停或啟用：`POST /schedules/{name}/toggle`、`POST /api/v1/schedules/{name}/pause`、`POST /api/v1/schedules/{name}/resume` | 寫 `schedule:{名稱}` 的暫停欄位、稽核 |
| 立即執行：`POST /schedules/{name}/run`、`POST /api/v1/schedules/{name}/run-now` | 直接把工作放進協調層的佇列、稽核 |

**排程如何觸發**（每個 worker 都跑一個排程迴圈，沒有單點）：

1. 讀 `schedule:{名稱}`（快取）和 `schedule-progress:{名稱}`（評估到哪裡）。
2. 算出到期的觸發時間（秒以下的部分會截掉，所有 worker 算出同一個時間點），依 misfire 規則決定要不要補跑。
3. 用固定的工作 id（由排程名和觸發時間決定）**先入列**。id 重複會回 `Conflict`，視同已入列。
4. **再記觸發紀錄**（`dse_fire`，或 leader 記憶體 + 快照）。
5. 最後把 `schedule-progress` 往前推。

順序這樣排，是為了讓任何一步中斷都能安全重試：入列之後當掉 → 下次用同一個 id 再入列會被擋下。排程版本變了（改過設定）就從現在重新開始算，不會補跑改設定前的觸發。

### 4.7 通知（`/notifications`）

- 新增／編輯／啟用：`GET/POST /notifications`、`POST /notifications/{name}/edit`、`/toggle`、`GET/POST /api/v1/notifications` → 寫 `notify_channel:{名稱}`（新增時更新 `index:notification_channels`）、稽核。
- 測試：`POST /notifications/{name}/test`、`POST /api/v1/notifications/{name}/test` 直接發一則，不寫設定（只寫稽核）。
- 告警送出的紀錄、去重和退避都在 worker 記憶體裡。重啟可能重複發一次，不影響資料正確性。

另外，Prometheus 告警規則與儀表板同時提供於 Helm chart（`deploy/helm/dse`）與獨立設定檔（`deploy/monitoring/prometheus-rules.yaml` 涵蓋 `DSE-001`～`DSE-016` 目錄中有匯出指標支撐的告警與 worker／階段健康告警、`deploy/monitoring/grafana-dashboard.json` 含來源群組與表篩選面板），皆讀各 pod 的 `/metrics`，跟 DSE 的儲存無關；`scripts/tests/test_monitoring_metrics.py`（隨 `scripts/check.sh` 執行）會驗證規則／儀表板引用的指標名稱與 Rust `# TYPE` 註冊一致。告警目錄見 `/api/v1/alerts/catalogue`。

### 4.8 雙人覆核（`/approvals`）

需要覆核的操作（`DangerousAction`）：DataInit、SwitchSource、Replay、Purge、RenameMetaColumns、RestoreBackup、UpdateTableIdentity。

| 動作 | 儲存 |
|---|---|
| 預覽：`POST /approvals/preview`、`/api/v1/replay/preview`、`/api/v1/purge/preview` | 讀設定、checkpoint、`purge_guard:{表}`、Doris，算出影響範圍，不寫 |
| 申請：`POST /approvals/request`、`POST /api/v1/approvals`、`/api/v1/replay/submit` | 寫 `dse_approval`（狀態：待核准）、稽核 |
| 核准：`POST /approvals/{id}/approve`、`POST /api/v1/approvals/{id}/approve` | 另一個人核准 → 更新 `dse_approval` → 先寫 `approval:{id}` 到 ConfigStore → 把對應工作放進佇列，寫稽核 |
| 拒絕：`POST /approvals/{id}/reject`、`POST /api/v1/approvals/{id}/reject` | 更新 `dse_approval`、稽核 |
| 緊急通道：`POST /approvals/emergency` | 單人（admin）執行，同樣先寫 `approval:{id}` 再入列，另外計數（`dse_approvals_emergency_total`）並寫稽核 |

### 4.9 使用者和 token（`/users`、`/tokens`）

| 動作 | 儲存 |
|---|---|
| 建立使用者：`POST /users`、`POST /api/v1/users` | 寫 `auth:user:{帳號}`、`auth:users_index`、稽核 |
| 改角色、停用：`POST /users/{username}/role`、`POST /users/{username}/toggle` | 寫 `auth:user:{帳號}`、稽核 |
| 建立 token：`POST /tokens`、`GET/POST /api/v1/tokens`（admin）、`POST /api/v1/tokens/self`（自助，亦支援用 OIDC ID token 換取） | 寫 `dse_api_token`（只存雜湊）、稽核 |
| 撤銷 token：`POST /tokens/{id}/revoke`、`POST /api/v1/tokens/{id}/revoke` | 更新 `dse_api_token`、稽核 |

### 4.10 稽核（`/audit`、`/api/v1/audit`）

只讀 auditStore。所有會改東西的操作都寫一筆；若寫入 auditStore 失敗，server 會以 `tracing::error!` 記錄（不再靜默吞錯）。PG 的 `dse_audit` 透過 trigger 同時禁止 `UPDATE`、`DELETE` 與 `TRUNCATE`。在 Doris 和不支援條件寫入的 S3 上，極少數情況（寫入者凍結超過鎖的 TTL）可能多一筆重複 id，見下方 6.1 與 architecture.md 6.1 的已知限制。

### 4.11 設定匯出匯入（`GET /api/v1/config/export`、`POST /api/v1/config/import`）

- 匯出：讀 metaStore 所有設定（來源、同步表、排程、全域命名、各表凍結的命名；不含通知管道），輸出 YAML。
- 匯入：逐筆寫回 metaStore（帶 version）、寫稽核。**既有表的中繼資料欄位命名不能用匯入改**，一定要走改名和覆核流程。
- CLI 對應：`dse config export`、`dse config import <file> --yes`、`dse meta show / history / set-profile / rename / add-missing`。

### 4.12 健康檢查和指標

- `/healthz`（server 與 worker）：程序活著就回 OK，不碰儲存。
- `/readyz`（worker）：確認未在關機、就緒旗標為真，並探測 `config_store.config_version()` 與 `state_store.load("__dse_readyz_probe")`。
- `/metrics`（server 與 worker）：Prometheus 格式，不碰資料表；server 端的運行指標快取（15 秒）僅呼叫 `list_active_work_items(0)`，不再載入無上限的已完成／失敗工作歷史。

### 4.13 CLI 子命令一覽（`dse`）

`dse` 為薄 HTTP 用戶端（透過 `--server` 或 `DSE_SERVER` 連線至 `dse-server`），主要子命令如下：

- **來源與同步表**：`dse sources list | show | create`、`dse tables list | show | create | pause | resume | bootstrap | restore-backup | cdc-capture | tuning | migrate-plan | identity-change`
- **排程與工作**：`dse schedules list | create | pause | resume | run-now`、`dse jobs list`、`dse cluster`
- **高風險作業與覆核**：`dse replay preview | submit`、`dse purge preview`、`dse approvals list | submit | approve | reject`
- **稽核、設定與中繼資料**：`dse audit tail`、`dse config export | import`、`dse meta show | history | set-profile | rename | add-missing`
- **帳號與 Token**：`dse users create`、`dse tokens list | create | revoke`（管理員）、`dse token create`（自助，支援帳號密碼或 OIDC ID token）

## 5. 背景工作 → 背後的儲存

主控台以外，worker 自己在跑的事。每個工作都是佇列裡的一個項目，由某個 worker 持有租約（帶 `approval_id` 的工作執行前會先驗證 ConfigStore 的 `approval:{id}`）。

| 工作 | 讀 | 寫 | 中斷後 |
|---|---|---|---|
| **CdcStream**（每張 CDC 表一個，一直存在） | checkpoint、`sync_table` 的暫停旗標、`dse-pipeline:table:{表}` 控制指令、Oracle | Doris log、checkpoint（`hw`、`holes`、`last_batch_id`、`coverage_ms`）、必要時寫 OOM 暫停到 `sync_table:{表}` | 租約到期，別的 worker 接手，從 checkpoint 繼續；重複寫 log 沒關係 |
| **Apply**（CdcStream 內部） | Doris log、checkpoint | Doris raw（冪等）、`applied_batch_id`。若該 `(table, batch_id)` 由本行程 `write_log` 首次無重試寫入成功，直接沿用記憶體有界快取（上限 4,096 筆）的 `rows_written` 預留雪花 `write_id` 並省略 `SELECT COUNT(*)`（每批 Doris SQL 由 2 條降為 1 條）；任何重試／失敗／重複寫入、多批次範圍或重啟後一律回退執行 `COUNT(*)` | 從 `applied_batch_id` 之後重套 |
| **BatchIncr**（排程） | checkpoint 的 `incr_watermark_ms`、Oracle | Doris（兩階段 Stream Load）、checkpoint | 用同一個 id 重跑，重疊區間冪等 |
| **Full**（排程或手動） | Oracle、表級維護鎖、寫入閘門 | 在該 worker 行程內切分 chunk 寫入 Doris shadow，完成後換表（僅外層 Full 工作在共用佇列） | 從頭重做，換表有中斷保護（見下） |
| **DataInit**（覆核） | Oracle、Doris log、表級維護鎖、寫入閘門 | shadow、換表、備份標記、`backup-drop:*` | 重建從頭開始；換表中斷會被辨識並復原 |
| **SwitchSource**（覆核） | checkpoint、`dse-pipeline:table:{表}`、Oracle 兩邊 | checkpoint（epoch +1、`switch_hole`、`rewind_apply_barrier`）、`dse-pipeline:table:{表}`（新 epoch 起始與操作紀錄） | 用原本的工作 id 重試，不會被當成新請求 |
| **Replay**（覆核） | Doris log 或 Oracle、`purge_guard:{表}`、表級維護鎖、寫入閘門 | Doris raw | 重新開始，冪等 |
| **RenameMetaColumns**（覆核） | 見 4.5 | Doris DDL、修訂歷史、`sync_table:{表}`、`dse-pipeline:table:{表}` | 見 4.5 |
| **Reconcile**（排程） | Oracle CDC 表、Doris log、checkpoint、`purge_guard:{表}`、`dse-pipeline:table:{表}` | 透過 `dse-pipeline:table:{表}` 送 `AddHoles` 指令讓串流補讀遺漏序號；另已實作 `time` 模式對帳（`dse-reconcile::time_mode`，依來源本地時間桶與 `cdc_date` 分區裁剪比對，含查詢預算與 `max_rowids_per_bucket` 截斷保護） | 下次再跑 |
| **DQ**（排程） | Oracle、Doris、checkpoint | DQ 結果（透過 `ConfigStoreDqResultSink` 以 `dq-result:<table>` 持久化於所有 metaStore 後端）、差異告警 | 下次再跑 |
| **Purge**（排程或覆核） | `purge_guard:{表}`、checkpoint、表級維護鎖 | Doris `log`／`raw`（`raw` 預設關閉）清理前先寫 `purge_guard:{表}` 到 metaStore；亦支援 DataInit 過期備份清理與 Oracle CDC 表清理（含 `time` 模式安全下界 `min(hw_ts - settle_window, reconciled_through)` 的分批 `DELETE` 與分區刪除） | 保護資料缺失或格式錯誤時拒絕刪除 |

### 5.1 寫入閘門、並行上限和表級維護鎖

- **寫入閘門（表級）**：每張表有一個 `ConcurrencyLimiter` 範圍 `table:{名稱}:write`（預設每表 **8** 個名額，`DEFAULT_WRITE_GATE_SLOTS = 8`），外加換表協調鎖 `table:{名稱}:write:swap`（確保同一時間只有一個換表在排空）。一般寫入拿 1 個共享名額；換表或改名要拿**全部**名額（排空），確保當下沒有寫入在進行。名額有 TTL，背景每 TTL/3 續約，續約失敗之後的寫入一律放棄。
- **叢集／來源並行上限**：另外還有 Doris 叢集範圍 `doris:{叢集}`（worker 預設 `doris_concurrency_limit = 32`）和 Oracle 來源並行上限（預設 `oracle_concurrency_limit = 8`）。
- **表級維護鎖**（`lease:table:{名稱}:maintenance`）：Full、DataInit、purge、replay、串流設定變更不能同時對同一張表動手，誰拿到鎖誰做，其他人收到 Busy。

### 5.2 換表的中斷保護（Doris 表的 COMMENT）

1. 排空寫入閘門（並等進行中的 Stream Load 與兩階段交易結算完畢）。
2. 把 live 表原本的 COMMENT 複製到 shadow。
3. 在 live 表寫上備份標記 `dse:backup=true table=X swapped_at_ms=… retain_until_ms=… dse_swap_prepared=true`（解析器同時相容 `table=` 與 `of=`）。
4. 原子交換。COMMENT 跟著實體表走：交換後舊表（現在叫 `X__shadow`）帶著備份標記，新的 live 帶著原本的 COMMENT。

中斷時看標記在哪一邊就知道交換有沒有發生：標記還在 live 上 → 沒換，從 shadow 把原本的 COMMENT 搬回來。備份在保留期內不會被刪；刪除前先把意圖寫進 `backup-drop:{job_id}:{表}:{archive}`。

### 5.3 免 Sequence 時間窗 CDC（`time` 模式）

針對 Oracle RAC 上 `ORDER` sequence 跨節點協調成本過高的場景，DSE 支援以 `CDC_CREATED_AT`＋`ROWID` 取代 sequence 的 `time` 抓取模式，設計見 [cdc-time-capture.md](cdc-time-capture.md)，交給 DBA 建表與建 trigger 的實作手冊見 [oracle-cdc-trigger.md](oracle-cdc-trigger.md)（含已於 Oracle 實測的範本 `dev/spikes/cdc-time-capture/templates/`），移轉程序見 [runbook.md](runbook.md) 第 7 節。

完整元件均已串接並啟用於正式串流路徑：`dse-core` 純邏輯時間窗與帳本、`dse-engine` 主迴圈（`cdc/time_mode.rs`，由 `dse-pipeline` 串流執行）、`dse-source-oracle` 的 `time` 模式讀取器與清理（`purge`）、`dse-sink-doris` 的 `cdc_rowid` 欄位與 `log_rowids_in_range` 查詢（含 4.5 節的 `add_missing` 舊表升級流程）、`dse-reconcile::time_mode` 對帳、live 移轉與回歸測試（`time_capture_it.rs`），以及 Tier 2 時間窗浸泡與混沌驗證工具（`crates/dse-systest/tests/tc_soak_it.rs`，透過 `scripts/systest.sh --tc-soak` 搭配 `DSE_IT_TC_SOAK=1` 執行）。切換與參數細節見第 4.4 節。

## 6. 換手和故障：哪些狀態救得回來

| 事件 | 結果 |
|---|---|
| worker 掛掉 | 它持有的工作租約到期，別人領走，從 checkpoint 繼續 |
| 殭屍 worker（租約過期還在跑） | fencing token 過期，寫 checkpoint 被拒，自己停下 |
| PG 模式的 leader 掛掉 | 只暫停重新平衡，其他照常 |
| k8s 或 s3 的 leader 掛掉 | 約 10～15 秒選出新 leader，讀快照，寬限期後恢復派工。已確認的入列和完成都在快照裡，不會掉 |
| metaStore 暫時連不上 | 設定改不了；k8s 和 s3 模式的佇列操作會失敗（不會假裝成功） |
| stateStore 暫時連不上 | checkpoint 寫不進去，CDC 停在原地，資料留在 log |
| Doris OOM | 見 4.4 |
| Oracle 來源保留不夠久 | CDC 重讀需要來源還保有資料，這是部署要求 |

### 6.1 已知限制

- **Doris 和不支援條件寫入的 S3 擋不住遲到的寫入**：寫入者在檢查後、寫入前凍結超過 TTL，可能多落下一筆。設定靠 `version` 衝突自我修正，稽核可能多一筆重複 id。需要嚴格保證時選 PG 或支援 `If-Match` 的 S3。
- **k8s 和 s3 的 leader 快照**：每次佇列操作都寫整份快照（效能之後再調）。排程觸發紀錄和已完成工作保留 24 小時（這條時間界線在每個排程最早一筆未完成觸發之前停住，不會讓還在跑的工作被當成已退役），但已完成超過 10 分鐘的排程（cron）工作和它的觸發紀錄會收成每個排程一個 watermark（`cron_watermarks`，排程名 → 最大已收觸發時間），watermark 只推進到該排程最早一筆未完成觸發之前，以前的觸發不會再入列或再認領；還沒完成的工作永遠逐筆保留；更舊的手動或覆核工作只留一個不可變的 id 紀錄，防止遲到的重試再跑一次，這些 id 紀錄會慢慢累積。快照載入超過 2 分鐘會觸發 `DseLeaderSnapshotLoading` 告警，處理步驟見 runbook。
- **換表成功但回報遺失**：會重建一次，可能撞到備份數量上限。

## 7. 負載預算與測試分層守門

- **Doris 語句數與點查詢預算**（見 [load-safety.md](load-safety.md)）：Tier 0 測試驗證閒置 CDC 輪詢對 Doris 為 `0` 寫入（`dse-pipeline/tests/cdc_idle_budget.rs`）、單批 `apply` 為 `<= 1` 條 SQL（重試或未知批次安全回退為 `<= 2` 條，`dse-sink-doris/src/apply.rs`）、300 表 checkpoint 批次寫入為 `<= 5` 條 `INSERT`（`dse-state-doris/src/lib.rs`）；Tier 1（`dse-state-doris/tests/doris_it.rs`）以 `EXPLAIN` 驗證 6 張點查詢表走 `SHORT-CIRCUIT` 與舊表冪等升級。
- **自動化測試分層守門**：`scripts/tier-guard.py`（隨 `scripts/check.sh` 執行，並由 `scripts/tests/test_tier_guard.py` 測試）檢查所有 `crates/*/tests/*.rs`、`[[test]]` 與 live-gated 測試皆明確歸屬 Tier 0／1／2，並檢查 `scripts/it.sh` 與 `scripts/it-artifacts.py` 無漂移（見 [testing.md](testing.md)）。
- **時間窗浸泡測試（Tier 2）**：`crates/dse-systest/tests/tc_soak_it.rs`（`scripts/systest.sh --tc-soak`）以無 sequence 的 U-only 與條件式 B+U trigger 驅動併發 Oracle 負載（長交易、rollback、PK 變更、突發流量），對照 Doris `raw_v` 做分塊 key+hash 驗證，並提供可選混沌掛鉤（worker 重啟、Oracle session 中斷、`doris-be` 短暫暫停）。

## 自助式資料表同步申請（申請頁）

任何已登入主控台的使用者（包含 `viewer` 唯讀角色）都可以提出資料表同步申請，不需直接擁有設定同步表的權限；維運人員審核通過後會透過既有建表流程建立同步表。

### 提出申請（Web 主控台）
1. 在左側導覽列點選 **同步申請**（`/requests`），再點選 **提出同步申請**（`/requests/new`）。
2. 從下拉選單選擇已設定的 Oracle **來源（Source）**。
3. 填寫 **Oracle Schema (Owner)** 與 **Oracle 資料表名稱**（僅接受合法 Oracle 識別字，不可輸入 SQL）。
4. 選擇 **期望同步模式**（`cdc`、`batch_incr`、`full` 或「不確定（交由維運評估）」），填寫 **期望資料即時性**、選填的 **目標 Doris 資料庫**、必填的 **業務用途與申請原因**（最多 1000 字）與 **聯絡方式**。
5. 點選 **送出申請**。每人最多同時保有 20 筆未結案申請（全系統上限 500 筆）。

### 追蹤與撤回申請
- 在 `/requests` 可檢視自己的所有申請與目前狀態（`已送出`、`已核准`、`已建表`、`已駁回`、`已撤回`）。
- 申請尚未審核（狀態為 `已送出`）時，可進入明細頁 `/requests/{id}` 點選 **撤回申請**。
- 維運人員核准並轉為同步表後，狀態會更新為 `已建表`，並於明細頁顯示連往該同步表的按鈕。

### CLI 用法（`dse requests`）
```bash
# 提出申請
dse requests new --source ora_mfga --owner MFGA --table LOT_HIST \
  --mode cdc --freshness "< 5 min" --doris-db ods_mfg \
  --reason "良率即時看板" --contact "alice@example.com"

# 列出自己的申請（維運人員可加 --status / --source / --requester）
dse requests list

# 檢視單筆申請明細
dse requests show 1

# 撤回自己的申請
dse requests withdraw 1
```

