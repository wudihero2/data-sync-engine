# 系統流程指南：每個功能用到哪些儲存

這份文件從主控台的功能出發，說明每個操作背後讀寫哪些持久儲存，以及儲存掛掉或 worker 換手時會發生什麼事。設計理由見 [architecture.md](architecture.md) 和 [design.md](design.md)，部署設定見 [deploy.md](deploy.md)。內容以 2026-12-20 的程式（`8d32d2a`）為準。

## 0. 先看全貌：三類儲存 + 資料本身

DSE 有三種「角色」需要持久儲存，每個角色可以各自選後端：

| 角色 | 存什麼 | 可選後端 | 設定 |
|---|---|---|---|
| **協調**（coordination） | 誰是 leader、租約、工作佇列、排程觸發紀錄、並行名額、worker 心跳 | `pg`、`k8s`（Lease）、`s3`、`local`（SQLite） | `DSE_COORDINATION` |
| **metaStore**（ConfigStore） | 設定、帳號、API token、雙人覆核、登入 session、中繼資料欄位修訂、各種「先記意圖再動手」的紀錄 | `pg`、`doris`、`s3`、`sqlite` | metaStore |
| **auditStore** | 稽核紀錄（只新增） | 同 metaStore，預設跟 metaStore 相同 | auditStore |
| **stateStore** | 每張表的 checkpoint | `pg`、`doris`、`s3`、`sqlite` | stateStore |

另外兩種不是 metadata，但同樣是持久資料：

- **Doris 裡的資料表**：每張同步表有 `log`（CDC 變更紀錄）、`raw`（目前狀態）、`raw_v`（給使用者查的 view），DataInit 時還有 `X__shadow`。**正確性靠這裡**：變更先寫進 log，再冪等地套用到 raw。checkpoint 只是讓重啟時少重播一點。
- **密碼**：不存在任何 DSE 的儲存裡。設定只記「去哪拿」，由 `SecretProvider` 在執行時從環境變數或 K8s Secret 讀。

不需要持久化的（丟了安全，重啟後重新算）：AIMD 批次大小、重試退避、告警去重和退避、重平衡冷卻時間、記憶體裡的設定快取。

### 0.1 各協調模式的組合

| 協調 | 適合 | 協調狀態放哪 | metaStore 寫入者 |
|---|---|---|---|
| `pg`（預設） | 正式環境、有 PG | PG 的表，每個動作一筆交易 | 各 pod 直接寫（PG 靠 row lock + `version`；Doris 或不支援條件寫入的 S3 先拿 PG 的 `meta:write` 鎖） |
| `k8s` | 不想多一個 PG | leader 記憶體，每次變動先寫快照到 metaStore 才回覆 | 只有 leader，其他 pod 經內部 RPC 轉給 leader |
| `s3` | Docker 或實體機、沒有 K8s 和 PG | 同 k8s，選主改用 S3 條件寫入 | 只有 leader |
| `local` | 單機開發、小規模 | 同一個 SQLite 檔（WAL），server 和 worker 共用 | 單機，SQLite 交易 |

## 1. 協調層存了什麼

### 1.1 PG 模式（`dse-coord-pg`）

| 表 | 內容 | 用在哪 |
|---|---|---|
| `dse_fence` | 每個 key 的遞增 fencing token | 擋掉租約過期但還在跑的舊持有者 |
| `dse_lease` | key、持有者、token、到期時間。key 有 `work:{id}`（工作）、`lease:{名稱}`（一般租約，例如表的 enumerator、表級維護鎖）、`slot:{...}`（並行名額） | 所有「同一時間只能一個人做」的事 |
| `dse_work` | 工作項目（split 的 JSON、估計列數、`done`） | 工作佇列。做完的保留 `done=true`，同一個 id 再入列會回 `Conflict`，所以不會重跑 |
| `dse_fire` | `(排程名, 觸發時間)` | 排程去重：同一次觸發只認領一次 |
| `dse_scope` | 並行名額的範圍和上限 | 寫入閘門、Oracle 來源並行上限 |
| `dse_worker` | worker 註冊和心跳 | 主控台的叢集頁、重平衡 |

所有 pod 對等，用 `FOR UPDATE SKIP LOCKED` 搶工作。PG 交易設定 `idle_in_transaction_session_timeout = 5s`。PG 掛掉 = 協調停擺（已經在跑的 CDC 會在租約到期後停），所以正式環境 PG 要做 HA。

### 1.2 local 模式（`dse-store-sqlite`）

表和 PG 一樣（`dse_fence`、`dse_lease`、`dse_work`、`dse_fire`、`dse_scope`、`dse_worker`），放在 `DSE_SQLITE_PATH` 指的檔案。每次寫入用 `BEGIN IMMEDIATE`。只能同一台機器，server 和 worker 各一個行程。沒設定路徑時全部在記憶體，重啟就沒了（只適合測試）。

### 1.3 k8s 模式（`dse-coord-k8s`）

| 東西 | 放在哪 | 內容 |
|---|---|---|
| 選主 | K8s `coordination.k8s.io/v1 Lease` 物件 | 持有者、到期、任期（term）。任期就是 fencing token |
| 工作佇列、租約、排程觸發、並行名額 | **leader 記憶體** | 和 PG 的那幾張表一樣的資料 |
| leader 快照 | metaStore 的 `.dse-meta-leader-snapshot`（舊版讀 `.dse-leader-snapshot`） | 上面那些記憶體狀態，加上 leader 任期 |

流程：

1. worker 透過內部 API 向 leader 入列、領工作、續約、回報完成。
2. **入列、完成、失敗、回報舊工作（resubmit）、新的排程觸發**：leader 先寫快照到 metaStore，成功才回覆。寫失敗或被取消就直接下台，避免晚到的舊快照蓋掉之後已確認的狀態（2026-12-20，`8d32d2a`）。
3. 另外每 `DSE_K8S_SNAPSHOT_INTERVAL_SECS`（預設 5 秒）和正常卸任時也寫一次，用來更新 lease 到期時間這類常變的資料。
4. **換 leader**：新 leader 讀快照 → 用自己的任期重寫一次（擋掉舊 leader）→ 寬限期（工作 lease TTL + 5 秒）只收入列不派工，等 worker 回報手上的工作 → 對照 metaStore 補齊每張 CDC 表的 `cdc_stream` → 開始派工。快照讀不到就一直不派工（寧可停也不出錯）。
5. 主控台的寫入（設定、帳號、稽核、session、token、覆核）也都轉給 leader，走 `/internal/v1/console/op`，帶任期防止舊 leader 寫入。

### 1.4 s3 模式

選主改用 S3（或 MinIO）的條件寫入，其他跟 k8s 模式一樣（leader 記憶體 + 快照）。

| 物件 | 內容 |
|---|---|
| `leader.json` | 目前 leader、任期、到期時間，以及用哪種協議（`null` = If-Match CAS，`journal` = 只建立不覆蓋模式） |
| `terms/{序號:020}.json` | 只有在不支援 `If-Match` 的儲存上使用：每次續約或搶主都建立下一個序號，搶到同一個序號的人贏 |

- 啟動時用 20 個寫入者同時搶同一個物件，自我檢查儲存是否真的支援條件寫入。
- journal 模式保留最後 16 個序號，最舊的落後最新的 32 個以上就清掉。清理需要 LIST 結果即時一致（AWS S3、MinIO 都是）。
- 從還沒有清理功能的舊版升級時，要先把舊節點全部停掉。

## 2. metaStore 存了什麼

metaStore 是 key-value 加版本號（`version`）的樂觀鎖。四種後端的實體位置：

| 後端 | 位置 |
|---|---|
| PG | `dse_config`（key, value JSON, version）、`dse_config_version`（全域設定版本號）、`dse_meta_column_revision`，主控台資料另有表 |
| Doris | `dse_meta` database 的 `dse_config`、`dse_config_meta`，以及 `dse_audit`、`dse_approval`、`dse_session`、`dse_api_token` |
| S3 | 物件；主控台資料在 `approvals/`、`audit/`、`sessions/`、`tokens/` 前綴下 |
| SQLite | `dse_config`、`dse_config_version`、`dse_audit`、`dse_approval`、`dse_session`、`dse_api_token` |

### 2.1 key 一覽

| key | 內容 | 誰寫 | 誰讀 |
|---|---|---|---|
| `source:{名稱}` | 來源（Oracle 連線參照、類型） | 主控台「來源」頁 | worker 建立 Oracle 連線 |
| `doris:{名稱}` | Doris 叢集連線參照 | 主控台、config import | worker 寫 Doris |
| `sync_table:{名稱}` | 同步表：綁定的來源、模式（CDC 或批次）、凍結的中繼資料欄位命名、暫停旗標（含 OOM 暫停） | 主控台「同步表」頁、OOM 暫停 | 持有該表的 worker（輪詢暫停旗標） |
| `table:{名稱}` | 表的其他設定 | 主控台 | worker |
| `table_bootstrap:{名稱}` | 新表的初始化狀態 | 主控台、worker | worker |
| `pipeline:{名稱}` | pipeline 設定 | 主控台、worker | worker |
| `schedule:{名稱}` | 排程：cron、時區、misfire 和 overlap 規則、暫停 | 主控台「排程」頁 | 每個 worker 的排程迴圈 |
| `schedule-progress:{名稱}` | 排程評估到哪裡、對應的排程版本 | 排程迴圈 | 排程迴圈（重啟後接續） |
| `notify_channel:{名稱}` | 通知管道（Email、Teams、Webhook）設定 | 主控台「通知」頁 | Notifier |
| `meta_columns:global_profile` | 全域中繼資料欄位命名 | 主控台「中繼資料」頁 | 新建的表 |
| `meta:column_revisions:{表}`、`meta_columns:revisions:{表}` | 每張表中繼資料欄位改名的歷史（只新增） | 改名流程 | 主控台、worker |
| `auth:users_index`、`auth:user:{帳號}` | 帳號、角色、啟用狀態 | 主控台「使用者」頁 | 登入、授權 |
| `auth:oidc_identity:{...}` | OIDC 身分對應到的帳號 | OIDC 登入 | 登入 |
| `worker:{名稱}` | worker 相關設定 | worker | 主控台 |
| `backup-drop:{...}`、`backup-drop-pending:{...}` | 「準備刪除哪個備份表」的意圖和待處理索引 | 備份輪替 | 下一次輪替（中斷時接著做） |
| `.dse-meta-leader-snapshot` | k8s 和 s3 模式的 leader 快照 | leader | 新 leader |

### 2.2 主控台資料（不在 key-value 裡，各自一張表或一個前綴）

| 資料 | 內容 | 特性 |
|---|---|---|
| 稽核 `dse_audit`（auditStore） | 誰、何時、做了什麼 | 只新增 |
| 雙人覆核 `dse_approval` | 申請、預覽結果、核准或拒絕、緊急通道 | 危險操作都要走這裡 |
| 登入 session `dse_session` | session id、帳號、到期 | 登出或到期就失效 |
| API token `dse_api_token` | token 的雜湊、擁有者、到期、撤銷 | 明文 `dse_tok_...` 只在建立當下顯示一次 |

### 2.3 設定變更怎麼傳到每個 pod

1. 主控台寫入時帶 `version`，版本不符就回「已被別人修改」。
2. 寫成功後遞增全域設定版本號。
3. 每個 pod 每 2～5 秒讀一次版本號，變了才重新載入設定（版本化快取）。
4. k8s 和 s3 模式下，第 1、2 步由 leader 做，其他 pod 只是轉送。

## 3. stateStore 存了什麼（checkpoint）

每張同步表一筆 `TableCheckpointState`：

| 欄位 | 意思 |
|---|---|
| `source_name`、`epoch` | 目前讀哪個來源、第幾代。SwitchSource 時 epoch 加 1 |
| `hw` | 高水位：讀到的最大序號（`__seq` 是 LARGEINT） |
| `holes` | 序號缺口，每個附第一次看到的時間。缺口**永遠不丟**，逾時只標成可疑 |
| `last_batch_id` | 寫進 log 的最後一批 |
| `applied_batch_id` | 套用到 raw 的最後一批 |
| `coverage_ms`、`incr_watermark_ms` | 資料涵蓋到什麼時間（批次增量） |
| `rewind_apply_barrier` | 倒退重播的界線 |
| `switch_hole`、`switch_hole_audit` | SwitchSource 的缺口範圍、截止時間，以及最近 16 筆關閉紀錄 |

| 後端 | 存法 | fencing（擋舊持有者） |
|---|---|---|
| PG | `dse_checkpoint`，一張表一列 | `UPDATE … WHERE token <= :token` |
| Doris | UNIQUE KEY 表，一張表一列 | token 當 sequence column，大的才生效 |
| S3 | 只新增：`checkpoints/{表}/{token:020}-{序號:020}.json`，讀最大的那個，定期清舊的 | 讀取時決定，舊 token 寫了也讀不到 |
| SQLite | `dse_checkpoint` | 交易內比對 token |

checkpoint 多筆一起寫（批次寫入），落後不會錯，只是重啟時多重播一點。

## 4. 主控台功能 → 背後的儲存

以下每個功能都列出：做了什麼、讀寫哪些儲存、出事時會怎樣。

### 4.1 登入、登出、語言

| 動作 | 路徑 | 儲存 |
|---|---|---|
| 帳號密碼登入 | `GET/POST /login` | 讀 `auth:user:{帳號}`，寫 `dse_session`，寫稽核 |
| OIDC 登入 | `/auth/oidc/login`、`/auth/oidc/callback` | 讀寫 `auth:oidc_identity:*`、`dse_session`、稽核 |
| 登出 | `POST /logout` | 刪除或標記 `dse_session`，寫稽核 |
| 切換語言 | `/lang/{lang}` | 只寫 cookie，不碰儲存 |

API 呼叫用 `Authorization: Bearer dse_tok_...`，每次比對 `dse_api_token`。

### 4.2 總覽、叢集、工作

| 頁面 | 路徑 | 讀什麼 |
|---|---|---|
| 總覽 | `/` | 設定（metaStore）、worker 心跳、工作佇列 |
| 叢集 | `/cluster`、`/api/v1/cluster` | 協調層的 `dse_worker`（或 leader 記憶體）、誰是 leader |
| 工作 | `/jobs`、`/api/v1/jobs` | 協調層的工作佇列，最近 200 筆（待做、執行中、完成），以及各自的租約持有者 |

這些頁面只讀不寫。k8s 和 s3 模式下，資料來自 leader（經內部 API）。

### 4.3 來源（`/sources`）

- 編輯：`POST /sources/{name}/edit` → 寫 `source:{名稱}`（帶 version）、遞增設定版本號、寫稽核。
- 密碼不在這裡：設定只存 secret 參照，worker 連線時由 `SecretProvider` 讀。
- worker 在下一次輪詢到設定版本號時重新載入，之後新建的 Oracle 連線用新設定。

### 4.4 同步表（`/tables`）

| 動作 | 儲存 |
|---|---|
| 新增或編輯：`POST /tables/{name}/edit` | 寫 `sync_table:{名稱}`、`table:{名稱}`、`table_bootstrap:{名稱}`，遞增版本號，寫稽核。CDC 表會自動有一個 `cdc_stream` 工作 |
| 暫停：`POST /tables/{name}/pause` | 用 CAS 把暫停旗標寫進 `sync_table:{名稱}`，寫稽核。k8s 模式轉給 leader |
| 恢復：`POST /tables/{name}/resume` | 清掉暫停旗標，寫稽核 |
| 查看：`GET /api/v1/tables/{name}` | 讀設定、checkpoint（stateStore）、租約持有者 |

暫停不會放掉租約：持有這張表的 worker 輪詢暫停旗標，看到就停在安全點，checkpoint 不前進，資料留在 log。

**OOM 暫停**：Doris 回 `MEM_LIMIT_EXCEEDED` 時，引擎把批次砍半（AIMD）。縮到最小值還是失敗，就把暫停旗標寫進 `sync_table:{名稱}` 並告警。暫停狀態存在 metaStore，所以換 worker 或換 leader 都還在（k8s 和 s3 的新 leader 接手時會重新套用）。依 2026-12-20 的決定，接下來會改成：在最小值先重試幾次 → 暫停並告警 → 冷卻後自動恢復，連續失敗時冷卻加倍、告警升級，達上限停在手動。暫停次數和下次恢復時間也會存在同一個 key。人工暫停永遠不會自動恢復。（尚未實作）

### 4.5 中繼資料欄位（`/meta`、`/tables/{name}/meta`）

| 動作 | 儲存 |
|---|---|
| 看全域命名：`GET /meta` | 讀 `meta_columns:global_profile` |
| 改全域命名：`POST /meta/profile` | 寫 `meta_columns:global_profile`、稽核。只影響之後新建的表 |
| 預覽改名：`POST /tables/{name}/meta/preview` | 讀設定、Doris 的表結構，檢查來源欄位撞名 |
| 送出改名：`POST /tables/{name}/meta/rename` | 建立雙人覆核申請（`dse_approval`）。核准後才排入 `RenameMetaColumns` 工作 |

改名工作的流程：拿表獨佔寫入閘門 → Doris 改欄位名、重建 `raw_v` → 寫新版本到修訂歷史和設定 → 發布到共用設定。DDL 和設定更新無法在同一個交易裡，所以中斷後重試會用同一個工作 id，並檢查新舊名稱，不會重做 DDL。

### 4.6 排程（`/schedules`）

| 動作 | 儲存 |
|---|---|
| 編輯：`POST /schedules/{name}/edit` | 寫 `schedule:{名稱}`、版本號、稽核 |
| 暫停或啟用：`POST /schedules/{name}/toggle`、`/api/v1/schedules/{name}/pause` | 寫 `schedule:{名稱}` 的暫停欄位 |
| 立即執行：`POST /schedules/{name}/run` | 直接把工作放進協調層的佇列 |

**排程如何觸發**（每個 worker 都跑一個排程迴圈，沒有單點）：

1. 讀 `schedule:{名稱}`（快取）和 `schedule-progress:{名稱}`（評估到哪裡）。
2. 算出到期的觸發時間（秒以下的部分會截掉，所有 worker 算出同一個時間點），依 misfire 規則決定要不要補跑。
3. 用固定的工作 id（由排程名和觸發時間決定）**先入列**。id 重複會回 `Conflict`，視同已入列。
4. **再記觸發紀錄**（`dse_fire`，或 leader 記憶體 + 快照）。
5. 最後把 `schedule-progress` 往前推。

順序這樣排，是為了讓任何一步中斷都能安全重試：入列之後當掉 → 下次用同一個 id 再入列會被擋下。排程版本變了（改過設定）就從現在重新開始算，不會補跑改設定前的觸發。

### 4.7 通知（`/notifications`）

- 編輯、啟用：寫 `notify_channel:{名稱}`、稽核。
- 測試：`POST /notifications/{name}/test` 直接發一則，不寫儲存（只寫稽核）。
- 告警送出的紀錄、去重和退避都在 worker 記憶體裡。重啟可能重複發一次，不影響資料正確性。

另外，Prometheus 告警規則（`deploy/helm/dse`）讀各 pod 的 `/metrics`，跟 DSE 的儲存無關。告警目錄見 `/api/v1/alerts/catalogue`。

### 4.8 雙人覆核（`/approvals`）

需要覆核的操作：DataInit、SwitchSource、Replay、中繼資料欄位改名、purge 相關的破壞性操作。

| 動作 | 儲存 |
|---|---|
| 預覽：`POST /approvals/preview`、`/api/v1/replay/preview`、`/api/v1/purge/preview` | 讀設定、checkpoint、Doris，算出影響範圍，不寫 |
| 申請：`POST /approvals/request`、`/api/v1/replay/submit` | 寫 `dse_approval`（狀態：待核准）、稽核 |
| 核准：`POST /approvals/{id}/approve` | 另一個人核准 → 更新 `dse_approval` → 把對應工作放進佇列，寫稽核 |
| 拒絕：`POST /approvals/{id}/reject` | 更新 `dse_approval`、稽核 |
| 緊急通道：`POST /approvals/emergency` | 單人執行，但會另外計數（`dse_approvals_emergency_total`）並寫稽核 |

### 4.9 使用者和 token（`/users`、`/tokens`）

| 動作 | 儲存 |
|---|---|
| 建立使用者：`POST /api/v1/users` | 寫 `auth:user:{帳號}`、`auth:users_index`、稽核 |
| 改角色、停用：`/users/{username}/role`、`/toggle` | 寫 `auth:user:{帳號}`、稽核 |
| 建立自己的 token：`POST /api/v1/tokens/self` | 寫 `dse_api_token`（只存雜湊）、稽核 |
| 撤銷 token：`/tokens/{id}/revoke` | 更新 `dse_api_token`、稽核 |

### 4.10 稽核（`/audit`、`/api/v1/audit`）

只讀 auditStore。所有會改東西的操作都寫一筆。在 Doris 和不支援條件寫入的 S3 上，極少數情況（寫入者凍結超過鎖的 TTL）可能多一筆重複 id，見 architecture.md 6.1 的已知限制。

### 4.11 設定匯出匯入（`/api/v1/config/export`、`/import`）

- 匯出：讀 metaStore 所有設定（來源、同步表、排程、通知、全域命名、各表凍結的命名），輸出 YAML。
- 匯入：逐筆寫回 metaStore（帶 version）、寫稽核。**既有表的中繼資料欄位命名不能用匯入改**，一定要走改名和覆核流程。
- CLI 對應：`dse config export / import`、`dse meta show / history / set-profile / rename`。

### 4.12 健康檢查和指標

- `/healthz`：程序活著就回 OK。
- `/metrics`：Prometheus 格式，不碰儲存。

## 5. 背景工作 → 背後的儲存

主控台以外，worker 自己在跑的事。每個工作都是佇列裡的一個項目，由某個 worker 持有租約。

| 工作 | 讀 | 寫 | 中斷後 |
|---|---|---|---|
| **CdcStream**（每張 CDC 表一個，一直存在） | checkpoint、`sync_table` 的暫停旗標、Oracle | Doris log、checkpoint（`hw`、`holes`、`last_batch_id`） | 租約到期，別的 worker 接手，從 checkpoint 繼續；重複寫 log 沒關係 |
| **Apply**（CdcStream 內部） | Doris log、checkpoint | Doris raw（冪等）、`applied_batch_id` | 從 `applied_batch_id` 之後重套 |
| **BatchIncr**（排程） | checkpoint 的 `incr_watermark_ms`、Oracle | Doris（兩階段 Stream Load）、checkpoint | 用同一個 id 重跑，重疊區間冪等 |
| **Full**（排程或手動）= 規劃 → FullChunk × N → FullFinalize | Oracle、表級維護鎖 | 佇列（chunk 工作）、Doris shadow、換表 | 從頭重做，換表有中斷保護（見下） |
| **DataInit**（覆核） | Oracle、Doris log、表級維護鎖、寫入閘門 | shadow、換表、備份標記 | 重建從頭開始；換表中斷會被辨識並復原 |
| **SwitchSource**（覆核） | checkpoint、Oracle 兩邊 | checkpoint（epoch +1、`switch_hole`）、操作紀錄 | 用原本的工作 id 重試，不會被當成新請求 |
| **Replay**（覆核） | Doris log 或 Oracle、purge 保護資料、表級維護鎖 | Doris raw | 重新開始，冪等 |
| **RenameMetaColumns**（覆核） | 見 4.5 | Doris DDL、修訂歷史、設定 | 見 4.5 |
| **Reconcile**（排程） | Doris log、raw | 對帳結果 | 下次再跑 |
| **DQ**（排程） | Oracle、Doris | DQ 結果（目前只有 PG 的 `dq_result` 表，其他後端用記憶體版）、差異告警 | 下次再跑 |
| **Purge**（排程） | metaStore 裡的保護資料、checkpoint、表級維護鎖 | 先寫保護紀錄到 metaStore，再刪 Doris log 的舊資料 | 保護資料缺失或格式錯誤時拒絕刪除 |

### 5.1 寫入閘門和表級維護鎖

- **寫入閘門**：每個 Doris 叢集有並行名額（協調層的 `slot:` 租約，範圍 `table:{名稱}:write`，預設每個 worker 32 個）。一般寫入拿共享名額；換表要拿**全部**名額（排空），確保換表當下沒有寫入在進行。PG 一次交易拿完所有空名額，32 個名額 3 秒內排空。名額有 TTL，背景每 TTL/3 續約，續約失敗之後的寫入一律放棄。
- **表級維護鎖**（`lease:` 租約）：Full、DataInit、purge、replay、串流設定變更不能同時對同一張表動手，誰拿到鎖誰做，其他人收到 Busy。

### 5.2 換表的中斷保護（Doris 表的 COMMENT）

1. 排空寫入閘門。
2. 把 live 表原本的 COMMENT 複製到 shadow。
3. 在 live 表寫上備份標記 `dse:backup of=X swapped_at_ms=… retain_until_ms=… dse_swap_prepared=true`。
4. 原子交換。COMMENT 跟著實體表走：交換後舊表（現在叫 `X__shadow`）帶著備份標記，新的 live 帶著原本的 COMMENT。

中斷時看標記在哪一邊就知道交換有沒有發生：標記還在 live 上 → 沒換，從 shadow 把原本的 COMMENT 搬回來。備份在保留期內不會被刪；刪除前先把意圖寫進 `backup-drop:`。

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
- **k8s 和 s3 的 leader 快照**：每次佇列操作都寫整份快照（效能之後再調）。排程觸發紀錄和已完成工作保留 24 小時；更舊的手動或覆核工作只留一個不可變的 id 紀錄，防止遲到的重試再跑一次，這些 id 紀錄會慢慢累積。快照載入超過 2 分鐘會觸發 `DseLeaderSnapshotLoading` 告警，處理步驟見 runbook。
- **換表成功但回報遺失**：會重建一次，可能撞到備份數量上限。
- **DQ 結果**只有 PG 後端。
