# Data Sync Engine 維運手冊（Operations Runbook）

本手冊供維運與 DBA 團隊在日常監控、高風險變更、告警排查與故障復原時使用。所有操作皆以主控台（`dse-server`）與 CLI（`dse`）為標準入口，確保 RBAC 權限控管、雙人覆核（two-person approval）與只新增不修改的稽核紀錄（`dse_audit`）完整生效。

---

## 1. 日常監控與頁面判讀

### 1.1 總覽頁（Overview `/`）

總覽頁即時呈現系統設定摘要與每一張同步表從 `StateStore` 讀取的檢查點狀態：

| 欄位 | 含義 | 正常標準 | 異常訊號與下一步 |
|---|---|---|---|
| `Config Version` | `ConfigStore` 全域設定版次 | 所有 pod 於數秒內同步 | 若各 pod 行為不一致，檢查 `Cluster` 頁與 PG / Leader 連線 |
| `High Watermark (HW)` | 目前已掃描並推進的最高 `SERIAL_ID` | 有寫入的表應持續上升 | 長時間停滯且來源有新變更時，查 `Jobs` 頁租約與 Oracle 連線 |
| `Holes` / `Suspect Holes` | 目前未補齊缺號數 / 超過 `hole_suspect_after`（預設 1 小時）的可疑缺號數 | `Suspect Holes = 0` | `Suspect Holes > 0` 會觸發 `DSE-002`，見第 4.4 節 |
| `Last Batch` | 最後寫入 `log` 與已套用到 `raw` 的批次編號 | `applied_batch` 緊跟 `last_batch` | 落差持續擴大時，檢查 Doris BE 寫入退避或 `DSE-005` |
| `Lag` | 現在時間減最後套用列的 `CDC_CREATED_AT` | 依表 SLA（通常 30 秒內） | 超過門檻觸發 `DSE-003`，依第 3 節排查 |

### 1.2 工作頁（Jobs `/jobs`）

工作頁以唯讀方式顯示 `WorkQueue` 與 `LeaseStore` 的即時狀態：

- **Work Queue（切塊工作佇列）**：
  - `pending`：等待空閒 Reader 領取的 split（`RowId` / `Index` / `Serial` / `Holes` / `Watermark`）。若 `pending` 持續堆積，代表 Reader 吞吐不足或被 `ConcurrencyLimiter` / AIMD 退避限流，可評估 HPA / KEDA 擴展副本數。
  - `leased`：已被某個 worker pod 領取執行中，顯示 `owner`、`token`（fencing token）與 `expires_at`。若某 split 長期停在 `leased` 直到過期重試，檢查該 pod 日誌與 Oracle / Doris 查詢耗時。
  - `done`：已完成的近期切塊。
- **Leases（協調租約）**：
  - 常見鍵值：`leader`（Leader / Rebalancer 租約）、`lease:enum:{table}`（單表 CDC Enumerator 黏著租約）、`table:{table}:write`（寫入閘門的並行名額）與 `table:{table}:write:swap`（換表協調鎖）。
  - 每次接手租約，`token`（fencing token）必嚴格遞增；舊 pod 即使殘留也無法覆寫較高 `token` 的檢查點。

#### 1.2.1 取消作業（cooperative cancel）

operator 以上的角色可以取消排隊中或執行中的 BatchIncr、Full、DataInit（兩種）、Reconcile、DQ 與 Purge 作業，不需要審核：

- 主控台：工作頁該列的「取消」按鈕。
- API：`POST /api/v1/jobs/{id}/cancel`，body 可省略或帶 `{"reason": "..."}`，回 `202`。找不到排隊中或執行中的作業回 `404`；CdcStream、SwitchSource、Replay、RenameMetaColumns 不能這樣取消，回 `400`。
- CLI：`dse jobs cancel <id> [--reason ...]`。

取消要求存在 ConfigStore 的單一項目 `job_cancel:records`（PG、SQLite、Kubernetes、S3 都一樣），寫入不會遞增全域設定版本，所以不會讓 worker 重載設定或干擾 CDC stream。每個 worker 每 5 秒（`DSE_CANCEL_POLL_INTERVAL_MS`）讀一次這個項目；沒有作業在跑時不讀。作業只在安全點停止：split 之間、批次之間、換表之前，絕不在寫入或換表的中途。停止後的結果：

- 工作項目變成 `failed`，原因以 `cancelled:` 開頭，不會重試，也不發 `DSE-012` 告警。
- BatchIncr 的 watermark 只推進到已完成的連續視窗為止；Full 與 DataInit 不換表，Live 不受影響；Reconcile 不存 watermark、不排補讀；Purge 在動資料之前已記下界線，停在批次之間是保守的。
- 排隊中就被取消的作業不會開始：不佔 Oracle/Doris 名額、不讀來源、不下 DDL（Purge 不記界線、不刪備份）。DataInit 與 Full 例外的只有一種情況：同一個工作項目上一次嘗試的換表可能已經提交，這時重試仍會先完成換表復原，確認沒有換表後才停止。
- 已經開始換表的作業會等換表完成再結束，取消要求記成 `moot`。換表之後的步驟（重設 watermark、回補、清 reinit 標記）若遇到暫時性錯誤，照常重試、由換表復原完成，不會被改成「已取消」。
- 紀錄狀態：`requested` →（worker 停下）`applied`，或（來不及）`moot`；重跑同一個工作項目時，系統先把還沒套用的要求改成 `cleared`，再把工作項目放回佇列（改不成功就不重跑，回錯誤），而且只能重跑 `failed` 的工作項目。作業已結束、要求卻還停在 `requested`（例如要求剛好在作業結束時送到），server 的維護回合（每回合最多查 100 個工作項目狀態，每次一筆鍵值讀取）會在 5 分鐘後把它改成 `moot`。已結束的紀錄保留 7 天，由同一個維護回合刪除；最多 1000 筆，未處理的要求已滿 1000 筆時新的取消會被拒絕。API、主控台寫 `job.cancel` 稽核紀錄。

排程的 `overlap_policy: cancel_old` 目前還沒有用這個機制：它只取消還在排隊的上一輪（`WorkQueue::cancel_pending`），上一輪已在執行時降級成 `queue`（見 1.5）。要停掉執行中的作業，請用上面的主控台、API 或 CLI。

### 1.3 叢集頁（Cluster `/cluster`）

叢集頁呈現 `RuntimeInspector` 與 `WorkerRegistry` 的即時拓樸：

- **Store Mode**：`pg`（PG 協調與設定）或 `local` / `k8s`（K8s Lease + Leader 記憶體）。
- **Leader / Rebalancer**：顯示目前持有 `leader` 租約的 pod 名稱、fencing token 與到期時間。PG 模式下 leader 僅負責負載重平衡，短暫無 leader 不影響同步；K8s 模式下無 leader 會於 10–15 秒內重新選出。
- **Active Workers**：列出所有心跳未逾時的 worker pod（`WORKER_ID`、`HOST`、`VERSION`、`CAPABILITIES`、`HEARTBEAT`、`EXPIRES`）。若某 pod 異常終止，心跳到期後會自動從清單移除。

### 1.4 Prometheus 指標（`/metrics`）

日常建議於 Grafana 監控以下核心指標：

- `dse_table_lag_seconds{table}`
- `dse_table_holes{table}`、`dse_table_suspect_holes{table}`
- `dse_work_queue_depth{state}`（`pending`、`leased` 等）
- `dse_batch_size_current{table}`（目前的 AIMD 批次大小）、`dse_aimd_backoff_total{table}`（Doris `MEM_LIMIT_EXCEEDED` 後的退避次數）、`dse_oom_paused{table}`（OOM 暫停中為 `1`，見 `DSE-005`）；這三項只列出在該 worker 上執行串流的表
- `dse_dq_status{table,check}`（`0` pass、`1` lag、`2` diff、`3` error、`4` inconclusive；worker 的 `/metrics`，只列出在該 worker 上跑過的表與檢查）
- `dse_approvals_emergency_total`（緊急單人覆寫次數，應保持為 0，增加時須事後複核）
- `dse_audit_append_failures_total`（稽核寫入失敗次數，高風險操作會 fail-closed，應保持為 0）
- `dse_http_login_failures_total`（Console / API 登入失敗次數）
- `dse_stage_seconds{stage}`（worker 的 `/metrics`，預設 `127.0.0.1:8081`）：各階段耗時直方圖，用來判斷延遲卡在哪一段。
- `dse_shadow_count_shortfall_rows{table}`（worker 的 `/metrics`）：最近一次 Full／DataInit 換表前檢查中，寫入筆數減去 shadow 筆數（0 表示沒有短少）。大於 0 時要在換表後用 Reconcile 或 DQ 確認（見 2.1 第 4 點）。
- `dse_gss_subdivisions_total`、`dse_gss_steps_total`、`dse_gss_pieces_in_flight`（worker 的 `/metrics`）：DataInit 快照與 Full 工作的 GSS（設計 7.2）。`subdivisions` 是空閒 reader 接手進行中大塊未讀後半段的次數，`steps` 是發出的快照 SQL 數，`pieces_in_flight` 是正在讀的塊數。快照尾端只剩一兩個 reader 在跑、`subdivisions` 卻不增加時，通常是剩下的塊太小（接手者估計不到 `2 × fetch 批次` 筆）、無法細切（開放端、字串鍵、跨分區），或已達上限（每快照 `4 × reader 數` 次）。每次細切有一行 info 日誌 `GSS: an idle reader took the unread tail of a running snapshot piece`（含 `victim`、`thief`、`est_rows`），快照結束時 `DataInit snapshot written` 記 `pieces`、`subdivisions`、`statements`。懷疑 GSS 有問題時可設 `DSE_PIPELINE_SNAPSHOT_GSS=false` 回到每塊一條 SQL（仍大塊先發）。
- `dse_schedule_overlap_total{outcome}`（worker 的 `/metrics`）：排程觸發時上一輪還沒跑完的次數，依 `overlap_policy` 的處理結果分成 `skipped`、`queued`、`cancelled_pending`、`cancel_downgraded`、`fallback`（leader 是舊版、查不到工作狀態，見 deploy.md 滾動升級順序）。每個決定只由寫入排程進度的那個 worker 計一次，所以叢集總數用 `sum`。`cancel_downgraded` 增加代表 `cancel_old` 沒有真的取消（見 1.5）。
- 其他 worker 執行期指標（完整清單見 `docs/deploy.md` 第 5.1、7.1 節）：`dse_source_up{source}`、`dse_worker_leases_held{worker}`、`dse_worker_jobs_running{worker}`、`dse_worker_splits_total{worker,outcome}`、`dse_worker_lease_lost_total{worker}`、`dse_worker_shutdown_timeout_total{worker}`、`dse_oracle_splits_total`、`dse_oracle_empty_splits_total`、`dse_oracle_max_checks_total`、`dse_oracle_max_unchanged_total`、`dse_job_duration_seconds{kind}`、`dse_job_last_success_timestamp{kind,table}`。

**階段耗時判讀**（平均值 = `rate(dse_stage_seconds_sum[5m]) / rate(dse_stage_seconds_count[5m])`；括號內是 300 表基準的平均值，出處 `docs/bench/scale-300-oracle8-2026-12-18.md`）：

| stage | 基準 | 偏高時先查 |
|---|---|---|
| `oracle_permit_wait` | 6.38 s | Oracle 名額不夠：提高 `DSE_WORKER_ORACLE_CONCURRENCY_LIMIT`，同時注意 Oracle 負載（這個值同時是每個來源全叢集 `oracle:{source}` 的名額上限，加 worker 不會提高單一來源的 Oracle 並行） |
| `oracle_read` | 0.53 s | Oracle 端慢查詢、缺號查詢太多（`dse_table_holes`） |
| `doris_gate_wait` | 6 ms | 是否有 DataInit 或 Full 正在排空寫入閘門（見 4.2） |
| `stream_load` | 0.27 s | Doris BE CPU、記憶體，批次大小 |
| `commit_2pc` | 0.077 s | Doris FE 負載 |
| `wait_visible` | 0.34 s | Doris publish 延遲、compaction 積壓 |
| `apply_sql` | 0.46 s | 套用範圍是否過大、raw 表合併壓力 |
| `checkpoint_write` | 7 ms | PG 或 S3 延遲 |
| `control_read` | 3 ms | PG 延遲、`DSE_PIPELINE_CONTROL_POLL_MS` 是否太小 |

基準下端到端延遲 p50 約 18 s、p95 約 64 s，大部分是 `oracle_permit_wait`。某一段比基準高出一個數量級，就從那一段查起。

### 1.5 排程重疊（`overlap_policy`）

排程到時間，而同一排程的上一輪工作還在排隊（pending）或執行中（leased）時，依 `overlap_policy` 處理：

| 設定 | 行為 |
|---|---|
| `skip`（預設） | 這次觸發直接略過，之後也不補跑。 |
| `queue` | 記下這次觸發，上一輪結束後才入列。最多只記一筆：較新的觸發會取代還在等的那一筆，不會越積越多。各 worker 每 5 秒檢查一次上一輪是否結束。 |
| `cancel_old` | 上一輪**還在排隊**時，把它標成 failed（原因 `cancelled by overlap_policy=cancel_old ...`），然後啟動這一輪。 |

**已知限制：`cancel_old` 不會中斷執行中的工作。** DQ、Purge、Full、BatchIncr、Reconcile 都沒有可以安全中斷的檢查點，硬中斷可能留下寫到一半的 Doris 資料。所以上一輪已經在執行時，`cancel_old` 會降級成 `queue`：這次觸發等上一輪結束後才入列，同時記 warn log（`overlap_policy=cancel_old: previous run is already running ...`）並遞增 `dse_schedule_overlap_total{outcome="cancel_downgraded"}`。如果真的必須停掉執行中的工作，只能停掉執行它的 worker，讓工作回到佇列後再處理。

狀態存在排程進度（ConfigStore 的 `schedule-progress:{名稱}`：`last_fire` 是最近一次入列的觸發，`queued` 是在等的觸發），所以換 worker、重啟或多個 worker 同時評估都會得到同樣的結果；上一輪是否還在跑是用它的工作 ID 在工作佇列查一筆。滾動升級的順序與舊版 leader、舊版 worker 並存時的行為見 [deploy.md 的滾動升級順序](deploy.md#滾動升級順序與排程-overlap_policy)：leader 還是舊版時改用「上一輪在執行就略過，否則入列」的判斷，記為 `outcome="fallback"`。

### 1.6 DataInit 與 SwitchSource 的叢集名額

同時執行的 `DataInit` 與 `SwitchSource` 合計受叢集級名額 `doris:datainit` 限制，預設 `2`，用 `DSE_WORKER_DATAINIT_CONCURRENCY_LIMIT`（或設定檔 `datainit_concurrency_limit`）調整，所有 worker 要設一樣的值。超過名額的工作不會失敗：它維持被租用並持續續租，等到有名額才開始讀快照。等待中的工作仍占用該 worker 的一般作業名額（`oracle:default`、`doris:default`），大量 DataInit 排隊時，同一 worker 上的其他一次性工作可能要等。

---

## 2. 高風險作業標準程序（SOP）

以下七類作業（`DataInit`、`SwitchSource`、`Replay`、`Purge`、`RenameMetaColumns`、`RestoreBackup`、`UpdateTableIdentity`）均受**雙人覆核（two-person approval）**保護：由 `operator`（或 `admin`）預覽影響並送出申請後，系統會自動透過 `DSE-010` 通知通道發送待審告警，必須由**另一位**具備 `approver` 或 `admin` 權限的人員核准才會執行。

> 僅在生產緊急故障且無第二位覆核人在場時，`admin` 可使用「緊急單人執行（Emergency Execute）」，必須填寫事故編號（`incident_id`，1～64 字元、不含空白）與原因，缺事故編號回 400；事故編號會寫入稽核紀錄（`after.incident_id`，並加在原因前面 `[INC-…]`），系統會永久標記於只新增的 `dse_audit` 並遞增 `dse_approvals_emergency_total`。

### 2.1 DataInit（全量重建與原子換表）

**適用情境**：新表初次上線、表結構大幅變更、或嚴重資料不一致需要從來源表整表重建。

1. **前置檢查**：
   - 確認同步表已於 `/tables` 建立，且來源連線（`/sources`）可正常讀取來源表與 CDC 表。
   - 確認 Doris 磁碟空間足以同時容納正式表 `raw.{table}` 與暫存表 `raw.{table}__shadow`。
   - 若採自訂中繼資料欄位命名，先於 `/tables/{name}/meta` 確認凍結映射與 `dse:meta` 標記無誤。
2. **預覽與送審**：
   - 進入 `/approvals`，選擇動作 `DataInit`、目標表 `{table}`、參數（例如 `{"parallelism": 8, "keep_old_hours": 24}`）與原因，點擊「預覽影響（Preview）」。
   - 確認預覽中的綁定來源、同步模式與目前高水位無誤後送出申請（觸發 `DSE-010`）。
3. **覆核與執行流程**：
   - 另一位 `approver` / `admin` 檢視參數後核准。
   - 引擎自動執行：記錄切點 `P`（當前 `MAX(SERIAL_ID)`）→ 建立 `raw.{table}__shadow` → 平行掃描 Oracle 寫入 shadow（快照 `__seq` 順序值為 0）→ 追平 `> P` 的 CDC 變更 → 取得獨佔寫入閘門 → `ALTER TABLE raw.{table} REPLACE WITH TABLE {table}__shadow PROPERTIES ('swap' = 'true')` 原子交換。
4. **驗證與回滾**：
   - 驗證 `raw_v.{table}` 筆數與 DQ 檢查（`source_vs_raw_count` / `source_vs_raw_fingerprint`）皆為 `pass`。
   - **換表前的 shadow 筆數檢查與短少筆數**：快照寫完後（追平之前）引擎比對 shadow 筆數與寫入筆數。shadow 是 unique-key 表，沒有 flashback 的快照可能把同一個 key 讀兩次（列在讀取期間搬移、刪除再插入），重試的載入也可能多出筆數，所以允許短少 `floor(寫入筆數 × 0.0001)` 筆（不足 10,000 筆的表為 0，沒有固定下限，少一筆就拒絕），超過就拒絕換表；寫入筆數大於 0 而 shadow 為 0 筆一律拒絕（live 不動）；shadow 為空而 live 有資料也拒絕。**允許範圍內的短少不是零時不能直接當作正常**：它可能是合法的重複讀取，也可能是真的少了幾筆。短少筆數有三處可查：指標 `dse_shadow_count_shortfall_rows{table}`（最近一次檢查）、warn 日誌 `shadow holds fewer rows than the snapshot wrote`（含 table 與 job_id）、工作結果的 `shadow_shortfall_rows`（Full 與 DataInit）。**短少不為零時，換表後必須跑一次 Reconcile 或 DQ（`source_vs_raw_count` / `source_vs_raw_fingerprint`）確認為 `pass`**；有差異就依 4.3／4.4 處理，必要時在保留期內走 2.1.1 `RestoreBackup`。
   - 舊表會保留為 `raw.{table}__shadow` 達設定保留時數（`keep_old_hours`）；到期後由引擎自動刪除並寫入稽核（見 2.1.1）。
   - **禁止手動在 Doris 執行反向 `REPLACE WITH TABLE` 換回。** 手動 DDL 不經寫入閘門，換表當下正在寫入的批次會遺失；而且備份只含換表當時的資料，CDC 的 `applied_batch_id` 不會倒退，換表之後已套用的批次不會再套進換回來的表，raw 會永久缺這段變更。
   - 要換回請走 2.1.1 的 `RestoreBackup` 覆核作業。
   - 快照中途 worker 當機時，同一工作重試會從已讀完的區段續跑（增量表與 `Full`），見 4.1.1。

#### 2.1.1 RestoreBackup（換回 DataInit／Full 的備份表）

**適用情境**：DataInit 或 Full 換表後發現新表有問題，需在保留期間內換回舊表。

1. 進入 `/approvals`，選擇動作 `RestoreBackup`、目標表 `{table}`、原因，先「預覽影響」。預覽說明作業內容與目前 checkpoint 的批次；備份是否存在、換表時記錄的批次邊界（`applied_batch_id`，時間模式表也用同一個批次座標）與 log 是否仍保留所需範圍，都在執行時檢查，不符即拒絕（見第 3 點）。也可用 CLI：`dse tables restore-backup {table} --reason ...`（或 API `POST /api/v1/tables/{table}/restore-backup`）。
2. 另一位 `approver` / `admin` 核准後，引擎依序：取得該表獨佔寫入閘門 → `REPLACE WITH TABLE` 把備份換回正式表 → 從換表時記錄的批次邊界之後重播 log（等同 `Replay` 從 `applied_batch_id + 1` 開始；套用到備份已含的批次無害，raw 每個 key 保留最高 `__seq`）→ 釋放閘門。結果為「換表前快照 + 換表後所有批次」。
   - **batch_incr（增量）表**沒有 log 可重播：引擎在換表前先取得該表的 enumerator lease（期間不會有 BatchIncr 輪次），換回備份後把增量水位設成「換表時記錄的水位 − overlap」，再釋放 lease；之後的 BatchIncr 輪次會重讀這段時間以來所有變更的資料列。若換表時沒有記錄增量水位（BatchIncr 從未完成任何一輪），直接拒絕。注意 BatchIncr 看不到刪除：重建前已在來源刪除、但被重建清掉的資料列，會隨備份回來（跟沒有重建時一樣），之後跑一次 Full 才會清掉。
3. 系統會拒絕執行的情況：備份表已不存在或已過保留期（已過期刪除或已被 Purge）、找不到換表邊界紀錄（舊版引擎換的表，或 RestoreBackup 自己換出的表）、換表後來源 epoch 已改變（SwitchSource）、batch_incr 表沒有記錄增量水位、或 log 已被 purge 到邊界之後（`purge_guard` 的批次、serial 或時間界線，或該批次範圍的筆數與換表時不符）。此時只能重新執行 DataInit。
4. 稽核：申請、核准、執行結果都寫入 `dse_audit`；稽核寫入失敗時作業不執行（fail-closed）。
5. 備份到期：保留時數（`keep_old_hours`，未指定時用 worker 設定的保留時數）到期後，即使沒有手動建立 Purge 排程，表的 CDC stream 擁有者（增量表由 BatchIncr 輪次）約每 10 分鐘檢查一次並自動刪除到期備份（`__shadow` 與歸檔），每輪最多 4 個；每筆刪除前先寫 `backup-drop` 稽核紀錄，寫入失敗即不刪。

### 2.2 SwitchSource（來源切換：MFGA 與 MFGB 互換）

**適用情境**：Oracle MFGA 維護或故障，需將同來源群組（`mfg`）的同步表切換至 MFGB。

1. **前置檢查**：
   - 確認目標來源（如 `ora_mfgb`）與原來源屬同一 `source_group`，且網路、帳號與 `secret_ref` 皆已就緒。
   - 評估要採用「輕量切換（`epoch + 1` + 時間回捲重讀）」或「完整切換（搭配 `DataInit`）」。
2. **預覽與送審**：
   - 進入 `/approvals`，選擇動作 `SwitchSource`、目標表 `{table}`、參數（例如 `{"target_source": "ora_mfgb", "rewind_minutes": 10}`）與原因，先執行「預覽影響」再送出申請。
3. **覆核與執行**：
   - 另一位覆核人核准後，引擎依序：排空舊來源讀寫（write gate）→ 將 `epoch` 遞增 1 → 依回捲時間二分搜尋新來源的起始 `SERIAL_ID` → 切換表綁定並恢復 CDC（同 key 新世代 `__seq` 恆大於舊世代，確保順序不倒退）。
4. **驗證**：
   - 收到 `DSE-008`（SwitchSource 完成）通知後，於 `/`（總覽頁） 確認新來源的 `HW` 持續前進、`Lag` 回落，並排程跑一次 DQ 驗證。
5. **切換留下的 hole（Q56）**：
   - 新來源起點以下還沒提交的號碼會變成 hole，切換後短時間內 `dse_table_holes` 上升是正常的，起點是 0 時會看到一個從 1 開始的大 hole。
   - 從切換完成算起超過 `max_transaction_duration` 後，引擎會對這段範圍最後讀一次、套用讀到的資料，然後關閉 hole，並發出通知 `SwitchSource hole closed: {table}`，內容包含範圍、關閉前還開著的區段、最後一次讀到的筆數、切換時間與關閉時間；同一份紀錄存在該表 checkpoint 的 `switch_hole_audit`（保留最近 16 筆）。
   - 過了 `max_transaction_duration` 仍沒有這則通知：查 worker log 中的 `final read of the SwitchSource hole failed`，常見原因是新來源連不上或讀取逾時；引擎每一輪都會重試，排除來源問題後會自動關閉。
   - 一般 CDC 缺號不會被這條規則關閉，仍依 4.4 處理。
   - dse-pipeline 串流執行器已接上 Q56（`plan_switch` 產生 `switch_hole`，由 `CdcStreamJob` 執行），透過它切換的表同樣會關閉 hole 並發出這則通知。

### 2.3 Replay（重播 log 至 raw）

**適用情境**：修正資料轉換規則、補套先前遺漏區間、或驗證某時間點後的 CDC 套用結果。

1. **前置檢查（極重要）**：
   - 確認目標重播起點的資料仍在 Doris `log.{table}` 中（log 用 AUTO PARTITION，沒有 dynamic partition 自動刪除；資料只會被 `dse-purge-doris` 的 Purge 清掉，並受 `purge_guard` 保護）。
   - **檢查 `raw` 是否曾以 `TRUNCATE` / `DROP PARTITION` 清理過資料**：若 `raw` 曾分區清除，重播起點**不可早於被清除區間**，否則缺少 `__seq` 刪除標記會導致已刪除列「復活」。
2. **預覽與送審（主控台或 CLI）**：
   - CLI 預覽：`dse replay preview --table {table} --reason "{原因}" --params '{"from_batch": 1200}'`
   - 確認預覽摘要（高水位、缺號數、最後批次）無誤後送出：`dse replay submit --table {table} --reason "{原因}" --params '{"from_batch": 1200}'`
3. **覆核與驗證**：
   - 另一位覆核人透過主控台或 `dse approvals approve {id} --note "verified"` 核准。
   - 透過 `Jobs` 頁觀察套用進度，完成後跑一次 DQ 確認 `raw` 與來源一致。
4. **預估影響列數（GA-O8）**：預覽結果的 `replay_estimate` 是在 Doris `log` 目前 epoch 內做的有上限計數：`doris_log` 依批次範圍算，`oracle_cdc` 依序號範圍算（終點預設為高水位）。上限 1,000,000 列，達上限時 `capped = true`，代表「至少這麼多」。log 是 at-least-once，重複列會讓估計偏高，只能當規模參考。估計失敗時預覽照常顯示，只是沒有這個欄位。
5. **`oracle_cdc` 指定區間與只寫 log（GC-05）**：僅限序號擷取的表；時間擷取的表會被拒絕。
   - `{"mode":"oracle_cdc","from_serial":1200,"to_serial":1500}`：只重讀 `1200..=1500`，寫成新的 log 批次後套用到 raw，不倒轉串流 checkpoint。
   - `to_serial` 省略時預設為目前高水位；大於高水位會被拒絕。單次區間上限 10,000,000 個序號，每次讀 5,000 個（`chunk_serials`，上限 50,000）。
   - 加上 `"target":"log_only"`：只寫 log、不套用 raw。**表必須先暫停**，否則會被拒絕：執行中的串流每一步都會套用 applied batch 以上的所有 log 批次，replay 寫入的批次也會一起被套用。暫停期間可以檢查 log；要套用時，對那些批次做一次 `doris_log` Replay，或直接恢復串流（恢復後的第一次套用就會包含它們）。
   - 重播的批次 id 與 log id 都由該 worker 的共用 Snowflake 產生器發出（和串流同一個），批次 id 一定大於 checkpoint 的最後批次，不會與串流的 id 重複。
   - 表在等待 re-initialization（`DSE-016`）期間，Replay 與 Reconcile（包含排程觸發的）都會被拒絕，和 BatchIncr、Full 一樣；請先完成 DataInit 或 SwitchSource。
   - 沒有 `to_serial` 也沒有 `log_only` 時，行為和以前一樣：倒轉串流重讀。

### 2.3.1 變更 raw 分區

1. 修改表的 `layout.raw_partition`：可在主控台編輯表（`/tables/{name}/edit`），也可透過 API 或設定匯入。這是 identity 等級的變更，會以 `UpdateTableIdentity` 送出雙人覆核申請（見 `docs/system-guide.md` 的「實體配置」）。
   - 這項變更不會設定 re-initialization 標記（`DSE-016`），因為它不影響讀取位置，所以串流會照常運作。只有 `source`、`mode`、`src_table`、`cdc_table`、`uk_cols`、`number_overrides` 會設定這個標記（`dse_core::identity::REINIT_FIELDS`）。
2. 核准後 raw 表不會立即改變；`ensure` 會回報「raw partition (applied by the next DataInit)」。
3. 送出並核准一次 `DataInit`。這次 DataInit 依設定的 DDL 建立 shadow，而不是 `LIKE` live；worker 日誌會有一條 warn。swap 後 raw 就是新的分區方式，舊表依 `keep_old_hours` 保留。

### 2.4 Purge（資料保留清理）

**適用情境**：清理已超過保留天數且安全落盤的 Oracle CDC 歷史資料、或調整 Doris `log` / `raw` 保留窗口。

1. **前置檢查**：
   - 確認該來源下所有同步表的 `HW` 與 `Holes` 安全低水位皆已高於欲清理區間，且無未決的可疑缺號（`Suspect Holes = 0`）。
   - 若清理 Oracle CDC 表，確認 DBA 已授予 `TRUNCATE PARTITION`（建議）或 `DELETE` 權限。
2. **預覽與送審**：
   - 於 `/approvals` 選擇 `Purge`，帶入目標表／來源與清理條件（例如 `{"layer": "oracle_cdc", "before_time": "2026-11-01T00:00:00Z", "method": "truncate_partition"}`），預覽後送出雙人覆核。
3. **覆核與驗證**：
   - 覆核執行完成後會收到 `DSE-009`（Purge 完成）告警，確認空間釋放且同步 `HW` 正常推進。

### 2.5 RenameMetaColumns（中繼資料欄位更名）

**適用情境**：既有同步表需依企業命名規範調整中繼資料實體欄位名（如將 `__serial_id` 更名為 `dse_sid`）。

1. **規則確認（Doris 4.1.5 實測限制）**：
   - `cdc_date`（`log` 層分區鍵）為 **creation-only**，建表後不可更名，系統會於預覽階段直接拒絕。
   - 其餘 21 個中繼資料欄位（包含 `seq`，Doris 4.1.5 會自動同步更新 `function_column.sequence_col`）皆可更名。
   - 新名稱必須符合 Doris 識別字規則、不可使用 `__doris_` 前綴、不可與其他中繼欄位或來源欄位（`uk_cols`、`seq_column`、`source_columns`）撞名。
   - 若僅需調整**未來新建表**的預設命名，請改至 `/meta` 或執行 `dse meta set-profile`，不需更名既有表。
2. **預覽與送審（主控台或 CLI）**：
   - 主控台：前往 `/tables/{name}/meta` → 點擊「預覽更名（Preview Rename）」輸入覆寫（每行 `key=new_name`）與原因 → 檢視 `vN -> vN+1` 差異表 → 點擊「送出雙人覆核」。
   - CLI：
     - 預覽：`dse meta rename {table} --set serial_id=dse_sid --reason "{原因}" --preview`
     - 送審：`dse meta rename {table} --set serial_id=dse_sid --reason "{原因}"`
3. **覆核與驗證**：
   - 另一位覆核人核准後，系統於獨佔寫入閘門下執行 `ALTER TABLE ... RENAME COLUMN`、帶上 `COMMENT 'dse:meta=<key>'`、重建 `raw_v`、遞增 `meta_columns_version`，並將新版本寫入不可變的 `dse_meta_column_revision`。
   - 執行 `dse meta show {table}` 與 `dse meta history {table}` 確認版次與實體欄位名已生效，並確認 `raw_v` 查詢不含中繼資料欄位。

#### 2.5.1 補上缺少的 log 欄位（`cdc_rowid`）

**適用情境**：log 表建立於 `cdc_rowid` 欄位出現之前，要改用 `time` 抓取模式。log 表缺欄位時，切換 `time` 模式的前置檢查（`TableDdl::require_optional_log_columns`）與寫入都會拒絕，錯誤訊息會指到這個作業；系統**不會**自動改表。

1. 送審：`dse meta add-missing {table} --reason "{原因}"`（API：`POST /api/v1/meta/tables/{name}/add-missing`，body 為 `{"overrides":{},"reason":"…"}`）。這是同一個 `RenameMetaColumns` 作業，參數 `target = "add_missing"`，走同一套雙人覆核。
2. 另一位覆核人核准後，系統在該表的獨佔寫入閘門下，對 log 表執行 `ALTER TABLE … ADD COLUMN <cdc_rowid> VARCHAR(32) NULL COMMENT 'dse:meta=cdc_rowid'`。執行前先確認 log 表是 light schema change（`SHOW CREATE TABLE` 有 `"light_schema_change" = "true"`），否則拒絕執行，避免改寫資料。然後遞增 `meta_columns_version` 並寫入 `dse_meta_column_revision`（名稱不變）。`raw` 與 `raw_v` 不動。
3. 可重複執行：欄位已存在就什麼都不做；當機後重送同一個申請，會辨識為已套用，只補發佈修訂。
4. 驗證：`dse meta history {table}` 看到新版次；`TableDdl::ensure` 回報乾淨（沒有 `missing column`）。

### 2.6 身分欄位變更（`UpdateTableIdentity`）與重新初始化

**適用情境**：要改一張已在同步的表的 `source`、`mode`、`src_table`、`cdc_table`、`uk_cols`、`seq_column` 或 `number_overrides`。這些欄位是「身分層級」，一個人不能直接改，要走雙人覆核（主控台 `/tables/{name}/edit`、`dse tables identity-change {name} --set FIELD=VALUE --reason "…"`，或 `POST /api/v1/tables/{name}/identity-change`）。

**為什麼要重新初始化**：checkpoint 的高水位（hw）是「舊的」queue table、來源或模式裡的位置。換了 `cdc_table` 之後新 queue table 的 `SERIAL_ID` 從 1 開始，如果從舊 hw 繼續讀，所有 `SERIAL_ID <= 舊 hw` 的變更都會被跳過（資料遺失）。換模式時，增量模式的 `__seq` 是微秒時間戳，遠大於同一世代的 CDC serial，舊模式的列會在 raw 裡蓋過新列。所以核准後**不能**從舊 checkpoint 繼續。

**核准時系統做什麼**：核准時，新設定和一個重新初始化標記（表設定裡的 `reinit` 欄位，狀態 `required`）在**同一次寫入**存進去，不會出現有新身分卻沒有標記的狀態。只要標記是 `required`：

- 該表的 CDC stream 會自動暫停，不讀任何資料，也不會從舊 hw 繼續，並發出一次 `DSE-016`（critical）告警。
- `BatchIncr`、`Full`、`Replay`、`Reconcile`（包括排程的）會被拒絕，錯誤訊息帶 `DSE-016`。它們會拿新的 queue table 對舊世代的 log，結果不可信。
- 改設定的一般操作（調 `max_wait_ms`、暫停 / 恢復、匯入設定）都會保留標記。只有 DataInit 或 SwitchSource（見下表）能清掉它。
- 標記被清掉之前又核准了一次身分變更：欄位會累加，以最新的 `source` 為準。如果 DataInit 已經重設過位置，標記會回到 `required`。

**各欄位的處理方式**：

| 變更的欄位 | 需要重新初始化 | 怎麼解除 |
|---|---|---|
| `cdc_table` | 是 | DataInit |
| `src_table` | 是 | DataInit |
| `mode` | 是 | DataInit |
| `source`（只改這一個） | 是 | DataInit，或 SwitchSource 到新來源（SwitchSource 會開新世代並往回重讀一段） |
| `source` 加上其他欄位 | 是 | DataInit（SwitchSource 會被拒絕） |
| `uk_cols`、`number_overrides` | 是 | 先重建 raw 表（見下方說明），再跑 DataInit |
| `seq_column` | 否 | 不需要（不影響讀取位置） |
| `cdc_capture.*` | 否 | 有自己的重新建立基準流程（第 7 章、`docs/cdc-time-capture.md`） |

**DataInit 怎麼解除**（`run_data_init`）：

1. 先以控制作業（`OpRequest::Reinit`，由 stream 的擁有者執行）重新載入表的設定，然後在設定的來源上開新世代（epoch + 1），位置清空：`hw = 0`、沒有缺號、沒有增量水位、沒有 rewind barrier。只保留 batch id 計數器和 switch-hole 稽核紀錄。新世代的每個 `__seq` 都大於舊世代的，所以舊模式或舊來源的列不可能蓋過新列。
2. 標記改成 `position_reset`，stream 恢復，從新 queue table 的第一筆開始讀（包括 `SERIAL_ID <= 舊 hw` 的列）。
3. DataInit 照常用快照重建 raw 並換表。成功後才清除標記。DataInit 失敗時標記留在 `position_reset`，重送 DataInit 即可（新的工作編號也可以；位置不會再重設一次，成功後清除這個標記）。只有重設時讀到的那個標記會改成 `position_reset`：重設期間又核准了一次變更（即使是同一個欄位），標記會留在 `required`，要再跑一次 DataInit。

**`uk_cols` 與 `number_overrides`**：

- `uk_cols` 就是 raw 表的 `UNIQUE KEY`。欄位必須存在、不可重複、必須是 `NOT NULL`，而且要對到主鍵、unique constraint 或 unique index，否則 bootstrap 會拒絕並說明原因。沒設 `uk_cols` 時用主鍵。
- `number_overrides` 是每個欄位的 `NUMBER` / `FLOAT` 對應，例如 `{"QTY":{"kind":"decimal","precision":38,"scale":18}}`，`kind` 可以是 `int64`、`decimal`、`float64`。沒設時，沒有精度的 `NUMBER` 對應 `DECIMAL(38,10)`。CLI 用 `--set 'number_overrides={…}'`，空值會清掉全部覆寫。
- server bootstrap、worker 載入、mirror 與 DQ 都透過同一個函式（`SyncTableConfig::schema_options`、`table_spec_for_config`）解析，所以每個地方用的 key 都一樣。
- **既有 raw 表不會被改**：如果既有 raw 表的 `UNIQUE KEY` 和 `uk_cols` 不同，或有覆寫的欄位型別不同，bootstrap（包括 DataInit 的重新載入）會拒絕，錯誤訊息會指到本節。DataInit 的 shadow 表是 `CREATE TABLE … LIKE` 正式表，所以光跑 DataInit 改不了 key。處理步驟：核准變更 → 確認 stream 已暫停（`DSE-016`）→ DBA 把 raw 表改名（建議，留作回滾）或刪除 → 送審 DataInit。DataInit 第一步會重新載入表的設定，bootstrap 會用新的 layout 建立 raw 並重建 `raw_v`，之後照常從快照重建。
- 升級注意：以前的版本會忽略 `uk_cols`。升級後，如果某張表設定的 `uk_cols` 和它實際的 raw key 不同，bootstrap 會用上面的錯誤拒絕載入這張表，不會偷偷換 key。請把 `uk_cols` 改回實際的 key（走覆核），或照上面的步驟重建。

**驗證**：`DSE-016` 不再出現；`/overview` 顯示新世代的 `HW` 在前進；跑一次 DQ（`source_vs_raw_count`）。

**對應的測試**（Tier 0，`scripts/check.sh`）：`dse-pipeline/tests/fake_pipeline.rs` 的 `cdc_table_change_never_resumes_from_the_old_high_watermark`、`source_only_identity_change_is_resolved_by_switch_source`；`dse-server/tests/identity_approval.rs` 的 `approved_position_changes_require_reinitialization`；`dse-core` 的 `identity` 單元測試；`dse-source-oracle` 的 key 解析測試；`dse-pipeline` 的 `identity_layout_tests`；`dse-sink-doris` 的 `unique_key_is_parsed_from_show_create_table`；`dse-cli` 的 `identity_sets_parse_number_overrides_and_uk_cols`。

---

## 3. 告警代碼對照表（`DSE-001` ~ `DSE-017`）

所有系統告警皆定義於 `dse-ops` 的統一目錄，可於主控台 `/notifications` 或 `GET /api/v1/alerts/catalogue` 查閱，並透過 Webhook（帶 `X-Dse-Signature` HMAC-SHA256 簽章與 `X-Dse-Alert-Code` / `X-Dse-Severity` 標頭）或 SMTP（STARTTLS）送出。設定新通道後請務必點擊「發送測試告警（Send Test Alert）」（免覆核、會寫入 `notification.test` 稽核）驗證端對端連通。

| 代碼 | 預設等級 | 名稱 | 觸發條件 | 常見原因 | 建議處置步驟 |
|---|---|---|---|---|---|
| `DSE-001` | `critical` | 資料品質比對異常（DQ Diff） | DQ 排程檢查 `source_vs_raw_count`、`source_vs_raw_fingerprint` 或 `cdc_vs_log` 回報 `diff`；或時間擷取表的對帳發現 log 缺少的已結算列超過修補上限（`MAX_TIME_REPAIR_ROWS`，主旨 `needs DataInit`） | 遺漏補抓、異常中斷後未重套、來源表直接被繞過 trigger 修改 | 依第 4.3 節排查；確認非延遲後決定 Reconcile、Replay 或 DataInit |
| `DSE-002` | `warning` | CDC 可疑缺號逾時（Suspect Hole） | 某 `SERIAL_ID` 缺號停留超過 `hole_suspect_after`（預設 1 小時）；每個缺號只通知一次（缺號縮小仍算同一個），主旨帶缺號範圍，所以同一張表的不同缺號各自通知 | Oracle 長交易未 commit、交易 rollback 留下永久空號、或 trigger 異常 | 依第 4.4 節查 Oracle `V$TRANSACTION` 並確認是否為 rollback 空號 |
| `DSE-003` | `warning` | 同步延遲超過門檻（Lag Over Threshold） | 串流的涵蓋點（coverage point）落後超過 600 秒（時間擷取表看 `dse_cdc_time_lag_seconds`）；每次超過只通知一次，延遲降到門檻一半以下後才會再通知；可疑缺號（每 15 分鐘才重讀一次，例如 rollback 留下的永久空號）不算延遲。Prometheus 端另看 `dse_table_lag_seconds`（見 3.1） | 來源大批量寫入、Doris compaction 壓力、Reader 副本不足或卡住 | 檢查 `/`（總覽頁）、`Jobs` 佇列深度與 Doris BE 負載；必要時擴容或檢查 AIMD 退避 |
| `DSE-004` | `critical` | 寫入閘門排空逾時（Write Gate Drain Timeout） | `DataInit` / `SwitchSource` / `RenameMetaColumns` 申請獨佔寫入閘門時無法於期限內排空既有寫入；或 worker 優雅停機（`worker_shutdown`）排空進行中工作逾時 | 長時間執行的 Doris Stream Load / Apply SQL、殭屍 pod 持有未過期租約、或停機寬限期不足 | 依第 4.2 節排查卡住的 reader 或 lease，排除阻塞後再重試；停機逾時則檢視 `DSE_WORKER_SHUTDOWN_DEADLINE_SECS` 與 Doris/Oracle 延遲 |
| `DSE-005` | `warning` | AIMD 退避達下限暫停（AIMD Floor Pause） | Doris 寫入過載，兩種情況：① 回報 `MEM_LIMIT_EXCEEDED`，AIMD 批次縮到下限重試仍失敗，表自動暫停（冷卻後自動恢復，次數多了要手動恢復），暫停期間 `dse_oom_paused{table}` 為 `1`；② 回報 `-235`（too many versions），串流不縮批也不暫停，改用較長的退避（2 秒起、最多 60 秒）等 compaction 追上，連續出錯只通知一次 | Doris BE compaction 落後、tablet 數過少、或同時寫入過多表 | 檢查 Doris BE compaction score 與磁碟 I/O；可調大單表 `max_wait_ms`（200 ms～60 秒，預設 2000 ms）或全域 `DSE_PIPELINE_MAX_WAIT_MS` 減少小批次版本數，待 Doris 壓力緩解後恢復表同步 |
| `DSE-006` | `warning` | 工作租約遺失（Lease Lost） | CDC 串流的表租約續約失敗或被更高 fencing token 接手；或 worker 的工作租約續約被拒（`StaleToken`、找不到）。每次遺失都會累加 `dse_worker_lease_lost_total`；續約途中剛好完成或交出的工作項目不算遺失 | Pod 遭遇 OOM / GC 停頓 / 網路瞬斷、PG 或 K8s API 短暫逾時 | 檢查 `/cluster` 確認新 pod 已接手；若頻繁發生，檢查 pod 資源上限與網路延遲 |
| `DSE-007` | `critical` | DataInit 初始化失敗（DataInit Failure） | `DataInit` 建表、平行抽數、追平或換表任一步驟失敗（另一個作業正持有該表而回 `Busy` 時會重試，不通知；主旨帶工作編號，重新送審的新工作失敗會再通知） | Oracle 連線中斷、Doris 磁碟滿、型別轉換錯誤或權限不足 | 確認正式 `raw` 表未受影響；檢視錯誤日誌與 `dse_audit`，修復後清理殘留 `__shadow` 再重新送審 |
| `DSE-008` | `info` | SwitchSource 來源切換完成 | SwitchSource 工作完成時通知一次（同一次切換的重試在 5 分鐘內去重）；切換留下的 hole 在 `max_transaction_duration` 後關閉時，另有一則 `SwitchSource hole closed` | 計畫性或故障切換完成 | 確認 `/`（總覽頁） 新來源 `HW` 正常推進並執行一次 DQ 驗證 |
| `DSE-009` | `info` | Purge 資料清理完成 | 排程或手動 Purge 作業完成 | 定期保留窗口清理 | 留存紀錄，必要時檢視清理筆數與磁碟水位 |
| `DSE-010` | `warning` | 高風險作業待雙人覆核（Approval Pending） | 有新的 `DataInit` / `SwitchSource` / `Replay` / `Purge` / `RenameMetaColumns` / `RestoreBackup` / `UpdateTableIdentity` 申請單進入 `Pending` | 操作員於主控台或 CLI 送出高風險變更 | 另一位 `approver` / `admin` 登入 `/approvals` 檢視影響預覽並核准或駁回 |
| `DSE-011` | `warning` | 資料品質比對無法判定（DQ Inconclusive） | DQ 檢查回報 `inconclusive`：沒有比對到任何資料（例如 `cdc_vs_log` 時 CDC 表是空的），所以不算通過 | CDC 表映射錯誤或來源已清空、比對窗口內沒有資料、指紋設定不符 | 看告警詳情的 `summary` 原因；依第 4.3 節確認 CDC 表映射與指紋設定後重跑檢查，確認來源真的沒有資料時才可忽略 |
| `DSE-012` | `critical` | 工作項目執行失敗（Work Item Failed） | Worker 的工作項目最終失敗（不再自動重試）時，worker 直接送出這則告警，同時累加 `dse_worker_work_items_failed_total`；另外，CDC 串流步驟出錯（`-235` 除外，見 `DSE-005`）時以 `warning` 等級送出，串流會自動重試，同一段連續出錯期間每種錯誤只通知一次 | 單一作業執行失敗（Oracle/Doris 錯誤、權限不足或參數無效） | 依第 1.2 節於 `/jobs` 檢視失敗項目與錯誤詳情，排除原因後重新送審或重試 |
| `DSE-013` | `critical` | 時間擷取佇列列被刪除（Time Capture Rows Deleted） | 時間擷取（`cdc_capture.mode = time`）的結算掃描發現某個時間桶在 Oracle 佇列表的列數少於已寫入 log 的列數 | 有人在結算窗口內刪除佇列列（含 purge 腳本）、`ALTER TABLE ... MOVE` / `SHRINK SPACE` 改變了 ROWID | 該表的時間擷取已暫停；確認佇列表沒有被刪除或搬移，必要時用 DQ 比對 raw 與來源；排除原因後依 `docs/cdc-time-capture.md` 重新建立基準 |
| `DSE-014` | `critical` | 時間擷取資料庫時鐘倒退（Time Capture Clock Stepped Back） | 探測時資料庫時鐘低於時間擷取高水位 `hw_ts` 超過 `settle_window / 2`（不帶時區的欄位再加一小時） | 資料庫時鐘曾往前跳又被校正（NTP 設定錯誤、手動改時間），`hw_ts` 跟著跑到前面 | 該表的時間擷取已暫停；確認資料庫時鐘正確後重新建立基準（rebaseline），擷取會從偵測當時的時鐘往前一個結算窗口重新開始 |
| `DSE-015` | `warning` | 時間擷取 `__seq` 平手（Time Capture __seq Tie） | 同一批 log 裡同一個 key 有多筆變更的 `__seq` 完全相同 | 沒有 `CDC_SCN` 而 created-at 精度不到微秒（`DATE`、`TIMESTAMP(3)`，且設了 `accept_tied_order_risk`），或同一微秒內的兩次變更 | 已用佇列 ROWID 固定順序（可重現，但不一定是交易順序）；看 `dse_cdc_time_seq_ties_total`；根本解法是把 created-at 改成 `TIMESTAMP(6)` 或加上 `CDC_SCN` |
| `DSE-016` | `critical` | 身分欄位已變更，需重新初始化（Re-initialization Required） | 核准的 `UpdateTableIdentity` 改了 `source`、`mode`、`src_table`、`cdc_table`、`uk_cols` 或 `number_overrides` | 計畫性的身分變更（換 queue table、換來源、換模式、換 key） | 該表的 CDC stream 已暫停，不會從舊高水位繼續；依第 2.6 節送審 DataInit（只改 `source` 時也可用 SwitchSource），完成後自動恢復 |
| `DSE-017` | `critical` | Key reconcile 大量刪除防護（Key Reconcile Mass-Delete Guard） | batch_incr 表的 `key_reconcile` 發現 raw 有、Oracle 沒有的 key 超過 `key_reconcile.mass_delete_max`（預設 10,000）或超過該切片 key 數的 `mass_delete_per_mille`（預設 5%，且多於 100 個）；切片沒比完（unresolved）時，以已比對葉段的候選比例推估全片後再比同樣門檻；或已比對的葉段兩個方向都大量不符（raw 多、Oracle 也多，疑似連錯來源） | 來源表被清空或大量刪除、表設定連到錯的來源或錯的表、Oracle 端資料搬移 | 本次**沒有寫入任何刪除**，游標停在同一片，下次排程會再比一次。先在 Oracle 確認那些 key 真的被刪除（不是連錯來源）；確認後跑 Full 重建，或確認是預期的大量刪除後暫時調高門檻再跑 `key_reconcile`。見第 9 節 |

引擎與 pipeline 送出的告警帶結構化的種類（`dse_core::alert::EngineAlert`，含 `DSE-016`、`DSE-017`），worker 依種類決定代碼與等級，不再從主旨文字猜測；`dse-worker` 的單元測試 `alert_routing_tests` 逐項比對本表的代碼與等級，也比對本表的預設等級和 `dse-ops` 目錄一致（唯一例外是上面說的 CDC 串流步驟出錯，以 `warning` 送出 `DSE-012`）。只有文字的通知，主旨以 `[DSE-nnn] ` 開頭時用該代碼與目錄的預設等級，其他一律當成 `DSE-012`（warning）。worker 對相同代碼、表與主旨的告警 5 分鐘內只送一次；`DSE-002` 的主旨帶缺號範圍、`DSE-003` 的主旨帶發生時間，所以不同的缺號與每一次延遲超標都會通知。

### 3.1 Prometheus 告警（Helm `monitoring.prometheusRule`）

上表是引擎自己送出的通知。另外，Helm chart 可產生 `PrometheusRule`（`monitoring.prometheusRule.enabled=true`，預設關閉），在 Prometheus 上依匯出的指標判斷。要讓 worker 的告警生效，也要開 `monitoring.podMonitor.enabled`（抓 worker health port 上的 `/metrics`）。門檻都是 values，預設值依 300 表基準（`docs/bench/scale-300-oracle8-2026-12-18.md`）推得，說明寫在 `values.yaml` 的註解裡；上線後請用目標叢集的規模測試結果重新設定。Helm 的 PrometheusRule 共 21 條（`coordination.mode=k8s` 時；其他模式沒有 `DseLeaderMissing`，為 20 條）。告警名稱同步列在 `dse-ops` 的 `PROMETHEUS_ALERTS`，單元測試會檢查兩邊一致、且只用到實際匯出的指標（獨立規則檔 `deploy/monitoring/prometheus-rules.yaml` 另外包含 4 條非 Helm 規則，見第 3.2 節）。

| 告警 | 等級 | 對應代碼 | 條件（預設） | 處置 |
|---|---|---|---|---|
| `DseTableLagHigh` | `warning` | `DSE-003` | `dse_table_lag_seconds` 大於 600 s 持續 15 分鐘（基準端到端最大值 226 s） | 用 1.4 節的階段耗時找出慢的階段；看 WorkQueue 深度、Doris BE 負載 |
| `DseTableStuck` | `critical` | `DSE-003` | 1 小時內 lag 從未低於 3600 s 持續 5 分鐘，即這段時間沒有套用任何批次 | 先確認來源表是否真的沒有變更（安靜的表加進 `stuckExcludeTables`）；有變更時檢查該表是否被暫停、`/cluster` 上是否有 worker 持有它的租約、worker log 是否有重複錯誤 |
| `DseSuspectHoles` | `warning` | `DSE-002` | `dse_table_suspect_holes` 大於 0 持續 30 分鐘 | 依 4.4 節處理；切換來源後的 hole 會在 `max_transaction_duration` 後自動關閉，不在此列 |
| `DseTableHolesHigh` | `warning` | | `dse_table_holes` 大於 100 持續 15 分鐘 | 總未補齊缺號數過高（缺號回補停滯或大量並發長交易）：查 worker log 與 Oracle `V$TRANSACTION`（見 4.4 節） |
| `DseTimeCaptureUnsettledBuckets` | `warning` | | `dse_cdc_time_unsettled_buckets` 大於 0 持續 `suspectHolesFor`（與 `DseSuspectHoles` 相同） | 時間擷取的桶連續多輪掃描都沒結算：查晚提交的交易與 sweep log（docs/cdc-time-capture.md 第 7 節） |
| `DseTimeCapturePaused` | `critical` | `DSE-013`（涵蓋 `DSE-013` / `DSE-014`） | `dse_cdc_time_paused` 大於 0 持續 1 分鐘 | 時間擷取串流已暫停：結算窗內 Oracle 佇列列數少於帳本（`DSE-013`），或資料庫時鐘遠落後 `hw_ts`（`DSE-014`）；查 purge／DDL 或 NTP 時鐘活動後依 docs/cdc-time-capture.md 7.4 重設基準 |
| `DseLeaderSnapshotLoading` | `critical` | | `dse_leader_snapshot_loading` 大於 0 持續 `leaderSnapshotLoadingFor`（預設 2 分鐘） | 已選出 leader 但仍在讀佇列快照，派工關閉：依下方 DseLeaderSnapshotLoading 步驟處理 |
| `DseSplitFailures` | `warning` | `DSE-005` | 單一 worker 15 分鐘內 split 失敗超過 3 次（基準 0 次） | 查 worker log 的 Oracle 或 Doris 錯誤；Doris 寫入過載時看 `DSE-005` |
| `DseEnumeratorLeaseLost` | `warning` | `DSE-006` | 15 分鐘內所有 worker 合計遺失超過 5 個表租約 | 查 PG 延遲與連線數（`DSE_PG_MAX_CONNECTIONS`）、worker CPU 是否被限流導致續約來不及 |
| `DseWorkerHeartbeatStale` | `critical` | `DSE-006` | 某 worker 的 `dse_worker_heartbeat_age_seconds` 大於 60 s 持續 2 分鐘 | 該 worker 連不到協調層；查 PG 或 K8s API；它的表會在租約到期後由其他 worker 接手（基準約 40 s） |
| `DseWorkerMissing` | `critical` | | 回報指標的 worker 數少於 `minWorkers`（預設 `worker.replicas`，開 KEDA 時為 `keda.minReplicaCount`）持續 5 分鐘 | `kubectl get pods` 看是否 CrashLoop、OOMKilled 或被驅逐；也可能是 PodMonitor 沒被 Prometheus 選到 |
| `DseServerMetricsAbsent` | `critical` | | 5 分鐘內沒有任何 dse-server 指標 | dse-server 掛了或沒被抓取；此時表層級的告警也無法觸發，優先處理 |
| `DseOraclePermitWaitHigh` | `warning` | | `oracle_permit_wait` p95 大於 45 s 持續 15 分鐘（基準 p95 約 29 s） | Oracle 讀取名額不足：Oracle 有餘裕時調高 `DSE_WORKER_ORACLE_CONCURRENCY_LIMIT`（同時是每個來源全叢集的上限，加 worker 沒有效果） |
| `DseDorisWaitVisibleHigh` | `warning` | `DSE-005` | `wait_visible` p95 大於 5 s 持續 15 分鐘（基準 p95 約 2 s） | Doris publish 變慢：查 BE 負載、compaction 積壓、FE 交易數 |
| `DseSwitchHoleNotClosed` | `warning` | | `dse_switch_hole_open_seconds` 大於 `maxTransactionDurationSeconds` 加 `switchHoleMarginSeconds`（預設 3600 + 900 s）持續 5 分鐘 | 依 2.2 節第 5 步：看 `dse_switch_hole_close_failures_total` 與 worker log 的 `final read of the SwitchSource hole failed`，排除新來源連線問題後引擎會自動重試關閉；`maxTransactionDurationSeconds` 要和該來源群組的 `max_transaction_duration` 一致 |
| `DseLeaderMissing` | `critical` | `DSE-006` | 只在 `coordination.mode=k8s` 產生：所有 worker 的 `dse_leader{mode="k8s"}` 總和為 0（或沒有任何 worker 回報）持續 2 分鐘（`leaderMissingFor`；正常選主在一個 lease 週期 15 s 內完成） | k8s 模式下租約、WorkQueue 與 checkpoint 都由 leader 提供，沒有 leader 時分派停止。`kubectl get lease <coordination.k8s.leaseName>` 看持有者與更新時間；查 worker log 的選主錯誤、K8s API 是否可達、worker 的 ServiceAccount 是否仍能更新 Lease |
| `DseDqDiff` | `critical` | `DSE-001` | 某表某檢查最近一次的 `dse_dq_status` 為 2（diff） | 與引擎送出的 `DSE-001` 相同；依 4.3 節排查 |
| `DseDqInconclusive` | `warning` | `DSE-011` | 某表某檢查最近一次的 `dse_dq_status` 為 4（inconclusive） | 與引擎送出的 `DSE-011` 相同；確認 CDC 表映射與指紋設定後重跑檢查 |
| `DseKeyReconcileMassDeleteGuard` | `critical` | `DSE-017` | 一天內 `dse_key_reconcile_guard_trips_total` 有增加 | 與引擎送出的 `DSE-017` 相同；依第 11 節處理 |
| `DseReconcileWatermarkGuardTripped` | `critical` | | 一小時內 `dse_reconcile_watermark_guard_trips_total` 有增加 | Reconcile 的硬性防護拒絕存浮水印：新浮水印會越過仍缺少、未解決、待處理或有未結缺號的序號，資料可能尚未對帳完成（浮水印維持舊值，下次排程會重跑，不會漏掉）。查 worker 日誌 `reconcile watermark would pass an unverified serial`，手動跑一次 Reconcile 並對該表跑 DQ（第 4.3 節）；反覆觸發代表對帳邏輯或資料有問題，保留日誌並回報，不要手動改浮水印 |
| `DseReconcileRecheckCapped` | `warning` | | 一小時內 `dse_reconcile_recheck_capped_total` 持續增加（`for: 1h`） | Reconcile 以日期剪裁後回報缺少的 key，需要不剪裁再查 log 確認，查詢次數達上限（4 次）而中止：本次標為截斷、未確認的 key 不入佇列、浮水印不越過它們，下次會從原處再試。常見原因是缺口很大或 `CREATED_AT` 嚴重亂序：查該表的 Reconcile 結果與 `dse_reconcile_recheck_capped_total`，先排除大缺口（例如 Oracle 或 Doris 中斷），再用有範圍的 Reconcile／Replay 補，持續發生時考慮 DataInit |
| `DseWriteGuardLost` | `warning` | `DSE-004` | 15 分鐘內 `dse_write_guard_lost_total` 加 `dse_stale_token_total`（各 site 合計）增加超過 2 | 寫入名額續約失敗或寫入被 fencing 拒絕（`guarded_write`：直接寫 raw 在 load 前被拒或 2PC 在 commit 前 abort；`cdc_apply`：CDC 套用沒送出；`checkpoint_save`：checkpoint 被 fencing 擋下）。這些寫入會自動重試；持續增加時依 4.2 節查 PG 延遲與 `DSE_PG_MAX_CONNECTIONS` |

`dse_write_guard_lost_total`、`dse_stale_token_total{site}`、`dse_switch_hole_open_seconds{table}`、`dse_switch_hole_close_failures_total{table}`、`dse_dq_status{table,check}` 由 `dse-engine` 記錄、隨 worker 的 `/metrics` 輸出；表層級的兩個只列出在該 worker 上執行串流的表，hole 關閉後 `open_seconds` 就消失。switch hole 由 `CdcStreamJob` 回報，dse-pipeline 串流執行器也已接上 Q56，所以經由它切換的表一樣會出現這兩個指標。

`dse_leader`、`dse_leader_term` 與 `dse_leader_snapshot_loading` 隨 worker 的 `/metrics` 輸出，含 `mode="k8s"` 或 `mode="s3"`。最後一個指標為 1 表示已選出 leader，但仍在讀取佇列快照。正常的派工寬限期不會觸發此指標。

**DseLeaderSnapshotLoading（預設持續 2 分鐘）**

1. 確認告警的協調模式及 leader worker。查該 worker 日誌中的 `loading leader snapshot failed` 或 `restoring leader snapshot failed`，保留錯誤與任期資訊。
2. 驗證 metaStore 的連線、憑證、權限和儲存空間。依 [部署指南](deploy.md) 確認實際後端以及 `.dse-meta-leader-snapshot` 所在位置，尤其是 S3 的 metadata prefix。升級後若此紀錄尚未建立，leader 會查詢舊版 StateStore 的 `.dse-leader-snapshot` 或 ConfigStore 的 `coord:leader_snapshot`。恢復存取後 leader 會自動重試。
3. 若快照確實損毀，先保留原紀錄並停止協調端的寫入，從最近的可信備份還原快照及同一套 metaStore 的已完成工作封存紀錄。還原舊快照可能漏掉已確認的工作或完成紀錄，需用核准、稽核和工作歷程釐清這段差異，再恢復派工。刪除快照或任意重設 Lease 會破壞這些證據。
4. 等待 leader 載入快照並通過寬限期。確認指標回到 0、待辦工作重新分派，且已完成的單次工作未再次執行。

Grafana 儀表板：`monitoring.grafanaDashboard.enabled=true` 會產生帶 `grafana_dashboard: "1"` 標籤的 ConfigMap（`dse-overview.json`），內容包括各表 lag 與缺號、各階段 p95 與平均、吞吐量、失敗（含寫入閘門 guard 失效、StaleToken、SwitchSource hole 開啟時間與關閉失敗）、資料品質（各表各檢查最近一次的 `dse_dq_status`）、K8s 選主（leader 數、term 與各 pod 是否為 leader）、PG 協調（以 `control_read`、`checkpoint_write`、`doris_gate_wait` 代表，另有需要 postgres_exporter 的面板）、worker 資源（cAdvisor 的 `container_*` 指標）。

### 3.2 獨立監控資產對應（`deploy/monitoring/`）

非 Helm 環境可直接套用 [prometheus-rules.yaml](../deploy/monitoring/prometheus-rules.yaml)（`coordination.mode=k8s` 時再加上 [prometheus-rules-k8s.yaml](../deploy/monitoring/prometheus-rules-k8s.yaml)，內含只在 k8s 模式有意義的 `DseLeaderMissing`；pg／local 不要套用，否則會一直誤報）與 [grafana-dashboard.json](../deploy/monitoring/grafana-dashboard.json)（Tier 0 單元測試 `scripts/tests/test_monitoring_metrics.py` 會在 `scripts/check.sh` 驗證所有指標名稱與程式碼匯出一致）。獨立規則檔除了包含第 3.1 節的全部 19 條規則外，另額外包含 4 條非 Helm 規則（`DseWriteGateStall`、`DseAimdBackoffFloor`、`DseWorkerShutdownTimeout`、`DseWorkItemsFailed`）。各告警對應的既有處置章節如下：

| 告警名稱 | `dse_code` 標籤 | 對應處置章節 |
|---|---|---|
| `DseDqDiff` / `DseDqInconclusive` | `DSE-001` / `DSE-011` | 第 4.3 節（DQ / Reconcile 差異排查） |
| `DseSuspectHoles` | `DSE-002` | 第 4.4 節（Oracle CDC 缺號 / 未結算桶排查） |
| `DseTableLagHigh` / `DseTableStuck` | `DSE-003` | 第 1.4 節（階段耗時）與第 3.1 節（佇列與卡住排查） |
| `DseWriteGateStall`（僅獨立規則）/ `DseWriteGuardLost` | `DSE-004` | 第 4.2 節（Write Gate 卡住與 fencing 排查） |
| `DseAimdBackoffFloor`（僅獨立規則）/ `DseDorisWaitVisibleHigh` / `DseSplitFailures` | `DSE-005` | 第 3 節（`DSE-005` Doris compaction / `max_wait_ms` 調整）與第 3.1 節 |
| `DseEnumeratorLeaseLost` / `DseWorkerHeartbeatStale` / `DseLeaderMissing` | `DSE-006` | 第 3.1 節（選主與租約排查）與第 4.1 節（Pod 當機 / OOM 復原） |
| `DseWorkItemsFailed`（僅獨立規則，severity `critical`） | `DSE-012` | 第 1.2 節（`/jobs` 工作頁失敗排查） |
| `DseTimeCapturePaused` | `DSE-013`（涵蓋 `DSE-013` / `DSE-014`） | 第 3.1 節與 `docs/cdc-time-capture.md` 7.4（時間擷取暫停排查與重設基準） |
| `DseTableHolesHigh` / `DseTimeCaptureUnsettledBuckets` | — | 第 4.4 節（未補齊缺號）與 `docs/cdc-time-capture.md` 第 7 節（未結算桶） |
| `DseWorkerMissing` / `DseWorkerShutdownTimeout`（僅獨立規則）/ `DseLeaderSnapshotLoading` | — | 第 3.1 節（選主與快照還原）與第 4.1 節（Pod 當機 / 停機逾時復原） |
| `DseKeyReconcileMassDeleteGuard` | `DSE-017` | 第 11 節（key reconcile 刪除修復） |
| `DseReconcileWatermarkGuardTripped` / `DseReconcileRecheckCapped` | — | 第 3.1 節（本表處置）與第 4.3 節（DQ / Reconcile 差異排查） |
| `DseSwitchHoleNotClosed` | — | 第 2.2 節（SwitchSource hole 關閉重試） |
| `DseOraclePermitWaitHigh` / `DseServerMetricsAbsent` | — | 第 3.1 節（Oracle 併發名額與 server 指標抓取排查） |

---

## 4. 故障復原手冊（Incident Recovery）

### 4.1 Pod 當機或異常重啟

系統設計為無狀態 pod + fencing token 保護，大多數單一 pod 故障會自動復原：

1. **確認故障影響面**：
   - 開啟 `/cluster` 確認存活的 worker 清單與目前 leader。
   - 開啟 `/jobs` 檢查故障 pod 原持有的 `enum:{table}` 與 `split` 租約到期時間（通常 15–60 秒內過期）。
2. **驗證自動接手**：
   - **Reader 當機**：split 租約到期後由其他 pod 領走重做；`log` 允許重複（at-least-once），`raw` 依 UNIQUE KEY + `__seq` 冪等套用，無資料損毀風險。
   - **Enumerator 當機**：表租約到期後由其他 pod 接手，從 `StateStore` 讀取最新檢查點繼續，原殭屍 pod 若恢復也會因 fencing token 較低而被拒絕寫入。
   - **Leader 當機**：PG 模式下不影響資料同步；K8s 模式下約 10–15 秒內選出新 leader 並重建狀態。
3. **事後檢查**：
   - 檢視 K8s `kubectl describe pod` / 上一輪容器日誌（OOMKill、Instant Client 錯誤、panic）。
   - 於 `/`（總覽頁） 確認所有受影響表的 `HW` 恢復推進且 `Lag` 回落。

### 4.1.1 Full／DataInit 快照中途當機後的續跑

**適用範圍**：`Full` 工作與增量（BatchIncr）表的 `DataInit` 快照。CDC 表的 DataInit 快照不續跑，當機後整個快照重來（它的切點 `P` 和追平邏輯綁在單次快照上，見設計 7.2）。

**當機後看到什麼**：
- 工作失敗或租約到期後，同一個工作（同一個 `job_id`）由工作佇列重試（或在 `/jobs` 對失敗的工作按重跑）。重試時 worker 日誌有一行 warn `snapshot resumed: the shadow and the finished ranges of the last attempt are kept`，欄位：`splits`（原計畫的 split 數）、`finished_ranges`（已讀完並記錄的區段數，合併後）、`finished_rows`（這些區段寫入的列數）、`unread_pieces`（這次要讀的片段數）。
- 續跑只讀上次沒讀完的區段：已讀完並記錄的區段不再查 Oracle。上次當機時正在讀的片段整段重讀（進度以「整塊讀完、它的每次 Stream Load 都已確認」為單位記錄）；重讀寫入的列與 shadow 裡已有的列同鍵同 `__seq`，由 UNIQUE KEY 合併，不會重複。
- `raw.{table}__shadow` 保留不刪（表註解是 `dse-snapshot-job:{table}:{generation}`，generation 是建立這個 shadow 時新產生、不會重複的 id，進度紀錄裡記著同一個值；兩者一致才續跑，所以重建過的 shadow 永遠不會被拿去配舊的進度）；換表前的筆數檢查把上次已寫入的列算進去。
- 增量表的 DataInit 續跑時用第一次嘗試記下的水位 `W` 與這次新讀的 `W` 中較小者（追平從那裡減 `overlap` 開始），因為已讀完的區段是在第一次的 `W` 之後讀的。
- 已讀完的區段反映的是當時讀取的來源內容；續跑距離第一次越久，快照越不是同一時間點的。增量表的 DataInit 由追平補上這段期間的變更；`Full`（沒有追平）若在意這點，請照下方強制從頭開始。
- 快照結束時的 `snapshot written` 日誌多了 `resumed`、`resumed_rows`；失敗時 `snapshot incomplete` 註明已讀完的區段保留給同一工作重試。

**另一個 worker 接手時**：進度紀錄用表維護租約的 fencing token 寫。紀錄上的 token 比自己的大（別的 worker 已經拿到這個表）時，工作在動 shadow 之前就以 `StaleToken` 失敗；執行中某次進度寫入被拒（`snapshot progress write fenced`，error）也會讓工作立即停止、不換表。這是正常的保護，由持有新租約的 worker 繼續。

**進度存在哪**：`StateStore` 裡每個表一筆，鍵為 `{table}.snapshot-progress`（與該表的檢查點分開，不互相爭用，也不會遞增 `config_version`）。內容：`job_id`、該工作的 split 計畫、每個 split 已讀完的合併區段、已寫入列數、增量 DataInit 的 `W`。有上限：計畫最多 512 個 split、最多 1024 個區段、序列化後最多 256 KiB；超過時該次更新不寫（重試只會多讀，不會少讀），並有 warn `snapshot progress not saved`。換表成功後改寫成只有 `job_id` 與 `finished: true` 的墓碑。總覽頁與 K8s leader 的檢查點清單不會把這個鍵當成表。

**強制從頭開始**（不續跑）：
- 送一個新的 `Full`／`DataInit` 工作（新的 `job_id`）：新工作看到別的工作的進度時，會重建 shadow、重新規劃，並覆寫掉舊進度（被放棄的工作的進度就此刪除）。
- 或在重跑同一個工作之前，先刪掉 `raw.{table}__shadow`（確認它不是保留中的備份：備份的表註解以 `dse:backup` 開頭）。沒有帶本工作標記的 shadow 時，續跑會改為整個快照重讀（日誌 `snapshot progress found but the tagged shadow is gone`）。

### 4.2 Write Gate 卡住（`DSE-004`）

`DataInit` 換表、`SwitchSource` 與 `RenameMetaColumns` 均需取得該表的獨佔寫入閘門並等待既有 in-flight 寫入排空。若發生排空逾時：

1. **定位阻塞來源**：
   - 於 `/jobs` 檢視該表的 `table:{table}:write` 名額、`table:{table}:write:swap`、`lease:enum:{table}` 與所有狀態為 `leased` 的 split，記下 `owner`（pod 名稱）與 `expires_at`。
   - 檢查該 `owner` pod 是否仍在 `/cluster` 中持續回報心跳；若 pod 已失聯，等待租約 TTL 自然到期即可。
2. **檢查 Doris 端長查詢**：
   - 若 `owner` pod 仍存活但卡住，檢查 Doris FE 是否有長時間未結束的 `INSERT INTO raw.{table} ... SELECT FROM log.{table}` 或未提交的 Stream Load 交易（`SHOW PROC '/current_queries'`、`SHOW TRANSACTION`）。
   - 若單一異常查詢阻塞超過預期且無進展，先確認無資料損毀風險後於 Doris 端 `KILL QUERY` 或重啟卡死的單一 worker pod（優雅停機或強制驅逐讓租約釋放）。
3. **恢復與重試**：
   - 確認 `/jobs` 中該表已無卡死的 `leased` split 與過期的寫入閘門名額／租約。
   - 檢查表狀態是否仍為 `paused`（若是，確認原因後恢復），必要時重新預覽並提交高風險操作。

**寫入名額失效（`StaleToken`）**：寫入閘門的名額每 TTL/3 續約一次，續約失敗（PG 斷線、名額過期）時該次寫入會以 `StaleToken` 結束：CDC 套用不送出 SQL、下一輪重拿名額再套；直接寫 raw 的兩階段 Stream Load 會在 commit 前 abort（`SHOW TRANSACTION` 顯示 `ABORTED`，不會有資料）。偶發一次不需處理；持續出現時先查 PG 連線與延遲（`checkpoint_write`、`control_read` 是否同時變慢）和 `DSE_PG_MAX_CONNECTIONS` 是否太小。

### 4.3 DQ 差異排查（`DSE-001`）

DQ 檢查採**只告警、不自動修復**原則，避免在原因未明前覆蓋正確資料。收到 `DSE-001` 時依序判斷：

1. **第一步：排除單純延遲（Lag vs Diff）**：
   - 檢視 DQ 報告中的 `at_position` 與當時 `/`（總覽頁） 的 `HW` / `Lag` / `applied_batch`。
   - 若差異列皆屬於最近數秒內剛寫入、尚未套用至 `raw` 的批次，屬暫時延遲而非真差異；待 `Lag` 歸零後重跑一次 DQ 確認。
2. **第二步：定位差異類型與範圍**：
   - 檢視 `source_vs_raw_fingerprint` 回報的不一致 UK 區段（缺少列、多出列、欄位值不同）。
   - 檢視 `cdc_vs_log` 判斷問題發生在「Oracle → log」或「log → raw」：
     - 若 `cdc_vs_log` 正常但 `source_vs_raw` 異常：通常是 `raw` 漏套用某些批次、或來源表被繞過 CDC trigger 修改（例如 `ALTER TABLE` / 直接批次載入）。
     - 若 `cdc_vs_log` 本身異常：檢查是否存有未補齊的 CDC 缺號（`DSE-002`）或 `log` 過早被 purge。
3. **第三步：選擇正確修復手段**：
   - **僅 `log → raw` 漏套用**：透過 `Replay`（第 2.3 節）重播受影響批次範圍。
   - **少量特定 UK 缺失或來源曾繞過 trigger 少量異動**：安排 Reconcile 或針對受影響表規劃 `DataInit`。
   - **大範圍不一致或 schema / 歷史資料受影響**：執行 `DataInit`（第 2.1 節）透過 shadow 原子換表完整重建。
4. **收尾**：修復完成後重新執行 DQ 檢查確認轉為 `pass`，並於異常單記錄根因。

### 4.4 Oracle CDC 缺號處理（`DSE-002`）

Oracle Sequence 分配的 `SERIAL_ID` 在並發交易下本來就會亂序可見，短時間缺號屬於正常現象，引擎會自動在後續輪詢補抓。但當某個缺號超過 `hole_suspect_after`（預設 1 小時）仍未出現，系統會將其標為 `Suspect Hole` 並發送 `DSE-002`：

1. **區分「長交易尚未 commit」與「交易已 rollback 的永久空號」**：
   - 請 DBA 於來源 Oracle 查詢目前仍開啟的長交易（`SELECT sid, serial#, start_time, status FROM v$transaction`）及相關鎖表資訊。
   - **情境 A（長交易仍在執行中）**：確認該交易正常後持續觀察；一旦 commit，引擎下一次缺號補抓會自動將該 `SERIAL_ID` 寫入 `log` 並依 `__seq` 正確套用至 `raw`，`Suspect Hole` 自動消失。
   - **情境 B（無對應活躍交易，屬 rollback 永久空號）**：Oracle 交易 rollback 後該 `SERIAL_ID` 永遠不會出現在 CDC 表中。
2. **確認資料完整性**：
   - 若判定為 rollback 永久空號，先於該表執行一次 `source_vs_raw_count` / `source_vs_raw_fingerprint` DQ 比對，確認 `raw` 與 Oracle 來源表完全一致，沒有遺漏任何已提交變更。
3. **注意事項**：
   - 未確認缺號原因前，**切勿對 Oracle CDC 表執行 Purge 超過該缺號位置**，以免真正晚到的交易在補抓前就被清掉。
   - 確認無遺漏且來源端已無對應長交易後，依團隊流程紀錄該永久空號並觀察後續安全低水位推進。

---

## 5. 規模測試（scale test）

用真實的 `dse-server`、`dse-worker`、`dse` CLI 對多張 CDC 表跑一段持續寫入，中途殺掉一個 worker，量延遲、資源、PG QPS 與各階段耗時。

### 5.1 執行

```sh
pgrep -f scale_it || scripts/systest.sh --scale --report docs/bench/scale-300-$(date +%F).md
```

- 同一時間只跑一個 scale test（先確認 `pgrep -f scale_it` 沒有輸出）。
- 選項（也可用對應的環境變數）：`--tables N`（預設 300，`DSE_SCALE_TABLES`）、`--rate N`（總寫入速率 rows/s，預設 200，`DSE_SCALE_RATE_RPS`）、`--duration N`（秒，預設 600，`DSE_SCALE_DURATION_SECS`）、`--workers N`（預設 3，`DSE_SCALE_WORKERS`）、`--kill-at N`（第幾秒 `SIGKILL` 一個 worker，預設 duration 的一半，`DSE_SCALE_KILL_AT_SECS`）、`--report PATH`（輸出 Markdown 報告，`DSE_SCALE_REPORT_PATH`）。
- 會建立一個用完即丟的 Oracle schema，在 Oracle 容器的 runner 裡執行，受容器 IT 鎖與 4g 記憶體上限保護。
- 記憶體保護線：doris-fe 或 doris-be 超過其記憶體上限的 80%，或 VM 可用記憶體低於 1536 MiB，就停止寫入並結束。在單機上碰到保護線，記錄為該硬體的上限，不算功能失敗。

### 5.2 讀報告

| 段落 | 看什麼 |
|---|---|
| Run Configuration & Lifecycle | 達成的寫入速率與錯誤數、Memory Guard 是否觸發、所有表的串流是否都拿到租約（Stream Startup）、被殺 worker 的表多久被接手（Failover Lease Takeover）、抽樣的表最後是否都追上（Sampled Final Convergence） |
| End-to-End Lag | Oracle 提交到 `raw_v` 可見的 p50、p95、p99；分成殺 worker 前、故障轉移期間（被殺 worker 的表與其他表）、之後 |
| Worker & Server Process Resources | 各行程 CPU 與 RSS，用來估每個 worker 的記憶體需求 |
| Container Memory & VM Headroom | Doris、PG、Oracle 容器記憶體與 VM 剩餘記憶體，判斷離保護線多遠 |
| PostgreSQL Coordination QPS | PG 每秒交易數與各表讀寫次數，`dse_lease` 通常最高 |
| Stage timing summary、snapshots | 各階段的次數、總秒數與平均；判讀方式見 1.4 的階段耗時表 |

比較兩次結果時，以 `docs/bench/scale-300-oracle8-2026-12-18.md` 為目前基準（延遲 p50 約 18 s、p95 約 64 s，failover 接手約 40 s，worker 峰值 RSS 約 250 MiB）。

## 6. 故障演練（chaos drill）

`crates/dse-systest/tests/chaos_it.rs` 用真實的 `dse-server` 與 3 個 `dse-worker`（PG 協調，全部綁 127.0.0.1）同步 20 張 CDC 表，並持續寫入 Oracle（新增、更新含 UK 變更、刪除）。演練期間依隨機種子排程：

- `SIGKILL` 後重啟 worker，第一次針對持有最多表租約的 worker；
- 對一張表做 DataInit、對另一張表做 SwitchSource（MFGA → MFGB，light），兩者執行中各殺一個 worker；
- 對一個 worker `SIGSTOP`，時間超過 lease TTL，確認它的表租約都被別人以新的 fencing token 接手後才 `SIGCONT`。

最後停止寫入、等待收斂，逐表檢查：

- `raw_v` 與 Oracle 完全一致（筆數加上每一列的雜湊）；
- 沒有 SwitchSource hole 以外的未關閉 hole；
- write gate 沒有被佔用（沒有有效的 swap 租約或寫入 slot）；
- 沒有卡住的 work item（DataInit、SwitchSource 已完成；未完成的 `cdc_stream` 都由存活的 worker 持有）。

每一輪都會印出 `[chaos] seed=...`，失敗時可用 `DSE_IT_CHAOS_SEEDS=<seed>` 重播。種子固定的是事件時間表與寫入內容；「持有最多租約的 worker」這類目標取決於當下的租約分布，重播時可能落在不同的 worker。沒有指定種子時會跑兩個隨機種子。不論成功或失敗，最後都會刪掉 PG schema、`dse_it_chaos_*` Doris database、Oracle 表與行程，Oracle 帳號由 `with-oracle-users.sh` 在結束時刪除。

執行前先確認沒有 scale test 在跑（`pgrep -f scale_it` 沒有輸出）。環境準備和 `scripts/systest.sh` 的預設模式相同：載入 `dev/.env`；容器內的 `DSE_PG_URL` 改用 `host.docker.internal`；Doris 位址改用 `doris-fe:9030`。然後從 repository 根目錄執行：

```sh
DSE_IT_CHAOS=1 [DSE_IT_CHAOS_SEEDS=11,42] \
crates/dse-source-oracle/it/with-oracle-users.sh \
  crates/dse-pipeline/it/as-mfgb.sh \
  crates/dse-source-oracle/it/with-oracle-users.sh \
  dev/it/run-oracle-it.sh dse-systest -- --test chaos_it -- --nocapture
```

擴縮演練（情境 I）是 `crates/dse-systest/tests/scale_out_it.rs`，和 chaos_it 共用 `tests/drill/drill.rs`：同樣 20 張表加持續寫入，worker 從 2 個擴到 5 個再縮回 2 個（對持有最多表的 3 個送 SIGTERM），每秒取樣 `dse_lease`，確認沒有一張表同時有兩個持有者，最後做與 chaos_it 相同的檢查。執行方式同上，但改用 `DSE_IT_SCALE_OUT=1` 與 `--test scale_out_it`。

`DSE_IT_CHAOS_STATE=pg|doris|s3`（預設 `pg`）決定 worker 的 checkpoint 存在哪裡（協調仍用 PG）：`doris` 用隨機的 `dse_it_chaos_state_*` meta database，`s3` 用 dev bucket 並讓表名帶本輪標記，經 SeaweedFS filer（`DSE_IT_CHAOS_S3_FILER`，預設為 S3 endpoint 換成 19001 埠）讀取與刪除；演練中每 3 秒取樣，結束時要求每張表的 checkpoint 都讀得到、且 fencing token 與 `(epoch, hw)` 從未倒退。

一輪約 5 分鐘（建置不計）：演練 240 秒，加上收斂與檢查。2026-12-19 的結果見 roadmap 階段 4、6。行程日誌寫在 `target/chaos/dse_it_chaos_*`（repository 的 target 目錄，容器內外都看得到），成功時刪除、失敗時保留。

## 7. 既有 serial 表改成 time capture（移除 sequence）

公司要移除 sequence，所以現有的 serial 表（queue table 有 `SERIAL_ID`）都要改成 time capture（見 `docs/cdc-time-capture.md`）。這一節是操作員與 DBA 的共同程序。DSE 這邊的工具：`dse tables migrate-plan`（只讀的乾跑）、`dse tables cdc-capture`（需要雙人覆核）、`dse meta add-missing`（補 `cdc_rowid`）。DBA 這邊的 SQL 範本在 `docs/oracle-cdc-trigger.md`。

### 7.1 先決條件與每個表的準備

1. serial stream 正常運作：有 checkpoint、lag 不大、沒有長期未關閉的缺號。換模式時 DSE 會從 serial stream **最後一次完整讀取的時間點（coverage point）** 往前一個結算窗口開始重讀（見 `docs/cdc-time-capture.md` 7.4），所以 serial 落後或停擺時，先讓它追上。
2. queue table 要有 `CDC_CREATED_AT`。現有的 serial queue table 通常已經有（trigger 填 `SYSTIMESTAMP`），型別要是 `TIMESTAMP(6)`：
   - 若是 `DATE`（只到秒），同一秒內同一個 key 的兩次變更無法排出先後，必須另外加 `CDC_SCN`（`--scn-column CDC_SCN`）；
   - 時區有夏令時間（DST）且欄位是不含時區的 `TIMESTAMP`，要加 `CDC_SCN` 或把 `settle_window_secs` 設到至少 4500（`docs/oracle-cdc-trigger.md` 第 2 節）；
   - 欄位沒有的表，由 DBA 先 `ALTER TABLE ... ADD (CDC_CREATED_AT TIMESTAMP(6) DEFAULT SYSTIMESTAMP NOT NULL)`；舊 trigger 不用改，預設值會填。
3. Doris log 要有 `cdc_rowid` 欄位。早期建立的表沒有，用 `dse meta add-missing <表> --reason ...` 補（雙人覆核，只對 log 做 ALTER）。
4. 在低峰時段做：換模式會重讀一個結算窗口（預設 2 小時）的 queue 列，負載等同一次追平。要縮短可以用 `--settle-window-secs`，但窗口必須大於 7.3 說明的各個間隔。

先跑乾跑，它會逐項檢查並列出完整步驟，**不改任何東西、不建立覆核單**：

```sh
dse tables migrate-plan lot_hist [--settle-window-secs 3600] [--scn-column CDC_SCN]
```

檢查項目：

| 項目 | 意義 |
|---|---|
| `table_mode` | 必須是 serial 的 cdc 表；已經是 time 的表不適用 |
| `settings` | 結算窗口、SCN 欄位等參數合法（窗口必須是 60 的倍數） |
| `created_at_index` | queue table 有以 `CDC_CREATED_AT` 開頭的索引 |
| `queue_layout` | queue table 有 `OP_TYPE`、`CDC_CREATED_AT`（與 `CDC_SCN`），業務欄位型別和來源表一致 |
| `dst_guard` | 時區、型別、`CDC_SCN`、結算窗口的 DST 檢查 |
| `cdc_rowid` | Doris log 有 `cdc_rowid` |
| `serial_lag` / `open_holes` | serial 目前的落後秒數與未關閉缺號（警告，不擋） |
| `serial_position` | 沒有 checkpoint 就沒有 coverage point，換模式會被拒絕 |

乾跑會把每個檢查各跑一次並全部列出（索引、queue table 欄位、DST、`cdc_rowid` 各自獨立，一次看完所有問題）；只有某項依賴的前提失敗時才顯示 `n/a`（例如 queue table 欄位不對，就無法判斷 DST）。真正的 `cdc-capture` 切換仍然在第一個失敗就拒絕。結果是 `ready` 才進行下一步。

### 7.2 建議的順序（先換 DSE 的模式，再換 trigger）

```
DBA   1. 建 CDC_CREATED_AT 索引（線上）              舊 trigger 照寫 SERIAL_ID 與 CDC_CREATED_AT
運維  2. cdc-capture --mode time（雙人覆核）          約 30 秒內 stream 自己重啟，epoch + 1，重讀一個窗口
DBA   3. 換成免 sequence 的 trigger                  只剩 CDC_CREATED_AT；SERIAL_ID 先改成可為 NULL
運維  4. 驗證（7.5）
DBA   5. 觀察幾天都乾淨之後，才 DROP SERIAL_ID 與 sequence
```

為什麼先換模式：time capture 只讀 `CDC_CREATED_AT`、`OP_TYPE` 與業務欄位，**完全不讀 `SERIAL_ID`**。所以第 2 步之後，舊 trigger 寫的列（有 `SERIAL_ID`）和第 3 步之後新 trigger 寫的列（沒有）都會被抓到，中間沒有空窗。

要點：

- **兩個 trigger 同時存在的時間窗**：`CREATE OR REPLACE TRIGGER` 是原子的，同一個表同一時間只會有一個 trigger 在寫。請用同名取代，**不要**另建一個 trigger 與舊的並存：並存時每次 DML 會寫兩列（一列有 `SERIAL_ID`、一列沒有），time capture 兩列都會讀。套用結果仍然正確（同 key 同值，後者 `__seq` 較大），但 queue table 的寫入量加倍。若一定要並存，換模式完成後立刻 `ALTER TRIGGER ... DISABLE` 舊的。
- **舊 trigger 寫的列在切換之後怎麼處理**：
  - 切換之前已寫入、serial stream 已經讀過的列：重讀窗口會把它們再讀一次，log 會有重複列，套用到 raw 的結果不變（新世代的 `__seq` 較大，raw 收斂到來源值）；
  - 切換之後、第 3 步之前舊 trigger 還在寫的列：因為有 `CDC_CREATED_AT`，由 time capture 正常抓到；
  - 舊 trigger 寫的 `B`+`U` 成對列（每次 UPDATE 都寫 `B`）：同一個 trigger 呼叫內 `B` 的子順序是 0、`U` 是 1，`U` 勝出，結果正確。
- **queue table 的 `SERIAL_ID NOT NULL` 約束**：第 3 步的新 trigger 不寫 `SERIAL_ID`，所以要先 `ALTER TABLE <queue> MODIFY (SERIAL_ID NULL)`（`migrate-plan` 的步驟列有）。不改的話新 trigger 的 INSERT 會失敗，**來源表的 DML 會跟著失敗**，這是最大的風險點，請在換 trigger 之前先確認。

### 7.3 DBA 先換 trigger 的情況（反過來的順序）

有時 DBA 已經先換了 trigger。這樣也能救回來，但有時間限制：

- 換 trigger 之後，serial stream 讀不到新列（它們沒有 `SERIAL_ID`），但它的 coverage point 仍然會往前走，好像讀過一樣。
- 換模式時從 `coverage point − settle_window` 開始重讀。所以「換 trigger 的時間」到「serial stream 最後一次完整讀取的時間」之間的間隔必須小於 `settle_window_secs`（預設 7200 秒），否則更早的那些列不會被重讀，要用 DataInit 補。
- 實務上：趕快做第 2 步；趕不及（例如超過窗口）就先用 `--settle-window-secs` 調大再換（調大是單人可做的參數，但換模式本身要雙人覆核）。

這個順序有 live 測試：`serial_table_migrates_to_time_capture_under_writes`（trigger 先換、寫入不停、6 秒後換模式、最後 raw 等於來源）。

### 7.4 DBA 同時刪掉 `SERIAL_ID` 與 sequence 的情況

如果 DBA 在同一次維護裡把 trigger、`SERIAL_ID` 欄位和 sequence 一起改掉（還沒換 DSE 的模式）：

- serial stream 的探測和讀取查 `SERIAL_ID`，會開始報 `ORA-00904`：該表的 serial stream 失敗、退避重試、告警，**沒有新資料進來**，直到換模式。這段時間 coverage point 停在最後一次成功讀取。
- 立刻做第 2 步。`cdc-capture` 的 preflight 只看 `CDC_CREATED_AT` 索引、`cdc_rowid` 與 DST，不需要 `SERIAL_ID`，所以不會被擋；覆核通過後 stream 在退避迴圈裡仍會每次先檢查設定並重啟，從 `coverage point − settle_window` 重讀，這段時間的列全部補回來。
- 條件和 7.3 一樣：從最後一次成功讀取到完成換模式的時間必須小於結算窗口。
- live 測試：`serial_table_migrates_when_serial_id_is_dropped_with_the_trigger_swap`。

**不要**在換模式之前刪 `SERIAL_ID`，除非沒有別的選擇；在時間允許的情況下請遵守 7.2 的順序，並把「刪欄位與 sequence」留到驗證之後。

### 7.5 驗證

換模式後（以及換 trigger 後）逐項確認：

1. `dse tables show <表>`：`capture_mode` 是 `time`，世代（epoch）比之前多 1，`hw_ts` 在前進，`lag` 回到幾秒內。
2. 監控：`dse_cdc_time_lag_seconds`、`dse_cdc_time_unsettled_buckets` 正常；沒有 `DSE-013`（queue 列被刪除）。
3. DQ：`cdc_vs_log` 在 time 模式比 queue table 與 Doris log 每 60 秒時間桶的筆數（以目前世代為準），再看 `source_vs_raw_count` 與 `source_vs_raw_fingerprint` 皆為 `pass`。重讀窗口造成的 log 重複列不會讓 raw 變得不同；若 `cdc_vs_log` 因為重複列回報筆數差異，先確認它比的是新世代的範圍，再依 4.3 節處理。
4. Reconcile：跑一次 Reconcile，建立這個世代的 `reconciled_through` 浮水印；沒有浮水印時 Purge 會拒絕（所以換模式之後 Purge 要等到第一次對帳完成）。
5. 之後的幾天：每天確認一次上面幾項，才進行第 5 步（刪除 `SERIAL_ID` 與 sequence）。

### 7.6 回滾

- **覆核核准之前**：駁回覆核單（`dse approvals reject <id>`）即可，什麼都沒有改。
- **換模式之後、換 trigger 之前**：DSE 不支援 time → serial（API 與引擎都擋）。但不需要回去：舊 trigger 仍在寫，time capture 讀得到它寫的列。若 time capture 本身出問題，先暫停該表（`paused`），保留 `SERIAL_ID` 與 sequence 不動。
- **換 trigger 之後想退回舊 trigger**：把舊 trigger 換回去（`SERIAL_ID` 與 sequence 都還在，所以請**不要**提前刪），time capture 照常讀；兩種 trigger 對 time capture 都有效。
- **真的要回到 serial 模式**：只能用 serial 的 queue table 重新建立一個同步表（新名稱，`SERIAL_ID` 與 sequence 要還在）並做 DataInit；這是為什麼第 5 步要等驗證完才做。
- 換模式後的 DataInit、SwitchSource 都已支援 time 表（見 `docs/cdc-time-capture.md` 7.9、7.10），資料有疑慮時可用 DataInit 重建。

### 7.7 對應的測試

- `cargo test --offline -p dse-server --lib migrate_plan`、`cargo test --offline -p dse-cli --test e2e migrate_plan`：`migrate-plan` 的檢查、步驟順序與乾跑不改任何東西。
- `scripts/it.sh --chunk pipeline-time`：`serial_table_migrates_to_time_capture_under_writes`（約 45 秒）與 `serial_table_migrates_when_serial_id_is_dropped_with_the_trigger_swap`（約 35 秒）。


## 8. 每表／每來源調校（tuning）

以下設定原本寫死在 worker 裡，現在可逐表（或逐來源）設定。**未設定＝沿用原預設，既有設定不變**；範圍由伺服器驗證，超出範圍會被拒絕。調校只影響成本與延遲，不影響擷取的內容。

| 設定 | 範圍 | 預設 | 作用 |
|---|---|---|---|
| `rewind_window_secs` | 60..604800 | 1800 | DataInit 在快照前回溯的時間（GO-04） |
| `max_rows` | 100..500000 | worker 批次大小 | CDC 每次 flush 的列數上限（GO-09） |
| `max_bytes` | 1 MiB..256 MiB | 64 MiB | CDC 每次 flush 的位元組上限（GO-09） |
| `poll_interval_ms` | 200..60000 | worker 預設 | CDC 輪詢下限；**執行中的 stream 不需重啟**，約 30 秒內套用（GA-O6） |
| `poll_max_ms` | 200..300000，且 ≥ poll_interval_ms | 5000 | 閒置退避上限（GA-O6） |
| `chunk_method` | `sample_block` / `extents` / `histogram` / `index_ffs` | 預設順序 | 快照切塊方法，失敗時仍退回預設順序（GO-06） |
| `chunk_column` | 欄位名 | 自動 | 快照切塊所依的欄位（IOT、view、取樣不佳的表）（GA-N2） |
| `incr_overlap_secs` | 0..604800 | 300 | batch_incr 在水位前重讀的重疊時間（GA-O9） |
| `incr_safety_secs` | 0..3600 | 5 | batch_incr 距「現在」的安全緩衝（GA-O9） |
| `incr_overlap_units` | 1..10^18−1 | **無（數字水位必填）** | 數字（`NUMBER`）水位的 batch_incr 重疊，單位是最後一位數。要大於可能晚 commit 的最大值差距（下界不含）：sequence 餵的 ID 設「同時寫入的 session 數 × sequence cache」。沒設的數字水位表會被拒絕，除非經雙人覆核設了 `accept_late_commit_risk`（gauge `dse_table_late_commit_risk_accepted`）。見 design.md 第 6 節 |

batch_incr 每一輪的讀法看水位欄位有沒有索引（design.md 第 6 節「每一輪的讀法」）：有索引時是 MAX＋範圍分段（每段走索引）；沒有索引時整輪只下一個查詢、讀一次表（數字水位不查 MAX，W 取讀到的最大值）。worker log 每輪會有一行 info `BatchIncr round shape: …` 說明選了哪一種。沒有索引的表每一輪都要讀整張表一次，表很大又跑得很頻繁時，請 DBA 在水位欄位上建索引（第一個欄位要是水位欄位），然後重新 bootstrap 該表（或重啟 worker）讓它改用索引的讀法。

手動補一段 BatchIncr（`lower_bound`／`upper_bound`）：數字水位的界線是整數，單位是值 × 10^scale（例如 `NUMBER(12,2)` 的 1.50 寫 150），不能寫時間字串；沒給 `upper_bound` 就讀到目前的頂端（MAX，或沒索引時不設上限；時間水位是 now − 安全緩衝）。

三個風險旗標（`accept_late_commit_risk`、`accept_dst_fallback_risk`、`accept_tied_order_risk`）不能在建表（`POST /api/v1/tables`）或 config import 新表時直接設成 true（回 400 `risk_flag_requires_approval`）：先不帶旗標建表，再走下面的 identity-change 雙人覆核。已經核可過的表 import 同樣的值不受影響。

數字水位表不設重疊時的核可：`dse tables identity-change <name> --set accept_late_commit_risk=true --reason '…'`，第二個人核可後生效（下一輪 BatchIncr 套用）。不帶時區的時間水位在日光節約時區、重疊又少於 3600 s 時的核可同樣走 identity-change：`--set accept_dst_fallback_risk=true`（只限 batch_incr 表；CDC 表用 `dse tables cdc-capture`）。
| 來源 `hole_suspect_after_secs` | 60..604800 | 3600 | CDC 缺號多久後標為可疑；應大於該來源最長交易（GO-05、G14、GA-O5） |

設定方式：

- CLI：`dse tables create … --rewind-window-secs 3600 --max-rows 5000 …`；既有表用 `dse tables tuning <name> --poll-interval-ms 500`（未給的欄位保留原值，`--reset` 清除）；來源用 `dse sources create … --hole-suspect-after-secs 7200`。
- API：`POST /api/v1/tables/{name}/tuning`（稽核事件 `table.tuning`）。
- Console：表與來源頁的表單。

設定存於表的 `tuning`（JSON）與來源的 `hole_suspect_after_secs`，由各 worker 既有的 `config_version` 機制讀取，沒有額外的逐 stream 輪詢。

測試：`cargo test --offline -p dse-core tuning`、`-p dse-pipeline --test fake_pipeline`（每項設定都到達 engine；改 poll 間隔不重啟生效）、`-p dse-worker --test load_budget`、`-p dse-cli --test e2e`。

## 9. 資料品質頁、來源字典層級與總覽

- **DQ 結果持久化（所有後端）**：worker 把每次 DQ 結果寫進 meta 的 ConfigStore（Doris、S3、SQLite、k8s、PG、local 都一樣），key 為 `dq-result:<table>`，每表只留最近 `DQ_RESULTS_PER_TABLE`（10）筆，`summary` 超過 16 KiB 會換成截斷標記；寫入用 CAS 重試，不會讓 `config_version` 變動，因此 worker 不會因此重新載入設定。PG 模式另外照舊寫 `dq_result` 表。重啟後仍讀得到。
- **API**：`GET /api/v1/dq?page=&per_page=`（依表名排序，`per_page` 1..100，預設 50；每表每種檢查只回最新一筆）、`GET /api/v1/dq/{table}?limit=`（該表最近結果，最多 10 筆）。
- **Console**：側邊欄「資料品質」（`/dq`）：每表每種檢查的最新狀態、時間、`at_position`，展開可看差異明細（`summary` JSON，例如不一致的 UK 範圍，顯示上限 4 KiB）。
- **來源頁**：顯示字典層級（`DBA` / `ALL` / `USER`）與各表 `LAST_ANALYZED`、`NUM_ROWS`。資料來自 worker 發佈的 `source-health:<source>`（每個來源只有一個發佈者，內容變動才寫，否則每 10 分鐘一次心跳；每 60 秒只檢查記憶體；預算見 `docs/load-safety.md`）（只讀 worker 記憶體裡已有的字典快取，不會對 Oracle 多下任何 SQL；最多 500 張表）；超過 10 分鐘沒更新會標示「已過時」。API：`GET /api/v1/sources/{name}/health`。尚無 worker 讀過字典時顯示 `-`。
- **總覽**：新增來源狀態（字典層級與最近回報時間）和最近 5 筆失敗的工作。工作取消不在此範圍。
- 來源「測試連線」動作未實作。

測試：`cargo test --offline -p dse-dq sink`、`-p dse-store-sqlite --test sqlite sqlite_store_keeps_dq_results`、`-p dse-state-s3 --test meta memory_meta_store_keeps_dq_results`、`-p dse-server --test dq_console`、`-p dse-worker --lib publishes_source_health`（皆為 tier 0，毫秒等級）。

## 10. Reviewing Self-Service Table Sync Requests（審核同步申請）

Any authenticated user (including `viewer`) can submit a table sync request via `/requests/new` or `dse requests new`. Only `operator` and `admin` roles can view all requests, run preflight, reject, or convert a request into a live `SyncTableConfig`.

### Operator Review Checklist
1. Open `/requests` and filter by `status=submitted` (or source / requester).
2. Open `/requests/{id}` and review the business reason, source, `OWNER.TABLE`, desired mode, desired freshness, and target Doris database hint.
3. **(Optional) Run Oracle Preflight**: click **Run Preflight** (`POST /requests/{id}/preflight`).
   - Preflight runs fixed-shape, bind-only queries against `ALL_TABLES`, `ALL_CONSTRAINTS` / `ALL_CONS_COLUMNS`, and `ALL_IND_COLUMNS` (bounded to 200 rows per query).
   - Results are cached for **10 minutes per request** and rate limited to **10 live queries per operator per minute** (HTTP `429` when exceeded).
   - Inspect whether the table exists, its PK/UK, approximate `NUM_ROWS` / `LAST_ANALYZED`, and whether a usable leading index exists for a likely watermark column (for `batch_incr`).
4. **Reject or Convert**:
   - **Reject**: click **Reject** and record a clear `review_note`. Transitions the request to `rejected` and writes `request.reject` to the audit log.
   - **Convert to Table**: click **Convert to Table**. The modal pre-fills `name`, `source`, `mode`, `src_table`, and (when preflight is cached) `uk_cols` and `seq_column`. Adjust technical fields (mode, CDC table, UK columns, watermark column, tuning, meta overrides) and submit.
   - **Two-person / self-approval guard**: a requester may **never** approve or convert their own request (canonical username match). Another operator or admin must perform the conversion.
   - Conversion executes the standard table create path (`config_repo.put_table`, log retention schedule, initial `MetaColumnNamesRevision`, optional bootstrap, and `table.create` audit), then transitions the request to `created` with a link to the table and writes `request.convert` to the audit log.
5. **Open-request bounds**: open (`submitted` / `approved`) requests are capped at **500 total** and **20 per requester**. If a user hits the cap, ask them to withdraw obsolete requests or review/reject stale ones.

## 11. batch_incr 的刪除修復（key reconcile）

batch_incr 依水位欄位抓變更，看不到 Oracle 的 `DELETE`，被刪的列會一直留在 raw。**建議組合：每晚 key reconcile + 每週 Full。**

**啟用（identity-level，需要雙人覆核）：** 表設定加上 `key_reconcile`，只接受 `mode = batch_incr` 的表（CDC 表本來就收得到刪除，會被拒絕）：

```json
"key_reconcile": {"enabled": true, "slices": 7, "mass_delete_per_mille": 50, "mass_delete_max": 10000}
```

| 欄位 | 範圍 | 預設 | 作用 |
|---|---|---|---|
| `enabled` | true/false | false | 允許 `key_reconcile` 作業 |
| `slices` | 1..366 | 7 | 每個覆蓋循環切幾片；每次執行只比一片（每晚一次＝一週掃完整個 PK） |
| `mass_delete_per_mille` | 1..1000 | 50 | 候選數超過該片 key 數的千分比（且多於 100）就停止修復 |
| `mass_delete_max` | 1..10000 | 10000 | 候選數超過此值就停止修復 |
| `report_only` | true/false | false | 只回報、不寫入 |
| `repair_missing` | false | false | 保留欄位：本版設 true 會被驗證拒絕。Oracle 有、raw 沒有的 key 只回報（dq_result、DSE-001），請用 Full 或 BatchIncr 補 |

`uk_cols` 的順序要和 PK index 的欄位順序一致（範圍切在第一個欄位上）。支援整數（`NUMBER(p,0)`、整數值的 `NUMBER`）與 `VARCHAR2` / `NVARCHAR2` 的 key 欄位；其他型別（含 `RAW`、`CHAR`、日期時間）會被拒絕。

**排程與手動執行：** 建排程 `job_kind = key_reconcile`（例如每天 02:00），`params` 可給 `{"dry_run": true}`（只預覽：不寫入、游標不前進，下次正式執行仍比同一片；表設定 `report_only` 則照常往下一片走）；手動執行用 `dse schedules run-now <name>`（或 `POST /api/v1/schedules/{name}/run-now`）。

**一次執行做什麼：** 依上次存下的游標（`ConfigStore` 的 `schedule-progress:key-reconcile:<表>`）取下一片；兩邊算 key 指紋、往下切到每段不超過 2,048 個 key 後比對；raw 多出的 key 寫入前到 Oracle 再查一次，仍不存在才軟刪除（`__is_deleted = 1`、`__deleted_at`、`__seq + 1`、`__mode = 'key_repair'`、`__op = 'D'`，其他欄位照抄），經過寫入閘門。每輪的 Oracle 語句、列數與 Doris 語句都有上限（`MAX_ORACLE_STATEMENTS_PER_RUN` 等），超過預算的範圍列為 unresolved，下次再處理，不會猜測刪除。

**結果：** 寫進 `dq_result`（`check_kind = key_reconcile`，`summary` 是完整報告：比對 key 數、候選、已刪、Oracle 又出現的、被新版本搶先的、raw 缺少的、unresolved 範圍）。只修了刪除算 `pass`；有 unresolved 或 raw 缺 key 時為 `diff`（`DSE-001`）；觸發防護為 `diff` 並送 `DSE-017`。指標：`dse_key_reconcile_keys_checked_total`、`_candidates_total`、`_deleted_total`、`_guard_trips_total`（皆帶 `table`），以及 `dse_dq_status{check="key_reconcile"}`。

**`DSE-017` 處置：** 本次沒有刪任何列，游標不前進。先確認 Oracle 端是否真的大量刪除（或表被清空、連錯來源）；真的刪了就跑 Full 重建；確認是預期的大量刪除也可暫時調高門檻後重跑。不提供硬刪除。

**限制：** 被刪的 key 若之後在 Oracle 用**完全相同**的水位值重新插入，其 `seq` 會低於軟刪除的 `seq + 1`，要等下一次 Full 才會回來（正常的重新插入水位較新，不受影響）。字串 key 依位元組排序比對（DSE 的 Oracle session 一律設 `NLS_COMP = BINARY`、`NLS_SORT = BINARY`）。

