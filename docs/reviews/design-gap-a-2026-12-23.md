# 設計 vs 程式差距稽核 A：design.md、architecture.md（2026-12-23）

> 範圍：`docs/design.md` 與 `docs/architecture.md` 每一節的具體宣稱（行為、預設值、上限、模式、API、指標、故障處理、安全）。
> 基準：branch `gap-a`（從 `integ-failed` 的 `7460725` 切出）。只讀程式與測試，不改產品程式碼。
> 已知且正在修的兩項不再列：design 7.2 的 GSS 動態細切、`CLUSTERING_FACTOR` 自動選軸。
> time capture 模式（`docs/cdc-time-capture.md`）是後加的、與 serial 並存，所以 design.md 裡只講 serial 的段落算「需要補充」，不算 Obsolete。

狀態定義：**Implemented**（有程式，多數有測試）、**Partial**（有一部分，缺的寫在表裡）、**Missing**、**Contradicted**（程式的行為和文件不同）、**Obsolete**（文件被後來的決定取代，只要改文件）。
可信度：**CONFIRMED** = 用測試實際跑過；**CODE** = 逐行讀程式確認了路徑，但沒有跑測試。

## 1. 差距清單（Partial / Missing / Contradicted）

依「資料正確性 > 負載安全 > 維運 > nice-to-have」排序。修改規模：S ≈ 一天內，M ≈ 數天，L ≈ 一週以上。

### 1.1 資料正確性

| id | 文件章節 | 宣稱 | 狀態 | 證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|---|
| GA-C1 | design 6；arch 3 | 批次增量：拉取 `(W − 重疊, now − 緩衝]` 再「更新 W」；重疊區間保證不漏 | **Contradicted**（CONFIRMED） | `crates/dse-engine/src/jobs.rs:286-340` 的迴圈只跑 `split_ids.len()` 次 `poll_once`，只把 `Completed` 計入；`ConcurrencySaturated`、`Failed` 都不處理。`jobs.rs:343` 照樣把 `incr_watermark_ms = to_ms` 寫進 checkpoint。`ReaderRuntime::poll_once` 在 `oracle:{source}` 名額滿時直接回 `ConcurrencySaturated`（`crates/dse-engine/src/runtime.rs:462-489`）。這個 scope 也被 DQ、Reconcile、Purge、建表以及 backlog reader 拿（`crates/dse-worker/src/pipeline_executor.rs:848-866`、`crates/dse-pipeline/src/stream.rs:640-653`），BatchIncr 的上限只有 `oracle_readers = 4`（`crates/dse-pipeline/src/context.rs:435`）。pipeline 每次執行都建新的私有佇列（`context.rs:681-697`），所以沒跑到的 split 會直接丟掉。暫時測試：`oracle:MFGA` 的 4 個名額被占住時，第 2 輪回 `rows=0 splits=0`，水位卻前進了；第 3 輪名額已釋放，`O1` 仍然永遠不會寫進 raw（測試碼見附錄 A） | **漏資料**：被跳過的時間窗如果比重疊時間長，裡面的變更就永遠不會進 raw，DQ 只會之後才發現 | S | 附錄 A 的測試改成正式測試（期待：水位不前進，或這輪回錯誤）；再加一個 split 失敗（`Failed`）的版本 |
| GA-C2 | design 7.1 第 3 步 | 收尾時把各 split 筆數加總和 shadow 比對，確認寫完整才交換 | **Partial**（CODE） | `FullJob::run_to_completion`（`jobs.rs:513-540`）遇到 `Idle` 就 `break`，再用**已完成** split 的筆數加總呼叫 `finalize`（`jobs.rs:454-470`），沒有檢查 `completed == splits.len()`。只要有一個 split 回 `InvalidInput`，就會被標成不可重試（`runtime.rs:518-528`，`crates/dse-coord-local/src/lib.rs:158-178`），佇列之後回 `Idle`，於是會用缺一段的 shadow 換表 | **漏資料**：raw 少掉一整段，直到下一次整表 | S | fake source 讓某個 split 回 `InvalidInput`：期待 job 失敗、不交換、live 不變 |
| GA-C3 | design 1（換模式一律走 DataInit）、4.1（世代只在 SwitchSource 加 1） | 換模式走 DataInit；換來源走 SwitchSource（世代 + 1）或 DataInit | **Partial**（CODE） | 改 `mode` / `source` / `src_table` 是 `UpdateTableIdentity` 覆核單，核准後只把設定寫回去（`crates/dse-server/src/approval.rs:499-519`、`web.rs:1816-1818`、`models.rs:146-158`），沒有排 DataInit，也沒有把世代加 1。worker 只有在表還沒註冊或 `cdc_capture` 變了的時候才重新 bootstrap（`pipeline_executor.rs:1041-1116`），所以新的 mode / source 要等 worker 重啟才生效。之後如果是 `batch_incr → cdc`：增量列的 `__seq` 順序值是微秒（約 1.7×10^15），CDC 的是 `SERIAL_ID`，同一世代下 CDC 的更新會輸給舊的增量列；如果是只改 `source`，就是在同一世代裡比兩個不同 sequence 的號碼 | **raw 默默停在舊值**，而且要等 worker 重啟才會出現 | M | server 測試：改 `mode` / `source` 的 identity 變更要被拒絕，或強制附帶 DataInit / SwitchSource；engine 測試：先寫增量列、再寫同 key 的 CDC 列，raw 要是 CDC 的值 |
| GA-C4 | design 1.3 | 有夏令時間的來源，批次增量的重疊時間至少 1 小時 | **Missing**（CODE） | 增量的重疊時間預設 300 秒（`context.rs:432`），也可以由 job 參數 `overlap_seconds` 覆寫（`runners.rs:329-331`），兩處都沒有依時區檢查。讀取時把 `lo_utc` 換回來源的本地時間再查（`crates/dse-source-oracle/src/reader.rs:652-657`）。秋天撥回時，第二次出現的 01:00～01:55 會落在 `lo` 之下。time capture 有對應的檢查（`crates/dse-pipeline/src/bootstrap.rs:83-108`），批次增量沒有 | **漏資料**：DST 來源上 TZ-naive 的 `DATE` / `TIMESTAMP` 水位欄位，每年秋天會漏掉最多約 1 小時的變更 | S | 單元測試：`America/Los_Angeles` + naive 水位欄位 + `overlap < 3600 s` 時，建表 / 執行要被拒絕（或自動抬高到 1 小時）；再補一個 fake 的秋天撥回情境 |
| GA-C5 | design 7.1 第 5 步、8.1 第 7 步 | 舊表保留 N 小時，期間可以「一鍵換回」 | **Missing**（CODE） | server、CLI、API 都沒有換回的操作。runbook 第 93 行叫操作員自己下反向的 `REPLACE WITH TABLE`（`docs/runbook.md:93`），等於繞過寫入閘門（design 8.4：交換當下進行中的 Stream Load 會默默遺失），交換後已套用到新 raw 的 CDC 變更也會跟著換掉 | **照 runbook 手動換回會掉資料** | M | 新增一個「SwapBack」job（拿獨佔閘門 → 交換 → 從交換時間點倒退重播）；測試交換期間有寫入在進行、換回後 raw 等於來源 |

### 1.2 負載安全

| id | 文件章節 | 宣稱 | 狀態 | 證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|---|
| GA-L1 | design 2.4 | group commit 每表 `off` / `sync`；`sync` 不送 label、不用 2PC | **Contradicted**（CODE） | log 寫入固定用 `Format::JsonLines` + `LoadMode::TwoPhase`（`crates/dse-sink-doris/src/log_sink.rs:456-466`）。`LoadMode::Sync` 只在 `lib.rs:528` 的 header 對照裡出現，正式路徑沒有呼叫。`SyncTableConfig.group_commit` / `two_phase_commit` 只做驗證（`models.rs:286-300`）、在主控台顯示，worker 不讀；worker 端唯一出現的地方是 `pipeline_executor.rs:1761` 的測試資料 | 設 `sync` 完全沒有作用：版本數不會減少約 8.7 倍（design 2.4 的實測），可是主控台上看起來像有開 | M | sink 單元測試：`sync` 表的 load 要帶 `group_commit: sync_mode`、不帶 label、不走 2PC；off 表維持 2PC |
| GA-L2 | design 2.5 | 「套用到 raw、批次模式寫進 raw」也照批次條件與 AIMD | **Partial**（CODE） | AIMD 只用在寫 log（`crates/dse-engine/src/cdc.rs:686-760`）。套用一次就是 `applied_batch_id + 1 ..= last_batch_id` 整段（`cdc.rs:1038-1066`），沒有上限；重啟或積壓之後，一條 `INSERT … SELECT` 可能涵蓋很多批。直接寫 raw（BatchIncr / Full / Replay）沒有 AIMD | 積壓後單一 apply SQL 過大，可能讓 Doris BE OOM，或撞到 `-235` | M | engine 測試：積壓 N 批時，每次 apply 的批次範圍不超過上限；注入 `MEM_LIMIT_EXCEEDED` 時範圍要減半 |
| GA-L3 | design 2.5 | 「引擎自己記憶體超過門檻」也觸發退避 | **Missing**（CODE） | 只認 Doris 回傳的 `MEM_LIMIT_EXCEEDED`（`crates/dse-engine/src/traits.rs:19`、`log_sink.rs:81-86`），沒有讀 RSS 或記憶體門檻。Stream Load 的位元組額度（`log_sink.rs:441-446`）只算部分緩解 | worker 自己 OOM 被 K8s 殺掉；重啟後從 checkpoint 重讀，不會掉資料，但會一直重來 | S–M | 單元測試：注入記憶體量測值超過門檻時，批次大小減半 |
| GA-L4 | design 8.1（Q45）；arch 10 | 同時進行 DataInit 的表數由並行上限控制（預設 2） | **Missing**（CODE） | 只有表級維護租約 `table:{t}:maintenance`（`stream.rs:929-941`）。沒有全域的 `datainit` scope，`crates/` 裡也找不到任何 DataInit 並行上限 | 多張表同時核准 DataInit 時，Oracle 的整表讀取與 Doris 寫入會疊在一起 | S | 用 `ConcurrencyLimiter` 開 scope `datainit`（上限 2）；測試第 3 個 DataInit 會等待或回 `Busy` |
| GA-L5 | arch 7 | overlap：跳過（預設）／排隊／取消舊的 | **Contradicted**（CODE） | server 接受並驗證 `overlap_policy`（`models.rs:339-370`），`dse_core::schedule::OverlapPolicy` 也有 `CancelOld`（`crates/dse-core/src/schedule.rs:36-56`），可是 worker 的排程迴圈只處理 misfire（`crates/dse-worker/src/scheduler.rs:216-340`），`crates/dse-worker` 裡完全沒有用到 `overlap`。`queue` 和 `cancel_old` 不會生效；`skip` 只靠各工作的租約剛好回 `Busy` | 長時間的 DQ、Reconcile 可能重疊執行，增加 Oracle 負載；設了 `cancel_old` 也不會取消舊的 | M | scheduler 測試：上一輪還在執行時，三種 policy 各自的入列行為 |
| GA-L6 | design 7.1、8.2 | 規劃 → 各 split 平行讀（有名額控制） | **Partial**（CODE） | `FullJob::run_to_completion` 遇到 `ConcurrencySaturated` 走 `_ => {}`，不睡就再 poll（`jobs.rs:520-532`）；`DataInitIncrJob::run` 的快照迴圈也一樣，遇到不可重試的 split 還會無限迴圈（`jobs.rs:864-876`）。可重試的失敗會把租約設成 `now`（`coord-local/src/lib.rs:167-176`），馬上再拿、再讀，沒有退避也沒有次數上限（DataInit CDC 有 `SPLIT_ATTEMPTS = 3`，`datainit.rs:56`；Full 沒有） | 協調存放處（PG）被狂打；同一段 Oracle 範圍一直重讀 | S | 測試：名額被占住時 poll 次數有上限、有退避；同一個 split 失敗超過 N 次就讓 job 失敗 |
| GA-L7 | arch 10 | `ConcurrencyLimiter` 控制「每個 Doris 叢集同時幾個寫入」 | **Partial**（CODE） | CDC 的寫 log 與套用只受單一行程內的 semaphore 限制（`crates/dse-sink-doris/src/lib.rs:248,329`）；叢集層級的 `doris:*` scope 只給 reader、DQ、Reconcile、DDL、Purge 用（`pipeline_executor.rs:53-55`、`runtime.rs:394`） | worker 一多，Doris 的同時寫入數就跟著線性成長 | M | 測試：多個 worker 時，同時進行的 log load 數不超過叢集上限 |

### 1.3 維運

| id | 文件章節 | 宣稱 | 狀態 | 證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|---|
| GA-O1 | design 13.2 | 指標清單 | **Partial**（CODE） | 沒有：`dse_cdc_lag_rows`、`dse_rows_total{op,layer}`（只有 `dse_oracle_rows_total`）、`dse_backoff_total`、`dse_job_duration_seconds`、`dse_job_failures_total`（有類似的 `dse_worker_work_items_failed_total`）、`dse_job_last_success_timestamp`、`dse_source_up`。改了名字的：`dse_cdc_lag_seconds` → `dse_table_lag_seconds`、`dse_cdc_holes(_suspect)` → `dse_table_holes` / `dse_table_suspect_holes`（`crates/dse-server/src/metrics.rs:159-190`）。serial 表的 lag 不是「最後套用到 raw 的 `CDC_CREATED_AT`」，而是從 checkpoint 或批次 id 的雪花時間推算（`models.rs:1164-1192`；engine 的 checkpoint 沒有 `last_cdc_created_at_ms`） | 看不到 Oracle 端積壓了幾筆、來源是否連得上、各工作最後成功的時間；lag 只是近似值 | S–M | `/metrics` 的 golden 測試，逐一列出 design 13.2 的名稱 |
| GA-O2 | design 14（資料品質頁、工作頁、總覽） | 資料品質頁（最近結果、差異明細、立即檢查）；工作頁可以取消、顯示批次大小與退避；總覽有來源連線、最近失敗、DQ 紅燈 | **Partial / Missing**（CODE） | 路由表（`crates/dse-server/src/web.rs:270-330`）和 API 都沒有 DQ 頁，也沒有任何讀 `dq_result` 的端點。工作頁只有 rerun（`/jobs/{id}/rerun`），沒有取消。總覽只有各表的 lag 與 holes（`templates/overview.html`）。「立即檢查」可以改用排程頁的 run-now 代替 | 只能從 Prometheus 看 DQ 結果，查差異明細很不方便 | M | `console_acceptance.rs` 加上 DQ 頁與取消按鈕 |
| GA-O3 | design 1.2、14（來源頁） | 來源頁顯示字典視圖層級、`LAST_ANALYZED`、連線狀態；有「測試連線」 | **Partial**（CODE） | `DictResolver` 已經會快取各層級（`crates/dse-source-oracle/src/dict.rs:88-160`），但沒有接到 server；`templates/sources.html` 只有名稱、DSN、時區、change probe。沒有測試連線的路由 | 權限不足（退到 `USER_`）時看不出來 | S | acceptance：來源頁有層級欄位，測試連線回傳結果 |
| GA-O4 | arch 6.1 | `job_run`、`dq_result` 兩種模式都會持久化（PG 或 `dse_meta`） | **Partial**（CODE） | `dq_result` 只有 PG 實作；沒有 PG 時 worker 用 `InMemoryDqResultSink`（`crates/dse-worker/src/main.rs:199-205`），k8s / s3 / local 模式重啟就沒了。`crates/` 裡沒有 `job_run` 表，工作歷史只能看 WorkQueue（k8s 快照只留 24 小時，arch 5.3） | 非 PG 部署查不到 DQ 歷史和工作歷史 | M | 用 Doris / S3 / SQLite meta 跑 DQ，重啟後還讀得到結果 |
| GA-O5 | design 2.2 | 可疑門檻「每個來源可以設定」 | **Partial**（CODE） | `hole_suspect_after` 是 worker 全域設定（`context.rs:385,427`），`SourceConfig` 沒有這個欄位（`models.rs:27-44`）；`docs/schema.md:200` 的 `source.hole_suspect_after` 沒有實作。server 用固定的 `DEFAULT_HOLE_SUSPECT_AFTER_MS`（`models.rs:999`） | 不同來源的最長交易長度不同時，無法分開設定 | S | config 測試：來源層級的設定會覆寫 worker 預設 |
| GA-O6 | design 2.6 | 最短 / 最長輪詢間隔可以在主控台動態修改、不用重啟 | **Partial**（CODE） | 最短間隔來自 stream 啟動時的 `CdcStreamParams.poll_interval_ms`（`stream.rs:280-286`），執行中不會重讀；最長間隔是常數 `IDLE_MAX_BACKOFF = 5 s`（`stream.rs:1036`）。間隔依活躍度自動調整這部分有做 | 改了要等串流重啟才生效 | S | stream 測試：改設定後，下一步就用新的間隔 |
| GA-O7 | design 2.3；arch 8 | Reconcile 每 1～5 分鐘跑一次、另外每天對一次全天 | **Partial**（CODE） | Reconcile 本身與「整段重抓」（改成送 `AddHoles` 給串流重讀）都有實作（`crates/dse-pipeline/src/runners.rs:1132-1250`），但不會自動建排程；每日全天要另外設一個 `window_minutes = 1440` 的排程 | 沒設排程的表就沒有這道安全網 | S | 建 CDC 表時自動建立預設排程，或在 bootstrap 檢查並告警 |
| GA-O8 | design 10 | 送出前預覽「會影響多少筆」；終點可選；目標可選「只寫 log」 | **Partial**（CODE） | Replay 預覽只有 hw、holes、last_batch 和參數（`approval.rs:623-633`，`api.rs:1439-1487`），沒有筆數。`oracle_cdc` 重播只有起點，會一直重讀到最新，而且一定會套用（`runners.rs:928-972`）。`doris_log` 可以指定 `to_batch` | 送審的人看不出影響有多大 | S–M | preview 回傳估計筆數；`oracle_cdc` 支援 `to_serial` 與只寫 log 的選項 |
| GA-O9 | design 6、4.1 | 每表可設水位欄位、`seq_column`（預設等於水位欄位）、重疊時間、安全緩衝；數字的 `seq_column` 用原值；負數加偏移、小數乘倍數、超過 18 位數拒絕；時間用微秒 | **Partial**（CODE） | 水位欄位就是 `seq_column`，沒辦法分開設（`pipeline_executor.rs:1120-1127`）。重疊時間只能用 job 參數或 worker 全域值，安全緩衝只有全域值（`context.rs:390-391`）。水位欄位一定要是 `DATE` / `TIMESTAMP`（`reader.rs:618-629`）。`seq::map_number`（`crates/dse-core/src/seq.rs:126`）沒有被任何程式呼叫。`watermark_seq` 會先截成毫秒（`crates/dse-engine/src/row.rs:192-204`、`jobs.rs:73-93`） | 數字型的增量表不能用（會明確報錯，不會默默出錯）；同一毫秒內的前後順序無法分辨 | M | 建表驗證測試：數字欄位、負數、超過 18 位數、字串欄位各自的結果 |
| GA-O10 | arch 3；design 6、7.1 | Reader 可以在任何 pod，透過 `WorkQueue` 領 split | **Partial**（CODE） | BatchIncr、Full、DataInit 的 split 都放在行程內的 `Local` 佇列（`context.rs:681-697`）；CDC 的 backlog reader 也是 owner 行程裡的 task（`stream.rs:637-660`）。BatchIncr 的 split 還是一個接一個跑（`jobs.rs:286`） | 大表的整表或增量只能用一個 pod 的資源 | L | 規模測試；改成共用佇列之後，要有多 pod 的一致性測試 |
| GA-O11 | design 1.3 | 秋天撥回、無法分辨時取較早的那個「並告警」 | **Partial**（CODE） | 取較早的時間點有做（`crates/dse-source-oracle/src/tz.rs:136-160`）；但只寫 `tracing::warn!`（`crates/dse-pipeline/src/source.rs:466-480`），沒有指標也沒有通知 | 只能從 log 發現 | S | 讀到有歧義的時間時，計數指標要加一 |

### 1.4 Nice-to-have

| id | 文件章節 | 宣稱 | 狀態 | 證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|---|
| GA-N1 | design 3 | log 可以設定把某些欄位展開成一般欄位，或排除某些欄位 | **Missing** | `DdlOptions` 只有 buckets 和 replication（`crates/dse-sink-doris/src/ddl.rs:57-62`） | log 只能整列放在 VARIANT 裡 | M | DDL golden 測試 |
| GA-N2 | design 7.2 | 使用者可以指定 index 切塊（以及切塊方法） | **Partial** | `PlanRequest.force_index_column` 有欄位（`crates/dse-source-oracle/src/planner.rs:61-65`），但設定、pipeline 都沒有接上 | 無法手動繞過不適合的切法 | S | 設定 → planner 的對照測試 |
| GA-N3 | arch 4.1 | Transform（改名、轉型、遮罩、過濾、計算欄位，Q47）；快速路徑 OCI → CSV；Encoder 有 CSV、CSV + zstd、JSON；依目的地自動選壓縮 | **Missing**（arch 12 本身也標成「設計」） | `crates/dse-core/src/traits.rs:45` 只有 trait，沒有任何實作；正式路徑只用 JSON lines（`log_sink.rs:462`），CSV 和 zstd 只在 `dse-bench` 用到 | 沒有遮罩、過濾，傳輸效率也比較差 | L | — |
| GA-N4 | arch 4.2 | Notifier 支援 Email、Teams、Webhook | **Partial** | 只有 Webhook 和 SMTP（`crates/dse-ops/src/notify.rs:1`） | Teams 只能用一般 webhook 硬接 | S | notifier 格式測試 |
| GA-N5 | arch 11 | HPA / KEDA 依「待處理 split 數」和「CDC 延遲」擴縮 | **Partial** | KEDA 只看 `dse_work_queue_depth{state="pending"}`（`deploy/helm/dse/templates/keda-scaledobject.yaml:24`） | CDC 延遲變高時不會擴容 | S | `helm-check.sh` 檢查 KEDA 觸發條件 |
| GA-N6 | arch 10、12 | 自動找 BE，並依負載分配寫入 | **Partial** | 會用 `SHOW BACKENDS` 找 BE，但分配是 round-robin（`crates/dse-sink-doris/src/lib.rs:427-455`） | — | S | — |
| GA-N7 | design 15 | 原始碼用 shell 打包檔帶進內網 | **Missing** | 只有 `docs/deploy.md` 第 1 節的手動步驟（`cargo vendor`），沒有打包腳本 | 離線部署靠人照文件做 | S | — |
| GA-N8 | design 13.1、arch 8 | 健康檢查（缺號太多、延遲太久、點位很久沒動）是 DQ 的一種檢查 | **Partial** | 改用 PrometheusRule 實作（`DseTableLagHigh`、`DseTableStuck`、`DseSuspectHoles`，見 `deploy/helm/dse/templates/prometheusrule.yaml:25-48`）；「缺號太多」只看可疑缺號，沒有看缺號總數 | 告警裡沒有缺號總數 | S | `alerts-check.sh` 加一條 `dse_table_holes` |

## 2. 應該修改的 Obsolete 文件內容（本次不動設計文件）

| 文件與章節 | 現在的文字 | 實際情況／取代的決定 |
|---|---|---|
| design 2.2 | 可疑缺號的補撈「例如每分鐘一次」 | 每 15 分鐘一次（`crates/dse-core/src/cdc_holes.rs:18-35`） |
| design 2.5 | `max_rows` 預設 50 萬、`max_bytes` 預設 256 MB | `batch_rows` 1 萬（`context.rs:422`）、`max_bytes` 64 MB（`cdc.rs:101-104`）、AIMD 上限是 5 倍 `batch_rows` |
| design 2.7 | 「少於 5 萬筆」就自己讀 | `parallel_split_threshold` 20 萬、`parallel_split_size` 2 萬（`context.rs:437-438`） |
| design 3、11 | log 的保留預設用動態分區自動過期 | log 改用每日 AUTO PARTITION，並明確不開 `dynamic_partition`（`ddl.rs:1-8`）；Purge 的預設方式是 `drop_partition`（`crates/dse-purge-doris/src/request.rs:48-53`）；roadmap 也記錄了這個改動 |
| design 5 | `__write_id` 由引擎產生 | 套用時在 Doris SQL 裡算：先保留一段毫秒範圍，再用 `ROW_NUMBER` 展開（`crates/dse-sink-doris/src/apply.rs:28-31`） |
| design 7.3 | 抽樣抽到約 500 萬筆 | `DEFAULT_SAMPLE_TARGET_ROWS = 200_000`（`planner.rs:20`）；另外依筆數自動決定切塊數（`planner.rs:29-31`） |
| design 9 | 往前多抓 30 分鐘 | 預設 90 分鐘，而且不能短於 `max_transaction_duration`，錨點是舊串流的 coverage point（`crates/dse-engine/src/switch.rs:59`；open-questions 2026-12-18「SwitchSource 往回重跑的時間要涵蓋最長交易」） |
| design 13.1 | 「健康」是 DQ 的一種檢查 | 改由 PrometheusRule 實作（見 GA-N8） |
| design 13.2 | `dse_cdc_lag_seconds`、`dse_cdc_holes` 等名稱 | 已經改名（見 GA-O1）；time 表另外有 `dse_cdc_time_*` |
| design 2、4.1、11、13 | 只描述 serial（`SERIAL_ID`）模式 | 要補上 time capture 模式（`docs/cdc-time-capture.md`）：`__seq` 的 SCN 版編碼、`cdc_rowid`、結算掃描、時間版對帳與 Purge |
| arch 2 | 所有 pod 都是同一個程式，每個 pod 都有主控台 | 分成 `dse-server` 和 `dse-worker` 兩種 Deployment（`deploy/helm/dse/templates/deployment-server.yaml`、`deployment-worker.yaml`） |
| arch 4.2 | 「其他介面：`Scheduler`」 | 沒有 `Scheduler` trait；排程是 worker 的 `crates/dse-worker/src/scheduler.rs` |
| arch 6 | PG 的 fencing 是 `UPDATE … WHERE token <= :token` | 改用 `(token, write_seq)` 一起比（`crates/dse-state-pg/src/lib.rs:1-60`）；Doris 的 sequence column 也是 `write_seq` |
| arch 8 | Reconcile「排程（每 1～5 分鐘）」 | 沒有預設排程，要自己建（見 GA-O7） |
| roadmap 階段 6、7（不在本次範圍，順便列出） | 「`dse-pipeline` 串流執行器尚未接上 Q56」 | 已經接上：串流用的是引擎的 `CdcStreamJob`（`cdc.rs:618,840`），`crates/dse-pipeline/tests/switch_sim.rs:176-185` 驗證了 hole 會關閉並留下稽核紀錄 |

## 3. 已確認有實作的項目（摘要）

design：1.1 B/U 子順序與 UK 軟刪除（`apply.rs` 1-20、情境 E/F）；1.2 `DBA_ → ALL_ → USER_` 解析與快取（`dict.rs`，有測試）；1.3 IANA 時區驗證、轉 UTC、取較早時間點（`tz.rs`，有 Oracle IT）；2.2 hw + holes、永不放棄、範圍讀取（`cdc_holes.rs`，有 proptest）；2.3 Reconcile 的比對與重抓（`dse-reconcile`）；2.4 每次嘗試不同 label、2PC、拒絕 `async`、拒絕 `sync` + 2PC（只有設定檢查，見 GA-L1）；2.5 寫 log 的 `max_wait` 優先順序與 AIMD（減半、+10%、到下限後重試 3 次再暫停）；2.6 change probe（`sql.rs:465-520`，用 `src.change_probe` 開關）、依活躍度調整間隔；2.7 平行 backlog split；3 VARIANT payload、DUPLICATE KEY、每日分區；4 `__seq` 的 LARGEINT 編碼；5 用 `__batch_id` 範圍在 Doris 內套用、同 key 取 `__seq` 最大的；7.1 shadow 與 `swap = true`；7.2 ROWID / index 切塊、NULL 塊、分區、過度切分、有權限時用 extents；7.3 四種切點計算方法；8.1 DataInit（CDC）的 P、追趕、閘門、倒退重播 30 分鐘；8.2 DataInit（增量）；8.4 寫入閘門、TTL/3 續約、`WriteGuard` 失效、commit 前檢查（`guard_it.rs`）；9 輕量 SwitchSource（世代 + 1、二分搜尋）；9.1 Q56（`switch_sim.rs`）；10 三種 Replay 來源與 purge 下界檢查；11 Oracle 的 `DELETE` 與分區清除、Doris 三種清除方式、raw 預設不清、Replay 起點檢查；12 中繼資料欄位命名、`RenameMetaColumns`、`raw_v`；13.1 來源 vs raw（筆數、指紋）、CDC vs log、延遲分類、Notifier；13.3 階段耗時直方圖（`timing.rs:4,28-38`）；14 axum + askama、中英雙語、帳密登入 + OIDC、雙人覆核與緊急單人執行、頁面規則測試；15 `SecretProvider`、協調模式與各種存放處、`meta:write` 鎖、`scripts/s3-cas-check.sh`。

architecture：4.2 一致性測試（`crates/dse-core/src/conformance.rs`）；5、5.3 k8s 與 S3 選主、快照、`DSE_K8S_SNAPSHOT_INTERVAL_SECS`、`/internal/v1/work/resubmit`、一表一流、`DseLeaderSnapshotLoading`；6 三種 StateStore 與 S3 舊物件清除；6.1 ConfigStore 的各種協調組合、`/internal/v1/console/op`、CLI `config export/import` 與 `meta show/history/set-profile/rename`；7 cron + IANA 時區、TriggerDedup、misfire；8 暫停時 lease 不放、checkpoint 不前進（CDC）；8.1 fencing 與優雅停機（`dse_worker_shutdown_timeout_total`）；8.2 OOM 冷卻與 4 個環境變數；11 Deployment、`terminationGracePeriodSeconds`、PDB、Lease、NetworkPolicy。

## 4. 數量統計

| 狀態 | 正確性 | 負載安全 | 維運 | nice-to-have | 合計 |
|---|---|---|---|---|---|
| Contradicted | 1（GA-C1） | 2（GA-L1、GA-L5） | 0 | 0 | 3 |
| Partial | 2（GA-C2、GA-C3） | 3（GA-L2、GA-L6、GA-L7） | 11（GA-O1～GA-O11） | 5（GA-N2、GA-N4、GA-N5、GA-N6、GA-N8） | 21 |
| Missing | 2（GA-C4、GA-C5） | 2（GA-L3、GA-L4） | 0 | 3（GA-N1、GA-N3、GA-N7） | 7 |
| **差距合計** | **5** | **7** | **11** | **8** | **31** |
| Obsolete 文件內容 | | | | | 15（含 1 項 roadmap） |
| 已確認有實作（第 3 節，約略） | | | | | 約 60 項宣稱 |

可信度：GA-C1 用測試實際跑過（CONFIRMED），其餘都是逐行讀程式（CODE）。最優先處理的是 GA-C1、GA-C2、GA-C3、GA-C4、GA-C5，以及 GA-L1。

## 附錄 A：GA-C1 的重現測試（暫時加在 `crates/dse-engine/tests/scenarios.rs`，沒有提交）

```rust
#[tokio::test]
async fn gap_probe_batch_incr_saturated_advances_watermark() {
    use dse_core::traits::ConcurrencyLimiter;
    with_timeout(async {
        let h = Harness::new("MFGA");
        let cfg = BatchIncrConfig {
            table: "orders_incr".into(), schema: lot_schema("orders_incr"),
            worker_id: "incr-1".into(), job_id: 1, epoch: 0,
            lease_ttl: Duration::from_secs(30), overlap: Duration::from_secs(60),
            safety_buffer: Duration::from_secs(5), max_split_window: Duration::from_secs(30),
            max_splits: 16,
        };
        let run = |job: u64| {
            let mut c = cfg.clone();
            c.job_id = job;
            let h = &h;
            async move {
                // production: ctx.private_reader() makes a fresh Local queue per run
                let q = Arc::new(Local::new(Arc::clone(&h.clock) as _));
                let rd = ReaderRuntime::new("incr-worker", Arc::clone(&q) as _, Arc::clone(&h.coord) as _,
                    ReaderConcurrency::for_endpoints("MFGA", 4, "DORIS_MAIN", 4, Duration::from_secs(30)),
                    Duration::from_secs(10), h.shutdown.clone());
                BatchIncrJob::run_round(&c, Arc::clone(&h.coord) as _, Arc::clone(&h.oracle) as _,
                    Arc::clone(&h.doris) as _, Arc::clone(&h.coord) as _, q as _, &rd, &h.gate,
                    RawTarget::Live, None).await.unwrap()
            }
        };
        h.oracle.insert("orders_incr", "O0", 5).unwrap();
        h.clock.advance(Duration::from_secs(10));
        assert_eq!(run(1).await.rows_written, 1);
        h.oracle.insert("orders_incr", "O1", 10).unwrap();
        h.clock.advance(Duration::from_secs(600));
        let mut held = Vec::new();
        for i in 0..4 {
            held.push(ConcurrencyLimiter::acquire(&*h.coord, "oracle:MFGA", &format!("other-{i}"), 4,
                Duration::from_secs(600)).await.unwrap().unwrap());
        }
        let r2 = run(2).await;            // rows=0 splits=0, watermark advanced anyway
        for l in held { ConcurrencyLimiter::release(&*h.coord, &l).await.unwrap(); }
        h.clock.advance(Duration::from_secs(10));
        run(3).await;
        assert!(!lot_raw_v(&h.doris, "orders_incr").contains_key("O1")); // O1 lost for good
        let _ = r2;
    }).await;
}
```

執行結果（`cargo test --offline -p dse-engine --test scenarios gap_probe`，0.00 s）：`PROBE r2 rows=0 splits=0`；`PROBE r3 rows=0 has_O1=false`；測試通過，也就是確認了缺陷。修好之後，最後那個 assert 應該反過來（`contains_key("O1")` 要成立）。
