# 設計與程式碼差距稽核 GAP-C（2026-12-23）

範圍：
- `docs/open-questions.md`：所有已回答的問題、討論結論與決策；
- `docs/load-safety.md`、`docs/cdc-time-capture.md`、`docs/oracle-cdc-trigger.md`、`docs/testing.md`；
- `docs/backlog/audit-backlog-2026-12-22.md`；
- `docs/reviews/*.md` 中仍標示為未完成的項目。

GSS 動態細切（design 7.2）與 `CLUSTERING_FACTOR` 自動選軸已由其他任務處理，本報告不列。

方法：
- 讀 `gap-c` 分支（自 `integ-failed`，HEAD `7460725`）的程式碼與測試，不只搜尋名稱。
- 文件提到的測試名稱逐一確認存在：time-capture、load-safety、backlog 各節共約 90 個，全部存在。
- 執行 `python3 scripts/tier-guard.py`，結果為 `tier-guard OK: 93 integration targets verified (tier0=46, tier1=43, tier2=4)`。
- 沒有跑 cargo 測試：本 worktree 的 `.cargo-home` 是空的，離線模式無法解析相依套件。
- 沒有改動任何正式程式碼。

判定標準：
- Implemented：在 `file:line` 找得到實作，有測試的話也列出。這類只在第 4 節摘要。
- Partial：做了一部分，缺的部分寫明。
- Missing：沒有實作。
- Contradicted：程式碼的行為和文件不同。
- Obsolete：文件內容已被後來的決定取代。

排序：資料正確性 > 負載安全 > 維運 > 錦上添花。

---

## 1. Partial／Missing／Contradicted 清單

修正規模：S 約 1 天內，M 約 2～4 天，L 一週以上。

### 1.1 資料正確性

| id | 文件出處 | 設計主張 | 判定與證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|
| GC-01 | open-questions Q8；`SyncTableConfig.uk_cols`（必填、identity 等級） | 使用者指定的 UK 就是 raw 的 key | **Contradicted**。<br>• worker 由設定組 `TableSpec` 時寫死 `schema_options: SourceSchemaOptions::default()`（`crates/dse-worker/src/pipeline_executor.rs:1146`），`unique_key` 永遠是 `None`。<br>• 所以 `resolve_unique_key` 一律先取 Oracle PK，再取第一個 UK constraint（`crates/dse-source-oracle/src/schema.rs:841-856`）。<br>• worker／pipeline 的 key 解析完全沒讀 `uk_cols`，只有 DQ 用它（`crates/dse-worker/src/dq_executor.rs:544`）。 | • raw 的 key 可能和操作者設定、DQ 比對用的 key 不同。<br>• 只有 unique index、沒有 constraint 的表會被 bootstrap 拒絕，設定也沒辦法表達。<br>• 經雙人覆核改 `uk_cols` 其實沒有作用。 | S | 單元測試：`uk_cols` 和 PK 不同的 `SyncTableConfig` 經 loader 產生的 `TableSchema.unique_key == uk_cols`；只有 unique index 的表可以 bootstrap。 |
| GC-02 | open-questions Q35（「一律走 data init；換完舊 checkpoint 作廢」） | 換模式、換來源、換 CDC 表都要經過 DataInit（或 SwitchSource），舊 checkpoint 作廢 | **Partial**。<br>• 已核准的 `UpdateTableIdentity` 只寫回設定：`crates/dse-server/src/approval.rs:501-519`。<br>• 不會排 DataInit，不會讓世代 +1，也不會清 checkpoint。<br>• 例外只有 meta 欄位，會被拒絕。<br>• `mode`、`cdc_table`、`src_table` 改了之後，stream 照舊從原 checkpoint 的 serial `hw` 繼續。<br>• `source` 欄位不同時，實際讀取來源跟著 checkpoint 的 `source_name`（`pipeline_executor.rs:1012-1021`），所以「改來源」不會生效。 | 換了 queue table（例如新表的 SERIAL_ID 從 1 開始）時，舊的 `hw` 會讓新表 `≤ hw` 的列被跳過，**可能掉資料**。這點需要一個測試來確認。 | M | 整合測試（fake）：有 checkpoint 的表核准改 `cdc_table`，下一輪必須是「拒絕」或「自動 DataInit／重設」，不能沿用舊 `hw`。 |
| GC-03 | open-questions 2026-12-17 第四次討論 32（DST：批次增量的重疊時間至少 1 小時） | 有日光節約的來源，批次增量的 overlap ≥ 1 h | **Missing**。<br>• `incr_overlap` 預設 300 s（`crates/dse-pipeline/src/context.rs:432`），可以被 `BatchIncrParams.overlap_seconds` 覆寫（`runners.rs:330`）。<br>• 沒有任何「DST 時區＋不帶時區的水位欄位時，overlap 必須 ≥ 3600 s」的檢查（runners、bootstrap、models 都沒有）。 | 秋天回撥那一小時更新的列，水位會換算成較早的瞬間（`tz.rs:139`，取 earliest），可能落在 `W − overlap` 之前而**漏抓**。只能等下一次整表修正。 | S | 單元測試：America/Los_Angeles 來源、`DATE` 水位欄位、overlap 300 s 時，設定檢查或 bootstrap 拒絕；3,700 s 時接受。 |
| GC-04 | open-questions 第三次討論 3b（`seq_column` 規則）、第一次討論 3a | `seq_column` 可以和水位欄位不同；數字欄位用原值（負數加 offset、小數乘固定倍數、超過 18 位拒絕、字串拒絕）；時間存微秒 | **Partial**。<br>• `seq_column` 直接當水位欄位用（`pipeline_executor.rs:1120-1128`）。<br>• `watermark_seq` 只處理時間，精度是毫秒，整數被當成 epoch 毫秒（`crates/dse-engine/src/jobs.rs:75-93`、`crates/dse-engine/src/row.rs:192-203`）。<br>• `max_watermark` 只能讀 Timestamp（`crates/dse-pipeline/src/source.rs:248-275`）。<br>• `seq::map_number`／`map_string` 有寫（`crates/dse-core/src/seq.rs:124-163`），但沒有呼叫端。 | • 用數字欄位當水位的 batch_incr 表跑不起來（讀不到 MAX）。<br>• 同一毫秒內兩次更新平手，結果看 Doris 載入順序。<br>• 「欄位不合法就在設定時拒絕」沒有做，要到執行時才失敗。 | M | 單元測試：`NUMBER` 水位（含負數、小數）的 `watermark_seq` 和 `max_watermark`；`VARCHAR2` 的 seq_column 在設定時就被拒絕。 |
| GC-05 | open-questions 第六次討論 6（Replay 來源／起點／終點／目標）；cdc-time-capture 第 4 節 | Replay 可以從 Oracle CDC 重抓，可以指定終點，也可以選「只寫 log」或「寫 log 再套用」 | **Partial**。<br>• `ReplayMode::OracleCdc` 只走 serial 路徑：`binary_search_serial_by_time`、`max_serial_id`、`rewind_to`（`crates/dse-pipeline/src/runners.rs:928-975`、`crates/dse-pipeline/src/ops.rs:316-336`），沒有 time 模式分支。<br>• time 表會在 Oracle 端以缺欄位錯誤失敗，不是清楚的拒絕。<br>• OracleCdc 沒有終點參數，也沒有「只寫 log」選項。 | • time 表只能靠對帳修補或 DataInit 重抓，沒辦法用 Replay。<br>• 不會弄壞資料，因為一定失敗。 | S（明確拒絕）／M（time 版 rewind：重設 `hw_ts` 和 ledger） | 單元測試：time 表的 `oracle_cdc` replay 回 `InvalidInput`，而且 checkpoint 不變。 |
| GC-06 | open-questions Q36、Q44（雪花 ID：worker 編號由 leader 分配、不重複） | `__write_id`／`__log_id` 全域唯一 | **Contradicted**。<br>• worker 編號是 `FNV(worker_id) % 1024`（`crates/dse-engine/src/jobs.rs:37-44`），沒有分配機制。<br>• 同一個 process 裡有多個同編號的 generator：`cdc.rs:313`、`jobs.rs:48`、`runners.rs:175`、`datainit.rs:587`。<br>• `snowflake.rs:2` 自己就要求「各 generator 的 worker 編號唯一」。 | 低。<br>• ID 可能重複：5 個 pod 時編號相撞的機率約 1%。<br>• apply 用 log_id 決勝時只比同一批內的列，而同一批由同一個 generator 產生，所以目前不影響 raw 的正確性。 | M | 單元測試：同一個 process 兩個 generator 共用編號會撞號，改成共用 generator 或由租約分配編號後不再撞號。 |

### 1.2 負載安全

| id | 文件出處 | 設計主張 | 判定與證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|
| GL-01 | open-questions 第五次討論 F、Q46；`ScheduleConfig.overlap_policy` | 上一輪還沒跑完時，依 `skip`（預設）／`queue`／`cancel_old` 處理 | **Contradicted**。<br>• `overlap_policy` 只在 `models.rs:367-374` 驗證、儲存。<br>• `LeaderlessScheduler` 對每個到期的觸發都直接 `enqueue`（`crates/dse-worker/src/scheduler.rs:340-350`），不看同一排程是否有工作正在跑。<br>• `OverlapPolicy`／`Action::CancelOldThenStart`（`crates/dse-core/src/schedule.rs:36-58`）在 worker 和協調層都沒有被呼叫。 | • 長的 DQ、Full、BatchIncr、Purge 會重疊執行，Oracle／Doris 負載倍增。<br>• Full 和 DataInit 有表級租約，會互相等或失敗。<br>• 預設的 `skip` 實際上表現得像 `queue`。 | M | worker `tests/scheduler.rs`：同一排程的上一筆工作仍被租用時，`skip` 不入列，`queue` 等上一筆完成才入列，`cancel_old` 先取消再入列。 |
| GL-02 | open-questions Q45（DataInit 雙寫負擔，「同時進行的 DataInit 由 leader 限制，預設 2 張」） | 叢集內同時跑的 DataInit 預設 ≤ 2 | **Missing**。<br>• DataInit、SwitchSource 執行時不取任何叢集名額（`pipeline_executor.rs:1555-1590`）。<br>• 只有 RenameMetaColumns／bootstrap 用 `doris:ddl`，Reconcile 用 `doris:reconcile`（`pipeline_executor.rs:53-55`、`871-888`）。 | 同時大量 DataInit 時，raw 和 shadow 雙重套用、多份 snapshot 讀取都沒有上限。 | S | 比照 `midnight_purge_and_dq_burst_respects_cluster_caps`：20 個 DataInit 同時入列，並行數 ≤ 2（新 scope `doris:datainit`）。 |
| GL-03 | open-questions Q10、Q19（最大 10 億列、3 BE 以上）；`DdlOptions` 文件「None = BUCKETS AUTO」 | 建表的分桶數依資料量決定 | **Contradicted（需確認是否為刻意）**。正式的 worker 與 server 都寫死 `buckets: Some(1)`（`crates/dse-worker/src/main.rs:158`、`crates/dse-server/src/main.rs:395`），所有 log 和 raw 都是 `BUCKETS 1`。 | 大表的寫入、compaction、MOW 合併都集中在單一 tablet，容易碰到 `-235`；也和 load-safety 的 Doris 預算假設不一致。 | S | DDL 單元測試：預設不帶 `buckets` 時產生 `BUCKETS AUTO`，可以由設定覆寫。 |
| GL-04 | security-review-2026-12-23 #7；load-safety「`api_token::touch_last_used` 每張 token 至少間隔 60 s」 | 每個 token 最多約每分鐘寫一次 | **Partial**。<br>• Doris store 有節流。<br>• PG store 每個 API 請求都 `UPDATE dse_api_token`（`crates/dse-server/src/stores.rs:634-643`，由 `tokens.rs:317` 每次呼叫），SQLite／S3 也沒有節流。<br>• `audit_role_difference` 每個請求都寫一筆稽核（`tokens.rs:325-350`）。 | API 用量大時，PG／稽核 store 的寫入量隨請求數成長。 | S | 計數 fake：10 秒內 100 個 API 呼叫，PG `touch_last_used` ≤ 1 次；角色不同時的稽核每個 token 每分鐘 ≤ 1 筆。 |
| GL-05 | load-safety「PG／SQLite」的「尚未做」 | `lease()` 的成本不隨已租出的數量成長 | **Partial（文件已註明）**：`lease()` 的 `NOT EXISTS` 要略過所有仍被持有的列，3,000 表時初始派發 178 秒。 | 大量表時派發慢，接手時間變長。 | M | 擴充 `coordination_scale`：3,000 表的初始派發時間上限。 |

### 1.3 維運

| id | 文件出處 | 設計主張 | 判定與證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|
| GO-01 | open-questions Q35（「各種任務要能夠暫停」，主控台按鈕 + CLI） | 所有工作都能暫停／恢復，暫停時 lease 留著、checkpoint 不前進 | **Partial**。<br>• CDC stream 的表級暫停已實作，lease 保留（`crates/dse-pipeline/src/stream.rs:459-490` 讀 `sync_table` 設定的 `paused`）。<br>• 但只有主控台能操作（`crates/dse-server/src/web.rs:1923-1935`），沒有 API，也沒有 CLI（`dse tables` 沒有 pause 子命令，`crates/dse-cli/src/cli.rs:202-222`）。<br>• 執行中的 DataInit、Full、BatchIncr、Replay、Purge 沒有暫停機制，只能暫停排程。 | 自動化或腳本沒辦法暫停表；長工作也沒辦法暫停。 | S（API／CLI）／M（工作暫停） | e2e：`dse tables pause/resume` 寫入稽核，stream 在下一個 control poll 內停止推進。 |
| GO-02 | open-questions 第五次討論 E、第七次討論 5（「備份表保留 N 小時，可以一鍵換回來」） | 一鍵換回備份表 | **Missing**。`/api/v1` 路由、CLI、主控台都沒有 swap-back 或還原的操作（見 `crates/dse-server/src/api.rs` 路由表）；`swap.rs` 只有往前換表。 | DataInit／Full 換表後發現問題，只能手動在 Doris 執行 `REPLACE WITH TABLE`，繞過寫入閘門和稽核。 | M | IT：DataInit 後執行 swap-back（需雙人覆核、在寫入閘門下），Live 回到換表前的列數，之後的 CDC 照常套用。 |
| GO-03 | 同上（「之後自動 drop」） | 備份表到期自動刪除 | **Partial**。<br>• 只有 `PurgeTarget::Backup` 的 purge 工作會刪（`crates/dse-worker/src/purge_executor.rs:472`）。<br>• 沒有預設排程，必須自己建。 | 沒建排程時，備份表會一直留著，佔空間。 | S | 預設排程，或在 Full／DataInit 完成時排一次清理；測試：保留期過後該表被 drop。 |
| GO-04 | open-questions Q48（倒退重播「預設 30 分鐘，每張表可以設定」） | 每張表可以設定 rewind window | **Partial**。<br>• `rewind_window` 是全域值 30 分鐘（`crates/dse-pipeline/src/context.rs:430`）。<br>• 表設定裡沒有這個欄位，`dse-worker` 的 `main.rs:117-154` 也沒有開放調整。 | 不能為延遲大的表放大重播範圍。 | S | 單元測試：表設定的 `rewind_window_secs` 傳到 DataInit 的 `rewind_window`。 |
| GO-05 | open-questions Q29（「超過 1 小時（可逐 source 設定）只標成可疑」） | `hole_suspect_after` 可以逐來源設定 | **Partial**。全域固定 1 小時（`context.rs:427`），worker 沒有開放調整。 | 長交易較多的來源，缺號會過早標成可疑，只影響告警。 | S | 單元測試：source 設定的值傳進 tracker。 |
| GO-06 | open-questions 第七次討論 1、第二次討論 4（「每張表可以改用其他方法，主控台附說明」「也可以逐表手動指定」） | 每張表可以選切塊統計方法（`sample_block`／`extents`／`histogram`／`index_ffs`）和指定 index 欄位 | **Missing（設定沒接上）**。<br>• `PlanRequest.method` 和 `force_index_column` 都有（`crates/dse-source-oracle/src/planner.rs:56-70`）。<br>• 但 pipeline 只用 `build_snapshot_plan_requests` 的固定順序（`crates/dse-pipeline/src/source.rs:278-313`），表設定和主控台都沒有對應欄位。<br>• 這和 CF-axis 任務有關，但「逐表手動指定」是另一回事。 | 抽樣不準的表沒辦法改用其他方法；IOT／view 沒辦法指定 index 欄位。 | S～M | 單元測試：表設定 `chunk_method = index_ffs`、`chunk_column = X` 傳到 `PlanRequest`。 |
| GO-07 | open-questions 2026-12-18 實作決策（「沒有指定精度的 NUMBER … 之後要能逐欄覆寫」） | 每一欄的 NUMBER 對照可以覆寫 | **Partial**。`SourceSchemaOptions.number_overrides` 有實作，也有測試（`schema.rs:87-95`、`oracle_types_it.rs:207`），但 worker 一律傳 default（`pipeline_executor.rs:1146`），表設定和 API 都沒有欄位。 | 不帶精度的 `NUMBER` 只能是 `DECIMAL(38,10)`，有小數超過 10 位的資料時，**寫入會失敗或被截斷**。截斷與否看 Doris 的 strict 設定，需要確認。 | S（和 GC-01 一起） | 同 GC-01：設定的 overrides 傳進 bootstrap。 |
| GO-08 | open-questions Q15（「log 保留天數應該在建立表的時候可以選擇」）、第八次討論 2（raw 想用分區清除，建表時要規劃分區欄位） | 建表時可以設定 log 保留天數，raw 可以選分區欄位 | **Partial**。<br>• log 的保留只能另外建 purge 排程（`ddl.rs:1-8` 註明不用 dynamic partition）。<br>• raw 的 DDL 沒有任何 `PARTITION` 選項（`crates/dse-sink-doris/src/ddl.rs:400-407`），所以 raw 的 drop／truncate partition purge 只能用在自己手動建的表。 | 忘了建 purge 排程時，log 會無限成長；raw 實際上只能用輕量 DELETE 清除。 | M | DDL 單元測試：raw 指定分區欄位（必須在 key 裡）時產生 `AUTO PARTITION`；建表時設定的保留天數會產生 purge 排程。 |
| GO-09 | open-questions 第十次討論 2、Q54（「每張表都可以調整」，筆數、位元組、秒數） | 每張表可以設定 `max_rows`、`max_bytes`、`max_wait` | **Partial**。只有 `max_wait_ms` 可以逐表設定（`models.rs:120-124`）；`max_rows`／`max_bytes` 寫死在 `crates/dse-engine/src/cdc.rs:101-102`。 | 寬表或熱表沒辦法調整位元組上限。 | S | 單元測試：表設定的上限傳到 `TriggerPolicy`。 |
| GO-10 | open-questions 第十次討論 2（「每張表目前的批次大小和退避次數都做成指標」）、2026-12-20 OOM 恢復 | 有 AIMD 批次大小、退避次數、OOM 暫停的指標 | **Partial**。只有 `dse_batch_size_current{table}`（`crates/dse-worker/src/metrics.rs:10`），沒有退避次數和 OOM 暫停（次數、狀態）的指標；OOM 暫停只發告警。 | 看不出哪些表正在退避，也看不出它的冷卻時間。 | S | `worker_local` 指標測試：OOM 後出現 `dse_aimd_backoff_total{table}`、`dse_oom_paused{table}`。 |
| GO-11 | open-questions 第六次討論 1、第 43 題的整理（「主控台的來源頁顯示目前用的是哪一層」「主控台會顯示 `LAST_ANALYZED`」） | 主控台顯示字典層級（DBA_／ALL_／USER_）和統計資料的更新時間 | **Missing**。<br>• `DictResolver` 有實作（`crates/dse-source-oracle/src/dict.rs`），`TableMeta.last_analyzed` 也有讀出（`metadata.rs:61`）。<br>• 但 server、worker 都沒有輸出這兩項（搜尋 `dse-server`、模板都沒有）。 | 不知道統計是不是太舊、切塊為什麼不準。 | S | 主控台頁面測試：sources／tables 頁面出現 dict level 和 `LAST_ANALYZED`。 |
| GO-12 | open-questions 第一次討論 2（「每 1～5 分鐘跑一次對帳，另外每天對一次全天」） | 對帳定期自動執行 | **Partial**。對帳要自己建排程，沒有預設排程，也沒有「表啟用後自動建立」。 | 沒建排程的表，缺號只靠 stream 的補撈；time 表沒有對帳浮水印時，purge 會被擋住（這是安全的）。 | S | 建表時自動建立預設的 Reconcile 排程（可以關掉）；測試確認有建立。 |
| GO-13 | open-questions 第四輪 FullFinalize（「跑快速 DQ」） | Full 換表前先跑快速 DQ | **Partial**。只做 shadow 列數 ≥ 預期的檢查（`crates/dse-engine/src/jobs.rs:456-471`），沒有 DQ。DataInit 換表前不檢查是後來的決定（Q49），但 Full 的這條沒有被撤銷。 | Full 換表前少一道檢查。 | S | 換表前 count／指紋不一致時不換表，只告警。 |
| GO-14 | open-questions Q25（「repo 的複製要學 shell 那招」，自解壓 bundle） | 提供離線部署的 shell bundle | **Missing**。`docs/deploy.md` 第 1 節只有 image mirror、`cargo vendor`，`deploy`、`dev`、`scripts` 都沒有 bundle 腳本。 | 內網部署要手動搬檔案。 | M | 腳本測試：在空目錄產生 bundle 再解開，得到可建置的 repo 和 helm chart。 |
| GO-15 | 2026-12-19 security #5「Still open」、purge 稽核第四輪「尚未做」 | 所有 purge 的核准都附 preview | **Partial（已知）**：<br>• 沒設定 Doris 的 server 沒有 previewer（`dse-server/src/main.rs:398-410` 只在有 Doris 設定時安裝）；<br>• Oracle CDC 和備份表的 purge 沒有 preview（`purge_preview.rs:248`）；<br>• `emergency_execute` 不算 preview（`approval.rs:1092-1185`）。<br>worker 仍會執行固定截止點與夾限，不會多刪。 | 核准者看不到要刪的範圍。 | M | 單元測試：OracleCdc purge 送審時附 `estimated_rows`（用 Oracle 的 preview）。 |
| GO-16 | testing.md 第一個表格（Tier 1 < 15 分鐘） | Tier 1 在 15 分鐘內完成 | **Partial（文件已記錄未達成）**：最近一次完整跑 4,838 秒（`testing.md:296-298`），22 日的報告測試加額外時間 1,759.5 秒。 | 回歸太慢，live 測試很少完整跑一次。 | L | — |

### 1.4 錦上添花

| id | 文件出處 | 設計主張 | 判定與證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|
| GN-01 | open-questions Q47、第五次討論 B | 第一版做內建 transform（改名、轉型、遮罩、過濾、計算欄位） | **Missing**。只有 `Transform` trait（`crates/dse-core/src/traits.rs:45-48`），沒有任何實作，也沒有接進 pipeline。 | 沒辦法遮罩或過濾欄位。 | M | 每個內建 transform 的 Arrow 單元測試，以及 pipeline 依設定串接的測試。 |
| GN-02 | open-questions 第五次討論 B（encoder：CSV／CSV+zstd／JSON／Parquet；快速路徑 OCI→CSV）、D（遠端 Doris 自動開 zstd） | 可以選 encoder，有快速路徑，遠端自動壓縮 | **Missing（正式路徑）**。正式的 log 和 raw 一律串流 JSON（load-safety「`encode_log`／`encode_flat`」）；`DorisEncoder`（CSV、zstd，`crates/dse-sink-doris/src/lib.rs:50`）只有 `dse-bench` 在用。 | 少了文件估計的寫入加速（約 15%）和頻寬節省（約 1/6）。 | M | 比照 bench：同一批資料用 CSV+zstd 和 JSON 寫進 Doris，結果相同。 |
| GN-03 | open-questions 第五次討論 B（`Notifier`：Email、Teams、Webhook；`SecretProvider`：環境變數、K8s Secret、Vault） | 支援 Teams 通知與 Vault | **Partial**。<br>• 通知有 Webhook、SMTP（`crates/dse-ops/src/notify.rs:215,450`），沒有 Teams 專用格式。<br>• 密碼來源有 env、file、K8s（`crates/dse-ops/src/secrets.rs`、`crates/dse-coord-k8s/src/secret.rs`），`vault:` 會明確回「不支援」（`secrets.rs:668`）。 | 低。Teams 可以用通用 webhook 頂替，但格式不對。 | S／M | 各 provider 的單元測試。 |
| GN-04 | open-questions 第五次討論 D（AQE：執行中依實際速度重新切 split） | 執行時調整 split 大小 | **Missing**（和 GSS 細切相關，GSS 已有其他任務處理）。 | 大表尾端的 split 拖慢整體。 | M | 和 GSS 一起測。 |

---

## 2. 該修改的過時文件內容（Obsolete；本任務沒有修改設計文件）

1. **open-questions 第十次討論 2 與 Q54**：批次預設值寫的是「50 萬筆／256 MB／15 秒」。現行值是 10,000 列（`crates/dse-engine/src/cdc.rs:101`）、64 MiB（`cdc.rs:102`，load-safety「`trigger.max_bytes`（預設 64 MiB）」）和 2 秒（`crates/dse-core/src/batching.rs:25`）。
2. **open-questions 第七次討論 1**：`sample_block`「抽到大約 500 萬筆」。現行 `DEFAULT_SAMPLE_TARGET_ROWS = 200_000`（`planner.rs:20`，backlog WP-02）。
3. **open-questions 第一次討論 5、「分散式架構與資料流」、第四次討論的故障處理**：還寫著「label 冪等、重送會被 Doris 擋下」。這已被第六次討論 4 和第七次討論 4 取代：log 允許重複，label 每次不同，只用來追查。建議在舊段落加註。
4. **open-questions Q50**（「raw 不做 purge，作廢」）與第七次討論 6：已被第八次討論 2 取代（raw 也支援三種清除，預設關閉），第 42～55 題整理也已修正。舊段落建議加註。
5. **load-safety「Oracle CDC 負載預算」最後一行**：「尚未做：同一來源多張表合併成一個 `change_probe`」。這已完成（`crates/dse-pipeline/src/probe.rs`、`cdc_probe_budget`，backlog 第 6 節）。
6. **backlog WP-01「Concrete Fix」4**：寫 `stmt_cache_size` 預設 128；實作和 load-safety 都是 64。
7. **backlog 第 4 節的 WP-03 狀態列**：仍寫「Partial／Missing (a) grouped change_probe」，和第 6 節（Done）矛盾。
8. **testing.md「As of 2026-12-23, all 86 … (40 / 43 / 4)」**：現在 `tier-guard` 是 93（46 / 43 / 4）。
9. **security-review-2026-12-23 Informational**：「Scheduled purge jobs carry no cutoff and always error」已經不成立。排程的 purge 用 `scheduled_fire_at + retention_days` 算截止點（`crates/dse-worker/src/purge_executor.rs:345-352`）。
10. **2026-12-19-security-server-cli #5「Still open」**：其中兩點已修正（purge 稽核第四輪）：「worker 對 `dynamic_partition_ttl` 不執行 `preview.partitions`」和「request builder 是 worker 的複本」。現在 worker 和 server 共用 `dse-purge-doris` 的 `build_doris_purge_request`。
11. **2026-12-19-purge-jobs-dq-state「還需要別人改的地方」**：五項程式碼待辦都已完成。
    - `with_raw_partition_time_zone_name`：`purge_executor.rs:421`。
    - PG checkpoint 的 `(token, write_seq)`：`crates/dse-state-pg/src/lib.rs:135-147`。
    - pipeline 工作的 `verify_approved_job`：`pipeline_executor.rs:1507-1518`。
    - DQ `Inconclusive` 告警：`dq_executor.rs:680`。
    - Replay 帶 epoch：`runners.rs:946`。
    - 「設計備忘：DorisConfigStore 的 CAS 競態」也已處理：pg／local 用 `MetaWriteLock` 序列化（`crates/dse-worker/src/stores.rs:310-316,346-356`），k8s／s3 由 leader 統一寫入（`stores.rs:431-436`）。
12. **cdc-time-capture 3.1**：「估計筆數太多就把時間範圍切半（切成平行 split）」。7.2 的實作是用 `split_range` 切段後**逐段**讀，建議改寫。
13. **open-questions 第五次討論 A 的 index 例子**（`SAMPLE (2.5)` 抽 500 萬筆）：第六次討論 2 已更正，原段落建議加註。

---

## 3. 統計

| 類別 | 數量 |
|---|---:|
| Contradicted | 4（GC-01、GC-06、GL-01、GL-03） |
| Partial | 20（GC-02、GC-04、GC-05、GL-04、GL-05、GO-01、GO-03、GO-04、GO-05、GO-07、GO-08、GO-09、GO-10、GO-12、GO-13、GO-15、GO-16、GN-03，以及 GO-06、GN-02 的部分） |
| Missing | 7（GC-03、GL-02、GO-02、GO-11、GO-14、GN-01、GN-04） |
| Obsolete 文件段落 | 13 |

GO-06 與 GN-02 的程式碼存在但沒有接上，表格標成 Missing，這裡算進 Partial，避免重複計算；表格共 32 列。

依優先順序：

| 優先順序 | 數量 | 項目 |
|---|---:|---|
| 正確性 | 6 | GC-01～GC-06。真正有掉資料風險的是 GC-02、GC-03 和 GC-01 |
| 負載安全 | 5 | GL-01～GL-05 |
| 維運 | 16 | GO-01～GO-16 |
| 錦上添花 | 4 | GN-01～GN-04 |

## 4. 已確認實作（摘要，不列入上表）

- **open-questions**：
  - `__seq` 的 LARGEINT 編碼（`dse-core/src/seq.rs`）。
  - 缺號永不丟棄、可疑標記與依年齡退避（`cdc_load_budget`）。
  - Q56 切換來源的 hole 在 `max_transaction_duration` 後最後讀一次再關閉，有稽核和指標（`dse-engine/src/switch.rs:241-261`、`dse_switch_hole_*`）。
  - SwitchSource 預設往回 90 分鐘，太短就報錯（`switch.rs:55-80`）。
  - 字典 `DBA_ → ALL_ → USER_` 解析（`dict.rs`）。
  - 切塊四種方法和 4～8 倍 oversplit（`planner.rs`）。
  - group commit 只有 off／sync，sync 不能和 2PC 一起用（`models.rs:293-308`）。
  - AIMD：OOM 減半，連續成功後加 10%，在下限退避後暫停，自動恢復而且冷卻時間遞增（`batching.rs:62-135`、`stream.rs:459-490`）。
  - change probe 逐來源開關（`pipeline_executor.rs:913`）。
  - S3 checkpoint 只新增不覆蓋、保留 10 份（`dse-state-s3/src/lib.rs:103`）。
  - 存放處各自選擇，SQLite 只能搭配 local，K8s 預設 Doris（`store_select.rs:101,615-626`）。
  - S3 協調啟動時自我檢測條件寫入（`dse-coord-k8s/src/s3.rs:122-146`）。
  - misfire 預設補跑一次（`scheduler.rs:300-338`）。
  - TriggerDedup。
  - Replay 的 purge guard 與 epoch。
  - purge：Doris 三種方法、Oracle DELETE 與 TRUNCATE PARTITION、raw 預設關閉。
  - meta 欄位可改名，帶 `dse:meta=` comment，`raw_v` 依對應建立。
  - `__write_id`／`__log_id` 欄位。
  - 雙人覆核、緊急單人執行、OIDC。
  - DQ 只告警。
  - 「立刻執行」排程。
  - leader 重新平衡。
- **load-safety、backlog**：WP-01～WP-10 的項目、Doris 與 PG 預算、k8s／s3 leader 記憶體、S3 LIST，都有程式碼和測試對應（測試名稱全部存在）。
- **cdc-time-capture、oracle-cdc-trigger**：
  - 快速路徑與結算掃描、DSE-013／014／015、SCN 編碼與 `check_scn_layout`。
  - DST preflight（`MIN_SETTLE_WINDOW_DST_SECS`）、`accept_*_risk` 是 identity 等級且有 gauge。
  - time 版對帳、修補、purge 浮水印、DataInit、SwitchSource、設定監看。
  - TSTZ 欄位用 `SYS_EXTRACT_UTC` 包裝的 predicate（`dse-source-oracle/src/sql.rs:553-571`）：Oracle 在 TSTZ 欄位上建的索引本身就是 `SYS_EXTRACT_UTC` 的函式索引，所以 trigger 文件「維持只讀索引」的說法成立。
  - 唯一缺口是 GC-05。
- **reviews**：
  - 2026-12-18 資料路徑檢查的限制，都在文件中如實記載。
  - time-capture 檢查的 TC-1～TC-4 都已修正並有測試。
  - 2026-12-23 security #2、#4、#6 已修正；#7 見 GL-04。

## 5. 備註

- 本稽核沒有執行 cargo 測試：本 worktree 的 `.cargo-home/registry` 是空的，`cargo test --offline` 無法解析 `async-trait`。只執行了 `python3 scripts/tier-guard.py`，結果 OK。
- 建議實作時，GC-01 與 GO-07 一起修（同一行 `SourceSchemaOptions::default()`），GL-01 與 GO-01 的排程部分一起修。
