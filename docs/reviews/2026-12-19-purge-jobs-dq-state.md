# 2026-12-19 正確性檢查：purge、jobs、DQ、狀態儲存

## 已修（每項都先有失敗的測試）
1. dse-purge-doris：replay guard 改成在執行 purge 之前記錄；未允許的 raw purge 在寫 guard 之前就拒絕。測試 `failed_execution_still_records_the_replay_guard`、`refused_raw_purge_records_no_guard`。
2. dse-purge-doris：purge 之後，沒有起點或起點無法和界線比較的 Replay/Reconcile 一律拒絕。測試 `unbounded_replay_is_refused_after_a_purge`、`start_that_cannot_be_compared_with_the_bound_is_refused`。
3. dse-jobs：核可參數格式錯誤時不再默默變成 None（例如錯的時間會變成無界 replay）。測試 `malformed_typed_approval_params_are_rejected_not_dropped`。
4. dse-dq：同一個正規化 key 有多筆時不再被合併成一筆而誤判通過。測試 `duplicate_keys_are_not_collapsed_into_a_false_pass`。

## 疑似問題（待處理）
| 位置 | 問題 | 嚴重度 |
|---|---|---|
| dse-worker purge_executor.rs:276 | Doris log purge 的截止點沒有限制在已套用的高水位以下；串流卡住超過保留期時，會刪掉還沒套用到 raw 的 log | 高（掉資料） |
| dse-worker purge_executor.rs ~360-380 | 執行時用 now() 重算截止點，沒有用核可時的 preview，實際刪的可能比核可的多 | 高 |
| dse-purge-doris sql.rs ~141-212、types.rs:337 | log 的 BeforeSerial purge 沒有限定來源或 epoch；SwitchSource 之後可能刪到另一個來源的新資料 | 高 |
| dse-state-doris DorisConfigStore::put | CAS 只靠 process 內的 mutex；k8s 模式下多個 pod 可能同時寫贏，purge guard 可能遺失 | 高（k8s + Doris state 模式） |
| dse-jobs from_split | worker 只要看到 split 帶 approval_id 就信任，沒有回頭確認核可狀態 | 中 |
| dse-server approval.rs:134 | 核可時沒有 from_time/from_serial 的 replay 仍會通過（guard 執行時會擋下） | 中（第四輪已修） |
| dse-server approval.rs:574 | 雙人規則用大小寫敏感的字串比對；核可沒有期限；入列失敗時狀態已經是 ApprovedExecuted | 中（第四輪已修） |
| dse-dq checks.rs:316-337 | CDC 表是空的而且沒設時間窗時回報 Pass，應該是「無法判定」 | 中 |
| dse-dq checks.rs ~259 | segment 指紋不一致但逐筆比對沒找到差異時仍回報 Pass | 中 |
| dse-dq lag.rs ~168 | 跨過 log 高水位的 bucket 整個算成 Lag，會遮住高水位以下真正缺的資料 | 低（第三輪已修） |
| dse-purge-doris sql.rs:293 | Date 分區當成 UTC 午夜；raw 以本地日期分區時會差幾小時（只在允許 raw purge 時） | 低（第三輪已修） |
| dse-state-s3 | 重試時第一次其實成功會得到 ConditionNotMatch，對外變成 Backend 錯誤 | 低（第三輪已修） |
| dse-state-doris checkpoints | 同一個 token 的延遲重試可能讓 checkpoint 倒退 | 低（第三輪已修） |

## 第二輪已修（每項都先有失敗的測試）
1. log purge 不會刪到還沒套用到 raw 的資料（purge_executor.rs:276 那一項）。
   - preview 時把截止點夾到「最早一筆還沒套用的 log」之前：batch 大於 checkpoint 的 `applied_batch_id`、較新的 epoch，或目前 epoch 中 serial 不小於 `min(最低的 hole, hw+1)` 的那筆。
   - 沒有 checkpoint（高水位不明）時直接拒絕。
   - worker 從 StateStore 的 checkpoint 讀 `LogApplyCoverage`（`PurgeJobExecutor::with_state_store`，main.rs 已接上）。
   - 測試：IT `live_doris_all_purge_methods_replay_guard_and_backup_retention`（拿掉夾限時失敗：會多刪一個含未套用資料的分區）、`log_cutoff_never_reaches_an_unapplied_row`、`log_request_carries_apply_coverage_and_approved_partitions`。
2. 執行的就是核可的內容。
   - `JobSpec::from_approval` 在核可當下把 `retention_days` 換成固定的 `before_time`。
   - worker 對有 approval_id 的 purge 不再用執行時間算截止點；沒有固定截止點就拒絕，Oracle CDC purge 也一樣。
   - `params.preview.partitions` 有給時，preview 只要會動到清單外的分區就拒絕。
   - 排程的 purge 以觸發時間（`scheduled_fire_at`）為基準。
   - 測試：`approved_retention_is_fixed_to_a_cutoff_at_approval_time`、`approved_purge_never_derives_its_cutoff_from_execution_time`、`scheduled_purge_cutoff_is_relative_to_its_fire_time`，以及 IT 中 approved_partitions 為空時拒絕的檢查。
   - 待辦：server 應該在核可時算出真正的 Doris preview，把分區清單寫進 params。目前清單只有操作者自己帶上時才會檢查。
3. log 的 BeforeSerial purge 限定在目前 epoch。
   - 刪除條件加上 `__epoch = E`，serial 截止點也夾在 hole、hw 和未套用的 serial 之下。
   - purge guard 依 epoch 記錄 serial 界線（`TablePurgeGuard.log_serial_by_epoch`；舊的、沒有 epoch 的界線放在 `log_serial_unscoped`，對所有 epoch 都有效）。
   - `GuardCheckRequest::with_serial_epoch(e)` 只和同一個 epoch 比；沒給 epoch 時和所有 epoch 的最大值比（保守做法）。
   - 測試：IT（拿掉 epoch 限定時失敗：epoch 2 的資料被算進去並刪掉）、`log_serial_bounds_are_compared_within_their_epoch`，以及 sql 測試。
4. dse-dq 新增 `DqStatus::Inconclusive`（metric code 4，`summary.reason` 說明原因）。
   - 用在兩種情況：CDC 表是空的而且沒給時間窗；segment 指紋不一致但逐筆比對沒有差異。
   - 測試：`mismatched_segments_without_row_diffs_are_not_pass`（修之前是 Pass）、`empty_cdc_window_without_explicit_window_is_not_comparable`。
5. worker 執行核可的 purge 前，會回頭確認核可紀錄。
   - server 在入列前把 `ApprovalRecord` 寫進 ConfigStore（`approval:{id}`，內容有狀態、動作、表和 job 參數的 SHA-256）。
   - worker 用 `dse_jobs::verify_approved_job` 檢查：沒有紀錄、狀態不對、動作、表或參數摘要不符，一律拒絕。
   - 測試：`verify_fails_closed_and_accepts_only_the_approved_job`、`approved_and_emergency_jobs_are_recorded_before_enqueue_and_verify`、`forged_approved_purge_is_refused_before_any_work`。

## 第三輪已修（每項都先有失敗的測試）
1. dse-state-s3：重試的條件寫入不再變成 Backend 錯誤。
   - 每個物件帶唯一的 `write_id`。條件寫入得到 `ConditionNotMatch` 時讀回物件：是自己的 `write_id`（第一次其實成功，只是回應遺失）就算成功；是別人的就回 `Conflict`。
   - 測試 `retried_create_that_already_landed_succeeds_and_a_foreign_one_conflicts`（修之前是 Backend 錯誤）；SeaweedFS（`dse-s3`）上的 IT `minio` 通過。
2. dse-state-doris checkpoint：同一個 token 的延遲寫入不會讓 checkpoint 倒退。
   - 新表的 sequence 欄改成 `write_seq`（`LARGEINT`）：高位是 token，低 63 位是每個 holder 自己的遞增序號（至少是目前的微秒時間，重啟後也會比之前大）。token 較高的一定贏；同 token 時較新的寫入贏。
   - 舊表（sequence 欄是 `token`）照常可用，但沒有這個保護；`DorisStateStore::new` 會記一筆警告，要保護就重建表。
   - 測試 `delayed_equal_token_write_cannot_regress_the_checkpoint`（只用 token 當 sequence 時失敗）。IT `delayed_equal_token_write_cannot_regress_and_legacy_tables_still_work` 已寫好，但這次 `scale_it` 在跑，還沒在 Doris 上執行。
3. dse-dq `cdc_vs_log`：跨過 log 高水位的 bucket 不再遮住高水位以下缺的資料。
   - `run_cdc_vs_log` 把比對窗口在 `log_hw_serial` 切成兩段（`split_cdc_window_at_log_hw`），兩邊分別查 bucket，再用 `classify_cdc_vs_log_split` 判斷：高水位以上 Oracle 較多算 Lag；高水位以下只有 bucket 內有 open hole 才算 Lag，否則是 Diff。summary 多了 `settled_window`、`above_log_hw_window`，每筆 mismatch 多了 `above_log_hw`。
   - 沒切窗口的 `classify_cdc_vs_log` 改成保守判斷：只有整個 bucket 都在高水位以上才可能算 Lag。
   - 測試 `a_bucket_crossing_the_log_hw_does_not_mask_a_missing_event_below_it`（修之前是 Lag）。Oracle + Doris 的 `dq_it` 這次沒跑。
4. dse-purge-doris：raw 表的 `DATE` / `DATETIME` 分區界線用設定的時區解讀。
   - `DorisPurgeClient::with_raw_partition_time_zone(tz)`（預設 UTC）只用在 raw 層；log 層一律 UTC。`decide_partition_purge_in` 依時區換算（上界取較晚的時刻、日期截止點取較早的時刻；時區裡不存在的時間就略過該分區）。
   - 測試 `date_partitions_of_a_local_time_zone_end_at_local_midnight`（當成 UTC 午夜時，洛杉磯時區的分區會被誤判可刪）。

## 第四輪已修（dse-server 核可流程，每項都先有失敗的測試）
1. Replay 的 purge guard 檢查改成一定會做，並且在送審與核准時都檢查（核准前可能又做過 purge）。
   - `check_replay_guard_params` 不再在沒有起點時直接放行；`from_time` 不是 RFC 3339 字串、`from_serial` 不是非負整數時回 InvalidInput，不再當成沒給。
   - 用表的 checkpoint 取得目前 epoch，透過 `with_serial_epoch` 帶入（`ApprovalService::with_state_store`）。console 送審（web.rs）原本完全沒有檢查，現在由 `ApprovalService::request` 統一處理。
   - 測試 `replay_is_checked_against_the_purge_guard_and_bad_starts_are_rejected`。
2. 雙人規則改用正規化帳號（`canonical_principal`：去空白、不分大小寫）；新增核可期限（`DSE_APPROVAL_TTL_DAYS` / `--approval-ttl-days`，預設 7 天），逾期的申請在嘗試核准時改成 `expired` 並拒絕。
   - 測試 `self_approval_is_refused_for_the_same_principal_in_another_spelling`、`expired_requests_cannot_be_approved`。
3. 核准後入列失敗時，申請從 `ApprovedExecuted` 退回 `Pending`（稽核 `failed:enqueue:rolled_back_to_pending`），可以再核准。測試 `failed_enqueue_leaves_the_request_pending_and_retryable`。
4. 已修（2026-12-19）：送審與核准時，dse-server 都會用 dse-purge-doris 計算真正的 Doris purge preview（`crates/dse-server/src/purge_preview.rs`）。
   - 依 worker 同一套規則建立請求（binding、meta 欄位、固定截止點、從 StateStore 的 checkpoint 讀 `LogApplyCoverage`，新增唯讀 helper `LogApplyCoverage::from_checkpoint_state`），再呼叫 `DorisPurgeClient::preview_at`；raw 分區用來源的時區。
   - 寫進 `params.preview`：`partitions`（名稱，worker 會拒絕清單外的）、`partition_details`（含列數）、`cutoff`、`effective_cutoff`、`clamp`（已套用 hw、最低 hole、epoch）、`epoch_scope`、`estimated_rows`、`computed_at`；API 回應與核准頁面都會顯示，`POST /api/v1/purge/preview` 與 console 預覽也有。操作者自己填的 preview 一律被取代。
   - 核准時以送審的截止點重算；如果會動到原 preview 沒有的分區、epoch 範圍或表改變、或（lightweight delete）截止點或列數變大，就拒絕核准並要求重新送審（稽核 `denied:purge_preview`），申請維持 pending。集合變小則以較小的集合核准，並把送審的截止點寫進 `before_time` / `before_serial`，worker 會照這個截止點執行。
   - 測試：`purge_preview::tests::*`（fake previewer：送審、核准不變、集合變大被拒、夾限、epoch 改變、無 checkpoint）與 Doris IT `live_doris_purge_preview_at_submit_and_approval`（`crates/dse-server/tests/purge_preview_it.rs`）。
   - 尚未做：沒設定 `DSE_DORIS_MYSQL_HOST` 的 server 沒有 previewer，維持舊行為；Oracle CDC 與 backup 沒有 Doris preview；`emergency_execute` 不計算。
   - 已修（2026-12-19）：請求建構移到 dse-purge-doris 的公開函式 `build_doris_purge_request`（`crates/dse-purge-doris/src/request.rs`，輸入 `DorisPurgeRequestInput`），server 的 `purge_preview.rs` 與 worker 的 `purge_executor.rs` 都呼叫它，方法解析、截止點要求、`dynamic_partition_end` / `prefix` 與分區限制不會再分岔；截止點仍由呼叫端決定（核准固定、排程依觸發時間）。worker 原本自己的 checkpoint 解析也改用 `LogApplyCoverage::from_checkpoint_state`。測試 `request::tests::*`（6 個）。
   - 已修（2026-12-19）：worker 對 `dynamic_partition_ttl` 也帶上 `preview.partitions`（`approved_partitions`），核准的 TTL purge 若會讓核准者沒看到的分區過期，preview 階段就拒絕，不會執行 ALTER。測試 `ttl_request_carries_approved_partitions`（先失敗後修），以及 Doris IT `live_doris_all_purge_methods_replay_guard_and_backup_retention` 新增的 TTL 檢查（含舊分區的 range 表：核准清單為空時拒絕，列出該分區時只會動到它）。
5. 已修（採用做法 (a)，2026-12-19）：token 只代表擁有者；送審需要雙人覆核的操作與核准，都必須用擁有者自己產生的 token，別人代發的 token 會收到 `403 delegated_token_forbidden`，其他操作照常可用；代發的 admin token 也不能再產生 token。使用者可以自行產生 token（角色不超過自己）：`dse token create`、console 的 API Token 頁面，或 `POST /api/v1/tokens/self`（帳號密碼）。dse-cli e2e 與 systest 的送審、核准流程改用自己產生的 token。測試與細節見 docs/reviews/2026-12-19-security-server-cli.md 第 11 項。

## 還需要別人改的地方
- ~~dse-worker purge_executor.rs：建 `DorisPurgeClient` 時要呼叫 `with_raw_partition_time_zone`，傳入來源群組的業務時區~~ → **已完成**：`purge_executor.rs:421` 呼叫 `with_raw_partition_time_zone_name`。
- ~~dse-state-pg：checkpoint upsert 用 `token <= EXCLUDED.token`，同 token 的延遲寫入一樣可能倒退，需要類似的序號~~ → **已完成**：`dse-state-pg/src/lib.rs` 改以 `(token, write_seq)` 比較。
- ~~dse-worker pipeline_executor.rs（DataInit、SwitchSource、Replay、RenameMetaColumns 的執行點）：執行前也要呼叫 `dse_jobs::verify_approved_job(&*config_store, &spec)`~~ → **已完成**：`pipeline_executor.rs:1596` 已於執行前呼叫 `verify_approved_job`。
- ~~dse-worker dq_executor.rs:83：`Inconclusive` 至少要發警告，dashboard 和告警規則也要認得 `dse_dq_status = 4`~~ → **已完成**：`dq_executor.rs:680` 對 `DqStatus::Inconclusive` 發 `AlertKind::DqInconclusive`（`DSE-011`）。
- ~~dse-server approval.rs:134 和 dse-pipeline runners.rs 的 replay 檢查：知道 epoch 時應該用 `with_serial_epoch` 帶上~~ → **已完成**：`runners.rs:947` 已呼叫 `with_serial_epoch`。
- log 表如果被多個邏輯表共用，夾限只看到 job 那張表的 checkpoint。目前的對應是一對一，若要支援共用，需要把所有相關表的 coverage 都傳進來。

## 設計備忘：DorisConfigStore 的 CAS 競態（已處理）
> **現況更新（2026-12-25）**：已於正式程式碼處理：`pg`／`local` 協調搭配 Doris 或不支援條件寫入的 S3 meta 時，透過 `dse_core::meta_lock::MetaWriteLock`（PG 短期鎖 `meta:write`）序列化寫入（`crates/dse-worker/src/stores.rs:310-356`）；`k8s`／`s3` 模式則由 leader 統一寫入並透過內部 RPC 轉送（`stores.rs:431-436`，見 `docs/architecture.md` 6.1 與 `docs/system-guide.md` 0.1）。以下保留當時的設計分析備忘。

`DorisConfigStore::put` 是先讀、比對、再寫，只用 process 內的 mutex 保護。k8s 模式下每個 worker pod 都自己建一個（dse-worker stores.rs:292），兩個 pod 可能同時以同一個 version 寫入，結果是後寫的蓋掉先寫的。purge guard 和核可紀錄都在 ConfigStore，所以會遺失界線。可選的做法：
1. **寫入一律經過 leader**：follower 透過 leader 的 RPC 寫 ConfigStore（leader 已經有 `rpc_advertise_addr`）。語意最乾淨，但要新增 RPC，leader 切換時寫入會短暫失敗。
2. **多寫入者時拒絕使用 Doris ConfigStore**：設定檢查時，只要 Doris state 模式下有超過一個 worker，就要求改用 PG（PgCoord 有真正的 CAS）。改動最小，但限制了部署方式。
3. **真正的條件寫入**：用 Doris 的 sequence 欄加上寫入後讀回驗證還不夠，同版本後寫者仍會贏。可行的做法是每次寫入帶唯一的 writer id 與 version，讀回後若不是自己就回報 Conflict，並讓 version 由 `INSERT ... SELECT max(version)+1` 產生。但 Doris 的 MoW 沒有交易隔離，仍有窗口，只能縮小、不能消除。
建議：短期用 2（啟動時檢查並拒絕），長期用 1。
