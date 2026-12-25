# 後端負載安全檢查清單

DSE 不能對它連線的任何系統造成過大壓力：Oracle、Doris、PG、SQLite、K8s API、S3／MinIO。**每個新功能、每個改動都要對照這份清單**，並把檢查寫成快速的回歸測試。Tier 0 用會計數的假物件與模擬時間；只有必要時才在 Tier 1 加短的即時探測。測試不能拖慢測試層級的時間預算（見 [testing.md](testing.md)）。

## 通用

- **頻率**：每種請求的頻率要能寫成表數 T、worker 數 W 的公式，不能隨 T×W 增長，輪詢要有最短間隔。
- **重試**：一律指數退避加 jitter，有次數或時間上限；後端掛掉時不能變成重試風暴。
- **連線**：連線池有上限，不隨表數增長；釋放要確實。
- **請求大小**：單一請求、交易、SQL 長度都有上限，超過就拆。
- **放大**：一次操作不能放大成 N 次請求（N+1 查詢、每次都 LIST、每次都寫整份快照）。
- **長交易與鎖**：不長時間持有鎖或交易。

## Oracle

- 一律用 bind 變數，不把值寫成常數。
- SQL 文字種類要有上限：IN 清單固定成幾種長度，或改用 collection bind 或暫存表 join；不讓 split 邊界、別名、註解每次都不同。
- 單一 IN 清單不超過 1000 個，不產生很長的 OR 串或很深的巢狀。
- 連線開啟 statement cache。
- 每張表的查詢頻率、同時開的 session 數、平行查詢、全表掃描、長查詢（undo、ORA-01555）都要有上限，查詢要能用到索引。
- fetch／prefetch 大小合理。
- **Worker／Server 共用連線池與並行上限**：Pipeline、`DynamicDqExecutor`、`DynamicReconcileSides`、`PurgeJobExecutor` 共用 `DynamicPipelineLoader` 每個來源唯一一個 `OracleClient` 連線池，並同時受 worker semaphore 與叢集級 `ConcurrencyLimiter`（`oracle:{source}`）限制；`BoundedSource` 從第一批 `read()` 持有 permit 至 EOF／錯誤／`Drop`（不於批次間提前釋放）；`dse-server` `PipelineTableBootstrapper` 每來源上限 `2` 條連線；`bootstrap_table` 檢查 `SERIAL_ID`／`watermark_column` 是否有前導索引並發出告警，且一般載入延遲 mirror `source_schema` 內省直到 `SwitchSource` 才執行。
- **Snapshot 規劃、增量查詢與 CDC Purge 節流（WP-02）**：
  - `plan_snapshot_splits` 對一般 heap 表優先使用 `Extents` → `SampleBlock`（`DEFAULT_SAMPLE_TARGET_ROWS = 200,000`），僅在 `num_rows <= 5,000,000` 且有索引時才允許 `IndexFfs`；IOT／View 優先 `SampleBlock` → `Histogram`，且當 `num_rows > 1,000,000` 時拒絕未抽樣全表 `NTILE` 備援；所有主規劃與備援查詢皆套用 `timeout`。
  - 依 `ceil(num_rows / 2,000,000)` 自動放大 snapshot split 數（大表夾限 `8..=512`）以縮短游標存活時間、避免 `ORA-01555`；分區表將總 split 預算依各分區列數按比例分配（單分區為 1 split 時不發 `SAMPLE BLOCK` 查詢，不再對每個分區乘以 `oversplit`）。
  - `build_incremental_query` 移除 `ORDER BY wm`，避免 Oracle TEMP 排序（Doris MOW 依 `__seq` 合併，且 `BatchIncrJob` 僅在整段視窗所有 split 寫入成功後才推進 watermark）。
  - `PurgeRequest` 預設 `max_delete_batches = Some(500)` 與 `delete_batch_pause = 100 ms`，每批 DELETE 提交並歸還連線後再暫停，避免飽和 Oracle redo／undo；guard 檢查仍為 fail-closed，達批次上限時提早結束由下次接續，絕不跳過受保護的列。

### Oracle session 生命週期與熔斷（WP-01）

- **Session 初始化只做一次**：五條 `ALTER SESSION`（NLS 日期／時間戳／數字、`TIME_ZONE`）合併成一個匿名 PL/SQL 區塊（一次往返），只在**實體 session 建立時**執行：連線池取出時帶 pool tag（`DSE_SESSION=v1;TZ=…`），tag 已存在就跳過，歸還時 `Retag`。唯讀操作結束時只在本機重設 call timeout（無往返），不再重跑初始化；未宣告唯讀的操作（可能有 DML 或改過 session 狀態）結束時仍 rollback 並重跑初始化區塊。100 次唯讀 checkout 的初始化次數 ≤ 池上限。
- **唯讀不 rollback**：`OracleCheckout::read_only()`（`dse-source-oracle` 的 reader 全部使用）跳過結尾 `rollback()` 與重新初始化；其他呼叫端（DQ、pipeline `source.rs`、purge）預設仍 rollback＋重新初始化，因為它們可能有 DML；之後要改成唯讀只需加 `.read_only()`。
- **只有連線致命錯誤才丟棄 session**：`ORA-03113/03114/03135/03106`、`ORA-12537/12571`、`ORA-00028/00031`、`ORA-01012`、`DPI-1010/1080`、call timeout／取消／逾時（`DPI-1067`、`ORA-03156`、`ORA-01013`）、rollback 失敗。一般 SQL 錯誤（`ORA-01555`、`ORA-00942`…）保留 session，不會因 snapshot-too-old 造成重連風暴。
- **每個來源一個熔斷器**（`OracleConnector` 的所有 clone 共用）：連續 3 次 `ORA-00018/00020/12516/12519/12520/24459/12170/12541` 或逾時就打開；冷卻 `1 s → 60 s`（指數、equal jitter），冷卻後同時只放行**一個** half-open 探測，成功即關閉。打開期間 `connect()`／`checkout()` 立刻回 `Backend` 錯誤（不碰 Oracle）；呼叫端（CDC 串流、worker）沿用既有的錯誤退避，高水位不前進，因此不會掉 CDC 進度，也不產生缺號（at-least-once 不變）。`ORA-00018/00020` 不在 connector 內重試；listener 忙碌（`12516/12519/12520`）最多重試 5 次，退避 `200 ms` 倍增上限 `5 s`、full jitter，每次嘗試都過熔斷器。120 秒內 200 個併發呼叫在 `ORA-00018` 下最多約 15 次實際嘗試（測試上限 20）。
- **連線池**：`wait_timeout = 10 s`（`GetMode::TimedWait`，逾時視為熔斷錯誤）、閒置 `timeout = 300 s`、`stmt_cache_size` 可設定（`OracleConfig.stmt_cache_size`，預設 64，驗證 `1..=500`）。
- **Fetch 大小**：`effective_fetch_array_size(configured, columns)` 讓單次 fetch buffer ≤ 16 MiB，夾在 `min(100, configured)..=configured`；套用於 snapshot、CDC tail／holes／serial range、incremental、explicit holes 與 `fetch_extents`（窄 5 欄，固定 2,000 列）。100 欄 `VARCHAR2(4000)` → 100 列；窄表維持 5,000。
- **`TableMeta` 快取**：`OracleClient::table_metadata` 以 15 分鐘 TTL、single-flight 快取（50 個併發查詢 → 1 次字典查詢；失敗由當時等待者共享、不快取），**只給熱的非定義 schema 路徑**（snapshot 規劃 `dse-pipeline` `source.rs`、bench）。定義 schema 的路徑一律讀字典：`OracleClient::source_schema` 與 `dse-pipeline` bootstrap 使用 `table_metadata_fresh`（不看 TTL，並用結果更新快取項目），所以 DDL 後重新 bootstrap／重載 schema 不會用到過期欄位。snapshot／CDC／incremental／規劃讀取若回 `ORA-00904`／`ORA-00942`／`ORA-01007`，自動失效對應表（含 CDC 表）的快取項目，下次規劃重讀字典。
- **Session 不帶狀態**：pool tag 只代表「已跑過初始化」；未宣告 `read_only()` 的 checkout 結束時一律 `rollback()` ＋ 重跑初始化區塊（即使是一般 SQL 錯誤），任一失敗就丟棄 session，所以呼叫端的 `ALTER SESSION` 或未提交交易不會帶到下一次 checkout。只有明確宣告唯讀的 checkout 才跳過。
- 測試（Tier 0，`cargo test -p dse-source-oracle --lib session`）：`pooled_checkout_inits_session_once_and_skips_read_rollback`、`oracle_circuit_breaker_prevents_00018_retry_storm`、`table_meta_cache_deduplicates_concurrent_lookups`、`effective_fetch_array_size_clamps_wide_rows` 等，全部使用計數假物件與 `start_paused`，合計 < 1 s。
- 新增的 SQL 只有 session 初始化區塊（每個時區一種文字，無 bind 值）；`fetch_extents` 的 SQL 文字不變。

### Oracle session 標記與負載剖析（ORA-LOAD）

- **每個 DSE session 都標記**：`MODULE = 'dse'`、`ACTION = <job kind>`（`cdc_stream`、`batch_incr`、`full`、`data_init`、`switch_source`、`replay`、`reconcile`、`dq`、`purge`、`rename_meta_columns`；enumerator tick 為 `enumerate`，共用的 grouped change probe 為 `cdc_probe`，不在 job 範圍內的呼叫為 `default`）、`CLIENT_IDENTIFIER = <worker id>`。實作在 `dse-source-oracle` `session_label.rs`：worker 在每個 job（`execute_split`）與 enumerator tick 外層設定 Tokio task-local，`OracleConnector::checkout()`／`connect()` 在取得 session 時讀取並設定。
- **不增加往返、不增加 SQL**：這三個值是 OCI end-to-end 屬性（`dpiConn_setModule`／`setAction`／`setClientIdentifier`），效果等同 `DBMS_APPLICATION_INFO.SET_MODULE`／`DBMS_SESSION.SET_IDENTIFIER`，但不是 SQL：不進 `V$SQL`、沒有常數、不需要 bind，而是夾帶在 session 下一個本來就要送出的呼叫上（新 session 為初始化區塊，重用的 session 為操作的第一條 SQL）。每次 checkout 設定一次，從不逐條 statement 設定。前後剖析對照見 `docs/bench/oracle-load-baseline.md`。
- 長度上限：`ACTION` 32 bytes、`CLIENT_IDENTIFIER` 64 bytes，超過在字元邊界截斷。設定失敗只忽略（診斷用途，絕不讓資料操作失敗）。
- `tokio::spawn` 不會傳遞 task-local：job 內並行讀取的 task（`datainit.rs`、`stream.rs` 的 reader）用 `dse_source_oracle::inherit` 包起來。新增 spawn 的 Oracle 呼叫端也要這樣做，否則 `ACTION` 會是 `default`（`MODULE` 仍為 `dse`）。
- 注意：`V$SQL.MODULE`／`ACTION` 記錄的是**第一次 hard parse** 該 cursor 的 session 的值，同一條 SQL 被不同 job 共用時只看得到第一個；要按 job 分攤請用 ASH（`V$ACTIVE_SESSION_HISTORY`／`DBA_HIST_ACTIVE_SESS_HISTORY` 的 `MODULE`、`ACTION`、`CLIENT_ID`）。
- **改動送往 Oracle 的 SQL 必須前後對照**：用 `scripts/it.sh --chunk <chunk> --oracle-profile` 量測，與 `docs/bench/oracle-load-baseline.json` 比對每條 statement 的 buffer gets／execution、CPU／execution、rows／execution、執行計畫與 hard parse；差異大（buffer gets 或 CPU 超過 2 倍、改成全表掃描、新的常數變化）要報告給使用者。流程見 `docs/testing.md`「Oracle load profile and baseline diff」。
- 測試（Tier 0）：`cargo test -p dse-source-oracle --lib session_label`（截斷、只設三個屬性各一次、task-local 範圍與 `inherit`，毫秒級）；`python3 -m unittest scripts/tests/test_oracle_load_diff.py`（diff 規則與 profile 正規化）。

### Oracle CDC 負載預算（公式與上限）

- **閒置輪詢**：單表 `TableTuning.poll_interval_ms` 下限 200 ms（未設定時，`dse-worker` 沿用 `DSE_PIPELINE_POLL_INTERVAL_MS` 或 `DSE_WORKER_POLL_INTERVAL_MS`，預設 200 ms、下限 10 ms；函式庫預設 `PipelineSettings::default()` 為 500 ms）。連續 Idle 的串流把睡眠時間從 `poll_interval` 加倍到 5 秒（±25% jitter），處理到資料就重設。每張閒置表每分鐘約 15 次 `MAX(SERIAL_ID)`，100 張表約 1,500 次（不退避時 12,000 次）；新資料最多晚一次退避（≤ 6.25 秒）才讀到。
- **缺號重讀**：依缺號年齡（`now - first_seen`）退避：5 秒內每步讀、60 秒內每 2 秒、10 分鐘內每 15 秒、之後每 60 秒，超過 `hole_suspect_after` 每 15 分鐘。缺號**永遠不因年齡關閉或丟棄**（只有 SwitchSource 的 switch hole 會關，Q56），超過 `hole_suspect_after` 只標成可疑。一個永久缺號 2 小時約 125 次重讀（每步讀時 7,200 次）。每個缺號只多記一個記憶體中的讀取時間；相鄰缺號合併成一段，不會少掉任何號碼。coverage point 不超過最舊的缺號讀取時間，所以 SwitchSource 不會錨定在沒讀過的缺號上。
- **尾端範圍**：`max_poll_serials = N` 時尾端只向 Oracle 要 `hw+1..=hw+N`；這段沒有任何已提交列（序號跳號）時才讀到 `MAX(SERIAL_ID)` 一次，尾端不會卡住。
- **待寫緩衝**：位元組觸發用 polled Arrow 緩衝的實際大小（`get_array_memory_size`），不是每列 128 bytes；上限是 `trigger.max_bytes`（預設 64 MiB）。
- **Backlog reader**：split 失敗或 concurrency slot 滿時等待 50 ms → 500 ms（±25% jitter），每次輪詢都會向協調儲存取放 slot；佇列空時每個 reader 最多三次短輪詢就結束。
- **`oracle_cdc` 指定區間的 Replay（GC-05）**：沿用既有的序號區間讀取（`build_cdc_serial_range_query`），沒有新增 Oracle SQL 形狀。每次讀 `chunk_serials` 個序號（預設 5,000，上限 50,000），單次區間上限 10,000,000 個序號，也就是 `<= 2,000` 次讀取（`dse-engine/src/cdc_replay.rs` `range_checks_and_read_counts_are_bounded`）。套用 raw 時與 DataInit 共用 `doris:datainit` 名額。
- **群組變更探測（grouped `change_probe`）**：已完成（`crates/dse-pipeline/src/probe.rs`、`ProbeCoordinator`，守門測試 `cdc_probe_budget`）。閒置達到上限的串流會向同一來源的 `ProbeCoordinator` 註冊並睡眠於 `Notify`；每 5 秒最多將 32 張表合併成一條 `UNION ALL` 查詢（serial 與 time 模式分開），只喚醒有變動的表（安全網最長 30 秒）。

## Doris

- 大量寫入走 Stream Load，不用大量 VALUES 的 SQL。
- SQL 運算式深度、OR 數量、長度不超過 FE 限制（`expr_depth_limit`、`max_allowed_packet`）。
- Stream Load 的頻率與並行數有上限，避免版本數過多觸發 compaction 壓力（-235）。
- 不高頻輪詢 `SHOW TRANSACTION`、`information_schema`；DDL 不頻繁。

### Doris 負載預算（公式與上限）

- **MySQL 連線池上限**：所有 Doris MySQL 連線池都明確設 `PoolConstraints`，不得沿用 driver 預設的 100。叢集總連線上限公式為 `W × (L_sink + L_state + 4_dq + 4_reconcile + 4_purge) + S × (8_meta + 8_state + 4_purge)`（預設 `L_sink = 32`；5 worker + 2 server 且 stateStore 非 Doris 時約 `<= 260`，全 Doris 時約 `<= 420`，遠低於 FE `qe_max_connection = 1024`）。
- **HTTP Stream Load 連線重用**：buffered `Content-Length` 請求啟用 keep-alive（`pool_max_idle_per_host(limit)`、`pool_idle_timeout = 30 s`），避免高頻開關 TCP socket 造成 `TIME_WAIT` 耗盡。
- **`SHOW TRANSACTION` 輪詢**：提交後首次等待 `clamp(visibility_ms / 2, 100 ms, 1 s)`，之後 2× 指數退避上限 `2 s`（60 s 逾時），正常 200 ms publish 延遲下每批約 1～2 次輪詢。
- **錯誤退避與 `-235`**：Doris BE `-235`（`TOO_MANY_VERSIONS`）與一般非 OOM 錯誤（FE 不可用、連線拒絕）都在串流迴圈內做帶 ±25% jitter 的指數退避（`-235` 為 `2 s → 60 s` 且**不縮小** AIMD 批次大小，讓累積壓縮追上；一般非 OOM 為 `max(poll, 500 ms) → 30 s`，60 秒中斷內每表重試 `<= 9` 次）。
- **Stream Load 記憶體與編碼上限**：`DorisLogSink` 與 `DorisRawWriter` 一律先取得 `transactions` 交易名額與 worker 級 `stream_load_bytes` 預算（預設 384 MiB；單批超過預算時夾限至預算上限以單獨執行、避免死鎖）後才編碼 JSON body；`encode_log`／`encode_flat` 直接以 `serde_json::Serializer` 串流輸出（零 `serde_json::Map`／`Value::Object` 配置），超過 1,000 列的批次移至 `spawn_blocking`。
- **`apply_sql` 單次掃描、省略冗餘 `COUNT(*)` 與連線設定**：`apply_sql` 以單一 `WITH base AS (...)` CTE 掃描 `log` 並對每個來源欄位只做一次 `json_payload` `CAST`（不再重複 3 次）；`DorisLogSink::write_log` 僅在該 `(table, batch_id)` **首次嘗試即無重試成功**時於記憶體內有界快取（上限 `4,096` 筆、不跨重啟）記錄 `rows_written`，緊接的單批次 `apply_log_to_raw` 直接沿用該上限預留雪花 `write_id` 並略過 `SELECT COUNT(*)`（單批 Doris SQL 語句由 `2` 條降為 `1` 條、空批為 `0` 條）；只要同一個 `batch_id` 曾經失敗／逾時重試或重複寫入，即標記為 `Ambiguous` 並強制回退至 `SELECT COUNT(*)`，避免重試造成的額外列導致雪花 `write_id` 預留不足；`SET enable_insert_strict = true` 移至 MySQL 連線池 `OptsBuilder::setup`（確保 `COM_RESET_CONNECTION` 重用連線後仍保持嚴格模式），不在每次 apply 額外送出 `SET`。
- **Metadata／StateStore（`dse-state-doris`）**：
  - `DorisStateStore` 單表 checkpoint 寫入以 `200 ms` 視窗合併成多列 `INSERT`（單條 SQL 上限 `64` 列且 `256 KiB`；300 表單視窗 `<= ceil(300/64) = 5` 條；因 `write_seq` 為 128-bit `LARGEINT` 且 Doris FE prepared statement 不用於多列 `INSERT`，改以轉義字面值搭配列數與位元組雙上限控制），避免 `dse_checkpoint` MOW 版本數隨表數暴增；保留前綴 `.`（如 `.dse-meta-leader-snapshot`）與超過 `64 KiB` 的大物件立即寫入，並切成 `120 KiB` 區塊進 `dse_blob_chunk`（單條 SQL 仍 `<= 256 KiB`，遠低於 FE `max_allowed_packet = 16 MiB`）。
  - `DorisConfigStore::get_many` 採固定桶大小（`16`、`64`、`256`，不足槽位以重複 key 補齊）的 prepared `WHERE config_key IN (?, ..., ?)` bind 查詢，將 SQL 文字種類鎖在 `<= 3` 種並消除重載設定時的 $W \times T$ N+1 風暴。
  - **點查詢 `SHORT-CIRCUIT`（`store_row_column = "true"`）**：高 QPS 點查詢表（`dse_checkpoint`、`dse_config`、`dse_config_meta`、`dse_approval`、`dse_session`、`dse_api_token`）建表時一律啟用 `"store_row_column" = "true"`，搭配 prepared `exec_first` 走 Doris FE `SHORT-CIRCUIT` 路徑（實測 FE CPU 降 6.2×、BE CPU 降 4.9×，見 `docs/bench/doris-parse-load-2026-12-23.md`）；既有舊表於 bootstrap 透過 `SHOW CREATE TABLE` 冪等檢查並執行 `ALTER TABLE ... SET ("store_row_column" = "true")` 升級（不影響既有機制與 `write_seq` 圍欄）。`session::delete_for_user` 採單條 `DELETE ... WHERE username = ...`；`api_token::touch_last_used` 每張 token 至少間隔 `60 s` 才寫回一次。
  - **Doris 語句數預算回歸測試**：Tier 0 驗證閒置 CDC 輪詢為 `0` 次 Doris 寫入（`dse-pipeline/tests/cdc_idle_budget.rs`）、單批 apply 為 `<= 1` 條 SQL（回退 `<= 2` 條，`dse-sink-doris/src/apply.rs`）、300 表 checkpoint 批次寫入為 `<= 5` 條 SQL（`dse-state-doris/src/lib.rs`）；Tier 1（`dse-state-doris/tests/doris_it.rs` `short_circuit_point_lookups_and_existing_table_upgrade`）以 `EXPLAIN` 驗證 6 張點查詢表皆走 `SHORT-CIRCUIT` 與舊表冪等升級。
- **Replay 預覽的預估計數（GA-O8）**：每次預覽最多一條 Doris SQL，形狀固定、只用 bind：`SELECT COUNT(*) FROM (SELECT 1 FROM log WHERE epoch = ? AND col >= ? AND col <= ? LIMIT ?) t`，最多讀 1,000,000 列。從時間起算的 Replay 不送計數。測試：`dse-server/src/replay_estimate.rs`、`dse-server/tests/workflows.rs` `replay_preview_shows_a_bounded_row_estimate`。
- **group commit `sync`（GA-L1）**：表設定 `group_commit = "sync"` 時，該表的 log Stream Load 帶 `group_commit: sync_mode`、不帶 label、不走 2PC（設定已拒絕 `sync` + 2PC；`off` 維持每批一個 label 的 2PC）。沒有 label 就沒有 Doris 端去重：回應遺失的 load 可能已經 commit，引擎會用新的 `batch_id` 重送同一批列，log 中的重複列帶相同 `__seq`／`__log_id`，apply 只保留一筆；失敗的 `batch_id` 標成 `Ambiguous`，其 apply 改用 `COUNT(*)` 預留 `write_id`。由 `dse-engine` `lost_sync_load_answers_resend_without_loss_or_corruption` 驗證不掉資料、不錯資料，`dse-sink-doris` `sync_load_*` 驗證 header。log 的所有讀取端都只數不同的識別：serial Reconcile 先 `SELECT DISTINCT (serial, op)` 再計數與加總（`dse-reconcile` `doris_queries_count_distinct_keys_so_log_duplicates_never_mismatch`、`identical_sides_with_duplicates_match_in_two_queries`），DQ `cdc_vs_log` 用 `COUNT(DISTINCT serial|op)`／`COUNT(DISTINCT cdc_rowid)`（`dq_it` 預先放了重複列），time 模式 Reconcile 用 `COUNT(DISTINCT rowid)`，`log_rowids_in_range` 是依 epoch 篩選的 `SELECT DISTINCT`，ledger 依 Oracle 端讀到的筆數在寫入成功後才更新，backfill 用 log 中不同的 ROWID 數，`doris_log` Replay 走 apply（每個 key 只留一筆）。
- **單次 Stream Load 與單次 apply 的上限（GA-L2）**：log、raw（BatchIncr／Full／Replay）的每個 Stream Load body 最多 `MAX_STREAM_LOAD_ROWS = 200,000` 列且估計 `MAX_STREAM_LOAD_BYTES = 128 MiB`（低於 worker 384 MiB 預算，讓多表能同時寫），超過就拆成多個 load；部分成功後整批重送是安全的（log 由 apply 去重，raw 由 MOW 序列欄去重）。`log -> raw` 每條 `INSERT … SELECT` 最多涵蓋 `DEFAULT_APPLY_MAX_BATCHES = 32` 批、`DEFAULT_APPLY_MAX_ROWS = 500,000` 列（預設 AIMD 上限的 10 批），每步最多 `16` 條，直到追上；遇 `MEM_LIMIT_EXCEEDED`／`-235` 記憶體錯誤時上限減半（最多 20 次），連續 `8` 次成功後加倍。未套用批次清單存在 checkpoint（最多 `256` 項，相鄰合併），重啟後照樣分段、不查 `log`。SwitchSource rewind 視窗不能依批次 id 分段（新世代的 `__seq` 比舊世代大，前段先套會讓 raw 短暫顯示較舊的值），checkpoint 中合併過、超過列數上限的單一項目也不能（內部的批次 id 已不知道），這兩種改用「依 key 分桶」：同一個批次範圍跑 `ceil(3 × 列數 / 上限)` 條語句（最多 `256` 條），第 `i` 條只處理 key 雜湊（`murmur_hash3_32`）落在第 `i` 桶的列，每個 key 一次就從舊值跳到最終值；遇記憶體錯誤桶數加倍、從頭重來，rewind barrier 等最後一桶 commit 後才解除（即使分桶期間又有新批次進來；由 `rewind_barrier_clears_when_the_sweep_finishes_under_new_writes` 驗證）。已在上限內的範圍只跑一條語句。每桶的 `B`／`U` tombstone 與預留 `__batch_id` 所用的列數計算也只看本桶的 key（`U` 以 `EXISTS` 對應本桶的 `B`），所以 update 為主的範圍在加倍桶數後確實變小。代價是每一桶都重新掃一次該範圍的 `log`（總掃描量為桶數 × 列數，限制的是單條語句的記憶體）；單一 key 的變更都在同一桶，所以上限假設沒有一個 key 在範圍內有超過三分之一個上限的變更；這是依雜湊的上限，不是硬上限，`MEM_LIMIT_EXCEEDED` 時桶數加倍是最後防線。restore 後的 log 重放、操作員手動送出的 `doris_log` Replay，以及 `oracle_cdc` Replay 寫完 log 後的 apply 都使用 `apply_range_capped`：先數範圍內的 log 列數，超過上限就同樣依 key 分桶（每桶前續約 lease、檢查寫入守門），遇記憶體錯誤桶數加倍（由 `apply_cap::tests::long_range_is_split_into_key_buckets_under_the_cap` 等驗證）。仍不設上限的只有舊版 checkpoint 沒有清單時的第一次 apply（列數未知）。由 `dse-engine` `switch_source` `large_rewind_is_applied_in_capped_key_buckets_without_regression` 驗證每條語句都在上限內、raw 從未倒退。
- **引擎記憶體退避（GA-L3）**：Linux 上讀 `/proc/self/status` 的 `VmRSS` 與 cgroup v2 `memory.max`（或 v1 `memory.limit_in_bytes`），每秒最多讀一次；超過限制的 `80%` 時，CDC 串流在下一次寫 log 前把 AIMD 批次大小減半（不暫停表）。沒有 cgroup 限制或非 Linux（macOS 開發機）時不做任何事。
- **叢集級 Doris 寫入上限（GA-L7）**：所有 worker 的 log Stream Load、`log -> raw` apply、raw Stream Load 都要先拿 `ConcurrencyLimiter` scope `doris:write` 的名額（`doris_write_concurrency_limit`／`DSE_WORKER_DORIS_WRITE_CONCURRENCY_LIMIT`，預設 `16` = 單一 worker `L_sink = 32` 的一半，每個 worker 必須設相同值）。拿不到就等（`50 ms → 500 ms` 加 jitter），不回錯。各 worker 設定不同時（例如滾動修改設定期間），以協調存放處中該 scope 已記錄的名額數為準：限流器回 `Conflict` 時，worker 從最接近自己設定的數字開始逐一試探（最多 `1,024` 次，每個 worker、每個 scope 只做一次；同一時間的多個 `Conflict` 共用一次試探，其他呼叫等它完成後直接用結果，由 `concurrent_mismatch_probes_the_stored_count_once` 驗證），找到後記住、記一筆 warning，並在 `dse_cluster_slot_limit{scope,kind="configured|effective"}` 顯示兩個值；寫入不會因此失敗。要真正改變已記錄的名額數，需要清掉存放處中該 scope 的紀錄（PG／SQLite 的 `dse_scope`；Local 在重啟時重設）。由 `mismatched_worker_limits_use_the_stored_count_and_never_fail` 與 `mismatched_scope_limit_adopts_the_stored_count_and_sets_the_gauge` 驗證。worker 用完的名額最多閒置保留 `1 s`、連續重用最多 `5 s` 後歸還，協調存放處每個名額每 `5 s` 約一次 acquire/release（加 `ttl/3` 續約），與表數無關。由 `dse-worker` `cluster_cap_bounds_concurrent_log_loads_across_workers` 驗證。
- **叢集級維護作業上限與記憶體清理**：DQ、Reconcile、Purge／Rename／Bootstrap DDL 分別受叢集級 `ConcurrencyLimiter`（`doris:dq`、`doris:reconcile`、`doris:ddl`，預設各 `4` 個名額）節流，DataInit 與 SwitchSource 合計受 `doris:datainit`（預設 `2`，`DSE_WORKER_DATAINIT_CONCURRENCY_LIMIT`）節流；排程的 `overlap_policy` 每次到期的觸發只多一次 ConfigStore 讀取和一次以主鍵查詢的工作狀態，有 `queued` 的排程每 5 秒再查一次（滾動升級期間 leader 還是舊版時，改為每次到期的觸發讀一次進行中工作清單，只含未結束的工作）；`dse-purge-doris` 將 `SET time_zone = '+00:00'` 移至 MySQL 連線池 `OptsBuilder::setup`；`StateStorePositionProvider::position_for` 將所有 span 展開後的 `open_holes` 總數上限設為 `10,000`；CDC 串流排空／換手時從 `PipelineContext.tables`、`OracleEngineSource.tables`、`Bindings`、`Doris.gates`、`observed_max` 清除該表快取。
- **Reconcile 查詢預算、批次上限、水位續跑與 `max_keys` 截斷保護（WP-10）**：
  - `ReconcileLimits::default().max_probes_per_query` 降為 `8`（對齊 Oracle `1/4/8` digest 批次上限）；`KeyTable::doris_digest_queries` 將 Doris digest 拆成每條 SQL 最多 `8` 個 `UNION ALL` 分支（`<= 16`）；`reconcile` 引擎依兩側實際 SQL 語句數（`probes.len().div_ceil(max_probes_per_sql)`、`ranges.len().div_ceil(max_ranges_per_sql)`）計入 `oracle_queries`／`log_queries` 並嚴格遵守 `max_queries`，避免 64-probe 批次少算 8× Oracle 查詢。
  - 排程 Reconcile（`window_minutes == None`）改以 `ConfigStore` 持久化每表每 epoch 的 `last_reconciled_serial`（`dse-pipeline:reconcile:{table}`，記錄排他性 `reconciled_through`）續跑，不以預設時間視窗跳過未對帳區間；明確指定 `window_minutes` 時仍可重檢歷史視窗，若發現低於先前水位的缺口會將水位拉回缺口處。
  - Reconcile 展開 `missing_ranges`／`unresolved` 時透過 `KeySide::keys_limited` 傳入 `max_keys`；`OracleCdcSide` 以 bind 參數 `FETCH FIRST :N ROWS ONLY`（固定 3 種 SQL 形狀）並設定 `fetch_array_size`/`prefetch_rows`（上限 `1,000`）讀取，達上限即提前中止且絕不在記憶體中展開百萬筆遺漏序號；當 `max_keys` 截斷時，`ReconcileReport.keys_truncated = true`、`ReconcileOutcome.truncated = true`、`is_clean() == false`，摘要一律標記 `truncated/inconclusive`。
  - `DataInit::write_split` 重試改用 `RetryBackoff`（指數退避加 ±25% per-split jitter，並相容 Doris `-235` 退避）；`runners::shared_permit` 等待迴圈改用 `spin_backoff`（`50 ms → 500 ms` 加 ±25% jitter）。

- **通用**：
  - 單一 worker 的 `work_queue` 續約、`EnumeratorLease` 續約與 `WriteGate` 續約皆合併為共享背景迴圈（不再每張表／每次寫入各 spawn 一條 task），續約失敗時仍立即標記對應租約或 `WriteGuard` 失效。
  - 非 CDC split 遇到可重試錯誤時採指數退避加 ±25% jitter（`1 s → 60 s` 上限）持續重試，僅在不可重試／終端失敗時才轉入 `WorkItemState::Failed`（`dse_work.failed` / `failure_reason`，不靜默標成 `Done` 丟棄工作）；rebalance 穩態輪詢改用 `list_active_work_items` 並採 15–30 秒帶 jitter 間隔。
  - `ControlStore::poll` 以 single-flight 執行 `config_version()` 探測且不跨 `.await` 持有快取鎖；`PgStateStore::write_seqs` 僅保留每張表最新 `(token, write_seq)`，不隨租約換手無限成長。

## PG／SQLite

- 每個 worker 的查詢頻率有上限；`FOR UPDATE SKIP LOCKED` 等鎖定查詢很短。
- 交易保持短（`idle_in_transaction_session_timeout`）；SQLite 寫鎖持有時間短，忙碌時有 timeout 與退避。

### PG 租約續期預算（公式與上限）

- **批次續期**：`WorkQueue::renew_many` 讓 worker 每個續期週期用 `ceil(L / 256)` 條 `UPDATE ... FROM unnest(keys, owners, tokens)` 續 L 條 work lease，而不是 L 條單筆 UPDATE（3,000 條 lease 是 12 條，原本 3,000 條）。條件與單筆 `renew` 相同（key、owner、token、未過期），不符的 lease 不會出現在 `RETURNING` 中，回報 `StaleToken`，圍欄語意不變；單一失效的 lease 不影響其他。每條語句最多 256 個 key，且先依 key 排序，讓並行批次以相同順序鎖列。陣列參數讓語句文字固定，不隨 L 變化。
- **每個 worker 的 PG 查詢頻率**：續期約 `ceil(L/256) / renew_interval`，再加上 slot 續期（每個 worker 數個）與 dispatch 的 lease 呼叫；不隨 L×W 的乘積增長到每秒數百次。3,000 表模擬（`DSE_SIM_TABLES=3000 scripts/coordination-sim.sh`）的結果見 `docs/bench/`。
- 預設實作（K8s、S3、SQLite、本地）逐筆呼叫 `renew`，行為不變；`dse-coord-pg/tests/renew_batch.rs` 檢查 3,000 條只用 12 條語句，`conformance::work_queue` 檢查 `renew_many` 與 `renew` 在遺失、過期、被搶、重複的 lease 上結果相同。
- **閒置輪詢與 rebalance 視圖**：`lease()` 的輪詢 SQL（`LEASE_POLL_SQL`）走 `dse_work_pending` 索引（PG 為 `NOT done AND NOT failed` 的部分索引、SQLite 為 `(done, failed, est_rows DESC, id)`），已完成與失敗的歷史不會被讀取，也不需要排序；測試以 `EXPLAIN` 驗證（3,000 筆完成 + 1,200 筆待處理，掃描節點最多讀 `LIMIT` 筆列，且無 Seq Scan）。`list_active_work_items(0)` 現在回傳全部待處理／租用中的項目（先前被主控台的 1,000 筆預設上限截斷，3,000 表時 rebalance 只看到三分之一）。
- **Slot 取得**：`ConcurrencyLimiter::acquire` 一條語句取最小的空 slot（先前每個 slot 一次 upsert，全在 scope 鎖內），`dse_scope` 只在該 scope 第一次使用時寫入，其後只 `SELECT ... FOR UPDATE`。
- 尚未做：`lease()` 的 `NOT EXISTS` 要略過所有仍被持有的列，成本隨已租出的數量增長（3,000 表時初始派發 178 秒的主因之一）；write gate 的 renewal wheel 續的是 LeaseStore／ConcurrencyLimiter 的 lease，數量少，沒有改。

## K8s API

- Lease 續約與 watch 頻率固定，不隨表數增長；錯誤時退避。

### k8s／s3 leader 記憶體與快照（WP-08）

- **checkpoint 不常駐**：接任時讀每張表的 checkpoint 只為了算 `token_offset`，算完就丟；`recovered_checkpoints()` 和主控台查詢改成當下讀 `StateStore`。
- **排程工作壓縮**：已完成超過 `CRON_COMPACT_AFTER`（10 分鐘）的 cron 工作和觸發紀錄收成每個排程一個 watermark。快照大小約為 `T`（每表一個 `cdc_stream`）＋ 10 分鐘內完成的排程工作 ＋ 排程數，不再隨一天的觸發數（例如 50 個排程 × 1,000 次）增長。3,000 表 ＋ 50k 次觸發時快照約 0.5 MB（測試中有一個排程被一筆未完成工作擋住，約 1 MB；壓縮前約 24.5 MB）。watermark 只推進到「連續已完成」的前綴：同一排程最早一筆還在排隊或被租走的觸發之前為止，永遠不蓋過活的工作（例如 `overlap_policy=queue` 或長工作），所以它仍可晚到認領、換主後重報並正常完成。watermark 以前的觸發入列回 `Conflict`、認領回 `false`、跨換主仍有效；未完成的工作永遠不壓縮。全域 24 小時的時間界線（`retired_through`）同樣不蓋過活的工作：每個排程的界線都停在它最早一筆未完成觸發之前，所以被租超過 24 小時的 cron 工作換主後仍能重報、完成、晚到認領；它之後已完成的觸發會逐筆保留到它完成為止。非 cron 工作的永久歸檔紀錄只寫給已完成的項目。排程器對同一排程依時間遞增入列，所以只有落後超過 10 分鐘的 pod 會碰到 watermark，而它要送的觸發本來就已經處理過。
- **滾動升級**：舊版 leader 讀新快照會忽略 `cron_watermarks`；若升級途中切回舊版 leader，落後的 pod 可能把已壓縮的觸發再跑一次（不會掉資料），所以升級時不要混跑新舊 leader 超過 10 分鐘。
- **只列活躍工作**：重平衡用 `list_active_work_items`（k8s RPC `inspect/work?active=true`），不再每次複製並傳送全部已完成工作；舊版 leader 忽略參數時由呼叫端過濾。
- **JSON 樹**：`StateStore`／`ConfigStore` 介面收 `serde_json::Value`，所以保留一份 JSON 樹，但不再為重試或寫後比對多複製一份。真正改成 `to_vec` 串流序列化要改儲存介面，未做。

## S3／MinIO

- LIST 次數有上限，不在每次讀取時 LIST。
- 只建立不覆蓋的物件要有清理，數量有上限。
- 單一物件大小與每次操作的 PUT 次數合理。

### DQ 結果、鑽取與 Doris 指紋（WP-06）

- **結果 sink 有上限**：`InMemoryDqResultSink` 改為最多 `1,000` 筆的環形緩衝（最舊先淘汰，ID 單調遞增不重用）。
- **鑽取有上限，截斷不算通過**：每次執行最多鑽取 `2` 個不一致 segment（`MAX_DRILL_DOWN_SEGMENTS`），每側每個 segment 最多 `10,000` 列（Oracle `FETCH FIRST :n ROWS ONLY`、Doris `LIMIT`，多取 1 列以偵測超限）。超出 segment 數的記為 `omitted_segments`；單一 segment 超出列數則整段不採用（部分列會產生假的 missing/extra），記為 `row_limited_segments`。兩者都使 `drill_down.truncated = true`，狀態不會是 `Pass`。Oracle 鑽取新增的上限是 bind，語句形狀不增加。
- **Doris 指紋 SQL**：`seg_key`（UK 的 MD5）在內層子查詢只算一次，不再於每個 `WHEN` 重複計算；segment 數上限 `256`（`MAX_DORIS_SEGMENTS`）。
- **Oracle DQ 連線**：每次呼叫設 `call_timeout = 300 s`，用完還原；鑽取查詢 `fetch_array_size = prefetch_rows = 500`。
- **Doris DQ 連線池**：`SET time_zone = '+00:00'` 移到 `OptsBuilder::setup`（連線池重置只重跑 `setup`），不再每次取連線多一次往返。
- **`cdc_vs_log`** 只呼叫一次 `cdc_serial_bounds`（位置擷取重用）。
- 未做：`HashBuckets` 單次掃描取多個 segment（鑽取已限 2 段，最多 2 次掃描；單次掃描需改 SQL 形狀，風險大於收益）。

### S3 checkpoint 存檔不再每次 LIST（M6）

- `S3StateStore::save_one` 以前每次存檔先 LIST 該表前綴（算下一個 seq、取保留清單）。現在每張表在記憶體保留一份物件清單：第一次存檔（或重啟後、或 Conflict 後）LIST 一次，之後由自己的存檔與保留刪除更新，每 `256` 次存檔再 LIST 一次，讓其他寫入者（換手時的舊／新 owner）建立的物件納入保留。1000 次存檔約 1 + 3 次 LIST，PUT 仍是每次一個。
- 正確性不變：寫入仍是條件式建立（`if_not_exists`），快取的 seq 若過期（同 token 的另一個寫入者已寫入該 key）會得到 `Conflict`，此時丟棄快取，下次存檔重新 LIST。不支援條件式建立的後端維持每次存檔 LIST。保留只刪除自己清單中較舊的物件，不會刪除清單最大者，也不會刪除快取沒看過的物件（例如新 owner 的較高 token）；`load` 與 `gc` 仍各 LIST 一次，重啟後讀到最新 checkpoint。
- 測試：`thousand_saves_issue_few_lists_and_restart_recovers_latest`（`load_budget`）。

### 排程進度不再使全域設定版本變動

- 量測（4 個 worker × 100 次觸發，計數 fake）：以前每次觸發的 `schedule-progress:*` 寫入都讓全域 `config_version` +1（100 次觸發 → 版本 +100），每個 worker 的 `ControlStore` 輪詢與排程器的 schedule 快取都因此重載，約 4 × 100 次完整重載。
- 現在 `schedule-progress:` 開頭的 key 仍是有自己項目版本的 CAS 項目（耐久、先寫進度再 ack、換手讀到最新值不變），但 `put` 不遞增全域 `config_version`（pg、sqlite、doris、s3、local 都一樣；`dse_core::traits::bumps_config_version`）。因為 key 與舊版相同，既有進度不需遷移。同樣的 4×100 測試 `progress_writes_do_not_invalidate_config_caches` 顯示版本變動為 0。
- 閒置 tick 仍只更新記憶體，不寫 `ConfigStore`；`TriggerDedup` 的一次性認領不受影響。
- 測試：`dse-core` conformance `config_store`（所有後端共用）新增進度 key 檢查；`dse-worker` `tests/scheduler.rs`。

### 來源健康與 DQ 結果的 meta 寫入預算

- **`source-health:<source>`**：每個來源只由持有租約 `source-health:<source>`（TTL 10 分鐘）的一個 worker 發佈；其他 worker 每個心跳週期最多讀一次該項目，項目超過一個心跳沒更新（持有者掛了）才嘗試取得租約。持有者只在內容變動（字典層級、`LAST_ANALYZED`、`NUM_ROWS`）時寫，否則每 10 分鐘寫一次心跳。上限：每個來源每小時 ≤ `6 + 內容變動次數 + 1` 次寫入、≤ `8` 次租約取得，**與 worker 數無關**（20 個 worker × 3 個來源 → ≤ 3 × 9 = 27 次寫入／小時，舊做法是 3600 次）。Doris ConfigStore（MOW 表）和 k8s（經 leader）因此不會被持續小寫入堆出版本。測試：`dse-worker` `source_health::tests::writes_are_bounded_by_sources_not_workers`（模擬一小時）。
- **`dq-result:<table>`**：每次 DQ 執行恰好一次 `get` + 一次 CAS `put`；只有同表同時有兩個寫入者才會重試，最多 6 次，之後回傳 `Conflict`（不無限重試）。每表只留 10 筆、`summary` ≤ 16 KiB，單一項目有上限。測試：`dse-dq` `config_store_sink_write_cost_per_run_is_bounded`。
- 兩種 key 都不遞增全域 `config_version`。

### 作業取消（cooperative cancel）

- 儲存：所有取消紀錄放在**一個** ConfigStore 項目 `job_cancel:records`（作業 id → 小紀錄：id、狀態、要求者、理由最多 200 字、時間）。`job_cancel:` 開頭的 key 和 DQ 結果一樣**不遞增**全域 `config_version`，所以取消不會讓任何 worker 或 server 重載設定，也不會干擾執行中的 CDC stream。
- 讀取：每個 worker 每 `5` 秒（`DSE_CANCEL_POLL_INTERVAL_MS`，最小 100 ms）一次 `get`，與作業數無關；沒有作業在跑時完全不讀。速率約 $W / 5\,\mathrm{s}$，與表數 $T$ 無關。每個作業開始時（在等 Oracle/Doris 名額之前）再讀一次，排隊中就被取消的作業因此不佔名額、不讀來源、不下 DDL。
- 寫入：每個取消要求最多三次 CAS `put`（要求、worker 的 `applied`/`moot`、重跑時的 `cleared`），版本衝突最多重試 8 次後回傳 `Conflict`。
- 上限：每次寫入與每次 server 維護回合（session pruner，預設每 10 分鐘，一次 `get`，有變更才寫）刪掉 7 天前已結束（`applied`、`moot`、`cleared`）的紀錄。同一個回合把作業已不在進行中、超過 5 分鐘的 `requested` 紀錄改成 `moot`：每回合最多 `100` 次工作項目 `item_state` 查詢（每次一筆主鍵讀取，沒有掃描），所以孤兒要求也會過期，不會占滿上限。最多 `1000` 筆：超過時先刪最舊的已結束紀錄；全是未處理的要求時拒絕新的取消（明確錯誤），絕不踢掉未處理的要求。
- API：每次取消要求掃一次進行中的工作項目（`list_active_work_items`，不含已完成的歷史），和 rebalance tick 相同。
- 測試：`dse-jobs` `cancel::tests`（`a_worker_poll_is_one_get`、`concurrent_cancel_and_resolve_keep_both_updates`、`expiry_drops_only_old_resolved_records`、`cap_drops_oldest_resolved_then_refuses_instead_of_evicting`）；`dse-core` conformance `config_store`（SQLite 在 Tier 0，PG 在 Tier 1）與 `dse-store-sqlite` `sqlite_job_cancel_leaves_config_version_unchanged` 確認版本不變；`dse-server` `maintenance_task_expires_old_resolved_cancel_records`；`orphaned_requests_become_moot_and_never_fill_the_cap`（每回合查詢數有上限）；`dse-worker` `job_cancel`（排隊中取消的作業不呼叫執行器）；`dse-purge-doris` `cancelled_purge_records_no_guard_and_touches_nothing`、`cancelled_dynamic_partition_ttl_and_backup_cleanup_send_no_ddl`；`dse-pipeline` `cancelled_datainit_and_full_stop_before_any_ddl`；`dse-reconcile` `cancel_stops_between_mismatched_buckets`。
