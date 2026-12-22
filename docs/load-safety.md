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

### Oracle CDC 負載預算（公式與上限）

- **閒置輪詢**：`poll_interval`／`poll_interval_ms` 下限 200 ms（預設 500 ms）。連續 Idle 的串流把睡眠時間從 `poll_interval` 加倍到 5 秒（±25% jitter），處理到資料就重設。每張閒置表每分鐘約 15 次 `MAX(SERIAL_ID)`，100 張表約 1,500 次（不退避時 12,000 次）；新資料最多晚一次退避（≤ 6.25 秒）才讀到。
- **缺號重讀**：依缺號年齡（`now - first_seen`）退避：5 秒內每步讀、60 秒內每 2 秒、10 分鐘內每 15 秒、之後每 60 秒，超過 `hole_suspect_after` 每 15 分鐘。缺號**永遠不因年齡關閉或丟棄**（只有 SwitchSource 的 switch hole 會關，Q56），超過 `hole_suspect_after` 只標成可疑。一個永久缺號 2 小時約 125 次重讀（每步讀時 7,200 次）。每個缺號只多記一個記憶體中的讀取時間；相鄰缺號合併成一段，不會少掉任何號碼。coverage point 不超過最舊的缺號讀取時間，所以 SwitchSource 不會錨定在沒讀過的缺號上。
- **尾端範圍**：`max_poll_serials = N` 時尾端只向 Oracle 要 `hw+1..=hw+N`；這段沒有任何已提交列（序號跳號）時才讀到 `MAX(SERIAL_ID)` 一次，尾端不會卡住。
- **待寫緩衝**：位元組觸發用 polled Arrow 緩衝的實際大小（`get_array_memory_size`），不是每列 128 bytes；上限是 `trigger.max_bytes`（預設 64 MiB）。
- **Backlog reader**：split 失敗或 concurrency slot 滿時等待 50 ms → 500 ms（±25% jitter），每次輪詢都會向協調儲存取放 slot；佇列空時每個 reader 最多三次短輪詢就結束。
- 尚未做：同一來源多張表合併成一個 `change_probe`（`UNION ALL`）。目前閒置探測的公式是每張表每 5 秒一次。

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
- **`apply_sql` 單次掃描與連線設定**：`apply_sql` 以單一 `WITH base AS (...)` CTE 掃描 `log` 並對每個來源欄位只做一次 `json_payload` `CAST`（不再重複 3 次）；`SET enable_insert_strict = true` 移至 MySQL 連線池 `OptsBuilder::setup`（確保 `COM_RESET_CONNECTION` 重用連線後仍保持嚴格模式），不在每次 apply 額外送出 `SET`。
- **Metadata／StateStore（`dse-state-doris`）**：
  - `DorisStateStore` 單表 checkpoint 寫入以 `200 ms` 視窗合併成多列 `INSERT`（單條 SQL 上限 `64` 列且 `256 KiB`；因 `write_seq` 為 128-bit `LARGEINT` 且 Doris FE prepared statement 不用於多列 `INSERT`，改以轉義字面值搭配列數與位元組雙上限控制），避免 `dse_checkpoint` MOW 版本數隨表數暴增；保留前綴 `.`（如 `.dse-meta-leader-snapshot`）與超過 `64 KiB` 的大物件立即寫入，並切成 `120 KiB` 區塊進 `dse_blob_chunk`（單條 SQL 仍 `<= 256 KiB`，遠低於 FE `max_allowed_packet = 16 MiB`）。
  - `DorisConfigStore::get_many` 採固定桶大小（`16`、`64`、`256`，不足槽位以重複 key 補齊）的 prepared `WHERE config_key IN (?, ..., ?)` bind 查詢，將 SQL 文字種類鎖在 `<= 3` 種並消除重載設定時的 $W \times T$ N+1 風暴。
  - 高 QPS 點查詢（`load`、`get`、`config_version`、`session::get`、`token::get_by_*`、`approval::get`）走 prepared `exec_first`；`session::delete_for_user` 採單條 `DELETE ... WHERE username = ...`；`api_token::touch_last_used` 每張 token 至少間隔 `60 s` 才寫回一次。
- **叢集級維護作業上限與記憶體清理**：DQ、Reconcile、Purge／Rename／Bootstrap DDL 分別受叢集級 `ConcurrencyLimiter`（`doris:dq`、`doris:reconcile`、`doris:ddl`，預設各 `4` 個名額）節流；`dse-purge-doris` 將 `SET time_zone = '+00:00'` 移至 MySQL 連線池 `OptsBuilder::setup`；`StateStorePositionProvider::position_for` 將所有 span 展開後的 `open_holes` 總數上限設為 `10,000`；CDC 串流排空／換手時從 `PipelineContext.tables`、`OracleEngineSource.tables`、`Bindings`、`Doris.gates`、`observed_max` 清除該表快取。

- **通用**：
  - 單一 worker 的 `work_queue` 續約、`EnumeratorLease` 續約與 `WriteGate` 續約皆合併為共享背景迴圈（不再每張表／每次寫入各 spawn 一條 task），續約失敗時仍立即標記對應租約或 `WriteGuard` 失效。
  - 非 CDC split 遇到可重試錯誤時採指數退避加 ±25% jitter（`1 s → 60 s` 上限）持續重試（因 `WorkQueue` 無獨立 `Failed` 狀態，不以 `fail(_, false)` 靜默標成 `Done` 丟棄工作）；rebalance 穩態輪詢改用 `list_active_work_items` 並採 15–30 秒帶 jitter 間隔。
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
