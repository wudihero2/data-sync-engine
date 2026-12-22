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

## PG／SQLite

- 每個 worker 的查詢頻率有上限；`FOR UPDATE SKIP LOCKED` 等鎖定查詢很短。
- 交易保持短（`idle_in_transaction_session_timeout`）；SQLite 寫鎖持有時間短，忙碌時有 timeout 與退避。

## K8s API

- Lease 續約與 watch 頻率固定，不隨表數增長；錯誤時退避。

### k8s／s3 leader 記憶體與快照（WP-08）

- **checkpoint 不常駐**：接任時讀每張表的 checkpoint 只為了算 `token_offset`，算完就丟；`recovered_checkpoints()` 和主控台查詢改成當下讀 `StateStore`。
- **排程工作壓縮**：已完成超過 `CRON_COMPACT_AFTER`（10 分鐘）的 cron 工作和觸發紀錄收成每個排程一個 watermark。快照大小約為 `T`（每表一個 `cdc_stream`）＋ 10 分鐘內完成的排程工作 ＋ 排程數，不再隨一天的觸發數（例如 50 個排程 × 1,000 次）增長。3,000 表 ＋ 50k 次觸發時快照約 0.5 MB（測試中有一個排程被一筆未完成工作擋住，約 1 MB；壓縮前約 24.5 MB）。watermark 只推進到「連續已完成」的前綴：同一排程最早一筆還在排隊或被租走的觸發之前為止，永遠不蓋過活的工作（例如 `overlap_policy=queue` 或長工作），所以它仍可晚到認領、換主後重報並正常完成。watermark 以前的觸發入列回 `Conflict`、認領回 `false`、跨換主仍有效；未完成的工作永遠不壓縮。排程器對同一排程依時間遞增入列，所以只有落後超過 10 分鐘的 pod 會碰到 watermark，而它要送的觸發本來就已經處理過。
- **滾動升級**：舊版 leader 讀新快照會忽略 `cron_watermarks`；若升級途中切回舊版 leader，落後的 pod 可能把已壓縮的觸發再跑一次（不會掉資料），所以升級時不要混跑新舊 leader 超過 10 分鐘。
- **只列活躍工作**：重平衡用 `list_active_work_items`（k8s RPC `inspect/work?active=true`），不再每次複製並傳送全部已完成工作；舊版 leader 忽略參數時由呼叫端過濾。
- **JSON 樹**：`StateStore`／`ConfigStore` 介面收 `serde_json::Value`，所以保留一份 JSON 樹，但不再為重試或寫後比對多複製一份。真正改成 `to_vec` 串流序列化要改儲存介面，未做。

## S3／MinIO

- LIST 次數有上限，不在每次讀取時 LIST。
- 只建立不覆蓋的物件要有清理，數量有上限。
- 單一物件大小與每次操作的 PUT 次數合理。
