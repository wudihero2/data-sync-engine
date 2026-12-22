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

## PG／SQLite

- 每個 worker 的查詢頻率有上限；`FOR UPDATE SKIP LOCKED` 等鎖定查詢很短。
- 交易保持短（`idle_in_transaction_session_timeout`）；SQLite 寫鎖持有時間短，忙碌時有 timeout 與退避。

## K8s API

- Lease 續約與 watch 頻率固定，不隨表數增長；錯誤時退避。

## S3／MinIO

- LIST 次數有上限，不在每次讀取時 LIST。
- 只建立不覆蓋的物件要有清理，數量有上限。
- 單一物件大小與每次操作的 PUT 次數合理。
