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

## PG／SQLite

- 每個 worker 的查詢頻率有上限；`FOR UPDATE SKIP LOCKED` 等鎖定查詢很短。
- 交易保持短（`idle_in_transaction_session_timeout`）；SQLite 寫鎖持有時間短，忙碌時有 timeout 與退避。

## K8s API

- Lease 續約與 watch 頻率固定，不隨表數增長；錯誤時退避。

## S3／MinIO

- LIST 次數有上限，不在每次讀取時 LIST。
- 只建立不覆蓋的物件要有清理，數量有上限。
- 單一物件大小與每次操作的 PUT 次數合理。
