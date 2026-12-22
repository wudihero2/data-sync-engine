# CDC 不用 sequence：時間窗抓取（time capture）

> 2026-12-22。背景：使用者回報 trigger + sequence 對來源 Oracle 的效能負擔太大（RAC 上 `ORDER` sequence 要跨節點協調），queue table 不能再用 sequence。另外，只有「更新可能改到 PK/UK」的表才會記 `B`（`:old`），其他表只記 `U`。下游要通用：有 `B` 就處理，沒有也要正確。

本文件定義新的抓取模式 `time`。舊的 `serial` 模式（`SERIAL_ID` + 缺號追蹤）保留，每張 CDC 表自己選模式。

## 1. queue table 的新契約

| 欄位 | 必要 | 由誰寫 | 用途 |
|---|---|---|---|
| `CDC_CREATED_AT` `TIMESTAMP(6)`（或 WITH TIME ZONE） | 必要，**要有索引** | 欄位 `DEFAULT SYSTIMESTAMP` 或 trigger 裡設 | 讀取窗口、`__seq` 順序值 |
| `OP_TYPE` `CHAR(1)` | 必要 | trigger | `I` / `U` / `D` / `B` |
| `CDC_SCN` `NUMBER` | 選用 | trigger 裡呼叫 `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` | RAC 跨節點時鐘有偏差時，用 SCN 當順序值才精確 |
| 業務欄位 | 必要 | trigger | 同舊設計 |

- 不需要 sequence，也不需要 `SERIAL_ID`。
- queue table 本身的 `ROWID` 當作每一列的身分（identity）。DSE 用 `ROWIDTOCHAR(ROWID)` 讀出來，存進 log 的新 meta 欄位 `cdc_rowid`。
- 在保留窗口內，queue table **只能新增、不能刪改**。清除（purge）只能清超過「結算窗口」（第 3 節）而且已經對帳過的資料。
- 結算窗口內，不能對 queue table 做 `MOVE` 或 `SHRINK`，因為這兩個操作會改掉 ROWID。真的要做，必須先把整個窗口重新對帳一次（re-baseline）。

## 2. `__seq`：決定新舊的順序

```
__seq = 世代 × 2^96 + 順序值 × 2^32 + 子順序
順序值 = CDC_SCN（有設定時）否則 CDC_CREATED_AT 的 UTC 微秒
子順序 = B → 0，U → 1，I / D → 0
```

為什麼這樣排是對的：

- **不同交易改同一個 key**：後一筆交易必須等前一筆 commit、釋放 row lock 之後才拿得到鎖，它的 trigger 一定在前一筆 commit 之後才執行。所以後一筆的時間和 SCN 都比較大。
- **晚 commit 的列**：時間較舊，`__seq` 較小，不會蓋掉比較新的值。這點和舊設計相同。
- **B 和 U**：同一個 trigger 先插 `B`、再插 `U`，所以 `ts_B ≤ ts_U`，相等時靠子順序讓 U 勝出。不需要「同號碼配對」：`B` 一律對舊 key 做軟刪除（`seq_B`），如果舊 key 和新 key 一樣，`U` 的 `seq_U > seq_B` 會自然蓋過。
- **沒有 B 的表**：只有 `U`。PK 不會變，所以不需要軟刪除舊 key，結果一樣正確。

已知限制：

- RAC 不同節點的時鐘偏差：如果同一個 key 先後在兩個節點被改，而兩次修改的間隔比時鐘偏差還短，用時間排序可能會排錯。可以加上 `CDC_SCN` 欄位避免；沒有 `CDC_SCN` 時，由 DQ 抽查負責發現。
- 同一筆交易在同一微秒內改同一列兩次，實務上不會發生，因為兩條 statement 之間至少隔幾十微秒。

## 3. 抓取流程：快速路徑 + 結算掃描

每張表的狀態（存在 checkpoint）：

- `hw_ts`：快速路徑已經讀到的時間。
- `ledger`：結算窗口內每個時間桶（預設 1 分鐘）已經寫進 log 的筆數。
- `settle_window`：結算窗口，預設 2 小時（最長交易 1 小時再加上餘裕），每個來源可以設定。

### 3.1 快速路徑（每輪輪詢）

```sql
SELECT ROWIDTOCHAR(ROWID), ... FROM Q
 WHERE CDC_CREATED_AT > :hw AND CDC_CREATED_AT <= :hi
```

- `hi = Oracle 目前時間 − safety`（預設 2 秒），而且 `hi − hw` 不超過 `max_span`。如果估計筆數太多，就把時間範圍切半（切成平行 split），不用 `ORDER BY`，也不用 `FETCH FIRST`。
- 讀到的列寫進 log，然後在 ledger 對應的時間桶加上筆數，並推進 `hw_ts = hi`。ledger 和 `hw_ts` 一起寫進 checkpoint。

### 3.2 結算掃描（預設每 60 秒）

```sql
SELECT TRUNC_TO_BUCKET(CDC_CREATED_AT), COUNT(*) FROM Q
 WHERE CDC_CREATED_AT > :now_minus_settle AND CDC_CREATED_AT <= :hw
 GROUP BY 1
```

這條查詢走 `INDEX RANGE SCAN`，只讀索引，不回表。拿查到的筆數和 ledger 比：

- **Oracle 比 ledger 多**：有晚 commit 的列。
  1. 讀這個時間桶的 `ROWID` 清單（也是只讀索引）。
  2. 查 Doris log 在同一個時間範圍已經有的 `cdc_rowid`。
  3. 兩邊相減，用 `ROWID IN (...)` 只把缺的那幾列抓回來。IN 清單用固定大小的 bind 分組（16 / 64 / 256）。
  4. 寫進 log，更新 ledger。
- **Oracle 比 ledger 少**：窗口內有資料被刪掉（違反第 1 節的契約）。發出告警並暫停結算，**不能**當作已經對上。
- **兩邊相等**：這個時間桶沒問題。
- 超過 `settle_window` 的時間桶就從 ledger 移除（結算完成）。之後由每日的 Reconcile 當安全網。

### 3.3 時鐘往回跳

如果 NTP 把時鐘往回調，新的列可能落在 `hw_ts` 以下。快速路徑會漏掉這些列，但它們仍然落在結算窗口內，會被結算掃描補回來。

## 4. 其他元件要怎麼改

| 元件 | serial 模式（舊） | time 模式（新） |
|---|---|---|
| change probe | `MAX(SERIAL_ID)` | `MAX(CDC_CREATED_AT)`，同樣是讀索引的 min/max；晚 commit 的列靠結算掃描補 |
| lag 指標 | 最大號碼 − hw | `MAX(CDC_CREATED_AT) − hw_ts`（秒），再加上未結算的時間桶數 |
| Reconcile | 號碼區間 `COUNT(DISTINCT SERIAL_ID‖OP)` | 時間桶 `COUNT(*)` 對上 Doris `COUNT(DISTINCT cdc_rowid)` |
| Purge 安全下限 | 所有消費者的 hw 和缺號 | `min(hw_ts) − settle_window`，而且該範圍已經對帳過 |
| SwitchSource | 世代 + 1 | 相同 |
| DQ / 主控台 | 號碼 | 改顯示時間與未結算桶數 |

## 5. 負載

- 快速路徑：一次索引範圍讀取，有上限（`max_span` / 預估筆數）。
- 結算掃描：每 60 秒做一次只讀索引的 `COUNT`，範圍只涵蓋結算窗口。有對不上的時間桶時，才多讀 ROWID 清單，以及最多 256 個 bind 的 `ROWID IN` 查詢。
- Doris 端：只在對不上時查一次時間範圍內的 `cdc_rowid`。
- 每一項都要寫成負載測試（語句數、bind 形狀上限），和 [load-safety.md](load-safety.md) 的其他檢查一起跑。

## 6. 實作階段

1. **Spike（本機 Oracle）**：
   - 量 trigger 成本：sequence `NOORDER` / `ORDER` vs 只用 `SYSTIMESTAMP` vs 加上 SCN。
   - 量 100 萬列窗口的 `COUNT` 成本。
   - 確認執行計畫是只讀索引。
   - 實測晚 commit 的列可以補到。
2. **核心邏輯（dse-core，純邏輯）**：`time_capture` 的狀態、ledger、比對規則，加上模擬測試（晚 commit、時鐘回跳、窗口內被刪資料、當機重啟）。
3. **Oracle reader**：時間範圍讀取、時間桶 `COUNT`、ROWID 清單、`ROWID IN` 補抓，以及 `cdc_rowid` meta 欄位。
4. **引擎 CDC 迴圈 + Doris 端**：`LogSink` 新增依時間範圍查 `cdc_rowid` 的方法，以及 log 的新欄位。
5. **Reconcile / Purge / lag / 主控台**：依模式切換。
6. **live IT**：
   - 不用 sequence 的 trigger。
   - 有 B 和沒有 B 的表。
   - PK 變更。
   - 晚 commit 一小段時間後補到。
   - 每一項都放進 tier。
