# CDC 不用 sequence：時間窗抓取（time capture）

> 2026-12-22。背景：使用者回報 trigger + sequence 對來源 Oracle 的效能負擔太大（RAC 上 `ORDER` sequence 要跨節點協調），queue table 不能再用 sequence。另外，只有「更新可能改到 PK/UK」的表才會記 `B`（`:old`），其他表只記 `U`。下游要通用：有 `B` 就處理，沒有也要正確。

本文件定義新的抓取模式 `time`。舊的 `serial` 模式（`SERIAL_ID` + 缺號追蹤）保留，每張 CDC 表自己選模式。

## 1. queue table 的新契約

| 欄位 | 必要 | 由誰寫 | 用途 |
|---|---|---|---|
| `CDC_CREATED_AT` `TIMESTAMP(6)`（或 WITH [LOCAL] TIME ZONE，精度至少微秒） | 必要，**要有索引** | 欄位 `DEFAULT SYSTIMESTAMP` 或 trigger 裡設 | 讀取窗口、`__seq` 順序值 |
| `OP_TYPE` `CHAR(1)` | 必要 | trigger | `I` / `U` / `D` / `B` |
| `CDC_SCN` `NUMBER` | 選用 | trigger 裡呼叫 `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` | RAC 跨節點時鐘有偏差時，用 SCN 當順序值才精確 |
| 業務欄位 | 必要 | trigger | 同舊設計 |

- 不需要 sequence，也不需要 `SERIAL_ID`。
- queue table 本身的 `ROWID` 當作每一列的身分（identity）。DSE 用 `ROWIDTOCHAR(ROWID)` 讀出來，存進 log 的新 meta 欄位 `cdc_rowid`。
- 在保留窗口內，queue table **只能新增、不能刪改**。清除（purge）只能清超過「結算窗口」（第 3 節）而且已經對帳過的資料。
- 結算窗口內，不能對 queue table 做 `MOVE` 或 `SHRINK`，因為這兩個操作會改掉 ROWID。真的要做，必須先把整個窗口重新對帳一次（re-baseline）。

## 2. `__seq`：決定新舊的順序

沒有 `CDC_SCN` 的表（和 serial 表同一種編碼，沒有改）：

```
__seq = 世代 × 2^96 + CDC_CREATED_AT 的 UTC 微秒 × 2^32 + 子順序
子順序 = B → 0，U → 1，I / D → 0
```

有 `CDC_SCN` 的表（2026-12-23 起，`dse_core::seq::encode_scn_time`）：

```
bit 121..102  世代            20 bits
bit 101..54   CDC_SCN         48 bits
bit  53..1    CDC_CREATED_AT  UTC 微秒，53 bits（到 2255 年）
bit       0   子順序          B → 0，U → 1，I / D → 0
```

- 比較起來就是 `(世代, SCN, created_at 微秒, 子順序)` 的字典序。
- 共 122 bits，是正的 Doris `LARGEINT`（bit 127 是符號位，還空 5 bits），Doris 以有號 128 位元比較，順序不變。
- 為什麼要放微秒：同一筆交易的幾條 statement 常拿到**同一個** SCN（`GET_SYSTEM_CHANGE_NUMBER` 只隨 commit 和定期遞增前進）。這些 statement 在同一個 session 裡依序執行，`SYSTIMESTAMP` 會把它們分開。同一條 statement 的 `B` 和 `U` 共用 `v_ts`，由子順序讓 `U` 在後。
  - 例：同一筆交易把 PK A→B 再改回 A，產生 B1(A)、U1(B)、B2(B)、U2(A)。key B 的 B2 晚於 U1，墓碑勝出，不會留下幽靈列（`scn_key_change_and_back_in_one_transaction_leaves_no_phantom_row`）。同一筆交易對同一個 key 改兩次也是後者勝出（`scn_same_key_updated_twice_in_one_transaction_keeps_the_last_value`）。
- 上限：SCN `< 2^48`（bootstrap 讀一次 `TIMESTAMP_TO_SCN(SYSTIMESTAMP)` 檢查，`check_scn_layout`；過半時記警告）、世代 `< 2^20`、微秒 `0..2^53`。超過就報錯，絕不截斷。
- 跨世代：SCN 版的世代下限 `E << 102` 大於任何較低世代的值（兩種編碼都是），所以 serial→time rebaseline、SwitchSource 都正確；snapshot 列用 `TableSchema::snapshot_seq`（SCN 表是 `E << 102`）。反過來，標準編碼的世代 E 會**小於** SCN 編碼的世代 E−1（E ≥ 2），所以一張表不能從「有 SCN」改成「沒有 SCN」，也不能在同一個世代裡加上 SCN：checkpoint 的 `time_capture.scn_ordered` 記住編碼，設定改了 `scn_column` 時串流拒絕啟動，要重建這張表。

為什麼這樣排是對的：

- **不同交易改同一個 key**：後一筆交易必須等前一筆 commit、釋放 row lock 之後才拿得到鎖，它的 trigger 一定在前一筆 commit 之後才執行。所以後一筆的時間和 SCN 都比較大。
- **晚 commit 的列**：時間較舊，`__seq` 較小，不會蓋掉比較新的值。這點和舊設計相同。
- **B 和 U**：同一個 trigger 先插 `B`、再插 `U`，所以 `ts_B ≤ ts_U`，相等時靠子順序讓 U 勝出。不需要「同號碼配對」：`B` 一律對舊 key 做軟刪除（`seq_B`），如果舊 key 和新 key 一樣，`U` 的 `seq_U > seq_B` 會自然蓋過。
- **沒有 B 的表**：只有 `U`。PK 不會變，所以不需要軟刪除舊 key，結果一樣正確。

已知限制：

- RAC 不同節點的時鐘偏差：如果同一個 key 先後在兩個節點被改，而兩次修改的間隔比時鐘偏差還短，用時間排序可能會排錯。可以加上 `CDC_SCN` 欄位避免；沒有 `CDC_SCN` 時，由 DQ 抽查負責發現。
- 同一筆交易在同一微秒內改同一列兩次，實務上不會發生，因為兩條 statement 之間至少隔幾十微秒。
- **精度**：沒有 `CDC_SCN` 時，順序只看 `CDC_CREATED_AT`。`DATE` 或 `TIMESTAMP(p < 6)` 會讓同一個 key 在同一個單位內的兩次變更平手，所以 bootstrap 預檢要求 `TIMESTAMP(6)`／`TSTZ(6)`／`TSLTZ(6)`（`SourceSchema::validate_time_capture_order_precision`）。真的要用較粗的欄位，要設 `accept_tied_order_risk = true`：這是 identity 等級的設定，需要雙人覆核，寫進稽核，並由 `dse_table_tied_order_risk_accepted` gauge 顯示（和 `accept_dst_fallback_risk` 同一套）。
- **平手偵測**：寫 log 前，引擎把一批列依 `(__seq, ROWID)` 排序後才配 batch 與 log id。apply 平手時看 batch 與 log id，所以結果固定由 ROWID 決定，不再取決於 Oracle 的讀取順序（讀取 SQL 沒有 `ORDER BY`）。同一個 key 在同一批裡有不同 ROWID 但 `__seq` 相同時，計入 `dse_cdc_time_seq_ties_total{table}`，並發 `DSE-015`（warning，每小時最多一次）。ROWID 順序可重現，但不保證是交易順序，所以根本解法仍是微秒欄位或 `CDC_SCN`。

## 3. 抓取流程：快速路徑 + 結算掃描

每張表的狀態（存在 checkpoint）：

- `hw_ts`：快速路徑已經讀到的時間。
- `ledger`：結算窗口內每個時間桶（預設 1 分鐘）已經寫進 log 的筆數。
- `settle_window`：結算窗口，預設 2 小時（最長交易 1 小時再加上餘裕），每張表可以設定（`SyncTableConfig.cdc_capture.settle_window_secs`）。

### 3.1 快速路徑（每輪輪詢）

```sql
SELECT ROWIDTOCHAR(ROWID), ... FROM Q
 WHERE CDC_CREATED_AT > :hw AND CDC_CREATED_AT <= :hi
```

- `hi = Oracle 目前時間 − safety`（預設 2 秒），而且 `hi − hw` 不超過 `max_span`。如果估計筆數太多，就用 `split_range` 把時間範圍切成多段逐段讀取（詳見第 7.2 節），不用 `ORDER BY`，也不用 `FETCH FIRST`。
- 讀到的列寫進 log，然後在 ledger 對應的時間桶加上筆數，並推進 `hw_ts = hi`。ledger 和 `hw_ts` 一起寫進 checkpoint。
- 追進度（2026-12-26 修正）：如果推進後離 `Oracle 目前時間 − safety` 還差一整個 `max_span`，這一步回報「有進度」而不是 Idle，stream 立刻讀下一段，不做 idle 退避（200 ms 加倍到 5 s，再等 grouped probe）。以前每段空的範圍都要等一次退避，落後 10 分鐘、`max_span` 30 秒就要幾十秒到幾分鐘才追上。每一步仍只有一次 probe 加一次有上限的估計，總步數是 `落後時間 / max_span`。

### 3.2 結算掃描（預設每 60 秒）

```sql
SELECT TRUNC_TO_BUCKET(CDC_CREATED_AT), COUNT(*) FROM Q
 WHERE CDC_CREATED_AT > :now_minus_settle AND CDC_CREATED_AT <= :hw
 GROUP BY 1
```

這條查詢走 `INDEX RANGE SCAN`，只讀索引，不回表。四條依時間窗口讀 queue table 的查詢（結算計數、ROWID 清單、快速路徑讀取、範圍估計）都帶固定的 hint：`TIMESTAMP` / `DATE` 用 `/*+ INDEX_RS_ASC(q ("CDC_CREATED_AT")) */`，`TIMESTAMP WITH TIME ZONE` 用 `/*+ INDEX_RS_ASC(q) */`（索引實際建在隱藏的 `SYS_EXTRACT_UTC` 欄位上，指定欄位的 hint 會被忽略），`WITH LOCAL TIME ZONE` 也用指定欄位的寫法，條件的上下限寫成 `CAST(FROM_TZ(:n, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)`（絕對時間點，和 session 時區無關，跨 DST 也一樣；time-mode purge 的 COUNT 和 DELETE 用同樣的上限）。這樣游標就算第一次 parse 時窗口涵蓋整張表，或統計資料缺少、過期，也不會固定成全表掃描。量測見 [Oracle load baseline](bench/oracle-load-baseline.md)。索引必須 visible 且 usable，否則 attach 和 preflight（`created_at_index`）會拒絕。拿查到的筆數和 ledger 比：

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

但要注意：時鐘往回跳的幅度如果大於同一個 key 兩次修改的間隔，後一次修改的時間反而比較小，沒有 `CDC_SCN` 時 `__seq` 會排錯（和 RAC 時鐘偏差同一類問題）。引擎在兩次探測之間發現資料庫時鐘往回超過 1 秒時會記一筆警告（`database clock stepped back`，帶 `scn_ordered`）。需要防這種情況的表請加 `CDC_SCN`。

**往回跳太多（時鐘先往前跳、再校正）**：`hw_ts` 會跟著跑到前面。校正之後寫入的列遠低於 `hw_ts`，落在結算掃描範圍之外。所以探測發現 `db_now < hw_ts − 容許值` 時，該表暫停並發 `DSE-014`（critical）：
- 容許值 = `settle_window / 2`；不帶時區的欄位再加一小時（秋天回撥那一小時是正常的往回跳）。`dse_core::time_capture::check_clock_step`。
- 暫停期間不推進、不修剪，重啟後仍暫停。暫存中還沒套用的範圍會丟掉，之後重讀。
- 操作者確認時鐘後執行 rebaseline：擷取從「偵測當時的 `db_now` − `settle_window`」重新開始（`reset_after_clock_step`），ledger 清空，結算掃描會用 ROWID 比對補回缺的列；重讀的重複列無害。
- 測試：`clock_stepped_back_far_below_hw_pauses_and_rebaseline_recovers`。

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

## 7. 實作說明與偏差（TC-ENGINE，2026-12-23）

### 7.1 設定

- 每張表的 `cdc_capture`（`SyncTableConfig`、`TableSpec`、`TableEntry`）：
  - `mode`：`serial`（預設）或 `time`。
  - `settle_window_secs`（預設 7200，必須是 60 的倍數）、`sweep_interval_secs`（60）、`safety_lag_ms`（2000）、`max_span_secs`（300）。
  - `scn_column`（選用，例如 `CDC_SCN`）。
- 時間桶固定 60 秒（`TIME_CAPTURE_BUCKET`），不能設定。Oracle 端用 `TRUNC(...,'MI')`。
- serial 表的設定 JSON 不會多出 `cdc_capture`，舊資料照常讀取。
- 已存在的表要切換模式，只能走 `POST /api/v1/tables/{name}/cdc-capture`（CLI：`dse tables cdc-capture <name> --mode time ...`）。這個入口會：
  1. 驗證參數，並且只接受 `mode = cdc` 的表；
  2. 切到 `time` 時先用新設定跑一次 bootstrap 當 preflight：queue table 要有以 `CDC_CREATED_AT` 開頭的索引，Doris log 要有 `cdc_rowid` 欄位。缺 `cdc_rowid` 會拒絕，並指向 `dse meta add-missing`（需雙人覆核的 AddMissing）。preflight 只檢查，不改表；
  3. 拒絕 time → serial；
  4. 依變更內容決定要不要雙人覆核（`identity_changes`）：改 `mode`、改 `scn_column`、或把 `settle_window_secs` **調小**（縮小晚 commit 的安全網），都算 identity 變更，會建立 `UpdateTableIdentity` 覆核單（回 202，需帶 `reason`），另一人核准後才寫入設定；`sweep_interval_secs`、`safety_lag_ms`、`max_span_secs` 和調大 `settle_window_secs` 是單人可調的參數，直接生效（回 200）。
- 主控台的表單編輯會保留原本的 `cdc_capture`，不會被重設。
- 改完之後不必手動重啟：執行中的 stream 會自己發現設定變了，在 checkpoint 邊界重啟（見 7.11）。

### 7.2 引擎流程（`crates/dse-engine/src/cdc/time_mode.rs`）

每一步：

1. 探測：一條語句同時讀 Oracle 現在時間和 `MAX(CDC_CREATED_AT)`（都是原生座標，見 7.7），沒有 bind。這也是 change probe。
2. `MAX(created) ≤ hw_ts` 時不讀資料，直接把空範圍推到 `db_now − safety`。
3. 否則先做有上限的索引估計（上限 `parallel_split_size × MAX_SPLITS`），用 `split_range` 切成最多 `MAX_SPLITS` 段，每段不超過 `max_span`，逐段讀進暫存。
4. 依 flush 觸發條件（列數、位元組、`max_wait`）和 AIMD 寫進 log。log 的 `cdc_rowid` 有值，`__seq` 用時間順序值，`serial_id` 一律是 0。
5. **所有列都寫進 log 之後**，才用 `on_fast_read` 把範圍算進 ledger，並推進 `hw_ts`，再存 checkpoint。所以在「寫 log」和「存 checkpoint」之間當機，重啟後會重讀同一段；log 裡會有重複列，但套用到 raw 的結果不變（測試 `crash_between_log_write_and_checkpoint_rereads_and_converges`）。
6. 到了 `sweep_interval` 而且沒有暫存中的範圍時做結算掃描。對不上的時間桶每次最多補 16 個；每個桶最多列 100,000 個 ROWID，超過就記警告、留給每日對帳；這種桶要等 Oracle 的筆數變了才會再列一次（否則每分鐘重列十萬個 ROWID 卻毫無進展）；log 端的 ROWID 清單只算**目前世代**的列（SwitchSource 之後，舊世代的列還留在 log 裡）；抓缺的列時每次最多 256 個 ROWID（Oracle 端用 16 / 64 / 256 固定 bind 形狀）。補完用 `on_backfill`（帶「補之前 Doris 已有的 distinct 數」）更新 ledger。
7. 照舊做 log → raw 的套用。寫入閘門、fencing、AIMD、OOM 暫停都和 serial 共用同一套。

### 7.3 Doris 套用規則

- time 表的 `B` 列（`cdc_rowid` 不是 NULL）是每個 key 的候選勝出者之一，勝出時當作刪除（墓碑）。
- time 列不參加 serial 的 `(epoch, serial_id)` B/U 配對。
- serial 表的 apply SQL 文字完全沒變（golden 測試沒動）。

### 7.4 模式切換與不支援的作業（設計決定）

- **全新的 time 表**：從 `db_now − settle_window` 開始讀，所以 queue table 裡最近一個結算窗口內的變更都會抓到；更早的資料要靠初始載入。
- **serial → time = rebaseline**：
  - 世代（epoch）+1；
  - `hw_ts` = serial stream 最後一次完整讀取的時間點（coverage point）− `settle_window`。
  - 這段重疊的變更會再抓一次；log 有重複無妨，新世代的 `__seq` 比較大，raw 會收斂到來源的值。
  - 沒有 coverage point（serial stream 從來沒有完成一輪讀取）時拒絕。
- **既有 serial 表的操作程序**（與 DBA 換 trigger 的順序、驗證、回滾）：`docs/runbook.md` 第 7 節；`dse tables migrate-plan <表>` 是只讀的乾跑。
- **time → serial**：拒絕（API 和引擎都擋）。要換回 serial，請準備有 `SERIAL_ID` 的 queue table 再重新初始化。
- **DataInit、SwitchSource**：已支援，見 7.9、7.10。
- **刪除暫停**：結算時 Oracle 的筆數比 ledger 少，表示窗口內的 queue 列被刪除或搬移。該表的時間擷取暫停，發 `DSE-013`（critical），之後不會結算這些桶，直到重新建立基準。

### 7.5 指標

- `dse_cdc_time_lag_seconds{table}`：`MAX(CDC_CREATED_AT) − hw_ts`。
- `dse_cdc_time_unsettled_buckets{table}`：ledger 裡還沒結算的桶數。
- `dse_cdc_time_paused{table}`：1 表示因 `DSE-013` 暫停。
- `dse_cdc_time_dst_ambiguous_total{table}`：讀到純 `TIMESTAMP`/`DATE` created-at 落在秋天撥回那一小時（無法分辨）的值數。引擎取較早的時間點，sweep 會重新檢查該 bucket；計數增加表示這張表正在跨 DST 撥回，建議改用 `TIMESTAMP WITH TIME ZONE` 或 `CDC_SCN`。
### 7.6 尚未處理（風險）

- **Purge / Reconcile**：已接上，見 7.8。
- **DQ / 主控台**：已支援 time 表（tc-ui、tc-dq 分支，已合入）。
- **DST**：見 7.7。
- **時鐘回跳**：見 3.3。
- **多世代 rebaseline 的重複**：rebaseline 會重抓一整個結算窗口（預設 2 小時）的變更，負載等同一次追平，請在低峰做。

### 7.7 原生座標與 DST（tc-dst、tc-dst2）

- **原生座標**：reader 的範圍上下界、分鐘桶、ROWID 清單、估計和探測，都用 `CDC_CREATED_AT` 的原生微秒：
  - 不帶時區的 `TIMESTAMP`／`DATE`：來源時區的牆上時間；
  - `TIMESTAMP WITH [LOCAL] TIME ZONE`：UTC。
- 引擎的 `hw_ts`、ledger 的桶、結算窗口和 `db_now` 都在同一個原生座標裡：
  - `TableSchema::created_at_tz` 記住時區，由 pipeline 的 `engine_schema` 依欄位型別和來源時區設定；
  - 探測用 `CAST(SYSTIMESTAMP AS TIMESTAMP)` 取原生的 `db_now`。
- 只有 `__seq`（`time_seq`，無 SCN 時）和 log 的 `created_at` 用 UTC：reader 回傳的 UTC。
- 不帶時區的值換成 UTC 時，有歧義（秋天回撥）就取**較早**的那個時間點。這個對應是單調的，所以補抓時，原生的桶上下界可以用 `native_time::native_bound_to_utc` 換成 log `created_at` 的 UTC 範圍；落在春天跳過那一小時的界，換成跳躍時間點的前一微秒。
- **checkpoint**：
  - `time_capture.hw_ts_micros` 是原生座標。
  - checkpoint 另外在頂層存 `hw_ts_micros_min`：`hw_ts` 換成 UTC，有歧義時取較早的時間點，是保守值。
  - 時間版 Oracle purge 優先讀 `hw_ts_micros_min`，再自己把 cutoff 換回來源的牆上時間去 bind。
- **秋天回撥**：
  - 牆上時間倒退一小時後，原生的 `db_now` 會小於 `hw_ts`。快速路徑停住，直到時間再超過 `hw_ts`。
  - 重複那一小時裡 commit 的列，全靠結算掃描補抓；掃描範圍是往前 `settle_window`，從 `hw_ts` 算起。
  - 因此不帶時區的欄位，加上有日光節約的來源時區時，bootstrap preflight 要求 `settle_window_secs ≥ 4500`（75 分鐘），常數是 `MIN_SETTLE_WINDOW_DST_SECS`；有 `CDC_SCN` 也一樣，因為讀取是依時間。
  - 重複那一小時裡，晚 commit 的容忍度是 `settle_window − 1 小時`。
- **順序**：重複那一小時的第二輪列，回傳的 UTC 會早一小時。沒有 `CDC_SCN` 時，同一個 key 跨回撥的兩次變更可能排反。
  - preflight 呼叫 `SourceSchema::validate_time_capture_dst_safety(accept_dst_fallback_risk)`，下列情況視為安全：
    - 欄位帶時區；
    - 有 `CDC_SCN`；
    - 來源時區沒有日光節約。
  - 其他情況拒絕，除非表設定 `accept_dst_fallback_risk = true`。設定後記警告，server 依設定輸出 `dse_table_dst_fallback_risk_accepted` gauge。
  - `accept_dst_fallback_risk` 是 identity 等級的欄位：從 `cdc-capture` API／CLI（`--accept-dst-fallback-risk`）改動都要雙人覆核。
- 測試：
  - `dse-engine/tests/time_capture.rs::naive_local_created_at_across_the_fall_back_hour_converges`：America/Los_Angeles，2026-11-01，有 SCN，三小時的流量。驗證每列只送一次、hot key 順序正確、沒有 `DSE-013`。
  - `native_time` 的單元測試（回撥、春天跳過）。
  - `check_dst_settle_window` 的單元測試。

### 7.8 時間版對帳與 `reconciled_through`（TC-OPS2）

- `Reconcile` 工作遇到 time 表時，改跑 `dse_pipeline::time_reconcile::run_reconcile_time`。它比對 Oracle queue table 與 Doris log（只看目前世代）的每分鐘筆數，數不合的桶再比 ROWID。
- 比對範圍 `(lo, hi]`，用原生座標：
  - `hi` = `hw_ts − settle_window`，向下對齊到桶的起點。比這更新的桶還在結算或補抓中，不比。
  - `lo` = 這個世代已存的浮水印 − 1 µs（浮水印是不含端點的上界），沒有浮水印時用 `TimeCaptureState::start_micros`。比 `start_micros` 舊的列在 queue 裡，但從沒被這個世代擷取過，是由初始載入負責。
  - Doris log 已被 purge 的範圍會跳過。
  - 每次最多比 24 小時（`MAX_TIME_RECONCILE_SPAN`，每邊一條語句、最多 1,440 列），積壓的部分分多次追上。
- 浮水印存在設定 key `dse-pipeline:reconcile-time:{table}`：`{epoch, reconciled_through_micros（原生）, reconciled_through_utc_micros}`。UTC 值是原生值的最早時間點，是保守值。
  - 規則和 serial 版相同：排程執行會建立浮水印；接續的執行會推進它；在浮水印以下發現問題會往回退；指定 `window_minutes` 的執行不會新建。
  - 浮水印不會越過缺列、未解決的桶、被截斷的 ROWID 清單或預算用完的桶。表暫停（`DSE-013`）時直接不比。
  - 開始比對後世代若改變（SwitchSource、rebaseline），不寫入浮水印。
- 缺列（已結算但不在 log 的 queue 列）會**自動修復**（TC-REPAIR）：
  1. 對帳把缺的 ROWID 交給 stream 擁有者（控制操作 `RepairTimeRows`；會先檢查世代沒變、purge guard 允許）。操作把清單記進 checkpoint 的 `TimeCaptureState::repair`。
  2. stream 在兩個 step 之間用 ROWID 重抓這些列（每次最多 256 個，走 16/64/256 的固定 bind 形狀），經一般的寫入閘門、fencing 與 AIMD 寫進 log，再照常套到 raw。
  3. 全部進了 log 之後才清掉 `repair`，計數記在 `last_repair`（要求、抓到、寫入）。存 checkpoint 前若當掉，會重做一次，只會讓 log 多出重複列（`cdc_rowid` 是 distinct 計數，raw 留 `__seq` 最大的列），無害。
  - 上限 `MAX_TIME_REPAIR_ROWS` = 10,000 列一次。超過就不修，發通知建議做 DataInit（7.9），稽核狀態記 `too_many`。
  - 稽核：設定 key `dse-pipeline:time-repair-audit:{table}`，保留最近 50 筆 `{id, epoch, at_ms, range, missing, status, fetched, written}`。狀態是 `queued` → `written`（下一次對帳看到 `last_repair` 時補上計數）或 `too_many`。
  - 浮水印：發現缺列的那次停在缺列前面；`repair` 還在 checkpoint 裡（尚未寫進 log 並存檔）時，對帳直接不比（`blocked_by`）；修好後下一次對帳在 log 裡看到這些列，才往前推。
  - 被抓回來的列帶原本的 `CDC_CREATED_AT`，`__seq` 比同 key 之後的變更小，所以不會蓋掉較新的值。
- **Purge**：worker 的 `load_time_purge_bound` 讀這個浮水印的 UTC 值，而且只採用和 checkpoint 同一世代的浮水印。
  - 沒有浮水印時 `safe_cutoff_utc` 拒絕執行，所以第一次 purge 前一定要先對帳；SwitchSource 或 rebaseline 之後也要重新對帳。
  - checkpoint 的 `hw_ts_micros_min`（UTC）優先於原生的 `hw_ts_micros`。
  - 原本可以由工作參數 `extra.time_bound` 自帶界線，這會繞過對帳，已移除。
- `TimeCaptureState` 多了 `start_micros`（`TimeCaptureState::new` 時記下）。在它出現之前寫的 checkpoint 沒有這個值，載入時推導（`effective_start_micros`）：
  - 取 `hw_ts − settle_window`。ledger 的每個桶都在 `(hw − settle, hw]` 裡，所以這個值不會比最舊的桶晚；它之後建立的列，不是已經被 fast path 讀過，就是還在結算掃描的範圍內。
  - stream 啟動時把推導值存回 checkpoint；對帳在那之前也用同一個推導值，所以不必 rebaseline 就能建立浮水印。
  - 代價：比推導值更舊的列永遠不會被對帳，purge 之後可以刪掉它們。
- 測試：`dse-pipeline/tests/time_ops.rs` 的三個 reconcile 測試（含修復與超過上限），`dse-core` `old_checkpoints_get_a_safe_start_on_load`，即時測試 `time_capture_it.rs::time_reconcile_repairs_missed_settled_rows`（`oracle-reconcile` chunk，約 30 秒），以及 worker 的 `time_purge_waits_for_the_reconcile_watermark_of_the_current_epoch`。

### 7.9 DataInit（time 表）

serial 版的 DataInit 以 `SERIAL_ID` 低水位 `P` 為界：snapshot 寫進 shadow，再把 log 裡 serial > `P` 的部分補上。time 表沒有號碼，做法如下。stream 照常在別的 worker 跑，**DataInit 不改 stream 的位置**。

1. snapshot 寫進 shadow，`__seq` = `(epoch, 0, 0)`。
2. snapshot 讀完後探測一次來源時間 `T`（原生座標）。等到 checkpoint 的 `hw_ts ≥ T`，而且 snapshot 結束後至少完成過一次結算掃描、沒有 rewind barrier、表沒有暫停，才往下走。
3. 把這個世代**所有** log 列（不加 serial 過濾）套到 shadow。在獨占寫入閘門下再套一次，然後 swap。swap 之後照舊重套最近 `rewind_window` 的 log。

**為什麼正確**：raw 是 MOW，同一個 key 留 `__seq` 最大的那列。
- snapshot 的 `(epoch, 0, 0)` 比同世代任何 CDC 列都小，所以每個 key 的結果是「已寫進 log 的最新變更」；這個 key 沒有任何 log 變更時，就是 snapshot 的值。
- 同一個 key 的變更由 row lock 排序。time 模式的 `__seq` 依 SCN 或語句時間排序，所以最新的變更 `__seq` 也最大（時鐘回跳的風險見 3.3）。
- 套用 log 時可能套到比 snapshot 還舊的變更 `c1`，但這只會發生在比它新的 `c2` 還沒進 log 的時候。`c2` 遲早會進 log：stream 是至少一次，晚 commit 由掃描補抓。進 log 之後，它會以更大的 `__seq` 套到新的 Live，所以不會有永久的錯值。
- 第 2 步的等待把這種暫時的舊值縮到最小：snapshot 結束前 commit 的變更都已進 log，晚 commit 的也被之後的那次掃描補到。
- 不在 log 裡的列（例如 trigger 停用期間寫的）只會在 snapshot 裡；log 裡沒有它們的變更，結果就是 snapshot 的值。
- 成本：套用全世代的 log，和 serial 版一樣（serial 也讀 batch `1..=latest`，再用 serial 過濾）。

測試：
- `time_ops.rs::data_init_of_a_time_table_under_writes_converges`（fake）：寫入不停，並有一筆長交易跨過 snapshot。
- `time_capture_it.rs::time_capture_data_init_under_writes_converges`（live，約 40 秒）：trigger 停用時寫入 100 列，只有 snapshot 帶得進來；DataInit 期間持續更新、新增、刪除，並有一筆長交易。

### 7.10 SwitchSource（time 表）

- 世代 +1。新來源有自己的 queue table、ROWID 和時鐘，所以舊的 ledger 全部丟棄，新世代用新的時間擷取狀態：
  - `anchor` = min(新來源的 `db_now`, 舊的 `hw_ts`)（原生座標）；
  - `hw_ts` = `anchor − settle_window`，或操作員指定的 `start_time_ms`。
- 這樣會重讀一個結算窗口：舊 stream 還沒結算的變更（包括晚 commit）都從新來源再讀一次。重複讀到沒關係，因為 log 是至少一次，而新世代的 `__seq` 比舊世代都大。
- rewind apply barrier 設為 `anchor`：新的 `hw_ts` 追到 `anchor` 之前，log 不套到 raw，所以重讀的窗口不會讓 raw 暫時退回舊值（time 模式的 barrier 在 `time_mode.rs`）。
- checkpoint 一開始就帶 `settle_window_secs` 與 `hw_ts_micros_min`。新世代沒有對帳浮水印，purge 會等到下一次對帳。
- 新舊來源的 created-at 欄位座標必須相同，否則拒絕切換（`InvalidInput`，訊息說明兩邊的時區與型別）：
  - 時間擷取狀態和 anchor 都是原生座標，只有「同一時區、同一型別」時才代表同一個時刻；
  - 例外是兩邊都是 `TIMESTAMP WITH [LOCAL] TIME ZONE`（都用 UTC 座標），這時型別不同也可以；
  - 目標來源若沒有描述這個欄位，也拒絕。檢查發生在查詢目標來源之前，checkpoint 不動；
  - 真的要換時區時，改在目標來源上 rebaseline（切換後做 DataInit）。
  - 實作：`dse_engine::check_switch_time_column`、`EngineSource::time_column`（從已註冊的描述取得，不查資料庫）。
- 實作：`dse_engine::plan_switch_time`；pipeline 的 `switch_checkpoint` 遇到 time 表就改用它。worker 註冊 mirror 來源時，也會用時間版的 queue 描述（`source_schema_time_cdc`）。
- 測試：`time_ops.rs::switch_source_of_a_time_table_restarts_capture_on_the_new_source`，有一筆交易在兩個來源上跨過切換；`time_ops.rs::switch_source_to_a_different_time_zone_is_refused`；`dse-engine` `switch::tests::time_switch_needs_the_same_created_at_coordinates`。

### 7.11 擷取設定變更不必重啟

- 執行中的 stream 每隔 `config_watch_interval`（預設 30 秒）比對設定裡的 `cdc_capture` 和自己啟動時的設定。設定值來自每個 worker 共用一份的 `CaptureConfigCache`，所以讀取量和 worker 數成正比，和表數無關：
  - 每個 worker 每個週期最多讀一次全域 `config_version`（progress key 不會讓它增加）；
  - 只有版本變了，或有 stream 問到快取還沒載入的表時，才用 `get_many` 分批（每批 ≤ 256 個 key）重讀這個 worker 上的表；
  - 其餘查詢都從記憶體回答。新啟動的 stream 在下一個週期前拿到 `None`，照常執行。
- 若設定不同：
  1. 先重新 bootstrap（worker 的 `LoaderConfigWatch` → `ensure_table_loaded`，preflight 會再跑一次）。
  2. 成功後在兩個 step 之間停掉 job（存 checkpoint 與 coverage），再從 checkpoint 啟動新 job。
- serial → time 會在新 job 裡 rebaseline；只改參數就直接生效。
- reload 失敗（例如 preflight 不過）時，stream 繼續用舊設定跑，下個週期再試。
- 所以 `cdc-capture` API 改完不必手動重啟，最多約 30 秒生效。
- 測試：`time_ops.rs::capture_change_restarts_the_running_stream_at_a_checkpoint`；讀取量由 `dse-worker` `load_budget` `capture_config_watch_reads_are_per_worker_not_per_table` 鎖住。
