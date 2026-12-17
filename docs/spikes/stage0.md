# 第 0 階段驗證報告（Doris / Oracle / S3 關鍵假設）

> 2026-12-18 實測於本機環境：Apache Doris `4.1.5`（單 FE + 單 BE）、Oracle AI Database 26ai Free `23.26.4.0.0`（`FREEPDB1`）、SeaweedFS `4.56`（S3 gateway，`127.0.0.1:19000`）。
> 對應 [design.md](../design.md) 第 2.4、4、5、7、8、11 節與 [schema.md](../schema.md)。所有重現腳本放在 [`spikes/`](../../spikes/)。

## 總覽：假設驗證與設計影響

| # | 驗證項目 | 結果 | 關鍵數據 / 實測行為 | 對設計的影響 |
|---|---|---|---|---|
| 1 | `LARGEINT` 作為 UNIQUE MOW 的 sequence column | **確認** | `CREATE` 成功；`2^64+1`、`epoch\|serial\|sub` 與 `2^126` 皆以完整 128-bit 比較；同 `__seq` 時後寫入勝出 | `__seq` 正式定案使用 **`LARGEINT`**，不需退回 `BIGINT`（design 4.1） |
| 2 | Group Commit `sync_mode`（延遲、2PC、label、版本數） | **調整** | 50/50 筆立刻可見（p50 約 `interval + 53 ms`）；200 筆小寫入版本由 +200 降為 +23（8.7×）。但 **2PC + group commit 不會報錯而是靜默關閉 group commit**；**自訂 `label` + group commit 會直接失敗** | `dse-sink-doris` 必須在設定層互斥 `group_commit=sync` 與 `2PC`，且 `sync` 模式不可送 `label` header，改記錄 Doris 回傳 label（design 2.4） |
| 3 | `ALTER TABLE a REPLACE WITH TABLE b PROPERTIES('swap'='true')` | **調整（關鍵風險）** | 交換原子（53–121 ms，讀取 0 錯誤）、保留 `sequence_col`、**VIEW (`raw_v`) 跟隨表名切到新表**。但在途 `INSERT` 會寫進交換後的舊表 `b`；**在途 `Stream Load` 回傳 `HTTP 200 Success` 卻在 `a`、`b` 兩表靜默掉資料（0 筆）** | DataInit 交換前（**CDC 與 BatchIncr 皆然**）必須先暫停並排空所有對目標表的在途 `INSERT` 與 `Stream Load`，並保留交換後倒退重播 / 重疊補跑（design 8.1、8.2） |
| 4 | UNIQUE MOW（含 sequence）的三種 Purge | **確認（補語法）** | 5 萬筆耗時：輕量 `DELETE` 151 ms（保留 seq tombstone，擋下低 seq 重播）、`TRUNCATE TABLE ... PARTITION(...)` 61 ms（重置 seq，低 seq 可寫入）、`DROP PARTITION` 63 ms | 確認只對安全低水位之前的舊分區做 TRUNCATE/DROP；Doris 截斷語法為 `TRUNCATE TABLE t PARTITION(p)`（design 11） |
| 5 | `log → raw` 套用效能與正確性（100k / 1M，含 VARIANT 與改 UK） | **調整（Schema 修正）** | 100k 批 `0.295 s`、1M 批 `0.703 s`，與 Python 參考答案 100% 一致。但 **`__doris_updated_at` 欄位被 Doris 4.1.5 拒絕**（保留前綴 `__DORIS_`） | [schema.md](../schema.md) 的 `__doris_updated_at` 必須改名（如 `__written_at`）；套用 SQL 對 `VARIANT` 欄位須顯式 `CAST`，且 `B JOIN U` 須以 `ROW_NUMBER()` 去重 |
| 6 | Oracle 10M 筆無 `DBA_*` 切塊（`SAMPLE BLOCK` + `NTILE(32)` + `ROWID`） | **調整（需過度切塊 / GSS）** | `DSE_SPIKE_READER` 僅用 `ALL_*` 可執行，`DBMS_XPLAN` 確認走 `TABLE ACCESS BY ROWID RANGE`，32 塊加總精準 10,000,000；`SAMPLE BLOCK(5%)` 比全掃快 32×（8 ms vs 259 ms）。但切塊偏斜明顯（`CV = 0.9426`，`max/mean = 2.91×`） | 證實 `sample_block` 必須搭配**過度切塊（oversplit）與 GSS 動態細切**（design 7.2）；有權限時優先用 `extents` |
| 7 | `dse-state-s3` 整合測試對接本機 SeaweedFS S3 | **確認** | `cargo test -p dse-state-s3 --features it` 6/6 全數通過（`2.44 s`），含 OpenDAL S3 `conformance::state_store` | 確認本機 SeaweedFS S3 與 `dse-state-s3` 的 list / put / get / delete / GC 語意完全相容 |

---

## Spike 1：`LARGEINT` 作為 sequence column

- **腳本**：[`spikes/spike1_largeint_seq.py`](../../spikes/spike1_largeint_seq.py)
- **方法**：建立 UNIQUE KEY MOW 表（`enable_unique_key_merge_on_write = true`、`function_column.sequence_col = __seq`，`__seq LARGEINT NOT NULL`），分別以 `INSERT` 與 `Stream Load` 測試：
  1. 亂序寫入大於 `2^64`（`2^64 + 1`）、符合 design 4.1 格式的 `epoch=1 | serial | sub`（`7.92 × 10^28`）以及接近 `2^126`（`2^126 - 1000`、`2^126`）的列，隨後寫入較小 `__seq`（`seq - 1`）。
  2. 同 key 寫入 `U`（`sub=1`）後再補寫同 `SERIAL_ID` 的 `B`（`sub=0`）。
  3. 相同 `__seq` 跨兩次 `INSERT`、跨兩次 `Stream Load` 及同批 `Stream Load`。

### 量測結果

| 測試項目 | 寫入方式 | 測試 `__seq` | 預期勝出 | 實測結果 |
|---|---|---|---|---|
| 建表 DDL | `CREATE TABLE` | `LARGEINT NOT NULL` | 成功 | **成功**（`__DORIS_SEQUENCE_COL__` 精準保存 128-bit） |
| 亂序大值覆蓋檢查（`id=1`） | `INSERT` | 先 `2^126`，後 `100`、`epoch1_B` | `insert_hi` (`2^126`) | **`insert_hi`** (`85070591730234615865843651857942052864`) |
| 亂序跨批（`id=10..70`） | `Stream Load` | 先高值，後全體 `seq - 1` | 全部保留高值 | **7/7 保留高值**（含 `2^64+1` 與 `2^126` 差 1 精準比較） |
| 同 `SERIAL_ID` 的 `B` vs `U`（`id=45`） | `INSERT` | 先 `U(sub=1)`，後 `B(sub=0)` | `U_row` | **`U_row`**（`79228162556683767678024810497`） |
| 相同 `__seq` 跨 `INSERT`（`id=900`） | `INSERT` × 2 | 兩次皆 `2^126 - 1000` | 後寫入勝出 | **`eq_second_insert`** |
| 相同 `__seq` 跨 `Stream Load`（`id=901`） | `Stream Load` × 2 | 兩次皆 `2^126 - 1000` | 後寫入勝出 | **`eq_second_sl`** |
| 同批亂序 / 同 `__seq`（`id=902, 903`） | 單次 `Stream Load` | 高前低後；同值兩列 | `same_batch_hi`、`same_batch_eq_2` | **完全符合** |

### 結論

**定案：`__seq` 使用 `LARGEINT`。** Doris 4.1.5 原生支援 `LARGEINT` sequence column 且完整比較 128 位元整數，不需退回 `BIGINT`。

---

## Spike 2：Group Commit `sync_mode`

- **腳本**：[`spikes/spike2_group_commit.py`](../../spikes/spike2_group_commit.py)
- **方法**：建立單 bucket DUPLICATE KEY 表，分別設定 `group_commit_interval_ms = 1000` 與 `2000`，以 `group_commit: sync_mode` 連續執行 50 次 Stream Load，每次在 HTTP 200 後立刻 `SELECT COUNT(*)` 確認可見性並統計延遲；另測 `two_phase_commit: true` 及自訂 `label` 搭配 `sync_mode` 的反應；最後以 10 並行 × 20 次（共 200 次小載入）比較開啟與關閉 group commit 的版本數成長。

### 量測結果

| 測試項目 | 載入次數 | 立刻可見 | min (ms) | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) | mean (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `sync_mode`（`interval = 1000 ms`） | 50 | **50 / 50** | 1030.24 | 1052.58 | 1062.23 | 1073.35 | 1073.35 | 1051.02 |
| `sync_mode`（`interval = 2000 ms`） | 50 | **50 / 50** | 2036.44 | 2053.37 | 2062.38 | 2063.83 | 2063.83 | 2051.56 |

**互斥與限制行為：**

| 組合 | HTTP | 回應 `Status` | 實際行為與確切訊息 |
|---|---|---|---|
| `two_phase_commit: true` + `group_commit: sync_mode` | 200 | `Success` | **未報錯！** BE 日誌顯示 `group_commit=0, group_commit_mode=off_mode`，靜默改走一般 2PC（`LoadTimeMs=8 ms`，交易狀態 `PRECOMMITTED`） |
| 自訂 `label` + `group_commit: sync_mode` | 200 | `Fail`（`TxnId: -1`） | 明確拒絕：`[INVALID_ARGUMENT]label and group_commit can't be set at the same time` |

**200 次小載入版本成長（10 並行 × 20 筆）：**

| 模式 | 總耗時 (s) | p50 (ms) | p95 (ms) | 初始 Version | 結束 Tablet `Version` | 新增版本數 |
|---|---:|---:|---:|---:|---:|---:|
| 關閉 group commit | 0.756 | 31.43 | 54.83 | 1 | **201** | **+200**（立即觸發 cumulative compaction） |
| `group_commit: sync_mode`（1000 ms） | 24.498 | 1068.67 | 2115.19 | 1 | **24** | **+23**（版本減少 **8.7×**） |

### 結論與設計影響

1. `sync_mode` 在回應後保證立刻可見，單次延遲穩定落在 `group_commit_interval_ms + ~50 ms`，高併發小批次時可顯著壓低版本數成長。
2. **設計調整（design 2.4）**：引擎不可同時傳送 `two_phase_commit: true` 與 `group_commit: sync_mode`（因 Doris 4.1.5 會靜默停用 group commit）；當表啟用 `group_commit = sync` 時，必須關閉 2PC 且**省略自訂 `label` header**，改以 Doris 回應中的 label 記錄於稽核／job_run（log 層 `__label` 欄位仍可由引擎自行填入批次識別）。

---

## Spike 3：`ALTER TABLE a REPLACE WITH TABLE b PROPERTIES('swap'='true')`

- **腳本**：[`spikes/spike3_replace_swap.py`](../../spikes/spike3_replace_swap.py)
- **方法**：
  1. 建立兩張含 `__seq LARGEINT` sequence column 的 UNIQUE MOW 表 `spike3_a`（100 筆 `old_a`）與 `spike3_b`（200 筆 `new_b`），並在 `spike3_a` 上建立 `VIEW spike3_v_a`（模擬 `raw_v`）。背景執行緒持續迴圈查 `SELECT COUNT(*), MIN(tag), MAX(tag)`，主執行緒執行 `REPLACE ... swap=true`，事後驗證表名、view、sequence column 行為。
  2. 啟動耗時約 2.1 秒的 `INSERT INTO a SELECT ...`（以 `SLEEP(2)` 模擬長寫入），於 0.5 秒時執行 swap，確認最後哪張實體表拿到資料。
  3. 啟動分塊慢速 `Stream Load` 至 `a`（15,000 筆、約 2.1 秒），於 0.6 秒時執行 swap，檢查回應與兩張表筆數及 FE/BE 日誌。

### 量測結果

| 測試項目 | 耗時 / 數值 | 觀測結果 |
|---|---|---|
| 原子交換（背景讀取迴圈） | swap `53.39 ms`，10 次取樣 | **0 錯誤、僅 1 次狀態切換**：`(100, old_a)` → `(200, new_b)`，無混合或空窗狀態 |
| `function_column.sequence_col` 保留 | `SHOW CREATE TABLE` + 寫入驗證 | **保留且有效**：寫入舊 `__seq=50` 不覆蓋 `200`，新 `__seq=300` 正常更新 |
| `VIEW`（`raw_v`）指向 | 交換前 `(100, old_a)` → 交換後 `(200, new_b)` | **跟隨表名**自動指向新表，不需重建 view |
| 在途長 `INSERT`（`2130.97 ms`，0.5s 時 swap `98.66 ms`） | `INSERT` 成功（999 筆） | 999 筆全部寫進**交換後的 `b`（原實體表 `orig_a`）**；新 `a` 只有 `orig_b`（1 筆） |
| 在途慢 `Stream Load`（`2086.68 ms`，0.6s 時 swap `120.89 ms`） | HTTP 200 `Status: Success`，`NumberLoadedRows: 15000`，`TxnStatus: VISIBLE` | **兩張表皆為 1 筆（`a=orig_b`, `b=orig_a`）——15,000 筆靜默消失！**（BE 已 flush rowset 至原 tableId，但 swap 後 FE publish 跳過舊表版本推進，兩張表 `Version` 皆停在 2） |

### 結論與設計影響

1. `REPLACE WITH TABLE ... swap=true` 本身具原子性，且 `raw_v` view 無須重建，直接跟隨表名生效。
2. **重大風險與設計調整（design 8.1、8.2）**：無論在途寫入是 `INSERT`（落入舊表）或 `Stream Load`（回報成功卻在兩張表靜默遺失），**交換期間絕不可允許任何在途寫入尚未完成**。DataInit 執行交換前（不只 CDC 模式的 `apply_log_to_raw`，**`BatchIncr` 模式的 Stream Load 也必須納入**）必須先暫停並排空所有對 `raw` 的在途寫入（fencing / in-flight barrier），並保留交換後的倒退重播／重疊區間補跑作為雙重保險。

---

## Spike 4：UNIQUE MOW（含 sequence）的三種 Purge

- **腳本**：[`spikes/spike4_purge_mow.py`](../../spikes/spike4_purge_mow.py)
- **方法**：建立依 `dt` 按日範圍分區的 UNIQUE MOW 表（`UNIQUE KEY(dt, id)`、`sequence_col = __seq`），建立 5 個分區各寫入 50,000 筆（共 250,000 筆，初始 `__seq = 1000`），依序測試三種清除方式並驗證後續寫入不同 `__seq` 的行為。

### 量測結果

| 清除方式 | SQL 語法（Doris 4.1.5） | 清除 5 萬筆耗時 | 清除後筆數 | 後續寫入低 `__seq`（500） | 後續寫入同/高 `__seq`（1000 / 1500） |
|---|---|---:|---:|---|---|
| 輕量刪除 | `DELETE FROM t WHERE dt < '2026-12-02'` | `151.18 ms` | 0 | **被拒絕（不復活）**，因 delete sign tombstone 保留原 `__seq=1000` | 同 seq（1000）、高 seq（1500）、新 key（100）皆成功寫入 |
| 截斷分區 | `TRUNCATE TABLE t PARTITION (p20261202)` | `60.64 ms` | 0 | **成功寫入（復活）**，因重建空 tablet 無舊 seq 紀錄 | 成功寫入 |
| 刪除分區 | `ALTER TABLE t DROP PARTITION p20261203 FORCE` | `62.62 ms` | 分區移除 | 寫入該日期報錯：`no partition for this tuple` | 其餘存活分區（`p20261204`）完全不受影響，低 seq 仍被擋下 |

### 結論與設計影響

1. `TRUNCATE TABLE ... PARTITION(...)` 與 `DROP PARTITION` 皆為純 metadata 操作（約 60 ms），比輕量 `DELETE` 快 2.5 倍以上且不留 tombstone。
2. **注意語法差異**：Doris 截斷分區語法為 `TRUNCATE TABLE <db>.<tbl> PARTITION (<p>)`，而非 `ALTER TABLE ... TRUNCATE PARTITION`。
3. **重播安全**：`TRUNCATE` / `DROP` 會清除舊 sequence 狀態，因此 Retention 只可清理嚴格早於所有消費者安全低水位且超過保留天數的歷史分區。

---

## Spike 5：`log → raw` 套用效能與正確性（100k / 1M）

- **腳本**：[`spikes/spike5_log_to_raw.py`](../../spikes/spike5_log_to_raw.py)
- **方法**：建立與 [schema.md](../schema.md) 第 2、3 節對齊的 `spike5_log`（DUPLICATE KEY + `VARIANT json_payload` + 10 個日分區，8 buckets）與 `spike5_raw_*`（UNIQUE KEY MOW + `LARGEINT __seq`，8 buckets）。以固定種子產生 10 批共 **1,000,200 筆** log（每批 70,000 `I`、10,000 組 `B/U` 含 2,500 筆改 UK、10,000 `D`、20 筆重複 `B/U` 列），以 NDJSON Stream Load 灌入後，執行 schema.md 3.1 的兩段式套用 SQL（`I/U/D` 視窗去重 + `B JOIN U` 改 UK 軟刪除），分別量測 100k 單批與 1M 全量，並與 Python 參考引擎逐項比對（總筆數、有效筆數、軟刪筆數、有效 `SUM(QTY)`、全體 `SUM(QTY)`、精準 128-bit `SUM(__seq)`）。

### 量測結果

- **NDJSON Stream Load 載入 1,000,200 筆（10 批）**：總耗時 **`3.223 s`**（~31 萬筆/秒）。

| 套用範圍 | Step 1 (`I/U/D`) | Step 2 (`B/U` 改 UK) | 總耗時 | 目標總列數 | 有效列 (`__is_deleted=0`) | 軟刪列 (`__is_deleted=1`) | 與 Python 參考引擎比對 |
|---|---:|---:|---:|---:|---:|---:|---|
| 100k 單批（`__batch_id = 1`） | `0.162 s` | `0.133 s` | **`0.295 s`** | 72,500 | 60,000 | 12,500 | **100% 精準一致**（`active_qty_sum = 150305326.3400`，`SUM(__seq) = 14800317256017387268`） |
| 1M 全量（`__batch_id 1..10`） | `0.525 s` | `0.179 s` | **`0.703 s`** | 725,000 | 600,000 | 125,000 | **100% 精準一致**（`active_qty_sum = 1499657356.2100`，`SUM(__seq) = 1558352264835006278249`） |

### 發現的 Schema / SQL 調整

1. **禁止 `__DORIS_` 欄位前綴**：執行 [schema.md](../schema.md) 第 3 節建表時，Doris 4.1.5 拒絕 `__doris_updated_at` 欄位：
   `Disable to create table column with name start with __DORIS_: __DORIS_UPDATED_AT`。
   須將該欄位改名（例如 `__written_at` 或 `__raw_updated_at`）。
2. **`VARIANT` 顯式轉型與 `B JOIN U` 去重**：在 `PARTITION BY` 與 `<>` 比較時應對 `json_payload['...']` 做顯式 `CAST(...)`；且因 `log` 允許重複（at-least-once），Step 2 的 `B JOIN U` 也應加上 `ROW_NUMBER() OVER (PARTITION BY old_uk ORDER BY b.__seq DESC)` 去重，避免重複 log 列造成多餘寫入。

---

## Spike 6：Oracle 10M 筆無 `DBA_*` 切塊（`SAMPLE BLOCK` + `NTILE(32)` + `ROWID`）

- **腳本**：[`spikes/spike6_oracle_chunking.py`](../../spikes/spike6_oracle_chunking.py)
- **方法**：在 `FREEPDB1` 建立 `DSE_SPIKE_OWNER.BIG_HEAP`（10,000,000 筆，`71,269` blocks ≈ `556.8 MB`，`INSERT /*+ APPEND */` 耗時 `5.683 s`，`DBMS_STATS` 耗時 `1.482 s`）以及僅具 `CREATE SESSION` + `SELECT` 權限的 `DSE_SPIKE_READER`（**完全沒有 `DBA_*` 權限**）。以 `DSE_SPIKE_READER` 執行全部查詢與 `EXPLAIN PLAN`。

### 權限確認（`DSE_SPIKE_READER`）

- `ALL_TABLES`：成功回傳 `NUM_ROWS = 10000000`, `BLOCKS = 71269`, `AVG_ROW_LEN = 43`。
- `DBA_TABLES` / `DBA_EXTENTS`：皆失敗，回報 `ORA-00942: table or view "SYS"."DBA_..." does not exist`。

### 掃描與抽樣耗時（10M 筆）

| 查詢 | 抽樣筆數 | 耗時 (s) | 備註 |
|---|---:|---:|---|
| 全表掃描（`SELECT COUNT(*), SUM(val)`） | 10,000,000 | `0.259` | 讀取全部 71,269 blocks（熱快取） |
| `SAMPLE (1) SEED (7)`（列抽樣） | 99,447 | `0.095` | 仍掃描全表 blocks 再過濾列 |
| `SAMPLE BLOCK (5.0) SEED (7)`（目標 50 萬筆） | 504,715 | **`0.008`** | 比全掃快 **32×**、比列抽樣快 **12×** |
| `SAMPLE BLOCK (5.0)` + `NTILE(32) OVER (ORDER BY ROWID)` | 504,715 → 31 個切點 | **`0.097`** | 含 ROWID 排序與視窗分桶 |
| 依序驗證全部 32 個半開 ROWID 區間 | 合計 10,000,000 | `0.135` | 單執行緒串行 32 次範圍查詢 |

### 32 個半開 ROWID 區間分布統計

| 指標 | 數值 |
|---|---:|
| 區間數 | 32（左閉右開，首尾不設界） |
| 32 段筆數加總 | **`10,000,000`**（0 遺漏、0 重疊） |
| 最小值 (`min`) | `15,772` |
| 最大值 (`max`) | `908,136` |
| 平均值 (`mean`) | `312,500.0` |
| 標準差 (`stddev`) | `294,567.4` |
| 變異係數 (`CV = stddev / mean`) | **`0.9426`**（`max / mean = 2.906×`） |

### 執行計畫（`DBMS_XPLAN.DISPLAY`，以 `DSE_SPIKE_READER` 執行）

```text
Plan hash value: 3324371381
--------------------------------------------------
| Id  | Operation                     | Name     |
--------------------------------------------------
|   0 | SELECT STATEMENT              |          |
|   1 |  SORT AGGREGATE               |          |
|*  2 |   FILTER                      |          |
|*  3 |    TABLE ACCESS BY ROWID RANGE| BIG_HEAP |
--------------------------------------------------
Predicate Information (identified by operation id):
   2 - filter(CHARTOROWID(:HI)>CHARTOROWID(:LO))
   3 - access(ROWID>=CHARTOROWID(:LO) AND ROWID<CHARTOROWID(:HI))
```

### 結論與設計影響

1. **無 `DBA_*` 完全可行**：僅靠 `ALL_TABLES` + `SAMPLE BLOCK` + `NTILE` 即可在 0.1 秒內算出正確的 ROWID 切點，且查詢確實走 `TABLE ACCESS BY ROWID RANGE`。
2. **重要發現（切塊偏斜）**：Oracle `SAMPLE BLOCK (p)` 是以連續多 block 區段抽樣，導致相鄰 `NTILE` 桶若落在同一連續抽樣區段內，該塊只含約 `504,715 / 32 ≈ 15,772` 筆，而跨過未抽樣空檔的塊可達 `908,136` 筆（`CV = 0.9426`，最大塊為平均的 `2.91×`）。這實證了 [design.md](../design.md) 第 7.2 節的 **GSS 動態細切／過度切塊（oversplit，例如切出並行數 4–8 倍的初始 split、大塊先發）** 是必要設計；且當來源具備 `DBA_EXTENTS` 權限時應優先選用 `extents` 切法以消除偏斜。

---

## Spike 7：`dse-state-s3` 整合測試（SeaweedFS S3）

- **腳本**：[`spikes/spike7_s3_it.sh`](../../spikes/spike7_s3_it.sh)
- **指令**：載入 `dev/.env` 的 `DSE_S3_ENDPOINT=http://127.0.0.1:19000`、`DSE_S3_BUCKET=dse-state`、`DSE_S3_ACCESS_KEY`、`DSE_S3_SECRET_KEY` 後執行：
  ```sh
  cargo test -p dse-state-s3 --features it -- --nocapture
  ```

### 量測結果

```text
running 6 tests
test partial_results_and_restart ... ok
test memory_conformance ... ok
test concurrent_holders_and_collectors ... ok
test fs_conformance ... ok
test minio ... ok
test interleaved_writers_and_gc ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.44s
```

### 結論

`dse-state-s3` 的完整一致性測試套件（`test minio` 透過 OpenDAL `services::S3` 對接本機 SeaweedFS `4.56`）在無任何修改下 **6/6 全數通過**，list 一致性、token 競爭與 GC 清理均運作正常。

---

## 清理驗證

所有臨時資源已透過 [`spikes/cleanup.sh`](../../spikes/cleanup.sh) 清除並驗證為空：

- **Doris**：`DROP DATABASE IF EXISTS dse_spike FORCE;` → `SHOW DATABASES LIKE 'dse_spike';` 回傳 0 列。
- **Oracle**：`DROP USER DSE_SPIKE_READER CASCADE;` / `DROP USER DSE_SPIKE_OWNER CASCADE;` → `SELECT COUNT(*) AS remaining_dse_spike_users FROM dba_users WHERE username LIKE 'DSE_SPIKE%';` 回傳 **`0`**。
