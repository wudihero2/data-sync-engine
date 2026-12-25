# data-sync-engine 設計

> 2026-12-18 依 [open-questions.md](open-questions.md) 的十次討論整理。括號裡的「Q 數字」是對應的問題編號。

## 0. 名詞

| 名詞 | 意思 |
|---|---|
| 來源（instance） | 一台 Oracle：`MFGA`、`MFGB`、`MES` |
| 來源群組 | 資料相同、可以互相切換的來源：`mfg` = {MFGA, MFGB}、`mes` = {MES}。Doris 表名用群組名 |
| 來源表 | Oracle 上的業務表，例如 `MFG.LOT_HIST` |
| CDC 表 | trigger 寫入的變更表，例如 `MFG.LOT_HIST_CDC` |
| log（bronze） | Doris 第一層：只新增、允許重複 |
| raw（silver） | Doris 第二層：UNIQUE KEY、去重、軟刪除 |
| raw_v | 給使用者的 view：拿掉 metadata 欄位、過濾已刪除的列 |
| 綁定（binding） | 一張目標表目前「從哪個來源、用哪種模式」同步 |
| split | 一個可以獨立執行的工作單位（一段 ROWID、一段號碼、一段水位） |
| shadow | DataInit / 整表時先寫的新表，寫完再原子交換 |

## 1. 來源與綁定

```
DB2 ──CDC 雙寫──▶ MFGA ⇄ MFGB（active-active，資料相同，各自有 trigger 和自己的 sequence）
                  MES（獨立，也有 trigger）
```

- **每張目標表在同一時間只綁定一個來源、一種模式**（Q1、Q2、Q26）：來源是 MFGA、MFGB、MES 其中之一；模式是 CDC、批次增量、批次整表其中之一。
- 換來源或換模式都可以在執行中進行（Q35）：換模式一律走 DataInit；換來源可以用 SwitchSource 的輕量做法，或走 DataInit（第 9 節）。
- 來源掛掉時由人決定是否切換（Q3）。

### 1.1 Oracle 環境（Q4～Q8、Q12～Q14、Q27、Q28、Q42、Q43）

| 項目 | 實際情況 | 設計上的影響 |
|---|---|---|
| RAC、sequence | RAC，`ORDER`，`CACHE` 約 20 | 號碼依拿號順序遞增，但 commit 順序不同，仍然會有缺號 |
| 最長交易 | 可能到 1 小時；**不能掉資料** | 缺號永不放棄（2.2） |
| `SERIAL_ID` 索引 | 有 | 範圍讀取、`MAX()` 都走索引 |
| B / U | row-level trigger，每一列一個號碼，**B 和 U 共用同一個號碼**，B 先處理 | CDC 表的唯一識別是 (`SERIAL_ID`, `OP_TYPE`) |
| UK 更新 | 會發生；每張表都有 PK 或 UK | B 的 UK 和 U 不同時，舊 UK 要軟刪除 |
| `GV$TRANSACTION` | 不能讀 | 無法得知最老的未提交交易，靠缺號追蹤 + Reconcile |
| `DBA_EXTENTS`、`FLASHBACK` | 先假設都不行；`DBMS_PARALLEL_EXECUTE` 也不行 | 切塊預設用抽樣；沒有一致性快照 |
| 統計資料 | 有，但不常更新 | 切塊預設用 block 抽樣，不依賴直方圖 |
| LOB | 先當作沒有 | 第一版不處理 LOB |
| 時區 | 每台可能不同，由使用者填 | 第 1.3 節 |

### 1.2 字典視圖解析（第六次討論）

每個來源第一次連線時，依序試 `DBA_xxx` → `ALL_xxx` → `USER_xxx`，把能用的那一層記下來（快取），主控台的來源頁會顯示目前用的是哪一層。適用於 `EXTENTS`、`TABLES`、`INDEXES`、`IND_COLUMNS`、`TAB_COL_STATISTICS`、`TAB_HISTOGRAMS`、`TAB_PARTITIONS` 等所有字典查詢。

### 1.3 時區（Q14、Q32）

- 每個來源由使用者填 **IANA 時區名稱**（例如 `Asia/Taipei`、`America/Los_Angeles`），不填固定偏移量。
- Oracle 的 `DATE` / `TIMESTAMP` 依來源時區轉成 UTC，Doris 一律存 UTC。
- 夏令時間：秋天撥回的那一小時會出現兩次，無法分辨時取較早的那個並告警；春天跳過的那一小時不會出現。
- CDC 的先後只看 `SERIAL_ID`，不受時區影響；只有批次增量的時間水位會受影響，所以有夏令時間的來源，重疊時間要至少 1 小時。

## 2. CDC：Oracle CDC 表 → log

> 本節以 `SERIAL_ID`（serial）模式為主；來源 CDC 表沒有 `SERIAL_ID` 時改採 time capture 模式（以 `CDC_CREATED_AT` 為主軸、搭配 `cdc_rowid` 去重、結算掃描與時間版對帳），完整規格見 [cdc-time-capture.md](cdc-time-capture.md)。

### 2.1 為什麼不能只讀 `SERIAL_ID > 上次最大值`

交易 A 先拿到 100，交易 B 拿到 101。B 先 commit，A 一小時後才 commit。如果讀到 101 就把點位推到 101，100 就永遠漏掉。另外，rollback 和 RAC 節點重啟時丟掉的 sequence cache 也會造成**永遠補不回來**的缺號，所以「等多久就放棄」無法保證不掉資料。

### 2.2 高水位 + 缺號追蹤（缺號永不放棄）

每張表的 enumerator（架構見 [architecture.md](architecture.md)）記：

- `hw`：讀過的最大 `SERIAL_ID`。
- `holes`：`hw` 以下還沒看到的號碼，以及第一次發現的時間。

每一輪：

```
1. 讀 SERIAL_ID > hw 的列（一次最多 N 筆）
2. 讀 SERIAL_ID IN (holes) 的列           ← 晚 commit 的交易會在這裡出現
3. 寫進 log（見 2.4）
4. 成功後更新狀態：hw = 本批最大號碼；holes 加上本批跳過的號碼、減掉本批補到的號碼
```

- **缺號永不直接放棄**（Q5、Q29）：超過 1 小時（每個來源可以設定）只標成「可疑」，補撈頻率依缺號年齡逐步拉長，超過門檻後每 15 分鐘補撈一次，一直到 CDC 表清掉那段為止。
- 晚 commit 的資料在 commit 後的下一輪（約 5～10 秒內）就會被補到，**不是延遲 1 小時**。
- 缺號很多時，改讀 `SERIAL_ID BETWEEN min(holes) AND hw` 再過濾，用的是同一個索引。

### 2.3 Reconcile（缺號的安全網）

- 每 1～5 分鐘，只針對「還沒確定」的範圍（最老的缺號到目前最新號碼），依號碼區間比對：
  - Oracle：`SELECT FLOOR(SERIAL_ID / 區間大小), COUNT(DISTINCT SERIAL_ID || OP_TYPE) … GROUP BY 1`（走索引）。
  - Doris log：同樣的統計，用 `COUNT(DISTINCT …)`，因為 log 允許重複。
- 對不上的區間整段重抓（重抓會造成 log 重複，這是允許的）。
- 每天另外對一次全天。

### 2.4 寫進 log

- log 是 bronze，**at-least-once，允許重複**（第六、七次討論）。
- label 每次嘗試都不一樣（`{表}_{批次}_{uuid}`），只用來追查問題，**不用來擋重複**。重試就直接重送。
- 2PC 保留，目的是「一批要嘛全部寫入、要嘛完全沒寫入」。
- group commit：每張表設定 `off`（預設）或 `sync`；**不允許 `async`**（Q52）。`sync` 會多等一個合併週期（`group_commit_interval_ms`，實測 1000 ms 時 p50 約 1.05 秒，版本數成長減少約 8.7 倍）。
  - `sync` 模式下 **Doris 不接受自訂 label**（實測錯誤：`label and group_commit can't be set at the same time`），所以不送 label header，追查用的 id 只寫進 `__label` 欄位。
  - **2PC 和 group commit 不能同時用**：Doris 不會報錯，而是默默關掉 group commit。所以由設定檢查直接禁止這個組合；開 `sync` 的表不用 2PC。

### 2.5 批次大小與退避（Q54）

適用於寫進 log、套用到 raw、批次模式寫進 raw：

- **觸發（先到先做）：** 累積到 `max_rows`（預設 1 萬筆，AIMD 上限為預設的 5 倍即 5 萬筆）或 `max_bytes`（預設 64 MiB），或距離上次寫入超過 `max_wait`（預設 2 秒，可透過單表設定 `max_wait_ms`（200 ms～60 秒）或全域環境變數 `DSE_PIPELINE_MAX_WAIT_MS` 覆寫；優先順序為單表設定 > 全域環境變數 > 預設 2 秒）。
- **合併：** 多個小批次合併成一次寫入；套用到 raw 時一次處理一段 `__batch_id` 範圍。
- **記憶體不足時退避（AIMD）：** Doris 回報 `MEM_LIMIT_EXCEEDED` 或引擎自己記憶體超過門檻 → 批次大小減半重試；連續成功後每次加回 10%，最多到上限；減到下限仍失敗 → 告警並暫停那張表。

### 2.6 輪詢間隔與變更偵測（Q51、Q55）

- **預設：** 每張表照自己的輪詢間隔拉，間隔依活躍度自動調整（有資料就縮短到最短間隔，連續沒資料就逐步拉長到最長間隔）；最短 / 最長間隔可以在主控台動態修改，不用重啟。
- **變更偵測（change probe，預設關閉，每個來源可以開啟）：** 每 2～5 秒對整個來源只跑一條查詢：
  ```sql
  SELECT 'T1', MAX(SERIAL_ID) FROM CDC_T1
  UNION ALL SELECT 'T2', MAX(SERIAL_ID) FROM CDC_T2 …
  ```
  每一段走 `INDEX FULL SCAN (MIN/MAX)`，只讀 1～2 個 block。只有最大號碼變了的表才真正去拉資料。表很多時拆成幾段查詢。

### 2.7 CDC 也能平行

- 每一輪，enumerator 算出新的號碼區間 `(hw, MAX(SERIAL_ID)]`。量小（pipeline 預設少於 20 萬筆，`parallel_split_threshold`）就自己讀；量大（例如停機後積壓）就切成多段 split（預設每段 2 萬筆，`parallel_split_size`），交給多個 reader 平行讀。
- 平行不會出錯：log 只會新增；套用到 raw 時靠 `__seq` 決定新舊，跟寫入順序無關。

## 3. log 層（bronze）

- 一張來源表對一張 log 表，例如 `log.mfg__mfg_lot_hist`。
- 欄位：固定的 metadata 欄位 + `json_payload VARIANT`（整列來源欄位）；可以設定另外展開成一般欄位，或排除某些欄位。
- DUPLICATE KEY 表，依 `CDC_CREATED_AT`（UTC）的日期採每日 `AUTO PARTITION`（明確不啟用 `dynamic_partition`，避免補抓舊資料或 Replay 時被分區視窗拒寫）。
- 保留與清除由 Purge 工作處理（預設 `drop_partition`），見第 11 節。
- DDL 見 [schema.md](schema.md)。

## 4. `__seq`：決定新舊的順序值

### 4.1 格式（第二、三、五次討論）

`__seq` 用 `LARGEINT`（128 位元有號），由三段組成：

```
__seq = 世代 (31 位元可用) × 2^96 + 順序值 (64 位元) × 2^32 + 子順序 (32 位元)
```

| 寫入來源 | 順序值 | 子順序 |
|---|---|---|
| CDC（serial） | `SERIAL_ID` | `B` = 0、`U` = 1；`I`、`D` = 0 |
| CDC（time capture） | 有 `CDC_SCN` 時為 SCN，否則為 `CDC_CREATED_AT` 微秒（詳見 [cdc-time-capture.md](cdc-time-capture.md)） | `B` = 0、`U` = 1；`I`、`D` = 0 |
| 批次增量 | `seq_column` 換成整數（時間 → 微秒；數字 → 原值） | 0 |
| 整表 / DataInit 的快照 | 0 | 0 |

- **世代只在 SwitchSource 的輕量做法時加 1**（第 9 節）：新來源的號碼和舊的無法比較，加 1 之後，新來源的所有變更一定比舊的新。DataInit 會建新表，舊的 `__seq` 隨舊表換掉，所以不需要加 1。
- 世代只增不減。
- **容量：** 世代約 21 億次；`SERIAL_ID` 到 9.2×10^18；微秒時間可以用到西元 29 萬年，實務上不會用完。
- **`seq_column` 的限制：** 負數加偏移量；小數乘固定倍數取整；超過 18 位數的 `NUMBER` 在設定時拒絕；字串不能當 `seq_column`。
- **已驗證（stage 0 第 1 項）：** Doris 4.1.5 的 sequence column 可以用 `LARGEINT`，2^64 以上、接近 2^126 的值都能正確比較；`__seq` 相同時，後寫入的勝出。正式採用 `LARGEINT`；`BIGINT` 版本只保留在程式裡備用。

### 4.2 為什麼 B 和 U 要分子順序

同一列被更新、但 UK 沒變時，B 和 U 落在同一個 key，而且 `SERIAL_ID` 一樣。沒有子順序的話，兩筆的 `__seq` 相同，結果不確定。加上子順序後，U 一定比 B 新。

## 5. 套用：log → raw（在 Doris 內部）

- 用 `INSERT INTO raw … SELECT … FROM log WHERE __batch_id BETWEEN a AND b` 在 Doris 內部完成，不經過引擎。這是 Doris Sink 提供的能力（`apply_log_to_raw`）。
- 用 `__batch_id` 範圍決定套用到哪，而不是 `SERIAL_ID`：晚到的缺號資料會寫在後面的批次，所以不會被跳過。
- 規則：

| `OP_TYPE` | 寫到 raw |
|---|---|
| `I`、`U` | upsert 整列，`__is_deleted = 0` |
| `D` | upsert 整列（`:old` 的值），`__is_deleted = 1` |
| `B` | UK 和同號碼的 `U` 一樣 → 忽略（會被 U 蓋過）；**UK 不同 → 舊 UK 那一列軟刪除** |

- 同一段批次裡同一個 key 有多筆時，只取 `__seq` 最大的那筆；跨批次則交給 Doris 的 sequence column 判斷。
- raw 的 `__write_id`（Q44）：每次寫入產生一個新的雪花形 ID，不需要回查舊值；套用時由 applier 先保留一段毫秒範圍，再於 Doris SQL 內以 `ROW_NUMBER` 展開產生（每毫秒 4,096 個序號）。
- 型別轉換：`json_payload` 依 raw 欄位型別 `CAST`，規則在建表時依 Oracle 型別產生。

## 6. 批次增量（Q17、Q41）

- 設定：水位欄位、`seq_column`（**必填**，預設等於水位欄位）、重疊時間、安全緩衝。
- 每一輪：
  1. 讀水位 W。
  2. 拉 `欄位 > W − 重疊時間` 且 `<= Oracle 目前時間 − 安全緩衝`；量大時切成多個 split 平行讀。
  3. **直接寫進 raw**（不寫 log），`__seq` 由 `seq_column` 算出。重疊區間重抓到的舊資料不會蓋掉新的。
  4. 更新 W。
- 限制：看不到刪除（Oracle `DELETE` 不會改到水位欄位）。不加 trigger、不改 app、不用 LogMiner／Flashback 的前提下，用兩個方法補（2026-12-25 使用者決定）：
  1. **key reconcile（刪除修復，`key_reconcile` 作業，每表設定 `key_reconcile.enabled`，預設關閉、只限 batch_incr）**：只讀 PK index，不讀表。每次只比一個「滾動切片」（預設每個循環切 7 片，每晚一片，一週掃完一次 PK）。每段鍵範圍兩邊各算 `COUNT(*)` 與正規化 key 的 MD5 64 位元加總（正規化規則同 DQ 的 `normalize.rs`）：Oracle 用 PK index 的 range scan，Doris 只看 `is_deleted = 0` 的 key。不一樣的範圍依 Doris 給的切點再切成 16 段、逐層往下（每層、每輪都有上限），直到一段不超過 2,048 個 key，才把兩邊的 key 撈出來比。raw 有、Oracle 沒有的 key，寫入前**再到 Oracle 用 PK 查一次**（bind bucket 16/64/256），仍不存在才軟刪除（`is_deleted = 1`、`deleted_at`、`seq = 原 seq + 1`、`mode = 'key_repair'`），經過寫入閘門的共享名額。寫入只比對讀到的 `seq`，所以同時被 batch_incr 寫進的新版本不會被刪，之後才寫進的新版本也會因 `seq` 較大而勝出。候選數超過比例或上限時觸發大量刪除防護（`DSE-017`），整批不修、建議跑 Full。只做軟刪除，不提供硬刪除。Oracle 有、raw 沒有的 key 只回報。細節見 `crates/dse-dq/src/keyrecon` 與 runbook 第 9 節。
  2. **定期批次整表（Full）**：重建整張 raw，同時修正刪除與其他漂移。建議組合：每晚 key reconcile + 每週 Full。
- 水位／`seq_column` 欄位型別（2026-12-24，GC-04）：
  - `DATE`／`TIMESTAMP*`：位置是 UTC 毫秒，視窗上限是 Oracle 目前時間 − 安全緩衝；`__seq` 的順序值存**微秒**（`dse_engine::jobs::seq_order`）。以前存「毫秒 × 1000」；同一個值的新順序值不會比舊的小，而且兩種都是單調的，所以 raw 裡的舊列和新寫入的先後不會反過來（只有「比較舊的值在同一毫秒內、晚於比較新的值寫入」才會，BatchIncr 在同一個 lease 下讀的都是來源當下的值，不會發生），不需要分版本。
  - 精確數字 `NUMBER(p ≤ 18, s)`：位置是「值 × 10^s」的整數；視窗上限是 `MAX(水位) × 10^s`（`SELECT MAX(wm) * :1`）；條件是 `wm > :1 / :2 AND wm <= :3 / :4`（除數 10^s 也綁定，Oracle `NUMBER` 除以 10 的次方是精確的，運算在綁定值那一側，索引照用）。`__seq` 順序值 = 值 × 10^s + 10^18（負數也保持順序，最大 2×10^18 < 2^63）。重疊用表的 `tuning.incr_overlap_units`（單位是最後一位數，≥ 1；job 的 `BatchIncrParams.overlap_units` 可以覆寫）。
  - 數字水位的晚 commit 規則（2026-12-25，GC-04 review）：數字水位沒有時鐘，也就沒有安全緩衝。兩個 session 各拿到 100 和 101，101 先 commit，這一輪讀到 `MAX = 101` 後 100 才 commit，下一輪如果只從 101 往上讀，100 就**永遠**抓不到（只能等整表修正）。所以**數字水位的表一定要設 `tuning.incr_overlap_units`**，大小要**大於**「可能晚 commit 的最大值差距」（下界不含：下一輪讀 `(W − overlap, …]`，差距 d 的列需要 overlap > d）：序列（sequence）餵的 ID 差距最多約「同時寫入的 session 數 × sequence cache 大小」減 1，所以設成這個乘積即可（例如 20 個 session、`CACHE 20` → 400）；應用程式自己遞增的版本號，看同時進行的交易最多會讓值差多少。沒設就拒絕執行（`runners::numeric_incr_overlap`，在組 `BatchIncrConfig` 時、讀來源之前，BatchIncr 和 DataInit 都一樣），錯誤訊息會說明規則。設成 0 也拒絕。真的不要重疊（例如值由單一 session 依 commit 順序產生），要設 `accept_late_commit_risk = true`：identity 等級，需要雙人覆核，寫進稽核，`dse_table_late_commit_risk_accepted` gauge 會顯示 1，執行時記警告。重疊越大每輪重讀越多列（重讀的列 `__seq` 相同，不會改變結果，只增加讀取量）。
  - 每一輪的讀法（round shape，2026-12-25）：看來源表在水位欄位上有沒有「第一個欄位就是水位欄位」的索引。bootstrap 讀表的字典資料時判斷一次（`BootstrapReport::watermark_indexed`，存在 `TableEntry`），不是每輪查；之後 DBA 加了索引，要等下一次 bootstrap（設定變更或 worker 重啟）才會改用索引的讀法。每一輪開始時會用 info 記下選了哪一種、為什麼（`BatchIncr round shape`）。
    - **有索引（`range_splits`，原本的讀法）**：先取上限（數字：`SELECT MAX(wm) * :1`，走索引 MIN/MAX，約 2 個 buffer get；時間：`now − 安全緩衝`，不查 Oracle），再把 `(W − overlap, 上限]` 切成最多 `target_splits` 段，每段一個索引範圍掃描。
    - **沒有索引（`single_read`）**：每一段都會全表掃描（20 萬列的實測：MAX＋8 段 = 9 次全表掃描，29,522 buffer gets、42.7 ms CPU），所以整輪只下**一個**查詢。數字水位只給下界 `wm > :1 / :2`（上界綁 18 位數的極限值，等於沒有），**不查 MAX**，新的 W = max(舊 W, 這次讀到的最大值)；什麼都沒讀到就維持舊 W，絕不會變成下界。實測 3,274 buffer gets、4.6 ms，等於讀一次表。時間水位仍保留上界 `now − 安全緩衝`（是綁定值，不是查詢），新的 W 就是這個上界，和有索引時一樣：拿掉它等於拿掉安全緩衝，晚 commit 的保護會變弱，而且未來時間的列會把 W 推到未來。
    - 正確性：一個查詢就是一個一致的快照，沒讀到而值又 ≤ 新 W 的列，一定是讀的當下還沒 commit 的交易，也就是上面「晚 commit」的情況，差距的上限和用 MAX 時一樣（同一時刻在途的值），所以重疊規則不變（`scenario_k4b`）。注意：如果把一輪拆成好幾個查詢再取讀到的最大值就**不**成立（每段是不同的快照，可能漏掉比文件規則更大的差距），所以多段讀法一定要先固定上限（MAX）。ROWID 切塊目前不做。
    - 串流：不論哪種讀法，Oracle 端都一批一批（`batch_size` 列）送進有上限的 channel，引擎端每累積 `max_rows` 列或 `max_bytes` 位元組（表的 tuning，預設 worker 的批次列數和 64 MiB）就寫一次 raw，所以第一輪的大視窗不會整個放在記憶體裡。重寫同一列 `__seq` 相同，中途失敗重跑不會改變結果（W 只在整輪寫完後才前進）。
    - 長時間的一輪（review rv-incr #3，2026-12-25）：一輪可以比 lease TTL（預設 30 s）久。整輪期間背景續租表的 enumerator lease（TTL/3），讀 split 的 handler 執行時也每 min(lease_ttl, slot_ttl)/3 續租 split lease 和 Oracle／Doris 併發 slot；否則 `complete` 會 `StaleToken`、W 不前進、下一輪重讀整個視窗（沒索引的表就是一直全表掃描），別的 worker 也可能同時跑同一張表（`scenario_k4c`）。
    - 單次讀取的 W 只取**完成的那次嘗試**讀到的最大值；失敗後重試的嘗試讀到的值不算（rv-incr #6，`scenario_k4d`）。
    - 失去 lease 就停（rv-incr2 minor，2026-12-26）：背景續租失敗（別的 worker 可能已經接手這張表），一輪在下一個 split 開始前、下一次 flush 寫入前就停，回 `StaleToken`，也不存 checkpoint（W 不動），不會把剩下的視窗讀完寫完（`scenario_k4e`）。
    - 手動視窗（BatchIncr 參數 `lower_bound`／`upper_bound`，rv-incr #1）：單位是水位位置，時間水位是 RFC 3339 或 epoch ms，數字水位只收整數（值 × 10^scale），字串會被拒絕。沒給 `upper_bound` 時上限和排程的一輪一樣（數字：有索引查 MAX、沒索引不設上限；時間：`now − 安全緩衝`），不是牆上時鐘。視窗起點 ≤ W 時才會推進 W。
    - 帶時區的時間水位（`TIMESTAMP WITH [LOCAL] TIME ZONE`，rv-incr #2）用 UTC 比較：`SYS_EXTRACT_UTC(wm) > :1`／`wm > CAST(FROM_TZ(:1, 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)`，綁 UTC（LTZ 一定要 CAST：直接和 `FROM_TZ` 的 TSTZ 值比較時 Oracle 會逐列轉換欄位、改成全表掃描，實測 2 萬列每次 378 gets，CAST 後 4 gets；time capture 的 CDC 讀取和 purge 用同一個述詞，一起修正）；不帶時區的 `DATE`／`TIMESTAMP` 才綁來源時區的牆上時間。以前一律綁來源時區，秋天回撥時下界的牆上時間會晚於上界，整個視窗是空的而 W 照樣前進。
    - 索引判斷不算 INVISIBLE 的索引（優化器不用它，rv-incr #7）。
  - 拒絕（bootstrap 讀到 Oracle 型別時，`TableSchema::with_watermark`）：字串（`VARCHAR2` 等）、浮點數、超過 18 位數或負 scale 的 `NUMBER`。
- 有日光節約的來源（2026-12-24，GC-03）：不帶時區的 `DATE`／`TIMESTAMP` 水位，秋天回撥那一小時的值會換成較早的瞬間，所以每一輪的重疊時間必須 ≥ 3600 s（`runners::check_incr_dst_overlap`，在組 `BatchIncrConfig` 時檢查，DataInit 也一樣）；不夠就拒絕並說明。真的要用較短的重疊，要設 `accept_dst_fallback_risk = true`（identity 等級，需要雙人覆核，和 time capture 共用同一個旗標；batch_incr 表用 `dse tables identity-change <name> --set accept_dst_fallback_risk=true` 設定，CDC 表仍走 `cdc-capture`），設了會記警告。帶時區的欄位、數字水位、沒有日光節約的時區不受影響。

## 7. 批次整表與切塊

### 7.1 流程

```
1. 規劃：選切塊方法、算切點，產生 N 個 split
2. 各 split 平行讀 → 寫進 raw 的 shadow 表（快照的 __seq 順序值 = 0）
3. 收尾：各 split 筆數加總和 shadow 表比對（只檢查有沒有寫完整，不是資料對帳）
4. 原子交換：ALTER TABLE raw.X REPLACE WITH TABLE X__shadow PROPERTIES ('swap' = 'true')
5. 交換後舊表變成 X__shadow，當備份保留 N 小時（可設定），期間可一鍵換回，之後自動刪除
```

- Oracle 已經刪掉的列，整表後直接消失，不保留成軟刪除（Q16）。
- 沒有 `FLASHBACK`，所以快照不是同一個時間點（Q31）：每一列都是抓的過程中某個時間點的真實值；抓的過程中 ROWID 或 UK 被改掉的少數列，可能漏掉或抓兩次（重複會去重）。下一次整表會修正。

### 7.2 切塊方式

**自動選軸（已實作，`planner::auto_heap_axis`）**：一般 heap 表預設用 ROWID 切塊（`extents` 方法永遠用 ROWID，CF 規則只套用在 `sample_block`）（`WHERE ROWID >= :lo AND ROWID < :hi`，執行計畫是 `TABLE ACCESS BY ROWID RANGE`，只連續讀這段 block，不經過 index，每個 block 只讀一次）。只有同時符合下列全部條件才自動改用 index 切塊（`WHERE k >= :lo AND k < :hi`），任何一項不確定就用 ROWID：

- 不是分區表（分區表一律 ROWID：表層級的統計說不出每個分區裡資料的實體順序，local index 在表層級也沒有 `CLUSTERING_FACTOR`）。
- 表統計齊全：`NUM_ROWS`、`BLOCKS`（大於 0）、`LAST_ANALYZED` 都有，而且 `LAST_ANALYZED` 距今不超過 `AUTO_AXIS_MAX_STATS_AGE_DAYS`（30 天）。缺少或過舊就用 ROWID。
- 有單欄位的 PK / UK index，第一欄是 NUMBER / DATE / TIMESTAMP，且 `ALL_INDEXES.CLUSTERING_FACTOR` 有值並且 `<= 2 x BLOCKS`（常數 `AUTO_INDEX_CF_MAX_BLOCKS_RATIO_X100` = 200），代表資料大致依 index 順序存放。多個符合時 PK 優先，再比 CF 小的。複合 key、非唯一 index、字串欄位都不自動採用。

不需要 DBA 權限（只讀 `ALL_TABLES` / `ALL_INDEXES`，用 bind 變數）。IOT、view 一律 index；使用者指定欄位（`force_index_column`）永遠優先。選到的軸和原因會用 `tracing::info!`（"chunk axis selected"）記在 log 裡。目前只看表的統計時間，不看 index 自己的 `LAST_ANALYZED`，也不看 `ALL_TAB_MODIFICATIONS`，所以統計在 30 天內但資料已大量改動時，仍可能誤判；誤判只影響切塊效率，不影響正確性（兩種軸都保證左閉右開、不重疊、不遺漏）。

選 index 時看 PK / UK 的第一個欄位（數字或日期優先）、值的分佈，以及 `CLUSTERING_FACTOR` 是否接近表的 `BLOCKS`（越接近，用 index 切越好）。

兩種切法的共同規則：

- 區間「左閉右開」，第一塊和最後一塊不設邊界，保證不重疊、不遺漏。
- index 切塊另外多一塊 `k IS NULL`。
- 分區表每個分區各自切。
- 執行時用 GSS 動態細切（大塊先發，尾端切小），吸收切點不準造成的大小差異，做法見下方「GSS 怎麼運作」。
- **要過度切分**：實測 `sample_block` 切 32 塊時，各塊大小差異很大（CV 0.94，最大塊是平均的 2.9 倍），所以切點數要是 reader 數的 4～8 倍，再配合 GSS。有 `DBA_EXTENTS` 時改用 `extents`。

#### GSS 怎麼運作（`crates/dse-engine/src/gss.rs`）

快照（DataInit 的 CDC 快照、BatchIncr 表的 DataInit 快照，以及 Full 工作）由同一個 process 裡的 `parallelism` 個寫入工作一起讀，所以排程器是這個 process 內的一個 `GssScheduler`，每次交接都在同一把 mutex 的臨界區內完成，不寫進 StateStore。細切狀態不持久化，所以不需要跨 pod 的交接協定，也沒有「已持久化的 split 被縮小」這種狀態要恢復。Full 與 BatchIncr 表的 DataInit 快照會持久化「已讀完的範圍」（`dse_engine::snapshot_resume`）：每個表在 `StateStore` 有一筆與檢查點分開的紀錄（鍵 `{table}.snapshot-progress`，用表維護租約的 fencing token 原樣寫入，不遞增 `config_version`；紀錄的 token 比自己大就在動 shadow 前以 `StaleToken` 停止，執行中進度寫入被拒也停止工作），內容是 `job_id`、該工作的 split 計畫，以及每個 split 已讀完的合併區段（ROWID 或整數鍵的半開區間；其他種類的 split 只會整段完成）。一塊的每次 Stream Load 都確認後才寫入它的區段。有上限（512 個 split、1024 個區段、256 KiB），超過就不寫（之後只會多讀）。同一 `job_id` 重試時，若紀錄未完成，且 shadow 的標記與紀錄中的 shadow generation 相同（`SwapTarget::prepare_shadow_for_job`，Doris 用表註解 `dse-snapshot-job:{table}:{generation}`；每次重建 shadow 都先產生新的 generation 再寫進標記，之後才規劃、存紀錄，所以中途任何當機或失敗都只會留下不相符的一對，下次整個重讀），就保留 shadow，只排程計畫中未讀的區段（`GssScheduler::with_roots`，片段帶所屬 split 的 id）；換表前的筆數檢查把保留下來的列數算進去；BatchIncr DataInit 用第一次記下的水位 W 與這次新讀的 W 中較小者。否則重建 shadow、重新規劃，並以新計畫覆寫舊紀錄（被放棄的工作的進度就此刪除）。換表後紀錄改寫成 `finished` 墓碑。沒讀完的片段在重試時整段重讀，重寫的列同鍵同 `__seq`，由 UNIQUE KEY 合併。CDC 表的 DataInit 快照不續跑：它的切點 P 和追平綁在單次快照上，process 掛掉時整個快照重來。Full 和 BatchIncr 表的 DataInit 快照走 `FullJob::run_all_chunks` → `ReaderRuntime::drain_pieces`：reader 數取 `parallelism`，再以該來源的 `oracle:{source}` 名額上限封頂；每個 reader 讀一塊時持有一個 Doris 名額，Oracle 名額只取一層：來源自己會取（worker 的 bounded source 每個語句都取 `oracle:{source}` 並續約，`EngineSource::gates_oracle_slots`）時 reader 不再取，否則由 reader 取（否則 reader 數等於上限時，每個 reader 都持有一個名額又在等第二個，要等到名額 TTL 才動）；reader 持有的名額每 TTL/3 續約一次，drain 被丟棄（逾時、task 中止）時立刻釋放；每一段以 `load_rows` 列為單位串流寫入 shadow（Stream Load 標籤 `{table}_full_{piece}_s{step}_c{chunk}_a{attempt}`），記憶體約為 reader 數 × `load_rows`；每塊最多重試 `split_attempts` 次（指數退避），`InvalidInput` 立即失敗，關機在下一段之前就停；等不到名額時最多等 `max_waits` 次，若還有其他 reader 在讀就退出（剩下的由它們讀完，含細切），否則整個工作失敗（「no reader slot」）；任何失敗都讓其他 reader 在下一段前停下並釋放名額。只有排程器裡所有塊都讀完才交換 shadow（fix-jobs 的保證不變）。快照不再經過 WorkQueue，所以 BatchIncr DataInit 追趕回合的佇列裡只有它自己的視窗 split。

1. **大塊先發**：無法細切的 split（有一端不設邊界、字串或日期鍵、`IS NULL` 塊、跨兩個 data object 的 ROWID）最先發，因為之後沒人能分擔；其餘依估計筆數由大到小，再依區間寬度。
2. **分段讀（step）**：可細切的 split 不用一條 SQL 讀完，而是依序讀相連的半開區間 `[cur, cur + step)`，每段一條 SQL 讀到底（每塊預設 8 段）。各段剛好拼成整塊。用的是原本的快照 SQL 形狀（`ROWID >= CHARTOROWID(:1) AND ROWID < CHARTOROWID(:2)`、`k >= :1 AND k < :2`），只換綁定值，沒有新的 SQL。
   - 為什麼要分段而不是「讀到某個 ROWID 就停」：ROWID range scan 依 extent map 的順序回傳，不保證依 ROWID 排序，單條 SQL 中途停在某個 ROWID 可能漏列。分段後，切點永遠在段的邊界，不需要任何回傳順序。
3. **尾端細切**：沒有待發的 split 時，閒下來的 reader 向排程器要工作，排程器挑「剩下估計筆數最多」的進行中 split，把它尚未讀的後半段 `[cut, upper)` 交給這個 reader，原 reader 的上界縮成 `cut`。`cut` 取剩餘區間中點，且不小於正在讀的那一段的終點，所以原 reader 已經發出的 SQL 不會跨過切點：`[lower, cut)` 的每一列由原 reader 讀，`[cut, upper)` 的每一列由接手者讀，不重複也不遺漏。縮界、建新塊、計數都在同一個臨界區內完成。
4. **切點怎麼算（不讀表）**：
   - ROWID：解出 extended ROWID 的 data object、相對檔號、block 號（`dse_core::rowid`，Oracle base64 字母順序），把 `檔號 × 2^22 + block` 當成線性 block 號，在兩端之間取中點，切點是該 block 的第 0 列（`block_start`）。這個 ROWID 不大於該 block 的任何一列，所以是合法的半開邊界；block 不屬於這張表也沒關係，range scan 只是在那裡找不到列。只有上下界同一個 data object（同一分區）才切。
   - 整數 index：切點是鍵值本身，原 reader 讀 `k < :cut`，接手者讀 `k >= :cut`，重複鍵一定落在同一邊。只對 IOT 的 PK 第一個欄位開放（range scan 便宜）；view、次要 index 或使用者指定欄位每段都可能掃整張表，所以不切。
5. **上限**：要有空閒 reader 且沒有待發的 split；接手者估計至少 `2 × fetch 批次` 筆；同一塊最多連續切 3 層（最多 8 塊）；整個快照最多 `4 × reader 數` 次細切。每塊最多 8 段（重試時重讀一次），所以一次快照的 SQL 數最多 `(split 數 + 細切次數) × 8`，測試有檢查。
6. **重試**：某塊失敗時從它的下界重讀到它「目前的」上界，已經切走的部分不受影響；重讀的列用相同鍵和序號覆寫（和原本一樣是 at-least-once，套用後無重複）。
7. **可觀測性**：`dse_gss_subdivisions_total`、`dse_gss_steps_total`、`dse_gss_pieces_in_flight`，每次細切一行 info 日誌，快照結束時日誌記 split 數、細切次數、SQL 數。`DSE_PIPELINE_SNAPSHOT_GSS=false` 可關掉分段和細切（只保留大塊先發）。見 runbook 1.4。

和 7.1 一樣，沒有 `FLASHBACK`：分段讓一塊變成多條 SQL，但整個快照本來就不是同一個時間點，讀取期間 ROWID 被改掉的少數列由 CDC 追趕或下一次整表修正，風險不變。

### 7.3 怎麼算切點（第七次討論）

| 選項 | 怎麼做 | 優點 | 缺點 |
|---|---|---|---|
| `sample_block`（**預設**） | `SAMPLE BLOCK (p)`，預設抽到約 20 萬筆（`DEFAULT_SAMPLE_TARGET_ROWS = 200_000`，p = 目標筆數 / `NUM_ROWS` × 100，最多 100），再用 `NTILE` 取切點；切塊數依表筆數自動調整（每塊目標 200 萬筆，8～512 塊） | 秒到分鐘級，不需要特別權限 | 近似值；同一 block 裡的資料相似，分佈可能偏 |
| `extents` | 讀 `DBA_EXTENTS`，依 extent 精準算 ROWID 範圍（ora2doris 的做法） | 最精準、最快，不讀表 | 需要權限；只適用 ROWID 切塊 |
| `histogram` | 用 `DBA_TAB_HISTOGRAMS` 的端點值當切點 | 不讀表 | 要有直方圖、統計要新；只適用 index 切塊 |
| `index_ffs` | `/*+ INDEX_FFS */` 掃整個 index 算 `NTILE` | 精準，不讀表 | 要讀完整個 index |

```sql
-- sample_block，切 100 塊（k 可以是 ROWID 或 index 欄位）
SELECT MIN(k) FROM (
  SELECT k, NTILE(100) OVER (ORDER BY k) nt FROM t SAMPLE BLOCK (:p) SEED (7)
) GROUP BY nt ORDER BY 1;
```

> 注意：不要用 `SAMPLE (p)`（列抽樣）。它還是會把整張表讀過一遍，只是少回傳，跟整表掃描差不多慢。

## 8. DataInit（建新表、原子交換，使用者查詢不中斷）

三種模式共用。**不改世代**（建新表，舊的 `__seq` 隨舊表換掉）。

### 8.1 目標是 CDC

```
1. 開始抓快照「之前」記下 P = 低水位（最小缺號 − 1；沒有缺號就是 hw）
2. CdcStream 從頭到尾不中斷：持續寫 log，也持續套用到現在的 raw
3. 整表寫進 shadow（__seq 順序值 = 0）
4. 追趕：DataInit 將 log 裡 SERIAL_ID > P 的變更套用到 shadow
5. 交換：**寫入閘門**（見 8.4）擋下並等完所有寫入 raw.X 的動作 → DataInit 最後追趕 shadow → 原子交換（swap = true）→ 打開閘門，CDC 繼續套用到新的 raw
6. 倒退重播：把交換前 N 分鐘（預設 30 分鐘，可設定，Q48）的 log 批次再套用一次到新的 raw
7. 舊表（交換後的 X__shadow）保留 N 小時，可一鍵換回
```

**為什麼不會掉資料：**

- `SERIAL_ID <= P` 的變更都在抓快照之前就已經 commit，一定在快照裡，或已經被之後的變更蓋過。
- 可能不在快照裡的變更（快照開始後才 commit 的、晚 commit 的長交易），號碼都一定 > P，而且 CDC 從未中斷，所以都在 log 裡。
- 所有 > P 的變更照 `__seq` 套用，同一個 key 最後留下的一定是號碼最大的那次變更；`D` 會變成軟刪除；B / U 改 UK 也照 `__seq` 處理。
- 寫入閘門保證交換當下沒有任何寫入在進行；第 6 步的倒退重播是第二道保險（套用是冪等的）。
- **這些由測試保證，不在執行時做對帳**（見 [roadmap.md](roadmap.md) 的情境測試與隨機測試）。

DataInit（CDC）期間 Doris 另行套用 shadow 追趕批次。同一張表的重建、清除和串流重新設定由表級維護租約序列化，同時進行 DataInit 的表數量由並行上限控制（預設 2 張，Q45）。

### 8.2 目標是批次增量

```
1. 抓整表「之前」從 Oracle 讀 MAX(水位欄位) 存成 W
2. 舊的 raw 照常跑增量（不中斷）
3. 整表寫進 shadow
4. 用 W − 重疊時間 對 shadow 跑一次增量（追趕）
5. 寫入閘門擋下並等完所有寫入 → 原子交換 → 打開閘門；之後從 `W − 重疊時間` 繼續跑增量（重疊區間等於倒退重播）；舊表保留 N 小時
```

### 8.3 目標是批次整表

就是跑一次第 7 節的批次整表（交換同樣要經過寫入閘門）。

### 8.4 寫入閘門（2026-12-18，依 stage 0 實測新增）

實測 Doris 4.1.5（[spikes/stage0.md](spikes/stage0.md) 第 3 項）：

- 原子交換本身沒問題：耗時 53～121 ms，讀取端沒有報錯，`raw_v` 這類 view 會**跟著表名**指到新表，sequence column 也保留。
- 但交換當下**正在進行的寫入會出事**：
  - 進行中的 `INSERT … SELECT` 會寫進交換後的**舊表**。
  - 進行中的 Stream Load 會回傳成功（`VISIBLE`），**但資料在新舊兩張表都找不到**，也就是默默遺失。

所以每張 raw 表都有一個寫入閘門（`ConcurrencyLimiter` 的一個 scope，`table:{name}:write`）：

- 所有寫入 raw.X 的動作（log → raw 套用、BatchIncr、Replay、Full 的收尾）都要先拿共享名額，寫完才放。
- 交換時要拿獨佔：先關閘門不再發新名額 → 等所有共享名額歸還（drain）→ 交換 → 打開閘門。
- 等待逾時就放棄這次交換並告警，不硬換。
- 倒退重播（CDC）或重疊區間（增量）保留，當作第二道保險。

**名額續約與受保護的提交（2026-12-18 起）**

- 名額有 TTL。持有共享名額、獨佔名額或交換租約（`table:{name}:write:swap`）的期間，背景每 TTL/3 續約一次，排空等待中也照樣續約；放掉名額時續約跟著停。
- 續約失敗代表名額可能已經過期、被別人拿走，這時把該名額的 `WriteGuard` 標成失效（lost）。之後的寫入一律以 `StaleToken` 結束，不再送出任何 SQL。
- log → raw 套用（CDC）：送出套用 SQL 前先檢查 guard；失效就不套用，`applied_batch_id` 不前進，下一輪重新拿名額再套。
- 直接寫 raw（BatchIncr、Replay、Full、DataInit 快照）走兩階段 Stream Load：先 load，**commit 前**再檢查一次 guard，失效就 abort 這個交易（`SHOW TRANSACTION` 會是 `ABORTED`），資料不會出現。這條路徑有 Doris 整合測試（`crates/dse-sink-doris/tests/guard_it.rs`）在 load 進行中讓續約失敗，確認交易被 abort、沒有任何列可見。
- 限制：檢查發生在送出 commit 之前，送出之後才失去名額的情況擋不住；已經在 Doris 執行中的 SQL 也不會被中斷。這兩種情況靠 CDC 倒退重播與增量重疊區間補救。

## 9. SwitchSource（例如 MFGA → MFGB）

MFGA 和 MFGB 資料一樣、各自有 trigger，但號碼是各自的 sequence，不能互相比較（Q37）。

| 做法 | 步驟 | 什麼時候用 |
|---|---|---|
| **輕量** | 1. 停止從舊來源拉；2. **世代 + 1**；3. 在新來源用 `SERIAL_ID` 索引做二分搜尋，以舊串流的涵蓋時間點（coverage point）往回推一段時間（預設 90 分鐘，且不得短於 `max_transaction_duration`，可設定）找出第一個號碼；4. 從那裡開始 CdcStream | 一般切換 |
| **完整** | 對新來源做 DataInit | 懷疑兩台資料不一致時 |

- 輕量做法重播這段回推視窗時，因為世代比較大，新來源的變更一定蓋過舊的，最後等於新來源的最新狀態。
- 切換後不會自動跑 DQ；DQ 是固定排程的工作，主控台有「立刻跑一次」的按鈕（Q39）。

### 9.1 切換留下的 hole 何時關閉（Q56，採 B）

- 新來源的起點是「`CDC_CREATED_AT >= T0` 的第一個已提交號碼」，新的 hw 是它的前一個已提交號碼（predecessor）。兩者之間的號碼在切換當下還沒提交，讀到更新的號碼後會變成 hole；predecessor 是 0 時就是一個從 1 開始的 hole。
- 切換時把這段範圍記在 checkpoint 的 `switch_hole`（起訖號碼、切換完成時間、`max_transaction_duration`）。舊 checkpoint 沒有這個欄位也能照常載入。
- 從切換完成算起超過 `max_transaction_duration` 後，CDC 迴圈在拿到共享寫入名額的情況下，對這段範圍裡還開著的 hole 從新來源**最後讀一次**，讀到的列照一般流程寫進 log、再套用到 raw，然後關掉這段 hole。理由：超過最長交易時間後，持有這些號碼的交易不是已經提交（最後這次讀得到），就是已經 rollback（本來就沒有資料）。
- 關閉時寫一筆稽核紀錄 `SwitchHoleAudit`：表名、來源、世代、範圍、關閉前還開著的區段、最後一次讀到並寫進 log 的筆數、切換時間、關閉時間。最近 16 筆存在 checkpoint 的 `switch_hole_audit`，同時送一則通知（主旨 `SwitchSource hole closed: {table}`）並寫進 log（tracing）。
- 最後一次讀取或寫 log 失敗就不關，保留 hole，下一輪再試；錯誤原因可從 job 上查到。
- 只有 `switch_hole` 範圍內的 hole 適用；一般 CDC 的 hole 規則不變（永不放棄、逾時只標成可疑）。
- 串流執行器透過引擎的 `CdcStreamJob` 關閉範圍，換手後仍以 checkpoint 內的原切換時間計算截止時間。

## 10. Replay

主控台的重播頁可以選：

| 項目 | 選項 |
|---|---|
| 來源 | 從 Doris log 重新套用 ／ 從 Oracle CDC 表重抓（重新寫進 log，允許重複，再套用）／ 從 Oracle 來源表重抓某個範圍（ROWID 或 key 範圍，局部修復） |
| 起點 | 某一批（`__batch_id`）、某個號碼、某個時間（用 log 的 `CDC_CREATED_AT` 換算） |
| 終點 | 某個點，或到目前為止 |
| 目標 | 只寫 log，或寫 log 再套用到 raw |

送出前先預覽會影響多少筆，並且要雙人覆核（第 14 節）。因為套用是冪等的，重播不會讓資料出錯。

## 11. Purge（保留期限）

由 Source 和 Sink 各自實作 `Retention` 能力，每張表各自設定保留天數和方式。

| 對象 | 方式 |
|---|---|
| Oracle CDC 表 | `DELETE` 分批刪 ／ `TRUNCATE PARTITION`（CDC 表要依日期或號碼分區） |
| Doris log | log 採每日 `AUTO PARTITION`，不開啟 `dynamic_partition`。Purge 方式：1. `ALTER TABLE … DROP PARTITION`（**預設**）或 `TRUNCATE TABLE t PARTITION (p)`；2. `DELETE FROM … WHERE <時間欄位> < x`（輕量刪除，最後才用）；3. 動態分區自動過期（僅適用於未採 `AUTO PARTITION` 的自訂表） |
| Doris raw | 同 log 的三種方式，**預設不清**；時間欄位由使用者指定；UNIQUE KEY 表的分區欄位必須在 key 裡，所以要用分區清除的表，建表時就要規劃 |

- **raw 用哪種方式清，會影響之後的重播**（實測）：輕量 `DELETE` 會留下帶 `__seq` 的刪除標記，比它舊的重播寫不回來；`TRUNCATE` / `DROP PARTITION` 會連 `__seq` 一起清掉，之後如果重播到更舊的變更，那些列會「復活」。所以 raw 用分區清除時，重播的起點不能早於被清掉的範圍，主控台送出 Replay 前要檢查。
- Oracle CDC 表只清「低於所有消費者的安全低水位」而且超過保留天數的資料（time capture 表改依時間版對帳浮水印與 `hw_ts - settle_window` 夾限，見 [cdc-time-capture.md](cdc-time-capture.md)）；需要 CDC 表的 `DELETE` 權限，DBA 建議用 `TRUNCATE PARTITION`（Q34）。
- 引擎做不到的話，可以改由 Airflow 清（Q11）。

## 12. 軟刪除與 raw_v

- raw 固定記錄軟刪除旗標與刪除時間（預設 `__is_deleted`、`__deleted_at`），不用 Doris 的 `__DORIS_DELETE_SIGN__`（那是真的刪掉）。
- **metadata 欄位盡量多記，且實體名稱可自訂：** Oracle 的 `SERIAL_ID`、`OP_TYPE`、`CDC_CREATED_AT` 從 CDC 表一路帶到 log、再帶到 raw；log 和 raw 各有自己的雪花 ID（預設 `__log_id`、`__write_id`）；另外記錄來源、世代、`seq`、批次、模式、工作、split、pod、讀取時間、寫入時間。實際實體欄位名可透過全域組態與單表覆寫自訂，建表時凍結並寫入版本歷史（`dse_meta_column_revision`），每個中繼資料欄位在 Doris `COMMENT` 中皆標註 `dse:meta=<logical_key>`。其中 `cdc_date`（`log` 分區鍵）為建表後不可更名（creation-only），其餘 20 個欄位可經預覽與雙人覆核（`RenameMetaColumns`）更名。完整清單與驗證規則見 [schema.md](schema.md)。
- `raw_v`：依該表凍結的 `MetaColumnNames` 映射排除所有中繼資料欄位，只顯示對應 `is_deleted` 欄位為 `0` 的列（不依賴 `__` 字首）（Q18）。

## 13. DQ 與指標

### 13.1 DQ（排程執行，只告警，不自動修，Q39）

| 檢查 | 怎麼比 |
|---|---|
| 來源 vs raw | 筆數（raw 只算對應 `is_deleted` 欄位 `= 0`）；需要時依 UK 逐段比指紋（參考 oradq），找出缺少、多出、值不同的列 |
| CDC vs log | 同一段號碼（serial）或時間區間（time capture）依 `OP_TYPE` 比 `COUNT(DISTINCT …)` 或欄位加總（log 允許重複） |

- 健康監控（延遲過高、點位停滯、可疑缺號等）改由 PrometheusRule 告警實作（`DseTableLagHigh`、`DseTableStuck`、`DseSuspectHoles` 等），不屬於 DQ 檢查。

- 所有 DQ 對 Doris 發出的 SQL 皆透過該表綁定的 `MetaColumnNames` 解析中繼資料實體欄位名，不寫死 `__` 前綴。

- 比對時記下當下的 CDC 點位；差異落在「還沒套用」的範圍，標成「延遲」而不是「錯誤」。
- 結果存進 StateStore 的 `dq_result`，有異常就透過 Notifier 告警。

### 13.2 指標（`/metrics`，Prometheus 格式）

主要匯出指標（完整清單見 `crates/dse-ops/src/catalogue.rs` 的 `EXPORTED_METRICS`）：

| 指標 | 意思 |
|---|---|
| `dse_table_lag_seconds{table}` | 各表觀測到的同步延遲秒數（server `/metrics`） |
| `dse_table_holes{table}` / `dse_table_suspect_holes{table}` | 目前缺號數 / 可疑缺號數（serial 表） |
| `dse_cdc_time_lag_seconds` / `dse_cdc_time_unsettled_buckets` / `dse_cdc_time_paused` / `dse_cdc_time_seq_ties_total` | time capture 表的延遲、未結算 bucket 數、暫停狀態與 `__seq` 平手次數（見 [cdc-time-capture.md](cdc-time-capture.md)） |
| `dse_oracle_rows_total` | 從 Oracle 讀取的筆數 |
| `dse_batch_size_current{table}` / `dse_aimd_backoff_total{table}` / `dse_oom_paused{table}` | 目前 AIMD 批次大小 / OOM 退避次數 / OOM 暫停中 |
| `dse_worker_work_items_failed_total` | worker 工作項目失敗次數 |
| `dse_dq_status{table,check}` | 0 通過、1 延遲、2 有差異、3 失敗、4 無法判定（沒有比對到資料，不算通過，發 `DSE-011`） |
| `dse_stage_seconds{stage}` | 各階段耗時直方圖（worker 的 `/metrics`），見 13.3 |

### 13.3 階段耗時（`dse_stage_seconds`）

每個 worker 行程內累計，桶界為 1 ms、10 ms、100 ms、0.5 s、1 s、5 s、30 s、60 s。成功、失敗、被取消的操作都會計入。

| stage | 量的是什麼 | 偏高代表 |
|---|---|---|
| `oracle_permit_wait` | 等 worker 的 Oracle 讀取名額（`DSE_WORKER_ORACLE_CONCURRENCY_LIMIT`） | 表多、名額少，讀取排隊；是端到端延遲的主要來源 |
| `oracle_read` | 對 Oracle CDC 表的一次讀取 | Oracle 慢、讀取範圍大或缺號查詢太多 |
| `doris_gate_wait` | 取得表的寫入閘門共享名額 | 有交換在排空，或 PG 協調慢 |
| `stream_load` | Stream Load（寫 log、直接寫 raw）的 load 階段 | Doris BE 忙、批次太大 |
| `commit_2pc` | 兩階段 Stream Load 的 commit | Doris FE 交易處理慢 |
| `wait_visible` | commit 後等交易變成 `VISIBLE` | Doris publish 慢（BE 壓力、compaction） |
| `apply_sql` | log → raw 的 `INSERT … SELECT` | 套用範圍大、raw 表 MOW 合併壓力 |
| `checkpoint_write` | 寫 checkpoint 到 StateStore | PG 或 S3 慢 |
| `control_read` | 讀表的控制紀錄、設定 | PG 慢或輪詢太頻繁 |

300 表基準（[bench/scale-300-oracle8-2026-12-18.md](bench/scale-300-oracle8-2026-12-18.md)，3 個 worker、每秒 200 筆）的平均值：`oracle_permit_wait` 6.38 s、`oracle_read` 0.53 s、`apply_sql` 0.46 s、`wait_visible` 0.34 s、`stream_load` 0.27 s、`commit_2pc` 0.077 s、`checkpoint_write` 7 ms、`doris_gate_wait` 6 ms、`control_read` 3 ms。端到端延遲 p50 約 18 s、p95 約 64 s，大部分花在等 Oracle 名額。

## 14. 主控台

- **技術：** Rust（axum + askama），跟引擎同一個 workspace；畫面沿用 pitr-console 的 `app.css`（Bootstrap 5.3、深藍 + 金色），中英雙語。
- **登入：** 第一版用帳號密碼；之後接 Keycloak SSO（Q24）。
- **雙人覆核：** DataInit、SwitchSource、Replay、Purge、RenameMetaColumns 這類影響大的操作需要另一人核准，另外保留緊急單人執行（會特別記錄稽核）（Q23）。
- **頁面規則：** 沿用 cdc-console 的規則並寫成自動測試：字要少、每個動作都是看得見的按鈕、非切換頁面的按鈕一律開對話框、不用瀏覽器的 `confirm()` / `alert()`、說明放在「導覽」裡。
- **頁面：**

| 頁面 | 內容與按鈕 |
|---|---|
| 總覽 | 各來源連線、各表延遲、最近失敗、DQ 紅燈 |
| 同步表 | 綁定（來源、模式）、延遲、最後成功；新增 / 編輯 / 暫停 / 恢復 / 中繼資料命名 / 立即執行 / DataInit / SwitchSource / Replay |
| 中繼資料命名 | 全域預設命名組態（`/meta`）與單表有效映射、覆寫標記、更名原則（可更名 vs 僅限建表）、修訂歷史與更名預覽送審（`/tables/{name}/meta`） |
| 排程 | cron + 時區、misfire 和 overlap 規則；立即執行 / 暫停 |
| 工作 | 執行中與歷史工作、split 進度、批次大小與退避；取消 |
| 資料品質 | 最近結果、差異明細；立即檢查 |
| 來源 | Oracle / Doris 連線、時區、字典視圖層級、統計資料最後更新時間（`LAST_ANALYZED`）；測試連線 |
| 叢集 | 各 pod、誰是 leader、各 pod 手上的工作 |
| 稽核 / 帳號 | 誰在什麼時候做了什麼；角色與權限 |

## 15. 安全與部署

- **Oracle 帳號：** 來源表和 CDC 表的 SELECT；啟用 purge 時才需要 CDC 表的 DELETE / TRUNCATE PARTITION 權限。
- **Doris 帳號：** log、raw、raw_v 的讀寫、建表、換表。
- **密碼：** 透過 `SecretProvider`（環境變數、K8s Secret），不存在中繼資料裡。
- **部署：** K8s；image 推到內部 registry、Helm chart；公司內網不能 `git clone`，原始碼用 shell 打包檔帶進去（同 `test_patroni/dist/patroni-backup-restore-bundle.sh` 的做法）（Q25）。
- Oracle Instant Client 在執行時載入（同 ora2doris）。
- **協調與存放處：** 協調模式（`pg` | `k8s` | `local`）與 `metaStore`、`auditStore`、`stateStore`（各為 `pg` | `doris` | `s3` | `sqlite`）各自選擇，細節見 architecture 6.1 與 deploy 4.2。k8s 模式下所有 meta 與稽核寫入都經 leader；pg 協調搭配 Doris 或不支援條件寫入的 S3 當 meta 時沒有 leader，改由每筆寫入取得 PG 的短期鎖（`meta:write`）來保證一次一個寫入者。兩種模式的 server 與 worker 都可以多個 replica。Doris 的寫入無法 fencing，被凍結超過 TTL 的寫入者仍可能落下一筆遲到寫入（architecture 6.1）。S3 meta 仰賴條件寫入（`If-None-Match` / `If-Match`），上線前先跑 `scripts/s3-cas-check.sh`。
