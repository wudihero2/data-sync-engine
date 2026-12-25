# 待確認的問題

每題都附上「先這樣假設」：沒有答案之前，設計照假設走。答案不同的話，改「影響」那欄列出的地方。

**填寫方式：** 直接寫在最後的「你的回答」欄。同意假設就寫「同意」；不知道就寫「不確定」或留空，留空就照假設走。內容裡不要用 `|`，也不要用 HTML 標籤；要分段請用「；」。

## 開工前必須


| #   | 問題                                                                | 先這樣假設                         | 影響                            | 你的回答                                                                                                                        |
| --- | ----------------------------------------------------------------- | ----------------------------- | ----------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| 1   | MFGA 和 MFGB 的同一張表，資料完全一樣嗎？Doris 需要一份還是兩份？                         | 一樣，只要一份                       | design 第 9 節、表命名              | mfga =mfgb doris只會抓一邊；更應該說某source A 表在一個當下只會從 mfga, mfgb, mes 其中一個抓且不一定是cdc or batch incremental or batch full overwrite |
| 2   | MFGA 和 MFGB **兩邊都有**建 trigger 和 CDC 表嗎？                           | 兩邊都有，平常只讀主來源                  | 切換來源的做法                       | 是都有建立 應該說三台都有trigger；更應該說某source A 表在一個當下只會從 mfga, mfgb, mes 其中一個抓且不一定是cdc or batch incremental or batch full overwrite  |
| 3   | 主來源掛掉時，要自動切到另一台，還是人工按？                                            | 人工按（因為要整表重建）                  | architecture、主控台              | 人工                                                                                                                          |
| 4   | Oracle 是 RAC 嗎？CDC 用的 sequence 是 `ORDER` 還是 `NOORDER`，`CACHE` 多少？ | RAC、`NOORDER`、`CACHE 20`      | 缺號追蹤的參數                       | RAC seq是order cache 2x的樣子                                                                                                   |
| 5   | 最長的交易大概多久？                                                        | 30 分鐘                         | 缺號要等多久才放棄                     | 可能到一小時？不能夠掉資料該怎做？                                                                                                           |
| 6   | CDC 表的 `SERIAL_ID` 有索引嗎？可以請 DBA 加嗎？                               | 會加                            | 沒有索引就完全不可行                    | 有                                                                                                                           |
| 7   | trigger 怎麼寫 `B` 和 `U`？同一列的 B、U 是不是一定連號（B 在前）？                     | 是，同一個 statement 的同一列，B 和 U 連號 | 更新改到 UK 的配對                   | 因為oracle source 有改掉uk值的情況所以要紀錄old才能處理 下游會先軟刪 b新增再 u 他們serial\_id是一樣的                                                        |
| 8   | 會有更新 UK 欄位的情況嗎？有沒有沒有 PK / UK 的表？                                  | 偶爾會改 UK；每張表都有 PK 或 UK         | 套用規則；沒 UK 的表只能用整表覆蓋           | 同上 先假設都有uk pk                                                                                                               |
| 9   | 延遲目標：Oracle 改了之後，raw 要多久看得到？                                      | 1 分鐘內                         | 批次間隔、架構選擇（architecture 第 9 節） | 最大延遲接受1分鐘 希望平常30秒內                                                                                                          |


## 邊做邊確認


| #   | 問題                                                    | 先這樣假設                                                          | 影響                             | 你的回答                                                                                                                                                                                  |
| --- | ----------------------------------------------------- | -------------------------------------------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 10  | 大概幾張表？每天的變更量？最大的表多大？                                  | 300 張表、每天幾千萬筆變更、最大 10 億筆                                       | 副本數、PG 大小、log 保留               | 先這樣假設                                                                                                                                                                                 |
| 11  | CDC 表由誰清？要保留幾天？                                       | DBA 有 job，保留 7 天                                               | 能從 Oracle 重播多久以前；要不要做 purge    | engine要清但這個比較還好能做到就做 不能我就靠別的airflow5 ox4                                                                                                                                              |
| 12  | 能拿到 `DBA_EXTENTS` 的讀取權限嗎？`FLASHBACK` 呢？               | `DBA_EXTENTS` 可以，`FLASHBACK` 不行                                | 整表的切法、重建要不要用 `AS OF SCN`       | 都不行                                                                                                                                                                                   |
| 13  | 來源表有 LOB 欄位嗎？trigger 會記 LOB 嗎？                        | 有少數 CLOB，trigger 有記                                            | log 的 VARIANT 大小、型別轉換          | 先當沒有                                                                                                                                                                                  |
| 14  | `CDC_CREATED_AT` 是什麼時區？Oracle 的 DATE 欄位是哪個時區？         | 都是台北時間（+08:00）                                                 | 轉成 UTC 的規則                     | 不同台 oracle 有可能是各種時區 doris統一utc                                                                                                                                                        |
| 15  | log layer 保留幾天？                                       | 30 天                                                           | log 表的動態分區                     | 應該讓建立表的時候可以選擇                                                                                                                                                                         |
| 16  | 整表覆蓋時，Oracle 已經刪掉的列要保留成軟刪除嗎？                          | 不保留（`drop`），可以逐表設定                                             | design 5.2                     | oracle是整樣下游就整個蓋過去 所以是不保留                                                                                                                                                              |
| 17  | 增量模式的水位欄位，應用程式一定會更新嗎？刪除怎麼辦？                           | 會更新；刪除靠每週整表覆蓋                                                  | design 第 6 節                   | 先假設會更新；刪除可能要靠你說的固定排程整表覆蓋                                                                                                                                                           |
| 18  | 給使用者的是 view（`raw_v`，只顯示沒被刪除的），還是直接用 raw 表？            | view                                                           | schema 第 1 節                   | view 但你可以假設 raw 只是有一些metadata欄位(\_doris\_updated\_at 有更新就壓上的欄位 或者doris內的自增欄位等等)位 view只是拿掉                                                                                             |
| 19  | 公司的 Doris 是哪個版本？幾台 FE / BE？                           | 4.x，3 FE、3 BE 以上                                               | VARIANT、sequence column、自動找 BE | 4.1以上                                                                                                                                                                                 |
| 20  | 中繼資料用公司現有的 PostgreSQL 嗎？                              | 用現有的 PG 18                                                     | 部署                             | 這個也是我想跟你討論的；像flink他本身ｃｈｅｃｋｐｏｉｎｔ也不太需要database裝 頂多s3備份；我們這個engine到底需要哪些額外的組件？                                                                                                     |
| 21  | 排程要引擎自己做，還是交給 Airflow？                                | 引擎自己做，另外提供 CLI                                                 | design 第 10 節                  | 自己做                                                                                                                                                                                   |
| 22  | 這個專案會取代現在的 CDC runner 和 cdc-console 的 `sync_table` 嗎？ | 會，`sync_table` 的設定方式搬到 data-sync-engine，cdc-console 的頁面併進新主控台 | 範圍、資料搬移                        | 你可以想像這邊就是all in one 最終版 那些都是研究                                                                                                                                                        |
| 23  | 重建、重播、切換來源要雙人覆核嗎（像 pitr-console）？                     | 要，另外保留緊急單人執行                                                   | 主控台的流程                         | 同意                                                                                                                                                                                    |
| 24  | 登入用 Keycloak SSO（像 cdc-console）嗎？                     | 是，加上本機帳號                                                       | 主控台                            | 同意 但初期製作可以先做帳號密碼登入                                                                                                                                                                    |
| 25  | 部署在 K8s 嗎？公司內網能 `git clone`、能拉外部 image 嗎？             | K8s；不能 clone，image 要推到內部 registry                              | Helm、打包檔                       | image helm 可以 repo的複製要學shell那招 /Users/stanhsu/projects/test\_patroni/dist/[patroni-backup-restore-bundle.sh](http://patroni-backup-restore-bundle.sh)                                 |
| 26  | MES 的表要用哪些同步模式？跟 MFG 一樣有 trigger 嗎？                   | 一樣有 trigger                                                    | 無                              | mes mfg 都是種模式 cdc,batch incr., batch full, data init；data init 配合cdc的話要能重播 doris log to raw；data init 配合 batch incr. 跟full就不用重播；；data init 都希望用換表 建新拆舊的方式 但要想想怎配合這三種；|

## 第二輪（2026-12-17，看完第一輪回答後的新問題）

| #   | 問題                                                                                                                                                                | 先這樣假設                                                                                            | 影響                                                | 你的回答                                                         |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ | ------------------------------------------------- | ------------------------------------------------------------ |
| 27  | 第 7 題說 B 和 U 的 `SERIAL_ID` 一樣。一個 UPDATE 改到很多列時，是**每一列**各自拿一個新號碼、B 和 U 共用這個號碼嗎？                                                                                    | 是，每列一個號碼，B、U 共用；同一個號碼裡 B 先處理、U 後處理                                                               | CDC 表的唯一識別改成 (`SERIAL_ID`, `OP_TYPE`)、`__seq` 的算法 | 是吧 trigger會變成逐筆處理不是嗎？當然ｂ先處理                                  |
| 28  | 引擎的帳號可以讀 `GV$TRANSACTION`（或 DBA 包一個 view 給我們）嗎？能讀的話，就能知道「現在最老的未提交交易是幾點開始的」，不用猜要等缺號多久                                                                              | 不行                                                                                               | 第 5 題「不能掉資料」要用哪個方法（看第 29 題）                       | 不能                                                           |
| 29  | 第 5 題「不能掉資料」的做法：缺號**永遠不直接放棄**。超過 1 小時（可逐 source 設定）只標成「可疑」，之後繼續定期補撈，直到 CDC 表清掉那段為止；另外每小時用「每個號碼區間的筆數」比對 Oracle CDC 表和 Doris log，對不上的區間整段重抓（重抓是安全的，因為套用時會去重）。這樣可以嗎？ | 可以                                                                                               | design 第 3 節、DQ                                   | 回在對話                                                         |
| 30  | 沒有 `DBA_EXTENTS`，整表切塊改用 `SELECT ROWID FROM t SAMPLE BLOCK (0.1)` 抽樣算出切點（只讀約 0.1% 的 block，不用特別權限）。正式機可以這樣跑嗎？                                                       | 可以；不行的話改用 PK 範圍切                                                                                 | design 5.1                                        | 回在對話                                                         |
| 31  | 沒有 `FLASHBACK`，所以「批次整表」和「批次增量的 data init」抓到的是**不一致的快照**：抓的過程中被改的列，可能是改前或改後的值。增量模式下一輪會修正；整表模式要等下一次整表。可以接受嗎？（CDC 模式沒有這個問題，因為會重播）                                    | 可以接受                                                                                             | design 第 5、6 節                                    | 通常batch在下一次批次前做完是不是就沒事？尤其批次整表應該不會很常跑？批次增量可以靠\_doris\_seq去重複？ |
| 32  | 每台 Oracle 的時區：在設定檔裡手動填（例如 MFGA=+08:00），還是引擎連線時自己查 `DBTIMEZONE` / `SESSIONTIMEZONE`？有沒有夏令時間？                                                                       | 手動填，在 source 設定裡；沒有夏令時間                                                                          | 轉 UTC 的規則                                         | 我覺得要讓使用者填欸；有夏令時間的oracle被要求要用utc 有的話是不是很難處理？               |
| 33  | 中繼資料存哪（第 20 題的延伸，說明見對話）：A. PostgreSQL；B. 不用額外資料庫，狀態存在 Doris、選 leader 用 K8s Lease；C. 兩者都支援                                                                         | A                                                                                                | architecture、部署                                   | 回在對話中再討論一下？                                                  |
| 34  | 引擎清 CDC 表要有 CDC 表的 `DELETE` 權限，DBA 會給嗎？                                                                                                                           | 會給，每個 source 可以開關；不給就靠 Airflow                                                                   | purge 功能                                          | 會給 但他建議用truncate partition所以也要有這個功能 purge+trucnate讓使用者選      |
| 35  | 一張表執行中可以換模式嗎（例如 CDC 改成批次整表，或 MFGA 改成 MFGB）？                                                                                                                       | 可以，一律走 data init（建新表、換表）；換完舊的 checkpoint 作廢                                                      | 主控台、狀態機                                           | 可以 各種任務要能夠暫停                                                 |
| 36  | 第 18 題提到「Doris 內的自增欄位」，是要拿來做什麼？（Doris 的 UNIQUE KEY 表用 AUTO\_INCREMENT 有一些限制，想先知道用途）                                                                               | 不需要，raw 的 metadata 欄位先定為 `__src`、`__op`、`__seq`、`__batch_id`、`__is_deleted`、`__doris_updated_at` | schema 第 2 節                                      | 有啥限制？就是讓未來有時候對資料或啥比較方便；對了我覺得可以用雪花算法                      |

## 討論紀錄

### 2026-12-17 第一次討論

**(1) 每張表一個來源、一個模式：** 已同意。

**(2) 對帳會不會讓資料變慢？**
- 對帳不是取得資料的主要方式，只是安全網。晚 commit 的資料平常靠「缺號補撈」取得：每一輪拉資料（5～10 秒）都會順便查一次還沒補到的號碼（`WHERE SERIAL_ID IN (...)`），所以交易就算拖了 1 小時才 commit，commit 後的下一輪（約 10 秒內）就會抓到。
- 「超過 1 小時」只是把缺號標成可疑，降低補撈頻率（例如改成每分鐘一次），**不是延遲 1 小時**。
- 對帳的成本：Oracle 端是 `SERIAL_ID` 索引上的範圍 `COUNT ... GROUP BY 區間`，Doris 端是 log 表的同樣統計，只比對「還沒確定」的範圍（最老的缺號到最新號碼），所以很輕。結論：**每 1～5 分鐘跑一次**，另外每天對一次全天。

**(3a) 批次模式沒有 `SERIAL_ID`，`__seq` 怎麼來？**
- 批次增量：設定表時**必填** `seq_column`（業務欄位，例如 `LAST_UPDATE_TIME`），預設等於水位欄位。重疊區間重抓到的舊資料，不會蓋掉比較新的資料；值相同時，以後寫入的為準。
- 批次整表：直接換表，不需要 `__seq`。

**(3b) MFGA 切到 MFGB，往前多抓 30 分鐘，兩台的 `SERIAL_ID` 怎麼比先後？**
- 兩台的序列是各自獨立的，號碼**不能**直接比。解法是在 `__seq` 前面加一個「來源世代」（epoch），每切換一次就加 1：`__seq = epoch × 2^48 + SERIAL_ID × 2 + (B=0, U=1)`。這樣 MFGB 的所有變更一定排在 MFGA 的所有變更後面。
- 往前 30 分鐘的起點：用 `SERIAL_ID` 索引做二分搜尋，找出 MFGB 上 `CDC_CREATED_AT >= 切換時間 - 30 分鐘` 的第一個號碼，不需要新增索引。往前多抓多少可逐表設定，預設 30 分鐘。
- 重播這 30 分鐘的變更會依序蓋過去，最後結果等於 MFGB 的最新狀態，前提是 MFGB 的資料和 MFGA 一致。
- 切換後先自動跑一次「來源 vs raw」的 DQ，如果有差異，再建議做 data init。
- 前提要確認（見第 37 題）：MFGB 的 trigger 會不會記到「從 MFGA 經 DB2 CDC 同步過來」的變更。

**(4) ROWID 會不會在抓的過程中改變？為什麼不用 index 切？**
- 一般的 UPDATE（包括 row migration）不會改 ROWID。只有這些情況會改：分區表開了 `ROW MOVEMENT` 而且改到分區欄位、`SHRINK SPACE`、`ALTER TABLE MOVE`、`FLASHBACK TABLE`；IOT 則用的是邏輯 ROWID。
- 改了的影響：那一列可能被抓兩次（套用時會去重，沒事），或剛好被漏掉。用 index 切也有一樣的問題，而且更常發生：抓的過程中有人改了 UK，那一列就換到別的區塊，可能被抓兩次或被漏掉。
- CDC 模式靠重播補回來；批次整表就等下一次整表。
- 為什麼預設用 ROWID：每個區塊是連續的 block，整段讀進來，每個 block 只讀一次。用 index 切的話，如果表的資料不是照 index 順序存的，Oracle 會變成「每一列回表一次」（隨機讀），或是每個區塊都整表掃一次（N 個 worker 就掃 N 次）。
- **結論：自動判斷。** 從 `ALL_INDEXES` 讀 `CLUSTERING_FACTOR`（不需要 DBA 權限）：
  - 有單一欄位的 PK / UK，而且 `CLUSTERING_FACTOR` 接近表的 block 數（資料照 index 順序存，例如用序列當 PK）→ 用 index 切。
  - 否則 → 用 ROWID 切。
  - IOT → 只能用 index 切。
  - 切點都用 `SAMPLE BLOCK` 抽樣算；每張表也可以手動指定。

**(5) 能不能像 Flink 一樣做 checkpoint，不要額外的資料庫？選主有沒有不用額外組件的方法？**
- Flink 的 checkpoint 存 S3，但 Flink 做 HA 時選 JobManager 還是要靠 ZooKeeper，或 **K8s 內建的 Lease / ConfigMap**。Trino 不用選主，是因為它只有**一台固定的 coordinator**：掛了就重啟，執行中的 query 直接失敗。它接受這個單點，不是有什麼特別的演算法。
- 不用額外組件的選主方法有兩種：
  - **K8s Lease：** kube-controller-manager、各種 operator、Flink 的 K8s HA 都用這個，資料在 K8s 本身的 etcd 裡。Rust 用 kube-rs 就能做。
  - **在副本之間跑 Raft：** 要用 StatefulSet 加 PV，複雜很多，不推薦。
- 我們的狀態可以照 Flink 的方式處理：
  - 記憶體裡保存當下的狀態，**每 N 秒把全部表的 checkpoint 一次寫進 Doris 的一張小表**（低頻率、一次一批，Doris 承受得住）。
  - 恢復時讀最新的 checkpoint，再從 CDC 表或 Doris log 重播；label 冪等保證不會重複寫。
  - CDC 位置和缺號，必要時也能從 Doris log 反推（log 就是 source of truth），就像 Kafka Connect 把 offset 存在 Kafka 裡。
- 整表切塊的分派：由 leader 在記憶體裡分派給各 pod，進度寫進 Doris；leader 換人時，新的 leader 從 Doris 讀回進度。
- 設定、使用者、覆核紀錄寫得不頻繁，也存 Doris。
- **新結論（取代 architecture 原本的 PG 方案）：** K8s Lease 選主，狀態存 Doris，**除了 Oracle、Doris、K8s 以外不需要其他組件**。PG 改成選配。本機開發沒有 K8s 時，用單一副本模式（不選主）。
- 代價：沒有 PG 的 transaction 和 `SKIP LOCKED`，lease 和佇列的正確性要自己寫，搭配 fencing token、label 冪等和恢復流程，測試要更完整。Doris 查狀態有秒級延遲，但只在啟動和換手時才查，可以接受。

### 第三輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答          |
|---|---|---|---|------------- |
| 37 | MFGA 和 MFGB 雙寫（DB2 CDC）時，同步過去的那一份變更，會觸發另一台的 trigger 嗎？也就是說，MFGB 的 CDC 表是否包含**所有**變更（包括原本寫在 MFGA 的）？ | 會，兩台的 CDC 表內容等價 | 切換時往前抓 30 分鐘的做法是否成立 | y             |
| 38 | 第 33 題改成：「K8s Lease 選主 + 狀態存 Doris、PG 選配」可以嗎？ | 可以 | architecture、schema（PG 表改成 Doris 表） | 繼續討論          |
| 39 | 切換來源後，DQ 發現差異時，要自動做 data init，還是只告警、等人按？ | 只告警，等人按 | 主控台、狀態機 | 通常是一樣啦 dq都是告警 |

### 2026-12-17 第二次討論

**第 37 題（對話中回答）：** MFGA、MFGB 各自有 trigger，資料一模一樣，只有 `SERIAL_ID` 不同 → 切換時往前抓 30 分鐘的做法成立。

**(3b) 所有模式都用「世代 + 順序值」，世代由引擎自動加 1：**
- 只要表的「綁定」變了（換來源、換模式、data init、重建），引擎就自動把該表的世代 +1，人不用決定。
- `__seq` 改成 `LARGEINT`（128 位元），格式：`世代 (高 32 位元) | 順序值 (64 位元) | 子順序 (低 32 位元)`。
  - CDC：順序值 = `SERIAL_ID`，子順序 = B 為 0、U 為 1。
  - 批次增量：順序值 = 業務欄位換成整數（時間 → 微秒，數字 → 原值）。
  - 整表 / data init 的快照：順序值 = 0。同一世代之後的 CDC 重播，一定比快照新。
- 額外的好處：已經被換掉、但還沒死的舊 pod（殭屍）晚寫進來的資料，世代比較小，一定輸，等於免費多了一層 fencing。
- 要驗證：Doris 4.1 的 sequence column 能不能用 `LARGEINT`（官方文件寫整數和日期型別）。不行的話改用 `BIGINT`：世代 15 位元 + 順序值 47 位元 + 子順序 1 位元，時間改用毫秒。這項列入 roadmap 第 0 階段的驗證。

**(4) 切塊：抽樣決定 index 和切點**
- 你原本的做法（抽樣 500 萬筆決定用哪個 index，再用 index 切塊、多平行度抓）可以，直接納入。要注意的是，「抽樣」要用 `SAMPLE`，不要用 `WHERE ROWNUM <= 5000000`：後者只會抓到表最前面的資料，不是隨機的。
- Oracle 的抽樣語法：
  - `SAMPLE (p)`：每一列有 p% 的機率被選中。
  - `SAMPLE BLOCK (p)`：隨機選 p% 的 block，只讀這些 block，比較快。
- 用抽樣算切點（例如切 32 塊）：
  ```sql
  SELECT MAX(k) FROM (
    SELECT k, NTILE(32) OVER (ORDER BY k) nt FROM t SAMPLE BLOCK (1)
  ) GROUP BY nt ORDER BY 1;
  ```
  `k` 可以是 index 欄位，也可以是 `ROWID`。
- 流程：
  1. 列出所有 PK / UK 和候選 index（讀 `ALL_INDEXES`、`ALL_IND_COLUMNS`）。
  2. 抽樣一次，算出每個候選欄位的分佈，看會不會集中在少數值。
  3. 參考 `CLUSTERING_FACTOR`，判斷資料是不是照 index 順序存的。
  4. 選出用哪個 index 切；都不理想就用 ROWID 切。
  5. 用同一份樣本算出切點。
- 第 2 階段實作兩種切法並實測比較，也可以逐表手動指定。

**(5) 選主與狀態**
- **K8s Lease 是什麼：** K8s 內建的一個小物件（`coordination.k8s.io/v1 Lease`），裡面記著「誰持有」「持有多久」「上次續約時間」。
  - 每個 pod 都去搶著更新這個物件，靠 `resourceVersion` 做 compare-and-swap，同一時間只有一個會成功。
  - 搶到的 pod 每隔幾秒續約一次；超過期限沒續約，其他 pod 就能接手。
  - 底層是 K8s 自己的 etcd，etcd 本身就是用 Raft，等於直接借用 K8s 現成的 Raft。
- **Docker / 實體機：** 推薦 **PG**，用 advisory lock 或一張 lease 表。etcd、Consul、ZooKeeper 也可以，但都是多一套系統。Redis（Redlock）不夠安全，不推薦。
- **做法：** 把選主做成一個可抽換的介面，實作三種：K8s Lease、PG、單機（不選主）。
- **狀態放哪：** 記憶體為主，定期把快照存到「任何可持久化的地方」：Doris 小表、PG、S3 都可以。
  - 條件：寫入是原子的、任何 pod 都讀得到，最好支援條件寫入（fencing）。
  - 正確性不靠 checkpoint，而是靠 Doris label 冪等和 `__seq`。checkpoint 只是讓重啟時少重播一點，所以就算 checkpoint 落後也不會錯。
- **RocksDB 不需要：** RocksDB 適合大狀態（Flink 的 window、join）。我們每張表的狀態只有幾 KB，而且用本機磁碟就要 PV，pod 就不再是無狀態了。
- **Raft 不適合：** 等於自己做一個資料庫（StatefulSet、PV、至少 3 台、成員變更）。為了幾 KB 的狀態不值得，而且 K8s 已經有 etcd 了。
- **為什麼要選主：** 不是一定要，但這樣最簡單。有幾件事需要「全域唯一」的決定：
  - 一張 CDC 表同一時間只能一個 pod 拉。
  - 排程只能觸發一次。
  - 整表切塊要分派給各 pod。
  - 每台 Oracle 的總連線數要控制。
- **不選主的替代做法：**
  - 每張表一個 lease：300 個 lease 一直續約，對 K8s API 是負擔，而且全域連線上限很難控制。
  - 一致性雜湊：pod 增減的瞬間，大家看到的成員可能不一樣，會有兩個 pod 同時認為自己負責同一張表，還是得加鎖。
- **leader 很輕：** 只做「分派 + 排程」，資料完全不經過 leader。leader 掛掉時，worker 會繼續做手上的工作到 lease 到期，新的 leader 約 15 秒內選出來，資料流不中斷。

### 分散式架構與資料流（草稿，之後寫進 architecture.md）

```
                ┌──────────────── K8s Deployment: dse（N 個一樣的 pod）────────────────┐
                │  pod-1 (leader+worker)    pod-2 (worker)    pod-3 (worker)  ...      │
                │   ├ 選主：K8s Lease / PG / 單機                                       │
                │   ├ leader：成員、分派工作（lease + 世代/fencing）、排程、連線上限    │
                │   ├ worker：向 leader 領工作（pull，類似 ora2doris 的 GSS lease）     │
                │   └ 每個 pod 都提供：主控台網頁、/metrics、內部 API                   │
                └──────────────────────────────────────────────────────────────────────┘
   Oracle MFGA / MFGB / MES                                     Doris
   ├ 來源表 ──(ROWID/index 切塊並行)──▶ worker ──Stream Load──▶ raw.X__shadow ─REPLACE─▶ raw.X
   ├ 來源表 ──(水位增量)──────────────▶ worker ──Stream Load──▶ raw.X
   └ CDC 表 ──(SERIAL_ID + 缺號補撈)──▶ worker ──Stream Load 2PC──▶ log.X
                                                     │（Doris 內部 INSERT … SELECT，依 __batch_id）
                                                     ▼
                                                   raw.X ──▶ raw_v.X（view：拿掉 metadata、過濾已刪除）
                                                   dse_meta.*（checkpoint 快照、設定、使用者、覆核、DQ、執行紀錄）
```

- **工作種類：**
  - `CdcStream(表)`：長期、黏著，同一個 pod 一直拿著。
  - `BatchIncr(表)`：排程觸發。
  - `FullChunk(表, 第幾塊)`：分散給所有 pod。
  - `FullFinalize`：換表。
  - `DataInit`：先記下起點（P 或水位），整表進 shadow，換表，世代 +1，再接 CDC 重播或增量。
  - `DQ`、`Purge`。
- **CDC 一輪：**
  1. 拉 `SERIAL_ID > 高水位` 和缺號清單裡的號碼。
  2. Stream Load 進 `log.X`。label 由號碼範圍算出來，重送會被 Doris 擋下。
  3. 在 Doris 內用 SQL 把新批次套用到 `raw.X`。
  4. 更新記憶體裡的狀態，定期寫快照。
- **橫向擴充：**
  - CDC 表平均分散到各 pod。
  - 整表的切塊用到所有 pod。
  - leader 控制每台 Oracle、每個 Doris 叢集的總並行數。
  - 依「待處理的切塊數」和「延遲」自動加減 pod（HPA / KEDA）。
- **故障處理：**
  - pod 掛掉 → 它的 lease 到期（約 15 秒）→ leader 重新分派 → 新 pod 讀 checkpoint，從高水位重播。label 冪等，不會重複寫。
  - 殭屍 pod：它持有的世代或 token 已經過期，checkpoint 寫入會被拒絕，寫進 raw 的資料也會因為世代小而輸掉。

### 第四輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答                                       |
|---|---|---|---|------------------------------------------ |
| 40 | 不在 K8s 上跑的時候（Docker / 實體機），選主和狀態用 PG 可以嗎？ | 可以；只有一個副本時不選主，狀態存 Doris | 部署 | 可以 你說會實作通用介面 很好換 所以我覺得一開始就實作k8s lease + pg |
| 41 | 批次增量要不要也寫一份到 log 層（方便之後重播或稽核），還是直接寫進 raw？ | 直接寫進 raw，不寫 log | 儲存量、重播能力 | 好像可以直接raw?                                 |

### 2026-12-17 第三次討論

> 註：這一節和第四次討論原本已經寫入過，但 22:48 編輯器存檔時，被編輯器裡的舊內容蓋掉了，所以重新寫入。

**(3b) `__seq` 會不會爆掉？**
- `LARGEINT` 是 128 位元有號整數，所以世代實際可用 31 位元。
- **世代：** 2^31 ≈ 21 億次切換。就算每秒切一次，也要 68 年才會用完；實際上一年頂多幾百次。
- **順序值（64 位元，有號，實際可用 63 位元）：** 2^63 ≈ 9.2×10^18。
  - CDC：序列每秒用掉 100 萬個號碼，要 29 萬年才會用完。
  - 時間：用微秒存，可以用到西元 29 萬年。
- **要特別處理的業務欄位：**
  - 負數：加上偏移量。
  - 小數：乘上固定倍數後取整數。
  - 超過 18 位數的 `NUMBER`：設定表時直接拒絕。
  - 字串：不能當 `seq_column`，要另外選欄位。
- **退回 `BIGINT` 的情況（`LARGEINT` 不能用時）：** 世代 15 位元 = 32768 次；順序值 47 位元 ≈ 1.4×10^14 個號碼。時間改用毫秒，可以用到約西元 6400 年。也夠用，但每張表大約每 3 萬次切換要做一次 data init 歸零。
- 世代只會往上加、永遠不歸零，因為舊 pod 的防護（fencing）就是靠世代比大小。

**(4) Oracle 抽樣語法**
- `SELECT ... FROM t SAMPLE (10)`：**列抽樣**。每一列有 10% 的機率被選中，但 Oracle 還是會把整張表讀過一遍，只是少回傳一些。比較隨機，但比較慢。
- `SELECT ... FROM t SAMPLE BLOCK (1)`：**block 抽樣**。隨機挑 1% 的 block，只讀這些 block。很快，但同一個 block 裡的資料常常很像，所以比較不隨機。
- `SAMPLE (1) SEED (42)`：加上 `SEED` 每次抽到的會一樣，方便重現問題。
- 抽 500 萬筆：比例 = `5000000 / NUM_ROWS × 100`。`NUM_ROWS` 從 `ALL_TABLES` 讀，是統計資料，不精準但夠用。
- 用途：
  - 用 ROWID 算切點：`SAMPLE BLOCK` 就夠，因為只需要知道 block 大概怎麼分佈。
  - 判斷 index 欄位的值怎麼分佈：用 `SAMPLE (p)`，或把 `SAMPLE BLOCK` 的比例調大一點。
- 用抽樣算切點（切 32 塊；`k` 可以是 index 欄位或 `ROWID`）：
  ```sql
  SELECT MAX(k) FROM (
    SELECT k, NTILE(32) OVER (ORDER BY k) nt FROM t SAMPLE BLOCK (1)
  ) GROUP BY nt ORDER BY 1;
  ```

**(4) `CLUSTERING_FACTOR` 在哪裡**
- 在 `ALL_INDEXES`（也有 `USER_INDEXES`、`DBA_INDEXES`）的 `CLUSTERING_FACTOR` 欄位。它是跑統計（`DBMS_STATS`）時算出來的。
- 意思是：照 index 順序掃一遍時，總共要換幾次 table block。
  - 接近 `ALL_TABLES.BLOCKS` → 資料大致照 index 順序存，用 index 切塊很好。
  - 接近 `NUM_ROWS` → 資料是亂的，用 index 切塊會變成大量隨機讀。
```sql
SELECT i.index_name, i.clustering_factor, t.blocks, t.num_rows
FROM all_indexes i JOIN all_tables t ON t.owner = i.table_owner AND t.table_name = i.table_name
WHERE i.table_owner = :owner AND i.table_name = :tab;
```

**(4) ROWID 切塊（保留，而且是預設）**
- ROWID 裡面記的是「這一列實際放在哪裡」（物件、檔案、block、block 裡的第幾列）。照 ROWID 排序，就是照實際存放位置排序。
- `WHERE ROWID BETWEEN :a AND :b` 的執行計畫是 `TABLE ACCESS BY ROWID RANGE`：只讀這個範圍內的 block，一次讀一大段，不經過 index，每個 block 只讀一次。所以通常是最快的。
- 原本 ora2doris 用 `DBA_EXTENTS` 算出精確的 block 範圍。現在沒有這個權限，有兩個替代方法：
  - **方法 A：** 用 `SAMPLE BLOCK` 抽樣 ROWID，再用 `NTILE` 算切點。第一塊寫成 `ROWID < b1`、最後一塊寫成 `ROWID >= bn`，兩端都不設界線，所以就算抽樣沒抽到頭尾，也不會漏資料。
  - **方法 B：** `DBMS_PARALLEL_EXECUTE.CREATE_CHUNKS_BY_ROWID`。這是 Oracle 內建的套件，會用 extent 幫你切好 ROWID 範圍，使用者不需要 `DBA_EXTENTS` 權限，但需要 `CREATE JOB` 權限（見第 42 題）。
- **選法：**
  - 預設用 ROWID。
  - 只有在 IOT、view、或使用者指定時才用 index 切。
  - index 切塊時，用「抽樣 500 萬筆」加上 `CLUSTERING_FACTOR` 決定用哪個 index。
- 第 2 階段實作兩種切法並實測比較，也可以逐表手動指定。

**(5) 通用介面（plugin）**
- 同意：選主、狀態、來源、目的地、DQ、資料處理層都定義成 trait。第一版每個介面只做必要的實作，先確定介面的邊界，以後再加新的。
  - `Source`：Oracle CDC 表、Oracle 一般表。
  - `Sink`：Doris。
  - `Coordinator`：K8s Lease、PG、單機。
  - `StateStore`：PG、Doris、S3、本機檔案。
  - `DqCheck`
- 要注意：「log → raw」這一步是在 Doris 裡面用 SQL 做，效率才高。所以它是 `Sink` 提供的能力（`apply_log_to_raw`），不是引擎自己在中間轉資料。換成別的 Sink 時，要嘛它也有同樣的能力，要嘛退回由引擎自己處理。

**(5) 一張 CDC 表只能一個 pod 拉，會不會碰到上限？**
- 平常不會。一個 worker 單一連線約每秒十幾萬到二十萬筆（ora2doris 實測量級），而 300 張表一天幾千萬筆，平均每張表每秒只有幾筆到幾百筆。
- 「分散式」是把**不同的表**分散到不同 pod，而且每個 pod 可以同時拉很多張表（非同步）。
- 一張表要固定給一個 pod，是因為高水位和缺號的計算必須照順序做。
- **積壓時可以平行：** 例如停機後積了 5000 萬筆，leader 把 `[高水位, 目前最大號碼]` 切成 K 段，交給 K 個 pod 同時拉（`CdcCatchup`）。
  - log 只會新增，所以先寫哪一段都沒關係。
  - 套用到 raw 時靠 `__seq` 決定新舊，順序也沒關係。
  - 追上之後，再回到單一 pod 處理尾端。

### 完整分散式資料流（之後寫進 architecture.md）

**角色**
- 所有 pod 都是同一個程式。其中一個 pod 選上 leader，leader 同時也是 worker。
- **leader 做的事：**
  1. 讀設定（每張表的來源、模式、排程）。
  2. 算出「應該有哪些工作」。
  3. 排程時間到就產生工作。
  4. 把工作出租給 worker。
  5. 控制總並行數：每台 Oracle 最多幾條連線、每個 Doris 叢集最多幾個 Stream Load 同時跑。
  6. 定期把工作表的快照寫進 StateStore。
- **worker 做的事：** 定期向 leader 回報心跳並領工作（pull），領到的工作會附上 lease 和世代 / token；做完回報，做到一半要續約。
- **其他：** 主控台、`/metrics`、內部 API 每個 pod 都有，前面放一個 K8s Service。

**工作種類**

1. **CdcStream(表)**：長期、黏著，同一個 pod 一直拿著。每一輪（5～10 秒）：
   1. 從 Oracle 拉資料：`SERIAL_ID > 高水位`（一次最多 N 筆），加上缺號清單裡的號碼。
   2. 更新高水位和缺號清單（連續號碼之間的空洞就是缺號）。
   3. Stream Load 2PC 寫進 `log.X`。label 由「表、世代、號碼範圍、內容 hash」算出來，重送會被 Doris 擋掉。
   4. 在 Doris 裡套用到 raw：`INSERT INTO raw.X SELECT … FROM log.X WHERE __batch_id = :b`。每個 key 只取最新的一筆；如果 B 的 UK 跟 U 不一樣，就把舊 UK 軟刪除。
   5. 更新記憶體裡的 checkpoint，每 N 秒寫一次快照。
   6. 記錄指標：延遲（目前時間 − `CDC_CREATED_AT`）、積壓筆數、缺號數。
2. **CdcCatchup(表, 號碼範圍)**：積壓超過門檻時，由 leader 切段，多個 pod 平行拉進 log，再套用。
3. **BatchIncr(表)**：排程觸發。
   1. 讀水位 W。
   2. 拉 `欄位 > W − 重疊時間`，而且 `<= Oracle 目前時間 − 安全緩衝`。資料量大時，再切成 `BatchIncrChunk` 分給多個 pod。
   3. 直接 Stream Load 進 raw（第 41 題：不寫 log）。`__seq` 用 `seq_column` 算。
   4. 更新 W。
4. **Full(表)** = 規劃 → 多個 FullChunk → FullFinalize：
   1. **規劃**（leader 或領到工作的 worker）：抽樣，選 ROWID 或 index，算出 N 個切點。
   2. **FullChunk(表, 第 i 塊)**：分給所有 pod，寫進 `raw.X__shadow`。快照資料的 `__seq` 是（世代, 0）。
   3. **FullFinalize**：
      1. 檢查筆數：各塊加總，和 shadow 表的筆數比對。
      2. 跑快速 DQ。
      3. `REPLACE WITH TABLE` 換表。
      4. 舊表保留 X 小時，方便還原，之後刪掉。
5. **DataInit(表, 目標模式)**：世代 +1，然後：
   - **目標是 CDC：**
     1. 先記下 P（低水位：最小的缺號 − 1；沒有缺號就用高水位）。
     2. 馬上開始 CdcStream，但**只寫 log，暫停套用到 raw**。
     3. Full 寫進 shadow，換表。
     4. 把 log 裡 `SERIAL_ID > P` 的變更重播到 raw，然後恢復正常套用。
   - **目標是批次增量：**
     1. 先記下 W（Oracle 上該欄位目前的最大值）。
     2. Full 寫進 shadow，換表。
     3. 從 `W − 重疊時間` 開始跑增量。
   - **目標是批次整表：** 就是跑一次 Full。
6. **SwitchSource(表, 新來源)**：例如 MFGA 換到 MFGB。
   - **輕量做法：**
     1. 世代 +1。
     2. 在 MFGB 上用二分搜尋找出「切換時間 − 30 分鐘」的號碼，從這裡開始 CdcStream。
     3. 跑完自動做 DQ，有差異就告警。
   - **完整做法：** 直接跑 DataInit。
7. **Replay(表, 起點)**：兩種：把 log 從某一批開始重新套用到 raw；或從 Oracle CDC 表的某個號碼開始，重新拉進 log。
8. **Reconcile(表)**：每 1～5 分鐘，按號碼區間比對 Oracle CDC 表和 Doris log 的筆數，對不上的區間交給 CdcCatchup 重抓。這是缺號的安全網。
9. **DQ(表)**：排程執行：
   - 比對來源表和 `raw_v` 的筆數，以及抽樣比對內容。
   - 比對 CDC 的 I/U/D 筆數和 log 的筆數。
   - 結果寫進 `dse_meta.dq_result`，有異常就告警。
10. **Purge(來源)**：分批刪掉 CDC 表裡 `SERIAL_ID < min(所有表的低水位)`、而且超過保留天數的資料。log 層靠 Doris 的動態分區自動刪除。
11. 以上每一種工作都可以暫停 / 恢復（第 35 題）。

**故障處理**
- **worker 掛掉：** lease 到期（約 15 秒）→ leader 把工作改派給其他 pod → 新 pod 讀 checkpoint，從高水位重播。label 冪等，不會重複寫。
- **leader 掛掉：** worker 繼續做手上的工作 → 新 leader 從 StateStore 讀回工作表，再問各 worker 手上拿著什麼 → 恢復分派。
- **殭屍 pod：** 它的 token 已經過期，checkpoint 寫入會被拒絕；它寫進 raw 的資料因為世代小，會輸給新的資料。

### 第五輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答   |
|---|---|---|---|------ |
| 42 | 引擎的帳號能拿到 `CREATE JOB` 權限，並執行 `DBMS_PARALLEL_EXECUTE` 嗎？可以的話，ROWID 切塊就能用 Oracle 內建的方式，而且很精準 | 不行，用 `SAMPLE BLOCK` 抽樣 | design 5.1 | 先假設不行  |
| 43 | 統計資料（`NUM_ROWS`、`BLOCKS`、`CLUSTERING_FACTOR`）DBA 有定期更新嗎？ | 有，每天或每週 | 抽樣比例、選 index 的準確度 | 應該有但不常 |

### 2026-12-17 第四次討論（針對第 27～41 題的回答）

- **27：** 確認是 row-level trigger，每一列各自一個號碼，B 先處理、U 後處理。
- **28、29：** 不能讀 `GV$TRANSACTION`，所以用「缺號永不放棄 + 每 1～5 分鐘對帳」的做法。
- **31：** 對。快照裡每一列的值，都是抓的過程中某個時間點的真實值，只是不同列的時間點不一定一樣。
  - 會出問題的只有兩種情況：抓的過程中 ROWID 或 UK 被改掉，造成少數列被漏掉或抓兩次；還有父子表之間對不上。
  - 批次增量：下一輪的重疊區間會重抓，`__seq` 會留下最新的版本。
  - 批次整表：下一次整表就會修正。
  - **結論：可以接受。**
- **32：** 改成由使用者填。
  - 填 IANA 時區名稱，例如 `Asia/Taipei`、`America/Los_Angeles`，不要填固定的 +08:00，這樣夏令時間才能自動處理。
  - 有夏令時間的難處：Oracle 的 `DATE` 沒有時區。秋天撥回那一小時會出現兩次，無法分辨是哪一次，這時取較早的那個並記錄告警；春天跳過的那一小時不會出現。
  - 影響範圍：CDC 的順序看 `SERIAL_ID`，不受影響；只有批次增量的時間水位會受影響。把重疊時間設成至少 1 小時就能涵蓋。
  - **結論：可以處理，但建議這類 Oracle 盡量用 UTC。**
- **34：** 兩種清法都做，每個 source 自己選：
  - `DELETE` 分批刪。
  - `TRUNCATE PARTITION`：CDC 表要先依日期或號碼分區；只有在整個分區的最大號碼都低於「所有表的安全低水位」時才清。這是 DDL，需要表的 owner 或對應的權限。
- **35：** 所有工作都要能暫停 / 恢復（主控台按鈕 + CLI）。暫停時 lease 留著不放，checkpoint 也不會往前走。
- **36：** 自增欄位：
  - Doris `AUTO_INCREMENT` 的限制：
    - 號碼只保證唯一，不保證連續、也不保證遞增（每個 BE 一次領一批號碼）。
    - UNIQUE KEY 表在同一個 key 被 upsert 時，新的值會不會保留舊號碼，要實測。
    - 只能在建表時定義。
  - 雪花算法（Snowflake）可行：由引擎產生「時間 + worker 編號 + 序號」的 64 位元 ID，worker 編號由 leader 分配，不會重複。
  - 要先確認用途（見第 44 題）。
- **37：** 是，兩台的 CDC 表內容等價。
- **39：** DQ 一律只告警，不自動修。
- **40（含第 33、38 題）：** 第一版就做 **K8s Lease + PG**：
  - Coordinator：在 K8s 上用 K8s Lease；Docker / 實體機用 PG。
  - StateStore：用 PG。
  - 都放在通用介面後面，之後可以換成其他實作。
  - 單機開發：用 Coordinator 的單機實作（不選主），StateStore 用本機的 PG（docker compose 起一個）。
- **41：** 批次增量直接寫進 raw，不寫 log。

### 第六輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答                      |
|---|---|---|---|------------------------- |
| 44 | raw 的自增 / 雪花 ID 要拿來做什麼？是「同一個 key 不管更新幾次，ID 都不變」（一列一個固定 ID），還是「每寫入一次就換一個新 ID」（類似版本號）？ | 一列一個固定 ID。這需要在套用時查出舊的 ID 再沿用，成本比較高 | schema、套用 SQL | 每次寫入就一次新的就好 我真的是習慣用一個欄位紀錄 |

### 2026-12-17 第五次討論

#### A. 切塊的完整流程（舉例）

例子：`MFG.LOT_HIST`，`ALL_TABLES` 顯示 `NUM_ROWS` = 2 億、`BLOCKS` = 400 萬，非分區表。

**ROWID 切塊（預設）**
1. **讀統計：** 從 `ALL_TABLES` 讀 `NUM_ROWS`、`BLOCKS`、`PARTITIONED`。分區表就每個分區各自切（加上 `PARTITION (p)`），因為不同分區的 ROWID 屬於不同的資料物件。
2. **決定塊數：** 一塊目標約 200 萬筆 → 2 億 / 200 萬 = 100 塊。尾端會再用 GSS 動態細切（ora2doris 第 2 項的做法）。
3. **抽樣算切點：** 抽 0.5% 的 block（約 2 萬個 block），按 ROWID 排序後分成 100 組，取每組的最小 ROWID：
   ```sql
   SELECT MIN(r) FROM (
     SELECT ROWID r, NTILE(100) OVER (ORDER BY ROWID) nt
     FROM MFG.LOT_HIST SAMPLE BLOCK (0.5) SEED (7)
   ) GROUP BY nt ORDER BY 1;          -- 得到 b1 < b2 < … < b100
   ```
4. **組成「左閉右開、頭尾不設限」的區間：** 這樣保證不重疊、不遺漏，就算抽樣沒抽到最前面或最後面的 block 也一樣。
   - 第 1 塊：`ROWID < b2`
   - 第 i 塊：`ROWID >= bi AND ROWID < b(i+1)`
   - 第 100 塊：`ROWID >= b100`
5. **每一塊的查詢：**
   ```sql
   SELECT /*+ ROWID(t) */ c1, c2, … FROM MFG.LOT_HIST t
   WHERE ROWID >= CHARTOROWID(:lo) AND ROWID < CHARTOROWID(:hi);
   ```
   執行計畫應該是 `TABLE ACCESS BY ROWID RANGE`：只連續讀這段 block，不經過 index。
6. **分派：** leader 把 100 塊放進佇列，大塊先發、小塊後發；worker 領一塊、抓一塊、寫一塊（Stream Load 2PC 寫進 shadow），做完回報再領下一塊。
7. **失敗：** 那一塊改派給別的 worker 重跑，舊的交易 abort。shadow 是 UNIQUE KEY 表，就算重複寫到也會去重。
8. **收尾：** 各塊的筆數加總，和 shadow 表的筆數比對 → 換表。
- 已知的不準：每個 block 塞的列數不一樣，所以每塊大小會有 ±，這部分交給 GSS 動態細切吸收。

**index 切塊（IOT、view、或使用者指定時）**
1. 從 `ALL_IND_COLUMNS` 找候選：PK / UK 的第一個欄位，型別最好是數字或日期。
2. 抽樣約 500 萬筆：`SELECT k FROM t SAMPLE (2.5)`（2 億 × 2.5% = 500 萬）。看每個候選欄位的相異值比例、最常出現的值占多少（判斷分佈是否偏斜）、NULL 的比例。
3. 參考 `CLUSTERING_FACTOR / BLOCKS`，越接近 1 越好。
4. 選出一個欄位，用同一份樣本的 `NTILE` 算切點。
5. 每一塊的查詢是 `WHERE k >= :lo AND k < :hi`，頭尾同樣不設限；**另外多一塊 `WHERE k IS NULL`**，不然 NULL 那些列會被漏掉。

#### B. 通用介面 / plugin 設計

目標：之後可以加更多來源、目的地、選主方式、checkpoint 儲存方式、transform。

- **共通的資料格式：** 用 Arrow `RecordBatch`（欄式、有型別）。所有元件之間都只交換這種格式。
- **管線：** `Source → [Transform 0..n] → Encoder → Sink`
  - **Source**：產生 `RecordBatch`，並宣告自己支援什麼能力：能不能切塊（snapshot split）、有沒有 CDC 串流、能不能增量。
  - **Transform**：`RecordBatch → RecordBatch`，可以串好幾個（照設定裡的清單順序）。
    - 內建：改名、轉型、遮罩、過濾、計算欄位。
    - 之後可擴充：用 DataFusion 跑 SQL 表達式（例如 `UPPER(name)`）；或用 WASM 跑使用者自己寫的 transform（projects 裡有 wasmer 可以參考）。
    - 不需要任意 DAG。同步引擎是「一張表對一張表」，線性串接就夠。
  - **Encoder**：**CSV 不是 transform，而是 Sink 的傳輸格式**。Doris Sink 可以選 CSV、CSV+zstd、JSON、Parquet，所以 encoder 屬於 Sink。
  - **Sink**：宣告自己支援什麼能力：有沒有 2PC、label 能不能擋重複、能不能換表、有沒有 sequence column、能不能在內部把 log 套用到 raw（`apply_log_to_raw`，在 Doris 裡用 SQL 做）。
- **快速路徑（fusion）：** 沒有設定 transform，而且 Source 和 Sink 都支援時，直接走 ora2doris 現在的「OCI → CSV」路徑，不轉 Arrow。第 4 項實測已經證明，多一層轉換就會吃掉效能。
- **其他介面：**
  - `Coordinator`：K8s Lease、PG、單機。
  - `StateStore`：PG，之後可加 Doris、S3、檔案。
  - `Scheduler`
  - `DqCheck`
  - `SecretProvider`：環境變數、K8s Secret、Vault。
  - `Notifier`：Email、Teams、Webhook。
- **plugin 怎麼加：** 第一版用 Rust trait + 編譯時註冊（Cargo feature 開關要編哪些）。動態載入（WASM）等真的有需要再做。
- **一致性測試（conformance test）：** 每個介面都有一套共用測試，所有實作都要通過。例如任何 `Coordinator` 實作都要通過「同時只有一個 leader」「過期就交出」這些測試，這樣換實作才有保障。

#### C. 所有工作都設計成可以平行：Split Enumerator + Reader

- 同意：CDC 一開始就設計成可以多個 pod 一起抓，而且所有工作都用**同一套模型**。這也是 Flink 新版 Source（FLIP-27）的模型，和 GooseDB 的 morsel 是同一個概念：
  - **Enumerator（規劃者，每個工作只有一個）：** 只負責切出 split、記錄狀態（水位、缺號、哪些 split 做完了）。工作很輕。
  - **Reader（執行者，可以很多個，分散在各 pod）：** 領 split → 抓 → 轉換 → 寫入。工作很重。
- 各模式的 split：

| 模式 | split 是什麼 | 狀態由誰持有 |
|---|---|---|
| 整表 / DataInit | ROWID 或 index 區間 | enumerator：哪些塊做完了 |
| 批次增量 | 水位區間，量大時再按 ROWID 或 index 細切 | enumerator：W |
| CDC | `SERIAL_ID` 區間（每一輪新出現的號碼）+ 缺號清單 | enumerator：高水位、缺號 |

- CDC 的運作方式：enumerator 每一輪查 `MAX(SERIAL_ID)`，算出新的區間。量小（例如少於 5 萬筆）就自己抓，省掉網路分派的成本；量大就切成多段，分給多個 reader。
- **為什麼平行不會亂：** log 只會新增，套用到 raw 時靠 `__seq` 決定新舊，所以哪一段先寫完都沒關係。
- 狀態只有 enumerator 一個人寫，所以不需要分散式鎖；enumerator 本身由 leader 分派、可以換手。

#### D. 有沒有參考 GooseDB

有，借了這些（ora2doris 第 1～3 項已經實測過）：
- **GSS 動態工作租約、大塊細切：** 用在 split 的分派。
- **立即取消（fail-fast）、並行 2PC：** 用在 Sink。
- **自動找 BE、依負載路由、准入控制（admission control）：** 用在 Sink 和 leader 的並行上限。
- **morsel 執行：** 就是 C 節的 split / reader 模型。
- **credit-based 背壓：** fetch → encode → sink 之間用「位元組額度」控制，不是用筆數，避免記憶體爆掉。
- **依目的地自動選壓縮（Auto LZ4）：** Doris 在遠端或網路慢時，自動開 CSV+zstd（第 4 項的副產品，實測只看寫入 Doris 那段快了 15%、傳輸量只剩約 1/6）。
- **AQE（執行中調整）：** 執行時依實際速度重新切 split 的大小。

不借的：
- **shuffle：** 不需要，見 G 節。
- **NVMe 多層快取：** 我們不重複讀同一份資料。
- 查詢最佳化器那一套。

以上會在 architecture.md 加一節「GooseDB 借鑑」。

#### E. 工作種類的修正

- **CdcStream 還要不要用 label 擋重複？** 要。雖然 raw 會去重，但：
  1. 2PC 本來就一定要有 label，所以擋重複不用額外成本。
  2. 對帳（Reconcile）是比對筆數，重複寫進 log 會讓筆數對不上。
  3. 重送時 log 不會越長越肥。
  - 對帳時也會用 `COUNT(DISTINCT SERIAL_ID, OP_TYPE)`，雙重保險。
- **DataInit 不用世代 +1：** 同意。DataInit 是建一張新表，舊的 `__seq` 值會跟著舊表一起換掉，所以不會跟新的比。**只有 SwitchSource 的輕量做法需要世代 +1**，因為那時舊資料還在表裡，而新來源的號碼跟舊的不能比。殭屍 pod 的防護改用 lease token，不再靠世代。
- **DataInit 目標是 CDC 時，raw 不能中斷：** 改成類似 gh-ost 線上換表的做法：
  1. 記下 P。CdcStream **照常運作，持續套用到現在的 raw**，使用者完全沒感覺。
  2. 整表寫進 shadow。
  3. 把 log 裡 `SERIAL_ID > P` 的變更也套用到 shadow（追趕）。
  4. 從這時起，每一批新的 log 同時套用到 raw 和 shadow（雙寫）。
  5. 等 shadow 追到跟 raw 一樣新（延遲小於幾秒）時，短暫暫停套用（約 1 秒），最後追一次，再換表。
  6. 換表後只套用到新的 raw，舊表保留 X 小時以便還原。
  - 這樣使用者不會看到資料「倒退回快照那一刻」。
- **DataInit 目標是批次增量：** 要先記下水位。
  1. 在整表開始抓**之前**，從 Oracle 讀 `MAX(水位欄位)` 存成 W。
  2. 整表寫進 shadow。
  3. 用 `W − 重疊時間` 對 shadow 跑一次增量，追趕。
  4. 換表，之後從 W 繼續跑增量。
  - 這期間舊的 raw 照常跑增量，所以不會中斷。
- **SwitchSource 跑完不做 DQ：** 同意，DQ 只是一個固定排程的工作。主控台可以加一個「立刻跑一次 DQ」的按鈕，但不會自動觸發。
- **Replay 的起點由使用者在介面上選：** 可以用三種方式指定：
  - 某一批（`__batch_id`）。
  - 某個號碼。
  - 某個時間：用 log 的 `CDC_CREATED_AT` 換算成號碼。
  - 送出前要先預覽「會重播多少筆」，而且要雙人覆核（第 23 題）。
- **Purge 兩種都有：** `Purge(來源, 方式 = delete | truncate_partition)`。前面工作清單只寫 delete 是我漏了，照第 34 題的結論，兩種都做。

#### F. 排程（cron）怎麼實作

- 所有工作都可以讓人設定執行時間：
  - cron 表達式 + 時區（IANA 名稱）。
  - 「立刻執行」按鈕。
  - 暫停 / 恢復。
- **實作：**
  - 排程存在 PG 的 `schedule` 表：`cron`、`tz`、`next_fire_at`、`last_fire_at`、`misfire_policy`、`overlap_policy`。
  - 只有 leader 跑排程迴圈：每秒查一次 `next_fire_at <= now()` 的排程，產生工作，再用 cron 函式庫（Rust 的 `croner` 或 `cron` crate，加上 `chrono-tz`）算出下一次時間。
  - 產生工作時用 `(schedule_id, 預定時間)` 當唯一鍵。這樣 leader 換手時，就算新舊 leader 都想觸發同一次，也只會產生一個工作。
- **漏掉的時間點（misfire，例如引擎停機時錯過的排程）：** 可以設定「補跑一次」或「跳過」，預設補跑一次。
- **上一次還沒跑完時又到時間了（overlap）：** 和 K8s CronJob 一樣有三種選擇：跳過（預設）、排隊、取消舊的。

#### G. 需要資料 shuffle 嗎？

- **不需要。** shuffle 是「把資料依 key 重新分配到不同節點」，是 join、aggregation 才需要的。我們每個 split 都是「來源一段 → 目的地」各自獨立：
  - 依 key 去重，由 Doris 的 UNIQUE KEY 和 sequence column 處理。
  - 「同一個 key 要照順序」靠 `__seq` 解決。
  - Doris 本身會把資料分到各個 tablet，那是 Doris 內部的 shuffle，不用我們做。
- **以後可以考慮的優化：** 依 tablet 所在的 BE 直接送資料（類似 GooseDB 直接 TCP shuffle 的概念），省掉 Doris 內部轉送這一段。等量大到需要時再做。

#### H. 重用現有程式（ora2doris、oradq、cdc-console、pitr-console）

- 這些都是 POC，**參考它們做得好的地方，但不直接搬程式碼**。新專案用 Cargo workspace 重新設計，介面先定好，再把 POC 裡驗證過的邏輯搬進對應的 crate：

| crate | 內容 | 參考來源 |
|---|---|---|
| `dse-core` | trait（Source、Sink、Transform、Encoder、Coordinator、StateStore…）、Arrow batch、split 模型、錯誤型別 | 新設計 |
| `dse-source-oracle` | OCI 連線、ROWID / index 切塊規劃、CDC 拉取、缺號 | ora2doris 的 fetch、切塊 |
| `dse-sink-doris` | Stream Load 2PC、找 BE、准入控制、encoder（CSV、zstd、JSON） | ora2doris 的 sink、第 1～4 項 |
| `dse-coord-k8s` / `dse-coord-pg` / `dse-coord-local` | 選主、lease、fencing token | 新寫 |
| `dse-state-pg` | checkpoint、工作表、排程 | 新寫 |
| `dse-scheduler` | cron、misfire、overlap | 新寫 |
| `dse-dq` | 來源 vs raw 的指紋比對、筆數比對 | oradq |
| `dse-server` | axum + askama 主控台、登入、角色、稽核、雙語、頁面規則測試 | cdc-console、pitr-console 的 CSS |
| `dse-cli` | 命令列（跑工作、看狀態、匯出設定） | 新寫 |

- 每個 crate 都要有單元測試；介面要有一致性測試；整合測試用 docker compose（Oracle Free + Doris + PG）。

### 第七輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答              |
|---|---|---|---|----------------- |
| 45 | DataInit（CDC）期間，raw 和 shadow 雙寫會讓 Doris 多一倍套用的負擔，可以接受嗎？ | 可以，同時進行 DataInit 的表數量由 leader 限制（預設 2 張） | 資源、architecture | 可                 |
| 46 | 排程錯過時（misfire），預設「補跑一次」可以嗎？ | 可以 | scheduler | 可                 |
| 47 | 第一版 transform 的範圍：只做內建的（改名、轉型、遮罩、過濾、計算欄位），還是一開始就要 SQL 表達式（DataFusion）？ | 只做內建，介面先留好 | dse-core、roadmap | 對先做內建的就好 但保留未來擴充性 |

### 2026-12-17 第六次討論

#### 1. 字典視圖：先試 `DBA_`，沒權限再退 `ALL_`
- 同意。做一個「字典視圖解析器」：每個來源第一次連線時，依序試 `DBA_xxx` → `ALL_xxx` → `USER_xxx`，把可以用的記下來（快取），並且在主控台的來源頁顯示「目前用的是哪一層」。
- 適用於所有字典查詢：`DBA_EXTENTS`、`DBA_TABLES`、`DBA_INDEXES`、`DBA_IND_COLUMNS`、`DBA_TAB_COL_STATISTICS`、`DBA_TAB_HISTOGRAMS`、`DBA_TAB_PARTITIONS`…
- 只要 `DBA_EXTENTS` 能用，就回到 ora2doris 原本最精準的 extent 切法，不需要抽樣。

#### 2. `SAMPLE (2.5)` 會不會很慢？會
- 列抽樣（`SAMPLE (p)`）還是會把**整張表讀過一遍**，只是少回傳一些，所以 2 億筆大概跟整表掃描一樣慢。第五次討論 A 節的 index 例子寫錯了，這裡更正。
- 改成三層，依成本從低到高：
  1. **完全不掃表：** 直接讀 Oracle 的統計資料。
     - `DBA_TAB_COL_STATISTICS`：`NUM_DISTINCT`、`NUM_NULLS`、`HISTOGRAM`。
     - `DBA_TAB_HISTOGRAMS`：如果有 height-balanced 或 hybrid 直方圖，裡面的端點值**本身就是現成的切點**。
     - 拿來選 index 和判斷值的分佈夠用了。
  2. **block 抽樣：** `SAMPLE BLOCK (0.1～1)`，只讀 0.1%～1% 的 block，秒級完成。用來算切點，分佈稍微不準就交給 GSS 動態細切吸收。
  3. **整個 index 快速掃描：** `/*+ INDEX_FFS */` 掃 index，不讀表。比掃整張表小很多，但還是要讀完整個 index，所以只在前兩層都不行時才用。
- 「抽樣 500 萬筆」的精神保留，但改用 block 抽樣取得：比例 = `500 萬 / NUM_ROWS`，換算成 block 比例。

#### 3. Enumerator / Reader 和 coordinator / worker 的關係
- 兩者是**不同層級**的角色：
  - **coordinator（leader）/ worker 是「pod 的角色」：** 叢集層級，決定誰是 leader、哪個 pod 負責什麼工作。
  - **Enumerator / Reader 是「工作內部的角色」：** 工作層級，一個工作裡誰負責規劃，誰負責搬資料。
- 對照 Flink：JobManager（coordinator）負責管理 SplitEnumerator，TaskManager（worker）執行 SourceReader。
- **我們的做法（和 Flink 不同，負擔比較分散）：**
  - Enumerator **不放在 leader 上**。每張表的 enumerator 本身就是一個「黏著工作」，分散在各個 worker pod 上。這樣 300 張表每 5 秒查 Oracle 的負擔，就不會全部壓在 leader 身上。
  - Enumerator 切出來的 split 寫進 PG 的 `split` 表。任何 pod 上的 reader 都用 `FOR UPDATE SKIP LOCKED` 去搶 split 來做。
  - **leader 不在資料路徑上，也不在 split 的分派路徑上。**

#### 4. log 層可以重複（同意你的 bronze 觀點）
- 修正第五次討論 E 節：log 層就是 bronze，**設計上就是允許重複的（at-least-once）**。
- label 的角色：
  - 同一批的重試沿用同一個 label。如果第一次其實已經成功，只是沒收到回應，Doris 會回「label 已存在」，可以直接當成功處理，省得重寫一次。這只是順便得到的好處，不是正確性的要求。
  - 補撈、重播、Reconcile 從 Oracle 重抓時，用新的 label，**允許重複**。
- DQ 和對帳一律用 `COUNT(DISTINCT SERIAL_ID, OP_TYPE)`，或用欄位加總比對，**不依賴 log 沒有重複**。
- raw（silver）靠 key + `__seq` 去重，所以 log 重複不影響 raw 的正確性。

#### 5. DataInit（CDC）不能掉資料：完整推演

**威脅：** 快照是一段時間慢慢抓的（T0 到 T1），抓的期間有些列被改，也有長交易晚 commit。

**做法和保證：**
1. **P 的取法：** 在 T0（開始抓快照之前）取 P = 低水位，也就是最小未補到的缺號 − 1；沒有缺號就等於高水位。
   - 保證：`SERIAL_ID <= P` 的變更，都在 T0 之前就已經 commit，所以一定在快照裡，或已經被之後的變更蓋過。
   - 所有「可能不在快照裡」的變更，號碼都 > P：可能是 T0 之後才 commit、晚 commit 的長交易（它的號碼是缺號，一定 > P），或新的號碼。
2. **CdcStream 從頭到尾不中斷：** 持續寫 log，也持續套用到現在的 raw。缺號補到時一樣會寫進 log。
3. **整表寫進 shadow：** 快照資料的 `__seq` = 0。
4. **追趕：** 把 log 裡所有 `SERIAL_ID > P` 的變更套用到 shadow。之後每一批新的 log 同時套用到 raw 和 shadow。
5. **換表前的檢查（任何一項不過就不換表，只告警）：**
   - 對帳 `(P, 目前高水位]`：Oracle CDC 表和 Doris log 的 `DISTINCT` 筆數要一致。
   - shadow 和 raw 依 key hash 分桶比對筆數，差異要在門檻內。
6. **換表：** 暫停套用約 1 秒 → `REPLACE WITH TABLE` → 恢復套用（只套用到新的 raw）。
7. **換表後倒退重播（你說的做法，採用）：** 把換表前 N 分鐘（預設 30 分鐘，可以設定）的 log 批次，再對新的 raw 套用一次。套用是冪等的（key + `__seq`），重套不會出錯，可以補掉換表那一瞬間任何漏掉的批次。
8. 舊表保留 X 小時，可以一鍵換回來。

**為什麼結果一定正確：**
- 快照裡每一列，都是某個號碼 ≤ 最新號碼時的值。
- 所有 > P 的變更都會照 `__seq` 套用，同一個 key 最後留下的一定是「號碼最大的那次變更」。
- 刪除（D）會變成軟刪除，B 和 U 改 UK 的情況也照 `__seq` 處理。
- 唯一的風險是 log 缺資料，這由第 5 步的對帳把關。

#### 6. Replay 也要能從 Oracle 補抓
- 主控台的重播頁可以選：
  - **來源：**
    - 從 Doris log 重新套用。
    - **從 Oracle CDC 表重抓**：重新寫進 log（允許重複），再套用到 raw。
    - 從 Oracle 來源表重抓某個範圍（ROWID 或 key 範圍，給局部修復用）。
  - **起點：** 某一批、某個號碼、某個時間。
  - **終點：** 到某個點，或到目前為止。
  - **目標：** 只寫 log，或寫 log 再套用到 raw。
- 送出前先預覽筆數，並且要雙人覆核。

#### 7. Purge 做成通用介面：Oracle 和 Doris 都要
- `Retention` 能力由 Source 和 Sink 各自實作：
  - **Oracle CDC 表：** `DELETE` 分批刪、`TRUNCATE PARTITION`。
  - **Doris log 表：**
    - 動態分區自動過期。
    - `ALTER TABLE … DROP PARTITION` 或 `TRUNCATE PARTITION`：給不是 auto partition 的表用。
    - `DELETE FROM … WHERE CDC_CREATED_AT < x`：輕量刪除，最後才用。
  - **Doris raw 表：** 軟刪除超過 N 天的列，可以選擇真正刪掉（hard delete）。
- 每張表可以各自設定保留天數和清除方式；安全條件一律是「低於所有消費者的安全點」。

#### 8. 只有一個 leader 查排程，會不會有單點故障或效能不足？
- **效能：** 不會。查排程就是每秒一條 PG 查詢：`WHERE next_fire_at <= now() LIMIT 100`，幾千個排程都很輕。
- **單點故障：** 改成**不需要 leader**。因為狀態已經放在 PG：
  - **排程：** 每個 pod 都跑排程迴圈，用 `FOR UPDATE SKIP LOCKED` 搶到期的排程，再加上唯一鍵 `(schedule_id, 預定時間)`。這樣同一次排程只會觸發一次，任何 pod 掛掉都不影響。
  - **split 分派：** 也是 PG `SKIP LOCKED`，不需要 leader。
  - **enumerator 的歸屬：** 每張表在 PG 有一筆 lease（有效期限 + token），任何閒置的 pod 都可以接手過期的 lease。
  - **總並行數上限：** 用 PG 裡的計數器（semaphore 表）控制。
- **所以 leader 只剩「優化」的工作：** 重新平衡（讓 enumerator 平均分散在各 pod，新 pod 加入時把工作搬過去一些）和清理。leader 掛掉時，**系統照常運作**，只是暫時不會重新平衡。
- leader 選舉一樣用 K8s Lease（在 K8s 上）或 PG（Docker / 實體機），但它已經不是單點故障了。

### 第八輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答         |
|---|---|---|---|------------ |
| 48 | DataInit 換表後的倒退重播，預設 30 分鐘可以嗎？ | 可以，每張表可以設定 | 第 5 節 | 可以 但可以設定     |
| 49 | 換表前的檢查沒過時：只告警、等人處理，還是自動重做一次追趕再檢查？ | 自動再追趕、再檢查一次；還是不過就告警，等人處理 | 第 5 節、主控台 | 不檢查 應該把流程測試對 |
| 50 | raw 的軟刪除資料，要不要在 N 天後真正刪掉？ | 預設不刪，每張表可以開啟 | 第 7 節 | 我有回答了        |

### 2026-12-17 第七次討論（修正第六次討論）

#### 1. 切塊統計：預設一招，其他做成選項
- **預設：`SAMPLE BLOCK`，抽到大約 500 萬筆。**
  - 比例 = `500 萬 / NUM_ROWS × 100`，最多 100%（小表就整張讀）。
  - 只需要近似值，算出切點後，大小的誤差交給 GSS 動態細切吸收。
- 每張表可以改用其他方法，主控台會附上說明：

| 選項 | 怎麼做 | 優點 | 缺點 | 適合 |
|---|---|---|---|---|
| `sample_block`（預設） | `SAMPLE BLOCK (p)`，抽到大約 500 萬筆 | 秒到分鐘級，不需要特別權限，任何表都能用 | 只是近似值；同一個 block 裡的資料常常很像，分佈可能偏 | 大部分的表 |
| `extents` | 讀 `DBA_EXTENTS`，按 extent 精準切出 ROWID 範圍（ora2doris 原本的做法） | 最精準、最快，完全不讀表 | 需要 `DBA_EXTENTS` 權限；只能用在 ROWID 切塊 | 有權限的時候 |
| `histogram` | 讀 `DBA_TAB_HISTOGRAMS` 的端點值，直接當切點 | 完全不讀表 | 要有直方圖，而且統計資料要新；只能用在 index 切塊 | 統計維護得好的表 |
| `index_ffs` | `/*+ INDEX_FFS */` 掃整個 index 算 `NTILE` | 切點精準，不讀表 | 要讀完整個 index，大表會比較久 | 資料分佈很偏、抽樣不準的表 |

#### 2. 不綁死 PG：協調功能先定義「語意」，PG 只是其中一種實作
- 第六次討論寫「reader 用 PG `SKIP LOCKED` 搶 split」，那是**實作細節**，不應該寫進架構。改成先定義介面（語意），再說明每種實作怎麼做：
  - `LeaderElection`：選出一個 leader，附 fencing token。
  - `LeaseStore`：以 key 為單位的租約（例如「表 X 的 enumerator」），可以取得、續約、到期，並附 fencing token。
  - `WorkQueue`：放入 split；`lease(worker, n, ttl)` 領工作；`renew` 續約；`complete` / `fail` 回報。同一個 split 同一時間只會有一個持有者，到期後可以被別人領走。
  - `StateStore`：checkpoint，以 compare-and-set 寫入（帶 token）。
  - `TriggerDedup`：同一個排程的同一個觸發時間，只會產生一次工作。
- **實作分兩類：**

| 類型 | 怎麼做 | 誰需要 leader | 例子 |
|---|---|---|---|
| 共用資料庫型 | 所有 pod 對等，透過資料庫的 row lock / `SKIP LOCKED` 協調 | 不需要（leader 只負責重新平衡） | PG；之後可加 MySQL 8 |
| leader 記憶體型 | leader 在記憶體裡持有佇列、lease、排程，worker 用內部 API 向 leader 領工作；leader 定期把快照寫進 StateStore | 需要 | K8s Lease 選主 + 快照存 Doris / S3 / 檔案（類似 Flink JobManager、Trino coordinator） |

- 兩類用同一套一致性測試（conformance test）驗證。**第一版就做這兩種實作**（PG、K8s Lease + 記憶體），證明介面沒有偷偷依賴 PG 的特性。

#### 3. 為什麼 Airflow 的 scheduler 要能多台？我們的呢？
- Airflow 2 開始可以跑多台 scheduler，原因有兩個：
  1. **高可用**：一台掛了，其他台繼續排。
  2. **效能**：Airflow 的 scheduler 很忙，要解析 DAG 檔、判斷上千個 task 的相依關係。
- 多台 scheduler 之間**就是靠 metadata DB 的 `SELECT … FOR UPDATE SKIP LOCKED` 協調**，所以 Airflow 官方只支援 PG 和 MySQL 8 以上跑多台 scheduler。Airflow 一樣是「綁資料庫」，只是那是它唯一的狀態儲存。
- 我們的排程工作很輕：幾千個 cron 每秒檢查一次，沒有 DAG 要解析，所以效能不是理由，**高可用才是**。
  - **共用資料庫型（PG）：** 每個 pod 都跑排程迴圈（跟 Airflow 一樣，多台同時運作），靠 `TriggerDedup` 確保只觸發一次。沒有單點故障。
  - **leader 記憶體型：** 只有 leader 在排程。leader 掛掉後，新的 leader 約 10～15 秒內選出來，錯過的觸發照 misfire 規則補跑，不會遺失，只會晚一點。正在跑的工作不受影響。
- **結論：** 排程寫在 `Scheduler` 介面後面，兩種實作都支援。

#### 4. log 層不擋重複：不再用固定的 label
- 同意，之前寫得矛盾。log 是 bronze，允許重複，所以：
  - **label 每次嘗試都不一樣**（例如 `{表}_{批次}_{uuid}`），只用來追查問題，**不拿來擋重複**。
  - 重試時直接重送。就算前一次其實已經成功，也只是多一份重複，由 raw 去重、DQ 用 `DISTINCT` 處理。
  - 2PC 仍然保留，目的是「一批要嘛全部寫入、要嘛完全沒寫入」，不是為了擋重複。
- raw 的正確性只靠 key + `__seq`。

#### 5. DataInit：用正確的設計和測試保證，不在換表前做對帳
- 拿掉「換表前對帳」那一關。正確性來自設計本身：P 取低水位、CDC 不中斷、log 至少寫一次、套用冪等。由**測試**驗證，不在執行時做檢查。
- **換表用 Doris 的原子交換：**
  ```sql
  ALTER TABLE raw.X REPLACE WITH TABLE X__shadow PROPERTIES ('swap' = 'true');
  ```
  - `swap = true`：兩張表的名字互換，而且是原子操作。換完後，舊的 raw 變成 `X__shadow`，直接當備份表。
  - 備份表保留 N 小時（可以設定），期間可以一鍵換回來，之後自動 drop。
- **換表那一刻：**
  1. 引擎自己的套用迴圈暫停（只是程式裡的一把鎖，約 1 秒）。
  2. 執行原子交換。
  3. 恢復套用。
  4. 把換表前 N 分鐘的 log 再套用一次到新的 raw（倒退重播，預設 30 分鐘）。
  - 就算暫停沒完全擋住，有某一批在交換時寫進了舊表，倒退重播也會補回來。
- **測試計畫（保證不掉資料的關鍵）：**
  - **情境測試：**
    - 快照期間有長交易，晚 commit。
    - 快照期間有人改了 UK。
    - 快照期間有刪除後再新增同一個 key。
    - 換表時剛好有一批在套用。
    - 換表時 pod 被殺掉。
    - 缺號很晚才補上。
  - **隨機測試（property-based）：** 在 Oracle 上隨機產生大量的新增、修改、刪除和改 UK，同時隨機觸發 DataInit 和 pod 重啟。最後比對 Oracle 來源表和 raw_v，必須**完全一致**。每次 CI 都跑。
- 一般的 Reconcile（缺號的安全網）和 DQ 仍然是獨立的排程工作，跟 DataInit 無關。

#### 6. Purge：Doris 只處理 log 類的表
- raw 不需要 purge（拿掉第六次討論 7 節的 raw hard delete；第 50 題作廢）。
- Doris log 表的清除方式：
  1. 動態分區自動過期（預設）。
  2. `ALTER TABLE … DROP PARTITION` 或 `TRUNCATE PARTITION`：給不是 auto partition 的表用。
  3. `DELETE FROM … WHERE CDC_CREATED_AT < x`：輕量刪除，最後才用。
- Oracle CDC 表：`DELETE` 分批刪，或 `TRUNCATE PARTITION`。

#### 前面幾輪問題的更新
- **第 49 題作廢**：換表前已經不做檢查了。
- **第 50 題作廢**：raw 不做 purge。

### 2026-12-17 第八次討論

#### 1. 協調的兩類實作有什麼差異

| 面向 | 共用資料庫型（PG） | leader 記憶體型（K8s Lease） |
|---|---|---|
| 狀態放哪 | 全部在 PG，每次領工作、續約、完成都是一筆交易，**隨時都已經持久化** | 在 leader 的記憶體裡，每 N 秒存一次快照到 Doris / S3 / 檔案。兩次快照之間的變化，只存在記憶體 |
| pod 之間的關係 | 對等。每個 pod 直接找 PG 領工作、觸發排程 | 主從。worker 透過內部 API（HTTP/gRPC）向 leader 領工作；只有 leader 排程 |
| 一個 pod 掛掉 | 它的 lease 到期後，別的 pod 接手。其他 pod 完全不受影響 | worker 掛掉：同左。**leader 掛掉**：約 10～15 秒內不會分派新工作、也不會觸發排程（已經在跑的照跑）；新 leader 讀快照，再請各 worker 回報手上的工作，然後恢復 |
| 外部依賴掛掉 | **PG 掛掉 = 整個協調停擺**：不能領新工作，也不能寫 checkpoint。所以 PG 本身要做 HA（例如 Patroni） | K8s API / etcd 掛掉：選不了主，leader 續約失敗就會自己退位 → 停擺。快照存放處掛掉：只是暫時存不了快照，還能繼續跑 |
| 腦裂（兩個 pod 都以為自己是 leader） | 不存在。根本沒有主，鎖由資料庫保證 | 要自己處理：舊 leader 網路斷掉、還不知道自己已經失去 lease → 所有寫入都要帶 fencing token；lease 到期判斷要預留時鐘誤差 |
| 效能 | 每次操作是一次 DB 交易（毫秒級），每秒幾千次沒問題 | 記憶體操作（微秒級）。所有 worker 都連到 leader，但以 300 張表的規模，負擔很小 |
| 實作難度 | **低**：鎖、交易、持久化都由 PG 處理 | **高**：要自己做佇列、恢復流程、內部 API、fencing、快照 |
| 看得到在跑什麼 | 直接用 SQL 查 PG | 要透過 leader 的 API 查 |
| 額外組件 | 需要一套 PG（最好有 HA） | 只需要 K8s，加上一個放快照的地方（Doris 已經有了） |
| 適合 | Docker / 實體機；或公司已經有 HA 的 PG | 在 K8s 上，不想多維運一套 PG |

**一句話：** PG 型是把「可靠」交給資料庫，簡單但多一個依賴；leader 型是自己做可靠性，少一個依賴但程式比較複雜。

**建議：** 因為已經決定用 PG（第 40 題），**PG 型當預設，先做**。leader 型第二個做，用同一套一致性測試證明介面沒有綁死 PG。

#### 2. Purge 更正：raw 也支援，和 log 一樣三種
- 我誤會了，更正第七次討論 6 節：**raw 也支援同樣三種清除方式**，每張表各自設定，預設不清。
  1. 動態分區自動過期。
  2. `ALTER TABLE … DROP PARTITION` 或 `TRUNCATE PARTITION`：給不是 auto partition 的表用。
  3. `DELETE FROM … WHERE <時間欄位> < x`：輕量刪除，最後才用。
- raw 的時間欄位由使用者指定，例如業務日期或 `__doris_updated_at`，因為 raw 不一定有 `CDC_CREATED_AT`。
- 注意：raw 是 UNIQUE KEY 表，分區欄位必須包含在 key 裡面（Doris 的限制）。所以想用分區清除的 raw 表，建表時就要規劃好分區欄位。
- Oracle CDC 表：`DELETE` 分批刪，或 `TRUNCATE PARTITION`（不變）。

### 2026-12-17 第九次討論

#### 1. 可以支援到幾張表？（粗估，之後實測）

假設：CDC 每 5 秒一輪，每張表每輪對協調層大約 3 次操作（續約、回報 split、更新 checkpoint），每張表的狀態約 10 KB（含缺號清單）。

| 環節 | 300 張 | 3,000 張 | 10,000 張 | 上限大概在哪 |
|---|---|---|---|---|
| leader 記憶體型：RPC | 180 次/秒 | 1,800 次/秒 | 6,000 次/秒 | 一台 Rust（axum/tonic）的 leader 每秒處理幾萬次簡單 RPC → **約幾萬張表** |
| leader 記憶體型：記憶體 | 3 MB | 30 MB | 100 MB | 不是瓶頸 |
| 快照（只寫有變動的表） | 很小 | 每 N 秒幾 MB | 每 N 秒數十 MB | 要做**增量快照**（只寫有變的表），不然每次寫全部會變瓶頸 |
| PG 型：交易 | 180 次/秒 | 1,800 次/秒 | 6,000 次/秒 | 一般 PG 每秒幾千筆小交易 → **約 1～2 萬張表**（批次寫入可以再高） |
| **Oracle：輪詢查詢** | 60 次/秒 | 600 次/秒 | 2,000 次/秒 | **真正的瓶頸之一**，對正式機是負擔 |
| **Doris：Stream Load 次數** | 60 次/秒 | 600 次/秒 | 2,000 次/秒 | **真正的瓶頸之一**：小批次太多次，會讓 Doris 的版本數暴增，觸發 compaction 壓力，甚至出現 `-235 too many versions` |

**結論：** 協調層（不管 leader 型還是 PG 型）撐到上萬張表沒問題；**真正的上限在 Oracle 被查詢的頻率和 Doris 寫入的次數**。

**要撐到幾千張表，需要的設計：**
1. **依活躍度調整輪詢間隔：** 有資料的表每 5 秒查一次；連續幾輪沒資料，就逐步放慢到 30～60 秒；一有資料，馬上恢復 5 秒。大部分的表其實很安靜，查 Oracle 和寫 Doris 的次數可以降一個數量級。
2. **log 寫入用 Doris group commit（`group_commit = async_mode`）：** Doris 會在 BE 端把很多次小寫入合併成一個版本，大幅減少版本數。log 是 bronze、允許重複，所以不需要 2PC，剛好可以用 group commit（group commit 不能跟 2PC 一起用）。
3. **raw 的套用依量調整頻率：** 量小時累積幾輪再套用一次，不超過延遲目標（30 秒內）。

**目標：** 第一版以「3,000 張表、平常 30 秒內」為設計目標並做壓力測試；300 張是輕鬆範圍。

#### 2. checkpoint（StateStore）第一版就支援 S3、Doris、PG
- 介面：`load(表)`、`save(表, 狀態, token)`（帶 fencing token，舊的持有者寫不進去）、`save_batch(多張表)`（增量快照，只寫有變動的表）。
- 三種實作，fencing 各自怎麼做：

| 實作 | 存放方式 | fencing（擋掉舊持有者的寫入） |
|---|---|---|
| PG | 一張表一列 | `UPDATE … WHERE token <= :token` |
| Doris | UNIQUE KEY 表，一張表一列 | **把 token 當成 sequence column**：token 比較大的寫入才會生效，舊持有者寫進來的會自動輸掉 |
| S3（含 MinIO） | 一張表一個物件，例如 `checkpoints/{表}.json` | 條件寫入（`If-Match` ETag，AWS S3 從 2024 年起支援，MinIO 也支援）：讀到的版本跟寫入時不一樣就失敗；token 也寫在物件裡一起比對 |

- 都用同一套一致性測試：寫入後讀得回來、舊 token 寫不進去、批次寫入要嘛全部成功、要嘛可以重試。

### 第九輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答 |
|---|---|---|---|---|
| 51 | 依活躍度調整輪詢間隔（安靜的表最慢 60 秒查一次）可以嗎？這表示安靜很久的表，第一筆變更最慢要 60 秒才看得到 | 可以，最慢間隔可以逐表設定；重要的表可以固定 5 秒 | 延遲目標（第 9 題） |  |
| 52 | log 寫入改用 group commit（不用 2PC），可以嗎？ | 可以 | sink、測試 |  |
| 53 | 公司有 S3 或 MinIO 嗎？ | 有 MinIO | StateStore 的預設 |  |

### 2026-12-18 第十次討論

#### 1. log 寫入：不用 async，group commit 改成「關閉 / sync」二選一
- Doris group commit 有三種模式：
  - `off_mode`：一般的 Stream Load。
  - `sync_mode`：BE 把多次寫入合併成一個版本，**等資料真的 commit 並且看得到之後才回應**，可靠程度跟一般寫入一樣。
  - `async_mode`：只寫完 WAL 就回應，資料還沒真正寫入。**不允許使用。**
- 做法：每張表可以設定 `off` 或 `sync`，預設 `off`。表很多、寫入次數高時，再改用 `sync`。
  - `sync` 的代價：每次寫入要等合併的週期（表屬性 `group_commit_interval_ms`，預設 10 秒，可以調到 1～2 秒）。延遲會加上這段時間，所以要在 30 秒的目標內設定。
- 就算不用 group commit，下面第 2 點的「合併小批次」和第 4 點的「變更偵測」也已經能大幅降低寫入次數。

#### 2. 寫入與套用的批次：筆數 + 秒數雙重條件，記憶體不夠就退避
- 適用在三個地方：寫進 log、從 log 套用到 raw、批次模式寫進 raw。
- **觸發條件（先到先做）：**
  - 累積到 `max_rows`（例如 50 萬筆），或 `max_bytes`（例如 256 MB）。
  - 或距離上次寫入已經過了 `max_wait`（例如 15 秒）。
  - 預設值要確保整體延遲在 30 秒內，每張表都可以調整。
- **合併：** 很多小批次合併成一次。套用到 raw 時，就是一次處理 `__batch_id` 從 a 到 b 的範圍。
- **記憶體不足時退避（AIMD）：**
  1. Doris 回報記憶體不足（例如 `MEM_LIMIT_EXCEEDED`），或引擎自己的記憶體超過門檻 → 批次大小**減半**，然後重試。
  2. 連續成功幾次之後，再**慢慢加回來**（每次加 10%），最多回到設定的上限。
  3. 減到下限還是失敗 → 告警，那張表暫停，等人處理。
- 每張表目前的批次大小和退避次數都做成指標，主控台看得到。

#### 3. S3 不支援條件寫入怎麼辦
- **改成「只新增、不覆蓋」的物件**（Delta Lake / Iceberg 的思路），**不需要條件寫入**：
  - 每次存 checkpoint 都寫成一個新的物件：`checkpoints/{表}/{token:020}-{序號:020}.json`。token 是持有者的 fencing token，序號是該持有者自己遞增的號碼。
  - 讀取（只在啟動和換手時）：列出這個表的前綴，取 **(token, 序號) 最大的那個**。
  - 舊的持有者就算還在寫，它的 token 比較小，**寫進去也不會被讀到**。fencing 是在讀取時決定，不是在寫入時擋。
  - 定期清除舊物件，例如每張表只保留最近 10 個。
- 前提：列出物件的結果要是即時一致的。AWS S3（2020 年起）和 MinIO 都是；比較舊的 S3 相容儲存（例如舊版 Ceph）要先測過。
- 結論：**S3 實作一律用這種做法**，有沒有條件寫入都能用，不用分兩套。

#### 4. 輪詢間隔可以動態調整 + 新增「變更偵測」
- 可以動態：每張表的最短 / 最長間隔都能在主控台調整，**不用重啟**就生效；間隔也會依活躍度自動調整。
- **更好的做法：變更偵測（change probe）**，讓安靜的表也能很快看到第一筆變更：
  - 每個來源每 2～5 秒只跑**一條**查詢，一次問所有 CDC 表的最大號碼：
    ```sql
    SELECT 'T1', MAX(SERIAL_ID) FROM CDC_T1
    UNION ALL SELECT 'T2', MAX(SERIAL_ID) FROM CDC_T2
    UNION ALL …
    ```
  - 每一段走的都是 `INDEX FULL SCAN (MIN/MAX)`，只讀 index 最右邊的 1～2 個 block，300 張表加起來大約幾毫秒。
  - 只有最大號碼變了的表，才去真正拉資料、寫 Doris。
  - 缺號補撈不受影響（缺號清單不是空的表，照它自己的節奏補撈）。
- 效果：**所有表的延遲都在 2～5 秒的偵測間隔內**，安靜的表不會再等到 60 秒；Oracle 只多了每個來源每幾秒一條很便宜的查詢；Doris 只有真的有資料的表才寫入。
- 表很多時（例如超過 500 張），把查詢拆成幾段，避免單一 SQL 太長。

### 第十輪新問題

| # | 問題 | 先這樣假設 | 影響 | 你的回答 |
|---|---|---|---|---|
| 54 | 批次的預設值：50 萬筆 / 256 MB / 15 秒，可以嗎？ | 可以 | 延遲、記憶體 |  |
| 55 | 變更偵測取代第 51 題的「安靜的表放慢到 60 秒」，可以嗎？ | 可以，第 51 題作廢 | 延遲、Oracle 負擔 |  |

### 2026-12-18 決定（對話中確認）
- **S3 StateStore：** 同意採用「只新增、不覆蓋」的物件。S3 只做這一種實作。
- **變更偵測（change probe）：** 要做，但**預設關閉**，每個來源可以各自開啟。
  - 關閉時（預設）：每張表照自己的輪詢間隔拉，間隔依活躍度自動調整；最短 / 最長間隔可以在主控台動態修改，不用重啟（第 51 題成立）。
  - 開啟時：照第十次討論 4 節，由偵測結果決定哪些表要拉。
  - 第 55 題就此結案。

### 2026-12-18 第 42～55 題的回答整理
- **42：** 不能用 `DBMS_PARALLEL_EXECUTE` → 切塊統計預設 `sample_block`。
- **43：** 統計資料有更新但不頻繁 → `histogram` 選項可能不準，預設 `sample_block` 是對的；主控台會顯示統計資料的最後更新時間（`LAST_ANALYZED`）。
- **44：** 每次寫入就產生一個新的 ID（類似版本號），不需要沿用舊 ID → raw 加一個 `__write_id BIGINT`，由引擎用雪花算法產生，套用時不用回查，沒有額外成本。
- **45、46：** 同意（DataInit 雙寫的負擔、misfire 補跑一次）。
- **47：** 第一版只做內建 transform，介面保留擴充性。
- **48：** 換表後倒退重播，預設 30 分鐘，每張表可以設定。
- **49、50：** 已經在對話中結案（不檢查，靠測試；raw 也支援三種 purge）。
- **51、55：** 已經在對話中結案（變更偵測預設關閉；輪詢間隔動態調整）。
- **52：** 對話中確認不允許 async → group commit 只有「關閉（預設）」或「sync」兩種。
- **54：** 對話中確認：筆數 + 秒數雙重條件，合併小批次（例如 50 萬筆或 15 秒），OOM 時退避。
- **53：** 尚未回答（公司有沒有 S3 / MinIO）。
- **53：** 公司用 MinIO → StateStore 的實作 PG、Doris、S3（MinIO）都支援；預設用 PG（第 40 題），MinIO 可以在設定裡切換。

### 2026-12-18 整理
- 以上十次討論的結論已經寫進 README、design.md、architecture.md、schema.md、roadmap.md。之後有新的問題或討論，一樣加在這個檔案的最下面。

### 2026-12-18 第十一次討論
- **metadata 欄位一路帶到 raw：** Oracle 的 `SERIAL_ID`、`OP_TYPE`、`CDC_CREATED_AT` 從 CDC 表帶到 log 再帶到 raw；log 和 raw 各有雪花 ID（`__log_id`、`__write_id`）；另外記錄來源、世代、`__seq`、批次、模式、工作、split、pod、讀取時間、寫入時間。使用者看 `raw_v`，`__` 開頭的欄位全部過濾掉。已更新 schema.md。
- **主控台的設定放在哪：** 新增 `ConfigStore` 介面，兩種模式都持久化，不會只放在記憶體。
  - PG 模式：設定、帳號、稽核、工作歷史都在 PG；樂觀鎖 + `LISTEN / NOTIFY` 通知其他 pod。
  - leader 記憶體模式：存在 Doris 的 `dse_meta`；所有修改都轉給 leader，由 leader 唯一寫入、再通知其他 pod；只有租約、split 佇列、排程觸發紀錄放在 leader 記憶體（定期快照）。
  - 密碼兩種模式都不存，用 K8s Secret。已更新 architecture.md 6.1 節。

### 2026-12-18 第十二次討論：設定變更怎麼通知其他 pod
- `LISTEN / NOTIFY` 是 PG 原生功能，但**第一版不用**。
- `ConfigStore` 介面提供 `watch()`：回報「設定版本變了」。
- 第一版的實作一律用**輪詢**：每個 pod 每 2～5 秒查一次 `config_version`（一個數字），變了才重新載入。PG、Doris 都能用，不綁 PG。設定很少改，幾秒的延遲可以接受。
- 之後需要更即時時，PG 實作可以在 `watch()` 底下加 `LISTEN / NOTIFY` 加速，同時保留輪詢當備援。
- 不急著用 `LISTEN / NOTIFY` 的原因：
  - 要一條專用的長連線。
  - 經過 PgBouncer 的 transaction pooling 時收不到通知。
  - 斷線期間的通知會遺失，重連後還是要重新載入。
  - 只有 PG 有這個功能。

### 2026-12-18 第十三次討論：物件儲存用哪個 Rust crate
- 用 **`object_store`**（Apache Arrow 專案）。projects 裡的 datafusion、arrow-rs、slatedb、sail、rustfs 都用它。
  - 一套 API 支援 S3 / MinIO、GCS、Azure、本機檔案、記憶體。**測試可以直接用 `InMemory` 或 `LocalFileSystem`**，不用起 MinIO。
  - 支援條件寫入：`PutMode::Create`（物件不存在才寫，對應 `If-None-Match`）和 `PutMode::Update(版本)`（版本相符才寫，對應 `If-Match`）。我們「只新增、不覆蓋」的做法不需要條件寫入；MinIO 支援時，可以用 `PutMode::Create` 多一層保護，防止同一個物件名被寫兩次。
- 另一個選擇是 **OpenDAL**（Apache 專案），支援的後端更多（HDFS、SFTP 等）。slatedb 透過 `object_store_opendal` 兩個都支援。我們只需要 S3 / MinIO，用 `object_store` 就夠了。
- **參考：** slatedb 的 `slatedb-txn-obj` 在物件儲存上做「帶 fencing 的 manifest 更新」，跟我們的 checkpoint 問題幾乎一樣，實作 `dse-state-s3` 時可以參考。

### 2026-12-18 第十三次討論（修正）：改用 OpenDAL
- 你想到的是 **OpenDAL**（Apache 專案，口號「One Layer, All Storage」）。比較後，**改用 OpenDAL**：

| | OpenDAL | `object_store` |
|---|---|---|
| 支援的儲存 | 50 種以上：S3 / MinIO、GCS、Azure、HDFS、SFTP、本機、記憶體… | S3 / MinIO、GCS、Azure、本機、記憶體 |
| 內建 layer | 重試、逾時、並行上限、日誌、指標（Prometheus）、tracing，用疊加的方式加上去 | 要自己包 |
| 條件寫入 | `if_not_exists`、`if_match`（依後端能力，執行時用 `capability()` 查） | `PutMode::Create`、`PutMode::Update` |
| 誰在用 | RisingWave（projects 裡有）、Databend、GreptimeDB、slatedb（選配） | DataFusion、arrow-rs、Arroyo、sail、rustfs、slatedb |

- 選 OpenDAL 的理由：
  - 跟我們「通用介面、之後可以換後端」的方向一致，換儲存只要改設定。
  - 重試、逾時、指標這些 layer 是現成的。
  - RisingWave 也是串流系統，而且也用它存狀態。
- 測試用 OpenDAL 的 `memory` 或 `fs` 後端，不用起 MinIO。
- `dse-state-s3` 包在 `StateStore` 介面後面，之後要換回 `object_store` 也只影響這個 crate。

### 2026-12-18 實作決策：StateStore 的保證分兩級
- **共同保證（所有實作都要做到）：**
  1. 讀取時，不會讀到 token 比該表目前最高 token 還小的寫入。
  2. 舊持有者的寫入，可以在寫入時就被拒絕，也可以寫入成功但永遠不會被讀到。
  3. `save_batch` 只保證「每張表各自是原子的」，不保證跨表一起成功；部分成功時要逐表回報，讓呼叫端重試。
- **嚴格保證（選配，用 capability 宣告）：** 寫入時就拒絕舊 token、`save_batch` 跨表原子。記憶體版和 PG 版都要做到；S3 版只做到共同保證。
- 理由：正確性不靠 checkpoint（log 至少一次 + raw 冪等套用），checkpoint 只是讓重啟時少重播一點。

### 2026-12-18 實作決策：本機的 S3 改用 SeaweedFS
- MinIO 已經不再在 Docker Hub 公開發布 image（`minio/minio`、`minio/mc` 拉不到，quay.io 也要登入）。
- 本機開發和測試改用 **SeaweedFS**（`chrislusf/seaweedfs`，本機已經有這個 image）的 S3 相容模式。正式環境照樣用公司的 MinIO。
- 不使用第三方重新打包的 MinIO image（例如 `pgsty/minio`），因為來源不可信。
- 程式只依賴 S3 API（OpenDAL 的 s3 後端），compose 的服務名稱和環境變數用中性的 `s3` / `DSE_S3_*`。
- 上線前要在公司的 MinIO 上再跑一次 S3 整合測試。

### 2026-12-18 stage 0 實測結果（詳見 docs/spikes/stage0.md）
- `LARGEINT` 可以當 sequence column → 正式採用。
- group commit `sync`：不能自訂 label；和 2PC 同時開時，Doris 不會報錯，而是默默關掉 group commit → 設定直接禁止這個組合。
- **原子交換時正在進行的 Stream Load 會回報成功，但資料默默遺失** → 新增「寫入閘門」：交換前先擋下並等完所有寫入（design 8.4）。view 會跟著表名換到新表。
- raw 用 `TRUNCATE` / `DROP PARTITION` 清除會連 `__seq` 一起清掉，之後重播更舊的變更會讓列「復活」→ Replay 的起點不能早於被清掉的範圍。
- `__doris_updated_at` 不能用（Doris 保留字首）→ 改名為 `__written_at`。
- `SAMPLE BLOCK` 切點不均（CV 0.94）→ 切點數設為 reader 數的 4～8 倍，搭配 GSS 動態細切。
- 100 萬筆 log → raw 套用 0.70 秒，結果和參考實作完全一致。
- S3 整合測試在 SeaweedFS 上 6/6 通過。

### 2026-12-18 實作決策：Oracle 整合測試在 Linux 容器裡跑
- macOS arm64 沒有可用的 Oracle Instant Client（`libclntsh.dylib`），所以需要 Oracle 的整合測試改在 Linux 容器裡跑。容器掛載 repo，加入 Oracle 所在的 docker network，設定 `LD_LIBRARY_PATH` 指向 Instant Client。
- 目前暫時借用 test_doris_pipeline 的 `ora2doris-dev` image（已經內含 Instant Client）。之後在 `dev/` 做 dse 自己的測試 image，並由 `scripts/it.sh` 統一呼叫。
- 正式環境本來就是 Linux 容器（K8s），跟這個做法一致。
- NUMBER 對照：`NUMBER(p,0)` 且 p ≤ 18 → Int64；其他有精度的 → Decimal128；沒有指定精度的 `NUMBER` 暫時對到 `DECIMAL(38,10)`，之後要能逐欄覆寫。

### 2026-12-18 決策：metadata 欄位可以讓使用者改名，並記錄設定
- 每個 metadata 欄位（`__seq`、`__serial_id`、`__op`、`__is_deleted`、`json_payload` 等）有固定的邏輯代號（例如 `seq`），實際欄位名稱可以改。程式一律用邏輯代號查實際名稱，不寫死 `__` 開頭的名字。
- 兩層設定：全域命名規則，加上單表覆寫。建表時算出實際名稱，連同版本號凍結在該表的設定（ConfigStore）裡；之後每次改名都留一筆歷史（誰、何時、原因）和稽核紀錄。
- 每個 metadata 欄位的 Doris COMMENT 寫上 `dse:meta=<邏輯代號>`，光看表也能對回去。
- `raw_v` 依照這份對應隱藏 metadata 欄位，不再靠 `__` 字首判斷。
- 名稱規則：英數字和底線、字母或底線開頭、最長 64 字、不能用 `__doris_` 開頭、彼此不重複，也不能和來源欄位撞名（不分大小寫）。
- 已建好的表要改名：走雙人核可，在寫入閘門保護下對 log / raw / shadow 執行 `ALTER TABLE ... RENAME COLUMN`，再重建 `raw_v`。Doris 不允許改名的欄位（sequence 欄、key 欄、分區欄，待實測確認）只能在建表時決定。
- 基礎型別：`crates/dse-core/src/meta_columns.rs`。

### 2026-12-18 決策：SwitchSource 往回重跑的時間要涵蓋最長交易
- 實測發現：切換來源時往回重跑的範圍，如果比還沒 commit 的長交易短，這筆交易在新來源上的 SERIAL_ID 會落在起點之前，之後 commit 了也永遠不會被抓到。
- 規則：往回重跑的長度不能短於最長交易時間。依來源群組設定，預設 90 分鐘（最長交易約 1 小時，再加 30 分鐘餘裕）；另設 `max_transaction_duration`，重跑長度比它短時設定直接報錯。
- 起點之後還看不到的 SERIAL_ID，在新來源上一樣當成 hole 追蹤，跟平常的 CDC 相同。
- 先前討論中舉例的「往前跑 30 分鐘」因此改成預設 90 分鐘，可以調整。

### 2026-12-18 新問題（請回答）

| # | 問題 | 背景 | 選項 | 我的建議 | 你的回答 |
|---|---|---|---|---|---|
| Q56 | 切換來源後，新來源起點以下的 hole 要不要在一段時間後關掉？ | 切換時新來源從「起點的前一號」開始抓，起點以下還沒出現的 SERIAL_ID 會變成 hole。若新來源的資料都在往回重跑的範圍內，起點會是 0，形成一個從 0 開始的永久 hole。這不會掉資料，但 DataInit 的起點 P 會被卡在 0，每次 DataInit 都要把整張 CDC 表重讀一遍，很慢。 | A：維持現狀，hole 永遠不關（最保守，DataInit 變慢）；B：切換後超過 `max_transaction_duration`，把這段範圍最後再讀一次、套用讀到的資料，然後關掉 hole；C：只有手動確認後才關 | B：超過最長交易時間後，不可能還有沒 commit 的交易，最後再讀一次就能安全關掉 | |

### 2026-12-19 決策：Q56 採用 B（使用者授權由協調者決定）
- 切換來源後，新來源起點以下的 hole，等過了 `max_transaction_duration`（從切換完成的時間算起），把這段範圍最後再讀一次，套用讀到的資料，然後關掉 hole。
- 理由：超過最長交易時間後，舊交易不是已經 commit（最後這次讀得到），就是已經 rollback（本來就不該有資料），所以關掉不會掉資料。
- 關閉時寫一筆稽核紀錄（範圍、最後一次讀到幾筆、時間）。最後一次讀取失敗就不關，下一輪再試。
- 一般 CDC 的 hole 規則不變：只有 SwitchSource 產生的起點以下那段適用這條。

### 2026-12-19 決策：本機資源與 3000 表測試
- Mac 是 24 GB / 12 核，colima VM 維持 8 核 / 16 GB，不再加大，保留給 macOS 和 agent 使用。
- 3000 表測試不停掉 test_doris_pipeline，直接用現有的 Doris 和 Oracle，在延遲優化完成後跑。目標是驗證協調層（lease、PG QPS、worker 記憶體、failover）在 3000 表下的擴展性，寫入速率降低，延遲目標不套用。記憶體保護線照舊；如果碰到保護線，就把它記成單機硬體的上限，不算失敗。

### 2026-12-19 決策：協調模式與各種存放處各自選擇
- **協調模式（選主、租約、工作隊列、並行名額）：** `pg`、`k8s`（K8s Lease，工作隊列在 leader 記憶體）、`local`（單節點）。內嵌 Raft、S3 條件寫入選主、Cassandra 都評估過，這一版不做。
- **系統資料（設定、帳號、API token、核准請求、登入 session、稽核紀錄）：** 從 `pg`、`doris`、`s3`、`sqlite` 選，和協調模式無關。上了 K8s 不需要 PG。不用 ConfigMap / CRD。稽核預設跟系統資料同一個存放處，也可以分開設定。
- **checkpoint：** 從 `pg`、`doris`、`s3`、`sqlite` 選，同樣和協調模式無關。
- **登入 session：** 維持 server 端存放（cookie 只放隨機 ID），存在選定的系統資料存放處，所以可以單獨撤銷某個 session。不改成簽章 cookie。
- **SQLite：** 只用於單節點（`local` 協調，server 和 worker 在同一台機器），WAL 模式，檔案要在本機磁碟，不支援多副本；Helm 與文件要標明。
- **K8s 模式的預設：** 系統資料與 checkpoint 預設用 Doris（一定存在），可以改成 S3 或 PG。
- **限制：** 選了 PG 的角色就要提供 PG 連線網址，跟協調模式無關。
- **測試：** 所有存放處都跑同一套一致性測試；協調 × 系統資料 × checkpoint 的組合全部做端到端測試（含 SQLite 單節點組合），測試與腳本都留在 repo，報告放 `docs/bench/`。
- 內嵌 Raft 評估：能用約 2～3 週、可上正式約 4～6 週，列為之後有需要再評估。

### 2026-12-19 決策：加做 S3 協調（選配），並提示相容性
- 協調模式加上 `s3`：用 S3 條件寫入選主、續約，term 當 fencing token；成為 leader 後跟 `k8s` 模式一樣，工作隊列在 leader 記憶體、其他 pod 透過內部 RPC 找它。這樣 Docker / 實體機沒有 PG 也能多節點、全部用 S3。
- 實測（`scripts/s3-cas-check.sh`）：SeaweedFS 與 MinIO RELEASE.2026-12-14 都支援 `If-None-Match: *` 與 `If-Match`，20 個寫入者同時搶同一版本只有 1 個成功。
- 優先用 `If-Match`；只支援 `If-None-Match` 時改用「每一任 leader 建一個新物件」；兩者都不支援就不能用 S3 協調（只靠 S3 無法安全選主，Iceberg、Delta Lake 早期也要外接 catalog 或 DynamoDB），改用 `pg` 或 `k8s`，系統資料與 checkpoint 仍可放 S3。
- 程式啟動時先自我檢測條件寫入，不支援就直接報錯並說明原因，不在不安全的情況下執行。
- 文件、Helm values 註解、`dse` 啟動訊息都要提示：部分 S3 相容儲存（例如較舊的 Ceph RGW、部分 NAS 內建 S3）可能不支援，上線前先跑 `scripts/s3-cas-check.sh`。
- 排在「存放處各自選擇」之後做，一樣要過一致性測試、故障演練，並納入組合測試。

### 2026-12-19 決策：本機測試以資料正確性為主，縮小規模
- 本機（24 GB Mac、colima 12 GiB）以**資料正確性**為主：systest、chaos、擴縮、k8s 端到端、組合矩陣都維持，表數維持小規模（4～20 張）。
- 本機規模測試上限：**50 張表、300 秒**，只當效能回歸檢查（延遲有沒有變差、會不會掉資料），不追 p95 / p99 目標。
- 300 表、3000 表的延遲目標與 Doris 連線數調校，移到公司測試環境驗證。
- 3000 表的**協調層**可以在本機用假的來源與目的地模擬（只用 PG 協調、不連 Oracle / Doris），驗證租約、工作分配、PG QPS、接手時間，記憶體用量小。
- 原因：本機 Doris 單一 BE、記憶體 5G，大規模測試量到的是本機極限，不是程式的效能；而且多次讓 colima VM 因 macOS 記憶體不足被砍掉。

### OOM 暫停後的恢復（2026-12-20 決定）

- 批次縮到 AIMD 最小值後，Doris 還回 `MEM_LIMIT_EXCEEDED` 時，先在最小值重試幾次（中間要退避），還是失敗才暫停這張表並發告警。
- 暫停後**自動恢復**：冷卻一段時間後再試；連續暫停時，冷卻時間逐次加長，並升級告警；達到次數上限就停在手動恢復，並發最高等級告警。
- 重試次數、冷卻時間、上限都可以設定。暫停期間資料留在 log，checkpoint 不前進，不會掉資料。

## 2026-12-25 文件更正

本檔為只新增（append-only）的討論紀錄；以下列出前面討論段落中已被後續決策或現行實作取代的內容：

1. **批次寫入預設值（第十次討論第 2 點「累積到 `max_rows`（例如 50 萬筆），或 `max_bytes`（例如 256 MB）」、第 54 題「50 萬筆 / 256 MB / 15 秒」）**
   - 現行實作預設值為：`max_rows = 10,000`（`crates/dse-engine/src/cdc.rs:101`、`crates/dse-pipeline/src/context.rs:422`，AIMD 上限為 5 倍即 50,000）、`max_bytes = 64 MiB`（`cdc.rs:102`、`docs/load-safety.md`）、`max_wait = 2 秒`（`crates/dse-core/src/batching.rs:25`，可由單表 `max_wait_ms` 或 `DSE_PIPELINE_MAX_WAIT_MS` 覆寫）。
2. **`sample_block` 預設抽樣目標（第七次討論第 1 點「預設：`SAMPLE BLOCK`，抽到大約 500 萬筆」）**
   - 現行實作已下修為 `DEFAULT_SAMPLE_TARGET_ROWS = 200_000`（`crates/dse-source-oracle/src/planner.rs:20`，見 `docs/backlog/audit-backlog-2026-12-22.md` WP-02），並依表筆數自動調整切塊數（每塊目標 200 萬筆，8～512 塊）。
3. **以固定 label 擋重複（第一次討論第 5 點「label 冪等保證不會重複寫」、分散式架構與資料流「label 由號碼範圍算出來，重送會被 Doris 擋下」、第四次討論「label 冪等，不會重複寫」）**
   - 已被第六次討論第 4 點與第七次討論第 4 點取代：log 層採 at-least-once、允許重複，label 每次嘗試不同（`{表}_{批次}_{uuid}`），僅供追查問題，不用來擋重複；`sync` group commit 模式下不送 label header。
4. **raw 不做 purge（第七次討論第 6 點與第 50 題「第 50 題作廢：raw 不做 purge」）**
   - 已被第八次討論第 2 點取代：raw 支援與 log 相同的三種清除方式（預設關閉，須顯式開啟 `allow_raw_purge`），且使用分區清除時 Replay 須受 `purge_guard` 保護。
5. **列抽樣 `SAMPLE (2.5)` 範例（第五次討論 A「抽樣約 500 萬筆：`SELECT k FROM t SAMPLE (2.5)`」）**
   - 第六次討論第 2 點已更正為改用 `SAMPLE BLOCK`（避免 `SAMPLE (p)` 全表掃描），且現行預設抽樣目標已下修為 20 萬筆（同上第 2 點）。
