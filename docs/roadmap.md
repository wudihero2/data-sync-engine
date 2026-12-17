# 開發順序

> 2026-12-18 依 [open-questions.md](open-questions.md) 的討論整理。每個階段做完都要能跑、有測試、可以 demo，下一個階段才開始。

## 1. Cargo workspace

POC（ora2doris、oradq、cdc-console、pitr-console）只當參考，不直接搬程式碼。

| crate | 內容 | 參考 |
|---|---|---|
| `dse-core` | 所有 trait（Source、Sink、Transform、Encoder、LeaderElection、LeaseStore、WorkQueue、TriggerDedup、ConcurrencyLimiter、StateStore、ConfigStore、Scheduler、DqCheck、SecretProvider、Notifier）、Arrow batch、split 模型、`__seq` 編碼、雪花 ID、錯誤型別、一致性測試套件 | 新設計 |
| `dse-source-oracle` | OCI 連線、字典視圖解析、切塊規劃（四種方法）、CDC enumerator（hw + 缺號）、二分搜尋、變更偵測、Retention | ora2doris |
| `dse-sink-doris` | Stream Load（2PC、group commit off / sync）、找 BE、准入控制、Encoder（CSV、zstd、JSON）、`apply_log_to_raw`、原子交換、Retention、AIMD 退避 | ora2doris 第 1～4 項 |
| `dse-coord-pg` | PG 版的 LeaderElection、LeaseStore、WorkQueue、TriggerDedup、ConcurrencyLimiter、ConfigStore | 新寫 |
| `dse-coord-k8s` | K8s Lease 選主 + leader 記憶體佇列 + 內部 API | 新寫（kube-rs） |
| `dse-coord-local` | 單機實作（開發、單副本） | 新寫 |
| `dse-state-pg` / `dse-state-doris` / `dse-state-s3` | StateStore 三種實作（S3 用 OpenDAL，參考 slatedb 的 `slatedb-txn-obj`）；`dse-state-doris` 另外提供 ConfigStore（leader 記憶體模式用） | 新寫 |
| `dse-engine` | Enumerator / Reader 執行、工作狀態機（CdcStream、BatchIncr、Full、DataInit、SwitchSource、Replay、Reconcile、Purge）、排程迴圈 | 新寫 |
| `dse-dq` | 來源 vs raw（筆數、指紋）、CDC vs log | oradq |
| `dse-server` | axum + askama 主控台、登入、角色、稽核、雙人覆核、雙語、頁面規則測試、`/metrics` | cdc-console、pitr-console 的 CSS |
| `dse-cli` | 命令列：跑工作、看狀態、匯出 / 匯入設定 | 新寫 |

## 2. 階段

| # | 階段 | 內容 | 驗收 |
|---|---|---|---|
| 0 | 骨架與驗證 | workspace、`dse-core` 的 trait 和一致性測試框架、設定讀取、`/healthz`、`/metrics`；**驗證：** Doris `LARGEINT` sequence column、group commit `sync`、`REPLACE WITH TABLE … swap = true`、`SAMPLE BLOCK` 在大表的速度、MinIO 的列表一致性 | `cargo test`；驗證結果寫成文件，決定 `__seq` 用 LARGEINT 還是 BIGINT |
| 1 | 來源與目的地 | `dse-source-oracle`（字典視圖解析、切塊規劃）、`dse-sink-doris`（Stream Load、找 BE、AIMD）；單機跑批次整表（shadow + 原子交換） | 情境 J；1 億筆的表，速度不低於 ora2doris |
| 2 | CDC → log | enumerator（hw + 缺號永不放棄）、批次條件、label、Reconcile、平行 split | 情境 A、B、C、D |
| 3 | 套用與批次增量 | log → raw（`__seq`、B/U、軟刪除、雪花 ID）、raw_v、BatchIncr（`seq_column`、重疊時間、時區） | 情境 E、F、K、K2 |
| 4 | 協調（PG） | `dse-coord-pg`、`dse-state-pg`、多 pod Enumerator / Reader、ConcurrencyLimiter、重新平衡、優雅停機、暫停 / 恢復 | 情境 G、H、I；一致性測試全過 |
| 5 | 排程 | cron + 時區、TriggerDedup、misfire、overlap | 情境 P |
| 6 | DataInit、SwitchSource、Replay、Purge | design 第 8～11 節 | 情境 L、M、N；隨機測試 Q |
| 7 | DQ 與指標 | `dse-dq`、Notifier、所有 `dse_*` 指標 | 故意改壞 raw 的一筆，DQ 能找出來並告警 |
| 8 | 主控台 | 所有頁面、頁面規則測試、帳號密碼登入、雙人覆核、雙語 | `cargo test` 的頁面規則測試 + Playwright 點過每一頁 |
| 9 | 第二套實作 | `dse-coord-k8s`、`dse-state-doris`、`dse-state-s3`（MinIO） | 同一套一致性測試全過；情境 G、H 在 leader 型也通過 |
| 10 | 上線準備 | Helm chart、KEDA、Grafana 範本、shell 打包檔（同 patroni bundle）、維運手冊、3,000 張表壓力測試 | 在公司測試環境跑一週 |

- 第 1～3 階段先用單機做到正確，第 4 階段才做分散式。出錯時比較容易分辨是同步邏輯還是分散式的問題。
- 主控台可以從第 4 階段開始，跟後面的階段一起做，每加一個功能就加一頁。
- Keycloak SSO 在上線後再接。

## 3. 測試情境

| 情境 | 怎麼做 | 預期 |
|---|---|---|
| A 長交易 | session 1 拿到號碼先不 commit（模擬 1 小時以上），session 2 一直寫入並 commit；最後 session 1 commit | 那個號碼先是缺號、後來變可疑，commit 後下一輪就被補到；log 和 raw 都有 |
| B rollback | 拿到號碼後 rollback | 缺號變成可疑，永遠補不到也不影響其他資料；指標看得到 |
| C 當機 | 寫進 Doris 後、存 checkpoint 前殺掉 pod | 重啟後重送同一段，log 有重複（允許），raw 正確 |
| D RAC 跳號 | sequence `CACHE 20 ORDER`，模擬兩個節點交錯、節點重啟丟 cache | 不漏資料；Reconcile 不報錯 |
| E 改 UK | `UPDATE … SET UK 欄位 = 新值` | 舊 UK 軟刪除，新 UK 存在 |
| F 同一筆一直變 | 同一個 key 在一批裡 I → U → U → D → I | raw 最後是 I 的值，`__is_deleted = 0` |
| G 殭屍 pod | `docker pause` 一個 pod 超過租約時間再恢復 | 它的 checkpoint 寫入被 fencing 擋下，自己停止；資料一致 |
| H leader 掛掉 | 砍掉 leader | PG 型：完全不影響；leader 型：15 秒內恢復分派 |
| I 擴縮 | 副本 2 → 5 → 2 | 工作重新分配，延遲不增加，raw 正確 |
| J 整表中途失敗 | 整表抓到一半砍掉一個 pod | 那個 split 被重做；交換後筆數正確；交換前正式表完全沒被動到 |
| K 增量重疊 | 水位欄位同一時間有多筆、跨兩輪 | 沒漏資料，重疊抓到的舊值不會蓋掉新值 |
| K2 夏令時間 | 來源時區 `America/Los_Angeles`，跨秋天撥回的那一小時 | 不漏資料（重疊時間 ≥ 1 小時），重複時刻有告警 |
| L DataInit 期間持續寫入 | DataInit（CDC）時 Oracle 一直有 I/U/D、改 UK、長交易；交換那一刻剛好在套用 | 使用者從頭到尾看不到資料倒退；完成後 raw_v 和 Oracle 完全一致 |
| M SwitchSource | MFGA 停掉，切到 MFGB（輕量做法） | 世代 + 1，從 30 分鐘前開始重播；raw 和 MFGB 一致 |
| N 記憶體不足 | 把 Doris BE 記憶體上限調小 | 批次大小自動減半，成功後慢慢加回；不掉資料 |
| P 排程 | 多個 pod 同時跑排程迴圈；停機錯過幾次觸發 | 每次觸發只產生一個工作；錯過的照 misfire 規則補跑一次 |
| Q 隨機測試（property-based） | 在 Oracle 隨機產生大量 I/U/D、改 UK、長交易，同時隨機觸發 DataInit、SwitchSource、pod 重啟、OOM | 最後 Oracle 來源表和 raw_v **完全一致**；每次 CI 都跑 |

**不掉資料由這些測試保證，不在執行時做對帳。**

## 4. 測試環境

- 本機環境放在 repo 的 `dev/`：docker compose（Oracle Free、Doris FE/BE、PostgreSQL 18、MinIO）、初始化 SQL、啟動 / 重設 / 健康檢查腳本、負載產生器。所有元件都要能在本機驗證效能和正確性。
- 測試分三層：單元測試（`cargo test`，不需要外部元件）、一致性測試（每個介面的所有實作）、整合測試（`cargo test --features it`，需要 `dev/` 的環境）。

- 沿用 `test_doris_pipeline` 的 docker compose（Oracle Free 23、Doris FE / 多 BE），加上 PostgreSQL 和 MinIO。
- 兩個 Oracle 容器模擬 MFGA、MFGB（同樣的表和 trigger、各自的 sequence），MES 可以先和其中一個共用。
- 分散式測試在 kind 或 colima 的 K8s 裡跑（3 個副本），才能測砍 pod、擴縮、K8s Lease。
- 本機 colima 是 8 核、16 GB，開兩個 Oracle 加多 BE 的 Doris 會很吃資源，測試要分批跑。
