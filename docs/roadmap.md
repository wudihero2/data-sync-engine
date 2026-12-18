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

## 目前實作盤點（2026-12-18）

原始規劃與驗收條件保留在下方。狀態以本次 git log 與 `crates/` 盤點為準：**完成（done）**表示該子項已有實作與對應測試；**進行中（in progress）**表示仍有整合或原訂驗收未完成；**未開始（not started）**表示本次盤點尚未看到對應實作或驗收啟動紀錄，不代表需求取消；已有實作但缺少驗收證據的項目列為進行中。模擬情境通過不等同真實多 pod 故障演練或效能驗收。

| 階段 | 狀態 | 已落地與剩餘工作 |
|---|---|---|
| 0 骨架與驗證 | 進行中 | workspace、core、conformance、probes 與 Doris spike 已完成；完整 runner 重跑及原訂大表抽樣/正式 MinIO 驗收仍待確認。 |
| 1 來源與目的地 | 進行中 | Oracle source、Doris DDL/encoder/2PC/apply/swap/rename 已實作並有 live tests；真實 pipeline 整合與一億筆效能比較尚未完成。 |
| 2 CDC → log | 進行中 | range holes、Arrow/composite UK、CDC runtime、Reconcile 已落地；完整 Oracle→Doris pipeline 驗收仍在接線。 |
| 3 套用與批次增量 | 進行中 | 真實 RawApplier/RawWriter、B/U tombstone、epoch filter 與序號處理已有測試；需補齊實際 pipeline 各模式驗收。 |
| 4 協調（PG） | 進行中 | PG coordination/state、worker registry 與 conformance 已完成；真實多 pod 擴縮、故障演練與重新平衡驗收待確認。 |
| 5 排程 | 進行中 | cron/IANA timezone、TriggerDedup、misfire 與 leaderless scheduler 已實作；仍需以完整 worker pipeline 驗收 overlap/重啟情境。 |
| 6 DataInit、SwitchSource、Replay、Purge | 進行中 | engine 狀態機、write gate、Doris swap/precommit settlement、Oracle purge guard、獨立 Doris purge crate 已實作；持續完成真實 E2E 與 retention 整合驗收。 |
| 7 DQ 與指標 | 進行中 | DQ、Reconcile、通知、worker probes/metrics 與 DQ executor 已實作；完整 container E2E 與全部指標驗收待重跑。 |
| 8 主控台 | 進行中 | server/CLI、登入、RBAC、稽核、雙人覆核、metadata binding/revision 與頁面測試已實作；逐頁 Playwright 驗收待確認。 |
| 9 第二套實作 | 進行中 | K8s coordination、Doris/S3 state 已有實作；rustls provider 測試修正進行中，leader 型故障情境待完整驗收。 |
| 10 上線準備 | 進行中 | Helm/KEDA templates、Dockerfile、維運文件與 benchmark 工具已存在；三千表壓測與公司環境連跑一週尚未完成。 |

已完成的獨立交付項目包括 core 純邏輯/一致性測試框架、local/PG 後端、Arrow payload 合約、Doris live apply/swap/rename 及 Helm 靜態檢查腳本。這些成果不直接把整個階段標成完成。Keycloak SSO、正式環境一週驗收列為未開始；大表效能基準、三千表壓測與逐頁瀏覽器驗收目前沒有完成證據。

新增職責已拆成 `dse-jobs`、`dse-worker`、`dse-ops`、`dse-reconcile`、`dse-purge-doris`、`dse-bench`；完整一 crate 一列的現況表見 [README crate map](../README.md#現有-crate-map)。`dse-pipeline` 正在開發，本次盤點尚無 crate；不得把缺少 crate 的略過訊息算成測試通過。

已提交的實作調整：log 使用按日 AUTO PARTITION，避免 late-arriving rows 被 dynamic partition 範圍拒絕；metadata 實體欄位名透過 `MetaColumnNames` 映射並帶 `dse:meta` comment；Doris rename live matrix 顯示 log 的 cdc_date 分區欄只能在建立時命名；sync group commit 不送自訂 label，且不與 2PC 同時使用。原規劃表中的職責須配合上述 crate 拆分閱讀。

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

以下保留原訂環境與測試拓樸；目前開發環境的 S3 服務使用 SeaweedFS，實際 runner 分工與限制見第 5 節，尚未部署的拓樸不代表已驗收。

- 本機環境放在 repo 的 `dev/`：docker compose（Oracle Free、Doris FE/BE、PostgreSQL 18、MinIO）、初始化 SQL、啟動 / 重設 / 健康檢查腳本、負載產生器。所有元件都要能在本機驗證效能和正確性。
- 測試分三層：單元測試（`cargo test`，不需要外部元件）、一致性測試（每個介面的所有實作）、整合測試（`cargo test --features it`，需要 `dev/` 的環境）。

- 沿用 `test_doris_pipeline` 的 docker compose（Oracle Free 23、Doris FE / 多 BE），加上 PostgreSQL 和 MinIO。
- 兩個 Oracle 容器模擬 MFGA、MFGB（同樣的表和 trigger、各自的 sequence），MES 可以先和其中一個共用。
- 分散式測試在 kind 或 colima 的 K8s 裡跑（3 個副本），才能測砍 pod、擴縮、K8s Lease。
- 本機 colima 是 8 核、16 GB，開兩個 Oracle 加多 BE 的 Doris 會很吃資源，測試要分批跑。

## 5. 驗證入口與開發限制

從 repo 根目錄依需求執行 `./scripts/check.sh`、`./scripts/it.sh`、`./scripts/helm-check.sh`；詳細命令、環境變數與 host/container 分工見 [README 開發與驗證](../README.md#開發與驗證)。`check.sh` 的 all-features tests 不保證外部 IT 有實際執行；`it.sh` 使用 `DSE_IT_REQUIRED=1` 與 summary table，任一必要 suite 失敗必須回傳非零。Helm 檢查只有 lint/template，不會部署。

Cargo 預設使用存在的 repo-local `.cargo-home`（未另設 `CARGO_HOME` 時）；macOS host 不裝 Instant Client，Oracle-dependent tests 一律交由既有 Linux container runner。開發 S3 為 SeaweedFS，相容 S3 API 不代表已完成正式 MinIO 驗收。既有服務不由測試 runner 自動啟停；缺少測試 image/network 時明確回報。
