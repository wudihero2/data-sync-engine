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

## 目前實作盤點（2026-12-19）

原始規劃與驗收條件保留在下方。狀態以本次 git log 與 `crates/` 盤點為準：**完成（done）**表示該子項已有實作與對應測試；**進行中（in progress）**表示仍有整合或原訂驗收未完成；**未開始（not started）**表示本次盤點尚未看到對應實作或驗收啟動紀錄，不代表需求取消；已有實作但缺少驗收證據的項目列為進行中。模擬情境通過不等同真實多 pod 故障演練或效能驗收。

| 階段 | 狀態 | 已完成（證據） | 剩餘 |
|---|---|---|---|
| 0 骨架與驗證 | 進行中 | workspace、`dse-core` traits 與一致性測試、`/healthz`、`/metrics`；Doris spike 結論寫在 `docs/spikes/stage0.md` | 大表 `SAMPLE BLOCK` 速度與正式 MinIO 列表一致性尚未在公司環境驗證 |
| 1 來源與目的地 | 進行中 | `dse-source-oracle`（Oracle IT 63 項在 `dse-oracle-it:dev` image 通過）、`dse-sink-doris`（DDL、2PC、apply、swap、rename 的 live IT）；情境 J（`dse-engine/tests/scenarios.rs`）；**大表 DataInit 基準**（`scripts/systest.sh --datainit`，報告 `docs/bench/datainit-10000000-2026-12-19.md`）：一千萬筆、20 欄、複合 UK，CDC DataInit 經 pipeline API（worker 同一路徑）；snapshot 改為 split 並行、逐批串流寫入後，最佳 167.9k rows/s（59.6 s，parallelism 8，為原本逐一寫入 71.6k rows/s 的 2.35 倍；parallelism 16 因 Doris HTTP 連線上限 8 降為 143.3k），筆數與 checksum 驗證通過；Oracle 讀取 517k rows/s、編碼 407k rows/s、Stream Load 執行時 175k rows/s；三千萬筆在 426.7 s 時被磁碟守門（Mac 剩 15 GiB）停止，尚未完成；[一千萬筆規劃與串流讀取比較](bench/datainit-planner-2026-12-19.md)：NTILE 規劃 9.270 s，8 個 split 最多差 2 筆，讀取 139,336 筆/s；抽樣備援規劃 5.137 s，48 個 split 的變異係數 24.56%，讀取 199,876 筆/s。兩者讀取總數皆正確 | 一億筆未實測：以 167.9k rows/s 線性外推約 10 分鐘（Oracle 23ai Free 與本機磁碟放不下）；兩種規劃的完整 DataInit 吞吐與 checksum 比較移至公司環境（本機達 VM 記憶體下限）；待 codex 處理：保留中的 `__shadow` 備份會拒絕下一次 DataInit、Doris HTTP 連線上限 8（見報告的 codex 項目）；與 ora2doris 的比較未做 |
| 2 CDC → log | 完成（功能） | hw + 缺號、AIMD、平行 backlog split、Reconcile（`dse-reconcile`）；情境 A～D；`dse-pipeline` e2e IT（真 Oracle 與 Doris，持續寫入下收斂） | 效能驗收併入階段 10 |
| 3 套用與批次增量 | 完成（功能） | log → raw、B/U、軟刪除、raw_v、BatchIncr；情境 E、F、K，K2 時區（`dse-source-oracle` 與排程測試含 `America/Los_Angeles`） | 公司資料型別的全面比對 |
| 4 協調（PG） | 進行中 | PG coordination/state 與一致性測試；情境 G、H（模擬）；`dse-systest` 情境 1 以真 binary（server、兩個 worker、CLI）做 SIGKILL failover；300 表規模測試 3 個 worker 殺 1 個，約 40 s 接手（`docs/bench/scale-300-oracle8-2026-12-18.md`）；**故障演練**（`dse-systest/tests/chaos_it.rs`，執行方式見 runbook 第 6 節）：真 server 與 3 個 worker（PG 協調），20 張 CDC 表持續寫入（每輪約 2.1 萬筆操作，含 3 千多次 UK 變更），依種子隨機 SIGKILL 並重啟 worker（含持有最多租約者，寫入套用中），以及對持有最多租約的 worker SIGSTOP 超過 lease TTL：它的 10～16 個表租約都在恢復前被別的 worker 以新 token 接手，恢復後 `dse_stale_token_total` 為 6～13（被 fencing 擋下）；2026-12-19 種子 295225、676874 與 246879 通過：每張表 `raw_v` 與 Oracle 逐列雜湊一致，沒有切換以外的 hole、write gate 沒被佔用、沒有卡住的 work item。演練找到並修正一個問題：凍結在交易中途的 worker 會一直持有 PG 列鎖（`dse_checkpoint`、`dse_scope ... FOR UPDATE`），接手的 worker 卡 37～40 s 並丟失租約；`dse-state-pg`、`dse-coord-pg` 的交易改設 `idle_in_transaction_session_timeout` 5 s（測試 `frozen_holder.rs`） ；**擴縮演練（情境 I，本機真 binary，PG 協調，`scale_out_it.rs`）**，2026-12-19 種子 5150：每秒取樣 `dse_lease`（173 次），沒有任何一張表同時有兩個持有者。結束時 `raw_v` 與 Oracle 逐列一致，沒有切換以外的 hole，write gate 沒被佔用，也沒有卡住的 work item。找到兩個問題，都在 `dse-worker`，尚未修正：(1) **沒有重新平衡**：2 個 worker 各持有 10 張表時再加 3 個，等 120 s 後新 worker 仍是 0 張（2 → 5 沒有分散）。(2) **SIGTERM 會讓串流停掉**：worker 收到 SIGTERM 後，正在跑的 `cdc_stream` 作業以成功收尾，dispatcher 呼叫 `work_queue.complete`，work item 變成 done，沒有人會重新租用它。worker 在 0.4～2.9 s 內就結束，但剩下的 2 個 worker 30 s 內接手 0 張表，要等排程再觸發。測試裡的排程（與 quickstart 範例一樣）cron 一年才觸發一次，所以等於串流停了，滾動更新會讓所有 CDC 停擺。對這 20 張表執行 `schedules run-now` 後，12.9 s 內全部被接手。 | 情境 I：rebalance 與「SIGTERM 時把 `cdc_stream` work item 放回佇列」待 `dse-worker` 修正，修正後重跑 `scale_out_it`；K8s 上的擴縮尚未跑 |
| 5 排程 | 完成（功能） | cron + IANA 時區、TriggerDedup、misfire（`dse-worker/tests/scheduler.rs`、`dse-core` 排程測試）；情境 P | 多 pod 長時間運行觀察併入階段 10 |
| 6 DataInit、SwitchSource、Replay、Purge | 完成（功能） | 情境 L、M、N 與隨機測試 Q（proptest）；`dse-systest` 情境 2（MFGA → MFGB 切換、回捲中 SIGKILL、rename、purge、拒絕的 replay、reconcile）；write gate 續約與受保護的 2PC commit（含 Doris 故障注入 IT）；Q56 切換 hole 關閉（引擎）；**故障演練**（`dse-systest/tests/chaos_it.rs`）：持續寫入與 worker 隨機被殺之下，對一張表做雙人核准的 DataInit，並 SIGKILL 正在執行它的 worker；另一張表做 SwitchSource（MFGA → MFGB，light），並 SIGKILL 該表串流的持有者。三個種子都完成，最後 `raw_v` 與來源逐列一致，切換表與 MFGB 相同 | `dse-pipeline` 串流執行器尚未接上 Q56 的 hole 關閉 |
| 7 DQ 與指標 | 進行中 | `dse-dq` 三種檢查、通知（Webhook、SMTP）、告警目錄；server 與 worker `/metrics`、各階段耗時直方圖 `dse_stage_seconds`、寫入閘門 guard 失效與 StaleToken 計數、SwitchSource hole 開啟時間與關閉失敗；k8s 模式的 leader 指標 `dse_leader{mode="k8s"}`、`dse_leader_term`（`dse-coord-k8s/tests/leader_metric.rs`）；Helm 的 PrometheusRule（15 條告警，含 k8s 模式才產生的 `DseLeaderMissing`）與 Grafana 儀表板（預設關閉）；`scripts/alerts-check.sh` 用 Helm 渲染 PG（14 條）與 k8s（15 條），以 Prometheus 3.5.0 的 `promtool check rules` 和 `promtool test rules` 驗證通過。合成異常資料逐條觸發告警，健康資料無告警，並驗證 leader 選舉寬限期與恢復 | switch hole 指標在 dse-pipeline 串流執行器接上 Q56 前只來自引擎的 `CdcStreamJob`；部署環境的 Prometheus 抓取與 Alertmanager 通知鏈路尚未驗證 |
| 8 主控台 | 進行中 | server 頁面規則測試、RBAC 矩陣、登入安全、工作流程測試；CLI e2e；雙人覆核、雙語；**逐頁驗收（不用瀏覽器）**：`dse-server/tests/console_acceptance.rs` 以 viewer、operator、approver、admin 與 OIDC 登入的 operator 走過每一頁與每個表單，檢查 RBAC 狀態碼、每個表單帶 session CSRF 且缺少或錯誤時回 403、不洩漏密碼雜湊、token 明文（建立後）、client secret、Webhook URL（低權限角色）與他人 token、每個回應的安全標頭、zh-TW 與 en 皆可 render 且 en 無未翻譯文字；頁面清單是單一表格，並與 `build_router` 比對，新增路由沒有列入就失敗 | 真瀏覽器（Playwright）點過每一頁：只剩 JS 與版面，表單、權限與 CSRF 已由上述測試涵蓋 |
| 9 第二套實作 | 進行中 | `dse-coord-k8s`（Lease 選主、leader RPC、term fencing）、`dse-state-doris`、`dse-state-s3` 與一致性測試；S3 在 SeaweedFS 上通過 | 情境 G、H 在 leader 型的真 K8s 演練；公司 MinIO 驗收 |
| 10 上線準備 | 進行中 | Dockerfile、Helm（pg、k8s、KEDA、監控、Ingress + TLS、OIDC）、`scripts/helm-check.sh`（含 Ingress、`DSE_PUBLIC_URL`、`DSE_COOKIE_SECURE`、OIDC client secret 只以 `secretKeyRef` 出現，預設 render 不含這些設定）、離線部署與維運手冊；300 表規模測試（`scripts/systest.sh --scale`，報告在 `docs/bench/`）；**OIDC SSO 完成**（f8d059e）：主控台與 API 的 OIDC 登入（授權碼 + PKCE、RS256/ES256、JWKS 快取、群組對應角色、JIT 使用者），`dse-server/tests/oidc.rs` 11 項以模擬 provider 驗證，部署設定見 `docs/deploy.md` §6.2 | 3000 表測試、公司環境連跑一週未開始；OIDC 尚未對真實 Keycloak 驗證 |

**未開始**：公司環境連跑一週、3000 表測試、真瀏覽器（Playwright）逐頁驗收、一億筆表效能基準（一千萬筆已測，見階段 1）、OIDC 對真實 Keycloak 的驗證。

**安全審查**（[docs/reviews/2026-12-19-security-server-cli.md](reviews/2026-12-19-security-server-cli.md)）：第 1～10 項與後續第 11～18 項（API token 繞過雙人覆核、`/metrics` 掃描、Cookie `Secure`、登入鎖定、列表無上限、Webhook URL 可見範圍、CLI 以 http 送 token、以 flag 傳密碼）皆已修正並有測試（5f38395）；「疑似」中 Helm 未設定 `DSE_PUBLIC_URL`、`DSE_COOKIE_SECURE` 一項已在 f8d059e 解決並由 `scripts/helm-check.sh` 檢查；主控台的權限、CSRF、安全標頭與不洩漏規則由 `console_acceptance.rs` 逐頁持續檢查。

新增職責拆成 `dse-jobs`、`dse-worker`、`dse-ops`、`dse-reconcile`、`dse-purge-doris`、`dse-bench`、`dse-pipeline`（真 Oracle 與 Doris 的 adapter、table bootstrap、各工作的 runner）、`dse-systest`（真 binary 的操作流程與規模測試）；一 crate 一列的現況表見 [README crate map](../README.md#現有-crate-map)。

已提交的實作調整：log 使用按日 AUTO PARTITION，避免 late-arriving rows 被 dynamic partition 範圍拒絕；metadata 實體欄位名透過 `MetaColumnNames` 映射並帶 `dse:meta` comment；Doris rename live matrix 顯示 log 的 cdc_date 分區欄只能在建立時命名；sync group commit 不送自訂 label，且不與 2PC 同時使用；SwitchSource 的回捲以舊串流的 coverage point 為錨、預設 90 分鐘且不得短於 `max_transaction_duration`。原規劃表中的職責須配合上述 crate 拆分閱讀。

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

- 階段 9 故障演練（2026-12-19，`DSE_IT_CHAOS_STATE`，見 runbook 第 6 節；協調仍用 PG）：**doris 通過**（種子 4242）：20 張表 `raw_v` 與 Oracle 一致，checkpoint 81 次取樣全部讀得到、token 與 `(epoch, hw)` 從未倒退；`dse_stale_token_total` 為 0（PG 為 6～13）。差別來自設計：`dse-state-doris`、`dse-state-s3` 宣告 `reject_stale_writes: false`，舊 token 的寫入被 sequence column 或「最大 token 勝」靜默吸收，不回 `StaleToken`，worker 靠租約續約失敗得知被接手。s3 先前未完成（種子 4242，跑 3 次）：dev 的 SeaweedFS（`dse-s3`，`mem_limit: 256m`）閒置時就用 207～221 MiB，負載下 anon 記憶體到 240～251 MiB，前兩次被 OOM kill，第三次沒死，但重啟的 worker 讀 S3 失敗，90 s 內沒有 ready。演練找到並修正一個問題：沒有任何呼叫端執行 `S3StateStore::gc`，checkpoint 物件會無限累積，每次存檔又要列出整個前綴；現在存檔成功後就依保留數（預設 10）刪掉最舊的物件，每張表最多 11 個（測試 `saves_alone_keep_the_object_count_bounded`）。`dse-s3` 調高到 768 MiB（04a899d）後重跑：**s3 通過**（種子 4242）：20 張表 `raw_v` 與 Oracle 一致，checkpoint 50 次取樣全部讀得到、從未倒退，`dse_stale_token_total` 為 0；本輪前綴下共 201 個 checkpoint 物件，每張表最多 11 個。重跑先後找到兩個問題並修正：(1) 新的 cdc_stream 重新平衡在 SIGSTOP 後把仍在 standby 的串流算進持有數，三個 worker 都自認超過 share + 1 而拒收被交出的 4 張表，600 s 未收斂；改成以工作佇列租約計數、只在另有 worker 少至少 2 張時才拒收或交出（`requeued_streams_are_never_stranded`）。(2) 兩個 writer 同時存檔（接手前後的新舊 owner）各自依同一份列表只保留 `keep` 個，留下 12 個物件；存檔後改為保留列表中 `keep - 1` 個，單一 writer 恰為 `keep`、兩個並行最多 `keep + 1`（`saves_alone_keep_the_object_count_bounded`）。
- 階段 9 本機 K8s 端到端（2026-12-19，colima k3s，`scripts/k8s-e2e.sh`，見 `docs/bench/k8s-local-e2e-2026-12-19.md`）：`coordination.mode=k8s` + Doris StateStore，1 server、2 worker、4 張 CDC 表。Lease 選主、leader RPC、term fencing、leader 轉送的 Doris ConfigStore、Doris checkpoint 與初始 CDC 都正常；砍 leader pod 後 3～7 s 由新 leader 接手、term 1→2。**最終比對失敗**：新 leader 的工作佇列是全新的空佇列（`LeaderMemoryState::rebuild` 只重建 fencing token），所有表的 `cdc_stream` work item 隨 leader 消失，之後沒有任何串流再跑，CDC 停止；修法待決定（leader 重建時依 ConfigStore 補回 CDC 表的 `cdc_stream`，或 follower 重送、或佇列持久化）。另外：`dse-server` 尚無 k8s 協調（只有 local/pg store），Console/CLI 的設定到不了 worker，本測試直接寫入 Doris ConfigStore；k8s + s3 時每個 worker 各自一份 ConfigStore，Chart 已改為拒絕此組合；worker 在 leader 交接期間啟動會因註冊失敗而退出，已改為重試；排程逾 misfire grace 被略過時現在會記 warning。s3 未跑。
- 第 1～3 階段先用單機做到正確，第 4 階段才做分散式。出錯時比較容易分辨是同步邏輯還是分散式的問題。
- 主控台可以從第 4 階段開始，跟後面的階段一起做，每加一個功能就加一頁。
- Keycloak SSO 原訂上線後再接；OIDC 已提前完成（見上方盤點），剩對真實 Keycloak 的驗證。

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
