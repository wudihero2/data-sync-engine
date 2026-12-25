# 2026-12-23 設計與程式落差盤點 B（schema、roadmap、runbook、deploy、quickstart、system-guide）

範圍：`docs/schema.md`、`docs/roadmap.md`、`docs/runbook.md`、`docs/deploy.md`、`docs/quickstart.md`、`docs/system-guide.md` 中的具體宣稱（行為、預設值、上限、模式、API、指標、告警、故障處理、安全）。基準：分支 `gap-b`（自 `integ-failed`，`7460725`）。

不在範圍：design.md 7.2 的 GSS 動態細分與 CLUSTERING_FACTOR 自動選軸（已另案處理）。

方法：讀程式與測試，追到實際的呼叫點，不只比對名稱。特別確認了**正式 worker 實際走的路徑**：`dse-worker/src/main.rs:257` 一律建立 `PipelineJobExecutor`，而它的 `manages_enumerator_leases() == true`（`pipeline_executor.rs:1635`），所以 `runtime.rs:856` 的 sticky enumerator 迴圈在正式環境**不會執行**。好幾個指標與告警只在那個迴圈裡更新，見 G04、G05。

為了驗證 G17，跑了一個暫時的探測測試（未提交）；另外跑了 `cargo test --offline -p dse-jobs -p dse-ops`，結果是 8 + 14 通過、0 失敗（編譯 72 s，測試 < 0.1 s）。沒有跑 live 後端。

## 1. 落差清單（Partial / Missing / Contradicted）

依優先順序排列：正確性 > 負載安全 > 維運 > 其他。修正規模：S 小於半天；M 1～3 天；L 更大。

| id | 文件章節 | 宣稱 | 判定 | 證據 | 影響 | 規模 | 建議測試 |
|---|---|---|---|---|---|---|---|
| G01 | runbook 2.1 第 4 步 | DataInit 後舊表保留為 `__shadow`，「保留期間內可立即執行反向 `REPLACE WITH TABLE` 換回」 | Missing | 沒有任何換回的作業或 API（`grep swap_back/restore_backup` 無結果）。`dse-sink-doris/src/swap.rs` 只有 `swap_shadow`，前提是呼叫端持有 `WriteGate`。手動 DDL 不經寫入閘門 | **正確性**。手動換回有兩個問題：(1) 換表當下正在進行的寫入會遺失（stage 0 spike 3，見 swap.rs:11）；(2) 備份只含 DataInit 換表當時的資料，CDC 的 `applied_batch_id` 不會倒退，所以之後已套用的批次不會再套進換回來的表，raw 會一直缺這段變更 | M：加一個需要覆核的 `RestoreBackup` 作業（拿寫入閘門 → swap → 從換表時的批次開始 Replay）。在那之前先改 runbook，禁止手動換回 | engine fake：換回後 raw 等於「換表前快照 + 之後所有批次」；live IT：寫入不停的情況下換回 |
| G02 | schema 4.1 `schedule.overlap_policy`（skip / queue / cancel_old）；roadmap 階段 5「overlap」標為完成 | 排程依 overlap 規則處理前一次還沒跑完的情況 | Missing（設定會存，也會驗證格式，但沒有作用） | `overlap_policy` 只出現在 `dse-server/src/models.rs:340-373`（驗證）和 web 表單。`dse-worker/src/scheduler.rs` 完全不讀它；`dse_core::schedule::OverlapPolicy::action`（schedule.rs:36-56）沒有任何正式程式呼叫。每次觸發都用不同的 `scheduled_job_id` 入列 | **負載安全／維運**。cron 比執行時間短時，work item 會一直累積。BatchIncr 拿不到表租約會回 `Busy`（jobs.rs:188-191），變成失敗與 DSE-012；DQ 只受全域 `doris:dq` 名額限制（dq_executor.rs:151），同一張表的 DQ 會排隊重複跑；pending 變多也會讓 KEDA 擴容 | M | `dse-worker/tests/scheduler.rs`：前一次還在跑時，`skip` 不入列、`queue` 只留一個、`cancel_old` 取消舊的 |
| G03 | runbook 3 告警表 DSE-013/014/015 | DSE-014 是 `critical`、DSE-015 是 `warning`，各有自己的代碼 | Contradicted | `WorkerNotifierBridge::notify`（pipeline_executor.rs:217-235）用主旨的子字串判斷類別。引擎送出的主旨是 `[DSE-014] time capture clock stepped back: …`（cdc/time_mode.rs:913）與 `[DSE-015] time capture __seq tie: …`（time_mode.rs:784），兩者都不符合任何分支，落到預設的 `LagOverThreshold`（DSE-003，warning）。其他也被歸成 DSE-003 的主旨有：`CDC error: {table}`（stream.rs:843）、`DSE time-mode reconcile: {t} needs DataInit`（time_reconcile.rs:318，有 "datainit" 但沒有 "fail"）。dse-worker 沒有任何測試涵蓋 DSE-014/015 | **維運**：time capture 暫停（資料停止前進）的 critical 告警被降成 lag warning，依代碼路由的值班規則收不到 | S：`Notifier` 直接帶 `AlertKind`，或解析 `[DSE-0xx]` 前綴 | 單元測試：把引擎與 pipeline 每一種主旨餵給 `notify`，斷言代碼與等級 |
| G04 | runbook 3 DSE-006；3.1 `DseEnumeratorLeaseLost`；system-guide 6 | 表或 work 租約遺失時發 DSE-006，並累加 `dse_worker_lease_lost_total` | Contradicted（正式路徑） | `inc_lease_lost` 和 `notify_lease_lost` 只在 runtime.rs:918、:1026 被呼叫，都在 sticky enumerator 迴圈裡，而正式的 `PipelineJobExecutor` 會跳過這個迴圈（runtime.rs:856）。work 租約被 fence 時（runtime.rs:1160-1178）只寫 `warn!` 並 `request_drain`；pipeline 串流遺失租約時也只有 `warn!`（dse-pipeline/src/stream.rs:826） | **維運**：Helm 的 `DseEnumeratorLeaseLost`（prometheusrule.yaml:77）在正式環境永遠是 0；DSE-006 永遠不會發出。chaos 演練改用 `dse_stale_token_total`，所以沒發現 | S | runtime 測試：用 `manages_enumerator_leases=true` 的假 executor，讓 work 租約續約回 `StaleToken`，斷言計數 +1 且發出 DSE-006 |
| G05 | runbook 1.4、3.2 `DseAimdBackoffFloor`；Grafana 面板；schema 4.3 `batch_size_now` | `dse_batch_size_current{table}` 顯示 AIMD 批次大小 | Contradicted（正式路徑） | 只有 runtime.rs:1001/1009 的 sticky 迴圈會呼叫 `set_aimd_batch_size`（正式環境跳過）。沒有任何地方寫 checkpoint 的 `batch_size_now`（`TableCheckpointState` 沒有這個欄位，checkpoint.rs:21-57）。測試 `worker_local.rs:183` 用的是 stub executor | **維運**：`deploy/monitoring` 的 `DseAimdBackoffFloor`（prometheus-rules.yaml:112）與儀表板面板沒有資料，Doris 壓力造成的縮批看不到 | S：由 pipeline 串流把 AIMD 狀態送到 worker metrics | 用 pipeline executor 跑 OOM 縮批，`/metrics` 要出現該表的值 |
| G06 | runbook 3 DSE-002、DSE-003 | 引擎在缺號逾時、延遲超過門檻時送出通知 | Partial | 沒有程式送出這兩種通知：pipeline／引擎沒有任何含 "hole"（Q56 那則除外）或 lag 門檻的 notify。DSE-003 只是分類器的預設值（見 G03）。Prometheus 規則 `DseSuspectHoles`、`DseTableLagHigh` 有涵蓋 | 維運：只開 Webhook／SMTP、沒有 Prometheus 時，收不到可疑缺號與延遲告警 | M：每張表的門檻與去重 | 引擎 fake：缺號逾過 `hole_suspect_after` 時剛好發一次 DSE-002 |
| G07 | runbook 3 DSE-007 | DataInit 任一步驟失敗時發 DSE-007（critical） | Missing | `AlertKind::DataInitFailure` 只出現在分類器（pipeline_executor.rs:221-222），需要主旨同時含 "datainit" 與 "fail"，但 dse-pipeline 與 dse-engine 沒有任何 notify 符合。DataInit 失敗只會經 runtime.rs:630 發 DSE-012（warning） | 維運：等級與處置說明不對 | S | worker 測試：DataInit job 失敗時發 DSE-007 |
| G08 | runbook 2.2 第 4 步 | 「收到 `DSE-008`（SwitchSource 完成）通知後」再驗證 | Partial | `run_switch_source`（runners.rs:706）與 `dse-pipeline/src/switch.rs` 都沒有 notify。唯一會變成 DSE-008 的是 Q56 的 `SwitchSource hole closed`（cdc.rs:906），要在 `max_transaction_duration` 之後才發；沒有 hole 時永遠不發 | 維運：操作員會一直等這則通知 | S | pipeline 測試：switch 完成時發一次 DSE-008 |
| G09 | runbook 3 DSE-005 | Doris 回報 `-235` version limit 時，AIMD 縮到下限並暫停 | Contradicted | `-235` 只會讓 `next_too_many_versions` 退避（stream.rs:832、1185），同時送出 `CDC error`（變成 DSE-003）。DSE-005 只在 `MEM_LIMIT_EXCEEDED` 的 OOM 暫停時發出（stream.rs:559 → `notify_oom_pause`） | 維運：觸發條件和處置說明寫錯 | S：改文件，或讓 -235 也走 DSE-005 | 單元測試：-235 錯誤對應到的告警代碼 |
| G10 | runbook 3.2（非 Helm 環境可直接套用 `deploy/monitoring/prometheus-rules.yaml`） | 規則可直接套用 | Contradicted | 獨立檔案裡的 `DseLeaderMissing`（prometheus-rules.yaml:212-213，`(sum(dse_leader) or vector(0)) == 0`）沒有模式條件。只有 k8s/s3 節點會輸出 `dse_leader`（唯一呼叫點 dse-coord-k8s/src/node.rs:574）；Helm 版本有用 `if eq coordination.mode "k8s"` 包起來（prometheusrule.yaml:131） | 維運：pg/local 部署會一直收到誤報的 critical 告警 | S：拆成 k8s 專用檔，或改成 `count(dse_leader) > 0 and …` | `scripts/alerts-check.sh` 加一個 pg 模式的 promtool 案例：沒有 `dse_leader` 序列時不得觸發 |
| G11 | runbook 1.4 | 核心指標：`dse_cdc_lag_seconds`、`dse_cdc_lag_rows`、`dse_cdc_holes`、`dse_cdc_holes_suspect`、`dse_work_queue_pending`、`dse_work_queue_leased`、`dse_backoff_total` | Contradicted | 這些名稱都沒有匯出（不在 `EXPORTED_METRICS`，dse-ops/src/catalogue.rs:585-630，`grep` 也沒有結果）。實際名稱是 `dse_table_lag_seconds`、`dse_table_holes`、`dse_table_suspect_holes`、`dse_work_queue_depth{state}`；`lag_rows` 和 `backoff_total` 不存在 | 維運：照文件做的儀表板與告警會沒有資料 | S（改文件） | 擴充 `scripts/tests/test_monitoring_metrics.py`，也掃描 `docs/*.md` 裡的 `dse_*` 指標名稱 |
| G12 | deploy 5.2 | KEDA 依 `sum(dse_work_queue_depth{state="pending"})` 擴縮 | Contradicted（Chart 有 bug） | 這個 gauge 由每個 server replica 各自從同一份協調資料算出（web.rs:589），`server.replicas` 預設 2（values.yaml:138），而 keda-scaledobject.yaml:24 用 `sum`，所以 backlog 會被算成兩倍 | **負載安全**：worker 擴到需要量的 N 倍，超出 deploy 7 要求計算的 PG 連線預算（每個 worker 32 條）與 Doris FE 預算 | S：改用 `max(...)` | `helm-check.sh` 斷言 query 不會跨 server pod 加總 |
| G13 | deploy 7 `DSE_WORKER_ORACLE_CONCURRENCY_LIMIT`；runbook 1.4、3.1「調高或加 worker」；schema 4.1 `source.max_sessions` | 這是每個 worker 的 Oracle 讀取上限；每個來源可另設全域上限 `max_sessions`（預設 8） | Contradicted + Missing | 同一個值也被當成全叢集 `oracle:{source}` 的名額（pipeline_executor.rs:926-931，main.rs:170-171 會接上 limiter），所以每個來源全叢集最多就是這個數，加 worker 不會提高單一來源的 Oracle 並行。沒有每個來源各自的 `max_sessions` 設定（`SourceConfig`，models.rs:27-43） | 維運：runbook 叫人「加 worker」但沒有效果。負載方面是比較安全的那一邊 | S（改文件）；M（每個來源的上限） | 單元測試：兩個 worker 共用 limiter 時，同時進行數不超過上限（`unified_oracle_pool_and_bounded_source_cap_sessions` 已涵蓋單一 worker） |
| G14 | schema 4.1 `source.hole_suspect_after`；runbook 1.1、4.4 | 每個來源可設可疑缺號門檻（預設 1 小時） | Missing | 寫死在 `DEFAULT_HOLE_SUSPECT_AFTER_MS`（models.rs:1000，api.rs:900 等處）與 `PipelineSettings::default`（context.rs:427）；沒有來源欄位，也沒有環境變數 | 維運：長交易多的來源一定會誤報可疑缺號 | S/M | 設定值要同時影響 `CheckpointSummary` 與串流 |
| G15 | runbook 4.3 第 1、2 步 | 查看 DQ 報告的 `at_position` 與指紋不一致的 UK 區段 | Partial | 只有 PG 會把結果寫進 `dq_result`（dse-dq/src/sink.rs:112；worker main.rs:201-205），其他後端存在記憶體裡。server／API／console 都不讀 `dq_result`（server 沒有相關路由），只看得到 `dse_dq_status` 與告警內文 | 維運：照 runbook 走找不到報告 | M：加 `/api/v1/dq` 與頁面，非 PG 後端也要能保存 | API 測試：列出最近的 DQ 結果 |
| G16 | runbook 2「緊急單人執行」 | 必須填寫事故編號與原因 | Partial | `emergency_execute`（approval.rs:1092-1115）只要求 `reason`，沒有事故編號欄位 | 維運／稽核 | S | 沒有事故編號時回 400 |
| G17 | runbook 2.4 第 2 步 | Purge 參數範例 `{"layer": "oracle_cdc", "before_date": "2026-11-01", "method": "truncate_partition"}` | Contradicted | `before_date` 不是參數名稱（實際是 `before_time`，RFC 3339，dse-jobs/src/lib.rs:550）。暫時測試確認 `JobSpec::from_approval` 會接受這組參數，得到 `before_time=None, retention_days=None`，送審時的驗證（approval.rs:137-147）也會通過；要等核准後執行時才被 purge_executor.rs:675-678 拒絕（安全，但兩個人白做） | 維運 | S：改文件；oracle_cdc／log 送審時沒有截止點就拒絕 | `dse-jobs` 單元測試：沒有任何截止點的 Purge 送審要被拒 |
| G18 | runbook 1.2、4.2 | 租約鍵 `write_gate:{table}` | Contradicted | 寫入閘門是 `ConcurrencyLimiter` 的範圍 `table:{t}:write`（write_gate.rs:27-28），另有 `table:{t}:write:swap` 租約；enumerator 存成 `lease:enum:{t}`（system-guide 1.1 寫的是對的） | 維運：排查 DSE-004 時找不到這個鍵 | S（改文件） | — |
| G19 | runbook 2.5 第 1 步 | 「其餘 20 個中繼資料欄位皆可更名」 | Contradicted | 共有 22 個 `MetaColumn`（dse-core/src/meta_columns.rs:21-45），除了 `cdc_date` 都可以更名，所以是 21 個（schema 1.1 寫 21 是對的）；`cdc_rowid` 也可以更名（meta_columns.rs:401-409） | 文件 | S | — |
| G20 | system-guide 4.7 | 通知管道有 Email、Teams、Webhook | Contradicted | 只有 `webhook` 和 `smtp`（server notify.rs:46/69，models.rs:894-947） | 文件，或要補 Teams | S（文件）／M（Teams） | — |
| G21 | schema 3（要用分區 purge 的 raw 表，分區欄位必須在 UK 裡，建表時決定） | 可以建立分區的 raw 表 | Partial | `TableDdl::raw_sql`（ddl.rs:380-407）只會產生不分區的 UNIQUE KEY 表，`DdlOptions` 也沒有分區選項（ddl.rs:56-62）。raw 的分區 purge（`dse-purge-doris`，需要 `allow_raw_purge`）只能用在手動建立的分區表；shadow 用 `CREATE TABLE … LIKE`，所以分區會保留 | 維運：raw 的保留期限實際上做不到 | M | DDL 測試：有設定分區時 raw 與 shadow 都有分區子句 |
| G22 | schema 4.3 `job_run` | 每次執行的歷史，給主控台工作頁與趨勢圖使用 | Missing | 沒有 `job_run` 表，也沒有對應的儲存（`grep job_run` 只出現在 schema）。`/jobs` 只顯示佇列項目 | 其他（可觀測性） | M | — |
| G23 | roadmap 2 階段 10 | shell 打包檔（同 patroni bundle） | Missing | repo 沒有 bundle 腳本或產物。roadmap 的「未開始」清單也沒列這一項 | 其他（離線安裝改用 docker save 與 helm package，見 deploy 1） | M | — |
| G24 | runbook 3.1；roadmap 階段 7 | Helm 的 PrometheusRule 有「15 條」告警，runbook 3.1 列出全部 | Contradicted | Helm 的 prometheusrule.yaml 現在有 18 條（多了 `DseTimeCaptureUnsettledBuckets`、`DseTimeCapturePaused`、`DseLeaderSnapshotLoading`）；runbook 3.1 的表沒有 time capture 這兩條的處置 | 維運 | S（改文件） | `dse-ops` 測試已檢查 `PROMETHEUS_ALERTS` 與 Chart 一致；可再檢查 runbook 的表 |

### 抽查後判定已實作的部分（附證據）

- schema 1.1／2／3：22 個邏輯欄位、命名驗證（1～64 字元、`__doris_`、不得重複）在 meta_columns.rs:157、296 並有測試；log 的 DDL（DUPLICATE KEY、按日 AUTO PARTITION、BUCKETS AUTO）在 ddl.rs:352-354；raw 是 MOW 加 `sequence_col`（ddl.rs:387-402）；`log_rowids_in_range` 有上限，超過時回錯誤而不是截斷（log_sink.rs:660-784）；`add_missing` 會檢查 light schema change（rename.rs:99）；同一個 SERIAL_ID 不會拆到兩批（engine cdc.rs:8、source-oracle reader.rs:44）；`SET time_zone = '+00:00'`（sink lib.rs:306）；型別對照（source-oracle types.rs）；切塊方法含 extents（planner.rs:35-38、dict.rs:50）。
- roadmap：cdc_stream 重新平衡與 SIGTERM 放回佇列（runtime.rs:203-411、1455-1459，`rebalance_local.rs`、`requeued_streams_are_never_stranded`）；misfire（scheduler.rs）；`change_probe`（dse-pipeline source.rs:50-64）；Encoder 支援 CSV、zstd、JSON（sink lib.rs:43）。
- runbook：總覽頁欄位（overview.html:61-98）；DSE-004、DSE-005（OOM）、DSE-009、DSE-010（approval.rs:865）、DSE-011、DSE-012、DSE-013 有實際的發送點；Webhook HMAC 與標頭、SMTP STARTTLS（dse-ops notify.rs:31-34、223-249）；`notification.test` 稽核（web.rs:5279）；DataInit 的 `keep_old_hours`（runners.rs:410）、SwitchSource 的 `rewind_minutes`（runners.rs:744）、Replay 的 `from_batch`（runners.rs:798）、`dse meta rename --preview` 與 `add-missing`（cli.rs:514-534）；migrate-plan 的 live 測試名稱存在（time_capture_it.rs:1191、1200）。
- deploy：Dockerfile 三階段，`ORACLE_IC_SHA256` 缺少時中止（Dockerfile:31/58/93、70-72）；`meta:write` 鎖的 TTL 10 s、等待 5 s、80% 時中止（meta_lock.rs:31、56-57、100）；server `/metrics` 快取 15 s（web.rs:96、589）；S3 選主 20 路自我檢查與保留 16 筆（dse-coord-k8s s3.rs:67-68、115）；6.1 的安全預設值：核准 TTL 7 天（approval.rs:56）、登入記錄上限 10,000 筆（auth.rs:415）、approvals 分頁 100／1000 與 `x-dse-next-before`（api.rs:1566-1570）、jobs 500／5000（api.rs:631-632）、`no-store`（web.rs:372）；worker 環境變數預設值（config.rs:895-960：health `127.0.0.1:8081`、poll 200 ms、Oracle 8、Doris 32、PG 32、lease TTL 15 s）。
- quickstart：由 `crates/dse-systest/tests/quickstart_it.rs` 逐行執行（Tier 2）；`APPROVAL_JOB_ID_BASE = 1_000_000_000_000`（dse-jobs lib.rs:29）。
- system-guide：寫入閘門 8 個名額（write_gate.rs:24）、PG checkpoint 5 ms 收集視窗（state-pg lib.rs:171）、Doris 200 ms（state-doris lib.rs:75）、apply 快取 4,096 筆（sink lib.rs:158）、`/readyz` 探測（worker stores.rs:481）、token 預設 90 天／上限 365 天（tokens.rs:21）、session 清理 600 s（values.yaml:143）、DQ 結果只有 PG 會持久化（與文件相符）。

沒有逐句重新驗證：OIDC 流程（`dse-server/tests/oidc.rs` 11 項）、k8s／s3 leader 快照細節（dse-coord-k8s 測試）、console RBAC（`console_acceptance.rs`）。這些各有專屬測試套件，近期也做過審查，本次只抽查常數。

## 2. 已過時、應修改的文件內容（本次未改設計文件）

| # | 位置 | 過時內容 | 被什麼取代 |
|---|---|---|---|
| O1 | roadmap 盤點表，階段 4「剩餘」與證據欄 | 「沒有重新平衡」、「SIGTERM 會讓串流停掉」，待 `dse-worker` 修正 | 已實作：runtime.rs 的 `Balance`／`pick_handoff`（203-411）；drain 後放回佇列（1455-1459）；測試 `rebalance_local.rs::joining_worker_receives_handed_off_cdc_streams`、`requeued_streams_are_never_stranded`（runtime.rs:1842） |
| O2 | roadmap 階段 6、7「剩餘」；runbook 2.2 第 5 步最後一點；runbook 3.1 表格後的段落 | 「dse-pipeline 串流執行器尚未接上 Q56」，經由它切換的表看不到 hole 關閉與指標 | pipeline 透過引擎的 `plan_switch`（dse-pipeline/src/switch.rs:144）產生 `switch_hole`，並以 `CdcStreamJob` 執行（stream.rs:179、308）；commit 826c6bb「Q56 pipeline wiring」；測試 `dse-pipeline/tests/switch_sim.rs:176-185` |
| O3 | roadmap 階段 9 本機 K8s 段落 | 新 leader 的佇列是空的、CDC 停止，「修法待決定」；`dse-server` 沒有 k8s 協調 | leader 快照加上 `CdcTableReconciler`（runtime.rs:454-465，worker stores.rs:453）；server 的 `StoreMode::K8s`（server stores.rs:50）；system-guide 1.3 第 4 步 |
| O4 | roadmap 階段 1「剩餘」 | 「保留中的 `__shadow` 備份會拒絕下一次 DataInit、Doris HTTP 連線上限 8」 | 備份輪替加上刪除意圖紀錄（dse-pipeline/src/datainit.rs:222-383 `rotate_backups`）；`DSE_WORKER_DORIS_CONCURRENCY_LIMIT` 預設 32（config.rs） |
| O5 | system-guide 5.3 標題與最後一段 | time 模式「建置中」，「CDC 引擎主迴圈的 time 模式串接仍在進行中，尚未啟用」 | 已串接：dse-engine `cdc/time_mode.rs` 由 pipeline 串流使用；runbook 7 的移轉程序與 live 測試（time_capture_it.rs:1191、1200）；system-guide 4.4 本身也這樣寫 |
| O6 | schema 4.1～4.3 的 PG DDL | `source`、`sync_table`、`schedule`、`schedule_fire`、`lease`、`job`、`split`、`concurrency_slot`、`worker`、`checkpoint` 等表；checkpoint 欄位裡的 `batch_size_now`、`datainit:{phase,P,W}` | 實際是 `dse_config` key-value 加上 `dse_fence`、`dse_lease`、`dse_work`、`dse_fire`、`dse_scope`、`dse_worker`、`dse_checkpoint`（system-guide 1.1、2、3）；`TableCheckpointState` 見 checkpoint.rs:21-57。現在仍正確的只有 `dse_meta_column_revision` 與 `dq_result` |
| O7 | roadmap 3 情境 H | 「leader 型：15 秒內恢復分派」 | 新 leader 選出後還有寬限期（工作租約 TTL + 5 s）才派工（system-guide 1.3 第 4 步），所以實際比 15 s 長 |
| O8 | runbook 2.3 第 1 步 | 「重播起點仍在 Doris `log.{table}` 動態分區保留範圍內」 | log 用 AUTO PARTITION，不用 dynamic partition（schema 2）；保留由 `dse-purge-doris` 與 `purge_guard` 處理 |
| O9 | runbook 2.2 第 4 步 | 頁面 `/overview` | 總覽頁的路由是 `/` |
| O10 | roadmap 盤點表階段 7；runbook 3.1「15 條」 | 告警數量 | Helm 現在有 18 條（見 G24） |

## 3. 統計

| 判定 | 數量 | id |
|---|---|---|
| Missing | 6 | G01、G02、G07、G14、G22、G23 |
| Partial | 5 | G06、G08、G15、G16、G21 |
| Contradicted | 13 | G03、G04、G05、G09、G10、G11、G12、G13、G17、G18、G19、G20、G24 |
| Obsolete（文件要改） | 10 | O1～O10 |

依影響分：正確性 1（G01）；負載安全 2（G02、G12）；維運 18；其他 3（G21 的保留期限、G22、G23）。

建議的處理順序：

1. G01：先改 runbook，禁止手動換回，再做需要覆核的換回作業。
2. G12、G02。
3. G03、G04、G05、G10：都是 S，修好之後告警才會在正式路徑上真的發出。
4. 其餘只需改文件的項目（G09、G11、G13、G17～G20、G24 與 O1～O10），一次處理完。
