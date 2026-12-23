# 2026-12-23 CDC time capture 對抗式正確性檢查

範圍：`docs/cdc-time-capture.md`、`dse-core::time_capture`、`dse-engine::cdc::time_mode`（快速路徑、結算掃描、補抓、checkpoint、AIMD、fencing）、`dse-source-oracle` 的 time SQL、`dse-sink-doris` 的 apply 規則與 `log_rowids_in_range`、`dse-reconcile::time_mode`、purge、DataInit、SwitchSource。

目標：找出會掉資料、弄壞資料，或讓 Oracle / Doris 過載的情況。每個疑點都先寫失敗的測試（用 engine fakes，Tier 0，毫秒級），能就地修的就修。

## 已確認並修正

| # | 嚴重度 | 位置 | 問題 | 測試 | 修正 |
|---|---|---|---|---|---|
| TC-1 | 高（弄壞資料／誤暫停） | `dse-engine/src/cdc/time_mode.rs` `time_backfill`；`traits.rs` `LogSink::log_rowids_in_range`；`dse-sink-doris/src/log_sink.rs` `log_rowids_in_range_sql` | 補抓時讀 log 的 ROWID 清單沒有限定世代。SwitchSource 之後，重抓窗口裡還有舊世代的 log 列。 | `dse-engine/tests/time_capture.rs::backfill_after_a_switch_ignores_log_rows_of_older_epochs`、`tests/rowid_range.rs::only_rows_of_the_requested_epoch_are_listed`、`log_sink.rs::rowid_range_sql_is_fixed_shape_bounded_and_prunes_partitions` | 9a46e0a |
| TC-3 | 中（Oracle 負載） | `dse-engine/src/cdc/time_mode.rs` `time_sweep` / `time_backfill` | 一個桶的 ROWID 清單超過 `BACKFILL_ROWID_LIMIT`（100,000）時，每次掃描都整份重列，然後放棄。 | `dse-engine/tests/time_capture_load_budget.rs::truncated_bucket_is_not_relisted_until_its_count_changes` | 9a46e0a |

### TC-1：舊世代的 log 列

`log_rowids_in_range` 回傳所有世代的 ROWID。SwitchSource 之後，重抓窗口內的 log 還留著舊來源的列，因此會出兩種錯：

1. **新來源的 ROWID 和舊的不同**（不同資料庫、邏輯複寫）。
   - 窗口內只要有一筆晚 commit 被補抓，`on_backfill` 記下的就是「Doris 已有的 distinct 數 + 補抓數」，其中含舊來源的 ROWID，所以 ledger 比 Oracle 多。
   - 下一次掃描就以 `DSE-013` 暫停，需要人工 rebaseline。
   - 測試裡 ledger 是 4、Oracle 是 3。
2. **新來源的 ROWID 和舊的相同**（physical standby）。
   - 切換當下 standby 落後：某筆變更舊世代已經寫進 log，新世代重抓時卻還看不到。
   - 之後它可見了，補抓卻以為 log 已經有這個 ROWID，不再抓。
   - 新世代重抓到的同 key **較舊**變更，`__seq` 的世代比較大，結果在 raw 裡勝出，raw 停在舊值。
   - 只有每日對帳（只看目前世代）能找回。

修正：
- trait 多一個 `epoch` 參數。
- Doris SQL 加上 `AND <epoch> = E`，仍是固定形狀、有上限，SQL 形狀測試有斷言。
- fake 同步修改。
- 引擎傳入 `self.epoch`。

### TC-3：超過上限的桶不斷重列

單分鐘超過 10 萬列的熱表，只要那一分鐘有晚 commit：
- 每 60 秒就向 Oracle 列一次 100,001 個 ROWID（最多 16 個桶），Doris 端也一樣；
- 清單被截斷，所以什麼都沒補；
- 一直持續到桶離開結算窗口（預設 2 小時）。

修正：
- `TimeRun::over_limit` 記住被截斷的桶，以及當時 Oracle 的筆數；筆數沒變就不再列。
- 桶離開窗口或補抓成功時移除。
- 只存在記憶體，重啟後最多再列一次。
- 這種桶本來就交給每日對帳。設計文件 7.2 的說明已更新。

## 已確認、未修（需要設計決定）

### TC-2（高，弄壞資料）：`__seq` 相同時，勝出者不確定

`__seq = epoch · 2^96 + 順序值 · 2^32 + 子順序`，子順序 B=0、U=1、I/D=0。兩個不同變更的順序值和子順序都相同時：
- 同一次 apply 裡，勝出者由 `__dse_batch DESC, __dse_log_id DESC` 決定；
- `log_id` 依讀取順序配發，但快速路徑的讀取 SQL 沒有 `ORDER BY`（`build_time_cdc_range_query`），順序是 Oracle 回傳的順序，不是交易順序；
- 分屬不同 apply 時，Doris MOW 的 sequence 欄位相同，後載入的贏。

會相同的情況（設計文件第 2 節只排除了「TIMESTAMP(6) 同一微秒」）：
1. **沒有 `CDC_SCN`，created-at 是 `DATE` 或 `TIMESTAMP(p<6)`**。`schema.rs` / `sql.rs` 目前都接受這些型別。
   - 同一個 key 在同一秒（或毫秒）內被兩筆交易先後修改，順序值相同。
   - 例：`v=1` 之後 `v=2`，raw 可能停在 1。
2. **有 `CDC_SCN`，同一筆交易裡多條 statement**。
   - `DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER` 在同一筆交易的幾條 statement 之間常常傳回同一個 SCN：SCN 只在 commit 或定期遞增時前進，安靜的系統上幾 ms 內不會變。
   - 同交易內同一個 key 改兩次：兩個 U 的 `__seq` 相同，勝出者不確定。
   - 同交易內 PK 來回 A→B→A：B1(A)、U1(B)、B2(B)、U2(A)。key B 的 U1（子順序 1）會壓過 B2（子順序 0），**B 變成幽靈列**。
   - 即使用 TIMESTAMP(6) 不用 SCN，這個例子也只靠兩條 statement 的微秒不同才正確。

建議（需要決定，所以沒有就地改）：
1. bootstrap preflight 的規則：沒有 `CDC_SCN` 時，time 模式要求 `TIMESTAMP(6)` / `TSTZ(6)` / `TSLTZ(6)`；`DATE` 或低精度要明確設定 `accept_tied_order_risk`，並寫進文件。
2. 交易內順序：trigger 範本多寫一欄 `CDC_TX_SEQ`，用 package 變數在同一個 `DBMS_TRANSACTION.LOCAL_TRANSACTION_ID` 內遞增。`__seq` 子順序改成 `CDC_TX_SEQ · 2 + op 子順序`，順序值仍是 SCN 或時間。這樣有 SCN 時也能分出交易內的先後。這會改 trigger 範本和 `time_seq`，屬於設計變更。
3. 在修好之前先能偵測：寫 log 時如果同一批裡同一個 key 出現相同的 `__seq`，送 metric 和警告。

### TC-4（中，已記載的限制，但目前沒有警報）：Oracle 時鐘先往前跳、再校正回來

- 時鐘往前跳 X 時，快速路徑把 `hw_ts` 推到「跳過的時間 − safety」：空範圍走一次探測捷徑，有資料時每步 `max_span`，幾分鐘內就到。
- 時鐘校正回來後，新列的 created-at 都比 `hw_ts` 小：
  - 快速路徑停住 X 這麼久；
  - 結算掃描只看 `(hw − settle, hw]`。X 大於 `settle_window` 時，這段期間的列**全部**不在掃描範圍，只能靠每日對帳。
- 設計文件已寫「容忍度要扣掉時鐘回跳」，但引擎只記一行 `tracing::warn`（`database clock stepped back`）。
- 建議：探測發現 `db_now < hw_ts − settle_window / 2` 時：
  - 送 DSE 警報，表進入暫停（與 `DSE-013` 同一套流程）；
  - 由操作者 rebaseline，把 `hw_ts` 設回 `db_now − settle_window`；重抓的重複列無害。

## 後續：TC-2、TC-4 的決定與實作

協調者的決定已在同一個分支實作（上面「建議」保留作為紀錄）。

TC-2：
- (a) Preflight：沒有 `CDC_SCN` 時，time 模式要求 `TIMESTAMP(6)` / `TSTZ(6)` / `TSLTZ(6)`。其他型別要設定 `accept_tied_order_risk`。
  - 這是 identity 層級的設定，要經過核准。
  - gauge `dse_table_tied_order_risk_accepted` 記錄有哪些表接受了這個風險。
- (b) SCN 表改用另一種 `__seq` 配置，不改 trigger：`epoch 20 bits | SCN 48 bits | created_at UTC 微秒 53 bits | 子順序 1 bit`，共 122 bits，是正的 LARGEINT。
  - Preflight 會讀一次目前的 SCN，不小於 2^48 就拒絕。
  - serial 表和沒有 SCN 的 time 表，編碼都不變。
  - 世代地板（snapshot seq）跟著配置走。
  - 已經在跑的 time 表不能改 `scn_column`，因為 checkpoint 記了 `scn_ordered`，必須重建。
  - A→B→A 和「同交易同 key 改兩次」都有測試；舊編碼下 A→B→A 的測試會失敗。
- (c) 寫 log 前先依 (`__seq`, 佇列 ROWID) 排序，再配發 log_id。所以相同 `__seq` 時，結果由 ROWID 決定，不再看讀取順序。
  - 同一批裡同一個 key 出現相同 `__seq` 時，會累加 `dse_cdc_time_seq_ties_total`、寫 warn log，並送 DSE-015 警告。警告每表每小時最多一次。

TC-4：
- 探測發現 `db_now < hw_ts − settle_window/2` 時，送 DSE-014（嚴重），表進入暫停（`ClockSteppedBack`）。
- TZ-naive 欄位多容許 1 小時，避免秋季 DST 回撥誤報。
- 操作者 rebaseline 後，`hw_ts` 設回 `db_now − settle_window`。

## 檢查過、判定沒問題

- **快速路徑／checkpoint 順序**：暫存的範圍要等所有列都確實寫進 log，才用 `on_fast_read` 推進 `hw_ts` 與 ledger；checkpoint 在那之後。log 寫入後、checkpoint 前當掉會重讀，重複列無害（`crash_between_log_write_and_checkpoint_rereads_and_converges`）。
- **`on_backfill` 記絕對值**：補抓寫入後、checkpoint 前當掉，還原的 ledger 偏低。下次掃描時 diff 找不到缺的列，直接以 log 現有的 distinct 數校正，不會卡住。
- **掃描上界**：只掃 `hw` 以下完整的桶。`hw` 所在的桶還在接收快速路徑的列，不比，避免競爭。
- **探測捷徑**：`MAX(created_at)` 看不到未 commit 的列。探測之後才 commit、created-at ≤ hi 的列就是晚 commit，由掃描補抓（`max_commit_lateness` 之內保證）。
- **Fencing／lease 遺失**：每次 `write_log` 前後都 `check_owner`；ledger 與 `hw_ts` 只在記憶體，checkpoint 帶 fencing token；補抓中途失去 lease 時，新 owner 從 checkpoint 重來，`on_backfill` 是絕對值。
- **補抓中 AIMD 縮小／OOM 暫停**：已寫的前段會從暫存移除；`on_backfill` 不執行，桶留到下次掃描，屆時已寫入的部分算在 log 的 distinct 數裡。快速路徑 OOM 時範圍不套用、不推進。
- **DataInit 與寫入閘門**：
  - snapshot 的 `__seq (epoch,0,0)` 小於該世代所有 CDC 列。
  - 等到 `hw ≥ T` 且跑過一次掃描，在獨佔閘門下套用整個世代的 log 再 swap；swap 後才補到的變更以較大的 `__seq` 套到新 Live。
  - 附記：`last_sweep_ms`（串流 worker 的時鐘）和 `at_ms`（DataInit worker 的時鐘）跨主機比較，時鐘偏差可能讓等待提早結束。後果只是 swap 後短暫的舊值，會自行收斂，沒有掉資料。
- **SwitchSource**：`anchor = min(新 db_now, 舊 hw)`，重抓一個窗口，apply 屏障擋到 `hw` 追上；兩邊 created-at 必須同時區、同型別（`check_switch_time_column`）。TC-1 之外沒有發現問題。
- **桶邊界（原生 vs UTC）**：
  - 補抓範圍 `(b − 1µs, b + 60s − 1µs]` 與 Oracle 的 `TRUNC(…, 'MI')` 分組一致。
  - 不帶時區的欄位用 `native_bound_to_utc`，歧義時取較早的時間點，對應是單調的。
  - 秋天回撥那一小時，第二輪的列在 log 的 UTC 範圍外，會重抓一次（重複無害），ledger 仍等於 Oracle 的筆數（`naive_local_created_at_across_the_fall_back_hour_converges`）。
- **B/U 規則、跨交易**：
  - 同一個 key 的不同交易由 row lock 排序，`__seq` 嚴格遞增（假設不相同，見 TC-2）。
  - PK 來回改：每次的 B 在自己的 `__seq` 墓碑舊 key，之後的 U/I 以較大的 `__seq` 蓋過。
  - 舊 key 之後被 insert 重用：I 的 `__seq` 大於 B，I 勝出。
- **purge 後 ROWID 重用、partition drop**：
  - purge 截止點 ≤ `min(hw_min − settle, 對帳浮水印)`，而且浮水印必須是同一世代。
  - 所有 ROWID 比對都限定在窗口內的單一桶；被重用的 ROWID 屬於另一個桶裡的列，不會撞到。
  - drop partition 只動截止點以下整個分區，結論相同。
- **purge 的 hw 後備值**：缺 `hw_ts_micros_min` 時，`purge_executor.rs` 改讀 `time_capture.hw_ts_micros`（原生座標）。對 UTC 以東的不帶時區欄位，這個值偏晚，但截止點仍受同世代對帳浮水印約束，而且現行 checkpoint 一定會寫 `hw_ts_micros_min`。低風險，只記錄。
- **queue 很大時的掃描上限**：`COUNT` 最多 `settle/bucket` 組（預設 120）；ROWID 清單每桶 ≤ 100,001；每次掃描 ≤ 16 桶；每次抓取 ≤ 256 個 bind（16/64/256 固定形狀）。重複成本見 TC-3。
- **Doris `log_rowids_in_range` 截斷**：用 `LIMIT limit+1`，超過時回錯，不會默默截斷；引擎把它當成無法結算（TC-3）。
- **設定監看中途切模式**：serial→time 走 rebaseline（世代 +1，`hw = coverage − settle`）；time→serial 拒絕；重啟時丟掉記憶體裡還沒套用的範圍，從 checkpoint 重讀。
- **暫停狀態**：不推進、不修剪，重啟後仍是暫停；rebaseline 才恢復。

## 測試

- `cargo test --offline -p dse-engine -p dse-sink-doris -p dse-sqllint`：全部通過（engine `time_capture` 12、`time_capture_load_budget` 5、`rowid_range` 4，其餘不變）。
- `cargo clippy --offline -p dse-engine -p dse-sink-doris -p dse-pipeline --all-targets --all-features -- -D warnings`：乾淨。
- 線上：`scripts/it.sh --chunk sink-doris` 通過（exit 0，310 秒，19 個測試全過）。其中 `log_rowids_in_range_matches_fake_and_tolerates_legacy_log` 在真的 Doris 上驗證了加上 epoch 條件的新 SQL（sink_it 5 個測試共 39.7 秒）。
