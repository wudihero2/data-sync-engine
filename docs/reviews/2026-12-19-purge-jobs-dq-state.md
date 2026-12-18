# 2026-12-19 正確性檢查：purge、jobs、DQ、狀態儲存

## 已修（每項都先有失敗的測試）
1. dse-purge-doris：replay guard 改成在執行 purge 之前記錄；未允許的 raw purge 在寫 guard 之前就拒絕。測試 `failed_execution_still_records_the_replay_guard`、`refused_raw_purge_records_no_guard`。
2. dse-purge-doris：purge 之後，沒有起點或起點無法和界線比較的 Replay/Reconcile 一律拒絕。測試 `unbounded_replay_is_refused_after_a_purge`、`start_that_cannot_be_compared_with_the_bound_is_refused`。
3. dse-jobs：核可參數格式錯誤時不再默默變成 None（例如錯的時間會變成無界 replay）。測試 `malformed_typed_approval_params_are_rejected_not_dropped`。
4. dse-dq：同一個正規化 key 有多筆時不再被合併成一筆而誤判通過。測試 `duplicate_keys_are_not_collapsed_into_a_false_pass`。

## 疑似問題（待處理）
| 位置 | 問題 | 嚴重度 |
|---|---|---|
| dse-worker purge_executor.rs:276 | Doris log purge 的截止點沒有限制在已套用的高水位以下；串流卡住超過保留期時，會刪掉還沒套用到 raw 的 log | 高（掉資料） |
| dse-worker purge_executor.rs ~360-380 | 執行時用 now() 重算截止點，沒有用核可時的 preview，實際刪的可能比核可的多 | 高 |
| dse-purge-doris sql.rs ~141-212、types.rs:337 | log 的 BeforeSerial purge 沒有限定來源或 epoch；SwitchSource 之後可能刪到另一個來源的新資料 | 高 |
| dse-state-doris DorisConfigStore::put | CAS 只靠 process 內的 mutex；k8s 模式下多個 pod 可能同時寫贏，purge guard 可能遺失 | 高（k8s + Doris state 模式） |
| dse-jobs from_split | worker 只要看到 split 帶 approval_id 就信任，沒有回頭確認核可狀態 | 中 |
| dse-server approval.rs:134 | 核可時沒有 from_time/from_serial 的 replay 仍會通過（guard 執行時會擋下） | 中 |
| dse-server approval.rs:574 | 雙人規則用大小寫敏感的字串比對；核可沒有期限；入列失敗時狀態已經是 ApprovedExecuted | 中 |
| dse-dq checks.rs:316-337 | CDC 表是空的而且沒設時間窗時回報 Pass，應該是「無法判定」 | 中 |
| dse-dq checks.rs ~259 | segment 指紋不一致但逐筆比對沒找到差異時仍回報 Pass | 中 |
| dse-dq lag.rs ~168 | 跨過 log 高水位的 bucket 整個算成 Lag，會遮住高水位以下真正缺的資料 | 低 |
| dse-purge-doris sql.rs:293 | Date 分區當成 UTC 午夜；raw 以本地日期分區時會差幾小時（只在允許 raw purge 時） | 低 |
| dse-state-s3 | 重試時第一次其實成功會得到 ConditionNotMatch，對外變成 Backend 錯誤 | 低 |
| dse-state-doris checkpoints | 同一個 token 的延遲重試可能讓 checkpoint 倒退 | 低 |
