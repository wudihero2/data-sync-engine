# doris-sync-engine（規劃中）

把公司三台 Oracle（MFGA、MFGB、MES）的資料同步到 Doris 的 Rust 引擎，附網頁主控台。目標是取代現有的 CDC runner 和 cdc-console，成為 all-in-one 的最終版本。

> 狀態：**只有規劃文件，還沒有程式碼。** 設計討論的完整紀錄在 [docs/open-questions.md](docs/open-questions.md)，結論已經整理進下面的文件（2026-12-18）。

## 一句話

```
Oracle 來源表 ──trigger──▶ CDC 表（SERIAL_ID 遞增；I / B / U / D）
      │                         │ CDC：依 SERIAL_ID 拉取（高水位 + 缺號）
      │                         ▼
      │          Doris log（bronze）：只新增、允許重複、json_payload VARIANT
      │                         │ 套用：在 Doris 內部，依 __batch_id，key + __seq 去重
      │                         ▼
      ├──批次增量（水位欄位）──▶ Doris raw（silver）：UNIQUE KEY、軟刪除 ──▶ raw_v（view，給使用者）
      └──批次整表（切塊平行）──▶ raw 的 shadow 表 ──原子交換──▶ raw
```

旁邊還有：**指標**（Prometheus）、**資料品質**（排程、只告警）、**網頁主控台**（風格沿用 pitr-console 和 cdc-console）。

## 同步模式與動作

每張目標表在同一時間**只綁定一個來源**（MFGA、MFGB 或 MES）和**一種模式**。

| 模式 | 來源 | 寫到 | 適用 |
|---|---|---|---|
| CDC | Oracle CDC 表 | log → raw | 有 trigger 的表，延遲平常 30 秒內、最多 1 分鐘 |
| 批次增量 | Oracle 來源表（依水位欄位） | raw | 有可靠「最後修改時間」欄位的表 |
| 批次整表 | Oracle 來源表（切塊平行） | raw（換表） | 小表，或需要定期完整覆蓋的表 |

| 動作 | 說明 |
|---|---|
| DataInit | 建新表、原子交換、保留備份表；三種模式共用；使用者查詢不中斷 |
| SwitchSource | 換來源（例如 MFGA → MFGB）：輕量做法（往前 30 分鐘重播）或完整 DataInit |
| Replay | 從 Doris log、Oracle CDC 表或 Oracle 來源表重新套用；起點由使用者在介面上選 |
| Reconcile | 依號碼區間比對 Oracle CDC 表和 Doris log，對不上就重抓（缺號的安全網） |
| DQ | 排程比對來源和 raw，只告警 |
| Purge | 清 Oracle CDC 表、Doris log 和 raw 的舊資料 |

所有工作都可以設定排程（cron + 時區）、立刻執行、暫停 / 恢復。

## 文件

| 文件 | 內容 |
|---|---|
| [docs/design.md](docs/design.md) | 同步邏輯：CDC、缺號、`__seq`、套用、切塊、批次、DataInit、SwitchSource、Replay、Purge、DQ、主控台 |
| [docs/architecture.md](docs/architecture.md) | 分散式架構：通用介面（plugin）、Enumerator / Reader、兩種協調實作、狀態儲存、排程、容量估算、GooseDB 借鑑 |
| [docs/schema.md](docs/schema.md) | Doris 表（log、raw、view）和 PG 實作的中繼資料表 DDL |
| [docs/roadmap.md](docs/roadmap.md) | 分階段做法、crate 規劃、測試情境、測試環境 |
| [docs/open-questions.md](docs/open-questions.md) | 問題、你的回答、每一輪討論的紀錄 |

## 現有程式的定位

`test_doris_pipeline` 裡的 ora2doris、oradq、cdc-console，以及 pitr-console 的 CSS，都是 **POC**：參考它們驗證過的做法，但**不直接搬程式碼**。新專案用 Cargo workspace 重新設計，先定介面，再把驗證過的邏輯搬進對應的 crate（見 [roadmap.md](docs/roadmap.md)）。
