# 表結構草稿

> 2026-12-18 依 [open-questions.md](open-questions.md) 的討論整理。欄位名稱和型別在實作時會再調整。

## 1. 命名

| 層 | database | 表名 | 例子 |
|---|---|---|---|
| log | `log` | `{來源群組}__{schema}_{表}`，全小寫 | `log.mfg__mfg_lot_hist` |
| raw | `raw` | 同上 | `raw.mfg__mfg_lot_hist` |
| raw_v（給使用者） | `raw_v` | 同上 | `raw_v.mfg__mfg_lot_hist` |
| shadow / 交換後的備份 | `raw` | `{正式表名}__shadow` | `raw.mfg__mfg_lot_hist__shadow` |

- 用**來源群組**（`mfg` = MFGA/MFGB、`mes` = MES）當前綴：MFGA 和 MFGB 資料相同、可以切換，切換後表名不變；實際從哪台讀的記在 `src`（預設 `__src`）。
- 中繼資料欄位預設使用雙底線開頭（例如 `__serial_id`、`__seq`、`__is_deleted`；`json_payload` 預設無前綴），避免和 Oracle 欄位撞名；實際實體名稱可依企業命名規範自訂（見第 1.1 節）。

### 1.1 中繼資料欄位命名規則、標記與更名原則

引擎內部所有邏輯統一以邏輯鍵（`MetaColumn`，共 22 個欄位）引用中繼資料欄位，執行期再透過該表綁定的 `MetaColumnNames` 對應到實際的 Doris 實體欄位名，不在 SQL、DDL、DQ 或主控台程式中寫死 `__` 名稱：

1. **全域組態與單表凍結綁定**：
   - `ConfigStore` 儲存一份全域命名組態（global profile），建立新表時以「全域組態疊加單表覆寫」解析出 22 個欄位的有效實體名稱，直接凍結寫入該表設定並標註 `meta_columns_version = 1`，同時在修訂歷史表 `dse_meta_column_revision` 寫入第 1 版紀錄。
   - 後續修改全域組態只影響**未來新建的表**，不會動到既有表的凍結綁定。
2. **命名驗證規則**：
   - 每個實體名稱必須符合 Doris 識別字規則（1–64 字元，僅限英文字母、數字、底線，首字為字母或底線）。
   - 禁止 `__doris_` 保留前綴（不分大小寫）。
   - 22 個中繼資料欄位的實體名稱彼此不可重複（不分大小寫）。
   - 不可與該表的來源欄位撞名（包含 `uk_cols`、`seq_column` 與所有來源業務欄位，不分大小寫）。
3. **Doris 欄位註解標記（`dse:meta`）**：
   - 建表與更名時，每個中繼資料欄位的 Doris `COMMENT` 必須帶上標準標記 `dse:meta=<logical_key>`（例如 `COMMENT 'dse:meta=seq | sequence column'`、`COMMENT 'dse:meta=is_deleted | soft delete flag'`），確保任何表即使改成自訂欄位名，仍能由 schema 直接辨識各中繼資料欄位的邏輯角色。
4. **`raw_v` 過濾機制**：
   - 建置與重建 `raw_v` 時，依該表凍結的 `MetaColumnNames` 映射排除所有中繼資料欄位，並以 `is_deleted` 對應的實體欄位名撰寫 `WHERE <is_deleted_col> = 0`，不再依賴欄位名稱是否以 `__` 開頭判斷。
5. **既有表更名原則（Doris 4.1.5 實測驗證）**：

| 政策 | 涵蓋的邏輯欄位 | 說明 |
|---|---|---|
| 僅限建表時設定（creation-only） | `cdc_date` | `log` 表的 `PARTITION BY RANGE` 分區鍵；Doris 4.1.5 禁止以 `ALTER TABLE ... RENAME COLUMN` 更名分區欄位，因此建表後不可更名 |
| 建表後可更名（renamable） | 其餘 21 個中繼資料欄位（含 `seq`、`cdc_rowid`、`serial_id`、`op`、`is_deleted`、`json_payload` 等） | Doris 4.1.5 支援 `ALTER TABLE ... RENAME COLUMN`（含 `seq`，更名時會自動更新 `function_column.sequence_col` 屬性並維持順序比較語意）；變更須經過預覽差異與雙人覆核（`RenameMetaColumns`），在表的獨佔寫入閘門下執行 DDL、重建 `raw_v`，並將 `meta_columns_version` 遞增且寫入只新增的修訂歷史 |

## 2. log（bronze）

> 下方 DDL 以預設實體欄位名為例；實際建表時會依該表綁定的 `MetaColumnNames` 替換各中繼資料欄位名，並在 `COMMENT` 加上 `dse:meta=<logical_key>` 標記。

```sql
CREATE TABLE log.mfg__mfg_lot_hist (
    __cdc_date        DATE         NOT NULL COMMENT '分區用：CDC_CREATED_AT（UTC）的日期',
    __serial_id       BIGINT       NOT NULL COMMENT 'Oracle CDC 表的 SERIAL_ID',
    __op              CHAR(1)      NOT NULL COMMENT 'Oracle CDC 表的 OP_TYPE：I / B / U / D',
    __cdc_created_at  DATETIME(6)  NOT NULL COMMENT 'Oracle CDC 表的 CDC_CREATED_AT（轉成 UTC）',
    __src             VARCHAR(16)  NOT NULL COMMENT '實際來源：MFGA / MFGB / MES',
    __epoch           INT          NOT NULL COMMENT '世代（SwitchSource 輕量做法時 +1）',
    __seq             LARGEINT     NOT NULL COMMENT '引擎寫入時算好：世代 | SERIAL_ID | 子順序（design 第 4 節）',
    __batch_id        BIGINT       NOT NULL COMMENT '寫入批次，套用時依範圍處理',
    __split_id        BIGINT       NULL     COMMENT '哪個 split 讀的（平行讀取時）',
    __job_id          BIGINT       NOT NULL COMMENT '哪個工作寫的（CdcStream / Replay / Reconcile…）',
    __worker          VARCHAR(64)  NOT NULL COMMENT '哪個 pod 寫的',
    __label           VARCHAR(128) NOT NULL COMMENT 'Stream Load label',
    __log_id          BIGINT       NOT NULL COMMENT '每一列的雪花 ID（log 層自己的）',
    __extracted_at    DATETIME(6)  NOT NULL COMMENT '引擎從 Oracle 讀到這列的時間（UTC）',
    __ingested_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT '寫進 Doris 的時間',
    -- 可選：設定裡指定要展開的欄位，例如
    -- LOT_ID         VARCHAR(64)  NULL,
    json_payload      VARIANT      NOT NULL COMMENT '來源表整列（排除設定裡指定不要的欄位）',
    __cdc_rowid       VARCHAR(32)  NULL     COMMENT 'time 模式：queue table 該列的 ROWIDTOCHAR(ROWID)；serial 模式為 NULL'
)
DUPLICATE KEY (__cdc_date, __serial_id)
AUTO PARTITION BY RANGE (date_trunc(__cdc_date, 'day')) ()
DISTRIBUTED BY HASH (__serial_id) BUCKETS AUTO;
-- 需要時於 PROPERTIES 指定："group_commit_interval_ms" = "2000"（group commit 只允許 off / sync）
```

- log 允許重複（at-least-once），所以沒有 UNIQUE KEY。
- `__cdc_rowid`（邏輯鍵 `cdc_rowid`，可更名，只在 log，不進 raw / `raw_v`）：`time` 抓取模式（見 [cdc-time-capture.md](cdc-time-capture.md)）存 queue table 該列的 `ROWIDTOCHAR(ROWID)`，`serial` 模式為 NULL。結算掃描用 `LogSink::log_rowids_in_range`（`cdc_date` 加 `cdc_created_at` 範圍、`DISTINCT`、有上限，超過上限回錯誤而不是截斷）找出 log 已有的 rowid。raw 一個 key 只留一列，不記 queue 列身分，所以不複製這個欄位。
- 這個欄位加在欄位清單**最後面**。此前建立的 log 表沒有它：`TableDdl::ensure` 只回報一筆 `missing column`，不會自動改表（`ensure` 從不改既有物件）；寫入時 NULL 的 rowid 不會送出，所以 serial 模式照常寫入，非 NULL 的 rowid 寫到沒有該欄位的表會被拒絕（Doris 會默默忽略不認得的 JSON key），讀取則回空清單。要啟用 time 模式，操作者送出 `dse meta add-missing <表> --reason …`：這是 `RenameMetaColumns` 作業的 `add_missing` 目標，走同一套雙人覆核、獨佔寫入閘門與只新增的修訂歷史（版次 +1、名稱不變），對 log 表執行 `ADD COLUMN`（nullable、加在最後，Doris light schema change，先檢查 `light_schema_change`，不是就拒絕；可重複執行，欄位已在就不動；`raw` 與 `raw_v` 不動）。切換 `time` 模式前的前置檢查（`TableDdl::require_optional_log_columns`）在欄位缺少時拒絕並指向這個作業，不會默默改表。步驟見 [runbook.md](runbook.md) 2.5.1。
- log 使用 `AUTO PARTITION BY RANGE (date_trunc(__cdc_date, 'day')) ()`，**不啟用** `dynamic_partition.*` 屬性，確保延遲到達或重播（Replay）的歷史列不會被 Doris 拒絕；保留期限改由 `dse-purge-doris` 依截止點執行 `DROP PARTITION` / `TRUNCATE PARTITION` 清理。
- 一個 `SERIAL_ID` 的 B 和 U 一定在同一批：引擎切批次時以號碼為單位，不會把同一個號碼拆到兩批。
- 寫入的連線先 `SET time_zone = '+00:00'`，時間一律 UTC。

## 3. raw（silver）

> 下方 DDL 與 `raw_v` 以預設實體欄位名為例；實際建表時依該表凍結的 `MetaColumnNames` 替換各中繼資料欄位名、`function_column.sequence_col` 與 `raw_v` 的過濾欄位，並在 `COMMENT` 加上 `dse:meta=<logical_key>` 標記。

```sql
CREATE TABLE raw.mfg__mfg_lot_hist (
    -- UK 欄位（依 Oracle 的 PK / UK），放在最前面
    LOT_ID              VARCHAR(64)    NOT NULL,
    SEQ_NO              INT            NOT NULL,
    -- 其餘來源欄位，型別依 Oracle 對應
    QTY                 DECIMAL(18,4)  NULL,
    STATUS              VARCHAR(16)    NULL,
    UPDATED_AT          DATETIME(6)    NULL,
    -- metadata：從 Oracle 一路帶過來的
    __serial_id         BIGINT         NULL     COMMENT 'CDC：最後一次變更的 SERIAL_ID；批次模式為 NULL',
    __op                CHAR(1)        NULL     COMMENT 'CDC：最後一次變更的 OP_TYPE；批次模式為 NULL',
    __cdc_created_at    DATETIME(6)    NULL     COMMENT 'CDC：最後一次變更的 CDC_CREATED_AT（UTC）',
    __src               VARCHAR(16)    NOT NULL COMMENT '實際來源：MFGA / MFGB / MES',
    __epoch             INT            NOT NULL,
    -- metadata：從 log 帶過來的（CDC 模式）
    __log_id            BIGINT         NULL     COMMENT '來自 log 的哪一列（log 的雪花 ID）',
    __batch_id          BIGINT         NULL     COMMENT '來自 log 的哪一批',
    __ingested_at       DATETIME(6)    NULL     COMMENT '那一列寫進 log 的時間',
    -- metadata：raw 這一層自己的
    __seq               LARGEINT       NOT NULL COMMENT 'sequence column（design 第 4 節）',
    __mode              VARCHAR(16)    NOT NULL COMMENT 'cdc / batch_incr / batch_full / datainit / replay / key_repair',
    __job_id            BIGINT         NOT NULL COMMENT '哪個工作寫的',
    __split_id          BIGINT         NULL     COMMENT '批次模式：哪個 split 讀的',
    __worker            VARCHAR(64)    NOT NULL COMMENT '哪個 pod 寫的',
    __extracted_at      DATETIME(6)    NOT NULL COMMENT '從 Oracle 讀到這列的時間（UTC）',
    __is_deleted        TINYINT        NOT NULL DEFAULT 0,
    __deleted_at        DATETIME(6)    NULL,
    __write_id          BIGINT         NOT NULL COMMENT '每次寫入 raw 產生的雪花 ID（Q44）',
    __written_at        DATETIME(6)    NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT '每次寫入時押上（Doris 不允許 __doris_ 開頭的欄位名）'
)
UNIQUE KEY (LOT_ID, SEQ_NO)
DISTRIBUTED BY HASH (LOT_ID) BUCKETS AUTO
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col"     = "__seq"
);

CREATE VIEW raw_v.mfg__mfg_lot_hist AS
SELECT LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT
FROM raw.mfg__mfg_lot_hist
WHERE __is_deleted = 0;
```

- **metadata 欄位盡量多記**（2026-12-18 決定）：Oracle 的 `SERIAL_ID`、`OP_TYPE`、`CDC_CREATED_AT` 一路從 CDC 表帶到 log、再帶到 raw，加上 log 和 raw 各自的雪花 ID，以及工作、split、pod、讀取和寫入時間，方便追查任何一列「從哪來、誰寫的、什麼時候」。使用者看的是 `raw_v`，依該表綁定的 `MetaColumnNames` 映射排除所有中繼資料欄位，並以對應的 `is_deleted` 欄位過濾 `= 0`（不依賴 `__` 字首）。
- **已驗證：** `LARGEINT` 可以當 sequence column（stage 0 第 1 項）。
- 欄位名不能用 `__doris_` 開頭（Doris 保留字首），所以寫入時間叫 `__written_at`。
- 要用分區方式 purge 的 raw 表，分區欄位必須放進 UNIQUE KEY，建表時就要決定。
- **raw 分區（gap-b G21／gap-c GO-08）**：每表可選 `layout.raw_partition = {"column": "TX_TIME", "granularity": "day" | "month"}`（預設 `day`）。欄位必須是 UNIQUE KEY 的一員、型別為 `DATE`／`DATETIME`（設定存檔與建表時都會驗證）。建表時 `TableDdl::raw_sql` 在 `UNIQUE KEY` 與 `DISTRIBUTED BY` 之間加上 `AUTO PARTITION BY RANGE (date_trunc(`TX_TIME`, 'day')) ()`（golden：`crates/dse-sink-doris/tests/golden/ddl_raw_partitioned.sql`）。DataInit 的 shadow 平常以 `CREATE TABLE ... LIKE` 建立，會沿用 live 的分區；live 的分區（`SHOW CREATE TABLE` 讀回）與設定不同時，該次 DataInit 改用設定的 DDL（`TableDdl::shadow_sql`）建立 shadow，swap 後就是新分區。既有表不會被改動，`ensure` 只回報差異。`layout` 是 identity 等級設定：改動要走雙人覆核，核准後仍要再跑一次 DataInit 才會生效。可透過主控台 `/tables` 表單、API 或設定匯入設定。
- **log 保留天數**：`layout.log_retention_days = N`（1..=3650）。建表時（API、主控台、設定匯入）會順便建立排程 `{table}-log-retention`：每日 03:17 UTC 執行 `Purge`，參數 `{"target":"log","method":"drop_partition","retention_days":N}`。只建不改，所以重複建表不會重複建立，也不會蓋掉人工改過的排程。透過已核准的 identity 變更修改 N 時，排程會跟著更新。排程的 Purge 只能清 `log`（`drop_partition` 或 `truncate_partition`）。
- **型別對照：** 參考 ora2doris（NUMBER → DECIMAL 或 BIGINT、DATE → DATETIME、TIMESTAMP → DATETIME(6)、VARCHAR2 → VARCHAR 位元組數 × 3）；LOB 第一版不處理。

### 3.1 套用 log → raw（示意）

```sql
-- 1) I / U / D：每個 key 取 __seq 最大的那筆
INSERT INTO raw.mfg__mfg_lot_hist
    (LOT_ID, SEQ_NO, QTY, STATUS, UPDATED_AT,
     __serial_id, __op, __cdc_created_at, __src, __epoch,
     __log_id, __batch_id, __ingested_at,
     __seq, __mode, __job_id, __worker, __extracted_at,
     __is_deleted, __deleted_at, __write_id)
SELECT
    CAST(json_payload['LOT_ID'] AS VARCHAR(64)),
    CAST(json_payload['SEQ_NO'] AS INT),
    CAST(json_payload['QTY'] AS DECIMAL(18,4)),
    CAST(json_payload['STATUS'] AS VARCHAR(16)),
    CAST(json_payload['UPDATED_AT'] AS DATETIME(6)),
    __serial_id, __op, __cdc_created_at, __src, __epoch,
    __log_id, __batch_id, __ingested_at,
    __seq, 'cdc', {job_id}, {worker}, __extracted_at,
    IF(__op = 'D', 1, 0),
    IF(__op = 'D', __cdc_created_at, NULL),
    {write_id 起點} + rn2                         -- 雪花 ID 由引擎給一段範圍
FROM (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY json_payload['LOT_ID'], json_payload['SEQ_NO']
                           ORDER BY __seq DESC) AS rn,
        ROW_NUMBER() OVER () AS rn2
    FROM log.mfg__mfg_lot_hist
    WHERE __batch_id BETWEEN {a} AND {b}
      AND __cdc_date >= {這段批次最早的日期}          -- 分區裁剪
      AND __op IN ('I', 'U', 'D')
) t
WHERE rn = 1;

-- 2) B 的 UK 和同號碼的 U 不同（更新改到 UK）→ 舊 UK 軟刪除
INSERT INTO raw.mfg__mfg_lot_hist (…同上…)
SELECT {B 的 UK 與欄位}, b.__seq, 'B', b.__src, b.__batch_id, 1, b.__cdc_created_at, …
FROM log.mfg__mfg_lot_hist b
JOIN log.mfg__mfg_lot_hist u
  ON u.__serial_id = b.__serial_id AND u.__op = 'U' AND u.__batch_id BETWEEN {a} AND {b}
WHERE b.__op = 'B' AND b.__batch_id BETWEEN {a} AND {b}
  AND (b.json_payload['LOT_ID'] <> u.json_payload['LOT_ID']
    OR b.json_payload['SEQ_NO'] <> u.json_payload['SEQ_NO']);
```

- log 有重複時，同一個 `__seq` 的多筆內容相同，取哪一筆都一樣。B 和 U 的 join 也要先用 `ROW_NUMBER()` 各自去重，否則重複的列會造成多筆配對。
- `json_payload` 的欄位用在 `PARTITION BY`、`<>` 比較時，要明確 `CAST` 成原本的型別。
- 實測（stage 0 第 5 項）：100 萬筆（含 10 萬組 B/U、2.5 萬次改 UK、200 筆重複）套用 0.70 秒；10 萬筆一批 0.30 秒；結果和 Python 參考實作完全一致。
- 跨批次的先後由 sequence column 判斷，所以批次範圍可以平行套用、可以重套。

## 4. 中繼資料：PG 實作

> 這是 `ConfigStore`、`LeaseStore`、`WorkQueue`、`TriggerDedup`、`ConcurrencyLimiter`、`StateStore` 的 **PG 實作**所用的表（定義見 `crates/dse-coord-pg/migrations/` 與 `crates/dse-state-pg/migrations/`，完整儲存對照見 [system-guide.md](system-guide.md) 1～3 節）。Doris / S3 / SQLite 實作存的是同樣的邏輯資料，格式依各自實作。

### 4.1 設定（ConfigStore）

來源（`source:{名稱}`）、同步表（`sync_table:{名稱}`）、排程（`schedule:{名稱}`）、通知管道（`notify_channel:{名稱}`）、全域中繼資料命名（`meta_columns:global_profile`）、帳號與控制紀錄等設定統一以 key-value JSONB 存於 `dse_config`，搭配 `dse_config_version` 讓各 worker 輪詢偵測變更：

```sql
CREATE TABLE dse_config (
    key             text PRIMARY KEY,              -- 例如 source:MFGA、sync_table:mfg__mfg_lot_hist、schedule:...
    version         bigint NOT NULL,               -- 樂觀鎖版本號
    value           jsonb NOT NULL
);

CREATE TABLE dse_config_version (
    singleton       boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version         bigint NOT NULL
);

-- 單表中繼資料欄位映射修訂歷史（只新增不修改，由 DB trigger 禁止 UPDATE / DELETE）：
CREATE TABLE dse_meta_column_revision (
    table_name      text NOT NULL,
    version         bigint NOT NULL,
    names           jsonb NOT NULL,                -- 該版次凍結的 MetaColumnNames 覆寫對照
    changed_by      text NOT NULL,
    changed_at_ms   bigint NOT NULL,
    reason          text,
    PRIMARY KEY (table_name, version)
);
```

同步表（`sync_table:{名稱}`）的 value 另含 `number_overrides`（每欄 `NUMBER` 型別覆寫）和 `reinit`（身分變更後待重新初始化的標記，只有 DataInit 或 SwitchSource 會清除，見 runbook 2.6）。

實際的排程進度存在 ConfigStore 的 `schedule-progress:{名稱}`（不會改動全域設定版本）：`schedule_version`、`through`（已評估到的時間），以及 `overlap_policy` 用的 `last_fire`（最近一次入列的觸發，工作 ID 由它算出）和 `queued`（最多一筆等上一輪結束的觸發）。兩個新欄位沒有值時不寫出，舊資料不需要搬移。`cancel_old` 只能取消還在排隊的上一輪（`WorkQueue::cancel_pending`）；上一輪已在執行時降級為 `queue`，並記入 `dse_schedule_overlap_total{outcome="cancel_downgraded"}`，詳見 runbook 1.5。

主控台操作紀錄另存四張表：`dse_audit`（只新增 trigger，禁止 `UPDATE`／`DELETE`／`TRUNCATE`）、`dse_approval`、`dse_session`、`dse_api_token`。

### 4.2 協調

```sql
-- 全域遞增的 fencing token 序號
CREATE SEQUENCE dse_fence;

-- LeaseStore：以 key 為單位的租約（leader、work:{id}、lease:enum:{表}、table:{表}:maintenance、slot:...）
CREATE TABLE dse_lease (
    key             text PRIMARY KEY,
    owner           text NOT NULL,
    token           bigint NOT NULL,
    expires         timestamptz NOT NULL
);

-- WorkQueue：工作與 split 項目（大塊先發索引）
CREATE TABLE dse_work (
    id              text PRIMARY KEY,
    split           jsonb NOT NULL,
    est_rows        numeric(20,0) NOT NULL,
    done            boolean NOT NULL DEFAULT false,
    failed          boolean NOT NULL DEFAULT false,
    failure_reason  text
);
CREATE INDEX dse_work_pending ON dse_work (est_rows DESC, id) WHERE NOT done AND NOT failed;

-- TriggerDedup：同一個排程的同一個觸發時間只會有一筆
CREATE TABLE dse_fire (
    schedule_id     text NOT NULL,
    fire_at         timestamptz NOT NULL,
    PRIMARY KEY (schedule_id, fire_at)
);

-- ConcurrencyLimiter：寫入閘門（table:{表}:write）、來源／叢集並行上限、meta:write 鎖
CREATE TABLE dse_scope (
    scope           text PRIMARY KEY,
    slots           bigint NOT NULL
);

-- Worker 註冊與心跳
CREATE TABLE dse_worker (
    id              text PRIMARY KEY,
    host            text NOT NULL,
    version         text NOT NULL,
    capabilities    jsonb NOT NULL DEFAULT '[]'::jsonb,
    started_at      timestamptz NOT NULL DEFAULT now(),
    heartbeat_at    timestamptz NOT NULL DEFAULT now(),
    expires_at      timestamptz NOT NULL
);
CREATE INDEX dse_worker_expires ON dse_worker (expires_at);
```

### 4.3 狀態與紀錄

```sql
-- StateStore（PG 實作）：一張表一列，寫入時比對 (token, write_seq) 擋掉舊持有者與遲到寫入
CREATE TABLE dse_checkpoint (
    table_name      text PRIMARY KEY,
    token           numeric(20,0) NOT NULL,
    write_seq       bigint NOT NULL DEFAULT 0,
    state           jsonb NOT NULL
);
-- 引擎目前寫的 state 欄位（TableCheckpointState，新欄位都有預設值，舊 checkpoint 照常載入）：
--   source_name, epoch, hw, holes:[{start, end, first_seen_ms}], last_batch_id, applied_batch_id,
--   coverage_ms, incr_watermark_ms, rewind_apply_barrier（SwitchSource 套用屏障）,
--   switch_hole:{start, end, switched_at_ms, close_after_ms}（Q56：切換留下、待關閉的範圍）,
--   switch_hole_audit:[{table, source_name, epoch, start, end, rows_read, open_spans,
--                       switched_at_ms, closed_at_ms}]（已關閉的切換 hole，保留最近 16 筆）,
--   time_capture, settle_window_secs, hw_ts_micros_min（time capture 模式專用，serial 表省略）

CREATE TABLE dq_result (
    id              bigserial PRIMARY KEY,
    sync_table_id   bigint,
    check_kind      text NOT NULL,                 -- source_vs_raw_count / source_vs_raw_fingerprint / cdc_vs_log / key_reconcile
    ran_at          timestamptz NOT NULL DEFAULT now(),
    status          text NOT NULL,                 -- pass / lag / diff / error / inconclusive
    at_position     text,
    summary         jsonb,
    detail_ref      text
);
```

> 工作佇列與歷史目前直接從 `dse_work` 讀取（尚未獨立建 `job_run` 表）。帳號、角色、稽核、雙人覆核紀錄存於上述 `dse_config` 與 `dse_audit`／`dse_approval`／`dse_session`／`dse_api_token`。

## 5. Oracle 端需要的東西

| 需要 | 為什麼 | 必要嗎 |
|---|---|---|
| CDC 表 `SERIAL_ID` 上的索引 | 範圍讀取、`MAX()`、二分搜尋 | **必要**（已有） |
| 來源表、CDC 表的 SELECT | 讀資料 | 必要 |
| 字典視圖（`DBA_` 或 `ALL_`） | 統計、index、分區資訊 | 必要（至少 `ALL_`） |
| `DBA_EXTENTS` | 切塊方法 `extents` | 選配（目前假設沒有） |
| CDC 表的 DELETE / TRUNCATE PARTITION | Purge | 選配（DBA 會給，建議用 TRUNCATE PARTITION） |

### 4.1.1 每表調校欄位

表設定（`TableConfig`）的 `tuning` 欄位（可為空）存每表的調校：`rewind_window_secs`、`max_rows`、`max_bytes`、`poll_interval_ms`、`poll_max_ms`、`chunk_method`、`chunk_column`、`incr_overlap_secs`、`incr_safety_secs`。缺值＝worker 預設。來源的 `hole_suspect_after` 可由 `hole_suspect_after_secs` 覆寫（預設 1 小時）。範圍與用法見 `docs/runbook.md` 第 8 節。

## TableRequest（自助同步申請紀錄）

自助同步申請儲存在既有 `ConfigStore`（Local / SQLite / PostgreSQL / Doris / S3），鍵前綴為 `TABLE_REQUEST_KEY_PREFIX`（`"table-request:"`），已列入 `dse_core::traits::bumps_config_version` 例外清單，因此新增或更新申請單**不會**遞增全域 `config_version`，也不會觸發 worker 重載設定。

- 索引鍵：`table-request:index` — JSON `{ "next_id": u64, "ids": [u64, ...] }`（樂觀 CAS 更新）。
- 明細鍵：`table-request:item:{id}` — JSON `TableRequest`：
  - `id`: `u64`（遞增編號）
  - `requester`: `String`（申請人主體名稱）
  - `created_at`: `DateTime<Utc>`（RFC 3339）
  - `status`: `"submitted" | "approved" | "rejected" | "withdrawn" | "created"`
  - `source`: `String`（已設定來源名稱）
  - `oracle_owner`: `String`（經 `validate_ident` 驗證之大寫 Oracle Schema 識別字）
  - `oracle_table`: `String`（經 `validate_ident` 驗證之大寫 Oracle 表識別字）
  - `desired_mode`: `"cdc" | "batch_incr" | "full" | "not_sure"`
  - `desired_freshness`: `String`（最多 120 字元）
  - `target_doris_db`: `Option<String>`（選填，合法識別字）
  - `business_reason`: `String`（必填，1..=1000 字元）
  - `contact`: `String`（最多 200 字元）
  - `reviewer`: `Option<String>`（審核人）
  - `review_note`: `Option<String>`（最多 1000 字元）
  - `reviewed_at`: `Option<DateTime<Utc>>`
  - `resulting_table`: `Option<String>`（轉換建立之 `SyncTableConfig.name`）

狀態機允許轉換：`submitted -> withdrawn | rejected | approved | created`、`approved -> created | rejected`。未結案（`submitted | approved`）上限為全系統 500 筆、每人 20 筆。每次狀態變更皆寫入不可變稽核日誌（`request.submit`、`request.withdraw`、`request.reject`、`request.convert`）。

### 4.1.2 刪除修復（`key_reconcile`）

表設定的 `key_reconcile` 欄位（預設不出現＝關閉）：`enabled`、`slices`、`mass_delete_per_mille`、`mass_delete_max`、`report_only`、`repair_missing`（保留欄位，本版只接受 false），只限 `batch_incr` 表，屬 identity-level（變更需雙人覆核）。滾動覆蓋的游標存在 ConfigStore 的 `schedule-progress:key-reconcile:<表>`（不遞增全域設定版本）：`{cycle, slices, boundaries, next_slice, kinds, configured_slices, live_rows}`。修復寫入的 raw 列 `__mode = 'key_repair'`、`__op = 'D'`、`__is_deleted = 1`、`__seq` 為原列加 1、每列一個新的 `__write_id`（與 batch_incr 共用該 worker 的雪花產生器）、`__written_at` 為寫入當下。結果存 `dq_result`（`check_kind = key_reconcile`）。見 `docs/runbook.md` 第 9 節。
