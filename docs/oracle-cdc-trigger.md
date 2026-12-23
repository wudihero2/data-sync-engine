# Oracle CDC Queue Table 與 Trigger 建置指南（免 Sequence）

> 對象：Oracle DBA。本指南說明如何為 Data Sync Engine（DSE）的 `time` 模式建立免 sequence 的 CDC queue table 與 trigger。設計細節見 [cdc-time-capture.md](cdc-time-capture.md)，實測數據見 [cdc-time-capture-spike-2026-12-22.md](bench/cdc-time-capture-spike-2026-12-22.md)，以下 SQL 範本均已於本機 Oracle 26ai 編譯並實測驗證，獨立範本檔位於 [dev/spikes/cdc-time-capture/templates/](../dev/spikes/cdc-time-capture/templates/)。

---

## 1. 設計原則

- **不使用 Sequence：** Oracle RAC 上 `ORDER` sequence 需要跨節點協調（`enq: SV`），會拖慢來源交易。新模式以 `CDC_CREATED_AT` 搭配列本身的 `ROWID` 追蹤變更，不再需要 sequence 或 `SERIAL_ID`。
- **只有 PK/UK 可能被 `UPDATE` 修改的表才記 `B` 列：**
  - **PK/UK 不可變的表（預設）**：用 **範本 A（僅記 `U`）**。實測可減少約 35%～42% 的 `UPDATE` CPU 與約 40% 的 `UPDATE` redo，queue table 空間也減半。
  - **PK/UK 可能變更的表**：用 **範本 B（條件式 `B` + `U`）**。只在 PK/UK 欄位**實際發生變更**時才先寫一筆 `:OLD`（`B`），其餘一般欄位更新只寫 `:NEW`（`U`），可大幅減少一般更新的 redo，DSE 本身會正確處理不帶 `B` 的 `U`。當 PK/UK 真的變更時，`B` 與 `U` 由同一次 trigger 呼叫、同一筆交易寫入，共用同一個區域變數 `v_ts TIMESTAMP(6) := SYSTIMESTAMP`，確保落在同一個時間桶並依固定子順序（`B` 在 `U` 之前）套用。

---

## 2. Queue Table DDL 範本

必要條件：
- `CDC_CREATED_AT TIMESTAMP(6) NOT NULL` 與 `OP_TYPE CHAR(1) NOT NULL`（允許值 `'I'`、`'B'`、`'U'`、`'D'`）加上業務欄位。
- **必須在 `CDC_CREATED_AT` 建立索引**（DSE 的快速路徑讀取、每分鐘結算掃描與 `MAX` 變更偵測都依賴此索引走 `INDEX RANGE SCAN` / `INDEX FULL SCAN (MIN/MAX)`）。
- **建議按天做 `INTERVAL` Range Partitioning** 搭配 `LOCAL` 索引，清除舊資料可直接 `DROP PARTITION`，不產生大量 redo 也不鎖表。
- **選用 `CDC_SCN NUMBER(19)`：** 若為 Oracle RAC（擔心跨節點時鐘偏差）或來源位於實施夏令時間（DST）的時區且使用純 `TIMESTAMP(6)`，必須加上此欄位以確保同 key 更新的順序嚴格遞增（單機實測 CPU 幾乎無額外成本，每列僅多約 13 bytes redo）。
- **型別建議（與夏令時間 DST 規則）：**
  - **無夏令時間的時區（如 `Asia/Taipei`、`Asia/Tokyo`、`UTC`）**：建議使用純 `TIMESTAMP(6)`（執行計畫最單純、結算掃描最快）。
  - **實施夏令時間的時區（如 `America/Los_Angeles`、`America/New_York`、`Europe/London`）**：**請務必使用 `TIMESTAMP(6) WITH TIME ZONE`，或在純 `TIMESTAMP(6)` 之外加上 `CDC_SCN`**。純 `TIMESTAMP(6)` 不含時區偏移，秋天撥回（fall-back）時同一個 key 跨 `01:59 PDT → 01:00 PST` 的連續更新會使時間戳倒退 1 小時；DSE 預設會於設定檢查與 preflight 拒絕「DST 時區 + 純 `TIMESTAMP`/`DATE` + 無 `CDC_SCN`」的組合（除非維運明確設定 `accept_dst_fallback_risk = true`，該旗標會寫入稽核紀錄並以告警指標 `dse_table_dst_fallback_risk_accepted` 暴露）。使用 `TIMESTAMP(6) WITH TIME ZONE` 時，DSE 查詢會以 `SYS_EXTRACT_UTC(CDC_CREATED_AT)` 包裝以維持只讀索引。

以下為實測通過的 DDL（[01_queue_table.sql](../dev/spikes/cdc-time-capture/templates/01_queue_table.sql)）：

```sql
CREATE TABLE WORK_ORDER_CDC (
    CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
    OP_TYPE        CHAR(1)      NOT NULL,
    -- CDC_SCN     NUMBER(19)   NOT NULL,
    ORDER_ID       NUMBER(19)   NOT NULL,
    LOT_ID         VARCHAR2(64),
    STATUS         VARCHAR2(32),
    QTY            NUMBER(12, 2),
    UPDATED_AT     TIMESTAMP(6),
    CONSTRAINT CK_WORK_ORDER_CDC_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))
)
PARTITION BY RANGE (CDC_CREATED_AT)
INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (
    PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')
);

CREATE INDEX IDX_WORK_ORDER_CDC_TS
    ON WORK_ORDER_CDC (CDC_CREATED_AT) LOCAL;
```

---

## 3. Trigger 範本

### 範本 A：僅記 `U`（PK/UK 不會被 `UPDATE` 修改，建議預設）

對應範本：[02_trigger_u_only.sql](../dev/spikes/cdc-time-capture/templates/02_trigger_u_only.sql)

```sql
CREATE OR REPLACE TRIGGER TRG_WORK_ORDER_CDC
AFTER INSERT OR UPDATE OR DELETE ON WORK_ORDER
FOR EACH ROW
DECLARE
    v_ts TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    IF INSERTING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'I',
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF UPDATING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'U',
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF DELETING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'D',
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
        );
    END IF;
END;
/
```

### 範本 B：條件式 `B` + `U`（`UPDATE` 可能修改 PK/UK 欄位）

只在 PK/UK 欄位真的變更時才寫 `B`，一般更新只寫 `U`（降低 redo；DSE 支援不帶 `B` 的 `U`）。若 UK 欄位允許 `NULL`，不可只寫 `<>`（`NULL <> 值` 會評估為 `UNKNOWN`），請用空值安全比較（注意：`DECODE` 僅能在 SQL 語句內使用，直接寫在 PL/SQL `IF` 會報 `PLS-00204`，因此 PL/SQL 內請用下方 `IS NULL` 寫法；若改在 SQL 子句內才可用 `DECODE(:OLD.c, :NEW.c, 0, 1) = 1`）：

```sql
IF :OLD.c <> :NEW.c
   OR (:OLD.c IS NULL AND :NEW.c IS NOT NULL)
   OR (:OLD.c IS NOT NULL AND :NEW.c IS NULL) THEN
```

對應範本：[03_trigger_bu.sql](../dev/spikes/cdc-time-capture/templates/03_trigger_bu.sql)

```sql
CREATE OR REPLACE TRIGGER TRG_WORK_ORDER_CDC
AFTER INSERT OR UPDATE OR DELETE ON WORK_ORDER
FOR EACH ROW
DECLARE
    v_ts TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    IF INSERTING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'I',
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF UPDATING THEN
        IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN
            INSERT INTO WORK_ORDER_CDC (
                CDC_CREATED_AT, OP_TYPE,
                ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
            ) VALUES (
                v_ts, 'B',
                :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
            );
        END IF;
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'U',
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF DELETING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'D',
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
        );
    END IF;
END;
/
```

### 選用：`CDC_SCN` 變體（RAC 跨節點時鐘偏差防護）

`PUBLIC` 預設沒有 `DBMS_FLASHBACK` 權限；因 trigger 為 definer rights，**必須直接授權給 trigger 擁有者**（透過 role 授權無效）：

```sql
GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <schema_owner>;
```

接著於 queue table 啟用 `CDC_SCN NUMBER(19) NOT NULL`，並使用以下 trigger（[04_trigger_bu_scn.sql](../dev/spikes/cdc-time-capture/templates/04_trigger_bu_scn.sql)；若為僅記 `U` 的表，刪除 `ELSIF UPDATING` 中的 `'B'` 分支即可）：

```sql
CREATE OR REPLACE TRIGGER TRG_WORK_ORDER_CDC
AFTER INSERT OR UPDATE OR DELETE ON WORK_ORDER
FOR EACH ROW
DECLARE
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
    v_scn NUMBER(19)   := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER;
BEGIN
    IF INSERTING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE, CDC_SCN,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'I', v_scn,
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF UPDATING THEN
        IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN
            INSERT INTO WORK_ORDER_CDC (
                CDC_CREATED_AT, OP_TYPE, CDC_SCN,
                ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
            ) VALUES (
                v_ts, 'B', v_scn,
                :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
            );
        END IF;
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE, CDC_SCN,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'U', v_scn,
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF DELETING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE, CDC_SCN,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'D', v_scn,
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
        );
    END IF;
END;
/
```

---

## 4. 維運契約（不可違反）

DSE 以 `settle_window`（**預設 2 小時**）內的時間桶筆數與 `(ROWID, CDC_CREATED_AT)` 補抓晚 commit 的資料。在結算窗口內：

1. **禁止對 queue table 執行 `DELETE` 或 `UPDATE`：** 刪減會讓 Oracle 筆數小於 DSE 帳本，觸發告警並暫停結算；且已刪除列的 `ROWID` 會立刻被新資料重用。
2. **禁止執行 `ALTER TABLE ... MOVE` 或 `SHRINK SPACE`：** 兩者皆會改變既有列的 `ROWID`。若必須重整表空間，須先協調 DSE 團隊對該表重新對帳（re-baseline）。
3. **清除（Purge）規則：** 僅允許清除「嚴格早於 `settle_window`（且已超過 DSE 安全水位）」的舊資料，由 DSE 自動 purge 或由 DBA 執行 `ALTER TABLE ... DROP PARTITION` 刪除舊日期分區。
4. **長交易回報：** 若來源系統有單筆交易執行超過 2 小時（例如批次結帳），必須回報給 DSE 維運人員調大該來源的 `settle_window`，否則晚於窗口才 commit 的資料不會被結算掃描補到（需靠每日 Reconcile/DataInit 修正）。

---

## 5. DSE 所需權限

```sql
-- 必要：DSE 讀取帳號僅需 SELECT（不需要 DBMS_FLASHBACK 權限）
GRANT SELECT ON <owner>.<business_table> TO <dse_reader>;
GRANT SELECT ON <owner>.<queue_table>    TO <dse_reader>;

-- 選用：僅當交由 DSE 執行 queue table 清除時才需要（二擇一）
-- 方式 1：DSE 以 DELETE 清除舊列
-- GRANT DELETE ON <owner>.<queue_table> TO <dse_reader>;
-- 方式 2：DSE 或排程以 DROP PARTITION 清除舊分區（需表擁有者或 ALTER 權限）
-- GRANT ALTER  ON <owner>.<queue_table> TO <dse_reader>;
```

---

## 6. DBA 交付檢核清單

- [ ] 已確認該表 `UPDATE` 是否會改動 PK/UK，並選擇對應 trigger 範本（不動 PK → 範本 A 僅記 `U`；會動 PK → 範本 B `B`+`U`）。
- [ ] Queue table 已建立 `CDC_CREATED_AT`（無 DST 時區建議 `TIMESTAMP(6) NOT NULL`；**實施 DST 的時區請用 `TIMESTAMP(6) WITH TIME ZONE NOT NULL` 或於純 `TIMESTAMP(6)` 額外加上 `CDC_SCN`**）、`OP_TYPE CHAR(1) NOT NULL` 與全部業務欄位。
- [ ] 已在 `CDC_CREATED_AT` 建立索引（建議日分區 + `LOCAL` 索引）。
- [ ] 若啟用 `CDC_SCN`，已執行**直接授權** `GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <schema_owner>`。
- [ ] Trigger 已編譯通過（`USER_ERRORS` 無錯誤），且已測試 `INSERT` / `UPDATE`（若使用範本 B，須分別驗證「未改 PK/UK 只寫 `U`」與「改 PK/UK 寫 `B`+`U` 且共用 `CDC_CREATED_AT`」，nullable UK 已用空值安全比較）/ `DELETE` 確認 queue table 寫入正確。
- [ ] 已授予 `<dse_reader>` 對業務表與 queue table 的 `SELECT` 權限（若由 DSE 負責 purge，亦已授予對應清除權限）。
- [ ] 已確認無既有排程會在 `settle_window`（預設 2 小時）內對 queue table 做 `DELETE` / `UPDATE` / `MOVE` / `SHRINK`。
- [ ] 若來源存在超過 2 小時的長交易，已將最長交易時間通知 DSE 團隊調整 `settle_window`。
