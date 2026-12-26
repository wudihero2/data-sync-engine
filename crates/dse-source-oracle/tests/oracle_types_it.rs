//! Container IT for every Oracle type the mapping covers: extremes, NULLs,
//! CHAR padding, empty string = NULL, NUMBER overrides, timezone conversion
//! (including a DST overlap and a DST gap) and CDC role fields renamed with
//! non-default engine metadata names.
//!
//! Same environment as `oracle_it.rs` (`--features it`, run through
//! `crates/dse-source-oracle/it/run-it.sh` or `dev/it/run-oracle-it.sh`).

#![cfg(feature = "it")]

use arrow::array::{
    Array, BinaryArray, Decimal128Array, Float32Array, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use dse_core::meta_columns::{MetaColumn, MetaColumnNames};
use dse_core::traits::SecretProvider;
use dse_core::{Error, Result, Split, SplitPayload};
use dse_source_oracle::{
    CdcColumnNames, FIELD_META_CDC_ROLE, NumberMapping, OracleClient, OracleConfig,
    OracleConnector, SourceSchemaOptions, rename_cdc_fields,
};
use std::collections::HashMap;
use std::sync::Arc;

struct StaticSecrets(HashMap<String, String>);

#[async_trait]
impl SecretProvider for StaticSecrets {
    async fn resolve(&self, reference: &str) -> Result<String> {
        self.0.get(reference).cloned().ok_or(Error::NotFound)
    }
}

struct Env {
    dsn: String,
    reader: String,
    reader_pw: String,
    owner: String,
    owner_pw: String,
}

fn env() -> Option<Env> {
    let required = std::env::var("DSE_IT_REQUIRED").ok().as_deref() == Some("1");
    let get = |n: &str| match std::env::var(n).ok().filter(|v| !v.is_empty()) {
        Some(v) => Some(v),
        None if required => panic!("DSE_IT_REQUIRED=1 but {n} is missing"),
        None => None,
    };
    Some(Env {
        dsn: get("DSE_ORACLE_DSN")?,
        reader: get("DSE_ORACLE_USER")?,
        reader_pw: get("DSE_ORACLE_PASSWORD")?,
        owner: get("DSE_ORACLE_OWNER")?,
        owner_pw: get("DSE_ORACLE_OWNER_PASSWORD")?,
    })
}

fn client(e: &Env, tz: &str) -> OracleClient {
    let mut cfg = OracleConfig::new("IT_TYPES", &e.dsn, &e.reader, "pw", tz);
    cfg.batch_size = 2;
    let connector = OracleConnector::new(
        cfg,
        Arc::new(StaticSecrets(HashMap::from([(
            "pw".to_string(),
            e.reader_pw.clone(),
        )]))),
    )
    .unwrap();
    OracleClient::new(connector)
}

const TABLE: &str = "DSE_IT_TYPES";

const DDL: &str = "CREATE TABLE DSE_IT_TYPES (
    ID            NUMBER(10) NOT NULL,
    N_INT9        NUMBER(9),
    N_INT18       NUMBER(18),
    N_DEC38       NUMBER(38),
    N_DEC_S       NUMBER(18,4),
    N_SMALLSCALE  NUMBER(5,5),
    N_NEGSCALE    NUMBER(5,-2),
    N_PLAIN       NUMBER,
    N_OVR         NUMBER,
    F_FLOAT       FLOAT,
    F_BF          BINARY_FLOAT,
    F_BD          BINARY_DOUBLE,
    S_VC          VARCHAR2(20),
    S_NVC         NVARCHAR2(10),
    S_CHAR        CHAR(5),
    S_NCHAR       NCHAR(3),
    D_DATE        DATE,
    T_TS          TIMESTAMP(6),
    T_TS9         TIMESTAMP(9),
    T_TSTZ        TIMESTAMP(6) WITH TIME ZONE,
    T_TSLTZ       TIMESTAMP(6) WITH LOCAL TIME ZONE,
    R_RAW         RAW(16),
    CONSTRAINT PK_DSE_IT_TYPES PRIMARY KEY (ID)
)";

const ROWS: [&str; 5] = [
    // 1: maxima
    "INSERT INTO DSE_IT_TYPES VALUES (1, 999999999, 999999999999999999,
        99999999999999999999999999999999999999, 99999999999999.9999, 0.99999, 9999900,
        1234567890123456789012345678.0123456789, 0.123456789012345,
        1.5E125, 3.4E38F, BINARY_DOUBLE_INFINITY,
        'abcdefghijklmnopqrst', UNISTR('\\4E2D\\6587\\5B57\\4E2D\\6587\\5B57\\4E2D\\6587\\5B57\\4E2D'), 'abcde', UNISTR('\\00E9\\00E9\\20AC'),
        TO_DATE('9999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS'),
        TIMESTAMP '9999-12-31 23:59:59.999999',
        TIMESTAMP '2026-06-15 12:00:00.123456789',
        TIMESTAMP '2026-06-15 12:00:00.5 +05:30',
        TIMESTAMP '2026-06-15 12:00:00 UTC',
        HEXTORAW('00FF10'))",
    // 2: minima
    "INSERT INTO DSE_IT_TYPES VALUES (2, -999999999, -999999999999999999,
        -99999999999999999999999999999999999999, -99999999999999.9999, -0.00001, -100,
        -0.0000000001, -1,
        -1.5E-125, -3.4E38F, BINARY_DOUBLE_NAN,
        'x', N'y', 'z', N'w',
        TO_DATE('0001-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS'),
        TIMESTAMP '1900-01-01 00:00:00',
        TIMESTAMP '1970-01-01 00:00:00',
        TIMESTAMP '2026-06-15 00:00:00 -12:00',
        TIMESTAMP '1970-01-01 00:00:00 UTC',
        HEXTORAW('FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'))",
    // 3: NULLs everywhere; '' is NULL in Oracle
    "INSERT INTO DSE_IT_TYPES (ID, S_VC, S_NVC, S_CHAR, R_RAW) VALUES (3, '', N'', '', HEXTORAW(''))",
    // 4: padding, spaces, zero, DST overlap (America/Los_Angeles 2026-11-01 01:30 happens twice)
    "INSERT INTO DSE_IT_TYPES (ID, N_INT18, N_PLAIN, S_VC, S_CHAR, S_NCHAR, D_DATE, T_TS) VALUES
        (4, 0, 0, ' x ', 'ab', UNISTR('\\00E9'),
         TO_DATE('2026-11-01 01:30:00', 'YYYY-MM-DD HH24:MI:SS'),
         TIMESTAMP '2026-03-08 03:00:00')",
    // 5: DST gap (2026-03-08 02:30 never happens in Los Angeles)
    "INSERT INTO DSE_IT_TYPES (ID, D_DATE) VALUES
        (5, TO_DATE('2026-03-08 02:30:00', 'YYYY-MM-DD HH24:MI:SS'))",
];

fn setup(e: &Env) -> oracle::Connection {
    let conn = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    let _ = conn.execute(&format!("DROP TABLE {TABLE} PURGE"), &[]);
    conn.execute(DDL, &[]).unwrap();
    for sql in ROWS {
        conn.execute(sql, &[]).unwrap();
    }
    conn.commit().unwrap();
    conn.execute(&format!("GRANT SELECT ON {TABLE} TO {}", e.reader), &[])
        .unwrap();
    conn
}

fn split(payload: SplitPayload) -> Split {
    Split {
        id: 1,
        job_id: 1,
        table: TABLE.into(),
        partition: None,
        payload,
        estimated_rows: None,
    }
}

fn ids_below(n: i64) -> Split {
    split(SplitPayload::Index {
        column: "ID".into(),
        lower: None,
        upper: Some(serde_json::json!(n)),
    })
}

fn col<'a, T: 'static>(b: &'a RecordBatch, name: &str) -> &'a T {
    b.column_by_name(name)
        .unwrap_or_else(|| panic!("missing {name}"))
        .as_any()
        .downcast_ref::<T>()
        .unwrap_or_else(|| {
            panic!(
                "{name} has type {:?}",
                b.column_by_name(name).unwrap().data_type()
            )
        })
}

fn micros(s: &str) -> i64 {
    s.parse::<DateTime<Utc>>().unwrap().timestamp_micros()
}

/// UTC micros for dates `DateTime::parse` cannot read (year 10000).
fn utc_micros(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32, us: u32) -> i64 {
    NaiveDate::from_ymd_opt(y, mo, d)
        .unwrap()
        .and_hms_micro_opt(h, mi, s, us)
        .unwrap()
        .and_utc()
        .timestamp_micros()
}

#[tokio::test]
async fn every_mapped_type_round_trips() {
    let Some(e) = env() else { return };
    let owner_conn = setup(&e);
    let c = client(&e, "America/Los_Angeles");

    let mut opts = SourceSchemaOptions::default();
    opts.number_overrides
        .insert("N_OVR".into(), NumberMapping::Float64);
    let schema = c.source_schema(&e.owner, TABLE, None, &opts).await.unwrap();

    let types: HashMap<&str, DataType> = schema
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.arrow_type.clone()))
        .collect();
    assert_eq!(types["N_INT9"], DataType::Int64);
    assert_eq!(types["N_INT18"], DataType::Int64);
    assert_eq!(types["N_DEC38"], DataType::Decimal128(38, 0));
    assert_eq!(types["N_DEC_S"], DataType::Decimal128(18, 4));
    assert_eq!(types["N_SMALLSCALE"], DataType::Decimal128(5, 5));
    assert_eq!(types["N_NEGSCALE"], DataType::Decimal128(7, 0));
    assert_eq!(types["N_PLAIN"], DataType::Decimal128(38, 10));
    assert_eq!(types["N_OVR"], DataType::Float64);
    assert_eq!(types["F_BF"], DataType::Float32);
    assert_eq!(types["R_RAW"], DataType::Binary);
    assert_eq!(schema.unique_key, vec!["ID"]);
    assert!(!schema.column("ID").unwrap().nullable);

    let (batches, warnings) = c.read_snapshot_split(&schema, &ids_below(5)).await.unwrap();
    assert_eq!(batches.len(), 2, "batch_size = 2");
    let b = arrow::compute::concat_batches(&schema.arrow_schema(), &batches).unwrap();
    let b = arrow::compute::sort_to_indices(b.column(0), None, None)
        .map(|idx| arrow::compute::take_record_batch(&b, &idx).unwrap())
        .unwrap();
    assert_eq!(b.num_rows(), 4);
    assert_eq!(b.schema(), schema.arrow_schema());

    // Integers
    let i9 = col::<Int64Array>(&b, "N_INT9");
    assert_eq!((i9.value(0), i9.value(1)), (999_999_999, -999_999_999));
    let i18 = col::<Int64Array>(&b, "N_INT18");
    assert_eq!(i18.value(0), 999_999_999_999_999_999);
    assert_eq!(i18.value(1), -999_999_999_999_999_999);
    assert!(i18.is_null(2));
    assert_eq!(i18.value(3), 0);

    // Decimals
    let max38 = 10_i128.pow(38) - 1;
    let d38 = col::<Decimal128Array>(&b, "N_DEC38");
    assert_eq!((d38.value(0), d38.value(1)), (max38, -max38));
    assert!(d38.is_null(2));
    let ds = col::<Decimal128Array>(&b, "N_DEC_S");
    assert_eq!(ds.value(0), 999_999_999_999_999_999);
    assert_eq!(ds.value(1), -999_999_999_999_999_999);
    let small = col::<Decimal128Array>(&b, "N_SMALLSCALE");
    assert_eq!((small.value(0), small.value(1)), (99_999, -1));
    let neg = col::<Decimal128Array>(&b, "N_NEGSCALE");
    assert_eq!((neg.value(0), neg.value(1)), (9_999_900, -100));
    let plain = col::<Decimal128Array>(&b, "N_PLAIN");
    assert_eq!(
        plain.value(0),
        12_345_678_901_234_567_890_123_456_780_123_456_789
    );
    assert_eq!(plain.value(1), -1);
    assert!(plain.is_null(2));
    assert_eq!(plain.value(3), 0);
    let ovr = col::<Float64Array>(&b, "N_OVR");
    assert!((ovr.value(0) - 0.123456789012345).abs() < 1e-15);
    assert_eq!(ovr.value(1), -1.0);

    // Floats
    let ff = col::<Float64Array>(&b, "F_FLOAT");
    assert!((ff.value(0) / 1.5e125 - 1.0).abs() < 1e-12);
    assert!((ff.value(1) / -1.5e-125 - 1.0).abs() < 1e-12);
    let bf = col::<Float32Array>(&b, "F_BF");
    assert_eq!((bf.value(0), bf.value(1)), (3.4e38_f32, -3.4e38_f32));
    let bd = col::<Float64Array>(&b, "F_BD");
    assert!(bd.value(0).is_infinite() && bd.value(0) > 0.0);
    assert!(bd.value(1).is_nan());
    assert!(bd.is_null(2));

    // Strings: CHAR padding kept, empty string is NULL, spaces kept
    let vc = col::<StringArray>(&b, "S_VC");
    assert_eq!(vc.value(0), "abcdefghijklmnopqrst");
    assert!(vc.is_null(2), "'' must read as NULL");
    assert_eq!(vc.value(3), " x ");
    let nvc = col::<StringArray>(&b, "S_NVC");
    assert_eq!(nvc.value(0), "中文字中文字中文字中");
    assert!(nvc.is_null(2));
    let ch = col::<StringArray>(&b, "S_CHAR");
    assert_eq!(ch.value(0), "abcde");
    assert_eq!(ch.value(1), "z    ");
    assert!(ch.is_null(2));
    assert_eq!(ch.value(3), "ab   ");
    let nch = col::<StringArray>(&b, "S_NCHAR");
    assert_eq!(nch.value(0), "éé€");
    assert_eq!(nch.value(3), "é  ");

    // Dates and timestamps: wall clock in America/Los_Angeles -> UTC
    let la = chrono_tz::America::Los_Angeles;
    let date = col::<TimestampMicrosecondArray>(&b, "D_DATE");
    assert_eq!(date.value(0), utc_micros(10_000, 1, 1, 7, 59, 59, 0));
    let year1 = la
        .from_local_datetime(
            &NaiveDate::from_ymd_opt(1, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
        )
        .single()
        .unwrap();
    assert_eq!(date.value(1), year1.timestamp_micros());
    assert!(date.is_null(2));
    // Ambiguous 01:30 -> earlier instant (PDT) and a warning
    assert_eq!(date.value(3), micros("2026-11-01T08:30:00Z"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        warnings[0].later_utc.to_rfc3339(),
        "2026-11-01T09:30:00+00:00"
    );

    let ts = col::<TimestampMicrosecondArray>(&b, "T_TS");
    assert_eq!(ts.value(0), utc_micros(10_000, 1, 1, 7, 59, 59, 999_999));
    assert_eq!(ts.value(1), micros("1900-01-01T08:00:00Z"));
    assert_eq!(ts.value(3), micros("2026-03-08T10:00:00Z"));
    let ts9 = col::<TimestampMicrosecondArray>(&b, "T_TS9");
    assert_eq!(
        ts9.value(0),
        micros("2026-06-15T19:00:00.123456Z"),
        "ns truncated to us"
    );
    assert_eq!(ts9.value(1), micros("1970-01-01T08:00:00Z"));
    let tstz = col::<TimestampMicrosecondArray>(&b, "T_TSTZ");
    assert_eq!(tstz.value(0), micros("2026-06-15T06:30:00.5Z"));
    assert_eq!(tstz.value(1), micros("2026-06-15T12:00:00Z"));
    let ltz = col::<TimestampMicrosecondArray>(&b, "T_TSLTZ");
    assert_eq!(ltz.value(0), micros("2026-06-15T12:00:00Z"));
    assert_eq!(ltz.value(1), 0);
    assert!(ltz.is_null(2));

    let raw = col::<BinaryArray>(&b, "R_RAW");
    assert_eq!(raw.value(0), &[0x00, 0xFF, 0x10]);
    assert_eq!(raw.value(1), &[0xFF; 16]);
    assert!(raw.is_null(2));

    // The DST-gap row is refused instead of guessed.
    let gap = c
        .read_snapshot_split(
            &schema,
            &split(SplitPayload::RowId {
                lower: None,
                upper: None,
            }),
        )
        .await
        .unwrap_err();
    assert!(gap.to_string().contains("DST gap"), "{gap}");

    // Without the override, N_OVR (15 fractional digits) does not fit DECIMAL(38,10):
    // the read fails and names the fix instead of rounding.
    let strict = c
        .source_schema(&e.owner, TABLE, None, &SourceSchemaOptions::default())
        .await
        .unwrap();
    let err = c
        .read_snapshot_split(&strict, &ids_below(2))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("N_OVR"), "{err}");
    assert!(err.to_string().contains("override"), "{err}");

    owner_conn
        .execute(&format!("DROP TABLE {TABLE} PURGE"), &[])
        .unwrap();
}

#[tokio::test]
async fn cdc_batches_carry_typed_role_fields_and_rename_to_custom_meta_names() {
    let Some(e) = env() else { return };
    let owner = oracle::Connection::connect(&e.owner, &e.owner_pw, &e.dsn).unwrap();
    let hw: i64 = owner
        .query_row_as::<Option<i64>>("SELECT MAX(SERIAL_ID) FROM WORK_ORDER_CDC", &[])
        .unwrap()
        .unwrap_or(0);
    owner
        .execute(
            "INSERT INTO WORK_ORDER (ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT) \
             VALUES (777001, 'CDC-ROLE', 'PRD-R', 5, 'RUN', SYSTIMESTAMP, NULL)",
            &[],
        )
        .unwrap();
    owner
        .execute(
            "UPDATE WORK_ORDER SET PLAN_QTY = 6 WHERE ORDER_ID = 777001",
            &[],
        )
        .unwrap();
    owner.commit().unwrap();

    let c = client(&e, "Asia/Taipei");
    let schema = c
        .source_schema(
            &e.owner,
            "WORK_ORDER",
            Some(("WORK_ORDER_CDC", CdcColumnNames::default())),
            &SourceSchemaOptions::default(),
        )
        .await
        .unwrap();
    let batches = c.read_cdc_after_hw(&schema, hw as u64, 100).await.unwrap();
    let all: Vec<RecordBatch> = batches.iter().map(|b| b.batch.clone()).collect();
    let cdc_schema = schema.cdc_arrow_schema().unwrap();
    let b = arrow::compute::concat_batches(&cdc_schema, &all).unwrap();
    assert_eq!(b.num_rows(), 3, "I, B, U");
    assert_eq!(b.schema(), cdc_schema);

    let serial_idx = schema.cdc_field_index(MetaColumn::SerialId).unwrap();
    let op_idx = schema.cdc_field_index(MetaColumn::Op).unwrap();
    let at_idx = schema.cdc_field_index(MetaColumn::CdcCreatedAt).unwrap();
    let serial = b
        .column(serial_idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let op = b
        .column(op_idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let at = b
        .column(at_idx)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let ops: Vec<&str> = (0..3).map(|i| op.value(i)).collect();
    assert_eq!(ops, vec!["I", "B", "U"]);
    assert!(serial.value(0) < serial.value(1));
    assert_eq!(serial.value(1), serial.value(2));
    assert!(at.null_count() == 0);
    // CDC_CREATED_AT is a wall clock (TIMESTAMP) read in the source zone Asia/Taipei.
    let wall: chrono::NaiveDateTime = owner
        .query_row_as(
            "SELECT CDC_CREATED_AT FROM WORK_ORDER_CDC WHERE SERIAL_ID = :1 AND OP_TYPE = 'I'",
            &[&serial.value(0)],
        )
        .unwrap();
    let expected = chrono_tz::Asia::Taipei
        .from_local_datetime(&wall)
        .single()
        .unwrap()
        .timestamp_micros();
    assert_eq!(at.value(0), expected);
    // UPDATED_AT NULL stays NULL in the CDC batch
    assert!(b.column_by_name("UPDATED_AT").unwrap().is_null(0));

    // The engine renames the role fields with its own (here non-default) names.
    let names = MetaColumnNames::with_overrides([
        (MetaColumn::SerialId, "dse_chg_serial"),
        (MetaColumn::Op, "dse_chg_op"),
        (MetaColumn::CdcCreatedAt, "dse_chg_at"),
    ])
    .unwrap();
    schema.validate_meta_names(&names).unwrap();
    let renamed = rename_cdc_fields(&b, &names).unwrap();
    let rs = renamed.schema();
    assert_eq!(rs.field(serial_idx).name(), "dse_chg_serial");
    assert_eq!(rs.field(op_idx).name(), "dse_chg_op");
    assert_eq!(rs.field(at_idx).name(), "dse_chg_at");
    assert_eq!(
        rs.field(op_idx)
            .metadata()
            .get(FIELD_META_CDC_ROLE)
            .map(String::as_str),
        Some(MetaColumn::Op.key())
    );
    assert!(
        rs.fields()
            .iter()
            .all(|f| !f.name().starts_with("SERIAL_ID"))
    );

    owner
        .execute("DELETE FROM WORK_ORDER WHERE ORDER_ID = 777001", &[])
        .unwrap();
    owner.commit().unwrap();
}
