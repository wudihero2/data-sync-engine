//! `LogSink::log_rowids_in_range` on `FakeDoris` (the contract the Doris sink must match).
use dse_engine::testkit::{
    lot_log_batch_with_rowids, lot_log_batch_with_rowids_in_epoch, lot_schema,
    lot_schema_with_meta, renamed_meta,
};
use dse_engine::{FakeDoris, LogSink, MAX_ROWID_RANGE_LIMIT, is_rowid_range_truncated};

const T0: i64 = 1_766_000_000_000_000;

async fn seeded(fake: &FakeDoris, schema: &std::sync::Arc<dse_engine::TableSchema>) {
    let b = lot_log_batch_with_rowids(
        schema,
        1,
        &[
            (1, T0 + 1_000_000, Some("AAA")),
            (2, T0 + 2_000_000, Some("BBB")),
            // B and U of one queue row share a rowid only if they are the same queue row; the
            // same rowid twice must still come back once.
            (3, T0 + 2_000_000, Some("BBB")),
            (4, T0 + 3_000_000, None), // serial-mode row
            (5, T0 + 4_000_000, Some("CCC")),
        ],
    );
    fake.write_log(&b).await.unwrap();
}

#[tokio::test]
async fn range_is_lo_exclusive_hi_inclusive_distinct_sorted_and_skips_null() {
    let fake = FakeDoris::new();
    let schema = lot_schema("lot");
    seeded(&fake, &schema).await;
    let all = fake
        .log_rowids_in_range("lot", 1, T0, T0 + 9_000_000, 10)
        .await
        .unwrap();
    assert_eq!(all, ["AAA", "BBB", "CCC"]);
    // lo is exclusive: a row exactly at lo is out; hi is inclusive.
    let r = fake
        .log_rowids_in_range("lot", 1, T0 + 1_000_000, T0 + 4_000_000, 10)
        .await
        .unwrap();
    assert_eq!(r, ["BBB", "CCC"]);
    let r = fake
        .log_rowids_in_range("lot", 1, T0, T0 + 2_000_000, 10)
        .await
        .unwrap();
    assert_eq!(r, ["AAA", "BBB"]);
    // Empty, inverted and unknown-table ranges are empty, not errors.
    assert!(
        fake.log_rowids_in_range("lot", 1, T0 + 5, T0 + 5, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fake.log_rowids_in_range("lot", 1, T0 + 9, T0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fake.log_rowids_in_range("nope", 1, T0, T0 + 9, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn limit_is_enforced_never_a_silent_cut() {
    let fake = FakeDoris::new();
    let schema = lot_schema("lot");
    seeded(&fake, &schema).await;
    // Exactly `limit` distinct rowids is fine; one more is an error.
    assert_eq!(
        fake.log_rowids_in_range("lot", 1, T0, T0 + 9_000_000, 3)
            .await
            .unwrap()
            .len(),
        3
    );
    let e = fake
        .log_rowids_in_range("lot", 1, T0, T0 + 9_000_000, 2)
        .await
        .unwrap_err();
    assert!(is_rowid_range_truncated(&e), "{e}");
    // Duplicates do not count toward the limit.
    assert_eq!(
        fake.log_rowids_in_range("lot", 1, T0, T0 + 2_000_000, 2)
            .await
            .unwrap()
            .len(),
        2
    );
    // Invalid limits are rejected.
    assert!(
        fake.log_rowids_in_range("lot", 1, T0, T0 + 1, 0)
            .await
            .is_err()
    );
    assert!(
        fake.log_rowids_in_range("lot", 1, T0, T0 + 1, MAX_ROWID_RANGE_LIMIT + 1)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn renamed_meta_columns_and_serial_mode_batches_work() {
    let fake = FakeDoris::new();
    let schema = lot_schema_with_meta("lot", renamed_meta());
    seeded(&fake, &schema).await;
    assert_eq!(
        fake.log_rowids_in_range("lot", 1, T0, T0 + 9_000_000, 10)
            .await
            .unwrap(),
        ["AAA", "BBB", "CCC"]
    );
    // Serial mode (all NULL) yields nothing.
    let serial = lot_schema("lot2");
    let b = lot_log_batch_with_rowids(&serial, 1, &[(1, T0 + 1, None), (2, T0 + 2, None)]);
    fake.write_log(&b).await.unwrap();
    assert!(
        fake.log_rowids_in_range("lot2", 1, T0, T0 + 9, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Review TC-1: only the requested epoch's rows count (the previous source generation's rows
/// stay in the log after a SwitchSource).
#[tokio::test]
async fn only_rows_of_the_requested_epoch_are_listed() {
    let fake = FakeDoris::new();
    let schema = lot_schema("lot");
    seeded(&fake, &schema).await; // epoch 1: AAA, BBB, CCC
    let b = lot_log_batch_with_rowids_in_epoch(
        &schema,
        2,
        2,
        &[
            (6, T0 + 1_000_000, Some("AAA")),
            (7, T0 + 2_000_000, Some("DDD")),
        ],
    );
    fake.write_log(&b).await.unwrap();
    let one = fake
        .log_rowids_in_range("lot", 1, T0, T0 + 9_000_000, 10)
        .await
        .unwrap();
    assert_eq!(one, ["AAA", "BBB", "CCC"]);
    let two = fake
        .log_rowids_in_range("lot", 2, T0, T0 + 9_000_000, 10)
        .await
        .unwrap();
    assert_eq!(two, ["AAA", "DDD"]);
    assert!(
        fake.log_rowids_in_range("lot", 3, T0, T0 + 9_000_000, 10)
            .await
            .unwrap()
            .is_empty()
    );
}
