use dse_core::{
    conformance,
    traits::{Checkpoint, StateStore},
};
use dse_state_s3::S3StateStore;
use opendal::{Operator, services};
use serde_json::json;
fn memory() -> S3StateStore {
    S3StateStore::new(Operator::new(services::Memory::default()).unwrap())
}
#[tokio::test]
async fn concurrent_holders_and_collectors() {
    let op = Operator::new(services::Memory::default()).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for token in 1..=20 {
        let store = S3StateStore::new(op.clone()).with_retention(3).unwrap();
        tasks.spawn(async move {
            for sequence in 0..5 {
                store
                    .save_batch(&[Checkpoint {
                        table: "race".into(),
                        token,
                        state: json!(sequence),
                    }])
                    .await
                    .unwrap();
                store.gc("race").await.unwrap();
            }
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let store = S3StateStore::new(op.clone()).with_retention(3).unwrap();
    store.gc("race").await.unwrap();
    let winner = store.load("race").await.unwrap().unwrap();
    assert_eq!(winner.token, 20);
    assert_eq!(winner.state, json!(4));
    assert_eq!(op.list("checkpoints/race/").await.unwrap().len(), 3);
}
/// Saves alone keep the object count bounded: no caller schedules `gc`, so without pruning on
/// save every checkpoint stays forever and each save lists an ever longer prefix (chaos_it on
/// SeaweedFS ran its 256 MiB container out of memory).
#[tokio::test]
async fn saves_alone_keep_the_object_count_bounded() {
    let op = Operator::new(services::Memory::default()).unwrap();
    let store = S3StateStore::new(op.clone()).with_retention(3).unwrap();
    for (token, sequence) in (1..=4).flat_map(|t| (0..25).map(move |s| (t, s))) {
        store
            .save_batch(&[Checkpoint {
                table: "busy".into(),
                token,
                state: json!(sequence),
            }])
            .await
            .unwrap();
        // A lone writer keeps exactly `keep`, so two writers saving concurrently from the same
        // listing (old and new owner around a takeover; chaos_it s3 seed 4242 left 12 with
        // keep 10) stay within `keep + 1`.
        let n = op.list("checkpoints/busy/").await.unwrap().len();
        assert!(n <= 3, "{n} objects after token {token} save {sequence}");
    }
    let last = store.load("busy").await.unwrap().unwrap();
    assert_eq!((last.token, last.state), (4, json!(24)));
}

#[tokio::test]
async fn memory_conformance() {
    conformance::state_store(memory).await;
}
#[tokio::test]
async fn fs_conformance() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!(".test-fs-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let op = Operator::new(services::Fs::default().root(root.to_str().unwrap())).unwrap();
    conformance::state_store(|| S3StateStore::new(op.clone())).await;
    std::fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn partial_results_and_restart() {
    let op = Operator::new(services::Memory::default()).unwrap();
    let a = S3StateStore::new(op.clone());
    let good = Checkpoint {
        table: "a".into(),
        token: 1,
        state: json!(1),
    };
    let bad = Checkpoint {
        table: "../bad".into(),
        ..good.clone()
    };
    let report = a.save_batch_report(&[good.clone(), bad]).await;
    assert!(report[0].result.is_ok());
    assert!(report[1].result.is_err());
    let restarted = S3StateStore::new(op);
    let newer = Checkpoint {
        state: json!(2),
        ..good
    };
    restarted
        .save_batch(std::slice::from_ref(&newer))
        .await
        .unwrap();
    assert_eq!(restarted.load("a").await.unwrap(), Some(newer));
}
proptest::proptest! {
    #[test] fn interleaved_writers_and_gc(tokens in proptest::collection::vec(1u64..20,1..100),keep in 1usize..15) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let op=Operator::new(services::Memory::default()).unwrap();
            let writers:Vec<_>=(0..20).map(|_|S3StateStore::new(op.clone()).with_retention(keep).unwrap()).collect();
            let mut winner:Option<Checkpoint>=None;
            for (index,token) in tokens.into_iter().enumerate() {
                let c=Checkpoint { table:"random".into(),token,state:json!(index) };
                let writer=&writers[token as usize]; writer.save_batch(std::slice::from_ref(&c)).await.unwrap();
                if winner.as_ref().is_none_or(|old|token>=old.token) { winner=Some(c); }
                writer.gc("random").await.unwrap();
                assert_eq!(writer.load("random").await.unwrap(),winner);
            }
        });
    }
}

#[cfg(feature = "it")]
#[tokio::test]
async fn minio() {
    let names = [
        "DSE_S3_ENDPOINT",
        "DSE_S3_BUCKET",
        "DSE_S3_ACCESS_KEY",
        "DSE_S3_SECRET_KEY",
    ];
    let values: Option<Vec<String>> = names
        .iter()
        .map(|n| std::env::var(n).ok().filter(|v| !v.is_empty()))
        .collect();
    let Some(v) = values else {
        assert!(
            std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
            "all four DSE_S3 variables are required"
        );
        eprintln!(
            "Skipping MinIO integration test: DSE_S3_ENDPOINT, DSE_S3_BUCKET, DSE_S3_ACCESS_KEY and DSE_S3_SECRET_KEY must all be set"
        );
        return;
    };
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = format!("dse-test-{}-{unique}/", std::process::id());
    let service = services::S3::default()
        .endpoint(&v[0])
        .bucket(&v[1])
        .access_key_id(&v[2])
        .secret_access_key(&v[3])
        .region("us-east-1")
        .root(&root);
    dse_state_s3::install_rustls_crypto_provider();
    let op = Operator::new(service).unwrap();
    conformance::state_store(|| S3StateStore::new(op.clone())).await;
    // Isolated test prefix only; never touch other bucket data.
    for table in ["common_a", "common_b"] {
        for entry in op.list(&format!("checkpoints/{table}/")).await.unwrap() {
            op.delete(entry.path()).await.unwrap();
        }
    }
}
