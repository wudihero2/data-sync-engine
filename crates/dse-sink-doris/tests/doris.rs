#![cfg(feature = "it")]
use arrow::{
    array::{Int64Array, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use dse_core::traits::Encoder;
use dse_sink_doris::{Doris, DorisEncoder, Format, LoadMode};
use std::{sync::Arc, time::Duration};
#[tokio::test]
async fn roundtrip_transactions_sync_and_fresh_retry() {
    let Ok(host) = std::env::var("DSE_DORIS_MYSQL_HOST") else {
        assert!(
            std::env::var("DSE_IT_REQUIRED").as_deref() != Ok("1"),
            "Doris environment required"
        );
        eprintln!("Skipping Doris integration test: DSE_DORIS_MYSQL_HOST unset");
        return;
    };
    let port = std::env::var("DSE_DORIS_MYSQL_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let user = std::env::var("DSE_DORIS_USER").unwrap();
    let password = std::env::var("DSE_DORIS_PASSWORD").unwrap();
    let client = Doris::new(
        &host,
        port,
        &user,
        &password,
        Duration::from_secs(5),
        Duration::from_secs(60),
    )
    .unwrap();
    client
        .discover(|_, p| format!("http://127.0.0.1:{p}"))
        .await
        .unwrap();
    let db = format!("dse_it_{}", uuid::Uuid::new_v4().simple());
    client
        .query(&format!("CREATE DATABASE `{db}`"))
        .await
        .unwrap();
    let c = client.clone();
    let name = db.clone();
    let result = tokio::spawn(async move {
        let ddl_rows = format!(
            "CREATE TABLE `{name}`.rows_test(id BIGINT, v STRING NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1', 'group_commit_interval_ms'='200')"
        );
        let ddl_killed = format!(
            "CREATE TABLE `{name}`.rows_killed(id BIGINT, v STRING NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1')"
        );
        let (r1, r2) = tokio::join!(c.query(&ddl_rows), c.query(&ddl_killed));
        r1.unwrap();
        r2.unwrap();

        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    Some("comma,quote\"slash\\newline\n中文"),
                    None,
                    Some(""),
                    Some("\\N"),
                ])),
            ],
        )
        .unwrap();

        let load_format = |format: Format| {
            let c = c.clone();
            let name = name.clone();
            let batch = batch.clone();
            async move {
                let encoded = DorisEncoder(format).encode(batch).await.unwrap();
                c.load(&name, "rows_test", 1, format, LoadMode::Off, encoded)
                    .await
                    .unwrap();
            }
        };
        tokio::join!(
            load_format(Format::Csv),
            load_format(Format::CsvZstd),
            load_format(Format::JsonLines),
        );

        let rows = c
            .query(&format!("SELECT id, v FROM `{name}`.rows_test"))
            .await
            .unwrap();
        assert_eq!(rows.len(), 12);
        let mut by_id: std::collections::HashMap<i64, Vec<Option<String>>> =
            std::collections::HashMap::new();
        for r in rows {
            let id: i64 = r.get(0).unwrap();
            let v: Option<String> = r.get(1).unwrap();
            by_id.entry(id).or_default().push(v);
        }
        for (id, expected) in [
            (1, Some("comma,quote\"slash\\newline\n中文")),
            (2, None),
            (3, Some("")),
            (4, Some("\\N")),
        ] {
            let vals = by_id.get(&id).unwrap();
            assert_eq!(vals.len(), 3);
            for v in vals {
                assert_eq!(v.as_deref(), expected);
            }
        }

        let body = DorisEncoder(Format::JsonLines)
            .encode(batch.clone())
            .await
            .unwrap();
        let main_checks = async {
            let prepared = c
                .load(
                    &name,
                    "rows_test",
                    2,
                    Format::JsonLines,
                    LoadMode::TwoPhase,
                    body.clone(),
                )
                .await
                .unwrap();
            assert_eq!(count(&c, &name, "rows_test").await, 12);
            c.finish_transaction(&name, prepared.transaction.unwrap(), true)
                .await
                .unwrap();
            wait_count(&c, &name, "rows_test", 16).await;
            let aborted = c
                .load(
                    &name,
                    "rows_test",
                    3,
                    Format::JsonLines,
                    LoadMode::TwoPhase,
                    body.clone(),
                )
                .await
                .unwrap();
            c.finish_transaction(&name, aborted.transaction.unwrap(), false)
                .await
                .unwrap();
            wait_count(&c, &name, "rows_test", 16).await;
            c.load(
                &name,
                "rows_test",
                4,
                Format::JsonLines,
                LoadMode::Sync,
                body.clone(),
            )
            .await
            .unwrap();
            wait_count(&c, &name, "rows_test", 20).await;
            // Treat the first successful response as lost and retry the same batch.
            let first = c
                .load(
                    &name,
                    "rows_test",
                    5,
                    Format::JsonLines,
                    LoadMode::Off,
                    body.clone(),
                )
                .await
                .unwrap();
            let retry = c
                .load(&name, "rows_test", 5, Format::JsonLines, LoadMode::Off, body)
                .await
                .unwrap();
            assert_ne!(first.label, retry.label);
            wait_count(&c, &name, "rows_test", 28).await;
            let gate = c.drain_table(&name, "rows_test").await;
            let attempt = c.load(
                &name,
                "rows_test",
                6,
                Format::JsonLines,
                LoadMode::Off,
                b"{\"id\":9}\n".to_vec(),
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(20), attempt)
                    .await
                    .is_err()
            );
            drop(gate);
        };
        let killed_check = async {
            killed_upload(&name, "rows_killed", &user, &password).await;
            assert_eq!(count(&c, &name, "rows_killed").await, 0);
        };
        tokio::join!(main_checks, killed_check);
    })
    .await;
    client
        .query(&format!("DROP DATABASE `{db}` FORCE"))
        .await
        .unwrap();
    client.sql.disconnect().await.unwrap();
    result.unwrap();
}
async fn count(c: &Doris, db: &str, table: &str) -> u64 {
    c.query(&format!("SELECT count(*) FROM `{db}`.{table}"))
        .await
        .unwrap()[0]
        .get(0)
        .unwrap()
}

async fn wait_count(c: &Doris, db: &str, table: &str, expected: u64) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if count(c, db, table).await == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
}

async fn killed_upload(db: &str, table: &str, user: &str, password: &str) {
    use base64::Engine;
    use tokio::io::AsyncWriteExt;
    let label = format!("killed_{}", uuid::Uuid::new_v4().simple());
    let auth = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
    let address = std::env::var("DSE_DORIS_BE_ADDRESS").unwrap_or_else(|_| "127.0.0.1:8040".into());
    let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
    let headers = format!(
        "PUT /api/{db}/{table}/_stream_load?label={label} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Basic {auth}\r\nTransfer-Encoding: chunked\r\ntwo_phase_commit: true\r\nlabel: {label}\r\ngroup_commit: off_mode\r\nformat: json\r\nread_json_by_line: true\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    let body = b"{\"id\":99}\n";
    stream
        .write_all(format!("{:X}\r\n", body.len()).as_bytes())
        .await
        .unwrap();
    stream.write_all(body).await.unwrap();
    stream.write_all(b"\r\n").await.unwrap();
    let fe = std::env::var("DSE_DORIS_FE_HTTP").unwrap_or_else(|_| "http://127.0.0.1:8030".into());
    let http = reqwest::Client::new();
    let state = || async {
        http.get(format!("{fe}/api/{db}/get_load_state?label={label}"))
            .basic_auth(user, Some(password))
            .send()
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap()
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = state().await;
            if v["data"] == "PREPARE" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    dse_sink_doris::abort_chunked_upload(stream).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let v = state().await;
            assert_ne!(v["data"], "PRECOMMITTED");
            if v["data"] == "ABORTED" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}
