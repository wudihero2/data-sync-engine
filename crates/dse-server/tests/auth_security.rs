mod common;

use axum::http::StatusCode;
use common::{TestEnv, body_text, extract_set_cookie, form_encode};
use dse_server::{SESSION_COOKIE_NAME, hash_password, verify_password};

#[tokio::test]
async fn argon2id_hash_and_verify() {
    let hash = hash_password("StrongPass123!").unwrap();
    assert!(hash.starts_with("$argon2id$"));
    assert!(verify_password("StrongPass123!", &hash));
    assert!(!verify_password("WrongPass123!", &hash));
    assert!(hash_password("short").is_err());
}

#[tokio::test]
async fn session_cookie_is_signed_httponly_samesite_lax_and_rejects_tampering() {
    let env = TestEnv::new().await;
    let (login_cookie, login_csrf) = env.fetch_login_csrf().await;
    let body = form_encode(&[
        ("_csrf", &login_csrf),
        ("username", "admin1"),
        ("password", "Pass1234!"),
    ]);
    let resp = env.post_form("/login", &body, Some(&login_cookie)).await;
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);

    let set_cookie = extract_set_cookie(&resp, SESSION_COOKIE_NAME).unwrap();
    assert!(
        set_cookie.contains("HttpOnly"),
        "missing HttpOnly: {set_cookie}"
    );
    assert!(
        set_cookie.contains("SameSite=Lax"),
        "missing SameSite=Lax: {set_cookie}"
    );

    let cookie_pair = set_cookie.split(';').next().unwrap();
    // Valid signed cookie works
    let ok = env.get("/", Some(cookie_pair)).await;
    assert_eq!(ok.status(), StatusCode::OK);

    // Tampered signature rejected
    let mut tampered = cookie_pair.to_string();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'a' { 'b' } else { 'a' });
    let rejected = env.get("/", Some(&tampered)).await;
    assert_eq!(rejected.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        rejected
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok()),
        Some("/login")
    );
}

#[tokio::test]
async fn csrf_rejected_on_login_and_all_authenticated_posts() {
    let env = TestEnv::new().await;

    // 1. Login without CSRF cookie or wrong CSRF token -> 403
    let (login_cookie, _login_csrf) = env.fetch_login_csrf().await;
    let bad_login = form_encode(&[
        ("_csrf", "wrong-token"),
        ("username", "admin1"),
        ("password", "Pass1234!"),
    ]);
    assert_eq!(
        env.post_form("/login", &bad_login, Some(&login_cookie))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        env.post_form("/login", &bad_login, None).await.status(),
        StatusCode::FORBIDDEN
    );

    // 2. Authenticated POSTs without or with wrong _csrf -> 403
    let (admin_c, _admin_csrf) = env.login_as("admin1", "Pass1234!").await;
    let bad_cases: &[(&str, String)] = &[
        (
            "/tables",
            form_encode(&[
                ("_csrf", "forged"),
                ("name", "t1"),
                ("source", "ora"),
                ("mode", "batch_full"),
                ("src_table", "S.T1"),
                ("uk_cols", "ID"),
            ]),
        ),
        (
            "/sources",
            form_encode(&[
                ("_csrf", ""),
                ("name", "s1"),
                ("kind", "oracle"),
                ("dsn", "127.0.0.1:11521/FREEPDB1"),
                ("username", "U"),
                ("secret_ref", "sec/u"),
                ("timezone", "Asia/Taipei"),
            ]),
        ),
        (
            "/schedules",
            form_encode(&[
                ("_csrf", "wrong"),
                ("name", "sc1"),
                ("job_kind", "dq"),
                ("cron", "0 * * * *"),
                ("timezone", "Asia/Taipei"),
                ("misfire_policy", "run_once"),
                ("overlap_policy", "skip"),
            ]),
        ),
        (
            "/approvals/request",
            form_encode(&[
                ("_csrf", "wrong"),
                ("action", "Purge"),
                ("target_table", "t1"),
                ("reason", "x"),
            ]),
        ),
        (
            "/approvals/emergency",
            form_encode(&[
                ("_csrf", "wrong"),
                ("action", "Purge"),
                ("target_table", "t1"),
                ("reason", "x"),
            ]),
        ),
        (
            "/users",
            form_encode(&[
                ("_csrf", "wrong"),
                ("username", "u2"),
                ("password", "StrongPass9!"),
                ("role", "viewer"),
            ]),
        ),
        ("/logout", form_encode(&[("_csrf", "wrong")])),
    ];

    for (path, body) in bad_cases {
        let resp = env.post_form(path, body, Some(&admin_c)).await;
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "CSRF mismatch on POST {path} must return 403"
        );
    }
}

#[tokio::test]
async fn login_lockout_triggers_429_and_blocks_correct_password() {
    let env = TestEnv::new().await; // max_failures = 3

    // 2 wrong attempts -> 401
    for attempt in 1..=2 {
        let (c, csrf) = env.fetch_login_csrf().await;
        let body = form_encode(&[
            ("_csrf", &csrf),
            ("username", "oper1"),
            ("password", "WrongPass!"),
        ]);
        let resp = env.post_form("/login", &body, Some(&c)).await;
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "attempt {attempt} should be 401"
        );
    }

    // 3rd wrong attempt -> 429 Too Many Requests (locked)
    let (c, csrf) = env.fetch_login_csrf().await;
    let body = form_encode(&[
        ("_csrf", &csrf),
        ("username", "oper1"),
        ("password", "WrongPass!"),
    ]);
    let resp = env.post_form("/login", &body, Some(&c)).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let html = body_text(resp).await;
    assert!(html.contains("鎖定") || html.contains("locked"));

    // 4th attempt with the RIGHT password is STILL blocked with 429
    let (c, csrf) = env.fetch_login_csrf().await;
    let body = form_encode(&[
        ("_csrf", &csrf),
        ("username", "oper1"),
        ("password", "Pass1234!"),
    ]);
    let resp = env.post_form("/login", &body, Some(&c)).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

    // Another user is NOT locked out
    let (admin_c, _) = env.login_as("admin1", "Pass1234!").await;
    assert_eq!(env.get("/", Some(&admin_c)).await.status(), StatusCode::OK);
}

#[tokio::test]
async fn bootstrap_admin_is_idempotent_and_disabling_user_revokes_session() {
    let env = TestEnv::new().await;
    env.state
        .users
        .bootstrap_admin("boot_admin", "InitialSecret99!")
        .await
        .unwrap();
    // Calling again does not overwrite or error
    env.state
        .users
        .bootstrap_admin("boot_admin", "OtherSecret99!")
        .await
        .unwrap();
    let (boot_c, _) = env.login_as("boot_admin", "InitialSecret99!").await;
    assert_eq!(
        env.get("/users", Some(&boot_c)).await.status(),
        StatusCode::OK
    );

    // Admin disables viewer1 while viewer1 holds an active session
    let (viewer_c, _) = env.login_as("viewer1", "Pass1234!").await;
    assert_eq!(env.get("/", Some(&viewer_c)).await.status(), StatusCode::OK);

    let (admin_c, admin_csrf) = env.login_as("admin1", "Pass1234!").await;
    let (_, ver) = env.state.users.get("viewer1").await.unwrap().unwrap();
    let disable_body = form_encode(&[
        ("_csrf", &admin_csrf),
        ("expected_version", &ver.to_string()),
        ("enabled", "false"),
    ]);
    assert_eq!(
        env.post_form("/users/viewer1/toggle", &disable_body, Some(&admin_c))
            .await
            .status(),
        StatusCode::SEE_OTHER
    );

    // viewer1's previously valid session is now immediately rejected
    let after = env.get("/", Some(&viewer_c)).await;
    assert_eq!(after.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        after
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok()),
        Some("/login")
    );
}
