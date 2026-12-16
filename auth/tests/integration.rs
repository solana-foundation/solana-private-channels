//! Integration tests for the auth service against a real Postgres via testcontainers.
//!
//! Covers: register, login, wallet challenge, wallet verification (including replay protection),
//! and wallet listing.
//!
//! Run with: `cd auth && cargo test --test integration -- --test-threads=1`

use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use serde_json::{json, Value};
use solana_sdk::{signature::Signer, signer::keypair::Keypair};
use sqlx::postgres::PgPoolOptions;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio::net::TcpListener;
use uuid::Uuid;

use private_channel_auth::{
    build_app, db,
    jwt::JwtConfig,
    models::Role,
    password::PasswordWorker,
    serve::{serve, Limits},
    throttle::{AuthThrottle, CHALLENGES_PER_USER_PER_MINUTE},
    AppState,
};

// ── Helpers ───────────────────────────────────────────────────────────────────

/// A fixed test keypair, so a test can mint tokens the app accepts.
const TEST_JWT_SIGNING_KEY: &str =
    "2ReFNEe1wUYcpYf84RB273u8fk3PdBeECvYyqCStnf9cLo7j7HvmKEvRAKXrBPgmkQVikAAcjkgNDz1qSqC8rpzD";
const TEST_JWT_PUBLIC_KEY: &str = "6rB8n7nqhEMbN31STXEoxbmYaVvwD5VjX14gXQzzXkiM";

/// Spin up a Postgres container and return the connection URL.
/// The container is returned to keep it alive for the duration of the test.
async fn start_postgres() -> (String, testcontainers::ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_db_name("auth_test")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await
        .expect("failed to start postgres container");

    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let db_url = format!("postgres://postgres:password@{}:{}/auth_test", host, port);

    (db_url, container)
}

/// Start the auth Axum app on a random port and return its address.
///
/// Rate limits are set high enough not to interfere. Tests that exercise
/// throttling call `start_throttled_app` with the limits they need. The
/// per-user challenge limit is fixed at `CHALLENGES_PER_USER_PER_MINUTE`.
async fn start_app(db_url: &str) -> SocketAddr {
    let generous = NonZeroU32::new(10_000).unwrap();
    start_throttled_app(db_url, generous, generous, generous).await
}

async fn start_throttled_app(
    db_url: &str,
    ip_per_second: NonZeroU32,
    ip_burst: NonZeroU32,
    username_per_minute: NonZeroU32,
) -> SocketAddr {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(db_url)
        .await
        .expect("failed to connect to test db");

    db::init_schema(&pool).await.expect("failed to init schema");

    let state = AppState {
        pool,
        jwt: Arc::new(JwtConfig::new(TEST_JWT_SIGNING_KEY, TEST_JWT_PUBLIC_KEY, None).unwrap()),
        pool_status: private_channel_auth::pool_status::PoolStatus::new_healthy(),
        // Well above any test's concurrency. Argon2 is much slower unoptimized,
        // so a production-sized cap would shed here on the permit wait and mask
        // what these tests are actually asserting. The cap itself is covered by
        // the password unit tests.
        passwords: PasswordWorker::new(NonZeroUsize::new(64).unwrap()),
        throttle: Arc::new(AuthThrottle::new(
            ip_per_second,
            ip_burst,
            username_per_minute,
        )),
    };

    // The request timeout is loose for the same reason as the ones below.
    let app = build_app(state, "*", Duration::from_secs(60));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    // Serve through the production loop so these tests cover the real path.
    // The timeouts are loose because unoptimized Argon2 is far slower than a
    // release build, and the concurrency tests would otherwise trip them. The
    // limits themselves are covered by the unit tests in `serve`.
    let limits = Limits {
        header_read_timeout: Duration::from_secs(60),
        ..Default::default()
    };
    tokio::spawn(serve(listener, app, limits, None));

    addr
}

fn base_url(addr: SocketAddr) -> String {
    format!("http://{}", addr)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn test_register() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let res = client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert_eq!(body["username"], "alice");
    assert!(
        body["password_hash"].is_null(),
        "password_hash must not be exposed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_username_too_short() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    for username in ["", "ab", "abcd"] {
        let res = client
            .post(format!("{}/auth/register", base_url(addr)))
            .json(&json!({ "username": username, "password": "password123" }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            400,
            "expected 400 for username {:?}",
            username
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_username_too_long() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let username = "a".repeat(33);
    let res = client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": username, "password": "password123" }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_username_invalid_chars() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    for username in ["alice bob", "alice@bob", "alice!"] {
        let res = client
            .post(format!("{}/auth/register", base_url(addr)))
            .json(&json!({ "username": username, "password": "password123" }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            400,
            "expected 400 for username {:?}",
            username
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_rejects_non_ascii_username() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // Written as escapes because the whole point is that these render like "alice".
    // Cyrillic ie, Cyrillic a, and fullwidth latin are all Unicode-alphanumeric, so
    // they would otherwise register alongside the real account and be signed for.
    for username in [
        "alic\u{0435}",
        "\u{0430}lice",
        "\u{ff41}\u{ff4c}\u{ff49}\u{ff43}\u{ff45}",
    ] {
        let res = client
            .post(format!("{}/auth/register", base_url(addr)))
            .json(&json!({ "username": username, "password": "password123" }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            400,
            "expected 400 for username {:?}",
            username
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_username_valid_formats() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // Underscores, hyphens, and mixed case should all be accepted.
    for username in ["alice", "alice_bob", "alice-bob", "Alice123"] {
        let res = client
            .post(format!("{}/auth/register", base_url(addr)))
            .json(&json!({ "username": username, "password": "password123" }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            200,
            "expected 200 for username {:?}",
            username
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_password_too_short() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // Empty password and passwords shorter than 6 characters must both be rejected.
    for password in ["", "abc", "12345"] {
        let res = client
            .post(format!("{}/auth/register", base_url(addr)))
            .json(&json!({ "username": "alice", "password": password }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            400,
            "expected 400 for password {:?}",
            password
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_password_too_long() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // 129 characters — one over the max allowed.
    let password = "a".repeat(129);

    let res = client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": password }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_password_at_boundaries() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // Exactly 6 characters (min) and exactly 128 characters (max) must both succeed.
    for (username, password) in [("min_user", "a".repeat(6)), ("max_user", "a".repeat(128))] {
        let res = client
            .post(format!("{}/auth/register", base_url(addr)))
            .json(&json!({ "username": username, "password": password }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            200,
            "expected 200 for password of length {}",
            password.len()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_register_duplicate() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let payload = json!({ "username": "alice", "password": "password123" });
    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&payload)
        .send()
        .await
        .unwrap();

    let res = client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&payload)
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 409);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_login_success() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let res = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: Value = res.json().await.unwrap();
    assert!(body["token"].is_string(), "expected a JWT token");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_login_wrong_password() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let res = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "wrongpassword" }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_login_unknown_username() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;

    let res = Client::new()
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "doesnotexist", "password": "password123" }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_challenge_requires_auth() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let res = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_full_flow() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // Register and login
    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    // Create the keypair first so its pubkey can go in the challenge request.
    let keypair = Keypair::new();

    // Get challenge
    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let message = challenge_res["message"].as_str().unwrap();
    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();

    // Sign the challenge message with the wallet keypair.
    let signature = keypair.sign_message(message.as_bytes());

    // Verify wallet
    let verify_res = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(verify_res.status(), 200);
    let body: Value = verify_res.json().await.unwrap();
    assert_eq!(body["pubkey"], keypair.pubkey().to_string());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_challenge_message_names_account_and_wallet() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let username = "alice";
    let register_res: Value = client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": username, "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let user_id = register_res["id"].as_str().unwrap().to_string();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": username, "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();
    let keypair = Keypair::new();
    let pubkey = keypair.pubkey().to_string();

    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": pubkey }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // The message must name the account and the wallet so a signer can give informed
    // consent. This is the property whose absence let an opaque challenge be phished
    // onto a victim wallet under someone else's account. The id is there because a
    // username can be impersonated by a lookalike, so a client has something exact
    // to check against its own session.
    let message = challenge_res["message"].as_str().unwrap();
    assert!(message.contains(username), "message must name the account");
    assert!(
        message.contains(&user_id),
        "message must carry the account id"
    );
    assert!(message.contains(&pubkey), "message must name the wallet");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_replay_rejected() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    // Create the keypair first so its pubkey can go in the challenge request.
    let keypair = Keypair::new();

    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let message = challenge_res["message"].as_str().unwrap();
    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();

    let signature = keypair.sign_message(message.as_bytes());

    let payload = json!({
        "pubkey": keypair.pubkey().to_string(),
        "nonce": nonce,
        "signature": signature.to_string(),
    });

    // First verify — should succeed
    let first = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);

    // Replay — same nonce must be rejected
    let second = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_invalid_pubkey() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    let keypair = Keypair::new();

    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();
    let signature = keypair.sign_message(challenge_res["message"].as_str().unwrap().as_bytes());

    let res = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": "not-a-valid-pubkey",
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);

    // The rejected pubkey must not have consumed the challenge — retrying the same
    // nonce with the real pubkey still succeeds.
    let res = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_invalid_signature_format() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    let keypair = Keypair::new();

    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();

    let res = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": "not-a-valid-signature",
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_wrong_signature() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    // Create the keypair first so its pubkey can go in the challenge request.
    let keypair = Keypair::new();

    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let message = challenge_res["message"].as_str().unwrap();
    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();

    // Sign with a different keypair so the signature won't match the submitted pubkey.
    let wrong_keypair = Keypair::new();
    let signature = wrong_keypair.sign_message(message.as_bytes());

    let res = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_substituted_pubkey_rejected() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    let challenge_wallet = Keypair::new();

    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": challenge_wallet.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let message = challenge_res["message"].as_str().unwrap();
    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();

    // Sign the challenge with a second wallet and submit that wallet's pubkey. The
    // signature is genuine for the submitted pubkey, but the message named the wallet
    // the challenge was issued for, so verification must rebuild a different message
    // and reject. This is what keeps a challenge from being redeemed for any wallet.
    let submitted_wallet = Keypair::new();
    let signature = submitted_wallet.sign_message(message.as_bytes());

    let res = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": submitted_wallet.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_verify_wallet_duplicate() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();
    let keypair = Keypair::new();

    // Helper: get a fresh challenge and verify the same wallet.
    let do_verify = |_token: &str, nonce: Uuid, message: &str| {
        let signature = keypair.sign_message(message.as_bytes());
        (json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }),)
    };

    // First verification — must succeed.
    let challenge1: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let (payload1,) = do_verify(
        token,
        challenge1["nonce"].as_str().unwrap().parse().unwrap(),
        challenge1["message"].as_str().unwrap(),
    );

    let first = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&payload1)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);

    // Second verification of the same wallet with a fresh nonce — must conflict.
    let challenge2: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let (payload2,) = do_verify(
        token,
        challenge2["nonce"].as_str().unwrap().parse().unwrap(),
        challenge2["message"].as_str().unwrap(),
    );

    let second = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&payload2)
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 409);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_list_wallets() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();

    // No wallets yet
    let wallets: Value = client
        .get(format!("{}/auth/wallets", base_url(addr)))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(wallets.as_array().unwrap().len(), 0);

    // Verify a wallet
    let keypair = Keypair::new();
    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let message = challenge_res["message"].as_str().unwrap();
    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();
    let signature = keypair.sign_message(message.as_bytes());

    client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    // Now wallets should have one entry
    let wallets: Value = client
        .get(format!("{}/auth/wallets", base_url(addr)))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(wallets.as_array().unwrap().len(), 1);
    assert_eq!(wallets[0]["pubkey"], keypair.pubkey().to_string());
}

/// Fires N concurrent registration requests for the same username and asserts that:
///   - exactly one succeeds (200 OK), and
///   - every other response is 409 Conflict — never 500.
///
/// This is the actual TOCTOU scenario. The old check-then-insert pattern let multiple
/// requests pass the SELECT guard simultaneously, causing the losing INSERT to hit the
/// UNIQUE constraint and return 500. The fix drops the pre-check and catches the
/// constraint violation at the INSERT site, so all losers get 409 regardless of timing.
#[tokio::test(flavor = "multi_thread")]
async fn test_register_concurrent_same_username_returns_409_not_500() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;

    let url = format!("{}/auth/register", base_url(addr));
    let payload = json!({ "username": "raceuser", "password": "password123" });

    // Spawn 10 requests simultaneously. We want genuine concurrency so we collect
    // the futures first and then await them all at once via join_all.
    const N: usize = 10;
    let handles: Vec<_> = (0..N)
        .map(|_| {
            let url = url.clone();
            let payload = payload.clone();
            tokio::spawn(async move {
                Client::new()
                    .post(&url)
                    .json(&payload)
                    .send()
                    .await
                    .expect("request failed")
                    .status()
                    .as_u16()
            })
        })
        .collect();

    let statuses: Vec<u16> = futures::future::join_all(handles)
        .await
        .into_iter()
        .map(|r| r.expect("task panicked"))
        .collect();

    let successes = statuses.iter().filter(|&&s| s == 200).count();
    let conflicts = statuses.iter().filter(|&&s| s == 409).count();
    let errors = statuses.iter().filter(|&&s| s == 500).count();

    assert_eq!(successes, 1, "exactly one registration should succeed");
    assert_eq!(
        conflicts,
        N - 1,
        "all other requests should get 409, not 500"
    );
    assert_eq!(errors, 0, "no request should return 500");
}

/// Login measures the password cap in characters like register does. Measuring
/// bytes would lock out any account whose password registered with multibyte
/// characters.
#[tokio::test(flavor = "multi_thread")]
async fn test_login_accepts_max_length_multibyte_password() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    // 128 characters, 512 bytes.
    let password = "é".repeat(128);

    let registered = client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "multibyte", "password": password }))
        .send()
        .await
        .unwrap();
    assert_eq!(registered.status(), 200);

    let res = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "multibyte", "password": password }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200, "a password that registered must log in");
}

/// The username budget is charged on the outcome, so an attacker spending it
/// with wrong passwords cannot lock the real owner out.
#[tokio::test(flavor = "multi_thread")]
async fn test_exhausted_username_budget_does_not_block_the_owner() {
    let (db_url, _container) = start_postgres().await;
    let generous = NonZeroU32::new(10_000).unwrap();
    let attempts = NonZeroU32::new(3).unwrap();
    let addr = start_throttled_app(&db_url, generous, generous, attempts).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "victim", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let mut statuses = Vec::new();
    for _ in 0..attempts.get() + 2 {
        let res = client
            .post(format!("{}/auth/login", base_url(addr)))
            .json(&json!({ "username": "victim", "password": "wrongpassword" }))
            .send()
            .await
            .unwrap();
        statuses.push(res.status().as_u16());
    }
    assert!(
        statuses.contains(&429),
        "the budget should run out: {statuses:?}"
    );

    let res = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "victim", "password": "password123" }))
        .send()
        .await
        .unwrap();

    assert_eq!(
        res.status(),
        200,
        "the owner must still log in with the correct password"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_login_over_budget_ip_is_shed() {
    let (db_url, _container) = start_postgres().await;
    let burst = NonZeroU32::new(3).unwrap();
    let addr = start_throttled_app(
        &db_url,
        NonZeroU32::new(1).unwrap(),
        burst,
        NonZeroU32::new(10_000).unwrap(),
    )
    .await;
    // Fired concurrently. Sent one at a time, the bucket refills faster than
    // debug-build Argon2 completes and nothing is ever shed.
    let url = format!("{}/auth/login", base_url(addr));
    let attempts: Vec<_> = (0..burst.get() + 3)
        .map(|attempt| {
            let url = url.clone();
            tokio::spawn(async move {
                Client::new()
                    .post(&url)
                    .json(&json!({
                        "username": format!("ghost{attempt}"),
                        "password": "password123",
                    }))
                    .send()
                    .await
                    .expect("request failed")
                    .status()
                    .as_u16()
            })
        })
        .collect();

    let statuses: Vec<u16> = futures::future::join_all(attempts)
        .await
        .into_iter()
        .map(|joined| joined.expect("task panicked"))
        .collect();

    let served = statuses.iter().filter(|&&s| s == 401).count();
    assert!(
        served > 0,
        "the burst allowance should be served: {statuses:?}"
    );
    assert!(
        served <= burst.get() as usize,
        "no more than the burst should be served: {statuses:?}"
    );
    assert!(
        statuses.contains(&429),
        "requests past the burst should be shed: {statuses:?}"
    );
}

/// A challenge costs the caller no signature, so each account gets a fixed
/// issuance budget. It is keyed by account, so a second account behind the same
/// address keeps its own.
#[tokio::test(flavor = "multi_thread")]
async fn challenge_issuance_over_budget_is_shed() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "spammer", "password": "password123" }))
        .send()
        .await
        .unwrap();
    let spammer_login: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "spammer", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let spammer_token = spammer_login["token"].as_str().unwrap();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "neighbour", "password": "password123" }))
        .send()
        .await
        .unwrap();
    let neighbour_login: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "neighbour", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let neighbour_token = neighbour_login["token"].as_str().unwrap();

    let challenge_url = format!("{}/auth/challenge-wallet", base_url(addr));
    let keypair = Keypair::new();
    let pubkey = keypair.pubkey().to_string();

    // Sent until shed. The last in-budget request sits exactly on the quota
    // boundary, where the limiter can shed one early, so the count is bounded
    // rather than exact.
    let mut served = 0;
    let mut shed = false;
    let mut last_served = Value::Null;
    for _ in 0..=CHALLENGES_PER_USER_PER_MINUTE {
        let res = client
            .post(&challenge_url)
            .bearer_auth(spammer_token)
            .json(&json!({ "pubkey": pubkey }))
            .send()
            .await
            .unwrap();
        if res.status() == 429 {
            shed = true;
            break;
        }
        assert_eq!(res.status(), 200, "an in-budget challenge must be served");
        served += 1;
        last_served = res.json().await.unwrap();
    }
    assert!(shed, "past the budget must be shed");
    assert!(
        (CHALLENGES_PER_USER_PER_MINUTE - 1..=CHALLENGES_PER_USER_PER_MINUTE).contains(&served),
        "served {served} of a {CHALLENGES_PER_USER_PER_MINUTE} budget"
    );

    // Shed before the database: had it reached the upsert, it would have
    // replaced the last served nonce and this verify would fail.
    let signature = keypair.sign_message(last_served["message"].as_str().unwrap().as_bytes());
    let verified = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(spammer_token)
        .json(&json!({
            "pubkey": pubkey,
            "nonce": last_served["nonce"],
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        verified.status(),
        200,
        "a shed request must not replace the outstanding challenge"
    );

    let neighbour = client
        .post(&challenge_url)
        .bearer_auth(neighbour_token)
        .json(&json!({ "pubkey": pubkey }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        neighbour.status(),
        200,
        "another account must keep its own budget"
    );
}

/// The per-user budget alone lets one host multiply its write rate by
/// registering accounts, so challenges also draw on the per-IP budget.
#[tokio::test(flavor = "multi_thread")]
async fn challenge_issuance_over_budget_ip_is_shed_across_accounts() {
    let (db_url, _container) = start_postgres().await;
    let burst = NonZeroU32::new(3).unwrap();
    let addr = start_throttled_app(
        &db_url,
        NonZeroU32::new(1).unwrap(),
        burst,
        NonZeroU32::new(10_000).unwrap(),
    )
    .await;

    // Accounts and tokens are made directly, so the setup spends none of the
    // per-IP budget under test.
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");
    let jwt = JwtConfig::new(TEST_JWT_SIGNING_KEY, TEST_JWT_PUBLIC_KEY, None).unwrap();
    let mut tokens = Vec::new();
    for account in 0..burst.get() + 3 {
        let user = db::insert_user(&pool, &format!("account{account}"), "fakehash")
            .await
            .expect("failed to insert user");
        tokens.push(jwt.sign(user.id, Role::User).expect("failed to sign token"));
    }

    // One request per account, far inside each per-user budget, so any shed
    // comes from the per-IP one. Fired concurrently so the bucket can't refill.
    let url = format!("{}/auth/challenge-wallet", base_url(addr));
    let pubkey = Keypair::new().pubkey().to_string();
    let attempts: Vec<_> = tokens
        .into_iter()
        .map(|token| {
            let url = url.clone();
            let pubkey = pubkey.clone();
            tokio::spawn(async move {
                Client::new()
                    .post(&url)
                    .bearer_auth(token)
                    .json(&json!({ "pubkey": pubkey }))
                    .send()
                    .await
                    .expect("request failed")
                    .status()
                    .as_u16()
            })
        })
        .collect();

    let statuses: Vec<u16> = futures::future::join_all(attempts)
        .await
        .into_iter()
        .map(|joined| joined.expect("task panicked"))
        .collect();

    let served = statuses.iter().filter(|&&status| status == 200).count();
    assert!(
        served > 0,
        "the burst allowance should be served: {statuses:?}"
    );
    assert!(
        served <= burst.get() as usize,
        "no more than the burst should be served: {statuses:?}"
    );
    assert!(
        statuses.contains(&429),
        "challenges past the burst should be shed: {statuses:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cleanup_stale_challenges() {
    let (db_url, _container) = start_postgres().await;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    db::init_schema(&pool).await.expect("failed to init schema");

    // One user per challenge: each user holds at most one.
    let expired_user = db::insert_user(&pool, "expireduser", "fakehash")
        .await
        .expect("failed to insert user");
    let used_user = db::insert_user(&pool, "useduser", "fakehash")
        .await
        .expect("failed to insert user");
    let valid_user = db::insert_user(&pool, "validuser", "fakehash")
        .await
        .expect("failed to insert user");

    // Insert an expired challenge (expires_at in the past, not used).
    sqlx::query(
        r#"
        INSERT INTO private_channel_auth.challenges (id, user_id, nonce, expires_at)
        VALUES ($1, $2, $3, NOW() - INTERVAL '1 hour')
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(expired_user.id)
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await
    .expect("failed to insert expired challenge");

    // Insert a used challenge (used_at is set, not yet expired).
    sqlx::query(
        r#"
        INSERT INTO private_channel_auth.challenges (id, user_id, nonce, expires_at, used_at)
        VALUES ($1, $2, $3, NOW() + INTERVAL '5 minutes', NOW())
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(used_user.id)
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await
    .expect("failed to insert used challenge");

    // Insert a valid challenge (not expired, not used) — must survive cleanup.
    let valid_nonce = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO private_channel_auth.challenges (id, user_id, nonce, expires_at)
        VALUES ($1, $2, $3, NOW() + INTERVAL '10 minutes')
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(valid_user.id)
    .bind(valid_nonce)
    .execute(&pool)
    .await
    .expect("failed to insert valid challenge");

    let deleted = db::cleanup_stale_challenges(&pool)
        .await
        .expect("cleanup failed");

    assert_eq!(deleted, 2, "expired and used challenges should be removed");

    let remaining: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM private_channel_auth.challenges WHERE nonce = $1")
            .bind(valid_nonce)
            .fetch_one(&pool)
            .await
            .expect("count query failed");

    assert_eq!(remaining.0, 1, "valid challenge must not be deleted");
}

/// A user holds one challenge at a time, so issuing another replaces it and the
/// table cannot grow past one row per user.
#[tokio::test(flavor = "multi_thread")]
async fn reissuing_a_challenge_replaces_the_previous_one() {
    let (db_url, _container) = start_postgres().await;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    db::init_schema(&pool).await.expect("failed to init schema");

    let user = db::insert_user(&pool, "reissueuser", "fakehash")
        .await
        .expect("failed to insert user");

    let replaced_nonce = Uuid::new_v4();
    let latest_nonce = Uuid::new_v4();
    db::insert_challenge(&pool, user.id, replaced_nonce)
        .await
        .expect("failed to issue the first challenge");
    db::insert_challenge(&pool, user.id, latest_nonce)
        .await
        .expect("failed to issue the second challenge");

    let stored: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM private_channel_auth.challenges WHERE user_id = $1")
            .bind(user.id)
            .fetch_one(&pool)
            .await
            .expect("count query failed");
    assert_eq!(stored.0, 1, "a user must hold one challenge at a time");

    let replaced = db::consume_challenge(&pool, user.id, replaced_nonce)
        .await
        .expect("consume failed");
    assert!(replaced.is_none(), "a replaced nonce must not verify");

    let latest = db::consume_challenge(&pool, user.id, latest_nonce)
        .await
        .expect("consume failed");
    assert!(latest.is_some(), "the latest nonce must verify");

    // Reissuing over a spent challenge must hand out a usable one, or a user
    // could never link a second wallet.
    let after_spent_nonce = Uuid::new_v4();
    db::insert_challenge(&pool, user.id, after_spent_nonce)
        .await
        .expect("failed to issue over a spent challenge");
    let after_spent = db::consume_challenge(&pool, user.id, after_spent_nonce)
        .await
        .expect("consume failed");
    assert!(
        after_spent.is_some(),
        "a challenge issued after a spent one must verify"
    );
}

/// Helper: register a user, log in, verify a wallet, and return the token and pubkey.
async fn setup_user_with_wallet(addr: SocketAddr, username: &str) -> (String, String) {
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": username, "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": username, "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap().to_string();

    let keypair = Keypair::new();
    let challenge_res: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(&token)
        .json(&json!({ "pubkey": keypair.pubkey().to_string() }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let message = challenge_res["message"].as_str().unwrap().to_string();
    let nonce: Uuid = challenge_res["nonce"].as_str().unwrap().parse().unwrap();
    let signature = keypair.sign_message(message.as_bytes());

    client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(&token)
        .json(&json!({
            "pubkey": keypair.pubkey().to_string(),
            "nonce": nonce,
            "signature": signature.to_string(),
        }))
        .send()
        .await
        .unwrap();

    (token, keypair.pubkey().to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delete_wallet_success() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let (token, pubkey) = setup_user_with_wallet(addr, "alice").await;

    // Wallet should be present before deletion.
    let wallets: Value = client
        .get(format!("{}/auth/wallets", base_url(addr)))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wallets.as_array().unwrap().len(), 1);

    // Delete the wallet.
    let res = client
        .delete(format!("{}/auth/wallets/{}", base_url(addr), pubkey))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 204);

    // Wallet should no longer appear in the list.
    let wallets: Value = client
        .get(format!("{}/auth/wallets", base_url(addr)))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(wallets.as_array().unwrap().len(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delete_wallet_not_found() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;

    let (token, _) = setup_user_with_wallet(addr, "alice").await;

    let res = Client::new()
        .delete(format!(
            "{}/auth/wallets/{}",
            base_url(addr),
            "nonexistentpubkey"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delete_wallet_cannot_delete_other_users_wallet() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    let (_, pubkey) = setup_user_with_wallet(addr, "alice").await;
    let (bob_token, _) = setup_user_with_wallet(addr, "bobob").await;

    // Bob tries to delete Alice's wallet — must not succeed.
    let res = client
        .delete(format!("{}/auth/wallets/{}", base_url(addr), pubkey))
        .bearer_auth(&bob_token)
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 400);
}

/// End to end over HTTP: a challenge signed while the wallet was linked, then
/// submitted after the wallet is unlinked, must not relink it.
#[tokio::test(flavor = "multi_thread")]
async fn test_challenge_signed_before_unlink_cannot_relink() {
    let (db_url, _container) = start_postgres().await;
    let addr = start_app(&db_url).await;
    let client = Client::new();

    client
        .post(format!("{}/auth/register", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap();

    let login_res: Value = client
        .post(format!("{}/auth/login", base_url(addr)))
        .json(&json!({ "username": "alice", "password": "password123" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let token = login_res["token"].as_str().unwrap();
    let keypair = Keypair::new();
    let pubkey = keypair.pubkey().to_string();

    // Link the wallet.
    let link_challenge: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": pubkey }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let link_nonce: Uuid = link_challenge["nonce"].as_str().unwrap().parse().unwrap();
    let link_signature =
        keypair.sign_message(link_challenge["message"].as_str().unwrap().as_bytes());

    let linked = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": pubkey,
            "nonce": link_nonce,
            "signature": link_signature.to_string(),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(linked.status(), 200);

    // Sign a second challenge while the wallet is linked, and hold it back.
    let saved_challenge: Value = client
        .post(format!("{}/auth/challenge-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({ "pubkey": pubkey }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let saved_nonce: Uuid = saved_challenge["nonce"].as_str().unwrap().parse().unwrap();
    let saved_signature =
        keypair.sign_message(saved_challenge["message"].as_str().unwrap().as_bytes());

    let unlinked = client
        .delete(format!("{}/auth/wallets/{}", base_url(addr), pubkey))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(unlinked.status(), 204);

    // The unlink revoked the saved challenge, so its signature cannot relink.
    let relinked = client
        .post(format!("{}/auth/verify-wallet", base_url(addr)))
        .bearer_auth(token)
        .json(&json!({
            "pubkey": pubkey,
            "nonce": saved_nonce,
            "signature": saved_signature.to_string(),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(relinked.status(), 400);
}

/// A challenge signed before an unlink must not relink the wallet, so unlinking
/// revokes whatever challenge the user holds, and only theirs.
#[tokio::test(flavor = "multi_thread")]
async fn unlinking_a_wallet_revokes_the_outstanding_challenge() {
    let (db_url, _container) = start_postgres().await;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    db::init_schema(&pool).await.expect("failed to init schema");

    let user = db::insert_user(&pool, "unlinkuser", "fakehash")
        .await
        .expect("failed to insert user");
    let wallet = db::insert_verified_wallet(&pool, user.id, "linked-wallet")
        .await
        .expect("failed to link wallet");

    let pending_nonce = Uuid::new_v4();
    db::insert_challenge(&pool, user.id, pending_nonce)
        .await
        .expect("failed to issue challenge");

    let bystander = db::insert_user(&pool, "bystander", "fakehash")
        .await
        .expect("failed to insert user");
    let bystander_nonce = Uuid::new_v4();
    db::insert_challenge(&pool, bystander.id, bystander_nonce)
        .await
        .expect("failed to issue challenge");

    let unlinked = db::delete_verified_wallet(&pool, user.id, &wallet.pubkey)
        .await
        .expect("unlink failed");
    assert!(unlinked, "the linked wallet must be removed");

    let pending = db::consume_challenge(&pool, user.id, pending_nonce)
        .await
        .expect("consume failed");
    assert!(
        pending.is_none(),
        "a challenge issued before the unlink must not verify"
    );

    let bystander_pending = db::consume_challenge(&pool, bystander.id, bystander_nonce)
        .await
        .expect("consume failed");
    assert!(
        bystander_pending.is_some(),
        "an unlink must not revoke another user's challenge"
    );
}

/// An unlink that matches no wallet changes nothing, so a challenge the user is
/// partway through signing still verifies.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_unlink_keeps_the_outstanding_challenge() {
    let (db_url, _container) = start_postgres().await;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    db::init_schema(&pool).await.expect("failed to init schema");

    let user = db::insert_user(&pool, "keepuser", "fakehash")
        .await
        .expect("failed to insert user");

    let pending_nonce = Uuid::new_v4();
    db::insert_challenge(&pool, user.id, pending_nonce)
        .await
        .expect("failed to issue challenge");

    let unlinked = db::delete_verified_wallet(&pool, user.id, "never-linked-wallet")
        .await
        .expect("unlink failed");
    assert!(
        !unlinked,
        "a wallet that was never linked cannot be removed"
    );

    let pending = db::consume_challenge(&pool, user.id, pending_nonce)
        .await
        .expect("consume failed");
    assert!(
        pending.is_some(),
        "a failed unlink must not revoke the challenge"
    );
}

/// The login the service runs as is what a compromise of the service yields. It
/// must not be able to promote a user or touch the audit trail, while every path
/// it actually serves keeps working.
#[tokio::test(flavor = "multi_thread")]
async fn auth_runtime_login_cannot_forge_roles_or_audit_rows() {
    let runtime_password = "runtime-password";
    let (db_url, container) = start_postgres().await;
    let owner_pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    // The role has to exist before the schema init, which is what grants to it.
    sqlx::query(&format!(
        "CREATE ROLE private_channel_auth_runtime LOGIN PASSWORD '{runtime_password}'"
    ))
    .execute(&owner_pool)
    .await
    .expect("failed to create the runtime role");

    db::init_schema(&owner_pool)
        .await
        .expect("failed to init schema");

    let victim = db::insert_user(&owner_pool, "alice", "$argon2id$placeholder")
        .await
        .expect("failed to insert user");

    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let runtime_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!(
            "postgres://private_channel_auth_runtime:{runtime_password}@{host}:{port}/auth_test"
        ))
        .await
        .expect("failed to connect as the runtime role");

    sqlx::query("UPDATE private_channel_auth.users SET role = 'operator' WHERE id = $1")
        .bind(victim.id)
        .execute(&runtime_pool)
        .await
        .expect_err("must not promote a user");

    sqlx::query(
        r#"
        INSERT INTO private_channel_auth.admin_audit (id, actor, action, target_user_id, detail)
        VALUES ($1, 'forged', 'set_role', $2, 'user -> operator')
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(victim.id)
    .execute(&runtime_pool)
    .await
    .expect_err("must not write the audit trail");

    sqlx::query("DELETE FROM private_channel_auth.admin_audit")
        .execute(&runtime_pool)
        .await
        .expect_err("must not erase the audit trail");

    // Promotion is barred above; naming the column on a fresh row is the other
    // way to reach `operator`, and it leaves no admin_audit row either.
    sqlx::query(
        r#"
        INSERT INTO private_channel_auth.users (id, username, password_hash, role)
        VALUES ($1, 'forged-operator', '$argon2id$placeholder', 'operator')
        "#,
    )
    .bind(Uuid::new_v4())
    .execute(&runtime_pool)
    .await
    .expect_err("must not register a user as operator");

    // Everything the service itself serves has to keep working under the same
    // login, or the grants are too tight to deploy.
    let registered = db::insert_user(&runtime_pool, "bobob", "$argon2id$placeholder")
        .await
        .expect("register must work");
    // Read back, not the struct: the column default decides this now.
    let (stored_role,): (String,) =
        sqlx::query_as("SELECT role::text FROM private_channel_auth.users WHERE id = $1")
            .bind(registered.id)
            .fetch_one(&runtime_pool)
            .await
            .expect("role lookup failed");
    assert_eq!(stored_role, "user", "registration must default to user");
    db::find_user_by_username(&runtime_pool, "bobob")
        .await
        .expect("login must work");
    db::insert_challenge(&runtime_pool, registered.id, Uuid::new_v4())
        .await
        .expect("issuing a challenge must work");
    // The second one takes the upsert's update path, which needs its own grant.
    db::insert_challenge(&runtime_pool, registered.id, Uuid::new_v4())
        .await
        .expect("reissuing a challenge must work");
    let wallet = db::insert_verified_wallet(&runtime_pool, registered.id, "wallet-pubkey")
        .await
        .expect("verifying a wallet must work");
    db::delete_verified_wallet(&runtime_pool, registered.id, &wallet.pubkey)
        .await
        .expect("removing a wallet must work");
    db::cleanup_stale_challenges(&runtime_pool)
        .await
        .expect("challenge cleanup must work");
}

/// The gateway only ever reads, and only the columns it checks. Its login must not
/// forge a wallet link, which is the ownership check it exists to enforce, or read
/// a password hash.
#[tokio::test(flavor = "multi_thread")]
async fn gateway_login_reads_only_the_columns_it_checks() {
    let gateway_password = "gateway-password";
    let (db_url, container) = start_postgres().await;
    let owner_pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    sqlx::query(&format!(
        "CREATE ROLE private_channel_gateway LOGIN PASSWORD '{gateway_password}'"
    ))
    .execute(&owner_pool)
    .await
    .expect("failed to create the gateway role");

    db::init_schema(&owner_pool)
        .await
        .expect("failed to init schema");
    // An older cluster granted the whole tables; the next init must narrow them.
    sqlx::query(
        "GRANT SELECT ON private_channel_auth.users, private_channel_auth.verified_wallets \
         TO private_channel_gateway",
    )
    .execute(&owner_pool)
    .await
    .expect("failed to grant the old table-wide read");
    db::init_schema(&owner_pool)
        .await
        .expect("failed to re-run init schema");

    let user = db::insert_user(&owner_pool, "alice", "$argon2id$placeholder")
        .await
        .expect("failed to insert user");
    db::insert_verified_wallet(&owner_pool, user.id, "wallet-pubkey")
        .await
        .expect("failed to attach wallet");

    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let gateway_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!(
            "postgres://private_channel_gateway:{gateway_password}@{host}:{port}/auth_test"
        ))
        .await
        .expect("failed to connect as the gateway role");

    for (table, column) in [
        ("users", "password_hash"),
        ("users", "username"),
        ("verified_wallets", "created_at"),
    ] {
        let err = sqlx::query(&format!(
            "SELECT {column} FROM private_channel_auth.{table}"
        ))
        .fetch_all(&gateway_pool)
        .await
        .expect_err("must not read a column it does not check");
        assert!(
            err.to_string()
                .contains(&format!("permission denied for table {table}")),
            "{table}.{column}: {err}"
        );
    }

    // The two reads the gateway actually performs.
    let (role,): (String,) =
        sqlx::query_as("SELECT role::text FROM private_channel_auth.users WHERE id = $1")
            .bind(user.id)
            .fetch_one(&gateway_pool)
            .await
            .expect("role lookup must work");
    assert_eq!(role, "user");

    let owned: Vec<(String,)> = sqlx::query_as(
        "SELECT pubkey FROM private_channel_auth.verified_wallets WHERE user_id = $1",
    )
    .bind(user.id)
    .fetch_all(&gateway_pool)
    .await
    .expect("wallet lookup must work");
    assert_eq!(owned.len(), 1);

    sqlx::query(
        r#"
        INSERT INTO private_channel_auth.verified_wallets (id, user_id, pubkey)
        VALUES ($1, $2, 'attacker-wallet')
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(user.id)
    .execute(&gateway_pool)
    .await
    .expect_err("must not forge a wallet link");

    sqlx::query("UPDATE private_channel_auth.users SET role = 'operator' WHERE id = $1")
        .bind(user.id)
        .execute(&gateway_pool)
        .await
        .expect_err("must not promote a user");

    sqlx::query("DELETE FROM private_channel_auth.verified_wallets")
        .execute(&gateway_pool)
        .await
        .expect_err("must not remove a wallet link");
}

/// The trigger rather than the grants: the owner of the schema holds every
/// privilege on the table and still must not rewrite what it records.
#[tokio::test(flavor = "multi_thread")]
async fn admin_audit_rejects_rewrites_from_its_owner() {
    let (db_url, _container) = start_postgres().await;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    db::init_schema(&pool).await.expect("failed to init schema");

    let user = db::insert_user(&pool, "alice", "$argon2id$placeholder")
        .await
        .expect("failed to insert user");
    db::insert_admin_audit(&pool, "admin", "set_role", user.id, "user -> operator")
        .await
        .expect("failed to record the grant");

    sqlx::query("UPDATE private_channel_auth.admin_audit SET detail = 'nothing happened'")
        .execute(&pool)
        .await
        .expect_err("audit rows must not be rewritten");

    sqlx::query("DELETE FROM private_channel_auth.admin_audit")
        .execute(&pool)
        .await
        .expect_err("audit rows must not be deleted");

    sqlx::query("TRUNCATE private_channel_auth.admin_audit")
        .execute(&pool)
        .await
        .expect_err("the audit table must not be truncated");

    let surviving: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM private_channel_auth.admin_audit")
        .fetch_one(&pool)
        .await
        .expect("count query failed");

    assert_eq!(surviving.0, 1, "the recorded grant must survive");
}

/// The channel runtime owns the ledger schema and must reach nothing in this
/// one. Production enforces that by ownership rather than by any grant, so the
/// setup reproduces that boundary instead of leaning on the test superuser
/// owning the schema, which denies the same statements for a reason the
/// deployment does not rely on.
#[tokio::test(flavor = "multi_thread")]
async fn channel_runtime_login_reaches_nothing_in_the_auth_schema() {
    let owner_password = "owner-password";
    let runtime_password = "runtime-password";
    let (db_url, container) = start_postgres().await;
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("failed to connect to test db");

    // init-auth-roles.sql, in the order it runs.
    sqlx::query(&format!(
        "CREATE ROLE private_channel_auth_owner LOGIN PASSWORD '{owner_password}'"
    ))
    .execute(&bootstrap_pool)
    .await
    .expect("failed to create the owner role");

    sqlx::query(&format!(
        "CREATE ROLE private_channel_runtime LOGIN PASSWORD '{runtime_password}'"
    ))
    .execute(&bootstrap_pool)
    .await
    .expect("failed to create the runtime role");

    sqlx::query("GRANT CREATE ON DATABASE auth_test TO private_channel_auth_owner")
        .execute(&bootstrap_pool)
        .await
        .expect("failed to grant CREATE on the database");

    sqlx::query("CREATE SCHEMA private_channel_auth AUTHORIZATION private_channel_auth_owner")
        .execute(&bootstrap_pool)
        .await
        .expect("failed to create the auth schema");

    sqlx::query("REVOKE ALL ON SCHEMA private_channel_auth FROM PUBLIC")
        .execute(&bootstrap_pool)
        .await
        .expect("failed to revoke the public grant");

    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();

    // `auth-admin migrate` connects as the owner, so the tables land on it.
    let owner_pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&format!(
            "postgres://private_channel_auth_owner:{owner_password}@{host}:{port}/auth_test"
        ))
        .await
        .expect("failed to connect as the owner role");

    db::init_schema(&owner_pool)
        .await
        .expect("failed to init schema");

    let victim = db::insert_user(&owner_pool, "alice", "$argon2id$placeholder")
        .await
        .expect("failed to insert user");
    db::insert_admin_audit(
        &owner_pool,
        "admin",
        "set_role",
        victim.id,
        "user -> operator",
    )
    .await
    .expect("failed to record the grant");

    let runtime_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!(
            "postgres://private_channel_runtime:{runtime_password}@{host}:{port}/auth_test"
        ))
        .await
        .expect("failed to connect as the runtime role");

    // The message is asserted because without USAGE on the schema every one of
    // these would also fail on a table that was never created, which would pass
    // for a reason that proves nothing.
    for (statement, what) in [
        (
            "SELECT role::text FROM private_channel_auth.users",
            "must not read the identity tables",
        ),
        (
            "UPDATE private_channel_auth.users SET role = 'operator'",
            "must not promote a user",
        ),
        (
            "INSERT INTO private_channel_auth.verified_wallets (id, user_id, pubkey)
             VALUES (gen_random_uuid(), gen_random_uuid(), 'attacker-wallet')",
            "must not forge a wallet link",
        ),
        (
            "DELETE FROM private_channel_auth.admin_audit",
            "must not erase the audit trail",
        ),
    ] {
        let err = sqlx::query(statement)
            .execute(&runtime_pool)
            .await
            .expect_err(what);

        assert!(
            err.to_string().contains("permission denied for schema"),
            "{what}, and for lack of schema access: {err}"
        );
    }

    let surviving: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM private_channel_auth.admin_audit")
        .fetch_one(&owner_pool)
        .await
        .expect("count query failed");

    assert_eq!(surviving.0, 1, "the recorded grant must survive");
}
