//! Integration tests for gateway RBAC enforcement.
//!
//! These tests verify that the gateway correctly gates account-data methods
//! based on JWT role and wallet ownership.
//!
//! Strategy:
//! - Spin up a real Postgres container (testcontainers).
//! - Bootstrap the schema using `private_channel_auth::db::init_schema` — the same
//!   function the auth service uses, so tests stay in sync with schema changes.
//! - Insert test users and wallets directly via sqlx (no auth HTTP service needed).
//! - Mint JWTs directly with `jsonwebtoken` using a known test keypair.
//! - Start the gateway with auth enforcement enabled, pointing at a mock backend.
//!
//! Run with:
//!   cargo test --test auth_integration -p private-channel-gateway -- --test-threads=1

use std::net::SocketAddr;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use chrono::Utc;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use private_channel_auth::db;
use private_channel_auth::jwt::encoding_key;
use reqwest::Client;
use serde_json::json;
use solana_sdk::signature::{Keypair, Signer};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use uuid::Uuid;

use private_channel_gateway::metrics::GATEWAY_HISTORY_SCOPED_TOTAL;
use private_channel_gateway::{serve, Access, Gateway};

// ── Constants ──────────────────────────────────────────────────────────────────

/// Test keypair: tokens are signed with the first, the gateway verifies with the second.
const TEST_JWT_SIGNING_KEY: &str =
    "2ReFNEe1wUYcpYf84RB273u8fk3PdBeECvYyqCStnf9cLo7j7HvmKEvRAKXrBPgmkQVikAAcjkgNDz1qSqC8rpzD";
const TEST_JWT_PUBLIC_KEY: &str = "6rB8n7nqhEMbN31STXEoxbmYaVvwD5VjX14gXQzzXkiM";

// ── Infrastructure helpers ─────────────────────────────────────────────────────

/// Spin up a Postgres container and return a live connection pool and its URL.
/// The container is returned to keep it alive for the duration of the test.
async fn start_postgres() -> (PgPool, String, testcontainers::ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_db_name("gateway_auth_test")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await
        .expect("failed to start postgres container");

    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!(
        "postgres://postgres:password@{}:{}/gateway_auth_test",
        host, port
    );

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .expect("failed to connect to test postgres");

    (pool, url, container)
}

/// Insert a bare-minimum user row with the given role and return its UUID.
/// The gateway confirms Operator JWTs against this row, so operator tests keep
/// the DB role matching the token. The revocation tests deliberately mismatch
/// them (operator token, `user` row) to prove a demoted operator loses access.
async fn insert_user(pool: &PgPool, role: &str) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO private_channel_auth.users (id, username, password_hash, role)
         VALUES ($1, $2, 'irrelevant_hash', $3::private_channel_auth.user_role)",
    )
    .bind(id)
    .bind(format!("testuser_{}", id))
    .bind(role)
    .execute(pool)
    .await
    .unwrap();
    id
}

/// Register a pubkey as a verified wallet for the given user.
async fn insert_wallet(pool: &PgPool, user_id: Uuid, pubkey: &str) {
    sqlx::query(
        "INSERT INTO private_channel_auth.verified_wallets (id, user_id, pubkey)
         VALUES ($1, $2, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(user_id)
    .bind(pubkey)
    .execute(pool)
    .await
    .unwrap();
}

/// Generate a signed JWT for the given user and role using TEST_JWT_SIGNING_KEY.
/// Expires in 1 hour — sufficient for any test run.
fn generate_token(user_id: Uuid, role: &str) -> String {
    generate_token_with_key(user_id, role, TEST_JWT_SIGNING_KEY)
}

fn generate_token_with_key(user_id: Uuid, role: &str, signing_key: &str) -> String {
    let claims = json!({
        "sub": user_id.to_string(),
        "role": role,
        "exp": (Utc::now().timestamp() + 3600) as usize,
        "iss": "private-channel-auth",
        "aud": "private-channel-gateway",
    });
    encode(
        &Header::new(Algorithm::EdDSA),
        &claims,
        &encoding_key(signing_key).unwrap(),
    )
    .unwrap()
}

/// Generate an already-expired JWT (expired 1 hour ago, well past the 60-second
/// clock-skew leeway in jsonwebtoken's default Validation).
fn generate_expired_token(user_id: Uuid, role: &str) -> String {
    let claims = json!({
        "sub": user_id.to_string(),
        "role": role,
        "exp": (Utc::now().timestamp() - 3600) as usize,
        "iss": "private-channel-auth",
        "aud": "private-channel-gateway",
    });
    encode(
        &Header::new(Algorithm::EdDSA),
        &claims,
        &encoding_key(TEST_JWT_SIGNING_KEY).unwrap(),
    )
    .unwrap()
}

/// Spawn a mock HTTP backend that always returns the given body as a 200 response.
/// Handles multiple sequential connections so the gateway can call it for both
/// the auth account-fetch and the actual proxied request.
async fn start_mock_backend_with_body(body: impl Into<String> + Send + 'static) -> SocketAddr {
    let body = body.into();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let resp = json_http_response(&body);
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    addr
}

/// Like `start_mock_backend_with_body`, but answers each connection with the
/// next body in `bodies` and repeats the last one after they run out. A
/// User-role request takes two: the ownership account fetch, then the proxied
/// call.
/// A one-shot JSON reply. `Connection: close` stops the gateway's pooled client from
/// reusing a socket these mocks drop after a single response.
fn json_http_response(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

async fn start_mock_backend_with_sequence(bodies: Vec<String>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut served = 0;
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = &bodies[served.min(bodies.len() - 1)];
            served += 1;
            let resp = json_http_response(body);
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    addr
}

/// Like `start_mock_backend_with_sequence`, but also records the body of every
/// request it answers, so a test can assert on what the gateway forwarded
/// rather than only on what came back.
async fn start_recording_mock_backend(
    bodies: Vec<String>,
) -> (SocketAddr, Arc<std::sync::Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&requests);

    tokio::spawn(async move {
        let mut served = 0;
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let read = stream.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..read]).to_string();
            // Body follows the blank line that ends the headers.
            if let Some((_, body)) = request.split_once("\r\n\r\n") {
                recorded.lock().unwrap().push(body.to_string());
            }
            let body = &bodies[served.min(bodies.len() - 1)];
            served += 1;
            let resp = json_http_response(body);
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    (addr, requests)
}

/// The slot scope the gateway attached to the proxied history call, if any.
fn forwarded_slot_ranges(
    requests: &Arc<std::sync::Mutex<Vec<String>>>,
) -> Option<serde_json::Value> {
    let requests = requests.lock().unwrap();
    // The ownership account fetch comes first; the proxied call is the last.
    let last = requests.last()?;
    let json: serde_json::Value = serde_json::from_str(last).ok()?;
    json["params"]
        .get(1)?
        .get("privateChannelSlotRanges")
        .cloned()
}

/// Start a gateway with auth enforcement enabled.
///
/// `write_url` defaults to an unreachable port when not needed — most tests
/// only exercise read methods. Pass an actual URL when testing write routing.
async fn start_gateway(auth_db: PgPool, write_url: String, read_url: String) -> SocketAddr {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();

    let gateway = Arc::new(Gateway::new(
        write_url,
        read_url,
        "*".to_string(),
        Some(TEST_JWT_PUBLIC_KEY.to_string()),
        Some(auth_db),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let _ = serve(listener, gateway, Access::Public, None).await;
    });

    addr
}

/// Start a gateway that verifies with `TEST_JWT_PUBLIC_KEY`, then `previous`.
async fn start_gateway_with_previous(
    auth_db: PgPool,
    read_url: String,
    previous: &str,
) -> SocketAddr {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();

    let gateway = Arc::new(
        Gateway::new(
            "http://127.0.0.1:1".to_string(),
            read_url,
            "*".to_string(),
            Some(TEST_JWT_PUBLIC_KEY.to_string()),
            Some(auth_db),
        )
        .with_previous_jwt_public_key(Some(previous.to_string())),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let _ = serve(listener, gateway, Access::Public, None).await;
    });

    addr
}

/// Start the same gateway on its internal listener: auth is configured exactly
/// as above, and the tier is what decides it doesn't apply.
async fn start_internal_gateway(
    auth_db: PgPool,
    write_url: String,
    read_url: String,
) -> SocketAddr {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();

    let gateway = Arc::new(Gateway::new(
        write_url,
        read_url,
        "*".to_string(),
        Some(TEST_JWT_PUBLIC_KEY.to_string()),
        Some(auth_db),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let _ = serve(listener, gateway, Access::Internal, None).await;
    });

    addr
}

// ── Mock account data builders ─────────────────────────────────────────────────

/// Build a getAccountInfo JSON-RPC response for a System Program account.
/// The data field is empty — System Program accounts carry no inner data.
/// Used to simulate a user querying their own SOL wallet pubkey directly.
fn system_account_response() -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 1_000_000,
                "owner": "11111111111111111111111111111111",
                "data": ["", "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string()
}

/// Build a getAccountInfo JSON-RPC response for a null account (does not exist).
fn null_account_response() -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "value": null }
    })
    .to_string()
}

/// Build a getAccountInfo JSON-RPC response for an SPL token account.
///
/// `owner_bytes` is placed at bytes 32-63 and the account is marked Initialized.
/// If `delegate` is `Some((pubkey, allowance))`, bytes 72-75 are `[1,0,0,0]`,
/// bytes 76-107 hold the delegate and bytes 121-128 its allowance.
fn token_account_response(owner_bytes: &[u8; 32], delegate: Option<(&[u8; 32], u64)>) -> String {
    let mut data = vec![0u8; 165];
    data[32..64].copy_from_slice(owner_bytes);
    data[108] = 1; // Initialized
    if let Some((delegate_bytes, allowance)) = delegate {
        data[72..76].copy_from_slice(&[1, 0, 0, 0]);
        data[76..108].copy_from_slice(delegate_bytes);
        data[121..129].copy_from_slice(&allowance.to_le_bytes());
    }
    let encoded = BASE64.encode(&data);
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [encoded, "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string()
}

/// Build a getTokenAccountBalance JSON-RPC response in the node's shape. Its
/// `uiAmountString` is only right for `decimals: 0`; no test reads it back.
fn token_balance_response(amount: u64, decimals: u8, slot: i64) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": slot},
            "value": {
                "amount": amount.to_string(),
                "decimals": decimals,
                "uiAmount": amount as f64 / 10_f64.powi(decimals as i32),
                "uiAmountString": amount.to_string()
            }
        }
    })
    .to_string()
}

/// Where an untouched ATA of `owner` actually sits, for the all-zero mint
/// `token_account_response` builds.
///
/// A test covering the no-handoff path has to use this rather than an arbitrary
/// address: the gateway treats an address that does not derive from its own
/// owner as one whose owner was moved without a row being recorded.
fn untouched_ata_of(owner: &[u8; 32]) -> [u8; 32] {
    let token_program =
        solana_pubkey::Pubkey::from_str_const("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
    spl_associated_token_account::get_associated_token_address_with_program_id(
        &solana_pubkey::Pubkey::new_from_array(*owner),
        &solana_pubkey::Pubkey::default(),
        &token_program,
    )
    .to_bytes()
}

/// Build a getAccountInfo JSON-RPC response for a mint account (82 bytes, SPL
/// Token program). Used to verify the gateway rejects mint queries for users.
fn mint_account_response() -> String {
    let encoded = BASE64.encode(vec![0u8; 82]);
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 1_461_600,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [encoded, "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string()
}

/// A getSignaturesForAddress page carrying the two error codes that leak a
/// balance (Custom(1) InsufficientFunds, Custom(3) MintMismatch) and one
/// landed transaction.
fn history_response() -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": [
            {
                "signature": "sig1",
                "slot": 1,
                "err": {"InstructionError": [0, {"Custom": 1}]},
                "memo": null,
                "blockTime": null,
                "confirmationStatus": "finalized"
            },
            {
                "signature": "sig2",
                "slot": 2,
                "err": {"InstructionError": [0, {"Custom": 3}]},
                "memo": null,
                "blockTime": null,
                "confirmationStatus": "finalized"
            },
            {
                "signature": "sig3",
                "slot": 3,
                "err": null,
                "memo": null,
                "blockTime": null,
                "confirmationStatus": "finalized"
            }
        ]
    })
    .to_string()
}

/// Create the ledger table the gateway reads ownership handoffs from.
///
/// The core node owns this schema (`core/src/accounts/postgres.rs`) and creates
/// it at startup. It is copied rather than imported so the gateway's tests don't
/// build the node; keep the two in step.
async fn init_owner_change_table(pool: &PgPool) {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS token_account_owner_change (
            address    BYTEA  NOT NULL,
            slot       BIGINT NOT NULL,
            tx_index   INT    NOT NULL,
            signature  BYTEA  NOT NULL,
            prev_owner BYTEA  NOT NULL,
            new_owner  BYTEA  NOT NULL,
            PRIMARY KEY (address, slot, signature)
        )
        "#,
    )
    .execute(pool)
    .await
    .unwrap();

    // The node writes both of these at startup. Without the watermark the
    // gateway cannot tell an empty table from an unrecorded history, and
    // refuses to serve any.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS metadata (key VARCHAR PRIMARY KEY, value BYTEA NOT NULL)",
    )
    .execute(pool)
    .await
    .unwrap();
    set_owner_change_watermark(pool, 0).await;

    // The node writes this with every block, in the transaction that records
    // the block's handoffs, as a little-endian counter.
    sqlx::query("INSERT INTO metadata (key, value) VALUES ('latest_slot', $1)")
        .bind(LEDGER_TIP.to_le_bytes().to_vec())
        .execute(pool)
        .await
        .unwrap();
}

/// The newest slot the ledger has committed, as `init_owner_change_table`
/// writes it. No history scope reaches past it. The account mocks answer at it
/// too, as a read node caught up with the ledger would.
const LEDGER_TIP: i64 = 1_000;

/// Declare that handoffs are recorded from `slot` onward.
async fn set_owner_change_watermark(pool: &PgPool, slot: i64) {
    sqlx::query(
        "INSERT INTO metadata (key, value) VALUES ('owner_change_indexed_from_slot', $1)
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(slot.to_be_bytes().to_vec())
    .execute(pool)
    .await
    .unwrap();
}

/// Record `address` passing from `prev_owner` to `new_owner` at `slot`.
///
/// `tx_index` is the transaction's position in its block, and `signature_byte`
/// controls where the row sorts by signature, so a test can make the two
/// orderings disagree.
async fn insert_owner_change(
    pool: &PgPool,
    address: &[u8; 32],
    slot: i64,
    tx_index: i32,
    signature_byte: u8,
    prev_owner: &[u8; 32],
    new_owner: &[u8; 32],
) {
    sqlx::query(
        "INSERT INTO token_account_owner_change
             (address, slot, tx_index, signature, prev_owner, new_owner)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(address.as_slice())
    .bind(slot)
    .bind(tx_index)
    .bind(vec![signature_byte; 64])
    .bind(prev_owner.as_slice())
    .bind(new_owner.as_slice())
    .execute(pool)
    .await
    .unwrap();
}

/// A landed history page with one entry per slot, newest first as the node
/// orders them.
fn history_page_for_slots(slots: &[i64]) -> String {
    let entries: Vec<serde_json::Value> = slots
        .iter()
        .rev()
        .map(|slot| {
            json!({
                "signature": format!("sig{slot}"),
                "slot": slot,
                "err": null,
                "memo": null,
                "blockTime": null,
                "confirmationStatus": "finalized"
            })
        })
        .collect();

    json!({"jsonrpc": "2.0", "id": 1, "result": entries}).to_string()
}

/// The signatures a history response came back with, in order.
fn returned_signatures(body: &serde_json::Value) -> Vec<String> {
    body["result"]
        .as_array()
        .expect("history page")
        .iter()
        .map(|entry| entry["signature"].as_str().unwrap().to_string())
        .collect()
}

/// A getSignatureStatuses response carrying the same two probe errors, in the
/// nested shape with the error repeated in the legacy `status` field.
fn signature_status_response() -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": 3},
            "value": [
                {
                    "slot": 1,
                    "confirmations": null,
                    "err": {"InstructionError": [0, {"Custom": 1}]},
                    "status": {"Err": {"InstructionError": [0, {"Custom": 1}]}},
                    "confirmationStatus": "finalized"
                },
                {
                    "slot": 2,
                    "confirmations": null,
                    "err": {"InstructionError": [0, {"Custom": 3}]},
                    "status": {"Err": {"InstructionError": [0, {"Custom": 3}]}},
                    "confirmationStatus": "finalized"
                }
            ]
        }
    })
    .to_string()
}

/// DvP swap escrow program ID (devnet). Mirrors DVP_SWAP_PROGRAM in the
/// gateway's auth module; keep both in sync.
const DVP_SWAP_PROGRAM: &str = "dvp34bdbcEm4f4FCUjGV4mDAkDshaQR4LkK8fdcsyZq";

/// Build a getAccountInfo JSON-RPC response for a SwapDvp account (458 bytes,
/// DvP program). user_a, user_b, and settlement_authority are written at their
/// field offsets; all other fields are left zero.
fn swap_dvp_response(
    user_a: &[u8; 32],
    user_b: &[u8; 32],
    settlement_authority: &[u8; 32],
) -> String {
    let mut data = vec![0u8; 458];
    data[1..33].copy_from_slice(user_a);
    data[33..65].copy_from_slice(user_b);
    data[129..161].copy_from_slice(settlement_authority);
    let encoded = BASE64.encode(&data);
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 2_282_880,
                "owner": DVP_SWAP_PROGRAM,
                "data": [encoded, "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string()
}

/// Build a getAccountInfo JSON-RPC response for a DvP-owned account too small
/// to be a SwapDvp (e.g. the nonce tombstone PDA). Used to verify the gateway
/// rejects non-swap DvP accounts for users.
fn dvp_undersized_account_response() -> String {
    let encoded = BASE64.encode(vec![0u8; 16]);
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 1_000_000,
                "owner": DVP_SWAP_PROGRAM,
                "data": [encoded, "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string()
}

// ── Tests ──────────────────────────────────────────────────────────────────────

/// `getAccountInfo` with no Authorization header must be rejected with 401.
///
/// This is the most basic gate check: any attempt to read account data without
/// identifying yourself must be turned away at the gateway.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_no_token_returns_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

/// `getAccountInfo` with an expired JWT must return 401.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_expired_token_returns_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    let user_id = insert_user(&pool, "user").await;
    let token = generate_expired_token(user_id, "user");
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

/// `getAccountInfo` with a JWT signed by a different key must return 401.
///
/// Ensures the gateway rejects tokens it did not issue (wrong key = tampered
/// or from a different environment).
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_invalid_token_returns_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let bad_token =
        generate_token_with_key(Uuid::new_v4(), "user", &Keypair::new().to_base58_string());

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(bad_token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

/// A user querying their own wallet pubkey directly (System Program account)
/// must be allowed through — the fallback pubkey check in Phase 2 handles this.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_owned_wallet_pubkey_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let pubkey = "So11111111111111111111111111111111111111112";
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, pubkey).await;
    let token = generate_token(user_id, "user");

    // System Program account: non-token program triggers the pubkey fallback check.
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// During a rotation a token signed with the previous key still reads, and one
/// signed with any other key is unauthenticated.
#[tokio::test(flavor = "multi_thread")]
async fn test_previous_key_token_is_accepted_and_an_unknown_key_is_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let previous = Keypair::new();
    let pubkey = "So11111111111111111111111111111111111111112";
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, pubkey).await;

    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway_with_previous(
        pool,
        format!("http://{}", backend),
        &previous.pubkey().to_string(),
    )
    .await;

    for (name, signer, expected) in [
        ("previous", previous, 200),
        ("unknown", Keypair::new(), 401),
    ] {
        let res = Client::new()
            .post(format!("http://{}", addr))
            .bearer_auth(generate_token_with_key(
                user_id,
                "user",
                &signer.to_base58_string(),
            ))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getAccountInfo",
                "params": [pubkey]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), expected, "{name} key");
    }
}

/// A user querying a System Program account whose pubkey is NOT in their
/// verified wallets must be denied with 403.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_unowned_system_account_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // User with no registered wallets.
    let user_id = insert_user(&pool, "user").await;
    let token = generate_token(user_id, "user");

    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A user querying an ATA whose owner field matches one of their verified
/// wallets must be allowed through.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_ata_owned_by_user_wallet_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // Fixed bytes for the wallet that owns the ATA.
    let wallet_bytes = [7u8; 32];
    let wallet_pubkey = bs58::encode(wallet_bytes).into_string();

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &wallet_pubkey).await;
    let token = generate_token(user_id, "user");

    // ATA account: owner field == wallet_bytes.
    let ata_pubkey = bs58::encode([8u8; 32]).into_string();
    let backend = start_mock_backend_with_body(token_account_response(&wallet_bytes, None)).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// A user querying an ATA whose delegate field matches one of their verified
/// wallets must be allowed through (even if the owner does not match).
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_ata_delegated_to_user_wallet_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let delegate_bytes = [9u8; 32];
    let delegate_pubkey = bs58::encode(delegate_bytes).into_string();
    let unrelated_owner = [10u8; 32]; // owner is someone else

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &delegate_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode([11u8; 32]).into_string();
    let backend = start_mock_backend_with_body(token_account_response(
        &unrelated_owner,
        Some((&delegate_bytes, 1_000)),
    ))
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// Approve(delegate, 0) leaves the delegate set with nothing to spend, so it
/// must not keep read access.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_zero_allowance_delegate_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let delegate_bytes = [94u8; 32];
    let delegate_pubkey = bs58::encode(delegate_bytes).into_string();
    let unrelated_owner = [95u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &delegate_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode([96u8; 32]).into_string();
    let backend = start_mock_backend_with_body(token_account_response(
        &unrelated_owner,
        Some((&delegate_bytes, 0)),
    ))
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// An uninitialized account grants no delegate access, whatever its delegate bytes say.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_uninitialized_delegated_account_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let delegate = [97u8; 32];
    let owner = [98u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(delegate).into_string()).await;
    let token = generate_token(user_id, "user");

    // Delegated to the caller with an allowance, but byte 108 stays 0: Uninitialized.
    let mut account = vec![0u8; 165];
    account[32..64].copy_from_slice(&owner);
    account[72..76].copy_from_slice(&[1, 0, 0, 0]);
    account[76..108].copy_from_slice(&delegate);
    account[121..129].copy_from_slice(&1_000u64.to_le_bytes());
    let uninitialized_account = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [BASE64.encode(&account), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    let ata_pubkey = bs58::encode([100u8; 32]).into_string();
    let backend = start_mock_backend_with_body(uninitialized_account).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A user querying an ATA whose owner and delegate do not match any of their
/// verified wallets must be denied with 403.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_ata_unowned_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_wallet_bytes = [12u8; 32];
    let user_wallet_pubkey = bs58::encode(user_wallet_bytes).into_string();
    let unrelated_owner = [13u8; 32]; // ATA is owned by someone else, no delegate

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &user_wallet_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode([14u8; 32]).into_string();
    let backend =
        start_mock_backend_with_body(token_account_response(&unrelated_owner, None)).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A user querying a mint account (SPL Token program, 82 bytes) must be denied
/// with 403 — mints are not user accounts and should not be readable this way.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_mint_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_id = insert_user(&pool, "user").await;
    let token = generate_token(user_id, "user");

    let backend = start_mock_backend_with_body(mint_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [bs58::encode([15u8; 32]).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A user querying an account that does not exist on-chain must be denied with
/// 403 — we cannot verify ownership of a non-existent account.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_nonexistent_account_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_id = insert_user(&pool, "user").await;
    let token = generate_token(user_id, "user");

    let backend = start_mock_backend_with_body(null_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [bs58::encode([16u8; 32]).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// An Operator JWT can call `getAccountInfo` for any pubkey, regardless of
/// whether it is in their verified wallets.
///
/// Operators have unrestricted read access — they are the admins of the system.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_operator_bypasses_ownership_check() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // Operator user with NO registered wallets — ownership check must be skipped.
    let operator_id = insert_user(&pool, "operator").await;
    let token = generate_token(operator_id, "operator");

    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// The account is the caller's when the gateway checks it and handed on by the
/// time the node serves it, as when the two reads reach replicas at different
/// heights. What is served is what gets checked, so the new owner's account is
/// refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_refuses_an_account_handed_on_after_the_check() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let previous_owner = [70u8; 32];
    let new_owner = [71u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(previous_owner).into_string()).await;
    let token = generate_token(user_id, "user");

    // The ownership fetch sees the caller's account, the proxied call the new owner's.
    let backend = start_mock_backend_with_sequence(vec![
        token_account_response(&previous_owner, None),
        token_account_response(&new_owner, None),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [bs58::encode([72u8; 32]).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A swap's readers live in its bytes too, so the served swap is checked again.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_refuses_a_swap_the_caller_left_after_the_check() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let caller = [89u8; 32];
    let other_party = [90u8; 32];
    let user_b = [91u8; 32];
    let settlement_authority = [92u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(caller).into_string()).await;
    let token = generate_token(user_id, "user");

    let backend = start_mock_backend_with_sequence(vec![
        swap_dvp_response(&caller, &user_b, &settlement_authority),
        swap_dvp_response(&other_party, &user_b, &settlement_authority),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [bs58::encode([93u8; 32]).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// The gateway checks the whole account and cuts the reply from it, so every
/// shape the node serves still works. `base64+zstd` and `jsonParsed` come back
/// as base64, which clients decode by the reply's own tag, and a slice changes
/// only `data`.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_serves_a_checked_token_account_in_the_shape_asked_for() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let owner = [80u8; 32];
    let account_space = 165;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let mut account = vec![0u8; account_space];
    account[32..64].copy_from_slice(&owner);
    account[64..72].copy_from_slice(&1_234_500u64.to_le_bytes());
    let account_response = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": 1},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [BASE64.encode(&account), "base64"],
                "executable": false,
                "rentEpoch": 0,
                "space": account_space
            }
        }
    })
    .to_string();

    let (backend, requests) = start_recording_mock_backend(vec![account_response]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let cases: [(serde_json::Value, &[u8]); 6] = [
        (json!({"encoding": "base64+zstd"}), &account),
        (json!({"encoding": "jsonParsed"}), &account),
        (json!({"encoding": "base64"}), &account),
        (
            json!({"encoding": "base64", "dataSlice": {"offset": 44, "length": 40}}),
            &account[44..84],
        ),
        (
            json!({"encoding": "jsonParsed", "dataSlice": {"offset": 60, "length": 500}}),
            &account[60..],
        ),
        (json!({"dataSlice": {"offset": 500, "length": 10}}), &[]),
    ];
    for (config, expected_data) in &cases {
        let res = Client::new()
            .post(format!("http://{}", addr))
            .bearer_auth(&token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getAccountInfo",
                "params": [bs58::encode([83u8; 32]).into_string(), config]
            }))
            .send()
            .await
            .unwrap();

        assert_eq!(res.status(), 200, "{config}");
        let body: serde_json::Value = res.json().await.unwrap();
        assert_eq!(
            body["result"]["value"]["data"],
            json!([BASE64.encode(expected_data), "base64"]),
            "{config}"
        );
        assert_eq!(body["result"]["value"]["space"], account_space, "{config}");
    }

    // The ownership fetches and the forwarded calls alike asked for the whole
    // account in base64.
    let recorded = requests.lock().unwrap();
    assert_eq!(recorded.len(), 2 * cases.len());
    for request in recorded.iter() {
        let config = &serde_json::from_str::<serde_json::Value>(request).unwrap()["params"][1];
        assert_eq!(config["encoding"], "base64");
        assert!(config.get("dataSlice").is_none(), "{config}");
    }
}

/// The previous owner made themselves close authority before handing the
/// account on. Cut at offset 101, the close authority lands where the owner
/// sits, so a check of the cut would pass them. The whole account is checked,
/// and refused.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_checks_a_handed_on_account_before_cutting_the_slice() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let previous_owner = [81u8; 32];
    let new_owner = [82u8; 32];
    // A Token-2022 account with extensions, long enough that the cut is still
    // the size of a whole token account.
    let account_space = 300;
    let close_authority_offset = 133;
    let slice_offset = close_authority_offset - 32;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(previous_owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let mut authorized = vec![0u8; account_space];
    authorized[32..64].copy_from_slice(&previous_owner);
    let authorized_response = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": 1},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
                "data": [BASE64.encode(&authorized), "base64"],
                "executable": false,
                "rentEpoch": 0,
                "space": account_space
            }
        }
    })
    .to_string();

    let mut handed_on = vec![0u8; account_space];
    handed_on[32..64].copy_from_slice(&new_owner);
    handed_on[129..133].copy_from_slice(&[1, 0, 0, 0]);
    handed_on[close_authority_offset..close_authority_offset + 32].copy_from_slice(&previous_owner);
    let handed_on_response = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": 2},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
                "data": [BASE64.encode(&handed_on), "base64"],
                "executable": false,
                "rentEpoch": 0,
                "space": account_space
            }
        }
    })
    .to_string();

    let backend =
        start_mock_backend_with_sequence(vec![authorized_response, handed_on_response]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [
                bs58::encode([84u8; 32]).into_string(),
                {"encoding": "base64", "dataSlice": {"offset": slice_offset, "length": account_space - slice_offset}}
            ]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// The node refuses base58 for a whole token account. The gateway refuses it
/// for a slice too, even one the node would encode, rather than re-encode the
/// cut. It also rewrites the config before forwarding, so the node can no
/// longer refuse a malformed one, and the gateway must.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_refuses_base58_and_malformed_token_account_requests() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let owner = [73u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let (backend, requests) =
        start_recording_mock_backend(vec![token_account_response(&owner, None)]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let refused_configs = [
        json!({"encoding": "base58"}),
        json!({"encoding": "base58", "dataSlice": {"offset": 32, "length": 32}}),
        json!({"encoding": "binary"}),
        json!({"encoding": "base65"}),
        json!({"dataSlice": {"offset": -1, "length": 32}}),
        json!({"dataSlice": {"offset": 0}}),
        json!("base64"),
    ];
    for config in &refused_configs {
        let res = Client::new()
            .post(format!("http://{}", addr))
            .bearer_auth(&token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getAccountInfo",
                "params": [bs58::encode([74u8; 32]).into_string(), config]
            }))
            .send()
            .await
            .unwrap();

        assert_eq!(res.status(), 400, "{config} must be refused");
    }
    assert_eq!(
        requests.lock().unwrap().len(),
        refused_configs.len(),
        "only the ownership fetches reach the node"
    );
}

/// The gateway asks the node for base64 whatever the caller asked for, so an
/// answer in any other shape is the node misbehaving. It cannot be checked, so
/// it is refused rather than served.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_refuses_a_response_it_cannot_check() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let owner = [75u8; 32];
    let owner_pubkey = bs58::encode(owner).into_string();

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &owner_pubkey).await;
    let token = generate_token(user_id, "user");

    let parsed_account = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": 1},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": {
                    "program": "spl-token",
                    "parsed": {"type": "account", "info": {"owner": owner_pubkey}},
                    "space": 165
                },
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();
    let backend = start_mock_backend_with_sequence(vec![
        token_account_response(&owner, None),
        parsed_account,
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [bs58::encode([76u8; 32]).into_string(), {"encoding": "jsonParsed"}]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 502);
}

/// The ownership fetch succeeds, then the load balancer in front of the read
/// tier sheds the forwarded call with an HTML 429. It carries no account, so it
/// reaches the client as it came, and the client backs off and retries.
#[tokio::test(flavor = "multi_thread")]
async fn test_checked_methods_pass_through_a_non_json_upstream_error() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let owner = [85u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let account_reply = json_http_response(&token_account_response(&owner, None));
    let shed_body = "<html><body>429 Too Many Requests</body></html>";
    let shed_reply = format!(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        shed_body.len(),
        shed_body
    );
    // Each call takes two connections: the ownership fetch, then the forwarded call.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut served = 0;
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let reply = if served % 2 == 0 {
                &account_reply
            } else {
                &shed_reply
            };
            served += 1;
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    });
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    for method in ["getAccountInfo", "getTokenAccountBalance"] {
        let res = Client::new()
            .post(format!("http://{}", addr))
            .bearer_auth(&token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": [bs58::encode([86u8; 32]).into_string()]
            }))
            .send()
            .await
            .unwrap();

        assert_eq!(res.status(), 429, "{method}");
        assert_eq!(res.text().await.unwrap(), shed_body, "{method}");
    }
}

/// The account changed after the first ownership check passed, so the reply is
/// checked again, and a wallet lookup that fails there refuses it rather than
/// serving bytes nobody vouched for.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_fails_closed_when_the_recheck_cannot_read_wallets() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let owner = [87u8; 32];
    let token_account = bs58::encode([88u8; 32]).into_string();

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    // Still the caller's, but the balance moved, so it is checked again.
    let mut moved = vec![0u8; 165];
    moved[32..64].copy_from_slice(&owner);
    moved[64..72].copy_from_slice(&1_234_500u64.to_le_bytes());
    let moved_reply = json_http_response(
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "context": {"slot": LEDGER_TIP},
                "value": {
                    "lamports": 2_039_280,
                    "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                    "data": [BASE64.encode(&moved), "base64"],
                    "executable": false,
                    "rentEpoch": 0
                }
            }
        })
        .to_string(),
    );
    let authorized_reply = json_http_response(&token_account_response(&owner, None));

    // The ownership fetch, then the forwarded call, just before which the auth
    // database loses its wallets.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend = listener.local_addr().unwrap();
    let wallets_db = pool.clone();
    tokio::spawn(async move {
        let mut served = 0;
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let reply = if served == 0 {
                &authorized_reply
            } else {
                sqlx::query("DROP TABLE private_channel_auth.verified_wallets")
                    .execute(&wallets_db)
                    .await
                    .unwrap();
                &moved_reply
            };
            served += 1;
            let _ = stream.write_all(reply.as_bytes()).await;
        }
    });
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [token_account]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 500);
}

/// `getTokenAccountBalance` is gated by the same ownership rules as
/// `getAccountInfo`. A user may only call it for an ATA they own.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_token_account_balance_gated_by_ownership() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let wallet_bytes = [17u8; 32];
    let wallet_pubkey = bs58::encode(wallet_bytes).into_string();
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &wallet_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode([18u8; 32]).into_string();

    // Owned ATA → 200.
    let backend = start_mock_backend_with_sequence(vec![
        token_account_response(&wallet_bytes, None),
        token_balance_response(0, 6, LEDGER_TIP),
    ])
    .await;
    let addr = start_gateway(
        pool.clone(),
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);

    // Unowned ATA → 403.
    let unrelated_owner = [19u8; 32];
    let backend2 =
        start_mock_backend_with_body(token_account_response(&unrelated_owner, None)).await;
    let addr2 = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend2),
    )
    .await;

    let res2 = Client::new()
        .post(format!("http://{}", addr2))
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [bs58::encode([20u8; 32]).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res2.status(), 403);
}

/// A delegate may still read current state: it can spend the balance, so
/// reading it discloses nothing the delegation did not already grant. Only the
/// historical method is owner-only.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_token_account_balance_delegate_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let delegate_bytes = [47u8; 32];
    let delegate_pubkey = bs58::encode(delegate_bytes).into_string();
    let unrelated_owner = [48u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &delegate_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode([49u8; 32]).into_string();
    let backend = start_mock_backend_with_sequence(vec![
        token_account_response(&unrelated_owner, Some((&delegate_bytes, 1_000))),
        token_balance_response(0, 6, LEDGER_TIP),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// The balance moves between the gateway's check and the node's answer. The
/// caller gets the balance held in the bytes that passed the check, at the slot
/// those bytes were read at, not what the node reads a slot later.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_token_account_balance_serves_the_balance_it_authorized() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let delegate = [77u8; 32];
    let owner = [78u8; 32];
    let authorized_amount: u64 = 1_234_500;
    let authorized_slot = 40;
    let forwarded_slot = 41;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(delegate).into_string()).await;
    let token = generate_token(user_id, "user");

    // What the ownership fetch sees: delegated to the caller.
    let mut account = vec![0u8; 165];
    account[32..64].copy_from_slice(&owner);
    account[64..72].copy_from_slice(&authorized_amount.to_le_bytes());
    account[72..76].copy_from_slice(&[1, 0, 0, 0]);
    account[76..108].copy_from_slice(&delegate);
    account[108] = 1; // Initialized
    account[121..129].copy_from_slice(&1_000u64.to_le_bytes());
    let authorized_account = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": authorized_slot},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [BASE64.encode(&account), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    // What the node answers a slot later, once the balance moved.
    let backend = start_mock_backend_with_sequence(vec![
        authorized_account,
        token_balance_response(9_000_000, 6, forwarded_slot),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [bs58::encode([79u8; 32]).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(
        body["result"]["value"],
        json!({
            "amount": authorized_amount.to_string(),
            "decimals": 6,
            "uiAmount": 1.2345,
            "uiAmountString": "1.2345"
        })
    );
    assert_eq!(body["result"]["context"]["slot"], authorized_slot);
}

/// An expired operator JWT must be rejected with 401 on operator-only methods.
/// Verifies that token expiry is validated before the role check.
#[tokio::test(flavor = "multi_thread")]
async fn test_operator_only_method_expired_token_returns_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let operator_id = insert_user(&pool, "operator").await;
    let expired_token = generate_expired_token(operator_id, "operator");

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":null}).to_string();
    let backend = start_mock_backend_with_body(generic_response).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(expired_token)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"getBlock","params":[]}))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

/// The gateway holds only a public key, so a token signed by using that key as an
/// HMAC secret must not pass for an operator.
#[tokio::test(flavor = "multi_thread")]
async fn test_operator_token_hmac_signed_with_the_gateway_key_returns_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let operator_id = insert_user(&pool, "operator").await;
    let forged = encode(
        &Header::new(Algorithm::HS256),
        &json!({
            "sub": operator_id.to_string(),
            "role": "operator",
            "exp": (Utc::now().timestamp() + 3600) as usize,
            "iss": "private-channel-auth",
            "aud": "private-channel-gateway",
        }),
        &EncodingKey::from_secret(TEST_JWT_PUBLIC_KEY.as_bytes()),
    )
    .unwrap();

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":null}).to_string();
    let backend = start_mock_backend_with_body(generic_response).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(forged)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"getBlock","params":[]}))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

/// A Token-2022 channel ATA (170 bytes, account type 2 at byte 165) is treated
/// the same as a standard token account: owner/delegate check at fixed offsets.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_token2022_extended_account_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let wallet_bytes = [21u8; 32];
    let wallet_pubkey = bs58::encode(wallet_bytes).into_string();
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &wallet_pubkey).await;
    let token = generate_token(user_id, "user");

    // Build a Token-2022 ATA: standard 165-byte layout, the account type byte and
    // ImmutableOwner. Owner field at bytes 32-63 matches the user's wallet.
    let mut data = vec![0u8; 170];
    data[32..64].copy_from_slice(&wallet_bytes);
    data[165] = 2;
    let encoded = BASE64.encode(&data);
    let mock_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
                "data": [encoded, "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    let ata_pubkey = bs58::encode([22u8; 32]).into_string();
    let backend = start_mock_backend_with_body(mock_body).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// A Token-2022 channel mint (202 bytes, account type 1) is longer than a token
/// account, so its bytes at the owner offset must not grant a user access.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_token2022_mint_is_forbidden() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let wallet_bytes = [23u8; 32];
    let wallet_pubkey = bs58::encode(wallet_bytes).into_string();
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &wallet_pubkey).await;
    let token = generate_token(user_id, "user");

    // A mint holding the user's wallet at bytes 32..64, where a token account keeps its
    // owner (in a mint: the mint authority's tail, the supply and the decimals); the
    // account type byte says mint.
    let mut data = vec![0u8; 202];
    data[32..64].copy_from_slice(&wallet_bytes);
    data[165] = 1;
    let encoded = BASE64.encode(&data);
    let mock_body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": LEDGER_TIP},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
                "data": [encoded, "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    let ata_pubkey = bs58::encode([24u8; 32]).into_string();
    let backend = start_mock_backend_with_body(mock_body).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// `getBlock`, `getTransaction`, and `simulateTransaction` are operator-only.
///
/// - No token → 401
/// - Valid User JWT → 403
/// - Valid Operator JWT → 200 (proxied)
#[tokio::test(flavor = "multi_thread")]
async fn test_operator_only_methods_enforce_role() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_id = insert_user(&pool, "user").await;
    let operator_id = insert_user(&pool, "operator").await;
    let user_token = generate_token(user_id, "user");
    let operator_token = generate_token(operator_id, "operator");

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":null}).to_string();
    let backend = start_mock_backend_with_body(generic_response).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let client = Client::new();

    for method in &["getBlock", "getTransaction", "simulateTransaction"] {
        let payload = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": [] });

        // No token → 401.
        let res = client
            .post(format!("http://{}", addr))
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            401,
            "{method}: expected 401 for missing token"
        );

        // User role → 403.
        let res = client
            .post(format!("http://{}", addr))
            .bearer_auth(&user_token)
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 403, "{method}: expected 403 for user role");

        // Operator role → 200.
        let res = client
            .post(format!("http://{}", addr))
            .bearer_auth(&operator_token)
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            200,
            "{method}: expected 200 for operator role"
        );
    }
}

/// A JWT claiming Operator whose DB role has since been downgraded to `user`
/// must lose operator access. The gateway re-checks the role against the auth
/// DB instead of trusting the 24h token, so an operator-only method returns 403
/// just as it would for any User-role caller.
#[tokio::test(flavor = "multi_thread")]
async fn test_demoted_operator_loses_operator_access() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // DB says `user`, but the token still claims `operator` (issued pre-demotion).
    let user_id = insert_user(&pool, "user").await;
    let stale_operator_token = generate_token(user_id, "operator");

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":null}).to_string();
    let backend = start_mock_backend_with_body(generic_response).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(&stale_operator_token)
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "getBlock", "params": [] }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// The Operator bypass of the ownership check is revoked the same way: a stale
/// operator token querying an account it does not own is subject to the normal
/// ownership check and denied. Contrast with
/// `test_get_account_info_operator_bypasses_ownership_check`, where a live
/// operator is allowed through.
#[tokio::test(flavor = "multi_thread")]
async fn test_demoted_operator_loses_ownership_bypass() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // DB says `user` with no registered wallets; token still claims `operator`.
    let user_id = insert_user(&pool, "user").await;
    let stale_operator_token = generate_token(user_id, "operator");

    // A System Program account triggers the pubkey-ownership fallback, which
    // fails because the user has no verified wallets.
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(&stale_operator_token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// Public methods like `sendTransaction` and `getSlot` must pass through
/// without any JWT, since they don't expose participant data.
///
/// This ensures auth enforcement is additive — it does not accidentally break
/// unauthenticated access to methods that were always public.
///
/// Both a read and a write mock backend are started because `sendTransaction`
/// routes to the write node while the others route to the read node.
#[tokio::test(flavor = "multi_thread")]
async fn test_public_methods_pass_through_without_token() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":"ok"}).to_string();
    let read_backend = start_mock_backend_with_body(generic_response.clone()).await;
    let write_backend = start_mock_backend_with_body(generic_response).await;

    let addr = start_gateway(
        pool,
        format!("http://{}", write_backend),
        format!("http://{}", read_backend),
    )
    .await;

    let client = Client::new();

    for method in &[
        "sendTransaction",
        "getSlot",
        "getBlockHeight",
        "getLatestBlockhash",
    ] {
        let res = client
            .post(format!("http://{}", addr))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
            }))
            .send()
            .await
            .unwrap();

        assert_eq!(
            res.status(),
            200,
            "expected public method '{}' to be proxied without a token",
            method
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_empty_jwt_public_key_disables_auth() {
    // A gateway configured with JWT_PUBLIC_KEY="" and a real auth DB should still disable
    // auth enforcement — the empty string must be treated as "not set".
    // Passing a real DB ensures the test isn't passing just because auth_db is None.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();

    let (auth_db, _, _container) = start_postgres().await;
    db::init_schema(&auth_db)
        .await
        .expect("failed to init schema");

    // Spin up a minimal mock backend that always returns 200.
    let read_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let read_backend = read_listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = read_listener.accept().await {
            let mut buf = vec![0u8; 4096];
            let _ = stream.read(&mut buf).await;
            let body = r#"{"jsonrpc":"2.0","id":1,"result":{"value":null}}"#;
            let resp = json_http_response(body);
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let gateway = Arc::new(Gateway::new(
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", read_backend),
        "*".to_string(),
        Some("".to_string()), // empty string — must be treated as "not set"
        Some(auth_db),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = serve(listener, gateway, Access::Public, None).await;
    });

    // A gated method with no token should get 200 (auth disabled, proxied to backend).
    let res = Client::new()
        .post(format!("http://{}", addr))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": ["SomePubkey"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(
        res.status(),
        200,
        "empty JWT_PUBLIC_KEY should disable auth enforcement"
    );
}

/// `getSignaturesForAddress` with no token must return 401.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_no_token_returns_401() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":[]}).to_string();
    let backend = start_mock_backend_with_body(generic_response).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 401);
}

/// `getSignaturesForAddress` with a User JWT for an address they own must be proxied.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_owned_wallet_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let pubkey = "So11111111111111111111111111111111111111112";
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, pubkey).await;
    let token = generate_token(user_id, "user");

    // The backend is called twice: first to fetch account data for ownership
    // check (Phase 2), then to proxy the actual getSignaturesForAddress request.
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// `getSignaturesForAddress` with a User JWT for an address they do not own must return 403.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_unowned_address_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_id = insert_user(&pool, "user").await;
    let token = generate_token(user_id, "user");

    // User has no registered wallets — ownership check will fail.
    let backend = start_mock_backend_with_body(system_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A token-account delegate must not be able to read the address' history.
/// A delegation is a current spend authority and says nothing about who
/// controlled the address when the returned transactions landed.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_delegate_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let delegate_bytes = [44u8; 32];
    let delegate_pubkey = bs58::encode(delegate_bytes).into_string();
    let unrelated_owner = [45u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &delegate_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode([46u8; 32]).into_string();
    let backend = start_mock_backend_with_body(token_account_response(
        &unrelated_owner,
        Some((&delegate_bytes, 1_000)),
    ))
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// The token-account owner still reads its own history. The owned-wallet test
/// above goes through the System Program fallback, so this is the only cover
/// for the token-account path.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_token_account_owner_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner_bytes = [50u8; 32];
    let owner_pubkey = bs58::encode(owner_bytes).into_string();

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &owner_pubkey).await;
    let token = generate_token(user_id, "user");

    // Its own derived address: an arbitrary one reads as an account whose owner
    // was moved with no row recorded, which is served an empty page that a 200
    // alone would not tell apart from this one.
    let ata_pubkey = bs58::encode(untouched_ata_of(&owner_bytes)).into_string();
    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner_bytes, None),
        history_page_for_slots(&[1]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, LEDGER_TIP]])),
        "the owner of an account that never moved reads its history up to the tip"
    );
}

/// Approving a delegate must not cost the owner access to its own history.
/// Fails if the owner-only rejection is checked before the owner field.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_owner_keeps_history_after_delegating() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner_bytes = [52u8; 32];
    let owner_pubkey = bs58::encode(owner_bytes).into_string();
    let unrelated_delegate = [53u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &owner_pubkey).await;
    let token = generate_token(user_id, "user");

    let ata_pubkey = bs58::encode(untouched_ata_of(&owner_bytes)).into_string();
    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner_bytes, Some((&unrelated_delegate, 1_000))),
        history_page_for_slots(&[1]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [ata_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, LEDGER_TIP]])),
        "a delegate on the account must not narrow what its owner reads"
    );
}

/// `getSignaturesForAddress` with an Operator JWT must be proxied for any address.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_operator_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let operator_id = insert_user(&pool, "operator").await;
    let token = generate_token(operator_id, "operator");

    let generic_response = json!({"jsonrpc":"2.0","id":1,"result":[]}).to_string();
    let backend = start_mock_backend_with_body(generic_response).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// A User must not be able to tell the two error codes apart: that difference
/// is what turns an owned destination account into a balance oracle.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_user_gets_uniform_errors() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let pubkey = "So11111111111111111111111111111111111111112";
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, pubkey).await;
    let token = generate_token(user_id, "user");

    // First reply clears the ownership fetch, second is the proxied page.
    let backend =
        start_mock_backend_with_sequence(vec![system_account_response(), history_response()]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let entries = body["result"].as_array().unwrap();
    assert_eq!(
        entries[0]["err"], entries[1]["err"],
        "InsufficientFunds and MintMismatch must reach a User as the same value"
    );
    assert_eq!(
        entries[0]["err"],
        json!({"InstructionError": [0, "GenericError"]})
    );
    assert!(
        entries[2]["err"].is_null(),
        "a landed transaction keeps err: null"
    );
}

/// Taking ownership of a token account must not hand over the history the
/// previous owner made with it. The handoff's own slot goes to neither party.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_excludes_slots_before_a_handoff() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let previous_owner = [1u8; 32];
    let new_owner = [2u8; 32];
    let token_account = [8u8; 32];
    let handoff_slot = 2;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(new_owner).into_string()).await;
    let token = generate_token(user_id, "user");
    insert_owner_change(
        &pool,
        &token_account,
        handoff_slot,
        0,
        handoff_slot as u8,
        &previous_owner,
        &new_owner,
    )
    .await;

    // Ownership fetch shows the account is theirs now, then the proxied page.
    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&new_owner, None),
        history_page_for_slots(&[3]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[handoff_slot + 1, LEDGER_TIP]])),
        "the node must be asked only for what landed after the handoff"
    );
}

/// An account handed away and taken back leaves its owner both of their own
/// windows, and none of the window in between.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_returns_both_windows_of_a_returning_owner() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let original_owner = [1u8; 32];
    let interim_owner = [2u8; 32];
    let token_account = [8u8; 32];

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(original_owner).into_string()).await;
    let token = generate_token(user_id, "user");
    insert_owner_change(
        &pool,
        &token_account,
        2,
        0,
        2,
        &original_owner,
        &interim_owner,
    )
    .await;
    insert_owner_change(
        &pool,
        &token_account,
        4,
        0,
        4,
        &interim_owner,
        &original_owner,
    )
    .await;

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&original_owner, None),
        history_page_for_slots(&[1, 5]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, 1], [5, LEDGER_TIP]])),
        "slot 3 belonged to the interim owner, and slots 2 and 4 are handoffs"
    );
}

/// A ledger that already had blocks when it started recording handoffs cannot
/// vouch for what happened before that. An empty table there means the rows were
/// not being written yet, so the history below the watermark is withheld even
/// from an account with no recorded handoff at all.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_withholds_history_below_the_watermark() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner = [1u8; 32];
    let token_account = untouched_ata_of(&owner);
    let recording_began = 500;
    set_owner_change_watermark(&pool, recording_began).await;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner, None),
        history_page_for_slots(&[600]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[recording_began, LEDGER_TIP]])),
        "slots before recording began cannot be attributed to anyone"
    );
}

/// The tip is how far the chain the gateway read can vouch for. Without one
/// no slot is vouched for, so the page is empty rather than unscoped.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_serves_nothing_without_a_ledger_tip() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;
    sqlx::query("DELETE FROM metadata WHERE key = 'latest_slot'")
        .execute(&pool)
        .await
        .unwrap();

    let owner = [1u8; 32];
    let token_account = untouched_ata_of(&owner);

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner, None),
        history_page_for_slots(&[1]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([])),
        "with no tip there is no slot the chain vouches for"
    );
}

/// The node starts recording one slot past the newest block it had, so until
/// the next block commits the watermark is above the tip and no slot is covered.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_serves_nothing_while_the_watermark_is_past_the_tip() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;
    set_owner_change_watermark(&pool, LEDGER_TIP + 1).await;

    let owner = [1u8; 32];
    let token_account = untouched_ata_of(&owner);

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner, None),
        history_page_for_slots(&[1]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    // The counter is shared by every test in this process, so this relies on
    // being the only test that records no_window.
    let no_window = GATEWAY_HISTORY_SCOPED_TOTAL.with_label_values(&["no_window"]);
    let no_window_before = no_window.get();

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([])),
        "an empty window is served as nothing, not forwarded inverted"
    );
    assert!(
        no_window.get() > no_window_before,
        "an empty scope must be counted as no_window"
    );
}

/// Ownership was checked on bytes read at a slot below the tip. A handoff past
/// that slot that left no row would not show in those bytes, so the scope ends
/// where they were read.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_ends_at_the_slot_ownership_was_checked_at() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner = [1u8; 32];
    let token_account = untouched_ata_of(&owner);
    let fetched_slot = 600;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let mut account = vec![0u8; 165];
    account[32..64].copy_from_slice(&owner);
    let account_response = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": fetched_slot},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [BASE64.encode(&account), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    let (backend, requests) =
        start_recording_mock_backend(vec![account_response, history_page_for_slots(&[1])]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, fetched_slot]])),
        "nothing past the slot the account was read at"
    );
}

/// A read node ahead of the tip vouches for nothing the chain does not, so the
/// scope still ends at the tip.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_still_ends_at_the_tip_when_read_past_it() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner = [1u8; 32];
    let token_account = untouched_ata_of(&owner);
    let fetched_slot = LEDGER_TIP + 500;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let mut account = vec![0u8; 165];
    account[32..64].copy_from_slice(&owner);
    let account_response = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": fetched_slot},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [BASE64.encode(&account), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    let (backend, requests) =
        start_recording_mock_backend(vec![account_response, history_page_for_slots(&[1])]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, LEDGER_TIP]])),
        "the chain vouches for nothing past the tip"
    );
}

/// After a recorded handoff, the current owner's window is open-ended until a
/// cap closes it, and the slot ownership was checked at is one.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_ends_a_handed_on_window_at_the_slot_ownership_was_checked_at(
) {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let previous_owner = [1u8; 32];
    let new_owner = [2u8; 32];
    let token_account = [8u8; 32];
    let handoff_slot = 2;
    let fetched_slot = 600;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(new_owner).into_string()).await;
    let token = generate_token(user_id, "user");
    insert_owner_change(
        &pool,
        &token_account,
        handoff_slot,
        0,
        handoff_slot as u8,
        &previous_owner,
        &new_owner,
    )
    .await;

    let mut account = vec![0u8; 165];
    account[32..64].copy_from_slice(&new_owner);
    let account_response = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "context": {"slot": fetched_slot},
            "value": {
                "lamports": 2_039_280,
                "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                "data": [BASE64.encode(&account), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        }
    })
    .to_string();

    let (backend, requests) =
        start_recording_mock_backend(vec![account_response, history_page_for_slots(&[3])]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[handoff_slot + 1, fetched_slot]])),
        "the current owner's window ends where ownership was checked"
    );
}

/// Two handoffs can land in one slot, and signature bytes say nothing about
/// which ran first. Ordering by them would read this round trip backwards and
/// silently cut the owner off from everything before it.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_same_slot_handoffs_follow_execution_order() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner = [1u8; 32];
    let interim_owner = [2u8; 32];
    let token_account = [8u8; 32];
    let slot = 100;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    // Executed away-then-back, but given signatures that sort the other way.
    insert_owner_change(&pool, &token_account, slot, 0, 0xff, &owner, &interim_owner).await;
    insert_owner_change(&pool, &token_account, slot, 1, 0x11, &interim_owner, &owner).await;

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner, None),
        history_page_for_slots(&[1]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, slot - 1], [slot + 1, LEDGER_TIP]])),
        "the owner handed the account away and took it back, so both sides are theirs"
    );
}

/// Handing an account on is free, and these rows are never deleted, so anyone
/// who holds an account can churn its chain past the gateway's cap and hand it
/// back. The cap bounds how far back the owner reads, so the windows after the
/// churn are still theirs; only what the read did not reach is withheld.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_churned_chain_still_serves_the_newest_windows() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner = [1u8; 32];
    let token_account = [8u8; 32];
    let handback_slot = 66;

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    // The owner hands it on once, it is passed hand to hand past the cap of 64,
    // and the last holder hands it back.
    let mut holder = owner;
    for slot in 1..handback_slot {
        let mut next_holder = [0u8; 32];
        next_holder[0] = slot as u8;
        insert_owner_change(
            &pool,
            &token_account,
            slot,
            0,
            slot as u8,
            &holder,
            &next_holder,
        )
        .await;
        holder = next_holder;
    }
    insert_owner_change(
        &pool,
        &token_account,
        handback_slot,
        0,
        handback_slot as u8,
        &holder,
        &owner,
    )
    .await;

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner, None),
        history_page_for_slots(&[1]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[handback_slot + 1, LEDGER_TIP]])),
        "churn below the cap must not cost the owner the window they hold now"
    );
}

/// An address that never changed hands still ends at the tip read with its
/// chain. Left open, a handoff that landed after that read would be in scope.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_unhandled_account_reads_up_to_the_tip() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();
    init_owner_change_table(&pool).await;

    let owner = [1u8; 32];
    // Its own derived address, so the gateway can tell it was never moved.
    let token_account = untouched_ata_of(&owner);

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(owner).into_string()).await;
    let token = generate_token(user_id, "user");

    let (backend, requests) = start_recording_mock_backend(vec![
        token_account_response(&owner, None),
        history_page_for_slots(&[1, 2, 3]),
    ])
    .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [bs58::encode(token_account).into_string()]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    assert_eq!(
        forwarded_slot_ranges(&requests),
        Some(json!([[0, LEDGER_TIP]])),
        "an address that never changed hands is asked for everything up to the tip"
    );
    let body: serde_json::Value = res.json().await.unwrap();
    assert_eq!(returned_signatures(&body), vec!["sig3", "sig2", "sig1"]);
}

/// An Operator keeps the raw errors, so diagnostics survive the redaction.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signatures_for_address_operator_keeps_raw_errors() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let operator_id = insert_user(&pool, "operator").await;
    let token = generate_token(operator_id, "operator");

    // An Operator skips the ownership fetch, so the page is the only reply.
    let backend = start_mock_backend_with_body(history_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": ["So11111111111111111111111111111111111111112"]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let entries = body["result"].as_array().unwrap();
    assert_eq!(
        entries[0]["err"],
        json!({"InstructionError": [0, {"Custom": 1}]})
    );
    assert_eq!(
        entries[1]["err"],
        json!({"InstructionError": [0, {"Custom": 3}]})
    );
}

/// Redaction follows the DB-resolved role, not the token. A demoted operator is
/// authorized as a User, so it must also lose the raw diagnostics at that moment
/// rather than when its 24h token expires.
#[tokio::test(flavor = "multi_thread")]
async fn test_demoted_operator_loses_raw_errors() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // DB says `user` and the wallet is theirs, so the request is authorized;
    // only the stale token still claims `operator`.
    let pubkey = "So11111111111111111111111111111111111111112";
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, pubkey).await;
    let stale_operator_token = generate_token(user_id, "operator");

    // First reply clears the ownership fetch, second is the proxied page.
    let backend =
        start_mock_backend_with_sequence(vec![system_account_response(), history_response()]).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(&stale_operator_token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignaturesForAddress",
            "params": [pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let entries = body["result"].as_array().unwrap();
    assert_eq!(
        entries[0]["err"], entries[1]["err"],
        "a demoted operator must not tell InsufficientFunds from MintMismatch"
    );
    assert_eq!(
        entries[0]["err"],
        json!({"InstructionError": [0, "GenericError"]})
    );
}

/// `getSignatureStatuses` needs no token at all, and the attacker holds the
/// signature of the probe they submitted, so an anonymous caller must get the
/// same collapsed error a User does. Otherwise the history redaction is just a
/// door next to an open one.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_signature_statuses_anonymous_gets_uniform_errors() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let backend = start_mock_backend_with_body(signature_status_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignatureStatuses",
            "params": [["sig1", "sig2"]]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let entries = body["result"]["value"].as_array().unwrap();
    let marker = json!({"InstructionError": [0, "GenericError"]});
    assert_eq!(
        entries[0]["err"], entries[1]["err"],
        "InsufficientFunds and MintMismatch must be indistinguishable here too"
    );
    assert_eq!(entries[0]["err"], marker);
    assert_eq!(entries[0]["status"]["Err"], marker);
}

/// `getSignatureStatuses` is ungated, so the role check used to be skipped for it
/// entirely and redaction was decided from the JWT's own claim. A demoted operator
/// therefore kept raw errors on the one public method that carries them, until the
/// token expired. The DB is the authority on both methods.
#[tokio::test(flavor = "multi_thread")]
async fn test_demoted_operator_loses_raw_errors_on_ungated_status() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    // DB says `user`; only the stale token still claims `operator`.
    let user_id = insert_user(&pool, "user").await;
    let stale_operator_token = generate_token(user_id, "operator");

    let backend = start_mock_backend_with_body(signature_status_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(&stale_operator_token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignatureStatuses",
            "params": [["sig1", "sig2"]]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let entries = body["result"]["value"].as_array().unwrap();
    let marker = json!({"InstructionError": [0, "GenericError"]});
    assert_eq!(
        entries[0]["err"], entries[1]["err"],
        "a demoted operator must not tell InsufficientFunds from MintMismatch here either"
    );
    assert_eq!(entries[0]["err"], marker);
    assert_eq!(entries[0]["status"]["Err"], marker);
}

/// The operator's confirmation handling routes on the exact error, so the
/// internal listener must hand back what the node said, untouched and with no
/// token presented.
#[tokio::test(flavor = "multi_thread")]
async fn test_internal_listener_keeps_raw_errors_without_a_token() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let backend = start_mock_backend_with_body(signature_status_response()).await;
    let addr = start_internal_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSignatureStatuses",
            "params": [["sig1", "sig2"]]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    let entries = body["result"]["value"].as_array().unwrap();
    assert_eq!(
        entries[0]["err"],
        json!({"InstructionError": [0, {"Custom": 1}]})
    );
    assert_eq!(
        entries[0]["status"]["Err"],
        json!({"InstructionError": [0, {"Custom": 1}]})
    );
}

/// The internal listener carries no RBAC either: the indexer polls `getBlock`,
/// which is operator-only on the public port, and it holds no token.
#[tokio::test(flavor = "multi_thread")]
async fn test_internal_listener_serves_operator_only_methods_untokened() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let backend = start_mock_backend_with_body(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#).await;
    let addr = start_internal_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let res = Client::new()
        .post(format!("http://{}", addr))
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "getBlock", "params": [1]}))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200, "the same call is 401 on the public port");
}

// ── DvP swap escrow ──────────────────────────────────────────────────────────

/// A user whose verified wallet is the SwapDvp's user_a (seller) may read it.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_dvp_user_a_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let wallet_bytes = [31u8; 32];
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(wallet_bytes).into_string()).await;
    let token = generate_token(user_id, "user");

    // wallet sits in user_a; user_b and settlement_authority are unrelated.
    let backend =
        start_mock_backend_with_body(swap_dvp_response(&wallet_bytes, &[32u8; 32], &[33u8; 32]))
            .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    // The queried PDA address is arbitrary: the mock backend returns the swap
    // account regardless, and ownership is decided from its data, not this key.
    let dvp_pubkey = bs58::encode([99u8; 32]).into_string();
    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [dvp_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// A user whose verified wallet is the SwapDvp's user_b (buyer) may read it.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_dvp_user_b_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let wallet_bytes = [34u8; 32];
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(wallet_bytes).into_string()).await;
    let token = generate_token(user_id, "user");

    // wallet sits in user_b; user_a and settlement_authority are unrelated.
    let backend =
        start_mock_backend_with_body(swap_dvp_response(&[35u8; 32], &wallet_bytes, &[36u8; 32]))
            .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let dvp_pubkey = bs58::encode([99u8; 32]).into_string();
    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [dvp_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// A user whose verified wallet is the SwapDvp's settlement_authority may read it.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_dvp_settlement_authority_is_proxied() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let wallet_bytes = [37u8; 32];
    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode(wallet_bytes).into_string()).await;
    let token = generate_token(user_id, "user");

    // wallet sits in settlement_authority; user_a and user_b are unrelated.
    let backend =
        start_mock_backend_with_body(swap_dvp_response(&[38u8; 32], &[39u8; 32], &wallet_bytes))
            .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let dvp_pubkey = bs58::encode([99u8; 32]).into_string();
    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [dvp_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 200);
}

/// A user querying a SwapDvp whose user_a, user_b, and settlement_authority are
/// all unrelated to their wallets must get 403.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_dvp_unowned_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_id = insert_user(&pool, "user").await;
    insert_wallet(&pool, user_id, &bs58::encode([40u8; 32]).into_string()).await;
    let token = generate_token(user_id, "user");

    let backend =
        start_mock_backend_with_body(swap_dvp_response(&[41u8; 32], &[42u8; 32], &[43u8; 32]))
            .await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let dvp_pubkey = bs58::encode([99u8; 32]).into_string();
    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [dvp_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}

/// A user querying a DvP-owned account too small to be a SwapDvp (e.g. the
/// nonce tombstone PDA) must get 403, regardless of their wallets.
#[tokio::test(flavor = "multi_thread")]
async fn test_get_account_info_dvp_undersized_returns_403() {
    let (pool, _url, _container) = start_postgres().await;
    db::init_schema(&pool).await.unwrap();

    let user_id = insert_user(&pool, "user").await;
    let token = generate_token(user_id, "user");

    let backend = start_mock_backend_with_body(dvp_undersized_account_response()).await;
    let addr = start_gateway(
        pool,
        "http://127.0.0.1:1".to_string(),
        format!("http://{}", backend),
    )
    .await;

    let dvp_pubkey = bs58::encode([99u8; 32]).into_string();
    let res = Client::new()
        .post(format!("http://{}", addr))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [dvp_pubkey]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 403);
}
