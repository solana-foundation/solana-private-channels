//! Integration tests for `PostgresDb` methods against a real Postgres via testcontainers.
//!
//! Covers: schema lifecycle, single/batch inserts, pending/lock queries,
//! status updates, checkpoints, mints, reconciliation balances, and withdrawal nonces.
//!
//! Run with: `cd indexer && cargo test --test postgres_db_test -- --test-threads=1`

use bigdecimal::BigDecimal;
use chrono::Utc;
use private_channel_indexer::{
    config::ProgramType,
    error::StorageError,
    metrics::LIVE_STATE_LOCK_LOST,
    operator::sender_lock_key,
    storage::{
        common::amount::TokenAmount,
        common::models::{
            ChannelFence, DbConsumedMint, DbMint, DbMintStatus, DbObservedRelease,
            MintStatusAtSlot, StoredSig,
        },
        common::storage::live_lock::{LiveLockGuard, LiveLockMode, LIVE_STATE_LOCK_KEY},
        common::storage::resync_state::resync_halt_reason,
        common::storage::sender_lock::SenderLockGuard,
        postgres::db::{
            apply_lock_session_keepalives, apply_lock_session_lock_timeout,
            probe_advisory_lock_held, release_advisory_lock, SCHEMA_INIT_LOCK_KEY,
        },
        DbTransaction, PostgresDb, RemintClaim, RequeueOutcome, Storage, TransactionStatus,
        TransactionType,
    },
    PostgresConfig,
};
use sqlx::PgPool;
use std::time::Duration;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio_util::sync::CancellationToken;

// ── Helpers ───────────────────────────────────────────────────────────────────

async fn start_postgres(
) -> Result<(PgPool, Storage, testcontainers::ContainerAsync<Postgres>), Box<dyn std::error::Error>>
{
    let container = Postgres::default()
        .with_db_name("db_test")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await?;

    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let db_url = format!("postgres://postgres:password@{}:{}/db_test", host, port);

    let pool = PgPool::connect(&db_url).await?;
    let storage = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: db_url,
            max_connections: 5,
        })
        .await?,
    );
    storage.init_schema().await?;

    Ok((pool, storage, container))
}

/// The operator claims a deposit only once the escrow checkpoint covers its slot (100 in `make_db_transaction`).
async fn cover_fixture_deposits(storage: &Storage) -> Result<(), Box<dyn std::error::Error>> {
    storage.update_committed_checkpoint("escrow", 100).await?;
    Ok(())
}

fn make_db_transaction(sig: &str, txn_type: TransactionType) -> DbTransaction {
    DbTransaction {
        id: 0,
        signature: sig.to_string(),
        trace_id: format!("trace-{sig}"),
        slot: 100,
        initiator: "initiator".to_string(),
        recipient: "recipient".to_string(),
        mint: "mint_addr".to_string(),
        amount: TokenAmount(1_000),
        memo: None,
        transaction_type: txn_type,
        withdrawal_nonce: None,
        status: TransactionStatus::Pending,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        processed_at: None,
        counterpart_signature: None,
        remint_signatures: None,
        remint_last_valid_block_heights: None,
        pending_remint_deadline_at: None,
        finality_check_attempts: 0,
        recovery_requeue_attempts: 0,
        instruction_index: 0,
        inner_index: None,
        landed_remint_signature: None,
        release_refused_on_chain: false,
        confidential: false,
        not_before: None,
        wait_started_at: None,
        confidential_undecrypted: false,
        confidential_raw: None,
    }
}

// ── 1. Schema lifecycle ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn init_schema_tables_exist() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, _storage, _pg) = start_postgres().await?;

    let tables: Vec<(String,)> = sqlx::query_as(
        "SELECT table_name::text FROM information_schema.tables
         WHERE table_schema = 'public' AND table_name IN ('transactions', 'indexer_state', 'mints')
         ORDER BY table_name",
    )
    .fetch_all(&pool)
    .await?;

    let names: Vec<&str> = tables.iter().map(|(n,)| n.as_str()).collect();
    assert_eq!(names, vec!["indexer_state", "mints", "transactions"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn init_schema_idempotent() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    // Second call should not error
    storage.init_schema().await?;
    Ok(())
}

/// Every component inits the shared schema on boot, so concurrent inits must all succeed.
#[tokio::test(flavor = "multi_thread")]
async fn init_schema_concurrent() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, _storage, pg) = start_postgres().await?;
    let db_url = format!(
        "postgres://postgres:password@{}:{}/db_test",
        pg.get_host().await?,
        pg.get_host_port_ipv4(5432).await?
    );

    for _ in 0..5 {
        let mut inits = Vec::new();
        for _ in 0..8 {
            let db_url = db_url.clone();
            inits.push(tokio::spawn(async move {
                let db = PostgresDb::new(&PostgresConfig {
                    database_url: db_url,
                    max_connections: 2,
                })
                .await?;
                Storage::Postgres(db).init_schema().await
            }));
        }
        for init in inits {
            init.await??;
        }
    }

    let (triggers,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*)::bigint FROM pg_trigger WHERE tgname = 'trigger_assign_withdrawal_nonce'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(triggers, 1);
    Ok(())
}

/// A reboot must leave the nonce trigger in place. Dropping and recreating it opens a
/// window where live workers insert withdrawals with no nonce.
#[tokio::test(flavor = "multi_thread")]
async fn init_schema_keeps_the_nonce_trigger() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let trigger_oid_sql = "SELECT oid::bigint FROM pg_trigger \
        WHERE tgname = 'trigger_assign_withdrawal_nonce' AND tgrelid = 'transactions'::regclass";

    let (before,): (i64,) = sqlx::query_as(trigger_oid_sql).fetch_one(&pool).await?;
    storage.init_schema().await?;
    let (after,): (i64,) = sqlx::query_as(trigger_oid_sql).fetch_one(&pool).await?;

    assert_eq!(
        before, after,
        "init_schema must not recreate the nonce trigger"
    );
    Ok(())
}

/// A session stuck holding the init lock must fail boot, not hang it.
#[tokio::test(flavor = "multi_thread")]
async fn init_schema_fails_when_lock_is_held() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut holder = pool.acquire().await?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(SCHEMA_INIT_LOCK_KEY)
        .execute(&mut *holder)
        .await?;

    let result = tokio::time::timeout(Duration::from_secs(90), storage.init_schema())
        .await
        .expect("init_schema hung on a held lock");
    let err = result.expect_err("init_schema must fail while the lock is held");
    let StorageError::QueryFailed(err) = err else {
        panic!("expected a query error, got {err}");
    };
    let code = err.as_database_error().and_then(|e| e.code());
    assert_eq!(code.as_deref(), Some("55P03"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_tables_then_reinit() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_consumed_mints(&[DbConsumedMint {
            source_event_id: "event".to_string(),
            signature: "sig".to_string(),
            kind: "deposit".to_string(),
            mint: "mint".to_string(),
            recipient_ata: "ata".to_string(),
            token_program: "token".to_string(),
            amount: TokenAmount(1),
        }])
        .await?;
    sqlx::query(
        "INSERT INTO mint_status_history
             (mint_address, status, effective_slot, transaction_index, instruction_index, signature)
         VALUES ('mint', 'allowed', 1, 0, 0, 'sig')",
    )
    .execute(&pool)
    .await?;

    storage.drop_tables().await?;

    // Tables gone
    let count: (i64,) = sqlx::query_as(
        "SELECT COUNT(*)::bigint FROM information_schema.tables
         WHERE table_schema = 'public'
           AND table_name IN ('transactions', 'indexer_state', 'mints', 'resync_state')",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(count.0, 0);

    // Re-init works
    storage.init_schema().await?;

    let count2: (i64,) = sqlx::query_as(
        "SELECT COUNT(*)::bigint FROM information_schema.tables
         WHERE table_schema = 'public' AND table_name IN ('transactions', 'indexer_state', 'mints')",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(count2.0, 3);

    // A full reset leaves no row a later boot would load again.
    assert!(storage.get_consumed_mints().await?.is_empty());
    let history: (i64,) = sqlx::query_as("SELECT COUNT(*)::bigint FROM mint_status_history")
        .fetch_one(&pool)
        .await?;
    assert_eq!(history.0, 0);
    Ok(())
}

/// A database created before this change has `amount BIGINT`. init_schema must
/// widen it to NUMERIC(20,0) in place, after which a value above i64::MAX (which
/// BIGINT could not hold) round-trips through the TokenAmount decode path.
#[tokio::test(flavor = "multi_thread")]
async fn init_schema_widens_legacy_bigint_amount_column() -> Result<(), Box<dyn std::error::Error>>
{
    let container = Postgres::default()
        .with_db_name("db_test")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await?;
    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let db_url = format!("postgres://postgres:password@{}:{}/db_test", host, port);
    let pool = PgPool::connect(&db_url).await?;

    // Stand up the pre-change shape: the base transactions table with a BIGINT
    // amount (newer columns are added by init_schema's ALTER migrations).
    sqlx::query(
        "CREATE TYPE transaction_status AS ENUM ('pending', 'processing', 'completed', 'failed')",
    )
    .execute(&pool)
    .await?;
    sqlx::query("CREATE TYPE transaction_type AS ENUM ('deposit', 'withdrawal')")
        .execute(&pool)
        .await?;
    sqlx::query(
        r#"
        CREATE TABLE transactions (
            id BIGSERIAL PRIMARY KEY,
            signature TEXT NOT NULL UNIQUE,
            slot BIGINT NOT NULL,
            initiator TEXT NOT NULL,
            recipient TEXT NOT NULL,
            mint TEXT NOT NULL,
            amount BIGINT NOT NULL,
            memo TEXT,
            status transaction_status NOT NULL DEFAULT 'pending',
            transaction_type transaction_type NOT NULL,
            withdrawal_nonce BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            processed_at TIMESTAMPTZ,
            counterpart_signature TEXT
        );
        "#,
    )
    .execute(&pool)
    .await?;

    let storage = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: db_url,
            max_connections: 5,
        })
        .await?,
    );
    storage.init_schema().await?;

    // The column type must now be numeric, not bigint.
    let (data_type,): (String,) = sqlx::query_as(
        "SELECT data_type::text FROM information_schema.columns
         WHERE table_name = 'transactions' AND column_name = 'amount'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(data_type, "numeric", "amount must be widened to NUMERIC");

    // A value BIGINT could never have stored must now round-trip exactly.
    let big = TokenAmount(i64::MAX as u64 + 1);
    let mut txn = make_db_transaction("legacy_big", TransactionType::Deposit);
    txn.amount = big;
    let id = storage.insert_db_transaction(&txn).await?;
    let (got,): (TokenAmount,) = sqlx::query_as("SELECT amount FROM transactions WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(got, big);
    Ok(())
}

/// An older database still has `observed_releases.amount BIGINT`, which cannot hold a
/// release past i64::MAX. init_schema must widen it in place without touching the
/// amounts already recorded.
#[tokio::test(flavor = "multi_thread")]
async fn init_schema_widens_legacy_bigint_observed_release_amount(
) -> Result<(), Box<dyn std::error::Error>> {
    let container = Postgres::default()
        .with_db_name("db_test")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await?;
    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let db_url = format!("postgres://postgres:password@{}:{}/db_test", host, port);
    let pool = PgPool::connect(&db_url).await?;

    sqlx::query(
        r#"
        CREATE TABLE observed_releases (
            withdrawal_nonce BIGINT PRIMARY KEY,
            signature TEXT NOT NULL,
            slot BIGINT NOT NULL,
            amount BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        "#,
    )
    .execute(&pool)
    .await?;
    let legacy_nonce: u64 = 1;
    let legacy_amount: u64 = 500;
    sqlx::query(
        "INSERT INTO observed_releases (withdrawal_nonce, signature, slot, amount)
         VALUES ($1, 'legacy_release', 100, $2)",
    )
    .bind(legacy_nonce as i64)
    .bind(legacy_amount as i64)
    .execute(&pool)
    .await?;

    let storage = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: db_url,
            max_connections: 5,
        })
        .await?,
    );
    storage.init_schema().await?;

    let (data_type,): (String,) = sqlx::query_as(
        "SELECT data_type::text FROM information_schema.columns
         WHERE table_name = 'observed_releases' AND column_name = 'amount'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(data_type, "numeric", "amount must be widened to NUMERIC");

    let legacy = storage
        .get_observed_release(legacy_nonce)
        .await?
        .ok_or("legacy release missing after widening")?;
    assert_eq!(legacy.amount, Some(TokenAmount(legacy_amount)));

    let large_nonce: u64 = 2;
    storage
        .insert_observed_releases_batch(&[DbObservedRelease {
            withdrawal_nonce: large_nonce as i64,
            signature: "large_release".to_string(),
            slot: 101,
            amount: Some(TokenAmount(u64::MAX)),
        }])
        .await?;
    let large = storage
        .get_observed_release(large_nonce)
        .await?
        .ok_or("large release missing")?;
    assert_eq!(large.amount, Some(TokenAmount(u64::MAX)));
    Ok(())
}

// ── 2. Single transaction insert ─────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn insert_transaction_returns_id() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("sig_1", TransactionType::Deposit);

    let id = storage.insert_db_transaction(&txn).await?;
    assert!(id > 0);

    // Readable back; amount is NUMERIC and decodes through the TokenAmount seam.
    let row: (String, TokenAmount) =
        sqlx::query_as("SELECT signature, amount FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(row.0, "sig_1");
    assert_eq!(row.1, TokenAmount(1_000));
    Ok(())
}

/// A deposit and a withdrawal of `i64::MAX + 1` (a value BIGINT would have
/// wrapped to a negative i64) must round-trip through NUMERIC bit-for-bit, both
/// when read back as the raw column and through the DbTransaction FromRow path.
#[tokio::test(flavor = "multi_thread")]
async fn amount_above_i64_max_round_trips_exactly() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let big = i64::MAX as u64 + 1;

    let mut deposit = make_db_transaction("big_deposit", TransactionType::Deposit);
    deposit.amount = TokenAmount(big);
    let mut withdrawal = make_db_transaction("big_withdrawal", TransactionType::Withdrawal);
    withdrawal.amount = TokenAmount(big);

    let deposit_id = storage.insert_db_transaction(&deposit).await?;
    let withdrawal_id = storage.insert_db_transaction(&withdrawal).await?;

    for id in [deposit_id, withdrawal_id] {
        let row: (TokenAmount,) = sqlx::query_as("SELECT amount FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
        assert_eq!(
            row.0,
            TokenAmount(big),
            "raw column must preserve the full u64"
        );
    }

    let fetched = storage
        .get_pending_db_transactions(TransactionType::Deposit, 10)
        .await?;
    let got = fetched
        .iter()
        .find(|t| t.signature == "big_deposit")
        .expect("deposit row");
    assert_eq!(
        got.amount,
        TokenAmount(big),
        "FromRow must preserve the full u64"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_transaction_duplicate_returns_same_id() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("dup_sig", TransactionType::Deposit);

    let id1 = storage.insert_db_transaction(&txn).await?;
    let id2 = storage.insert_db_transaction(&txn).await?;
    assert_eq!(id1, id2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_withdrawal_auto_assigns_nonce() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("withdrawal_1", TransactionType::Withdrawal);

    let id = storage.insert_db_transaction(&txn).await?;

    let nonce: (Option<i64>,) =
        sqlx::query_as("SELECT withdrawal_nonce FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert!(nonce.0.is_some(), "withdrawal should have a nonce assigned");
    Ok(())
}

// ── 3. Batch insert ──────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn batch_insert_empty() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let ids = storage.insert_db_transactions_batch(&[]).await?;
    assert!(ids.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_insert_three() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let txns = vec![
        make_db_transaction("b1", TransactionType::Deposit),
        make_db_transaction("b2", TransactionType::Deposit),
        make_db_transaction("b3", TransactionType::Deposit),
    ];
    let ids = storage.insert_db_transactions_batch(&txns).await?;
    assert_eq!(ids.len(), 3);
    // All unique
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_insert_with_duplicate() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    // Pre-insert one
    let existing = make_db_transaction("dup_batch", TransactionType::Deposit);
    let pre_id = storage.insert_db_transaction(&existing).await?;

    let txns = vec![
        make_db_transaction("dup_batch", TransactionType::Deposit), // duplicate
        make_db_transaction("new_batch", TransactionType::Deposit),
    ];
    let ids = storage.insert_db_transactions_batch(&txns).await?;
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], pre_id, "duplicate should return existing id");
    assert_ne!(ids[1], pre_id, "new should get a different id");
    Ok(())
}

// ── 4. Get pending / lock ────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn get_pending_withdrawals_filters_correctly() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    // Insert pending withdrawal
    let w = make_db_transaction("pending_w", TransactionType::Withdrawal);
    storage.insert_db_transaction(&w).await?;

    // Insert pending deposit (should not appear)
    let d = make_db_transaction("pending_d", TransactionType::Deposit);
    storage.insert_db_transaction(&d).await?;

    // Insert completed withdrawal (should not appear)
    let cw = make_db_transaction("completed_w", TransactionType::Withdrawal);
    let cw_id = storage.insert_db_transaction(&cw).await?;
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(cw_id)
        .execute(&pool)
        .await?;

    let pending = storage
        .get_pending_db_transactions(TransactionType::Withdrawal, 100)
        .await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].signature, "pending_w");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn get_pending_empty() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let pending = storage
        .get_pending_db_transactions(TransactionType::Withdrawal, 100)
        .await?;
    assert!(pending.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lock_pending_sets_processing() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    let txn = make_db_transaction("lock_me", TransactionType::Withdrawal);
    storage.insert_db_transaction(&txn).await?;

    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    assert_eq!(locked.len(), 1);
    assert_eq!(locked[0].signature, "lock_me");
    // Status returned is the pre-update value (Pending) but DB has Processing

    // Second lock call should be empty (already Processing)
    let locked2 = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    assert!(locked2.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lock_pending_second_call_empty() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    cover_fixture_deposits(&storage).await?;
    let txn = make_db_transaction("lock2", TransactionType::Deposit);
    storage.insert_db_transaction(&txn).await?;

    let first = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert_eq!(first.len(), 1, "the first call claims the deposit");
    assert_eq!(first[0].signature, "lock2");
    let second = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert!(second.is_empty());
    Ok(())
}

/// A deposit above the escrow checkpoint stays Pending until the checkpoint covers its
/// slot, so the mint gate never reads a history that a gap repair has not finished.
#[tokio::test(flavor = "multi_thread")]
async fn deposit_claim_waits_for_escrow_checkpoint() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut txn = make_db_transaction("dep_106", TransactionType::Deposit);
    txn.slot = 106;
    let id = storage.insert_db_transaction(&txn).await?;

    storage.update_committed_checkpoint("escrow", 105).await?;
    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert!(
        locked.is_empty(),
        "a deposit above the checkpoint is not claimed"
    );
    assert_eq!(status_of(&pool, id).await, "pending");

    storage.update_committed_checkpoint("escrow", 106).await?;
    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert_eq!(locked.len(), 1, "a covered deposit is claimed");
    assert_eq!(locked[0].id, id);
    Ok(())
}

/// Without an escrow checkpoint nothing proves the history is complete, so no deposit is
/// claimed; a checkpoint row with no slot yet and another program's checkpoint count as none.
#[tokio::test(flavor = "multi_thread")]
async fn deposit_claim_needs_an_escrow_checkpoint() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_db_transaction(&make_db_transaction("dep_nocp", TransactionType::Deposit))
        .await?;

    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert!(locked.is_empty(), "no checkpoint row claims nothing");

    storage
        .update_committed_checkpoint("withdraw", 1_000)
        .await?;
    sqlx::query(
        "INSERT INTO indexer_state (program_type, last_committed_slot) VALUES ('escrow', NULL)",
    )
    .execute(&pool)
    .await?;
    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert!(
        locked.is_empty(),
        "a NULL escrow slot or a withdraw checkpoint claims nothing"
    );
    Ok(())
}

/// The checkpoint gate is deposit-only: a withdrawal far above any checkpoint is still claimed.
#[tokio::test(flavor = "multi_thread")]
async fn withdrawal_claim_ignores_escrow_checkpoint() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let mut txn = make_db_transaction("wd_far", TransactionType::Withdrawal);
    txn.slot = 1_000_000;
    storage.insert_db_transaction(&txn).await?;
    storage.update_committed_checkpoint("escrow", 1).await?;

    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    assert_eq!(
        locked.len(),
        1,
        "withdrawals are not gated by the checkpoint"
    );
    Ok(())
}

/// Uncovered deposits are skipped, not locked, so they never use up the batch and a
/// covered deposit behind them is still claimed.
#[tokio::test(flavor = "multi_thread")]
async fn uncovered_deposits_do_not_fill_the_batch() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    for i in 0..3 {
        let mut txn = make_db_transaction(&format!("dep_live_{i}"), TransactionType::Deposit);
        txn.slot = 200;
        storage.insert_db_transaction(&txn).await?;
    }
    let mut old = make_db_transaction("dep_old", TransactionType::Deposit);
    old.slot = 90;
    let old_id = storage.insert_db_transaction(&old).await?;
    storage.update_committed_checkpoint("escrow", 100).await?;

    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 1)
        .await?;
    let ids: Vec<i64> = locked.iter().map(|txn| txn.id).collect();
    assert_eq!(
        ids,
        vec![old_id],
        "the covered deposit is claimed past the newer ones"
    );
    Ok(())
}

/// Bitmap bits are independent, so an unresolved lower nonce must not withhold
/// higher ones. This pins the rejection of the SMT-era dequeue frontier: a
/// frontier would be a liveness cost here, not a safety property.
#[tokio::test(flavor = "multi_thread")]
async fn withdrawal_dequeue_ignores_lower_active_nonces() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;

    // Sequential inserts get sequential nonces (0, 1, 2) from the trigger.
    let w0 = storage
        .insert_db_transaction(&make_db_transaction("w0", TransactionType::Withdrawal))
        .await?;
    let w1 = storage
        .insert_db_transaction(&make_db_transaction("w1", TransactionType::Withdrawal))
        .await?;
    let w2 = storage
        .insert_db_transaction(&make_db_transaction("w2", TransactionType::Withdrawal))
        .await?;

    // Park the middle nonce: an active, non-Pending lower nonce.
    sqlx::query("UPDATE transactions SET status = 'parked' WHERE id = $1")
        .bind(w1)
        .execute(&pool)
        .await?;

    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    let ids: Vec<i64> = locked.iter().map(|txn| txn.id).collect();
    assert_eq!(
        ids,
        vec![w0, w2],
        "a parked lower nonce must not hold back a higher pending one"
    );

    Ok(())
}

// ── 5. Get all transactions ──────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn get_all_transactions_returns_all_statuses() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    // Insert two deposits with different statuses
    let d1 = make_db_transaction("all_d1", TransactionType::Deposit);
    let d1_id = storage.insert_db_transaction(&d1).await?;
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(d1_id)
        .execute(&pool)
        .await?;

    let d2 = make_db_transaction("all_d2", TransactionType::Deposit);
    storage.insert_db_transaction(&d2).await?; // stays pending

    let all = storage
        .get_all_db_transactions(TransactionType::Deposit, 100)
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e })?;
    assert_eq!(all.len(), 2);
    Ok(())
}

// ── 6. Update status ─────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn update_transaction_status_updates_fields() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let txn = make_db_transaction("upd_status", TransactionType::Deposit);
    let id = storage.insert_db_transaction(&txn).await?;

    // Production lifecycle: fetcher must flip to `processing` first.
    sqlx::query("UPDATE transactions SET status = 'processing'::transaction_status WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    let now = Utc::now();
    let written = storage
        .update_transaction_status(
            id,
            TransactionStatus::Completed,
            Some("counter_sig".to_string()),
            now,
            None,
        )
        .await?;
    assert!(
        written,
        "row was in Processing, terminal write should report Ok(true)"
    );

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT status::text, counterpart_signature FROM transactions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.0, "completed");
    assert_eq!(row.1.as_deref(), Some("counter_sig"));
    Ok(())
}

// ── 7. Checkpoints ───────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_no_row_returns_none() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let cp = storage.get_committed_checkpoint("test_program").await?;
    assert!(cp.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_upsert_and_get() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    storage
        .update_committed_checkpoint("test_program", 42)
        .await?;
    let cp = storage.get_committed_checkpoint("test_program").await?;
    assert_eq!(cp, Some(42));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_update_higher_slot() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    storage.update_committed_checkpoint("prog", 10).await?;
    storage.update_committed_checkpoint("prog", 99).await?;

    let cp = storage.get_committed_checkpoint("prog").await?;
    assert_eq!(cp, Some(99));
    Ok(())
}

/// Monotonic guard: lower slot never overwrites a higher one.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_update_lower_slot_is_noop() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    storage.update_committed_checkpoint("prog", 500).await?;
    storage.update_committed_checkpoint("prog", 100).await?;

    let cp = storage.get_committed_checkpoint("prog").await?;
    assert_eq!(
        cp,
        Some(500),
        "lower-slot write must not regress the persisted checkpoint"
    );
    Ok(())
}

// ── 8. Mint operations ───────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn upsert_mints_empty_ok() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    storage.upsert_mints_batch(&[]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn upsert_and_get_mints() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    let fee_a = TokenAmount(1_000);
    let fee_b = TokenAmount(2_500);
    let m1 = DbMint::new("mint_a".to_string(), 6, "TokenkegQ".to_string(), fee_a);
    let m2 = DbMint::new("mint_b".to_string(), 9, "TokenzQdB".to_string(), fee_b);
    storage.upsert_mints_batch(&[m1, m2]).await?;

    let got_a = storage.get_mint("mint_a").await?.unwrap();
    assert_eq!(got_a.decimals, 6);
    assert_eq!(got_a.withdraw_fee, fee_a);

    let got_b = storage.get_mint("mint_b").await?.unwrap();
    assert_eq!(got_b.decimals, 9);
    assert_eq!(got_b.withdraw_fee, fee_b);

    // Missing mint
    let got_c = storage.get_mint("mint_c").await?;
    assert!(got_c.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn upsert_mint_updates_decimals() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    let m = DbMint {
        allow_mint_slot: 100,
        ..DbMint::new(
            "mint_upd".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )
    };
    storage.upsert_mints_batch(&[m]).await?;

    // Upsert with new decimals from a newer slot
    let m2 = DbMint {
        allow_mint_slot: 106,
        ..DbMint::new(
            "mint_upd".to_string(),
            9,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )
    };
    storage.upsert_mints_batch(&[m2]).await?;

    let got = storage.get_mint("mint_upd").await?.unwrap();
    assert_eq!(got.decimals, 9);
    Ok(())
}

/// A backfill or resync can write an older AllowMint after a newer one. The fee,
/// minimum and flag follow the AllowMint's slot, not the order the rows were written in.
#[tokio::test(flavor = "multi_thread")]
async fn upsert_mint_withdraw_config_ignores_an_older_allow_mint(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let mint = "mint_allow_mint_slot";

    let newer_fee = TokenAmount(10_000);
    let newer_min_withdraw_amount = TokenAmount(50_000);
    storage
        .upsert_mints_batch(&[DbMint {
            min_withdraw_amount: newer_min_withdraw_amount,
            confidential_only: true,
            allow_mint_slot: 100,
            ..DbMint::new(mint.to_string(), 6, "TokenkegQ".to_string(), newer_fee)
        }])
        .await?;

    // The replayed older AllowMint leaves the newer values and their slot alone.
    storage
        .upsert_mints_batch(&[DbMint {
            min_withdraw_amount: TokenAmount(1),
            allow_mint_slot: 90,
            ..DbMint::new(mint.to_string(), 6, "TokenkegQ".to_string(), TokenAmount(1))
        }])
        .await?;
    let got = storage.get_mint(mint).await?.unwrap();
    assert_eq!(got.withdraw_fee, newer_fee);
    assert_eq!(got.min_withdraw_amount, newer_min_withdraw_amount);
    assert!(got.confidential_only);
    assert_eq!(got.allow_mint_slot, 100);

    // A later AllowMint still reprices both.
    let repriced_fee = TokenAmount(20_000);
    let repriced_min_withdraw_amount = TokenAmount(70_000);
    storage
        .upsert_mints_batch(&[DbMint {
            min_withdraw_amount: repriced_min_withdraw_amount,
            allow_mint_slot: 110,
            ..DbMint::new(mint.to_string(), 6, "TokenkegQ".to_string(), repriced_fee)
        }])
        .await?;
    let got = storage.get_mint(mint).await?.unwrap();
    assert_eq!(got.withdraw_fee, repriced_fee);
    assert_eq!(got.min_withdraw_amount, repriced_min_withdraw_amount);
    assert!(!got.confidential_only);
    assert_eq!(got.allow_mint_slot, 110);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn upsert_mint_profile_ignores_older_allow_mint() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let live_slot = 106;

    let live = DbMint {
        allow_mint_slot: live_slot,
        ..DbMint::new(
            "mint_live".to_string(),
            9,
            "TokenzQdB".to_string(),
            TokenAmount(1),
        )
    };
    storage.upsert_mints_batch(&[live]).await?;

    // A gap repair delivering the older AllowMint after the live one.
    let repaired = DbMint {
        allow_mint_slot: 103,
        ..DbMint::new(
            "mint_live".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )
    };
    storage.upsert_mints_batch(&[repaired]).await?;

    let got = storage.get_mint("mint_live").await?.unwrap();
    assert_eq!(got.decimals, 9);
    assert_eq!(got.token_program, "TokenzQdB");
    assert_eq!(got.allow_mint_slot, live_slot);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn upsert_mint_same_slot_later_profile_wins() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let slot = 106;

    // A close and recreate between two AllowMints in one slot, in block order.
    let first = DbMint {
        allow_mint_slot: slot,
        ..DbMint::new(
            "mint_same".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )
    };
    let second = DbMint {
        allow_mint_slot: slot,
        ..DbMint::new(
            "mint_same".to_string(),
            9,
            "TokenzQdB".to_string(),
            TokenAmount(1),
        )
    };
    storage.upsert_mints_batch(&[first, second]).await?;

    let got = storage.get_mint("mint_same").await?.unwrap();
    assert_eq!(got.decimals, 9);
    assert_eq!(got.token_program, "TokenzQdB");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_mint_status_mirrors_history_against_postgres(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    storage
        .upsert_mints_batch(&[DbMint::new(
            "sm".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )])
        .await?;
    assert_eq!(storage.get_mint("sm").await?.unwrap().status, "allowed");

    // allowed@10 then blocked@20 → mirror resolves to the latest (blocked),
    // metadata untouched.
    storage
        .insert_mint_statuses_batch(&[
            mk_status("sm", "allowed", 10, "sig-a"),
            mk_status("sm", "blocked", 20, "sig-b"),
        ])
        .await?;
    storage.sync_mint_status(&["sm".to_string()]).await?;
    let got = storage.get_mint("sm").await?.unwrap();
    assert_eq!(got.status, "blocked");
    assert_eq!(got.decimals, 6);
    assert_eq!(got.token_program, "TokenkegQ");

    // Re-allow at a later slot → mirror flips back.
    storage
        .insert_mint_statuses_batch(&[mk_status("sm", "allowed", 30, "sig-c")])
        .await?;
    storage.sync_mint_status(&["sm".to_string()]).await?;
    assert_eq!(storage.get_mint("sm").await?.unwrap().status, "allowed");

    // Re-running the upsert (slot replay) must not clobber a later block: block
    // it again, re-upsert, and confirm the mirror still reflects history.
    storage
        .insert_mint_statuses_batch(&[mk_status("sm", "blocked", 40, "sig-d")])
        .await?;
    storage.sync_mint_status(&["sm".to_string()]).await?;
    storage
        .upsert_mints_batch(&[DbMint::new(
            "sm".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )])
        .await?;
    assert_eq!(
        storage.get_mint("sm").await?.unwrap().status,
        "blocked",
        "upsert (re-allow ingest / replay) must not touch status"
    );

    // Syncing a mint with no row is a no-op (no error).
    storage
        .sync_mint_status(&["no_such_mint".to_string()])
        .await?;
    Ok(())
}

// ── 9. Reconciliation balance ────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn reconciliation_balance_counts_correctly() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let mint = "recon_mint";
    let tp = "TokenkegQ";
    storage
        .upsert_mints_batch(&[DbMint::new(
            mint.to_string(),
            6,
            tp.to_string(),
            TokenAmount(1),
        )])
        .await?;

    // Pending deposit (ALL deposits count for reconciliation)
    let mut d1 = make_db_transaction("recon_d1", TransactionType::Deposit);
    d1.mint = mint.to_string();
    d1.amount = TokenAmount(500);
    storage.insert_db_transaction(&d1).await?;

    // Completed deposit
    let mut d2 = make_db_transaction("recon_d2", TransactionType::Deposit);
    d2.mint = mint.to_string();
    d2.amount = TokenAmount(300);
    let d2_id = storage.insert_db_transaction(&d2).await?;
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(d2_id)
        .execute(&pool)
        .await?;

    // Released withdrawal: only a release the indexer observed counts
    let mut w1 = make_db_transaction("recon_w1", TransactionType::Withdrawal);
    w1.mint = mint.to_string();
    w1.amount = TokenAmount(100);
    let w1_id = storage.insert_db_transaction(&w1).await?;
    let w1_nonce: i64 = sqlx::query_scalar(
        "UPDATE transactions SET status = 'completed' WHERE id = $1 RETURNING withdrawal_nonce",
    )
    .bind(w1_id)
    .fetch_one(&pool)
    .await?;
    storage
        .insert_observed_releases_batch(&[DbObservedRelease {
            withdrawal_nonce: w1_nonce,
            signature: "recon_w1_release".to_string(),
            slot: 100,
            amount: None,
        }])
        .await?;

    // Pending withdrawal with no release (should NOT count)
    let mut w2 = make_db_transaction("recon_w2", TransactionType::Withdrawal);
    w2.mint = mint.to_string();
    w2.amount = TokenAmount(9999);
    storage.insert_db_transaction(&w2).await?;

    // A later deposit, above the bound the assertions below use.
    let mut d3 = make_db_transaction("recon_d3", TransactionType::Deposit);
    d3.mint = mint.to_string();
    d3.amount = TokenAmount(700);
    d3.slot = 200;
    storage.insert_db_transaction(&d3).await?;

    let balances = storage
        .get_mint_balances_for_reconciliation(u64::MAX)
        .await?;
    assert_eq!(balances.len(), 1);
    // Deposits: 500 (pending) + 300 (completed) + 700 (later slot) = 1500 (all statuses)
    assert_eq!(balances[0].total_deposits, BigDecimal::from(1500u64));
    // Withdrawals: only the released one = 100
    assert_eq!(balances[0].total_withdrawals, BigDecimal::from(100u64));

    // Bounded at the earlier rows' slot: the later deposit is excluded, the release at 100 counts.
    let at_100 = storage.get_mint_balances_for_reconciliation(100).await?;
    assert_eq!(at_100[0].total_deposits, BigDecimal::from(800u64));
    assert_eq!(at_100[0].total_withdrawals, BigDecimal::from(100u64));

    // Below every row: the mint must still be reported, at zero. If the bound moved to a
    // WHERE clause the mint would vanish here and drop out of the comparison entirely.
    let at_99 = storage.get_mint_balances_for_reconciliation(99).await?;
    assert_eq!(
        at_99.len(),
        1,
        "a mint with no rows in range must still appear"
    );
    assert_eq!(at_99[0].total_deposits, BigDecimal::from(0u64));
    assert_eq!(at_99[0].total_withdrawals, BigDecimal::from(0u64));
    Ok(())
}

// ── 10. Withdrawal nonces ────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn completed_withdrawal_nonces_in_range() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    // Insert 3 withdrawals (auto-nonces: 0, 1, 2)
    for i in 0..3 {
        let w = make_db_transaction(&format!("wnonce_{i}"), TransactionType::Withdrawal);
        let wid = storage.insert_db_transaction(&w).await?;
        if i < 2 {
            // Complete first two
            sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
                .bind(wid)
                .execute(&pool)
                .await?;
        }
    }

    let nonces = storage.get_completed_withdrawal_nonces(0, 10).await?;
    assert_eq!(nonces.len(), 2);
    // third withdrawal (nonce=2) is still pending, should not appear
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_withdrawal_nonces_empty() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let nonces = storage.get_completed_withdrawal_nonces(0, 100).await?;
    assert!(nonces.is_empty());
    Ok(())
}

// ── unreleased withdrawal nonce bounds ───────────────────────────────────────

/// Insert a withdrawal, then force its status and nonce to exactly what the
/// case under test needs. Both are set directly because the insert trigger picks
/// the nonce and every row starts `pending`.
async fn seed_withdrawal(
    pool: &PgPool,
    storage: &Storage,
    tag: &str,
    nonce: i64,
    status: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let row = make_db_transaction(tag, TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&row).await?;
    sqlx::query(
        "UPDATE transactions SET status = $2::transaction_status, withdrawal_nonce = $3,
         landed_remint_signature = $4 WHERE id = $1",
    )
    .bind(id)
    .bind(status)
    .bind(nonce)
    .bind(landed_remint_for(status))
    .execute(pool)
    .await?;
    Ok(())
}

/// The split the rotation gate depends on: a released or written-off nonce can
/// never need its window again, everything else still might.
#[tokio::test(flavor = "multi_thread")]
async fn unreleased_nonce_bounds_counts_live_and_ignores_terminal(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let live = [
        "pending",
        "processing",
        "parked",
        "pending_remint",
        "manual_review",
    ];
    // Nonces are chosen well above whatever the insert trigger hands out, since
    // the column is uniquely indexed and the trigger numbers rows from zero.
    for (offset, status) in live.iter().enumerate() {
        seed_withdrawal(&pool, &storage, status, 1_010 + offset as i64, status).await?;
    }
    // Terminal rows sit on both sides of the live range, so including any of
    // them by mistake would move a bound and fail this.
    for (offset, status) in ["completed", "failed", "failed_reminted"]
        .iter()
        .enumerate()
    {
        seed_withdrawal(&pool, &storage, status, 1_000 + offset as i64, status).await?;
        seed_withdrawal(
            &pool,
            &storage,
            &format!("{status}_high"),
            1_100 + offset as i64,
            status,
        )
        .await?;
    }

    assert_eq!(
        storage.unreleased_withdrawal_nonce_bounds(0).await?,
        Some((1_010, 1_014)),
        "bounds must span the live withdrawals and nothing else"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unreleased_nonce_bounds_ignores_deposits_and_null_nonces(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let deposit = make_db_transaction("dep", TransactionType::Deposit);
    storage.insert_db_transaction(&deposit).await?;

    let orphan = make_db_transaction("null_nonce", TransactionType::Withdrawal);
    let orphan_id = storage.insert_db_transaction(&orphan).await?;
    sqlx::query("UPDATE transactions SET withdrawal_nonce = NULL WHERE id = $1")
        .bind(orphan_id)
        .execute(&pool)
        .await?;

    assert_eq!(
        storage.unreleased_withdrawal_nonce_bounds(0).await?,
        None,
        "neither a deposit nor a NULL nonce may set a bound"
    );

    seed_withdrawal(&pool, &storage, "live", 1_007, "pending").await?;
    assert_eq!(
        storage.unreleased_withdrawal_nonce_bounds(0).await?,
        Some((1_007, 1_007)),
        "only the live withdrawal that carries a nonce counts"
    );
    Ok(())
}

/// The floor is what lets the rotation gate ignore nonces whose window already
/// closed, so the SQL has to apply it to both aggregates.
#[tokio::test(flavor = "multi_thread")]
async fn unreleased_nonce_bounds_honours_the_floor() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    seed_withdrawal(&pool, &storage, "stranded", 1_003, "manual_review").await?;
    seed_withdrawal(&pool, &storage, "waiting", 1_011, "pending").await?;
    seed_withdrawal(&pool, &storage, "later", 1_020, "parked").await?;

    assert_eq!(
        storage.unreleased_withdrawal_nonce_bounds(1_010).await?,
        Some((1_011, 1_020)),
        "a nonce below the floor sets neither bound"
    );
    assert_eq!(
        storage.unreleased_withdrawal_nonce_bounds(1_021).await?,
        None,
        "a floor above every live nonce leaves nothing"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unreleased_nonce_bounds_none_when_no_live_rows() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;

    assert_eq!(storage.unreleased_withdrawal_nonce_bounds(0).await?, None);

    seed_withdrawal(&pool, &storage, "done", 1_001, "completed").await?;
    assert_eq!(
        storage.unreleased_withdrawal_nonce_bounds(0).await?,
        None,
        "an all-terminal table owes nothing"
    );
    Ok(())
}

// ── set_pending_remint status guard ──────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn set_pending_remint_succeeds_when_processing() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;

    let txn = make_db_transaction("remint_processing", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;

    // Lock to transition to Processing
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;

    let deadline = Utc::now() + chrono::Duration::seconds(32);
    storage
        .set_pending_remint(id, vec!["sig1".to_string()], vec![0], deadline, false)
        .await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn set_pending_remint_fails_when_not_processing() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let txn = make_db_transaction("remint_completed", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;

    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    let deadline = Utc::now() + chrono::Duration::seconds(32);
    let result = storage
        .set_pending_remint(id, vec!["sig1".to_string()], vec![0], deadline, false)
        .await;

    assert!(result.is_err(), "should fail when status is not processing");
    Ok(())
}

/// A retry whose first attempt committed but whose acknowledgement was lost must
/// succeed, so the sender can tell a durable handoff from a failed one. Replaying
/// the same payload is accepted; a different payload is not, so a second caller
/// can never silently overwrite the signatures a live remint depends on.
#[tokio::test(flavor = "multi_thread")]
async fn set_pending_remint_replays_identical_payload_only(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let txn = make_db_transaction("remint_replay", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;

    let deadline = Utc::now() + chrono::Duration::seconds(32);
    let signatures = vec!["sig1".to_string(), "sig2".to_string()];
    storage
        .set_pending_remint(id, signatures.clone(), vec![10, 20], deadline, false)
        .await?;

    // The row is already PendingRemint; the same payload must still be accepted.
    storage
        .set_pending_remint(id, signatures.clone(), vec![10, 20], deadline, false)
        .await?;

    let stored: Vec<String> =
        sqlx::query_scalar("SELECT remint_signatures FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(stored, signatures, "replay must preserve the signatures");

    let other = storage
        .set_pending_remint(id, vec!["different".to_string()], vec![30], deadline, false)
        .await;
    assert!(
        other.is_err(),
        "a different payload must not overwrite a live PendingRemint"
    );

    let stored: Vec<String> =
        sqlx::query_scalar("SELECT remint_signatures FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        stored, signatures,
        "the rejected payload must leave the signatures untouched"
    );
    Ok(())
}

// ── mint_status_history ──────────────────────────────────────────────────────

fn mk_status(mint: &str, status: &str, slot: i64, sig: &str) -> DbMintStatus {
    DbMintStatus {
        mint_address: mint.to_string(),
        status: status.to_string(),
        withdrawals_blocked: false,
        effective_slot: slot,
        transaction_index: 0,
        instruction_index: 0,
        inner_index: None,
        signature: sig.to_string(),
        created_at: Utc::now(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_mint_statuses_batch_persists_rows_pg() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_mint_statuses_batch(&[mk_status("mint_pg1", "allowed", 100, "sig-1")])
        .await?;
    let (count,): (i64,) =
        sqlx::query_as("SELECT COUNT(*)::BIGINT FROM mint_status_history WHERE mint_address = $1")
            .bind("mint_pg1")
            .fetch_one(&pool)
            .await?;
    assert_eq!(count, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_mint_statuses_batch_idempotent_on_source_conflict_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let row = mk_status("mint_pg2", "allowed", 100, "sig-1");
    storage
        .insert_mint_statuses_batch(std::slice::from_ref(&row))
        .await?;
    storage.insert_mint_statuses_batch(&[row]).await?;
    let (count,): (i64,) =
        sqlx::query_as("SELECT COUNT(*)::BIGINT FROM mint_status_history WHERE mint_address = $1")
            .bind("mint_pg2")
            .fetch_one(&pool)
            .await?;
    assert_eq!(count, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_mint_statuses_batch_empty_input_is_noop_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    storage.insert_mint_statuses_batch(&[]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn get_mint_status_at_slot_returns_blocked_in_window_between_block_and_reallow(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_cycle1", "allowed", 10, "sig-a"),
            mk_status("mint_cycle1", "blocked", 20, "sig-b"),
            mk_status("mint_cycle1", "allowed", 30, "sig-c"),
        ])
        .await?;

    let res = storage.get_mint_status_at_slot("mint_cycle1", 25).await?;
    assert_eq!(res, MintStatusAtSlot::Blocked);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn get_mint_status_at_slot_returns_allowed_after_reallow_in_cycle(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_cycle2", "allowed", 10, "sig-a"),
            mk_status("mint_cycle2", "blocked", 20, "sig-b"),
            mk_status("mint_cycle2", "allowed", 30, "sig-c"),
        ])
        .await?;

    let res = storage.get_mint_status_at_slot("mint_cycle2", 35).await?;
    assert_eq!(res, MintStatusAtSlot::Allowed);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn get_mint_status_at_slot_returns_never_allowed_when_no_history(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let res = storage.get_mint_status_at_slot("mint_absent", 100).await?;
    assert_eq!(res, MintStatusAtSlot::NeverAllowed);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn get_mint_status_at_slot_returns_blocked_after_block_entry(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_blk", "allowed", 10, "sig-a"),
            mk_status("mint_blk", "blocked", 20, "sig-b"),
        ])
        .await?;
    let res = storage.get_mint_status_at_slot("mint_blk", 25).await?;
    assert_eq!(res, MintStatusAtSlot::Blocked);
    Ok(())
}

/// A deposit in the block's slot may have run before the block, so it passes.
#[tokio::test(flavor = "multi_thread")]
async fn get_mint_status_at_slot_returns_allowed_in_the_block_slot_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let block_slot = 20;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_same", "allowed", 10, "sig-a"),
            mk_status("mint_same", "blocked", block_slot, "sig-b"),
        ])
        .await?;
    let res = storage
        .get_mint_status_at_slot("mint_same", block_slot)
        .await?;
    assert_eq!(res, MintStatusAtSlot::Allowed);
    Ok(())
}

/// Blocked coming into the slot and no allow inside it: still blocked.
#[tokio::test(flavor = "multi_thread")]
async fn get_mint_status_at_slot_returns_blocked_with_no_allow_in_or_before_the_slot_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let block_slot = 20;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_shut", "blocked", 10, "sig-a"),
            mk_status("mint_shut", "blocked", block_slot, "sig-b"),
        ])
        .await?;
    let res = storage
        .get_mint_status_at_slot("mint_shut", block_slot)
        .await?;
    assert_eq!(res, MintStatusAtSlot::Blocked);
    Ok(())
}

/// The orphan query follows the gate: a deposit in the block's slot is not an orphan.
#[tokio::test(flavor = "multi_thread")]
async fn orphan_query_passes_deposit_in_the_block_slot_pg() -> Result<(), Box<dyn std::error::Error>>
{
    let (_pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let block_slot = 20;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_same", "allowed", 10, "sig-a"),
            mk_status("mint_same", "blocked", block_slot, "sig-b"),
        ])
        .await?;
    let deposit = DbTransaction {
        slot: block_slot,
        mint: "mint_same".to_string(),
        ..make_db_transaction("deposit_in_block_slot", TransactionType::Deposit)
    };
    storage.insert_db_transaction(&deposit).await?;

    let ids = storage.get_orphan_deposit_ids().await?;
    assert!(ids.is_empty(), "expected no orphans, got {ids:?}");
    Ok(())
}

/// The mint's first allow and a deposit share a slot: the allow inside the slot
/// clears it, with nothing allowed coming in.
#[tokio::test(flavor = "multi_thread")]
async fn orphan_query_passes_deposit_in_the_first_allow_slot_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let allow_slot = 20;
    storage
        .insert_mint_statuses_batch(&[mk_status("mint_new", "allowed", allow_slot, "sig-a")])
        .await?;
    let deposit = DbTransaction {
        slot: allow_slot,
        mint: "mint_new".to_string(),
        ..make_db_transaction("deposit_in_allow_slot", TransactionType::Deposit)
    };
    storage.insert_db_transaction(&deposit).await?;

    let ids = storage.get_orphan_deposit_ids().await?;
    assert!(ids.is_empty(), "expected no orphans, got {ids:?}");
    Ok(())
}

/// Blocked coming into the slot and only a block inside it: the deposit is an orphan.
#[tokio::test(flavor = "multi_thread")]
async fn orphan_query_flags_deposit_with_only_blocks_in_its_slot_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let block_slot = 20;
    storage
        .insert_mint_statuses_batch(&[
            mk_status("mint_shut", "blocked", 10, "sig-a"),
            mk_status("mint_shut", "blocked", block_slot, "sig-b"),
        ])
        .await?;
    let deposit = DbTransaction {
        slot: block_slot,
        mint: "mint_shut".to_string(),
        ..make_db_transaction("deposit_in_block_slot", TransactionType::Deposit)
    };
    let deposit_id = storage.insert_db_transaction(&deposit).await?;

    let ids = storage.get_orphan_deposit_ids().await?;
    assert_eq!(ids, vec![deposit_id]);
    Ok(())
}

/// A repair still owes the AllowMint at 103 while a live deposit at 106 is written. The
/// orphan check waits for the checkpoint, so it does not flag the deposit early.
#[tokio::test(flavor = "multi_thread")]
async fn orphan_query_waits_for_escrow_checkpoint_pg() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let deposit = DbTransaction {
        slot: 106,
        mint: "mint_gap".to_string(),
        ..make_db_transaction("deposit_past_gap", TransactionType::Deposit)
    };
    let deposit_id = storage.insert_db_transaction(&deposit).await?;

    let ids = storage.get_orphan_deposit_ids().await?;
    assert!(ids.is_empty(), "no checkpoint judges no deposit: {ids:?}");

    storage.update_committed_checkpoint("escrow", 100).await?;
    let ids = storage.get_orphan_deposit_ids().await?;
    assert!(
        ids.is_empty(),
        "an uncovered deposit is not an orphan yet: {ids:?}"
    );

    storage.update_committed_checkpoint("escrow", 106).await?;
    let ids = storage.get_orphan_deposit_ids().await?;
    assert_eq!(
        ids,
        vec![deposit_id],
        "with the repair done and still no allow, it is an orphan"
    );

    storage
        .insert_mint_statuses_batch(&[mk_status("mint_gap", "allowed", 103, "sig-gap")])
        .await?;
    let ids = storage.get_orphan_deposit_ids().await?;
    assert!(ids.is_empty(), "the repaired allow clears it: {ids:?}");
    Ok(())
}

/// Two changes in one slot are both kept and ordered by block position, not by
/// insertion order, so the later transaction decides later slots and the mirror.
#[tokio::test(flavor = "multi_thread")]
async fn same_slot_changes_are_both_kept_and_ordered_by_block_position_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .upsert_mints_batch(&[DbMint::new(
            "mint_same".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )])
        .await?;
    let slot = 20;
    let first_block = DbMintStatus {
        transaction_index: 3,
        ..mk_status("mint_same", "blocked", slot, "sig-b")
    };
    let allow = DbMintStatus {
        transaction_index: 7,
        ..mk_status("mint_same", "allowed", slot, "sig-c")
    };
    let second_block = DbMintStatus {
        transaction_index: 5,
        ..mk_status("mint_same", "blocked", slot, "sig-d")
    };
    // The winner sits in the middle, so neither the first nor the last inserted
    // row can win a tie. Only the stored position picks it.
    storage
        .insert_mint_statuses_batch(&[first_block, allow, second_block])
        .await?;
    storage.sync_mint_status(&["mint_same".to_string()]).await?;

    let (count,): (i64,) =
        sqlx::query_as("SELECT COUNT(*)::BIGINT FROM mint_status_history WHERE mint_address = $1")
            .bind("mint_same")
            .fetch_one(&pool)
            .await?;
    assert_eq!(count, 3);
    let res = storage
        .get_mint_status_at_slot("mint_same", slot + 1)
        .await?;
    assert_eq!(res, MintStatusAtSlot::Allowed);
    let mint = storage.get_mint("mint_same").await?.unwrap();
    assert_eq!(mint.status, "allowed");
    Ok(())
}

/// AllowMint then BlockMint in one transaction, as the escrow guide allows: both
/// rows are kept and the block, at the later instruction, decides.
#[tokio::test(flavor = "multi_thread")]
async fn allow_then_block_in_one_transaction_ends_blocked_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .upsert_mints_batch(&[DbMint::new(
            "mint_one_tx".to_string(),
            6,
            "TokenkegQ".to_string(),
            TokenAmount(1),
        )])
        .await?;
    let slot = 20;
    let signature = "sig-x";
    let allow = DbMintStatus {
        transaction_index: 4,
        instruction_index: 0,
        ..mk_status("mint_one_tx", "allowed", slot, signature)
    };
    let block = DbMintStatus {
        transaction_index: 4,
        instruction_index: 1,
        ..mk_status("mint_one_tx", "blocked", slot, signature)
    };
    // The allow goes in first, so a tie won by the first row would read open.
    storage.insert_mint_statuses_batch(&[allow, block]).await?;
    storage
        .sync_mint_status(&["mint_one_tx".to_string()])
        .await?;

    let (count,): (i64,) =
        sqlx::query_as("SELECT COUNT(*)::BIGINT FROM mint_status_history WHERE mint_address = $1")
            .bind("mint_one_tx")
            .fetch_one(&pool)
            .await?;
    assert_eq!(count, 2);
    let mint = storage.get_mint("mint_one_tx").await?.unwrap();
    assert_eq!(mint.status, "blocked");
    let res = storage
        .get_mint_status_at_slot("mint_one_tx", slot + 1)
        .await?;
    assert_eq!(res, MintStatusAtSlot::Blocked);
    Ok(())
}

/// The orphan query orders an earlier slot's changes by block position, like the
/// gate: the allow in the middle is the status coming into the next slot.
#[tokio::test(flavor = "multi_thread")]
async fn orphan_query_orders_an_earlier_slot_by_block_position_pg(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let slot = 20;
    let first_block = DbMintStatus {
        transaction_index: 3,
        ..mk_status("mint_mixed", "blocked", slot, "sig-b")
    };
    let allow = DbMintStatus {
        transaction_index: 7,
        ..mk_status("mint_mixed", "allowed", slot, "sig-c")
    };
    let second_block = DbMintStatus {
        transaction_index: 5,
        ..mk_status("mint_mixed", "blocked", slot, "sig-d")
    };
    // The winner sits in the middle, so neither the first nor the last inserted
    // row can win a tie. Only the stored position picks it.
    storage
        .insert_mint_statuses_batch(&[first_block, allow, second_block])
        .await?;
    let deposit = DbTransaction {
        slot: slot + 1,
        mint: "mint_mixed".to_string(),
        ..make_db_transaction("deposit_after_mixed_slot", TransactionType::Deposit)
    };
    storage.insert_db_transaction(&deposit).await?;

    let ids = storage.get_orphan_deposit_ids().await?;
    assert!(ids.is_empty(), "expected no orphans, got {ids:?}");
    Ok(())
}

// ── pending_release_signatures (verify-before-demote) ─────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn release_signature_insert_get_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("rel_roundtrip", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;

    storage
        .insert_release_signature(id, "sig-a".to_string(), 100, None)
        .await?;
    storage
        .insert_release_signature(id, "sig-b".to_string(), 200, None)
        .await?;

    let rows = storage.get_release_signatures(id).await?;
    assert_eq!(
        rows,
        vec![
            StoredSig {
                signature: "sig-a".to_string(),
                last_valid_block_height: 100,
                blockhash_slot: None
            },
            StoredSig {
                signature: "sig-b".to_string(),
                last_valid_block_height: 200,
                blockhash_slot: None
            },
        ]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn release_signature_insert_is_idempotent_on_signature(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("rel_idem", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;

    storage
        .insert_release_signature(id, "dup-sig".to_string(), 100, None)
        .await?;
    // Same signature again is a no-op (ON CONFLICT DO NOTHING).
    storage
        .insert_release_signature(id, "dup-sig".to_string(), 999, None)
        .await?;

    let rows = storage.get_release_signatures(id).await?;
    assert_eq!(rows.len(), 1, "duplicate signature must not double-insert");
    assert_eq!(
        rows[0],
        StoredSig {
            signature: "dup-sig".to_string(),
            last_valid_block_height: 100,
            blockhash_slot: None
        },
        "first write wins"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn release_signature_delete_removes_all_for_txn() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("rel_delete", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;

    storage
        .insert_release_signature(id, "sig-x".to_string(), 1, None)
        .await?;
    storage
        .insert_release_signature(id, "sig-y".to_string(), 2, None)
        .await?;
    storage.delete_release_signatures(id).await?;
    assert!(storage.get_release_signatures(id).await?.is_empty());
    Ok(())
}

/// The GC may only reclaim signatures of genuinely terminal rows
/// (completed, failed, failed_reminted). Every non-terminal status retains its
/// write-ahead journal: a row can still be picked up, demoted, re-armed from
/// manual review, or reminted, and the pre-mint gate re-verifies those
/// signatures before it would mint again.
#[tokio::test(flavor = "multi_thread")]
async fn release_signature_gc_retains_non_terminal() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    // (label, status, must_survive)
    let cases = [
        ("processing", true),
        ("pending", true),
        ("manual_review", true),
        ("parked", true),
        ("pending_remint", true),
        ("completed", false),
        ("failed", false),
        ("failed_reminted", false),
    ];

    let mut ids = Vec::new();
    for (status, survive) in cases {
        let ty = if status == "pending_remint" || status == "parked" {
            TransactionType::Withdrawal
        } else {
            TransactionType::Deposit
        };
        let txn = make_db_transaction(&format!("rel_gc_{status}"), ty);
        let id = storage.insert_db_transaction(&txn).await?;
        sqlx::query(&format!(
            "UPDATE transactions SET status = '{status}'::transaction_status,
             landed_remint_signature = $2 WHERE id = $1"
        ))
        .bind(id)
        .bind(landed_remint_for(status))
        .execute(&pool)
        .await?;
        storage
            .insert_release_signature(id, format!("sig-{status}"), 1, None)
            .await?;
        ids.push((status, id, survive));
    }

    let removed = storage.gc_stale_release_signatures().await?;
    let expected_removed = ids.iter().filter(|(_, _, s)| !s).count() as u64;
    assert_eq!(
        removed, expected_removed,
        "GC must drop only the terminal rows' signatures"
    );
    for (status, id, survive) in ids {
        let present = !storage.get_release_signatures(id).await?.is_empty();
        assert_eq!(
            present, survive,
            "status '{status}' signature retention mismatch (survive={survive})"
        );
    }
    Ok(())
}

/// A non-terminal row can still have a remint in flight, so only a terminal
/// parent lets the GC reclaim its remint journal.
#[tokio::test(flavor = "multi_thread")]
async fn remint_signature_gc_retains_non_terminal() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    // (status, must_survive)
    let cases = [
        ("pending", true),
        ("processing", true),
        ("parked", true),
        ("pending_remint", true),
        ("manual_review", true),
        ("completed", false),
        ("failed", false),
        ("failed_reminted", false),
    ];

    let mut ids = Vec::new();
    for (status, survive) in cases {
        let txn = make_db_transaction(&format!("remint_gc_{status}"), TransactionType::Withdrawal);
        let id = storage.insert_db_transaction(&txn).await?;
        // The claim only journals against a pending_remint parent.
        sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await?;
        assert_eq!(
            storage
                .claim_remint_attempt(id, format!("remint-{status}"), 1, None, &[])
                .await?,
            RemintClaim::Claimed
        );
        sqlx::query(&format!(
            "UPDATE transactions SET status = '{status}'::transaction_status,
             landed_remint_signature = $2 WHERE id = $1"
        ))
        .bind(id)
        .bind(landed_remint_for(status))
        .execute(&pool)
        .await?;
        ids.push((status, id, survive));
    }

    let removed = storage.gc_stale_remint_signatures().await?;
    let expected_removed = ids.iter().filter(|(_, _, survive)| !survive).count() as u64;
    assert_eq!(
        removed, expected_removed,
        "GC must drop only the terminal rows' journals"
    );
    for (status, id, survive) in ids {
        let present = !storage.get_remint_signatures(id).await?.is_empty();
        assert_eq!(
            present, survive,
            "status '{status}' journal retention mismatch (survive={survive})"
        );
    }
    Ok(())
}

/// Only `record_remint_result` may set `failed_reminted`, because only it stores
/// the landed signature with it. The generic status write must refuse.
#[tokio::test(flavor = "multi_thread")]
async fn generic_status_write_cannot_set_failed_reminted() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("generic_failed_reminted", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;
    sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    let written = storage
        .update_transaction_status(
            id,
            TransactionStatus::FailedReminted,
            None,
            Utc::now(),
            None,
        )
        .await?;

    assert!(!written, "the generic write must not set failed_reminted");
    assert_eq!(status_of(&pool, id).await, "pending_remint");
    Ok(())
}

/// A reminted row must carry the remint that refunded it, whoever writes it:
/// without one, nothing can tell a later re-arm that the row was already refunded.
#[tokio::test(flavor = "multi_thread")]
async fn failed_reminted_requires_a_landed_signature() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("reminted_without_signature", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;

    let bare = sqlx::query("UPDATE transactions SET status = 'failed_reminted' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await;
    assert!(
        matches!(&bare, Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("23514")),
        "failed_reminted without a signature must violate the check: {bare:?}"
    );

    sqlx::query(
        "UPDATE transactions SET status = 'failed_reminted', landed_remint_signature = 'remint-landed'
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await?;
    assert_eq!(status_of(&pool, id).await, "failed_reminted");
    Ok(())
}

// ── type-scoped stale queries ────────────────────────────────────────────────

async fn backdate_updated_at(
    pool: &PgPool,
    id: i64,
    age: chrono::Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("ALTER TABLE transactions DISABLE TRIGGER update_transactions_updated_at")
        .execute(pool)
        .await?;
    sqlx::query("UPDATE transactions SET updated_at = $1 WHERE id = $2")
        .bind(Utc::now() - age)
        .bind(id)
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE transactions ENABLE TRIGGER update_transactions_updated_at")
        .execute(pool)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_processing_query_is_type_exclusive() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let dep = make_db_transaction("stale_type_dep", TransactionType::Deposit);
    let dep_id = storage.insert_db_transaction(&dep).await?;
    let wd = make_db_transaction("stale_type_wd", TransactionType::Withdrawal);
    let wd_id = storage.insert_db_transaction(&wd).await?;
    for id in [dep_id, wd_id] {
        sqlx::query(
            "UPDATE transactions SET status = 'processing'::transaction_status WHERE id = $1",
        )
        .bind(id)
        .execute(&pool)
        .await?;
        backdate_updated_at(&pool, id, chrono::Duration::minutes(10)).await?;
    }

    let threshold = std::time::Duration::from_secs(5 * 60);
    let deposits = storage
        .get_stale_processing_transactions(threshold, 100, TransactionType::Deposit)
        .await?;
    assert_eq!(
        deposits.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![dep_id],
        "deposit scope must return exactly the deposit row"
    );
    let withdrawals = storage
        .get_stale_processing_transactions(threshold, 100, TransactionType::Withdrawal)
        .await?;
    assert_eq!(
        withdrawals.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![wd_id],
        "withdrawal scope must return exactly the withdrawal row"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_parked_query_is_type_exclusive() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let dep = make_db_transaction("parked_type_dep", TransactionType::Deposit);
    let dep_id = storage.insert_db_transaction(&dep).await?;
    let wd = make_db_transaction("parked_type_wd", TransactionType::Withdrawal);
    let wd_id = storage.insert_db_transaction(&wd).await?;
    for id in [dep_id, wd_id] {
        sqlx::query("UPDATE transactions SET status = 'parked'::transaction_status WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await?;
        backdate_updated_at(&pool, id, chrono::Duration::minutes(10)).await?;
    }

    let threshold = std::time::Duration::from_secs(5 * 60);
    let withdrawals = storage
        .get_stale_parked_transactions(threshold, 100, TransactionType::Withdrawal)
        .await?;
    assert_eq!(
        withdrawals.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![wd_id],
        "withdrawal scope must return exactly the withdrawal row"
    );
    let deposits = storage
        .get_stale_parked_transactions(threshold, 100, TransactionType::Deposit)
        .await?;
    assert_eq!(
        deposits.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![dep_id],
        "deposit scope must return exactly the deposit row"
    );
    Ok(())
}

/// `pending_release_signatures` is keyed only by `transaction_id`, so a deposit row
/// stores, fetches, and GCs its broadcast signature identically to a withdrawal. This
/// proves deposits reuse the table with no schema change (the pre-broadcast persist).
#[tokio::test(flavor = "multi_thread")]
async fn release_signature_reuses_table_for_deposit() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("rel_deposit", TransactionType::Deposit);
    let id = storage.insert_db_transaction(&txn).await?;

    storage
        .insert_release_signature(id, "sig-deposit".to_string(), 100, None)
        .await?;
    assert_eq!(
        storage.get_release_signatures(id).await?,
        vec![StoredSig {
            signature: "sig-deposit".to_string(),
            last_valid_block_height: 100,
            blockhash_slot: None
        }],
        "deposit signature round-trips like a withdrawal"
    );

    // Leaving Processing makes the row GC-eligible, same as a withdrawal.
    sqlx::query("UPDATE transactions SET status = 'completed'::transaction_status WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let removed = storage.gc_stale_release_signatures().await?;
    assert_eq!(
        removed, 1,
        "GC reclaims the deposit's sig once non-processing"
    );
    assert!(storage.get_release_signatures(id).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn release_signature_cascade_on_transaction_delete() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;
    let txn = make_db_transaction("rel_cascade", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;
    storage
        .insert_release_signature(id, "sig-cascade".to_string(), 1, None)
        .await?;

    sqlx::query("DELETE FROM transactions WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pending_release_signatures WHERE transaction_id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(count, 0, "ON DELETE CASCADE must remove orphaned sigs");
    Ok(())
}

// ── recovery requeue counter ─────────────────────────────────────────────────

async fn status_of(pool: &PgPool, id: i64) -> String {
    sqlx::query_scalar::<_, String>("SELECT status::text FROM transactions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn updated_at_of(pool: &PgPool, id: i64) -> chrono::DateTime<Utc> {
    sqlx::query_scalar("SELECT updated_at FROM transactions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn requeue_attempts_of(pool: &PgPool, id: i64) -> i32 {
    sqlx::query_scalar("SELECT recovery_requeue_attempts FROM transactions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn try_requeue_processing_increments_recovery_counter(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let txn = make_db_transaction("requeue_counter", TransactionType::Deposit);
    let id = storage.insert_db_transaction(&txn).await?;
    // Lock flips Pending → Processing (and bumps updated_at via trigger).
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    assert_eq!(
        requeue_attempts_of(&pool, id).await,
        0,
        "starts at default 0"
    );

    let captured = updated_at_of(&pool, id).await;
    let requeued = storage.try_requeue_processing(id, captured).await?;
    assert!(
        requeued,
        "CAS requeue must succeed for the captured timestamp"
    );

    assert_eq!(
        status_of(&pool, id).await,
        "pending",
        "requeue must demote back to pending"
    );
    assert_eq!(
        requeue_attempts_of(&pool, id).await,
        1,
        "successful requeue must increment the durable counter by exactly 1"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn try_fail_processing_refuses_an_earlier_incarnation(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let txn = make_db_transaction("fail_fence", TransactionType::Deposit);
    let id = storage.insert_db_transaction(&txn).await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    let stale = updated_at_of(&pool, id).await;
    assert!(storage.try_requeue_processing(id, stale).await?);
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;

    assert!(
        !storage.try_fail_processing(id, stale).await?,
        "a lease from the earlier incarnation must not fail the row"
    );
    assert_eq!(status_of(&pool, id).await, "processing");

    let current = updated_at_of(&pool, id).await;
    assert!(storage.try_fail_processing(id, current).await?);
    assert_eq!(status_of(&pool, id).await, "failed");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn try_requeue_processing_stale_cas_leaves_counter_unchanged(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let txn = make_db_transaction("requeue_stale", TransactionType::Deposit);
    let id = storage.insert_db_transaction(&txn).await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;

    // A timestamp that does NOT match the row's updated_at → CAS no-op.
    let stale = updated_at_of(&pool, id).await - chrono::Duration::seconds(60);
    let requeued = storage.try_requeue_processing(id, stale).await?;
    assert!(!requeued, "stale CAS must no-op");

    assert_eq!(
        status_of(&pool, id).await,
        "processing",
        "no-op CAS must leave status untouched"
    );
    assert_eq!(
        requeue_attempts_of(&pool, id).await,
        0,
        "no-op CAS must NOT bump the counter"
    );
    Ok(())
}

// ── stalled-withdrawal reconciliation ────────────────────────────────────────

/// Insert a row and force it into `status` without going through the operator.
async fn seed_with_status(
    pool: &PgPool,
    storage: &Storage,
    sig: &str,
    txn_type: TransactionType,
    status: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    let id = storage
        .insert_db_transaction(&make_db_transaction(sig, txn_type))
        .await?;
    sqlx::query(
        "UPDATE transactions SET status = $2::transaction_status, landed_remint_signature = $3
         WHERE id = $1",
    )
    .bind(id)
    .bind(status)
    .bind(landed_remint_for(status))
    .execute(pool)
    .await?;
    Ok(id)
}

/// A reminted row must carry its landed remint (table CHECK); no other status does.
fn landed_remint_for(status: &str) -> Option<String> {
    (status == "failed_reminted").then(|| "remint-landed".to_string())
}

/// I1: the promote CAS refuses every source status but `manual_review` and
/// `pending_remint`, refuses deposits, and honours the `updated_at` compare.
#[tokio::test(flavor = "multi_thread")]
async fn try_complete_stalled_withdrawal_guard_matrix() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    // (label, seeded status, bound from-status, transaction type, use a stale CAS, expected)
    let cases: &[(&str, &str, TransactionStatus, TransactionType, bool, bool)] = &[
        (
            "manual_review fresh",
            "manual_review",
            TransactionStatus::ManualReview,
            TransactionType::Withdrawal,
            false,
            true,
        ),
        (
            "pending_remint fresh",
            "pending_remint",
            TransactionStatus::PendingRemint,
            TransactionType::Withdrawal,
            false,
            true,
        ),
        (
            "processing fresh",
            "processing",
            TransactionStatus::Processing,
            TransactionType::Withdrawal,
            false,
            false,
        ),
        (
            "completed fresh",
            "completed",
            TransactionStatus::Completed,
            TransactionType::Withdrawal,
            false,
            false,
        ),
        (
            "manual_review stale cas",
            "manual_review",
            TransactionStatus::ManualReview,
            TransactionType::Withdrawal,
            true,
            false,
        ),
        (
            "deposit manual_review",
            "manual_review",
            TransactionStatus::ManualReview,
            TransactionType::Deposit,
            false,
            false,
        ),
    ];

    for (i, (label, seeded, from_status, txn_type, stale, expected)) in cases.iter().enumerate() {
        let id = seed_with_status(&pool, &storage, &format!("cas_{i}"), *txn_type, seeded).await?;
        let mut captured = updated_at_of(&pool, id).await;
        if *stale {
            captured -= chrono::Duration::seconds(60);
        }

        let promoted = storage
            .try_complete_stalled_withdrawal(id, captured, *from_status, Some(format!("sig-{i}")))
            .await?;
        assert_eq!(promoted, *expected, "{label}: unexpected CAS result");

        if *expected {
            assert_eq!(status_of(&pool, id).await, "completed", "{label}");
            let sig: Option<String> =
                sqlx::query_scalar("SELECT counterpart_signature FROM transactions WHERE id = $1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(sig.as_deref(), Some(format!("sig-{i}").as_str()), "{label}");
        } else {
            assert_eq!(
                status_of(&pool, id).await,
                *seeded,
                "{label}: a refused CAS must leave the row exactly as it was"
            );
        }
    }
    Ok(())
}

/// Backdate `updated_at` past the trigger that would otherwise stamp NOW().
async fn force_updated_at(
    pool: &PgPool,
    id: i64,
    ts: chrono::DateTime<Utc>,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("ALTER TABLE transactions DISABLE TRIGGER update_transactions_updated_at")
        .execute(pool)
        .await?;
    sqlx::query("UPDATE transactions SET updated_at = $2 WHERE id = $1")
        .bind(id)
        .bind(ts)
        .execute(pool)
        .await?;
    sqlx::query("ALTER TABLE transactions ENABLE TRIGGER update_transactions_updated_at")
        .execute(pool)
        .await?;
    Ok(())
}

async fn set_remint_signatures(
    pool: &PgPool,
    id: i64,
    sigs: Option<Vec<String>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let heights: Option<Vec<i64>> = sigs.as_ref().map(|s| vec![0i64; s.len()]);
    sqlx::query(
        "UPDATE transactions SET remint_signatures = $2, remint_last_valid_block_heights = $3
         WHERE id = $1",
    )
    .bind(id)
    .bind(sigs)
    .bind(heights)
    .execute(pool)
    .await?;
    Ok(())
}

/// I2: the fetch predicates and ordering, which the mock cannot verify
/// (`array_length` and the NULL-nonce filter are SQL-only).
#[tokio::test(flavor = "multi_thread")]
async fn stalled_withdrawal_query_predicates_and_ordering() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;
    let base = Utc::now() - chrono::Duration::hours(1);
    let sigs = || Some(vec!["sig-a".to_string()]);

    // Three matching manual_review rows, seeded out of `updated_at` order.
    let newest = seed_with_status(
        &pool,
        &storage,
        "q_new",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    let oldest = seed_with_status(
        &pool,
        &storage,
        "q_old",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    let middle = seed_with_status(
        &pool,
        &storage,
        "q_mid",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    for (id, offset) in [(newest, 30i64), (oldest, 10), (middle, 20)] {
        set_remint_signatures(&pool, id, sigs()).await?;
        force_updated_at(&pool, id, base + chrono::Duration::seconds(offset)).await?;
    }

    // One pending_remint row: visible only to the PendingRemint query.
    let remint = seed_with_status(
        &pool,
        &storage,
        "q_pr",
        TransactionType::Withdrawal,
        "pending_remint",
    )
    .await?;
    set_remint_signatures(&pool, remint, sigs()).await?;

    // Every shape the predicates must exclude.
    let wrong_status = seed_with_status(
        &pool,
        &storage,
        "q_done",
        TransactionType::Withdrawal,
        "completed",
    )
    .await?;
    set_remint_signatures(&pool, wrong_status, sigs()).await?;
    let deposit = seed_with_status(
        &pool,
        &storage,
        "q_dep",
        TransactionType::Deposit,
        "manual_review",
    )
    .await?;
    set_remint_signatures(&pool, deposit, sigs()).await?;
    let null_nonce = seed_with_status(
        &pool,
        &storage,
        "q_nonce",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    set_remint_signatures(&pool, null_nonce, sigs()).await?;
    sqlx::query("UPDATE transactions SET withdrawal_nonce = NULL WHERE id = $1")
        .bind(null_nonce)
        .execute(&pool)
        .await?;
    let empty_sigs = seed_with_status(
        &pool,
        &storage,
        "q_empty",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    set_remint_signatures(&pool, empty_sigs, Some(Vec::new())).await?;
    let no_sigs = seed_with_status(
        &pool,
        &storage,
        "q_null",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    set_remint_signatures(&pool, no_sigs, None).await?;
    // Reachable on a database upgraded between the two column migrations:
    // signatures present, the parallel heights array never backfilled.
    let no_heights = seed_with_status(
        &pool,
        &storage,
        "q_heights",
        TransactionType::Withdrawal,
        "manual_review",
    )
    .await?;
    sqlx::query("UPDATE transactions SET remint_signatures = $2 WHERE id = $1")
        .bind(no_heights)
        .bind(vec!["sig-orphan".to_string()])
        .execute(&pool)
        .await?;

    // Ids ascend in insertion order, which is deliberately not `updated_at`
    // order here: a row left untouched keeps its `updated_at` forever, so the
    // sweep pages on the one key that always advances.
    let by_id = vec![newest, oldest, middle];

    let found = storage
        .get_stalled_withdrawals_with_signatures(TransactionStatus::ManualReview, 0, 100)
        .await?;
    assert_eq!(
        found.iter().map(|t| t.id).collect::<Vec<_>>(),
        by_id,
        "only rows with usable evidence, ascending id"
    );

    let found_remint = storage
        .get_stalled_withdrawals_with_signatures(TransactionStatus::PendingRemint, 0, 100)
        .await?;
    assert_eq!(
        found_remint.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![remint],
        "the status bind must not leak rows from the other stalled status"
    );

    // Paging must cover every row exactly once: the second page starts strictly
    // after the last id of the first, so nothing repeats and nothing is skipped.
    let page_one = storage
        .get_stalled_withdrawals_with_signatures(TransactionStatus::ManualReview, 0, 2)
        .await?;
    assert_eq!(
        page_one.iter().map(|t| t.id).collect::<Vec<_>>(),
        by_id[..2].to_vec(),
        "first page is the two lowest ids"
    );
    let page_two = storage
        .get_stalled_withdrawals_with_signatures(TransactionStatus::ManualReview, by_id[1], 2)
        .await?;
    assert_eq!(
        page_two.iter().map(|t| t.id).collect::<Vec<_>>(),
        by_id[2..].to_vec(),
        "the cursor must resume after the previous page, not repeat it"
    );
    Ok(())
}

// ── try_requeue_prebroadcast: cap-gated requeue ──────────────────────────────

/// Under the cap the write flips Processing → Pending and increments the counter
/// (Requeued); at the cap it leaves the row Processing (AtCap). The cap is enforced
/// inside the single write, so no separate counter read is involved.
#[tokio::test(flavor = "multi_thread")]
async fn try_requeue_prebroadcast_requeues_under_cap_then_caps(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut txn = make_db_transaction("prebroadcast_cap", TransactionType::Withdrawal);
    txn.withdrawal_nonce = Some(0);
    let id = storage.insert_db_transaction(&txn).await?;

    // Under the cap (max 1, attempts 0): requeue to Pending, counter → 1.
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    let first_lock = updated_at_of(&pool, id).await;
    assert_eq!(
        storage.try_requeue_prebroadcast(id, first_lock, 1).await?,
        RequeueOutcome::Requeued { attempts: 1 }
    );
    assert_eq!(status_of(&pool, id).await, "pending");
    assert_eq!(requeue_attempts_of(&pool, id).await, 1);

    // At the cap (max 1, attempts 1): leave Processing, counter unchanged, but
    // the write still bumps `updated_at` and hands back the new lease.
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    let locked = updated_at_of(&pool, id).await;
    let RequeueOutcome::AtCap { lease } = storage.try_requeue_prebroadcast(id, locked, 1).await?
    else {
        panic!("at the cap the write must report AtCap");
    };
    assert_ne!(lease, locked, "the capped write must bump updated_at");
    assert_eq!(
        lease,
        updated_at_of(&pool, id).await,
        "the lease must be the row's current updated_at"
    );
    assert_eq!(
        status_of(&pool, id).await,
        "processing",
        "at cap must not requeue"
    );
    assert_eq!(
        requeue_attempts_of(&pool, id).await,
        1,
        "at cap must not increment"
    );
    Ok(())
}

/// A row that is not Processing (still Pending) yields NotProcessing and is untouched.
#[tokio::test(flavor = "multi_thread")]
async fn try_requeue_prebroadcast_not_processing_is_noop() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;
    let mut txn = make_db_transaction("prebroadcast_pending", TransactionType::Withdrawal);
    txn.withdrawal_nonce = Some(0);
    let id = storage.insert_db_transaction(&txn).await?;

    // Never locked, so still Pending: the WHERE status = 'processing' finds no row,
    // even with the row's own `updated_at` presented as the lease.
    let current = updated_at_of(&pool, id).await;
    assert_eq!(
        storage.try_requeue_prebroadcast(id, current, 3).await?,
        RequeueOutcome::NotProcessing
    );
    assert_eq!(status_of(&pool, id).await, "pending");
    assert_eq!(requeue_attempts_of(&pool, id).await, 0);
    Ok(())
}

/// A lease from an earlier incarnation matches nothing, at the cap included, so
/// a stale attempt neither requeues the row nor bumps the claim it now holds.
#[tokio::test(flavor = "multi_thread")]
async fn try_requeue_prebroadcast_refuses_an_earlier_incarnation(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut txn = make_db_transaction("prebroadcast_stale", TransactionType::Withdrawal);
    txn.withdrawal_nonce = Some(0);
    let id = storage.insert_db_transaction(&txn).await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    let stale = updated_at_of(&pool, id).await;
    assert!(storage.try_requeue_processing(id, stale).await?);
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 100)
        .await?;
    let current = updated_at_of(&pool, id).await;

    for max_attempts in [3, 1] {
        assert_eq!(
            storage
                .try_requeue_prebroadcast(id, stale, max_attempts)
                .await?,
            RequeueOutcome::NotProcessing,
            "a stale lease must match nothing (max_attempts {max_attempts})"
        );
    }
    assert_eq!(status_of(&pool, id).await, "processing");
    assert_eq!(
        updated_at_of(&pool, id).await,
        current,
        "the current claim must survive"
    );
    Ok(())
}

// ── claim_and_persist_signature: ownership CAS + write-ahead ─────────────────

/// The lock must hand back the post-lock token: the returned row's `status` is
/// `Processing` and its `updated_at` is the trigger-bumped value equal to the
/// DB's current value, not the stale Pending-era timestamp. Without this the
/// deposit claim would CAS against a timestamp that never matches.
#[tokio::test(flavor = "multi_thread")]
async fn lock_returns_processing_era_updated_at() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction("lock_token", TransactionType::Deposit))
        .await?;
    let pending_era = updated_at_of(&pool, id).await;

    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    let row = locked.iter().find(|t| t.id == id).expect("row was locked");
    assert_eq!(
        row.status,
        TransactionStatus::Processing,
        "the returned row must carry the post-lock Processing status"
    );
    assert_ne!(
        row.updated_at, pending_era,
        "the returned updated_at must be the post-lock trigger-bumped value"
    );
    assert_eq!(
        row.updated_at,
        updated_at_of(&pool, id).await,
        "the returned updated_at must equal the DB's current value"
    );
    Ok(())
}

/// A successful claim leaves exactly one signature and a changed `updated_at`;
/// a failed claim (wrong token) leaves zero new signatures and an unchanged
/// `updated_at` (proving there is no bumped-but-no-signature partial state).
#[tokio::test(flavor = "multi_thread")]
async fn claim_is_atomic() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim_atomic",
            TransactionType::Deposit,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    let token = updated_at_of(&pool, id).await;

    let epoch = storage
        .claim_and_persist_signature(id, token, "sig-claim".to_string(), 555, None)
        .await?
        .expect("owning the Processing incarnation must claim");
    let sigs = storage.get_release_signatures(id).await?;
    assert_eq!(sigs.len(), 1, "a successful claim persists exactly one sig");
    assert_eq!(
        sigs[0],
        StoredSig {
            signature: "sig-claim".to_string(),
            last_valid_block_height: 555,
            blockhash_slot: None
        }
    );
    let bumped = updated_at_of(&pool, id).await;
    assert_ne!(bumped, token, "a successful claim bumps updated_at");
    assert_eq!(
        epoch, bumped,
        "the returned epoch must equal the committed post-claim updated_at"
    );

    // A stale token must abort atomically: no new sig, no timestamp change.
    let stale = bumped - chrono::Duration::seconds(60);
    let failed = storage
        .claim_and_persist_signature(id, stale, "sig-fail".to_string(), 1, None)
        .await?;
    assert!(failed.is_none(), "a stale token must not claim");
    assert_eq!(
        storage.get_release_signatures(id).await?.len(),
        1,
        "a failed claim persists no additional signature"
    );
    assert_eq!(
        updated_at_of(&pool, id).await,
        bumped,
        "a failed claim leaves updated_at unchanged"
    );
    Ok(())
}

/// An active reconciliation halt refuses even a valid claim, so neither a mint nor
/// a release can broadcast; clearing the halt lets the same token claim again.
#[tokio::test(flavor = "multi_thread")]
async fn claim_is_refused_while_halted() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim_halted",
            TransactionType::Deposit,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;
    let token = updated_at_of(&pool, id).await;

    storage.set_reconciliation_halt("test halt").await?;
    let refused = storage
        .claim_and_persist_signature(id, token, "sig-halted".to_string(), 1, None)
        .await?;
    assert!(refused.is_none(), "a halted claim must not be granted");
    assert!(storage.get_release_signatures(id).await?.is_empty());
    assert_eq!(
        updated_at_of(&pool, id).await,
        token,
        "a refused claim leaves updated_at unchanged"
    );

    storage.clear_reconciliation_halt().await?;
    let granted = storage
        .claim_and_persist_signature(id, token, "sig-cleared".to_string(), 1, None)
        .await?;
    assert!(
        granted.is_some(),
        "a cleared halt lets the same token claim"
    );
    assert_eq!(storage.get_release_signatures(id).await?.len(), 1);
    Ok(())
}

/// A row with a landed remint was already refunded, so the release claim refuses
/// it even with a valid token: paying it out would credit the user twice.
#[tokio::test(flavor = "multi_thread")]
async fn claim_is_refused_for_a_reminted_row() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim_reminted",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query(
        "UPDATE transactions SET status = 'processing', landed_remint_signature = 'remint-landed'
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await?;
    let token = updated_at_of(&pool, id).await;

    let refused = storage
        .claim_and_persist_signature(id, token, "sig-reminted".to_string(), 1, None)
        .await?;

    assert!(refused.is_none(), "a reminted row must not be released");
    assert!(storage.get_release_signatures(id).await?.is_empty());
    Ok(())
}

/// The halt sweep must copy a journal that a concurrent claim commits while the
/// sweep waits on its row lock, or the quarantined row carries no evidence and
/// can never clear itself.
#[tokio::test(flavor = "multi_thread")]
async fn quarantine_copies_the_journal_of_a_claim_it_waited_on(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let nonce = 100_i64;
    let signature = "claim-release-signature";
    let last_valid_block_height = 777_i64;

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "quarantine_race",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query(
        "UPDATE transactions SET status = 'processing', withdrawal_nonce = $2 WHERE id = $1",
    )
    .bind(id)
    .bind(nonce)
    .execute(&pool)
    .await?;

    // Mirrors claim_and_persist_signature, held open so the sweep has to wait on it.
    let mut claim = pool.begin().await?;
    sqlx::query(
        "UPDATE transactions SET updated_at = NOW() WHERE id = $1 AND status = 'processing'",
    )
    .bind(id)
    .execute(&mut *claim)
    .await?;

    let sweep_storage = storage.clone();
    let sweep = tokio::spawn(async move {
        sweep_storage
            .quarantine_active_withdrawals(None, Some(nonce))
            .await
    });
    wait_for_lock_waiter(&pool, &sweep).await;

    sqlx::query(
        "INSERT INTO pending_release_signatures (transaction_id, signature, last_valid_block_height)
         VALUES ($1, $2, $3)",
    )
    .bind(id)
    .bind(signature)
    .bind(last_valid_block_height)
    .execute(&mut *claim)
    .await?;
    claim.commit().await?;

    assert_eq!(sweep.await??, 1);
    let (status, signatures, heights): (String, Option<Vec<String>>, Option<Vec<i64>>) =
        sqlx::query_as(
            "SELECT status::text, remint_signatures, remint_last_valid_block_heights
             FROM transactions WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(status, "manual_review");
    assert_eq!(signatures, Some(vec![signature.to_string()]));
    assert_eq!(heights, Some(vec![last_valid_block_height]));
    let stalled = storage
        .get_stalled_withdrawals_with_signatures(TransactionStatus::ManualReview, 0, 100)
        .await?;
    assert_eq!(
        stalled.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![id],
        "the copied journal lets the row clear itself"
    );
    Ok(())
}

/// Waits until some backend is blocked on a lock. Panics if none does, so a
/// regression fails the test instead of hanging it. Returns early if `task`
/// already finished, so the caller's await surfaces its real error.
async fn wait_for_lock_waiter<T>(pool: &PgPool, task: &tokio::task::JoinHandle<T>) {
    for _ in 0..500 {
        if task.is_finished() {
            return;
        }
        let waiting: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
        )
        .fetch_one(pool)
        .await
        .expect("read pg_stat_activity");
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the quarantine sweep never waited on the claim's row lock");
}

/// A halt-refused row that never broadcast goes back to Pending without spending a
/// requeue attempt; a row with a journaled attempt, a stale token or no halt stays put.
#[tokio::test(flavor = "multi_thread")]
async fn halted_claim_requeues_only_an_unsent_row() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let lock = |sig: &'static str| {
        let storage = &storage;
        let pool = &pool;
        async move {
            let id = storage
                .insert_db_transaction(&make_db_transaction(sig, TransactionType::Deposit))
                .await?;
            storage
                .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
                .await?;
            sqlx::query("UPDATE transactions SET recovery_requeue_attempts = 3 WHERE id = $1")
                .bind(id)
                .execute(pool)
                .await?;
            Ok::<_, Box<dyn std::error::Error>>((id, updated_at_of(pool, id).await))
        }
    };

    let (unsent, unsent_token) = lock("requeue_unsent").await?;
    assert!(
        !storage.requeue_halted_claim(unsent, unsent_token).await?,
        "no halt, no requeue"
    );

    let (journaled, journaled_token) = lock("requeue_journaled").await?;
    let journaled_token = storage
        .claim_and_persist_signature(journaled, journaled_token, "sig-sent".to_string(), 1, None)
        .await?
        .expect("claim before the halt");

    storage.set_reconciliation_halt("test halt").await?;
    let stale = unsent_token - chrono::Duration::seconds(1);
    assert!(
        !storage.requeue_halted_claim(unsent, stale).await?,
        "stale token"
    );
    assert!(
        !storage
            .requeue_halted_claim(journaled, journaled_token)
            .await?,
        "a row that may have broadcast is left for recovery"
    );
    assert!(storage.requeue_halted_claim(unsent, unsent_token).await?);

    let (status, attempts): (String, i32) = sqlx::query_as(
        "SELECT status::text, recovery_requeue_attempts FROM transactions WHERE id = $1",
    )
    .bind(unsent)
    .fetch_one(&pool)
    .await?;
    assert_eq!(status, "pending");
    assert_eq!(attempts, 3, "a halt spends no requeue attempt");
    let (status,): (String,) =
        sqlx::query_as("SELECT status::text FROM transactions WHERE id = $1")
            .bind(journaled)
            .fetch_one(&pool)
            .await?;
    assert_eq!(status, "processing");
    Ok(())
}

/// A claim the operator refused in process goes back to Pending with no halt row, spending no
/// requeue attempt; a row with a journaled attempt or a stale token stays put.
#[tokio::test(flavor = "multi_thread")]
async fn requeue_unclaimed_returns_a_processing_row_to_pending(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let lock = |sig: &'static str| {
        let storage = &storage;
        let pool = &pool;
        async move {
            let id = storage
                .insert_db_transaction(&make_db_transaction(sig, TransactionType::Deposit))
                .await?;
            storage
                .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
                .await?;
            sqlx::query("UPDATE transactions SET recovery_requeue_attempts = 3 WHERE id = $1")
                .bind(id)
                .execute(pool)
                .await?;
            Ok::<_, Box<dyn std::error::Error>>((id, updated_at_of(pool, id).await))
        }
    };

    let (unsent, unsent_token) = lock("unclaimed_unsent").await?;
    let (journaled, journaled_token) = lock("unclaimed_journaled").await?;
    let journaled_token = storage
        .claim_and_persist_signature(journaled, journaled_token, "sig-sent".to_string(), 1, None)
        .await?
        .expect("claim");

    let stale = unsent_token - chrono::Duration::seconds(1);
    assert!(
        !storage.requeue_unclaimed(unsent, stale).await?,
        "stale token"
    );
    assert!(
        !storage
            .requeue_unclaimed(journaled, journaled_token)
            .await?,
        "a row that may have broadcast is left for recovery"
    );
    assert!(storage.requeue_unclaimed(unsent, unsent_token).await?);
    assert!(storage.is_reconciliation_halted().await?.is_none());

    let (status, attempts): (String, i32) = sqlx::query_as(
        "SELECT status::text, recovery_requeue_attempts FROM transactions WHERE id = $1",
    )
    .bind(unsent)
    .fetch_one(&pool)
    .await?;
    assert_eq!(status, "pending");
    assert_eq!(attempts, 3, "no requeue attempt spent");
    Ok(())
}

/// Claiming the same signature twice yields a single row (ON CONFLICT
/// (signature) DO NOTHING), even though each claim owns the current token.
#[tokio::test(flavor = "multi_thread")]
async fn claim_dedups_signature_on_conflict() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim_dedup",
            TransactionType::Deposit,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 100)
        .await?;

    let token1 = updated_at_of(&pool, id).await;
    let token2 = storage
        .claim_and_persist_signature(id, token1, "dup-sig".to_string(), 1, None)
        .await?
        .expect("the first claim must own the fetch-time token");
    // The first claim's returned epoch is presented directly as the second
    // claim's token, pinning that a returned epoch is a valid next CAS token.
    // The re-inserted duplicate signature must be deduped.
    assert!(storage
        .claim_and_persist_signature(id, token2, "dup-sig".to_string(), 999, None)
        .await?
        .is_some());
    assert_eq!(
        storage.get_release_signatures(id).await?.len(),
        1,
        "a duplicate signature must persist only once"
    );
    Ok(())
}

// ── Sender lock: ownership probe and the connection fence ────────────────────
//
// The heartbeat and the write fence both rest on one claim: for a sender key,
// the session is alive if and only if the lock is held. These tests exercise
// that against a real backend, including the case the whole design exists for,
// a session terminated underneath a running sender.

/// Mirrors the truncate lock id, used only to prove the probe cannot confuse it for ours.
const TRUNCATE_ADVISORY_LOCK_ID: i64 = 0x0043_4F4E_5452_5543;

async fn container_url(container: &testcontainers::ContainerAsync<Postgres>) -> String {
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    format!("postgres://postgres:password@{host}:{port}/db_test")
}

async fn pg_connect(url: &str) -> sqlx::PgConnection {
    use sqlx::Connection;
    sqlx::PgConnection::connect(url).await.unwrap()
}

/// I1. The `(classid << 32) | objid` reassembly plus `objsubid = 1` plus the
/// `pid` filter is the entire correctness of the heartbeat, and the two sender
/// keys share a `classid`, so a `classid`-only filter would pass hand review and
/// fail here. The final clause records executably why `pg_try_advisory_lock`
/// cannot be substituted, so a future simplification cannot land silently.
#[tokio::test]
async fn probe_distinguishes_held_from_free_and_from_other_keys(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let escrow = sender_lock_key(ProgramType::Escrow);
    let withdraw = sender_lock_key(ProgramType::Withdraw);
    assert_ne!(escrow, withdraw);

    let mut holder = pg_connect(&url).await;
    let mut bystander = pg_connect(&url).await;

    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(escrow)
        .fetch_one(&mut holder)
        .await?;
    assert!(acquired);

    assert!(probe_advisory_lock_held(&mut holder, escrow).await?);
    assert!(
        !probe_advisory_lock_held(&mut holder, withdraw).await?,
        "the two sender keys share a classid, so objid must be part of the match"
    );
    assert!(!probe_advisory_lock_held(&mut holder, TRUNCATE_ADVISORY_LOCK_ID).await?);

    for key in [escrow, withdraw, TRUNCATE_ADVISORY_LOCK_ID] {
        assert!(
            !probe_advisory_lock_held(&mut bystander, key).await?,
            "a session holding nothing must see nothing, even for a key another session holds"
        );
    }

    release_advisory_lock(&mut holder, escrow).await?;
    assert!(
        !probe_advisory_lock_held(&mut holder, escrow).await?,
        "the probe must observe the release"
    );
    let reacquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(escrow)
        .fetch_one(&mut holder)
        .await?;
    assert!(
        reacquired,
        "pg_try_advisory_lock returns true on a free lock, which is exactly why it \
         cannot be used as the ownership probe"
    );
    Ok(())
}

async fn remint_columns_of(
    pool: &PgPool,
    id: i64,
) -> Result<(Option<Vec<String>>, Option<Vec<i64>>), Box<dyn std::error::Error>> {
    let row: (Option<Vec<String>>, Option<Vec<i64>>) = sqlx::query_as(
        "SELECT remint_signatures, remint_last_valid_block_heights FROM transactions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

/// I3: the quarantine CAS stores the evidence in the same statement that flips
/// the status, and a `None` call leaves the columns exactly as they were.
#[tokio::test(flavor = "multi_thread")]
async fn quarantine_cas_writes_signatures_and_coalesces_none(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let sigs = vec!["sig-quarantine".to_string()];

    let with_sigs = seed_with_status(
        &pool,
        &storage,
        "q3_write",
        TransactionType::Withdrawal,
        "processing",
    )
    .await?;
    let captured = updated_at_of(&pool, with_sigs).await;
    let quarantined = storage
        .try_quarantine_processing(
            with_sigs,
            captured,
            Some(sigs.clone()),
            Some(vec![777i64]),
            None,
        )
        .await?;
    assert!(quarantined, "fresh CAS must succeed");
    assert_eq!(status_of(&pool, with_sigs).await, "manual_review");
    let (stored_sigs, stored_heights) = remint_columns_of(&pool, with_sigs).await?;
    assert_eq!(stored_sigs, Some(sigs));
    assert_eq!(stored_heights, Some(vec![777i64]));

    // NOW() is the transaction timestamp, so these two agree only if the status
    // flip and the column write happened in one statement. A "write columns,
    // then CAS" pair would leave two distinct timestamps (and the CAS could
    // never match, since the first write already bumped updated_at).
    let (updated, processed): (chrono::DateTime<Utc>, Option<chrono::DateTime<Utc>>) =
        sqlx::query_as("SELECT updated_at, processed_at FROM transactions WHERE id = $1")
            .bind(with_sigs)
            .fetch_one(&pool)
            .await?;
    assert!(updated > captured, "the trigger must bump updated_at");
    assert_eq!(
        Some(updated),
        processed,
        "one statement means one NOW(); a second write would desync these"
    );

    // A None call must not erase columns an earlier transition already wrote.
    let preloaded = seed_with_status(
        &pool,
        &storage,
        "q3_keep",
        TransactionType::Withdrawal,
        "processing",
    )
    .await?;
    set_remint_signatures(&pool, preloaded, Some(vec!["sig-existing".to_string()])).await?;
    let captured = updated_at_of(&pool, preloaded).await;
    assert!(
        storage
            .try_quarantine_processing(preloaded, captured, None, None, None)
            .await?
    );
    let (kept_sigs, kept_heights) = remint_columns_of(&pool, preloaded).await?;
    assert_eq!(kept_sigs, Some(vec!["sig-existing".to_string()]));
    assert_eq!(kept_heights, Some(vec![0i64]));

    // A losing racer writes nothing at all, columns included.
    let stale_row = seed_with_status(
        &pool,
        &storage,
        "q3_stale",
        TransactionType::Withdrawal,
        "processing",
    )
    .await?;
    let stale = updated_at_of(&pool, stale_row).await - chrono::Duration::seconds(60);
    assert!(
        !storage
            .try_quarantine_processing(
                stale_row,
                stale,
                Some(vec!["sig-race".to_string()]),
                Some(vec![1]),
                None
            )
            .await?
    );
    assert_eq!(status_of(&pool, stale_row).await, "processing");
    assert_eq!(remint_columns_of(&pool, stale_row).await?, (None, None));
    Ok(())
}

/// A fenced write on a killed session must fail, not apply, and must cancel the operator.
#[tokio::test]
async fn fenced_write_on_a_killed_session_fails_and_does_not_apply(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    let operator = CancellationToken::new();

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "fence-kill",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query("UPDATE transactions SET status = 'processing' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    let key = sender_lock_key(ProgramType::Escrow);
    let _guard = storage
        .try_acquire_sender_lock(key, "escrow", operator.clone(), Duration::from_secs(3600))
        .await?
        .expect("the lock must be free");

    // Kill the backend that holds the lock, from a different session.
    let mut killer = pg_connect(&url).await;
    let pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1 \
         AND granted AND ((classid::bigint << 32) | objid::bigint) = $1",
    )
    .bind(key)
    .fetch_one(&mut killer)
    .await?;
    let _: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut killer)
        .await?;

    let result = storage.try_park_processing(id).await;
    assert!(
        result.is_err(),
        "a fenced write on a dead session must fail, got {result:?}"
    );
    assert!(
        operator.is_cancelled(),
        "an unprovable fenced write must cancel the operator"
    );

    let status: String = sqlx::query_scalar("SELECT status::text FROM transactions WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(
        status, "processing",
        "the refused write must not have applied"
    );
    Ok(())
}

/// A booting operator whose lock dies mid-preflight must not complete a pending_remint
/// row, because the replacement holding the lock may already be reminting it. A
/// manual_review row has no owner, so its completion must not depend on the lock.
#[tokio::test]
async fn completing_a_pending_remint_after_the_lock_is_lost_does_not_apply(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let pending_remint = storage
        .insert_db_transaction(&make_db_transaction(
            "boot-pending-remint",
            TransactionType::Withdrawal,
        ))
        .await?;
    let manual_review = storage
        .insert_db_transaction(&make_db_transaction(
            "boot-manual-review",
            TransactionType::Withdrawal,
        ))
        .await?;
    for (id, status) in [
        (pending_remint, "pending_remint"),
        (manual_review, "manual_review"),
    ] {
        sqlx::query("UPDATE transactions SET status = $2::transaction_status WHERE id = $1")
            .bind(id)
            .bind(status)
            .execute(&pool)
            .await?;
    }

    let key = sender_lock_key(ProgramType::Withdraw);
    let _guard = storage
        .try_acquire_sender_lock(
            key,
            "withdraw",
            CancellationToken::new(),
            Duration::from_secs(3600),
        )
        .await?
        .expect("the lock must be free");

    let mut killer = pg_connect(&url).await;
    let pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1 \
         AND granted AND ((classid::bigint << 32) | objid::bigint) = $1",
    )
    .bind(key)
    .fetch_one(&mut killer)
    .await?;
    let _: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut killer)
        .await?;

    // The replacement takes over the lock before the old preflight gets to write.
    let replacement = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: url.clone(),
            max_connections: 2,
        })
        .await?,
    );
    let _replacement_guard = replacement
        .try_acquire_sender_lock(key, "withdraw", CancellationToken::new(), Duration::ZERO)
        .await?
        .expect("a killed holder must leave the lock free");

    let result = storage
        .try_complete_stalled_withdrawal(
            pending_remint,
            updated_at_of(&pool, pending_remint).await,
            TransactionStatus::PendingRemint,
            Some("sig-release-landed".to_string()),
        )
        .await;
    assert!(
        result.is_err(),
        "completing a pending_remint row without the lock must fail, got {result:?}"
    );
    assert_eq!(status_of(&pool, pending_remint).await, "pending_remint");

    assert!(
        storage
            .try_complete_stalled_withdrawal(
                manual_review,
                updated_at_of(&pool, manual_review).await,
                TransactionStatus::ManualReview,
                Some("sig-release-landed".to_string()),
            )
            .await?,
        "a manual_review row must still complete without the lock"
    );
    assert_eq!(status_of(&pool, manual_review).await, "completed");
    Ok(())
}

/// The reconcile sweep awaits every completion to its outcome, so a manual_review
/// completion stuck behind someone else's row lock must fail on its own rather than
/// wait forever and wedge recovery, or boot while it holds the sender lock.
#[tokio::test]
async fn completing_a_manual_review_row_blocked_on_a_row_lock_fails_instead_of_waiting(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "blocked-manual-review",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query("UPDATE transactions SET status = 'manual_review' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let updated_at = updated_at_of(&pool, id).await;

    // An open transaction holding the row, e.g. an operator investigating it by hand.
    let mut blocker = pg_connect(&url).await;
    sqlx::query("BEGIN").execute(&mut blocker).await?;
    sqlx::query("SELECT id FROM transactions WHERE id = $1 FOR UPDATE")
        .bind(id)
        .execute(&mut blocker)
        .await?;

    let blocked = tokio::time::timeout(
        Duration::from_secs(15),
        storage.try_complete_stalled_withdrawal(
            id,
            updated_at,
            TransactionStatus::ManualReview,
            Some("sig-release-landed".to_string()),
        ),
    )
    .await
    .expect("a blocked completion must give up on its own, not wait for the row lock");
    assert!(
        blocked.is_err(),
        "a completion that could not take the row lock must fail, got {blocked:?}"
    );
    assert_eq!(status_of(&pool, id).await, "manual_review");

    sqlx::query("ROLLBACK").execute(&mut blocker).await?;
    assert!(
        storage
            .try_complete_stalled_withdrawal(
                id,
                updated_at,
                TransactionStatus::ManualReview,
                Some("sig-release-landed".to_string()),
            )
            .await?,
        "once the lock is gone the completion must apply"
    );
    assert_eq!(status_of(&pool, id).await, "completed");
    Ok(())
}

/// Completion first: a row completed on release evidence has nothing left to refund,
/// so a remint claim against it must be refused and must leave the journal untouched,
/// supersedes included, or the sender would broadcast a MintTo for a paid withdrawal.
#[tokio::test]
async fn remint_claim_on_a_completed_row_is_refused_and_writes_nothing(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _container) = start_postgres().await?;

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim-after-completion",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let dead_attempt = "remint-dead".to_string();
    assert_eq!(
        storage
            .claim_remint_attempt(id, dead_attempt.clone(), 100, None, &[])
            .await?,
        RemintClaim::Claimed
    );

    // Whichever writer completed it, the claim must see the row has moved.
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    assert_eq!(
        storage
            .claim_remint_attempt(
                id,
                "remint-after-completion".to_string(),
                200,
                None,
                std::slice::from_ref(&dead_attempt),
            )
            .await?,
        RemintClaim::RowMoved,
        "a claim on a completed row must not authorize a broadcast"
    );
    let journal: Vec<(String, bool)> = sqlx::query_as(
        "SELECT signature, superseded FROM pending_remint_signatures WHERE transaction_id = $1",
    )
    .bind(id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        journal,
        vec![(dead_attempt, false)],
        "a refused claim must neither journal its attempt nor retire the old one"
    );
    assert_eq!(status_of(&pool, id).await, "completed");
    Ok(())
}

/// A release recorded for the row's nonce means it paid out. The claim must refuse, write
/// nothing, and say why, so the sender escalates instead of treating it as a moved row.
#[tokio::test]
async fn remint_claim_refused_when_a_release_was_observed() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _container) = start_postgres().await?;

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim-after-observed-release",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query(
        "UPDATE transactions SET status = 'pending_remint', withdrawal_nonce = 77 WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await?;
    let dead_attempt = "remint-dead".to_string();
    assert_eq!(
        storage
            .claim_remint_attempt(id, dead_attempt.clone(), 100, None, &[])
            .await?,
        RemintClaim::Claimed
    );
    storage
        .insert_observed_releases_batch(&[DbObservedRelease {
            withdrawal_nonce: 77,
            signature: "release-landed".to_string(),
            slot: 500,
            amount: None,
        }])
        .await?;

    assert_eq!(
        storage
            .claim_remint_attempt(
                id,
                "remint-after-release".to_string(),
                200,
                None,
                std::slice::from_ref(&dead_attempt),
            )
            .await?,
        RemintClaim::ReleaseObserved,
        "a paid-out nonce must not be refunded, and must not look like a moved row"
    );
    let journal: Vec<(String, bool)> = sqlx::query_as(
        "SELECT signature, superseded FROM pending_remint_signatures WHERE transaction_id = $1",
    )
    .bind(id)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        journal,
        vec![(dead_attempt, false)],
        "a refused claim must neither journal its attempt nor retire the old one"
    );
    assert_eq!(status_of(&pool, id).await, "pending_remint");
    Ok(())
}

/// A row another owner has moved off `pending_remint` is a moved row even when a release is
/// on record, so the sender leaves it alone instead of writing ManualReview over it.
#[tokio::test]
async fn remint_claim_on_a_moved_row_with_a_release_reports_row_moved(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _container) = start_postgres().await?;

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "claim-moved-with-release",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query(
        "UPDATE transactions SET status = 'processing', withdrawal_nonce = 78 WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await?;
    storage
        .insert_observed_releases_batch(&[DbObservedRelease {
            withdrawal_nonce: 78,
            signature: "release-landed".to_string(),
            slot: 500,
            amount: None,
        }])
        .await?;

    assert_eq!(
        storage
            .claim_remint_attempt(id, "remint".to_string(), 200, None, &[])
            .await?,
        RemintClaim::RowMoved
    );
    assert_eq!(status_of(&pool, id).await, "processing");
    Ok(())
}

/// Claim first: a completion that read the row before the claim must not land after
/// it, because the claimed MintTo is about to broadcast. The claim bumps the row's
/// version, so the completion's pinned `updated_at` no longer matches.
#[tokio::test]
async fn completion_read_before_a_remint_claim_does_not_apply(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _container) = start_postgres().await?;

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "completion-after-claim",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let read_before_claim = updated_at_of(&pool, id).await;

    assert_eq!(
        storage
            .claim_remint_attempt(id, "remint-sig".to_string(), 100, None, &[])
            .await?,
        RemintClaim::Claimed
    );

    assert!(
        !storage
            .try_complete_stalled_withdrawal(
                id,
                read_before_claim,
                TransactionStatus::PendingRemint,
                Some("sig-release-landed".to_string()),
            )
            .await?,
        "a completion pinned before the claim must not complete a row being reminted"
    );
    assert_eq!(status_of(&pool, id).await, "pending_remint");
    Ok(())
}

/// A constraint violation means the server answered, so it must not read as lock loss.
#[tokio::test]
async fn database_error_on_a_fenced_write_does_not_cancel_the_operator(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _container) = start_postgres().await?;
    let operator = CancellationToken::new();

    let first = storage
        .insert_db_transaction(&make_db_transaction(
            "fence-dup-a",
            TransactionType::Withdrawal,
        ))
        .await?;
    let second = storage
        .insert_db_transaction(&make_db_transaction(
            "fence-dup-b",
            TransactionType::Withdrawal,
        ))
        .await?;
    for id in [first, second] {
        sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await?;
    }

    let _guard = storage
        .try_acquire_sender_lock(
            sender_lock_key(ProgramType::Escrow),
            "escrow",
            operator.clone(),
            Duration::from_secs(3600),
        )
        .await?
        .expect("the lock must be free");

    // The signature column is globally unique, so re-using one is a plain 23505 from a live backend.
    assert_eq!(
        storage
            .claim_remint_attempt(first, "shared-signature".to_string(), 10, None, &[])
            .await?,
        RemintClaim::Claimed
    );
    let err = storage
        .claim_remint_attempt(second, "shared-signature".to_string(), 20, None, &[])
        .await
        .expect_err("the duplicate signature must surface the constraint violation");

    assert!(
        !operator.is_cancelled(),
        "an application error must not cancel the operator; got {err}"
    );
    // The session is still healthy, so the next fenced write still works.
    assert_eq!(
        storage
            .claim_remint_attempt(second, "distinct-signature".to_string(), 20, None, &[])
            .await?,
        RemintClaim::Claimed
    );
    Ok(())
}

/// Graceful release must really unlock, and only a separate pool taking the key proves it.
#[tokio::test]
async fn graceful_release_frees_the_lock_for_a_different_pool(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    let operator = CancellationToken::new();
    let key = sender_lock_key(ProgramType::Escrow);

    let guard = storage
        .try_acquire_sender_lock(key, "escrow", operator.clone(), Duration::from_secs(3600))
        .await?
        .expect("the lock must be free");

    let other = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: url.clone(),
            max_connections: 2,
        })
        .await?,
    );
    assert!(
        other
            .try_acquire_sender_lock(key, "escrow", CancellationToken::new(), Duration::ZERO)
            .await?
            .is_none(),
        "a second holder must be refused while the first holds the lock"
    );

    // The Noop arm only exists under the mock-storage feature.
    #[allow(unreachable_patterns)]
    match guard {
        SenderLockGuard::Postgres(handle) => handle.stop_and_wait().await,
        _ => panic!("postgres storage must yield the Postgres guard"),
    }

    assert!(
        other
            .try_acquire_sender_lock(key, "escrow", CancellationToken::new(), Duration::ZERO)
            .await?
            .is_some(),
        "an explicit release must hand the lock to a different pool"
    );
    assert!(
        !operator.is_cancelled(),
        "a graceful release must never look like a lock loss"
    );
    Ok(())
}

/// A fenced write queued behind a row lock a pool connection holds must lose to
/// the server-side `lock_timeout`, not to the client-side write timeout. The
/// server error is re-probed, found to be an ordinary application error on a
/// live session, and must leave both the operator and the connection intact.
/// Losing this race the other way would discard the connection and shut the
/// operator down for nothing more than contention.
#[tokio::test]
async fn fenced_write_blocked_on_a_row_lock_does_not_cancel_the_operator(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let operator = CancellationToken::new();

    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "fence-rowlock",
            TransactionType::Withdrawal,
        ))
        .await?;
    sqlx::query("UPDATE transactions SET status = 'processing' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    let _guard = storage
        .try_acquire_sender_lock(
            sender_lock_key(ProgramType::Escrow),
            "escrow",
            operator.clone(),
            Duration::from_secs(3600),
        )
        .await?
        .expect("the lock must be free");

    // Hold the row from another session for longer than lock_timeout but under the write timeout.
    let mut blocker = pg_connect(&container_url(&container).await).await;
    sqlx::query("BEGIN").execute(&mut blocker).await?;
    sqlx::query("SELECT 1 FROM transactions WHERE id = $1 FOR UPDATE")
        .bind(id)
        .execute(&mut blocker)
        .await?;

    let started = std::time::Instant::now();
    let blocked = storage.try_park_processing(id).await;
    let elapsed = started.elapsed();

    sqlx::query("ROLLBACK").execute(&mut blocker).await?;

    assert!(blocked.is_err(), "the blocked write must fail, not hang");
    // A margin, not just "under 5s". At 5s the client timeout fires instead and
    // the operator dies, so any lock_timeout raised into the gap below it has to
    // fail here rather than pass by a tenth of a second. This bound plus the
    // no-cancel assertion is what pins the two settings in the right order.
    assert!(
        elapsed < Duration::from_secs(4),
        "lock_timeout must fire well before the client write timeout; took {elapsed:?}"
    );
    assert!(
        !operator.is_cancelled(),
        "row-lock contention is not lock loss and must not cancel the operator"
    );
    // The connection was never discarded, so the fence still works afterwards.
    assert!(
        storage.try_park_processing(id).await?,
        "the lock connection must survive a contended write"
    );
    Ok(())
}

// ── journaled blockhash slot ──────────────────────────────────────────────────

/// The slot the broadcast blockhash was read at round-trips through both
/// journals, and a write that has none reads back as NULL rather than 0, which
/// would claim the transaction could not predate genesis.
#[tokio::test]
async fn blockhash_slot_round_trips_and_stays_null_when_absent(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _container) = start_postgres().await?;

    let txn = make_db_transaction("slot_round_trip", TransactionType::Withdrawal);
    let id = storage.insert_db_transaction(&txn).await?;
    sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;

    storage
        .insert_release_signature(id, "sig-with-slot".to_string(), 1_000, Some(400))
        .await?;
    storage
        .insert_release_signature(id, "sig-without-slot".to_string(), 1_000, None)
        .await?;

    let rows = storage.get_release_signatures(id).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].blockhash_slot,
        Some(400),
        "the slot must round-trip"
    );
    assert_eq!(
        rows[1].blockhash_slot, None,
        "a write with no slot must stay NULL, never default to 0"
    );

    assert_eq!(
        storage
            .claim_remint_attempt(id, "remint-sig".to_string(), 2_000, Some(1_500), &[])
            .await?,
        RemintClaim::Claimed
    );
    let remints = storage.get_remint_signatures(id).await?;
    assert_eq!(remints.len(), 1);
    assert_eq!(
        remints[0].blockhash_slot,
        Some(1_500),
        "the remint journal must carry the slot too"
    );

    Ok(())
}

// ── Live-state lock ───────────────────────────────────────────────────────────
//
// The lock that keeps live indexer/operator workers and a destructive resync off
// the same database at once. Workers take it shared, resync takes it exclusive.

/// A storage handle on its own pool, standing in for a separate process.
async fn connect_storage(url: &str) -> Storage {
    Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: url.to_string(),
            max_connections: 5,
        })
        .await
        .expect("connect"),
    )
}

/// Kill whichever backend holds `key`, standing in for a failover or an idle-session reap.
async fn terminate_advisory_lock_holder(url: &str, key: i64) {
    let mut conn = pg_connect(url).await;
    let pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1 \
         AND granted AND ((classid::bigint << 32) | objid::bigint) = $1",
    )
    .bind(key)
    .fetch_one(&mut conn)
    .await
    .expect("exactly one backend must hold the key");
    let _: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut conn)
        .await
        .expect("terminate");
}

/// Count every loss reason for one role. The counter is process-global, so a test
/// asserting an exact value must own its role label.
fn live_lock_lost_total(role: &str) -> f64 {
    ["not_held", "probe_error", "probe_timeout"]
        .iter()
        .map(|reason| {
            LIVE_STATE_LOCK_LOST
                .with_label_values(&[role, reason])
                .get()
        })
        .sum()
}

/// Every backend holding the live-state key, with the mode it holds it in. Read
/// from a bystander session so it reports the server's view, not ours.
async fn live_lock_holders(url: &str) -> Vec<String> {
    let mut conn = pg_connect(url).await;
    sqlx::query_scalar::<_, String>(
        "SELECT mode FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1 \
         AND granted AND ((classid::bigint << 32) | objid::bigint) = $1",
    )
    .bind(LIVE_STATE_LOCK_KEY)
    .fetch_all(&mut conn)
    .await
    .expect("holder query")
}

/// Take the lock through the public storage API, as every production caller does.
async fn take_live_lock(
    storage: &Storage,
    mode: LiveLockMode,
    role: &'static str,
    heartbeat: Duration,
) -> Result<LiveLockGuard, private_channel_indexer::error::StorageError> {
    storage
        .try_acquire_live_lock(mode, role, CancellationToken::new(), heartbeat)
        .await
}

/// I1. The whole guarantee in one test: workers coexist, resync is refused while
/// any of them is up, and once resync holds the lock no worker can start. Both
/// directions matter, since only one of them is the destructive case.
#[tokio::test]
async fn shared_holders_coexist_and_exclude_exclusive() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let worker_a = connect_storage(&url).await;
    let worker_b = connect_storage(&url).await;

    let a = take_live_lock(&worker_a, LiveLockMode::Shared, "i1_a", Duration::ZERO).await?;
    let b = take_live_lock(&worker_b, LiveLockMode::Shared, "i1_b", Duration::ZERO).await?;
    assert_eq!(
        live_lock_holders(&url).await.len(),
        2,
        "two shared holders must both hold the key"
    );

    // Resync is refused while either worker is live.
    let resync_storage = connect_storage(&url).await;
    let refused = take_live_lock(
        &resync_storage,
        LiveLockMode::Exclusive,
        "i1_resync",
        Duration::ZERO,
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(
                private_channel_indexer::error::StorageError::LiveStateLockHeld {
                    requested: LiveLockMode::Exclusive
                }
            )
        ),
        "resync must be refused while workers hold the lock, got {refused:?}"
    );

    a.stop_and_wait().await;
    b.stop_and_wait().await;
    assert!(
        live_lock_holders(&url).await.is_empty(),
        "stopping every worker must free the key"
    );

    // With the workers gone resync gets in, and now it locks them out.
    let resync = take_live_lock(
        &resync_storage,
        LiveLockMode::Exclusive,
        "i1_resync",
        Duration::ZERO,
    )
    .await?;
    let late_worker = connect_storage(&url).await;
    let refused = take_live_lock(
        &late_worker,
        LiveLockMode::Shared,
        "i1_late",
        Duration::ZERO,
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(
                private_channel_indexer::error::StorageError::LiveStateLockHeld {
                    requested: LiveLockMode::Shared
                }
            )
        ),
        "a worker starting during a resync must be refused, got {refused:?}"
    );

    resync.stop_and_wait().await;
    Ok(())
}

/// I2. The lock session must not be a pooled connection. Shutdown closes the pool
/// and waits for anything checked out, so a pooled holder would stall every
/// shutdown of every role until that wait timed out.
#[tokio::test]
async fn pool_close_does_not_wait_on_the_live_lock() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let storage = connect_storage(&url).await;
    let guard = take_live_lock(&storage, LiveLockMode::Shared, "i2", Duration::ZERO).await?;

    let started = tokio::time::Instant::now();
    storage.close().await?;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(5),
        "closing the pool must not wait on the lock session, took {elapsed:?}"
    );
    assert_eq!(
        live_lock_holders(&url).await.len(),
        1,
        "the lock must survive its pool being closed, since the caller still holds it"
    );

    guard.stop_and_wait().await;
    Ok(())
}

/// I3. A killed backend frees the lock server-side while the process keeps running
/// on its other connections. Only the heartbeat notices, and it must stop the role.
#[tokio::test]
async fn terminated_backend_cancels_the_role_token() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let role = "i3_terminated";
    let before = live_lock_lost_total(role);
    let storage = connect_storage(&url).await;
    let token = CancellationToken::new();
    let _guard = storage
        .try_acquire_live_lock(
            LiveLockMode::Shared,
            role,
            token.clone(),
            Duration::from_secs(1),
        )
        .await?;

    terminate_advisory_lock_holder(&url, LIVE_STATE_LOCK_KEY).await;

    assert!(
        tokio::time::timeout(Duration::from_secs(20), token.cancelled())
            .await
            .is_ok(),
        "losing the live-state lock must stop the role"
    );
    assert!(
        live_lock_lost_total(role) >= before + 1.0,
        "losing the live-state lock must be counted"
    );
    Ok(())
}

/// I4. Dropping the guard must end the session, or the lock would linger and keep
/// refusing the next resync (or the next worker) with nothing actually holding it.
#[tokio::test]
async fn guard_drop_frees_the_lock() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let storage = connect_storage(&url).await;
    let guard = take_live_lock(&storage, LiveLockMode::Exclusive, "i4", Duration::ZERO).await?;
    assert_eq!(live_lock_holders(&url).await.len(), 1);
    drop(guard);

    // Drop only signals the task, so poll until the close lands.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let taker = connect_storage(&url).await;
    loop {
        if take_live_lock(&taker, LiveLockMode::Exclusive, "i4_next", Duration::ZERO)
            .await
            .is_ok()
        {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "dropping the guard must free the lock"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The runbook tells an operator to find the lock by its decimal key and to read
/// the mode column to tell a worker from a resync. Both are copied by hand into
/// SQL there, so pin them here rather than let the runbook rot into a query that
/// silently returns nothing during an incident.
#[tokio::test]
async fn runbook_query_finds_each_mode_by_its_documented_key(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    assert_eq!(
        LIVE_STATE_LOCK_KEY, 5_497_019_676_134_429_780,
        "the key in live_state_lock_runbook.md must match the code"
    );

    let worker = connect_storage(&url).await;
    let worker_lock =
        take_live_lock(&worker, LiveLockMode::Shared, "rb_worker", Duration::ZERO).await?;
    assert_eq!(
        live_lock_holders(&url).await,
        vec!["ShareLock".to_string()],
        "the runbook reads a worker as ShareLock"
    );
    worker_lock.stop_and_wait().await;

    let resync = connect_storage(&url).await;
    let resync_lock = take_live_lock(
        &resync,
        LiveLockMode::Exclusive,
        "rb_resync",
        Duration::ZERO,
    )
    .await?;
    assert_eq!(
        live_lock_holders(&url).await,
        vec!["ExclusiveLock".to_string()],
        "the runbook reads a resync as ExclusiveLock"
    );
    resync_lock.stop_and_wait().await;
    Ok(())
}

/// I5. The synchronous check resync runs immediately before it drops tables. It
/// must answer from the server, not from a cached belief, so a lock lost between
/// two heartbeats cannot let the destruction through.
#[tokio::test]
async fn ensure_held_reports_loss() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;

    let storage = connect_storage(&url).await;
    let guard = take_live_lock(&storage, LiveLockMode::Exclusive, "i5", Duration::ZERO).await?;
    assert!(
        guard.ensure_held().await.is_ok(),
        "a held lock must prove itself"
    );

    terminate_advisory_lock_holder(&url, LIVE_STATE_LOCK_KEY).await;
    assert!(
        guard.ensure_held().await.is_err(),
        "a lost lock must fail the check that guards the drop"
    );
    Ok(())
}

/// I11. A host that vanishes sends no FIN, so without these the lock backend sits
/// in recv() holding the key until the OS default expires, about two hours. That
/// blocks every resync while nothing is actually running. Postgres reports 0 over
/// a unix socket; the test container speaks TCP.
#[tokio::test]
async fn the_lock_session_sets_its_own_tcp_keepalives() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, _storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    let mut conn = pg_connect(&url).await;

    apply_lock_session_keepalives(&mut conn).await;

    let settings: Vec<(String, String)> = sqlx::query_as(
        "SELECT name, setting FROM pg_settings
         WHERE name LIKE 'tcp_keepalives%' ORDER BY name",
    )
    .fetch_all(&mut conn)
    .await?;

    assert_eq!(
        settings,
        vec![
            ("tcp_keepalives_count".to_string(), "3".to_string()),
            ("tcp_keepalives_idle".to_string(), "60".to_string()),
            ("tcp_keepalives_interval".to_string(), "15".to_string()),
        ],
        "the lock session must carry its own keepalives"
    );
    Ok(())
}

// ── merged-lineage schema ─────────────────────────────────────────────────────

/// The merged schema is the union of two lineages, so it has to be checked as a
/// whole: the bitmap redesign's `observed_releases` and `release_refused_on_chain`
/// must be present, the SMT lineage's `owed_rotation_target` must be gone, and
/// re-running `init_schema` over a database the pre-merge code created must be a
/// no-op rather than a failed migration.
#[tokio::test(flavor = "multi_thread")]
async fn merged_schema_drops_owed_rotation_target_and_is_idempotent(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    let owed: Option<String> = sqlx::query_scalar(
        "SELECT column_name FROM information_schema.columns
         WHERE table_name = 'indexer_state' AND column_name = 'owed_rotation_target'",
    )
    .fetch_optional(&pool)
    .await?;
    assert!(
        owed.is_none(),
        "the SMT rotation-arming column must not exist in the merged schema"
    );

    for (table, column) in [
        ("transactions", "release_refused_on_chain"),
        ("indexer_state", "last_committed_slot"),
        ("pending_release_signatures", "blockhash_slot"),
    ] {
        let found: Option<String> = sqlx::query_scalar(
            "SELECT column_name FROM information_schema.columns
             WHERE table_name = $1 AND column_name = $2",
        )
        .bind(table)
        .bind(column)
        .fetch_optional(&pool)
        .await?;
        assert!(
            found.is_some(),
            "{table}.{column} must exist after the merge"
        );
    }

    for table in [
        "observed_releases",
        "pending_remint_signatures",
        "reconciliation_halt",
    ] {
        let found: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
            .bind(table)
            .fetch_one(&pool)
            .await?;
        assert!(found.is_some(), "{table} must exist after the merge");
    }

    // Re-running the migration over the schema it just built is what an
    // already-deployed database does on the next boot.
    storage.init_schema().await?;
    storage.init_schema().await?;

    Ok(())
}

// ── Fenced resync wipe ────────────────────────────────────────────────────────
//
// The wipe runs on the session that holds the lock, so it cannot outlive the lock, and
// deletes only the resyncing program's rows.

/// Deposit + withdrawal sides fully populated, with journals and both checkpoints.
async fn seed_both_sides(
    pool: &PgPool,
    storage: &Storage,
) -> Result<(), Box<dyn std::error::Error>> {
    let dep = seed_with_status(
        pool,
        storage,
        "dep-done",
        TransactionType::Deposit,
        "completed",
    )
    .await?;
    seed_journal(pool, "pending_release_signatures", dep, "dep-done-attempt").await?;
    seed_with_status(
        pool,
        storage,
        "dep-new",
        TransactionType::Deposit,
        "pending",
    )
    .await?;
    seed_with_status(
        pool,
        storage,
        "wd-paid",
        TransactionType::Withdrawal,
        "completed",
    )
    .await?;
    seed_with_status(
        pool,
        storage,
        "wd-reminted",
        TransactionType::Withdrawal,
        "failed_reminted",
    )
    .await?;
    let live = seed_with_status(
        pool,
        storage,
        "wd-live",
        TransactionType::Withdrawal,
        "processing",
    )
    .await?;
    seed_journal(pool, "pending_release_signatures", live, "wd-live-attempt").await?;
    let remint = seed_with_status(
        pool,
        storage,
        "wd-remint",
        TransactionType::Withdrawal,
        "pending_remint",
    )
    .await?;
    seed_journal(
        pool,
        "pending_remint_signatures",
        remint,
        "wd-remint-attempt",
    )
    .await?;
    sqlx::query(
        "INSERT INTO observed_releases (withdrawal_nonce, signature, slot) VALUES (0, 'obs-0', 5)",
    )
    .execute(pool)
    .await?;
    storage
        .upsert_mints_batch(&[DbMint::new(
            "mint_addr".to_string(),
            6,
            "token".to_string(),
            TokenAmount(1),
        )])
        .await?;
    storage
        .insert_mint_statuses_batch(&[mk_status("mint_addr", "allowed", 1, "allow-sig")])
        .await?;
    storage.update_committed_checkpoint("escrow", 111).await?;
    storage.update_committed_checkpoint("withdraw", 222).await?;
    Ok(())
}

/// Journal one broadcast attempt for `tx_id` in `table`.
async fn seed_journal(
    pool: &PgPool,
    table: &str,
    tx_id: i64,
    sig: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(&format!(
        "INSERT INTO {table} (transaction_id, signature, last_valid_block_height) VALUES ($1, $2, 1)"
    ))
    .bind(tx_id)
    .bind(sig)
    .execute(pool)
    .await?;
    Ok(())
}

/// Everything a resync of the other program must leave alone, as comparable text.
async fn side_fingerprint(pool: &PgPool, ty: &str) -> Vec<String> {
    let mut out: Vec<String> = sqlx::query_scalar(
        "SELECT t.signature || '|' || t.status::text || '|' || COALESCE(t.withdrawal_nonce::text, '-')
                || '|' || COALESCE((SELECT string_agg(signature, ',' ORDER BY signature)
                                    FROM pending_release_signatures WHERE transaction_id = t.id), '-')
                || '|' || COALESCE((SELECT string_agg(signature, ',' ORDER BY signature)
                                    FROM pending_remint_signatures WHERE transaction_id = t.id), '-')
         FROM transactions t WHERE t.transaction_type::text = $1 ORDER BY t.signature",
    )
    .bind(ty)
    .fetch_all(pool)
    .await
    .expect("rows");
    let program = if ty == "deposit" {
        "escrow"
    } else {
        "withdraw"
    };
    let checkpoint: Option<i64> =
        sqlx::query_scalar("SELECT last_committed_slot FROM indexer_state WHERE program_type = $1")
            .bind(program)
            .fetch_optional(pool)
            .await
            .expect("checkpoint")
            .flatten();
    out.push(format!("checkpoint={checkpoint:?}"));
    if ty == "deposit" {
        let mints: Vec<String> = sqlx::query_scalar("SELECT mint_address FROM mints ORDER BY 1")
            .fetch_all(pool)
            .await
            .expect("mints");
        out.push(format!("mints={mints:?}"));
    } else {
        let seq: i64 = sqlx::query_scalar("SELECT last_value FROM withdrawal_nonce_seq")
            .fetch_one(pool)
            .await
            .expect("seq");
        let observed: Vec<i64> =
            sqlx::query_scalar("SELECT withdrawal_nonce FROM observed_releases ORDER BY 1")
                .fetch_all(pool)
                .await
                .expect("observed");
        out.push(format!("seq={seq} observed={observed:?}"));
    }
    out
}

async fn marker(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar("SELECT program_type FROM resync_state")
        .fetch_optional(pool)
        .await
        .expect("marker read")
}

/// The active halt's reason, or `None` when no halt is set.
async fn active_halt(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar("SELECT reason FROM reconciliation_halt WHERE id = TRUE AND halted")
        .fetch_optional(pool)
        .await
        .expect("halt read")
}

/// A fenced statement that waited out the lock_timeout, reported as the query's own error.
fn is_lock_timeout(result: &Result<(), StorageError>) -> bool {
    matches!(result, Err(StorageError::QueryFailed(sqlx::Error::Database(db))) if db.code().as_deref() == Some("55P03"))
}

async fn history_rows(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM mint_status_history")
        .fetch_one(pool)
        .await
        .expect("history count")
}

/// P1. Only the resync's own rows can block it; the other program's work survives the wipe untouched.
#[tokio::test(flavor = "multi_thread")]
async fn resync_blockers_sql_matrix() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let statuses = [
        "pending",
        "processing",
        "completed",
        "failed",
        "failed_reminted",
        "manual_review",
        "pending_remint",
        "parked",
    ];
    let journals = [
        None,
        Some("pending_release_signatures"),
        Some("pending_remint_signatures"),
    ];
    for ty in [TransactionType::Deposit, TransactionType::Withdrawal] {
        for status in statuses {
            for journal in journals {
                sqlx::query("TRUNCATE transactions, observed_releases CASCADE")
                    .execute(&pool)
                    .await?;
                let id = seed_with_status(&pool, &storage, "row", ty, status).await?;
                if let Some(table) = journal {
                    seed_journal(&pool, table, id, "attempt").await?;
                }
                let terminal = matches!(status, "completed" | "failed" | "failed_reminted");
                let in_flight = matches!(status, "processing" | "pending_remint" | "manual_review");
                let expected_unsettled = in_flight || (!terminal && journal.is_some());
                let case = format!("{ty:?} {status} journal={journal:?}");
                let own = storage.get_resync_blockers(ty).await?;
                assert_eq!(own.unsettled_work, expected_unsettled, "own view: {case}");
                assert_eq!(
                    own.failed_withdrawals,
                    ty == TransactionType::Withdrawal && status == "failed",
                    "{case}"
                );
                assert!(!own.observed_releases, "{case}");
                let other = if ty == TransactionType::Deposit {
                    TransactionType::Withdrawal
                } else {
                    TransactionType::Deposit
                };
                assert!(
                    !storage.get_resync_blockers(other).await?.unsettled_work,
                    "the other program's rows must never block: {case}"
                );
            }
        }
    }
    sqlx::query("TRUNCATE transactions CASCADE")
        .execute(&pool)
        .await?;
    sqlx::query(
        "INSERT INTO observed_releases (withdrawal_nonce, signature, slot) VALUES (3, 'o', 1)",
    )
    .execute(&pool)
    .await?;
    assert!(
        storage
            .get_resync_blockers(TransactionType::Withdrawal)
            .await?
            .observed_releases
    );
    Ok(())
}

/// P1c. Serviced rows are completed deposits and reminted withdrawals, coordinates intact.
#[tokio::test(flavor = "multi_thread")]
async fn serviced_rows_sql_matrix() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let statuses = [
        "pending",
        "processing",
        "completed",
        "failed",
        "failed_reminted",
        "manual_review",
        "pending_remint",
        "parked",
    ];
    let mut expected = Vec::new();
    for (n, (ty, status)) in [TransactionType::Deposit, TransactionType::Withdrawal]
        .into_iter()
        .flat_map(|ty| statuses.map(|s| (ty, s)))
        .enumerate()
    {
        let sig = format!("{ty:?}-{status}");
        let id = seed_with_status(&pool, &storage, &sig, ty, status).await?;
        // Alternate a NULL and a set inner index so both round-trip.
        let inner = (n % 2 == 1).then_some(n as i32);
        sqlx::query(
            "UPDATE transactions SET instruction_index = $2, inner_index = $3 WHERE id = $1",
        )
        .bind(id)
        .bind(n as i32)
        .bind(inner)
        .execute(&pool)
        .await?;
        let serviced = matches!(
            (ty, status),
            (TransactionType::Deposit, "completed")
                | (TransactionType::Withdrawal, "failed_reminted")
        );
        if serviced {
            expected.push((ty, id, sig, n as i32, inner));
        }
    }
    for ty in [TransactionType::Deposit, TransactionType::Withdrawal] {
        let got: Vec<_> = storage
            .get_serviced_rows(ty, 0, 100)
            .await?
            .into_iter()
            .map(|r| (r.id, r.signature, r.instruction_index, r.inner_index))
            .collect();
        let want: Vec<_> = expected
            .iter()
            .filter(|e| e.0 == ty)
            .map(|e| (e.1, e.2.clone(), e.3, e.4))
            .collect();
        assert_eq!(got, want, "{ty:?}");
    }
    Ok(())
}

/// P1d. Paging by id returns each serviced row once, in id order, then an empty page.
#[tokio::test(flavor = "multi_thread")]
async fn serviced_rows_pages_by_id() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut ids = Vec::new();
    for sig in ["a", "b", "c"] {
        ids.push(
            seed_with_status(&pool, &storage, sig, TransactionType::Deposit, "completed").await?,
        );
    }
    let mut after = 0;
    let mut seen = Vec::new();
    loop {
        let page = storage
            .get_serviced_rows(TransactionType::Deposit, after, 1)
            .await?;
        if page.is_empty() {
            break;
        }
        assert_eq!(page.len(), 1);
        after = page[0].id;
        seen.push(after);
    }
    assert_eq!(seen, ids);
    Ok(())
}

/// P1b. The earliest and latest slots are the lowest and highest row of the resync's own
/// type, whatever its status.
#[tokio::test(flavor = "multi_thread")]
async fn resync_blockers_slot_bounds_are_per_program() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let earliest = |ty| {
        let storage = &storage;
        async move {
            storage
                .get_resync_blockers(ty)
                .await
                .map(|b| b.earliest_slot)
        }
    };
    let latest = |ty| {
        let storage = &storage;
        async move { storage.get_resync_blockers(ty).await.map(|b| b.latest_slot) }
    };
    assert_eq!(
        earliest(TransactionType::Deposit).await?,
        None,
        "empty table"
    );
    assert_eq!(latest(TransactionType::Deposit).await?, None, "empty table");

    for (sig, ty, status, slot) in [
        ("dep_late", TransactionType::Deposit, "pending", 500),
        ("dep_early", TransactionType::Deposit, "completed", 100),
        (
            "wd_early",
            TransactionType::Withdrawal,
            "failed_reminted",
            7,
        ),
    ] {
        let id = seed_with_status(&pool, &storage, sig, ty, status).await?;
        sqlx::query("UPDATE transactions SET slot = $2 WHERE id = $1")
            .bind(id)
            .bind(slot)
            .execute(&pool)
            .await?;
    }
    assert_eq!(earliest(TransactionType::Deposit).await?, Some(100));
    assert_eq!(earliest(TransactionType::Withdrawal).await?, Some(7));
    assert_eq!(latest(TransactionType::Deposit).await?, Some(500));
    assert_eq!(latest(TransactionType::Withdrawal).await?, Some(7));

    sqlx::query("DELETE FROM transactions WHERE transaction_type = 'withdrawal'")
        .execute(&pool)
        .await?;
    assert_eq!(
        earliest(TransactionType::Withdrawal).await?,
        None,
        "the other program's rows never count"
    );
    assert_eq!(
        latest(TransactionType::Withdrawal).await?,
        None,
        "the other program's rows never count"
    );
    assert_eq!(earliest(TransactionType::Deposit).await?, Some(100));
    assert_eq!(latest(TransactionType::Deposit).await?, Some(500));
    Ok(())
}

/// P1c. An interrupted wipe keeps the lowest and highest slot it deleted until the resync completes.
#[tokio::test(flavor = "multi_thread")]
async fn resync_blockers_remember_rows_an_unfinished_wipe_deleted(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let seed = |sig: &'static str, ty, slot: i64| {
        let (pool, storage) = (&pool, &storage);
        async move {
            let id = seed_with_status(pool, storage, sig, ty, "completed").await?;
            sqlx::query("UPDATE transactions SET slot = $2 WHERE id = $1")
                .bind(id)
                .bind(slot)
                .execute(pool)
                .await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        }
    };
    let earliest = |ty| {
        let storage = &storage;
        async move {
            storage
                .get_resync_blockers(ty)
                .await
                .map(|b| b.earliest_slot)
        }
    };
    let latest = |ty| {
        let storage = &storage;
        async move { storage.get_resync_blockers(ty).await.map(|b| b.latest_slot) }
    };
    seed("dep_early", TransactionType::Deposit, 100).await?;
    seed("dep_late", TransactionType::Deposit, 500).await?;
    seed("wd", TransactionType::Withdrawal, 7).await?;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p1c_resync",
        Duration::ZERO,
    )
    .await?;
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;
    assert_eq!(
        earliest(TransactionType::Deposit).await?,
        Some(100),
        "the deleted rows still bound a rerun"
    );
    assert_eq!(
        latest(TransactionType::Deposit).await?,
        Some(500),
        "the deleted rows still bound a rerun"
    );
    assert_eq!(earliest(TransactionType::Withdrawal).await?, Some(7));

    // A partial rebuild inside the bounds, wiped again by the rerun, must not narrow them.
    seed("dep_rebuilt", TransactionType::Deposit, 300).await?;
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;
    assert_eq!(earliest(TransactionType::Deposit).await?, Some(100));
    assert_eq!(latest(TransactionType::Deposit).await?, Some(500));

    seed("dep_lower", TransactionType::Deposit, 50).await?;
    assert_eq!(earliest(TransactionType::Deposit).await?, Some(50));
    seed("dep_higher", TransactionType::Deposit, 900).await?;
    assert_eq!(latest(TransactionType::Deposit).await?, Some(900));

    storage
        .clear_unfinished_resync_fenced(&guard, ProgramType::Escrow)
        .await?;
    sqlx::query("DELETE FROM transactions WHERE transaction_type = 'deposit'")
        .execute(&pool)
        .await?;
    assert_eq!(
        earliest(TransactionType::Deposit).await?,
        None,
        "a completed resync drops the bound with its marker"
    );
    assert_eq!(
        latest(TransactionType::Deposit).await?,
        None,
        "a completed resync drops the bound with its marker"
    );
    Ok(())
}

/// P2. An escrow resync deletes only escrow rows; every withdrawal, nonce and journal survives.
#[tokio::test(flavor = "multi_thread")]
async fn escrow_wipe_keeps_withdrawal_side() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    seed_both_sides(&pool, &storage).await?;
    let withdrawals = side_fingerprint(&pool, "withdrawal").await;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p2_resync",
        Duration::ZERO,
    )
    .await?;
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;

    assert_eq!(side_fingerprint(&pool, "withdrawal").await, withdrawals);
    assert_eq!(
        side_fingerprint(&pool, "deposit").await,
        vec![
            "checkpoint=None".to_string(),
            "mints=[\"mint_addr\"]".to_string()
        ],
        "deposits, their journals and the escrow checkpoint go; mints stay"
    );
    let orphans: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pending_release_signatures WHERE signature = 'dep-done-attempt'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(orphans, 0, "deposit journals go with their rows");
    assert_eq!(history_rows(&pool).await, 1, "mint history is kept");
    assert_eq!(marker(&pool).await.as_deref(), Some("escrow"));
    assert_eq!(
        active_halt(&pool).await,
        Some(resync_halt_reason(ProgramType::Escrow)),
        "the resync halt commits with the marker so older operators stop too"
    );
    match storage.ensure_no_unfinished_resync().await {
        Err(private_channel_indexer::error::StorageError::UnfinishedResync { program }) => {
            assert_eq!(program, "escrow")
        }
        other => panic!("workers must refuse an unfinished resync, got {other:?}"),
    }
    Ok(())
}

/// A resync halt written over a cleared outage row must not be replaceable by a later outage halt.
#[tokio::test(flavor = "multi_thread")]
async fn outage_halt_never_replaces_a_resync_halt() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    assert!(storage.set_outage_halt("inputs unavailable").await?);
    storage.clear_reconciliation_halt().await?;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "resync_kind",
        Duration::ZERO,
    )
    .await?;
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;

    assert!(
        !storage.set_outage_halt("inputs unavailable").await?,
        "an outage halt must not overwrite the resync halt"
    );
    assert_eq!(
        active_halt(&pool).await,
        Some(resync_halt_reason(ProgramType::Escrow))
    );
    Ok(())
}

/// P3. A withdraw resync deletes only withdrawals and restarts nonces at 0; escrow data survives.
#[tokio::test(flavor = "multi_thread")]
async fn withdraw_wipe_keeps_escrow_side() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    seed_both_sides(&pool, &storage).await?;
    let deposits = side_fingerprint(&pool, "deposit").await;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p3_resync",
        Duration::ZERO,
    )
    .await?;
    storage
        .wipe_program_fenced(&guard, ProgramType::Withdraw)
        .await?;

    assert_eq!(side_fingerprint(&pool, "deposit").await, deposits);
    let left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transactions WHERE transaction_type = 'withdrawal'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(left, 0);
    let journals: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM pending_remint_signatures)
              + (SELECT COUNT(*) FROM pending_release_signatures WHERE signature LIKE 'wd-%')",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(journals, 0, "withdrawal journals go with their rows");
    let next: i64 = sqlx::query_scalar("SELECT nextval('withdrawal_nonce_seq')")
        .fetch_one(&pool)
        .await?;
    assert_eq!(next, 0, "the rebuild numbers withdrawals from 0 again");
    let checkpoint: Option<i64> = sqlx::query_scalar(
        "SELECT last_committed_slot FROM indexer_state WHERE program_type = 'withdraw'",
    )
    .fetch_optional(&pool)
    .await?
    .flatten();
    assert_eq!(checkpoint, None);
    assert_eq!(marker(&pool).await.as_deref(), Some("withdraw"));
    assert_eq!(
        active_halt(&pool).await,
        Some(resync_halt_reason(ProgramType::Withdraw))
    );
    Ok(())
}

/// P4. A wipe that cannot finish rolls back whole: nothing is deleted and no marker is left.
#[tokio::test(flavor = "multi_thread")]
async fn blocked_wipe_leaves_no_marker_and_no_deletes() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    seed_both_sides(&pool, &storage).await?;
    let deposits = side_fingerprint(&pool, "deposit").await;
    let withdrawals = side_fingerprint(&pool, "withdrawal").await;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p4_resync",
        Duration::ZERO,
    )
    .await?;
    // A row lock on a deposit makes the delete wait until the session's lock_timeout fires.
    let mut blocker = pg_connect(&url).await;
    sqlx::query("BEGIN").execute(&mut blocker).await?;
    sqlx::query("SELECT 1 FROM transactions WHERE signature = 'dep-new' FOR UPDATE")
        .execute(&mut blocker)
        .await?;

    let started = std::time::Instant::now();
    let blocked = storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await;
    let elapsed = started.elapsed();
    sqlx::query("ROLLBACK").execute(&mut blocker).await?;

    assert!(
        is_lock_timeout(&blocked),
        "a wipe queued behind a row lock must fail with lock_timeout, got {blocked:?}"
    );
    assert!(
        elapsed < Duration::from_secs(60),
        "the session's lock_timeout must fire, not the client cap; took {elapsed:?}"
    );
    assert_eq!(side_fingerprint(&pool, "deposit").await, deposits);
    assert_eq!(side_fingerprint(&pool, "withdrawal").await, withdrawals);
    assert_eq!(
        marker(&pool).await,
        None,
        "a rolled-back wipe must not leave a marker"
    );
    assert_eq!(active_halt(&pool).await, None, "nor a halt");
    Ok(())
}

/// P4b. A withdraw wipe that fails after resetting the nonce sequence must leave the sequence
/// where it was, or the next withdrawal would reuse a nonce the kept rows still hold.
#[tokio::test(flavor = "multi_thread")]
async fn failed_withdraw_wipe_keeps_the_nonce_sequence() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    seed_both_sides(&pool, &storage).await?;
    let withdrawals = side_fingerprint(&pool, "withdrawal").await;
    let highest: i64 = sqlx::query_scalar(
        "SELECT MAX(withdrawal_nonce) FROM transactions WHERE transaction_type = 'withdrawal'",
    )
    .fetch_one(&pool)
    .await?;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p4b_resync",
        Duration::ZERO,
    )
    .await?;
    // The checkpoint delete comes after the reset; a row lock makes it hit lock_timeout.
    let mut blocker = pg_connect(&url).await;
    sqlx::query("BEGIN").execute(&mut blocker).await?;
    sqlx::query("SELECT 1 FROM indexer_state WHERE program_type = 'withdraw' FOR UPDATE")
        .execute(&mut blocker)
        .await?;
    let blocked = storage
        .wipe_program_fenced(&guard, ProgramType::Withdraw)
        .await;
    sqlx::query("ROLLBACK").execute(&mut blocker).await?;

    assert!(
        is_lock_timeout(&blocked),
        "the wipe must fail with lock_timeout, got {blocked:?}"
    );
    assert_eq!(side_fingerprint(&pool, "withdrawal").await, withdrawals);
    assert_eq!(marker(&pool).await, None);
    assert_eq!(active_halt(&pool).await, None);
    let next: i64 = sqlx::query_scalar("SELECT nextval('withdrawal_nonce_seq')")
        .fetch_one(&pool)
        .await?;
    assert!(
        next > highest,
        "the rolled-back wipe reset the sequence: next {next}, highest kept nonce {highest}"
    );
    Ok(())
}

/// P5. The wipe itself refuses to run under another program's unfinished resync.
#[tokio::test(flavor = "multi_thread")]
async fn wipe_refuses_under_other_program_marker() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    seed_both_sides(&pool, &storage).await?;
    sqlx::query("INSERT INTO resync_state (program_type) VALUES ('withdraw')")
        .execute(&pool)
        .await?;
    let deposits = side_fingerprint(&pool, "deposit").await;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p5_resync",
        Duration::ZERO,
    )
    .await?;
    let refused = storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await;
    assert!(
        matches!(&refused, Err(StorageError::DatabaseError { message }) if message.contains("another program")),
        "the refusal must carry its own message, got {refused:?}"
    );
    assert_eq!(side_fingerprint(&pool, "deposit").await, deposits);
    assert_eq!(marker(&pool).await.as_deref(), Some("withdraw"));
    assert_eq!(active_halt(&pool).await, None);
    Ok(())
}

/// P5b. The wipe must not overwrite a halt someone else set; that halt is evidence to keep.
#[tokio::test(flavor = "multi_thread")]
async fn wipe_refuses_over_a_foreign_halt() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    seed_both_sides(&pool, &storage).await?;
    storage
        .set_reconciliation_halt("supply above custody")
        .await?;
    let deposits = side_fingerprint(&pool, "deposit").await;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p5b_resync",
        Duration::ZERO,
    )
    .await?;
    let refused = storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await;
    assert!(
        matches!(&refused, Err(StorageError::DatabaseError { message }) if message.contains("reconciliation halt")),
        "the refusal must carry its own message, got {refused:?}"
    );
    assert_eq!(side_fingerprint(&pool, "deposit").await, deposits);
    assert_eq!(marker(&pool).await, None);
    assert_eq!(
        active_halt(&pool).await.as_deref(),
        Some("supply above custody")
    );
    Ok(())
}

/// P6. A completed rebuild clears the marker and its own halt together, but never a halt
/// someone else set in the meantime.
#[tokio::test(flavor = "multi_thread")]
async fn success_clear_removes_marker_and_own_halt_only() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;
    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p6_resync",
        Duration::ZERO,
    )
    .await?;

    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;
    storage
        .clear_unfinished_resync_fenced(&guard, ProgramType::Escrow)
        .await?;
    assert_eq!(marker(&pool).await, None);
    assert_eq!(active_halt(&pool).await, None);
    storage.ensure_no_unfinished_resync().await?;

    // An older operator's reconciliation replaces the reason; that halt must survive the clear.
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;
    storage
        .set_reconciliation_halt("supply above custody")
        .await?;
    storage
        .clear_unfinished_resync_fenced(&guard, ProgramType::Escrow)
        .await?;
    assert_eq!(marker(&pool).await, None);
    assert_eq!(
        active_halt(&pool).await.as_deref(),
        Some("supply above custody")
    );
    Ok(())
}

/// P6b. Only a session still holding the lock may clear; after a loss nothing changes.
#[tokio::test(flavor = "multi_thread")]
async fn marker_clear_is_fenced() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "p6b_resync",
        Duration::ZERO,
    )
    .await?;

    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;
    terminate_advisory_lock_holder(&url, LIVE_STATE_LOCK_KEY).await;
    let cleared = storage
        .clear_unfinished_resync_fenced(&guard, ProgramType::Escrow)
        .await;
    assert!(
        matches!(cleared, Err(StorageError::LiveStateLockLost)),
        "a dead session is a lost lock, got {cleared:?}"
    );
    assert_eq!(marker(&pool).await.as_deref(), Some("escrow"));
    assert_eq!(
        active_halt(&pool).await,
        Some(resync_halt_reason(ProgramType::Escrow))
    );
    Ok(())
}

/// I12. The fenced wipe must still do its job while the lock is genuinely held.
#[tokio::test(flavor = "multi_thread")]
async fn fenced_wipe_deletes_own_rows_while_the_lock_is_held(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    seed_both_sides(&pool, &storage).await?;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "i12_resync",
        Duration::ZERO,
    )
    .await?;
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;

    let deposits: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE transaction_type = 'deposit'")
            .fetch_one(&pool)
            .await?;
    assert_eq!(
        deposits, 0,
        "a fenced wipe under a held lock must delete its rows"
    );
    Ok(())
}

/// I13. Once the lock session is gone the lock is free, so a resync must not be able
/// to keep deleting: any worker may now be starting.
#[tokio::test(flavor = "multi_thread")]
async fn fenced_wipe_refuses_once_the_lock_session_is_gone(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    seed_both_sides(&pool, &storage).await?;
    let deposits = side_fingerprint(&pool, "deposit").await;

    let guard = take_live_lock(
        &storage,
        LiveLockMode::Exclusive,
        "i13_resync",
        Duration::ZERO,
    )
    .await?;
    terminate_advisory_lock_holder(&url, LIVE_STATE_LOCK_KEY).await;

    let refused = storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await;
    assert!(
        matches!(refused, Err(StorageError::LiveStateLockLost)),
        "a wipe must not run on a session that no longer holds the lock, got {refused:?}"
    );
    assert_eq!(side_fingerprint(&pool, "deposit").await, deposits);
    assert_eq!(marker(&pool).await, None);
    Ok(())
}

/// I14. A loss verdict can be a false positive while the parked session still holds the
/// lock, so the guard has to refuse on our own verdict, not just on the server's answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_false_loss_verdict_refuses_the_wipe() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    seed_both_sides(&pool, &storage).await?;
    let deposits = side_fingerprint(&pool, "deposit").await;

    let lost = CancellationToken::new();
    let guard = storage
        .try_acquire_live_lock(
            LiveLockMode::Exclusive,
            "i14_resync",
            lost.clone(),
            Duration::ZERO,
        )
        .await?;

    // The session is untouched, so this stands in for a verdict that was wrong.
    lost.cancel();

    assert_eq!(
        live_lock_holders(&url).await.len(),
        1,
        "the session must still hold the lock, or this is not the false-positive case"
    );
    assert!(
        guard.ensure_held().await.is_err(),
        "a lock we can no longer vouch for must fail the check that guards the wipe"
    );
    let refused = storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await;
    assert!(
        matches!(refused, Err(StorageError::LiveStateLockLost)),
        "the wipe must be refused even though the server still reports the lock held, got {refused:?}"
    );
    assert_eq!(side_fingerprint(&pool, "deposit").await, deposits);
    assert_eq!(marker(&pool).await, None);
    Ok(())
}

/// I15. The drop needs ACCESS EXCLUSIVE on every table, so one stray reader is enough to
/// queue it. Unbounded, that wait wedges the resync while it holds the exclusive lock and
/// every worker stays refused, and the heartbeat cannot see it because a busy connection
/// reads as alive. The session's own lock_timeout is what bounds it.
#[tokio::test(flavor = "multi_thread")]
async fn the_lock_session_bounds_its_lock_waits() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    storage.init_schema().await?;

    let mut conn = pg_connect(&url).await;
    apply_lock_session_lock_timeout(&mut conn).await;

    let lock_timeout: String = sqlx::query_scalar("SELECT current_setting('lock_timeout')")
        .fetch_one(&mut conn)
        .await?;
    assert_eq!(
        lock_timeout, "10s",
        "the lock session must bound how long it waits for another session's lock"
    );
    Ok(())
}

// ── Channel fence, consumed-set bound and nonce gate reads ───────────────────

fn fence(slot: u64, blockhash: &str) -> ChannelFence {
    ChannelFence {
        slot,
        blockhash: blockhash.to_string(),
    }
}

/// A walked channel mint is recorded once per source event; a second walk never rewrites it.
#[tokio::test(flavor = "multi_thread")]
async fn consumed_mints_round_trip_first_write_wins() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let walked = |signature: &str| DbConsumedMint {
        source_event_id: "event".to_string(),
        signature: signature.to_string(),
        kind: "deposit".to_string(),
        mint: "mint".to_string(),
        recipient_ata: "ata".to_string(),
        token_program: "token".to_string(),
        amount: TokenAmount(u64::MAX),
    };
    assert!(storage.get_consumed_mints().await?.is_empty());
    storage.insert_consumed_mints(&[walked("first")]).await?;
    storage.insert_consumed_mints(&[walked("second")]).await?;
    assert_eq!(storage.get_consumed_mints().await?, vec![walked("first")]);
    Ok(())
}

/// The fence rides the checkpoint upsert and only ever moves forward, so it can never
/// name a block above the checkpoint or step back onto an older one.
#[tokio::test(flavor = "multi_thread")]
async fn fence_written_with_checkpoint_and_monotonic() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    assert_eq!(storage.get_channel_fence().await?.map(|r| r.fence), None);

    storage
        .update_committed_checkpoint_with_fence("withdraw", 100, Some(&fence(98, "H98")))
        .await?;
    assert_eq!(
        storage.get_committed_checkpoint("withdraw").await?,
        Some(100)
    );
    assert_eq!(
        storage.get_channel_fence().await?.map(|r| r.checkpoint),
        Some(100),
        "the checkpoint is read with the fence"
    );
    assert_eq!(
        storage.get_channel_fence().await?.map(|r| r.fence),
        Some(fence(98, "H98"))
    );

    // A lower fence leaves both columns alone even when the checkpoint rises.
    storage
        .update_committed_checkpoint_with_fence("withdraw", 120, Some(&fence(90, "H90")))
        .await?;
    assert_eq!(
        storage.get_committed_checkpoint("withdraw").await?,
        Some(120)
    );
    assert_eq!(
        storage.get_channel_fence().await?.map(|r| r.fence),
        Some(fence(98, "H98"))
    );

    // No block in the batch keeps the fence where it was.
    storage
        .update_committed_checkpoint_with_fence("withdraw", 130, None)
        .await?;
    storage.update_committed_checkpoint("withdraw", 140).await?;
    assert_eq!(
        storage.get_channel_fence().await?.map(|r| r.fence),
        Some(fence(98, "H98"))
    );

    storage
        .update_committed_checkpoint_with_fence("withdraw", 150, Some(&fence(149, "H149")))
        .await?;
    assert_eq!(
        storage.get_channel_fence().await?.map(|r| r.fence),
        Some(fence(149, "H149"))
    );

    // Only the withdraw row carries the fence both operators read.
    storage
        .update_committed_checkpoint_with_fence("escrow", 500, Some(&fence(500, "E500")))
        .await?;
    assert_eq!(
        storage.get_channel_fence().await?.map(|r| r.fence),
        Some(fence(149, "H149"))
    );
    Ok(())
}

/// No service writes a negative slot. Read as unsigned it becomes a huge one, which would
/// count every slot as already indexed.
#[tokio::test(flavor = "multi_thread")]
async fn a_negative_checkpoint_is_refused() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage.update_committed_checkpoint("escrow", 100).await?;
    sqlx::query("UPDATE indexer_state SET last_committed_slot = -5")
        .execute(&pool)
        .await?;

    let error = storage
        .get_committed_checkpoint("escrow")
        .await
        .expect_err("a negative checkpoint must not be read as a slot");
    let expected = "indexer_state.last_committed_slot for escrow is negative (-5)";
    assert!(error.to_string().contains(expected), "{error}");
    Ok(())
}

/// The fence record takes the higher of the checkpoint and the fence slot, which would hide a
/// negative checkpoint behind a valid fence.
#[tokio::test(flavor = "multi_thread")]
async fn a_negative_checkpoint_beside_a_valid_fence_is_refused(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .update_committed_checkpoint_with_fence("withdraw", 100, Some(&fence(98, "H98")))
        .await?;
    sqlx::query("UPDATE indexer_state SET last_committed_slot = -5")
        .execute(&pool)
        .await?;

    let error = storage
        .get_channel_fence()
        .await
        .expect_err("a valid fence must not hide a negative checkpoint");
    let expected = "indexer_state.last_committed_slot for withdraw is negative (-5)";
    assert!(error.to_string().contains(expected), "{error}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_negative_fence_slot_is_refused() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .update_committed_checkpoint_with_fence("withdraw", 100, Some(&fence(98, "H98")))
        .await?;
    sqlx::query("UPDATE indexer_state SET fence_slot = -5")
        .execute(&pool)
        .await?;

    let error = storage
        .get_channel_fence()
        .await
        .expect_err("a negative fence slot must not be read as a slot");
    let expected = "indexer_state.fence_slot for withdraw is negative (-5)";
    assert!(error.to_string().contains(expected), "{error}");
    Ok(())
}

/// The nonce gate relies on this: the trigger numbers a withdrawal before the conflict
/// check, so an insert that loses a race or rolls back still burns a nonce and the next
/// row is numbered past the gap. A restored sequence then renumbers re-indexed burns.
#[tokio::test(flavor = "multi_thread")]
async fn conflicting_insert_consumes_a_nonce() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_db_transaction(&make_db_transaction("burn_a", TransactionType::Withdrawal))
        .await?;

    // Two writers that both passed the existence pre-check: the loser hits the conflict.
    let raced = sqlx::query(
        "INSERT INTO transactions (signature, instruction_index, slot, initiator, recipient, \
         mint, amount, transaction_type, status, trace_id) \
         VALUES ('burn_a', 0, 100, 'i', 'r', 'm', 1, 'withdrawal', 'pending', 't') \
         ON CONFLICT DO NOTHING",
    )
    .execute(&pool)
    .await?;
    assert_eq!(raced.rows_affected(), 0);

    // A slot write that rolls back keeps the nonce it drew.
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO transactions (signature, instruction_index, slot, initiator, recipient, \
         mint, amount, transaction_type, status, trace_id) \
         VALUES ('burn_rolled_back', 0, 100, 'i', 'r', 'm', 1, 'withdrawal', 'pending', 't')",
    )
    .execute(&mut *tx)
    .await?;
    tx.rollback().await?;

    storage
        .insert_db_transaction(&make_db_transaction("burn_b", TransactionType::Withdrawal))
        .await?;

    let nonces: Vec<(String, i64)> = sqlx::query_as(
        "SELECT signature, withdrawal_nonce FROM transactions ORDER BY withdrawal_nonce",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        nonces,
        vec![("burn_a".to_string(), 0), ("burn_b".to_string(), 3)],
        "the raced and the rolled-back inserts must each have consumed a nonce"
    );
    assert_eq!(storage.get_max_withdrawal_nonce().await?, Some(3));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn max_withdrawal_nonce_is_none_without_withdrawals() -> Result<(), Box<dyn std::error::Error>>
{
    let (_pool, storage, _pg) = start_postgres().await?;
    storage
        .insert_db_transaction(&make_db_transaction("dep", TransactionType::Deposit))
        .await?;
    assert_eq!(storage.get_max_withdrawal_nonce().await?, None);
    Ok(())
}

/// Seed one row of `kind` on `mint` in `status` carrying `sig` in the column that
/// records its channel mint.
async fn seed_minted_row(
    pool: &PgPool,
    storage: &Storage,
    tag: &str,
    mint: &str,
    kind: TransactionType,
    status: &str,
    sig: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    let mut row = make_db_transaction(tag, kind);
    row.mint = mint.to_string();
    let id = storage.insert_db_transaction(&row).await?;
    let column = match kind {
        TransactionType::Deposit => "counterpart_signature",
        TransactionType::Withdrawal => "landed_remint_signature",
    };
    sqlx::query(&format!(
        "UPDATE transactions SET status = $2::transaction_status, {column} = $3 WHERE id = $1"
    ))
    .bind(id)
    .bind(status)
    .bind(sig)
    .execute(pool)
    .await?;
    Ok(id)
}

/// The consumed-set walk stops at the newest mint the DB already knows for each kind.
#[tokio::test(flavor = "multi_thread")]
async fn newest_known_mint_signature_per_mint() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    use TransactionType::{Deposit, Withdrawal};

    seed_minted_row(&pool, &storage, "d1", "M1", Deposit, "completed", "dep_old").await?;
    seed_minted_row(&pool, &storage, "d2", "M1", Deposit, "completed", "dep_new").await?;
    // Not completed, so its signature proves nothing about the channel.
    seed_minted_row(
        &pool,
        &storage,
        "d3",
        "M1",
        Deposit,
        "processing",
        "dep_live",
    )
    .await?;
    seed_minted_row(
        &pool,
        &storage,
        "w1",
        "M1",
        Withdrawal,
        "failed_reminted",
        "rem_old",
    )
    .await?;
    seed_minted_row(
        &pool,
        &storage,
        "w2",
        "M1",
        Withdrawal,
        "failed_reminted",
        "rem_new",
    )
    .await?;
    seed_minted_row(&pool, &storage, "d4", "M2", Deposit, "completed", "dep_m2").await?;

    // Each operator reads only the kind it writes itself.
    assert_eq!(
        storage
            .get_newest_known_mint_signatures("M1", Deposit)
            .await?,
        vec!["dep_new".to_string()]
    );
    assert_eq!(
        storage
            .get_newest_known_mint_signatures("M1", Withdrawal)
            .await?,
        vec!["rem_new".to_string()]
    );
    assert_eq!(
        storage
            .get_newest_known_mint_signatures("M2", Deposit)
            .await?,
        vec!["dep_m2".to_string()]
    );
    assert!(storage
        .get_newest_known_mint_signatures("M2", Withdrawal)
        .await?
        .is_empty());
    assert!(storage
        .get_newest_known_mint_signatures("unknown", Deposit)
        .await?
        .is_empty());
    Ok(())
}

/// The release path completes a withdrawal whose remint already landed, as a CAS.
#[tokio::test(flavor = "multi_thread")]
async fn try_mark_reminted_cas() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;

    for (tag, status) in [("p", "processing"), ("r", "pending_remint")] {
        let id = storage
            .insert_db_transaction(&make_db_transaction(tag, TransactionType::Withdrawal))
            .await?;
        sqlx::query("UPDATE transactions SET status = $2::transaction_status WHERE id = $1")
            .bind(id)
            .bind(status)
            .execute(&pool)
            .await?;
        let updated_at: chrono::DateTime<Utc> =
            sqlx::query_scalar("SELECT updated_at FROM transactions WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await?;

        let stale = updated_at - chrono::Duration::seconds(1);
        assert!(!storage.try_mark_reminted(id, stale, "sig".into()).await?);
        assert!(
            storage
                .try_mark_reminted(id, updated_at, "sig".into())
                .await?
        );

        let (status, landed): (String, Option<String>) = sqlx::query_as(
            "SELECT status::text, landed_remint_signature FROM transactions WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(status, "failed_reminted");
        assert_eq!(landed.as_deref(), Some("sig"));
    }

    // A pending row was never claimed, so it is not this writer's to finish.
    let id = storage
        .insert_db_transaction(&make_db_transaction("q", TransactionType::Withdrawal))
        .await?;
    let updated_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT updated_at FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert!(
        !storage
            .try_mark_reminted(id, updated_at, "sig".into())
            .await?
    );
    Ok(())
}

// ── Confidential transfers: columns, undecrypted deposits and recovery ───────

#[tokio::test(flavor = "multi_thread")]
async fn init_schema_adds_confidential_columns_and_table_to_legacy_schema(
) -> Result<(), Box<dyn std::error::Error>> {
    let container = Postgres::default()
        .with_db_name("db_test")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await?;
    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let db_url = format!("postgres://postgres:password@{}:{}/db_test", host, port);
    let pool = PgPool::connect(&db_url).await?;
    sqlx::query(
        "CREATE TYPE transaction_status AS ENUM ('pending', 'processing', 'completed', 'failed')",
    )
    .execute(&pool)
    .await?;
    sqlx::query("CREATE TYPE transaction_type AS ENUM ('deposit', 'withdrawal')")
        .execute(&pool)
        .await?;
    sqlx::query(
        "CREATE TABLE transactions (
            id BIGSERIAL PRIMARY KEY,
            signature TEXT NOT NULL UNIQUE,
            slot BIGINT NOT NULL,
            initiator TEXT NOT NULL,
            recipient TEXT NOT NULL,
            mint TEXT NOT NULL,
            amount NUMERIC(20,0) NOT NULL,
            memo TEXT,
            status transaction_status NOT NULL DEFAULT 'pending',
            transaction_type transaction_type NOT NULL,
            withdrawal_nonce BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            processed_at TIMESTAMPTZ,
            counterpart_signature TEXT
        )",
    )
    .execute(&pool)
    .await?;
    sqlx::query(
        "INSERT INTO transactions (signature, slot, initiator, recipient, mint, amount, transaction_type)
         VALUES ('legacy', 1, 'a', 'b', 'm', 5, 'deposit')",
    )
    .execute(&pool)
    .await?;

    let storage = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: db_url,
            max_connections: 5,
        })
        .await?,
    );
    storage.init_schema().await?;
    storage.init_schema().await?;

    let columns: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT column_name::text, data_type::text, is_nullable::text FROM information_schema.columns
         WHERE table_name = 'transactions'
           AND column_name IN ('confidential', 'confidential_raw', 'confidential_undecrypted',
                               'not_before', 'wait_started_at')
         ORDER BY column_name",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        columns,
        vec![
            ("confidential".into(), "boolean".into(), "NO".into()),
            ("confidential_raw".into(), "bytea".into(), "YES".into()),
            (
                "confidential_undecrypted".into(),
                "boolean".into(),
                "NO".into()
            ),
            (
                "not_before".into(),
                "timestamp with time zone".into(),
                "YES".into()
            ),
            (
                "wait_started_at".into(),
                "timestamp with time zone".into(),
                "YES".into()
            ),
        ]
    );
    let legacy: (bool, bool, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT confidential, confidential_undecrypted, confidential_raw
         FROM transactions WHERE signature = 'legacy'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(
        legacy,
        (false, false, None),
        "legacy rows default to public"
    );

    let tables: Vec<(String,)> = sqlx::query_as(
        "SELECT table_name::text FROM information_schema.tables
         WHERE table_schema = 'public' AND table_name IN ('confidential_events', 'rebalance_requests')
         ORDER BY table_name",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(tables, vec![("rebalance_requests".to_string(),)]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn selects_return_confidential_and_wait_columns() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut withdrawal = make_db_transaction("conf_w", TransactionType::Withdrawal);
    withdrawal.confidential = true;
    let id = storage.insert_db_transaction(&withdrawal).await?;
    let mut deposit = make_db_transaction("conf_d", TransactionType::Deposit);
    deposit.confidential = true;
    deposit.confidential_undecrypted = true;
    deposit.confidential_raw = Some(vec![7, 8, 9]);
    storage
        .insert_db_transactions_batch(std::slice::from_ref(&deposit))
        .await?;
    sqlx::query(
        "UPDATE transactions SET wait_started_at = NOW() - INTERVAL '1 minute',
                                 not_before = NOW() - INTERVAL '1 second'
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await?;

    let pending = storage
        .get_pending_db_transactions(TransactionType::Withdrawal, 10)
        .await?;
    assert!(pending[0].confidential);
    assert!(pending[0].not_before.is_some() && pending[0].wait_started_at.is_some());
    let by_nonce = storage
        .get_withdrawal_by_nonce(pending[0].withdrawal_nonce.unwrap() as u64)
        .await?
        .unwrap();
    assert!(by_nonce.confidential && by_nonce.wait_started_at.is_some());
    let all = storage
        .get_all_db_transactions(TransactionType::Deposit, 10)
        .await
        .map_err(|e| e.to_string())?;
    assert!(all[0].confidential && all[0].confidential_undecrypted);
    assert_eq!(all[0].confidential_raw.as_deref(), Some(&[7u8, 8, 9][..]));
    assert!(all[0].not_before.is_none());
    assert!(!by_nonce.confidential_undecrypted && by_nonce.confidential_raw.is_none());
    let locked = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    assert!(locked[0].confidential && locked[0].not_before.is_some());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn fetch_skips_rows_until_not_before() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let waiting = storage
        .insert_db_transaction(&make_db_transaction("wait", TransactionType::Withdrawal))
        .await?;
    let ready = storage
        .insert_db_transaction(&make_db_transaction("ready", TransactionType::Withdrawal))
        .await?;
    sqlx::query("UPDATE transactions SET not_before = NOW() + INTERVAL '1 hour' WHERE id = $1")
        .bind(waiting)
        .execute(&pool)
        .await?;

    let first = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    assert_eq!(first.iter().map(|t| t.id).collect::<Vec<_>>(), vec![ready]);

    sqlx::query("UPDATE transactions SET not_before = NOW() - INTERVAL '1 second' WHERE id = $1")
        .bind(waiting)
        .execute(&pool)
        .await?;
    let second = storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    assert_eq!(
        second.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![waiting]
    );
    Ok(())
}

/// The backlog /health sees counts only rows the fetch can take now; undecryptable
/// deposits are counted apart and waiting releases not at all.
#[tokio::test(flavor = "multi_thread")]
async fn pending_backlog_counts_only_rows_the_fetch_can_take(
) -> Result<(), Box<dyn std::error::Error>> {
    use private_channel_indexer::storage::common::storage::count_pending_transactions::PendingBacklog;
    let (pool, storage, _pg) = start_postgres().await?;
    let waiting = storage
        .insert_db_transaction(&make_db_transaction("wait", TransactionType::Withdrawal))
        .await?;
    storage
        .insert_db_transaction(&make_db_transaction("ready", TransactionType::Withdrawal))
        .await?;
    sqlx::query("UPDATE transactions SET not_before = NOW() + INTERVAL '1 hour' WHERE id = $1")
        .bind(waiting)
        .execute(&pool)
        .await?;
    storage
        .insert_db_transactions_batch(&[
            undecrypted_deposit("bad", vec![1, 2]),
            make_db_transaction("good", TransactionType::Deposit),
        ])
        .await?;
    let withdrawals = storage
        .count_pending_transactions(TransactionType::Withdrawal)
        .await?;
    assert_eq!((withdrawals.claimable, withdrawals.undecrypted), (1, 0));
    let deposits = storage
        .count_pending_transactions(TransactionType::Deposit)
        .await?;
    assert_eq!(
        deposits,
        PendingBacklog {
            claimable: 1,
            undecrypted: 1,
            ..Default::default()
        }
    );
    Ok(())
}

/// Public withdrawals waiting for their mint's custody are counted with the age of the
/// oldest wait, so a wait that never ends shows on a gauge. Confidential waits are not.
#[tokio::test(flavor = "multi_thread")]
async fn pending_backlog_reports_public_waits_and_their_age(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut ids = Vec::new();
    for name in ["old", "new", "confidential", "due"] {
        ids.push(
            storage
                .insert_db_transaction(&make_db_transaction(name, TransactionType::Withdrawal))
                .await?,
        );
    }
    for (id, started, not_before) in [
        (ids[0], "20 minutes", "1 minute"),
        (ids[1], "1 minute", "1 minute"),
        (ids[2], "1 hour", "1 minute"),
        (ids[3], "2 hours", "-1 minute"),
    ] {
        sqlx::query(
            "UPDATE transactions SET wait_started_at = NOW() - $2::INTERVAL, \
             not_before = NOW() + $3::INTERVAL WHERE id = $1",
        )
        .bind(id)
        .bind(started)
        .bind(not_before)
        .execute(&pool)
        .await?;
    }
    sqlx::query("UPDATE transactions SET confidential = TRUE WHERE id = $1")
        .bind(ids[2])
        .execute(&pool)
        .await?;
    let backlog = storage
        .count_pending_transactions(TransactionType::Withdrawal)
        .await?;
    assert_eq!(backlog.claimable, 1);
    assert_eq!(backlog.public_waiting, 2);
    assert!(
        (1195..1300).contains(&backlog.oldest_public_wait_secs),
        "{backlog:?}"
    );
    Ok(())
}

/// The poisoned-mint lookup runs on every confidential withdrawal and reconciliation tick,
/// so a partial index on the flagged rows serves it instead of a full table scan.
#[tokio::test(flavor = "multi_thread")]
async fn the_poisoned_mint_lookup_uses_its_partial_index() -> Result<(), Box<dyn std::error::Error>>
{
    let (pool, storage, _pg) = start_postgres().await?;
    // A second init must be a no-op for the index too.
    storage.init_schema().await?;
    let mut conn = pool.acquire().await?;
    sqlx::query("SET enable_seqscan = off")
        .execute(&mut *conn)
        .await?;
    let plan: Vec<(String,)> = sqlx::query_as(
        "EXPLAIN SELECT DISTINCT mint FROM transactions WHERE confidential_undecrypted ORDER BY mint",
    )
    .fetch_all(&mut *conn)
    .await?;
    let plan = plan
        .into_iter()
        .map(|(line,)| line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("idx_transactions_confidential_undecrypted_mint"),
        "{plan}"
    );
    Ok(())
}

/// A park keeps its label on the row, public or confidential, in the same write that parks it.
#[tokio::test(flavor = "multi_thread")]
async fn a_park_keeps_its_label_on_the_row_public_or_confidential(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut confidential = make_db_transaction("conf", TransactionType::Withdrawal);
    confidential.confidential = true;
    let conf = storage.insert_db_transaction(&confidential).await?;
    let public = storage
        .insert_db_transaction(&make_db_transaction("pub", TransactionType::Withdrawal))
        .await?;
    for row in storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?
    {
        assert!(
            storage
                .try_quarantine_processing(row.id, row.updated_at, None, None, Some("label_x"))
                .await?
        );
    }
    let label = |id: i64| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT confidential_park_label FROM transactions WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
        }
    };
    assert_eq!(label(conf).await?.as_deref(), Some("label_x"));
    assert_eq!(label(public).await?.as_deref(), Some("label_x"));
    Ok(())
}

/// The reviewer's cases: a label belongs to one park. Re-armed by any SQL, the row drops it
/// (and its wait), and a later park with no label of its own does not inherit it.
#[tokio::test(flavor = "multi_thread")]
async fn a_park_label_does_not_outlive_its_park() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut confidential = make_db_transaction("conf", TransactionType::Withdrawal);
    confidential.confidential = true;
    let conf = storage.insert_db_transaction(&confidential).await?;
    let public = storage
        .insert_db_transaction(&make_db_transaction("pub", TransactionType::Withdrawal))
        .await?;
    let park_all = |label: Option<&'static str>| {
        let storage = storage.clone();
        async move {
            for row in storage
                .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
                .await?
            {
                assert!(
                    storage
                        .try_quarantine_processing(row.id, row.updated_at, None, None, label)
                        .await?
                );
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        }
    };
    let label = |id: i64| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT confidential_park_label FROM transactions WHERE id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
        }
    };
    park_all(Some("public_balance_low")).await?;
    sqlx::query("UPDATE transactions SET wait_started_at = NOW(), not_before = NOW()")
        .execute(&pool)
        .await?;
    // The generic re-arm from the manual-review runbook.
    sqlx::query(
        "UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, \
         updated_at = NOW() WHERE status = 'manual_review'",
    )
    .execute(&pool)
    .await?;
    for id in [conf, public] {
        assert_eq!(label(id).await?, None);
    }
    let waits: Vec<(Option<chrono::DateTime<chrono::Utc>>,)> =
        sqlx::query_as("SELECT wait_started_at FROM transactions")
            .fetch_all(&pool)
            .await?;
    assert!(waits.iter().all(|(started,)| started.is_none()));
    // After a restart, nothing seeds a confidential park from the old label.
    sqlx::query("UPDATE transactions SET status = 'processing'")
        .execute(&pool)
        .await?;
    assert!(storage.get_confidential_park_labels().await?.is_empty());

    // A later park with no label ("Max retries exceeded") does not keep an earlier one.
    sqlx::query("UPDATE transactions SET status = 'pending'")
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE transactions SET confidential_park_label = 'public_balance_low'")
        .execute(&pool)
        .await?;
    park_all(None).await?;
    for id in [conf, public] {
        assert_eq!(label(id).await?, None);
    }
    Ok(())
}

// A real pubkey: recovery reads the mint's escrow account.
const CONF_MINT: &str = "4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU";

/// A confidential deposit our key could not read, as the indexer stores it.
fn undecrypted_deposit(sig: &str, raw: Vec<u8>) -> DbTransaction {
    let mut row = make_db_transaction(sig, TransactionType::Deposit);
    row.mint = CONF_MINT.to_string();
    row.amount = TokenAmount(0);
    row.confidential = true;
    row.confidential_undecrypted = true;
    row.confidential_raw = Some(raw);
    row
}

/// A deposit event of `amount` encrypted for `keys`.
fn deposit_event(keys: &private_channel_confidential::Keys, amount: u64) -> Vec<u8> {
    use private_channel_confidential::test_support as cts;
    let zero = [0u8; 64];
    let (lo, hi) = private_channel_confidential::split(amount);
    let (lo1, hi1) = cts::credit(keys, &zero, &zero, lo as i64, hi);
    cts::deposit_event([0; 32], [4; 32], [5; 32], [6; 32], &zero, &zero, &lo1, &hi1)
}

/// An undecrypted deposit poisons its mint and is never handed to the operator.
#[tokio::test(flavor = "multi_thread")]
async fn undecrypted_deposit_poisons_its_mint_and_is_never_fetched(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    storage
        .insert_db_transactions_batch(&[
            undecrypted_deposit("bad", vec![1, 2]),
            make_db_transaction("good", TransactionType::Deposit),
        ])
        .await?;
    assert_eq!(
        storage.get_confidential_poisoned_mints().await?,
        vec![CONF_MINT.to_string()]
    );
    let undecrypted = storage.get_confidential_undecrypted(CONF_MINT).await?;
    assert_eq!(undecrypted.len(), 1);
    assert_eq!(undecrypted[0].1, vec![1, 2]);
    let fetched = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 10)
        .await?;
    assert_eq!(
        fetched
            .iter()
            .map(|t| t.signature.as_str())
            .collect::<Vec<_>>(),
        vec!["good"]
    );
    Ok(())
}

/// Recovery's fenced write fills amounts, clears flags and drops recovered zero deposits.
#[tokio::test(flavor = "multi_thread")]
async fn recover_confidential_fills_amounts_and_clears_flags(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    cover_fixture_deposits(&storage).await?;
    storage
        .insert_db_transactions_batch(&[
            undecrypted_deposit("dep", vec![1]),
            undecrypted_deposit("zero", vec![2]),
        ])
        .await?;
    let ids: Vec<i64> = storage
        .get_confidential_undecrypted(CONF_MINT)
        .await?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let guard =
        take_live_lock(&storage, LiveLockMode::Exclusive, "recover", Duration::ZERO).await?;
    storage
        .recover_confidential_fenced(
            &guard,
            vec![(ids[0], TokenAmount(77)), (ids[1], TokenAmount(0))],
        )
        .await?;
    guard.stop_and_wait().await;
    assert!(storage.get_confidential_poisoned_mints().await?.is_empty());
    let deposits = storage
        .get_and_lock_pending_transactions(TransactionType::Deposit, 10)
        .await?;
    assert_eq!(deposits.len(), 1);
    assert_eq!(deposits[0].signature, "dep");
    assert!(deposits[0].confidential && !deposits[0].confidential_undecrypted);
    assert_eq!(deposits[0].amount, TokenAmount(77));
    Ok(())
}

/// Every escrow account read reports this ElGamal key.
struct ConfiguredUnder([u8; 32]);

#[async_trait::async_trait]
impl private_channel_indexer::indexer::confidential::EscrowKeySource for ConfiguredUnder {
    async fn configured_key(
        &self,
        _: &solana_sdk::pubkey::Pubkey,
    ) -> Result<Option<[u8; 32]>, String> {
        Ok(Some(self.0))
    }

    async fn configured_escrow_keys(
        &self,
        _: &solana_sdk::pubkey::Pubkey,
        _: &[solana_sdk::pubkey::Pubkey],
    ) -> Result<Vec<(solana_sdk::pubkey::Pubkey, [u8; 32])>, String> {
        Ok(Vec::new())
    }
}

/// Foreign-key mints survive a re-init and a repeated record, so the next boot reads them.
#[tokio::test(flavor = "multi_thread")]
async fn foreign_key_mints_are_recorded_once_and_survive_init(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let mints = ["mint-b".to_string(), "mint-a".to_string()];
    storage.record_confidential_foreign_mints(&mints).await?;
    storage
        .record_confidential_foreign_mints(&mints[..1])
        .await?;
    storage.init_schema().await?;
    assert_eq!(
        storage.get_confidential_foreign_mints().await?,
        vec!["mint-a".to_string(), "mint-b".to_string()]
    );
    Ok(())
}

/// The whole recover command against Postgres: re-decrypt from the stored bytes.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_recover_redecrypts_stored_deposits() -> Result<(), Box<dyn std::error::Error>>
{
    let (_pool, storage, _pg) = start_postgres().await?;
    let keys = private_channel_confidential::test_support::keys();
    storage
        .insert_db_transactions_batch(&[undecrypted_deposit("dep", deposit_event(&keys, 4_242))])
        .await?;
    let report = private_channel_indexer::indexer::confidential::run_recover(
        &storage,
        &keys,
        &ConfiguredUnder(keys.pubkey()),
        &solana_sdk::pubkey::Pubkey::new_unique(),
        CONF_MINT,
        Duration::from_secs(1),
    )
    .await?;
    assert_eq!((report.recovered, report.still_unreadable), (1, 0));
    assert!(storage.get_confidential_poisoned_mints().await?.is_empty());
    let rows = storage
        .get_all_db_transactions(TransactionType::Deposit, 10)
        .await
        .map_err(|e| e.to_string())?;
    assert_eq!(rows[0].amount, TokenAmount(4_242));
    Ok(())
}

/// Recovery takes the live lock exclusively, so it refuses while any worker holds it.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_recover_refuses_while_a_worker_holds_the_live_lock(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    let keys = private_channel_confidential::test_support::keys();
    storage
        .insert_db_transactions_batch(&[undecrypted_deposit("dep", deposit_event(&keys, 5))])
        .await?;
    let worker = take_live_lock(&storage, LiveLockMode::Shared, "indexer", Duration::ZERO).await?;
    let refused = private_channel_indexer::indexer::confidential::run_recover(
        &storage,
        &keys,
        &ConfiguredUnder(keys.pubkey()),
        &solana_sdk::pubkey::Pubkey::new_unique(),
        CONF_MINT,
        Duration::from_secs(1),
    )
    .await;
    assert!(
        matches!(
            refused,
            Err(private_channel_indexer::error::IndexerError::Storage(
                StorageError::LiveStateLockHeld { .. }
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(
        storage.get_confidential_poisoned_mints().await?,
        vec![CONF_MINT.to_string()]
    );
    worker.stop_and_wait().await;
    Ok(())
}

// ── Confidential sender: waits, read floor, parks, rebalance requests ────────

/// A gated park's label is stored on a waiting row, listed for the next boot, and no
/// longer listed once the row leaves the gate.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_park_labels_survive_a_restart_while_waiting(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut row = make_db_transaction("conf_park", TransactionType::Withdrawal);
    row.confidential = true;
    let id = storage.insert_db_transaction(&row).await?;
    // A pending row is not waiting on any gate: nothing is stored.
    storage
        .set_confidential_park_label(id, "confidential_stale_proof")
        .await?;
    assert!(storage.get_confidential_park_labels().await?.is_empty());
    sqlx::query("UPDATE transactions SET status = 'pending_remint' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    storage
        .set_confidential_park_label(id, "confidential_stale_proof")
        .await?;
    assert_eq!(
        storage.get_confidential_park_labels().await?,
        vec![(id, "confidential_stale_proof".to_string())]
    );
    sqlx::query("UPDATE transactions SET status = 'manual_review' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    assert!(storage.get_confidential_park_labels().await?.is_empty());
    Ok(())
}

/// The landing slot only ever rises, and a fresh database has none.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_landing_slot_only_rises() -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    assert_eq!(storage.confidential_landing_slot().await?, None);
    storage.record_confidential_landing_slot(500).await?;
    storage.record_confidential_landing_slot(400).await?;
    assert_eq!(storage.confidential_landing_slot().await?, Some(500));
    storage.record_confidential_landing_slot(501).await?;
    assert_eq!(storage.confidential_landing_slot().await?, Some(501));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn confidential_wait_requeues_with_not_before_and_keeps_the_first_start(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "conf_wait",
            TransactionType::Withdrawal,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    let lease = updated_at_of(&pool, id).await;
    let first = Utc::now() - chrono::Duration::minutes(3);
    let not_before = Utc::now() + chrono::Duration::minutes(5);

    // A stale lease moves nothing.
    assert!(
        !storage
            .requeue_confidential_wait(
                id,
                lease - chrono::Duration::seconds(1),
                not_before,
                first,
                None
            )
            .await?
    );
    assert!(
        storage
            .requeue_confidential_wait(id, lease, not_before, first, None)
            .await?
    );
    let (status, attempts): (String, i32) = sqlx::query_as(
        "SELECT status::TEXT, recovery_requeue_attempts FROM transactions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert_eq!((status.as_str(), attempts), ("pending", 0));
    // Waiting rows are skipped by the claim.
    assert!(storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?
        .is_empty());

    // A second wait keeps the first start.
    sqlx::query("UPDATE transactions SET status = 'processing', not_before = NULL WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let lease = updated_at_of(&pool, id).await;
    assert!(
        storage
            .requeue_confidential_wait(id, lease, not_before, Utc::now(), None)
            .await?
    );
    let started: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT wait_started_at FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert!((started - first).num_milliseconds().abs() < 5);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn confidential_wait_refuses_a_journaled_row() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "conf_journaled",
            TransactionType::Withdrawal,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    let lease = updated_at_of(&pool, id).await;
    let lease = storage
        .claim_and_persist_signature(id, lease, "sig-conf".to_string(), 10, Some(4_242))
        .await?
        .expect("claim");
    // The signature is valid through height 10, so only a height above it moves the row.
    for height in [None, Some(10)] {
        assert!(
            !storage
                .requeue_confidential_wait(id, lease, Utc::now(), Utc::now(), height)
                .await?
        );
    }
    assert_eq!(storage.max_release_journal_slot().await?, Some(4_242));
    assert!(
        storage
            .requeue_confidential_wait(id, lease, Utc::now(), Utc::now(), Some(11))
            .await?
    );
    Ok(())
}

/// A held release's lease is bumped only while it still names the `Processing` row.
#[tokio::test(flavor = "multi_thread")]
async fn release_lease_refresh_needs_the_current_lease() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let id = storage
        .insert_db_transaction(&make_db_transaction(
            "lease_refresh",
            TransactionType::Withdrawal,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    let lease = updated_at_of(&pool, id).await;
    let stale = lease - chrono::Duration::seconds(1);
    assert_eq!(storage.refresh_release_lease(id, stale).await?, None);
    let fresh = storage
        .refresh_release_lease(id, lease)
        .await?
        .expect("ours");
    assert!(fresh > lease);
    assert_eq!(updated_at_of(&pool, id).await, fresh);
    // The old lease is spent.
    assert_eq!(storage.refresh_release_lease(id, lease).await?, None);
    sqlx::query("UPDATE transactions SET status = 'pending' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    let lease = updated_at_of(&pool, id).await;
    assert_eq!(storage.refresh_release_lease(id, lease).await?, None);
    Ok(())
}

/// A journaled release still in flight is unrecorded, for other rows of the mint, until the
/// indexer observes it by the slot asked about. Waits follow the journal's expiry.
#[tokio::test(flavor = "multi_thread")]
async fn unrecorded_release_and_withdrawal_wait() -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let sent = storage
        .insert_db_transaction(&make_db_transaction(
            "unrecorded_sent",
            TransactionType::Withdrawal,
        ))
        .await?;
    let next = storage
        .insert_db_transaction(&make_db_transaction(
            "unrecorded_next",
            TransactionType::Withdrawal,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    assert!(
        !storage
            .has_unrecorded_release("mint_addr", 100, next)
            .await?
    );
    let lease = updated_at_of(&pool, sent).await;
    storage
        .claim_and_persist_signature(sent, lease, "sig-unrecorded".to_string(), 10, Some(9))
        .await?
        .expect("claim");
    assert!(
        storage
            .has_unrecorded_release("mint_addr", 100, next)
            .await?
    );
    assert!(
        !storage
            .has_unrecorded_release("other_mint", 100, next)
            .await?
    );
    // A row never waits on its own journal.
    assert!(
        !storage
            .has_unrecorded_release("mint_addr", 100, sent)
            .await?
    );

    let (nonce,): (i64,) =
        sqlx::query_as("SELECT withdrawal_nonce FROM transactions WHERE id = $1")
            .bind(sent)
            .fetch_one(&pool)
            .await?;
    storage
        .insert_observed_releases_batch(&[DbObservedRelease {
            withdrawal_nonce: nonce,
            signature: "sig-unrecorded".to_string(),
            slot: 50,
            amount: None,
        }])
        .await?;
    assert!(
        !storage
            .has_unrecorded_release("mint_addr", 100, next)
            .await?
    );
    assert!(
        storage
            .has_unrecorded_release("mint_addr", 40, next)
            .await?
    );

    // The processor's wait: a journaled row moves only once its signature expired below
    // the height; an unjournaled one always does.
    let not_before = Utc::now() + chrono::Duration::minutes(5);
    let lease = updated_at_of(&pool, sent).await;
    for height in [None, Some(10)] {
        assert!(
            !storage
                .requeue_withdrawal_wait(sent, lease, not_before, Utc::now(), height)
                .await?
        );
    }
    assert!(
        storage
            .requeue_withdrawal_wait(sent, lease, not_before, Utc::now(), Some(11))
            .await?
    );
    let lease = updated_at_of(&pool, next).await;
    assert!(
        storage
            .requeue_withdrawal_wait(next, lease, not_before, Utc::now(), None)
            .await?
    );
    let status: String = sqlx::query_scalar("SELECT status::TEXT FROM transactions WHERE id = $1")
        .bind(next)
        .fetch_one(&pool)
        .await?;
    assert_eq!(status, "pending");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn oldest_confidential_park_reads_confidential_withdrawals_only(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    assert_eq!(storage.oldest_confidential_park().await?, None);
    let public = storage
        .insert_db_transaction(&make_db_transaction(
            "park_public",
            TransactionType::Withdrawal,
        ))
        .await?;
    let confidential = storage
        .insert_db_transaction(&make_db_transaction(
            "park_conf",
            TransactionType::Withdrawal,
        ))
        .await?;
    // The public park is older; only the confidential one counts.
    for id in [public, confidential] {
        sqlx::query(
            "UPDATE transactions SET status = 'manual_review', confidential = (id = $2) WHERE id = $1",
        )
        .bind(id)
        .bind(confidential)
        .execute(&pool)
        .await?;
    }
    let oldest = storage.oldest_confidential_park().await?.expect("one park");
    assert_eq!(oldest, updated_at_of(&pool, confidential).await);
    assert!(oldest > updated_at_of(&pool, public).await);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn rebalance_requests_round_trip_and_transition_once(
) -> Result<(), Box<dyn std::error::Error>> {
    use private_channel_indexer::storage::common::storage::confidential_sender::{
        rebalance_status, RebalanceDirection,
    };
    let (_pool, storage, _pg) = start_postgres().await?;
    let id = storage
        .insert_rebalance_request(
            "mint",
            RebalanceDirection::ToPublic,
            u64::MAX,
            1 << 60,
            "ops-1",
        )
        .await?
        .expect("a new id");
    let pending = storage
        .get_rebalance_requests(rebalance_status::PENDING)
        .await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(
        (
            pending[0].id,
            pending[0].direction,
            pending[0].amount,
            pending[0].expected_available
        ),
        (id, RebalanceDirection::ToPublic, u64::MAX, 1 << 60)
    );
    assert_eq!(pending[0].request_id, "ops-1");
    // An id is used once, whatever the first request's direction, amount or state.
    assert_eq!(
        storage
            .insert_rebalance_request("mint", RebalanceDirection::ToConfidential, 5, 0, "ops-1")
            .await?,
        None
    );
    let to_confidential = storage
        .insert_rebalance_request("mint", RebalanceDirection::ToConfidential, 5, 0, "ops-2")
        .await?
        .expect("a new id");
    let stored = storage
        .get_rebalance_requests(rebalance_status::PENDING)
        .await?;
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[1].id, to_confidential);
    assert!(
        storage
            .claim_rebalance_request(id, "sig", 1_200, 1_000)
            .await?
    );
    // A second sender racing the same request loses.
    assert!(
        !storage
            .claim_rebalance_request(id, "other", 1_300, 1_100)
            .await?
    );
    // The attempt's blockhash validity is journaled with its signature.
    let sent = storage
        .get_rebalance_requests(rebalance_status::SENT)
        .await?;
    assert_eq!(
        (
            sent[0].signature.as_deref(),
            sent[0].last_valid_block_height,
            sent[0].blockhash_slot
        ),
        (Some("sig"), Some(1_200), Some(1_000))
    );
    assert!(
        storage
            .transition_rebalance_request(
                id,
                rebalance_status::SENT,
                rebalance_status::COMPLETED,
                None,
                None
            )
            .await?
    );
    let done = storage
        .get_rebalance_requests(rebalance_status::COMPLETED)
        .await?;
    assert_eq!(done[0].signature.as_deref(), Some("sig"));
    Ok(())
}

// ── Confidential sender: the apply journal and the indexed pending inputs ────

#[tokio::test(flavor = "multi_thread")]
async fn operator_attempts_journal_settle_and_feed_the_pending_inputs(
) -> Result<(), Box<dyn std::error::Error>> {
    use private_channel_indexer::storage::common::storage::confidential_sender::{
        attempt_status, rebalance_status, OperatorAttempt, RebalanceDirection,
    };
    let (pool, storage, _pg) = start_postgres().await?;
    let attempt = |signature: &str| OperatorAttempt {
        id: 0,
        mint: CONF_MINT.to_string(),
        kind: "background".into(),
        signature: signature.into(),
        last_valid_block_height: 1_200,
        blockhash_slot: 1_000,
        prior_available: Some(u64::MAX),
        applied_pending: Some(1 << 60),
        status: attempt_status::SENT.into(),
        landed_slot: None,
        created_at: Utc::now(),
    };
    let first = storage.journal_operator_attempt(&attempt("a")).await?;
    let second = storage.journal_operator_attempt(&attempt("b")).await?;
    let open = storage
        .outstanding_operator_attempts(Some(CONF_MINT))
        .await?;
    assert_eq!(open.len(), 2);
    assert_eq!(
        (open[0].prior_available, open[0].applied_pending),
        (Some(u64::MAX), Some(1 << 60))
    );
    assert!(storage
        .outstanding_operator_attempts(Some("other"))
        .await?
        .is_empty());
    assert_eq!(storage.outstanding_operator_attempts(None).await?.len(), 2);

    // Settled once: landed with its slot, or dead.
    assert!(storage.settle_operator_attempt(first, Some(500)).await?);
    assert!(!storage.settle_operator_attempt(first, None).await?);
    assert!(storage.settle_operator_attempt(second, None).await?);
    assert!(storage
        .outstanding_operator_attempts(None)
        .await?
        .is_empty());
    let last = storage
        .last_landed_operator_attempt(CONF_MINT)
        .await?
        .expect("landed");
    assert_eq!((last.id, last.landed_slot), (first, Some(500)));
    // One per mint, for the boot seed of candidate (d).
    let mut other = attempt("c");
    other.mint = "other".into();
    let other = storage.journal_operator_attempt(&other).await?;
    assert!(storage.settle_operator_attempt(other, Some(400)).await?);
    let landed: Vec<(String, i64)> = storage
        .last_landed_operator_attempts()
        .await?
        .into_iter()
        .map(|a| (a.mint, a.id))
        .collect();
    assert_eq!(
        landed,
        vec![(CONF_MINT.to_string(), first), ("other".to_string(), other)]
    );

    // Deposits from the apply's slot on, undecrypted ones without an amount.
    for (sig, slot, amount) in [("d1", 499, 7), ("d2", 500, 8), ("d3", 501, 9)] {
        let mut row = make_db_transaction(sig, TransactionType::Deposit);
        row.mint = CONF_MINT.to_string();
        row.slot = slot;
        row.amount = TokenAmount(amount);
        row.confidential = true;
        storage.insert_db_transaction(&row).await?;
    }
    storage
        .insert_db_transaction(&undecrypted_deposit("d4", vec![1]))
        .await?;
    sqlx::query("UPDATE transactions SET slot = 502 WHERE signature = 'd4'")
        .execute(&pool)
        .await?;
    // A move completed after the apply was journaled counts; one completed before does not.
    let before = storage
        .insert_rebalance_request(
            CONF_MINT,
            RebalanceDirection::ToConfidential,
            3,
            0,
            "before",
        )
        .await?
        .unwrap();
    sqlx::query("UPDATE rebalance_requests SET status = 'completed', updated_at = NOW() - INTERVAL '1 hour' WHERE id = $1")
        .bind(before)
        .execute(&pool)
        .await?;
    let after = storage
        .insert_rebalance_request(CONF_MINT, RebalanceDirection::ToConfidential, 4, 0, "after")
        .await?
        .unwrap();
    storage
        .transition_rebalance_request(
            after,
            rebalance_status::PENDING,
            rebalance_status::COMPLETED,
            None,
            None,
        )
        .await?;
    let inputs = storage
        .confidential_pending_inputs(CONF_MINT, Some(&last))
        .await?;
    assert_eq!(
        inputs.deposits,
        vec![(500, Some(8)), (501, Some(9)), (502, None)]
    );
    assert_eq!(inputs.moves, vec![4]);
    // With no apply yet, everything counts.
    let all = storage.confidential_pending_inputs(CONF_MINT, None).await?;
    assert_eq!(all.deposits.len(), 4);
    assert_eq!(all.moves, vec![3, 4]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unsettled_confidential_release_is_found_except_the_asking_one(
) -> Result<(), Box<dyn std::error::Error>> {
    let (pool, storage, _pg) = start_postgres().await?;
    let mut row = make_db_transaction("rel", TransactionType::Withdrawal);
    row.mint = CONF_MINT.to_string();
    row.confidential = true;
    row.status = TransactionStatus::Processing;
    let id = storage.insert_db_transaction(&row).await?;
    assert!(
        !storage
            .confidential_release_unsettled(CONF_MINT, &[])
            .await?
    );
    storage
        .insert_release_signature(id, "sig".to_string(), 100, None)
        .await?;
    assert!(
        storage
            .confidential_release_unsettled(CONF_MINT, &[])
            .await?
    );
    assert!(
        !storage
            .confidential_release_unsettled(CONF_MINT, &[id])
            .await?
    );
    assert!(!storage.confidential_release_unsettled("other", &[]).await?);
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    assert!(
        !storage
            .confidential_release_unsettled(CONF_MINT, &[])
            .await?
    );
    Ok(())
}

/// A confidential sender that lost its lock must not claim a rebalance, journal an apply,
/// or make any other sender write, since a replacement may be writing the same mint.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_sender_writes_fail_once_the_lock_is_lost(
) -> Result<(), Box<dyn std::error::Error>> {
    use private_channel_indexer::storage::common::storage::confidential_sender::{
        attempt_status, rebalance_status, OperatorAttempt, RebalanceDirection,
    };
    let (pool, storage, container) = start_postgres().await?;
    let url = container_url(&container).await;
    let operator = CancellationToken::new();
    let attempt = OperatorAttempt {
        id: 0,
        mint: CONF_MINT.to_string(),
        kind: "background".into(),
        signature: "journaled".into(),
        last_valid_block_height: 1_200,
        blockhash_slot: 1_000,
        prior_available: Some(1),
        applied_pending: Some(2),
        status: attempt_status::SENT.into(),
        landed_slot: None,
        created_at: Utc::now(),
    };

    let pending = storage
        .insert_rebalance_request(CONF_MINT, RebalanceDirection::ToPublic, 5, 10, "pending")
        .await?
        .unwrap();
    let sent = storage
        .insert_rebalance_request(CONF_MINT, RebalanceDirection::ToConfidential, 5, 10, "sent")
        .await?
        .unwrap();
    assert!(
        storage
            .claim_rebalance_request(sent, "s", 1_200, 1_000)
            .await?
    );
    let outstanding = storage.journal_operator_attempt(&attempt).await?;
    let release = storage
        .insert_db_transaction(&make_db_transaction(
            "conf-fence",
            TransactionType::Withdrawal,
        ))
        .await?;
    storage
        .get_and_lock_pending_transactions(TransactionType::Withdrawal, 10)
        .await?;
    let lease = updated_at_of(&pool, release).await;

    let key = sender_lock_key(ProgramType::Escrow);
    let _guard = storage
        .try_acquire_sender_lock(key, "escrow", operator.clone(), Duration::from_secs(3600))
        .await?
        .expect("the lock must be free");
    terminate_advisory_lock_holder(&url, key).await;

    let claim = storage
        .claim_rebalance_request(pending, "late", 1_300, 1_100)
        .await;
    assert!(
        claim.is_err(),
        "claim on a lost lock must fail, got {claim:?}"
    );
    assert!(
        operator.is_cancelled(),
        "an unprovable fenced write must cancel the operator"
    );
    let journal = storage
        .journal_operator_attempt(&OperatorAttempt {
            signature: "late".into(),
            ..attempt
        })
        .await;
    assert!(
        journal.is_err(),
        "journal on a lost lock must fail, got {journal:?}"
    );
    assert!(storage
        .transition_rebalance_request(
            sent,
            rebalance_status::SENT,
            rebalance_status::COMPLETED,
            None,
            None
        )
        .await
        .is_err());
    assert!(storage
        .insert_rebalance_request(CONF_MINT, RebalanceDirection::ToPublic, 1, 1, "fenced")
        .await
        .is_err());
    assert!(storage
        .settle_operator_attempt(outstanding, Some(500))
        .await
        .is_err());
    assert!(storage
        .set_confidential_park_label(release, "confidential_stale_proof")
        .await
        .is_err());
    assert!(storage.record_confidential_landing_slot(900).await.is_err());
    assert!(storage
        .record_confidential_mint_state(CONF_MINT, 5, 900)
        .await
        .is_err());
    assert!(storage
        .requeue_confidential_wait(release, lease, Utc::now(), Utc::now(), None)
        .await
        .is_err());

    // Nothing applied: reads go through the pool, which is still healthy.
    let requests: Vec<(i64, String)> =
        sqlx::query_as("SELECT id, status FROM rebalance_requests ORDER BY id")
            .fetch_all(&pool)
            .await?;
    assert_eq!(
        requests,
        vec![(pending, "pending".into()), (sent, "sent".into())]
    );
    let attempts: Vec<(i64, String)> =
        sqlx::query_as("SELECT id, status FROM confidential_operator_attempts")
            .fetch_all(&pool)
            .await?;
    assert_eq!(attempts, vec![(outstanding, "sent".into())]);
    let (status, label): (String, Option<String>) = sqlx::query_as(
        "SELECT status::text, confidential_park_label FROM transactions WHERE id = $1",
    )
    .bind(release)
    .fetch_one(&pool)
    .await?;
    assert_eq!((status.as_str(), label), ("processing", None));
    assert_eq!(storage.confidential_landing_slot().await?, None);
    assert!(storage.confidential_mint_states().await?.is_empty());
    Ok(())
}

/// The sender keeps the last verified available per mint. It is opening-checked before use,
/// so confidential-recover and an escrow resync keep it: deleting it could strand the mint.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_mint_state_is_kept_through_recovery_and_resync(
) -> Result<(), Box<dyn std::error::Error>> {
    let (_pool, storage, _pg) = start_postgres().await?;
    storage
        .record_confidential_mint_state(CONF_MINT, 7, 100)
        .await?;
    storage
        .record_confidential_mint_state(CONF_MINT, u64::MAX, 120)
        .await?;
    storage
        .record_confidential_mint_state("other", 3, 90)
        .await?;
    let kept = vec![(CONF_MINT.to_string(), u64::MAX), ("other".to_string(), 3)];
    assert_eq!(storage.confidential_mint_states().await?, kept);

    // A recover that finds nothing to recover, then an escrow wipe.
    let guard =
        take_live_lock(&storage, LiveLockMode::Exclusive, "recover", Duration::ZERO).await?;
    storage
        .recover_confidential_fenced(&guard, Vec::new())
        .await?;
    assert_eq!(storage.confidential_mint_states().await?, kept);
    storage
        .wipe_program_fenced(&guard, ProgramType::Escrow)
        .await?;
    guard.stop_and_wait().await;
    assert_eq!(storage.confidential_mint_states().await?, kept);
    Ok(())
}
