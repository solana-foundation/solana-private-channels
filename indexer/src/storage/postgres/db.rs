use futures::future::BoxFuture;
use sqlx::{postgres::PgPoolOptions, Acquire, PgConnection, PgPool};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{info, warn};

use crate::{
    config::ProgramType,
    error::StorageError,
    indexer::checkpoint::program_key,
    storage::common::amount::TokenAmount,
    storage::common::models::{
        ChannelFence, DbConsumedMint, DbMint, DbMintStatus, DbObservedRelease, DbTransaction,
        FenceRecord, HaltInfo, MintDbBalance, MintInFlightAmount, MintStatusAtSlot,
        ReleasedWithdrawal, ResyncBlockers, ServicedRow, StoredSig, TransactionStatus,
        TransactionType,
    },
    storage::common::storage::count_pending_transactions::PendingBacklog,
    storage::common::storage::live_lock::{LiveLockMode, LIVE_STATE_LOCK_KEY},
    storage::common::storage::resync_state::resync_halt_reason,
    storage::common::storage::{RemintClaim, RequeueOutcome},
    storage::postgres::lock_connection::LockConnection,
    PostgresConfig,
};

mod transaction_cols {
    pub const ID: &str = "id";
    pub const SIGNATURE: &str = "signature";
    pub const SLOT: &str = "slot";
    pub const INITIATOR: &str = "initiator";
    pub const RECIPIENT: &str = "recipient";
    pub const MINT: &str = "mint";
    pub const AMOUNT: &str = "amount";
    pub const MEMO: &str = "memo";
    pub const STATUS: &str = "status";
    pub const TRANSACTION_TYPE: &str = "transaction_type";
    pub const WITHDRAWAL_NONCE: &str = "withdrawal_nonce";
    pub const CREATED_AT: &str = "created_at";
    pub const UPDATED_AT: &str = "updated_at";
    pub const PROCESSED_AT: &str = "processed_at";
    pub const COUNTERPART_SIGNATURE: &str = "counterpart_signature";
    pub const TRACE_ID: &str = "trace_id";
    pub const REMINT_SIGNATURES: &str = "remint_signatures";
    pub const REMINT_LAST_VALID_BLOCK_HEIGHTS: &str = "remint_last_valid_block_heights";
    pub const PENDING_REMINT_DEADLINE_AT: &str = "pending_remint_deadline_at";
    pub const FINALITY_CHECK_ATTEMPTS: &str = "finality_check_attempts";
    pub const RECOVERY_REQUEUE_ATTEMPTS: &str = "recovery_requeue_attempts";
    pub const INSTRUCTION_INDEX: &str = "instruction_index";
    pub const INNER_INDEX: &str = "inner_index";
    pub const LANDED_REMINT_SIGNATURE: &str = "landed_remint_signature";
    pub const RELEASE_REFUSED_ON_CHAIN: &str = "release_refused_on_chain";
    pub const CONFIDENTIAL: &str = "confidential";
    pub const NOT_BEFORE: &str = "not_before";
    pub const WAIT_STARTED_AT: &str = "wait_started_at";
    pub const CONFIDENTIAL_UNDECRYPTED: &str = "confidential_undecrypted";
    pub const CONFIDENTIAL_RAW: &str = "confidential_raw";
}

/// ON CONFLICT target for the transactions composite uniqueness. inner_index is
/// NULL for top-level rows and a unique index treats NULLs as distinct, so it is
/// coalesced to -1 (an impossible position) to keep the triple `(signature,
/// instruction_index, inner_index)` collision-detecting for them too. Inner rows
/// carry a real >= 0 inner_index.
const TX_CONFLICT_TARGET: &str = "(signature, instruction_index, COALESCE(inner_index, -1))";

#[derive(Clone)]
pub struct PostgresDb {
    pool: PgPool,
    /// Installed once a sender wins the advisory lock. Shared across clones so
    /// every sender-owned write in the process routes to the one session that
    /// proves ownership. `None` in every other process and in tests that never
    /// take the lock, where those writes use the pool exactly as before.
    sender_fence: Arc<Mutex<Option<Arc<LockConnection>>>>,
}

/// Idle seconds before Postgres starts probing a lock session's socket, then the
/// probe spacing and how many may go unanswered. Together they reap a vanished
/// holder in under two minutes instead of the OS default of roughly two hours.
const LOCK_KEEPALIVE_IDLE_SECS: u32 = 60;
const LOCK_KEEPALIVE_INTERVAL_SECS: u32 = 15;
const LOCK_KEEPALIVE_COUNT: u32 = 3;

/// How long a statement on a lock session may wait for a lock another session holds.
/// A resync runs with the workers scaled to zero, so nothing should be queueing it; this
/// is long enough to outlast a passing query and short enough to fail fast otherwise.
const LOCK_WAIT_TIMEOUT_MS: &str = "10000";

/// Ask Postgres to reap this session quickly if the holder's host disappears.
///
/// A vanished host sends no FIN, so the backend sits in `recv()` holding the
/// advisory lock for hours while nothing is running. Every worker holds the
/// live-state key, so one such host would refuse every resync for that long.
/// Best effort: a unix socket or an unsupported platform ignores these.
pub async fn apply_lock_session_keepalives(conn: &mut PgConnection) {
    // `SET` takes no bind parameters, which would force the values into the statement text.
    let applied = sqlx::query(
        "SELECT set_config('tcp_keepalives_idle', $1, false),
                set_config('tcp_keepalives_interval', $2, false),
                set_config('tcp_keepalives_count', $3, false)",
    )
    .bind(LOCK_KEEPALIVE_IDLE_SECS.to_string())
    .bind(LOCK_KEEPALIVE_INTERVAL_SECS.to_string())
    .bind(LOCK_KEEPALIVE_COUNT.to_string())
    .execute(conn)
    .await;

    if let Err(e) = applied {
        warn!("Could not set TCP keepalives on the lock session: {e}");
    }
}

/// Bound how long fenced work waits for somebody else's table lock.
///
/// The drop needs ACCESS EXCLUSIVE on every table, so one unexpected session holding a
/// read is enough to queue it. Without this that wait is unbounded, and the heartbeat
/// reads the busy connection as alive, so a queued drop wedges the resync while it holds
/// the exclusive lock and every worker stays refused. Best effort; the client-side cap
/// still applies.
pub async fn apply_lock_session_lock_timeout(conn: &mut PgConnection) {
    // `SET` takes no bind parameters, which would force the value into the statement text.
    if let Err(e) = sqlx::query("SELECT set_config('lock_timeout', $1, false)")
        .bind(LOCK_WAIT_TIMEOUT_MS)
        .execute(conn)
        .await
    {
        warn!("Could not set lock_timeout on the lock session: {e}");
    }
}

/// Does *this* session still hold the advisory lock for `key`?
///
/// Not `pg_try_advisory_lock`: it returns true once we have lost the lock too,
/// silently re-taking it and hiding the gap we are looking for.
///
/// A bigint key lives in three columns, `classid` (high 32 bits), `objid` (low
/// 32) and `objsubid` (always 1). Match all three, since both sender roles share
/// a `classid`, and `pid` too, so the answer is "we hold it", not "someone does".
pub async fn probe_advisory_lock_held(
    conn: &mut PgConnection,
    key: i64,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        r#"
        SELECT EXISTS (
          SELECT 1 FROM pg_locks
          WHERE locktype = 'advisory'
            AND pid = pg_backend_pid()
            AND objsubid = 1
            AND granted
            AND ((classid::bigint << 32) | objid::bigint) = $1
        )
        "#,
    )
    .bind(key)
    .fetch_one(conn)
    .await
}

/// Release the session advisory lock for `key`. Returning to the pool does not do this.
///
/// sqlx runs at most a ping when a connection goes back and never `DISCARD ALL`,
/// so without an explicit unlock the lock rides an idle pooled connection and
/// locks out every future sender until the pool happens to recycle it.
pub async fn release_advisory_lock(conn: &mut PgConnection, key: i64) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(key)
        .execute(conn)
        .await?;
    Ok(())
}

/// Server-side bounds on an unfenced stalled completion, matching the sender lock session's.
const UNFENCED_COMPLETION_LOCK_TIMEOUT_MS: &str = "3000";
const UNFENCED_COMPLETION_STATEMENT_TIMEOUT_MS: &str = "5000";

/// The CAS behind `try_complete_stalled_withdrawal_internal`, on whichever session the caller picked.
async fn complete_stalled_withdrawal(
    conn: &mut PgConnection,
    transaction_id: i64,
    expected_updated_at: chrono::DateTime<chrono::Utc>,
    from_status: TransactionStatus,
    counterpart_signature: Option<String>,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        r#"
        UPDATE transactions
        SET status = 'completed',
            counterpart_signature = COALESCE($4, counterpart_signature),
            processed_at = NOW()
        WHERE id = $1
          AND updated_at = $2
          AND status = $3
          AND status IN ('manual_review', 'pending_remint')
          AND transaction_type = 'withdrawal'
        "#,
    )
    .bind(transaction_id)
    .bind(expected_updated_at)
    .bind(from_status)
    .bind(counterpart_signature)
    .execute(conn)
    .await?;

    Ok(result.rows_affected() == 1)
}

/// Advisory key that serializes `init_schema` across processes. Distinct from every other key.
pub const SCHEMA_INIT_LOCK_KEY: i64 = 0x53_43_48_45_4D_41_5F_49; // "SCHEMA_I"
/// Lock waits before init gives up, each capped by the lock session's lock_timeout.
const SCHEMA_INIT_LOCK_ATTEMPTS: u32 = 3;

fn is_lock_timeout(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| code == "55P03")
}

// Returns true when the URL parses and its password is absent or empty (a blanked secret).
// Kept in sync with the identical guard in core's accounts/postgres.rs.
fn database_url_password_is_blank(database_url: &str) -> bool {
    match url::Url::parse(database_url) {
        // None (no password) and Some("") (blanked secret) are both missing credentials.
        Ok(parsed) => parsed.password().unwrap_or("").is_empty(),
        // Leave unparseable URLs for sqlx to reject with the real connection error.
        Err(_) => false,
    }
}

/// A full reset of every table, in dependency order. Only the pooled `drop_tables` uses it;
/// resync deletes its own program's rows instead (see `wipe_program_on`).
const DROP_STATEMENTS: [&str; 18] = [
    "DROP TABLE IF EXISTS resync_state CASCADE",
    "DROP TABLE IF EXISTS confidential_foreign_mints CASCADE",
    "DROP TABLE IF EXISTS confidential_mint_state CASCADE",
    "DROP TABLE IF EXISTS confidential_operator_attempts CASCADE",
    "DROP TABLE IF EXISTS confidential_sender_state CASCADE",
    "DROP TABLE IF EXISTS rebalance_requests CASCADE",
    "DROP TABLE IF EXISTS consumed_channel_mints CASCADE",
    "DROP TABLE IF EXISTS mint_status_history CASCADE",
    "DROP TABLE IF EXISTS pending_release_signatures CASCADE",
    "DROP TABLE IF EXISTS observed_releases CASCADE",
    "DROP TABLE IF EXISTS pending_remint_signatures CASCADE",
    "DROP TABLE IF EXISTS reconciliation_halt CASCADE",
    "DROP TABLE IF EXISTS transactions CASCADE",
    "DROP TABLE IF EXISTS indexer_state CASCADE",
    "DROP TABLE IF EXISTS mints CASCADE",
    "DROP SEQUENCE IF EXISTS withdrawal_nonce_seq CASCADE",
    "DROP TYPE IF EXISTS transaction_status CASCADE",
    "DROP TYPE IF EXISTS transaction_type CASCADE",
];

/// Statuses whose outcome is settled, so their broadcast journals prove nothing is in flight.
const TERMINAL_STATUSES: &str = "('completed', 'failed', 'failed_reminted')";

/// Back to `Pending` until `not_before`, keeping the first `wait_started_at`; the attempt
/// counter is untouched. A journaled row moves only when every signature expired below the
/// confirmed block height `$5`; with no height, only an unjournaled row moves.
const REQUEUE_WAIT_SQL: &str = r#"
    UPDATE transactions
    SET status = 'pending',
        not_before = $3,
        wait_started_at = COALESCE(wait_started_at, $4)
    WHERE id = $1
      AND status = 'processing'
      AND updated_at = $2
      AND NOT EXISTS (
          SELECT 1 FROM pending_release_signatures
          WHERE transaction_id = $1
            AND ($5::BIGINT IS NULL OR last_valid_block_height >= $5)
      )
"#;

/// Rows the reconciliation envelope counts: unsettled deposits only. A withdrawal burns before it releases,
/// so an unsettled one can never explain supply above custody, only hide a real shortfall.
const ENVELOPE_ROWS: &str =
    "(transaction_type = 'deposit' AND status IN ('pending', 'processing', 'parked', 'pending_remint'))";

/// Statuses that can still have a broadcast in flight whether or not a journal survives.
const UNSETTLED_STATUSES: &str = "('processing', 'pending_remint', 'manual_review')";

/// A withdrawal counts as paid out when the escrow indexer recorded its release at or below
/// the bound. `r` is the aggregate's join, which carries that bound.
const RELEASED_BY_OBSERVATION: &str = "r.withdrawal_nonce IS NOT NULL";

/// The same, plus the operator's own record of a confirmed payout. `completed` carries no
/// slot, so it can only misjudge a payout finalized after the custody reading: the window
/// between that reading and this query, not the indexer's lag.
const RELEASED_BY_OBSERVATION_OR_STATUS: &str =
    "(t.status = 'completed' OR r.withdrawal_nonce IS NOT NULL)";

/// Mint sources besides `mints` that the escrow program has vetted: status history, deposits,
/// and withdrawals with an observed release, since `ReleaseFunds` checks the `AllowedMint`.
/// A withdrawal row on its own is channel-side, where anyone can burn a mint of their own.
const UNLISTED_MINT_SOURCES: &str = "SELECT mint_address FROM mint_status_history \
     UNION SELECT mint AS mint_address FROM transactions WHERE transaction_type = 'deposit' \
     UNION SELECT t.mint AS mint_address FROM transactions t \
       JOIN observed_releases r ON r.withdrawal_nonce = t.withdrawal_nonce \
       WHERE t.transaction_type = 'withdrawal'";

/// A slot read from `indexer_state`. No service writes a negative one, and a plain cast would
/// turn it into a huge slot that counts every block as already indexed.
fn indexer_state_slot(column: &str, program_type: &str, slot: i64) -> Result<u64, sqlx::Error> {
    u64::try_from(slot).map_err(|_| {
        sqlx::Error::Decode(
            format!("indexer_state.{column} for {program_type} is negative ({slot})").into(),
        )
    })
}

/// The per-mint reconciliation aggregate. Only the test for a released withdrawal varies, so
/// both reads share one shape and one mint universe: `mints` plus the unlisted mints.
///
/// A payout discharges what the chain says it moved, capped at what its row owed: releasing
/// less leaves the rest owed, and releasing more leaves the excess standing as a shortfall
/// rather than netting itself out against the custody it took.
fn mint_balances_query(released: &str) -> String {
    format!(
        r#"
            WITH universe AS (
                SELECT mint_address FROM mints
                UNION {UNLISTED_MINT_SOURCES}
            )
            SELECT
                u.mint_address,
                COALESCE(m.token_program, '') AS token_program,
                COALESCE(
                    SUM(CASE WHEN t.transaction_type = 'deposit' THEN t.amount ELSE 0 END),
                    0
                )::NUMERIC AS total_deposits,
                COALESCE(
                    SUM(CASE WHEN t.transaction_type = 'withdrawal'
                              AND {released}
                             THEN LEAST(COALESCE(r.amount::NUMERIC, t.amount), t.amount)
                             ELSE 0 END),
                    0
                )::NUMERIC AS total_withdrawals
            FROM universe u
            LEFT JOIN mints m ON m.mint_address = u.mint_address
            LEFT JOIN transactions t
              ON t.mint = u.mint_address
             AND (t.transaction_type = 'withdrawal' OR t.slot <= $1)
            LEFT JOIN observed_releases r
              ON r.withdrawal_nonce = t.withdrawal_nonce
             AND r.slot <= $1
            GROUP BY u.mint_address, m.token_program
            "#
    )
}

impl PostgresDb {
    pub async fn new(config: &PostgresConfig) -> Result<Self, sqlx::Error> {
        // Fail closed: reject a blank password before connecting (blanked env templates interpolate an empty ${POSTGRES_PASSWORD} into a passwordless URL).
        if database_url_password_is_blank(&config.database_url) {
            return Err(sqlx::Error::Configuration(
                "database_url password component is empty; set a non-empty POSTGRES_PASSWORD"
                    .into(),
            ));
        }

        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .connect(&config.database_url)
            .await?;

        Ok(Self {
            pool,
            sender_fence: Arc::new(Mutex::new(None)),
        })
    }

    fn sender_fence(&self) -> Option<Arc<LockConnection>> {
        self.sender_fence
            .lock()
            .expect("sender fence mutex poisoned")
            .clone()
    }

    /// Run one sender-owned write. With a sender lock held it executes on the
    /// lock's own session, which is what makes the write unforgeable proof of
    /// ownership; without one it behaves exactly as an unfenced pool write.
    ///
    /// Only ops whose sole production caller is the sender may use this. Routing
    /// recovery or the processor through here would make a dead sender's rows
    /// uncleanable, which is the opposite of the intent. The one exception is the
    /// boot pre-flight completing a `pending_remint` row: it runs under the lock,
    /// and a process that loses it exits, so the next boot clears the row.
    async fn run_sender_owned<T, F>(&self, f: F) -> Result<T, sqlx::Error>
    where
        F: for<'c> FnOnce(&'c mut PgConnection) -> BoxFuture<'c, Result<T, sqlx::Error>>,
    {
        match self.sender_fence() {
            Some(fence) => fence.run(f).await,
            None => {
                let mut conn = self.pool.acquire().await?;
                f(&mut conn).await
            }
        }
    }

    /// Every indexer and operator runs this at boot against the same database, and its
    /// DDL is not safe to run concurrently, so inits take turns on an advisory lock.
    /// The lock lives on its own connection, so closing it releases the lock on any exit.
    pub async fn init_schema(&self) -> Result<(), sqlx::Error> {
        let mut lock_conn =
            <PgConnection as sqlx::Connection>::connect_with(&self.pool.connect_options()).await?;
        apply_lock_session_keepalives(&mut lock_conn).await;
        apply_lock_session_lock_timeout(&mut lock_conn).await;
        // Each wait is capped by lock_timeout, so a wedged holder fails boot instead of hanging it.
        let mut attempt = 1;
        loop {
            match sqlx::query("SELECT pg_advisory_lock($1)")
                .bind(SCHEMA_INIT_LOCK_KEY)
                .execute(&mut lock_conn)
                .await
            {
                Ok(_) => break,
                Err(e) if attempt < SCHEMA_INIT_LOCK_ATTEMPTS && is_lock_timeout(&e) => {
                    warn!("Schema init lock still held by another session, retrying (attempt {attempt}/{SCHEMA_INIT_LOCK_ATTEMPTS})");
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
        let result = self.init_schema_locked().await;
        // A failed close means the session is already gone, and the lock with it.
        if let Err(e) = sqlx::Connection::close(lock_conn).await {
            warn!("Schema init lock session did not close cleanly: {e}");
        }
        result
    }

    async fn init_schema_locked(&self) -> Result<(), sqlx::Error> {
        // Ensure pgcrypto is available for gen_random_uuid()
        sqlx::query(r#"CREATE EXTENSION IF NOT EXISTS "pgcrypto""#)
            .execute(&self.pool)
            .await?;

        // Create enum type for transaction status
        sqlx::query(
            r#"
            DO $$ BEGIN
                CREATE TYPE transaction_status AS ENUM ('pending', 'processing', 'completed', 'failed');
            EXCEPTION
                WHEN duplicate_object THEN null;
            END $$;
            "#,
        )
        .execute(&self.pool)

        .await?;

        // Create enum type for transaction type
        sqlx::query(
            r#"
            DO $$ BEGIN
                CREATE TYPE transaction_type AS ENUM ('deposit', 'withdrawal');
            EXCEPTION
                WHEN duplicate_object THEN null;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Create transactions table
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS transactions (
                id BIGSERIAL PRIMARY KEY,
                signature TEXT NOT NULL,
                instruction_index INTEGER NOT NULL DEFAULT 0,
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
                counterpart_signature TEXT,
                trace_id TEXT NOT NULL DEFAULT gen_random_uuid()::text
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Durable identity is the triple (signature, instruction_index, inner_index):
        // a transaction can carry several instructions and each can emit more via CPI.
        // Add the columns, then build the triple index directly (skipping the obsolete
        // two-part index older schemas used) while any old single-signature uniqueness
        // is still in force, so signature is never unprotected; backfilled rows stay
        // unique so the build is clean. signature leads the index, so existing
        // WHERE signature = $1 lookups remain index-served.
        info!("Running transaction identity migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS instruction_index INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS inner_index INTEGER;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_transactions_signature_ix_inner \
             ON transactions (signature, instruction_index, COALESCE(inner_index, -1))",
        )
        .execute(&self.pool)
        .await?;
        // Drop the old single-signature and two-part uniqueness now that the triple
        // index is in force. The two-part index is cleaned up for older databases that
        // carry it but is never rebuilt: valid CPI rows sharing (signature,
        // instruction_index) would make a rebuild collide and abort startup.
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_signature_key;
                DROP INDEX IF EXISTS idx_transactions_signature;
                DROP INDEX IF EXISTS idx_transactions_signature_ix;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("transaction identity migration complete");

        // Create indexes for transactions
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_transactions_status ON transactions (status)")
            .execute(&self.pool)
            .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_transactions_type ON transactions (transaction_type)",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query("CREATE INDEX IF NOT EXISTS idx_transactions_slot ON transactions (slot)")
            .execute(&self.pool)
            .await?;

        // The reconciliation mint universe and every ledger read join on mint.
        sqlx::query("CREATE INDEX IF NOT EXISTS idx_transactions_mint ON transactions (mint)")
            .execute(&self.pool)
            .await?;

        // Channel slots sit far below Solana slots, so `slot > anchor` on the shared slot index would
        // walk every deposit. Withdrawals only, so the build is small; plain like the rest of init.
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_transactions_withdrawal_slot \
             ON transactions (slot) WHERE transaction_type = 'withdrawal'",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_transactions_initiator ON transactions (initiator)",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_transactions_recipient ON transactions (recipient)",
        )
        .execute(&self.pool)
        .await?;

        // Idempotent migration: add trace_id to existing databases
        info!("Running trace_id migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS trace_id TEXT;
                UPDATE transactions SET trace_id = gen_random_uuid()::text WHERE trace_id IS NULL;
                IF EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_name = 'transactions' AND column_name = 'trace_id' AND is_nullable = 'YES'
                ) THEN
                    ALTER TABLE transactions ALTER COLUMN trace_id SET NOT NULL;
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("trace_id migration complete");

        // Idempotent migration: add remint_signatures to existing databases
        info!("Running remint_signatures migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN                                                                         
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS remint_signatures TEXT[];     
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("remint_signatures migration complete");

        // Idempotent migration: durable full release-attempt list recorded on an
        // SMT-confirmed completion. Mirrors the remint_signatures column shape.
        info!("Running release_signatures migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS release_signatures TEXT[];
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("release_signatures migration complete");

        // Idempotent migration: add pending_remint_deadline_at to existing databases
        info!("Running pending_remint_deadline_at migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions ADD COLUMN IF NOT EXISTS pending_remint_deadline_at
        TIMESTAMPTZ;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("pending_remint_deadline_at migration complete");

        // Parallel array to remint_signatures: last_valid_block_height per stored
        // signature so the remint gate can prove a broadcast can no longer land.
        info!("Running remint_last_valid_block_heights migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS remint_last_valid_block_heights BIGINT[];
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("remint_last_valid_block_heights migration complete");

        // Persisted defer-counter for pending remints so the
        // MAX_FINALITY_CHECK_ATTEMPTS budget survives operator restarts.
        info!("Running finality_check_attempts migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS finality_check_attempts INTEGER NOT NULL DEFAULT 0;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("finality_check_attempts migration complete");

        // Durable recovery requeue counter so the MAX_RECOVERY_REQUEUE_ATTEMPTS
        // cap survives operator restarts.
        info!("Running recovery_requeue_attempts migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS recovery_requeue_attempts INTEGER NOT NULL DEFAULT 0;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("recovery_requeue_attempts migration complete");

        // Confirmed remint signature, recorded synchronously after the remint
        // confirms so a crash before the async writer cannot leave the row at
        // pending_remint with a landed remint (which restart recovery replays).
        info!("Running landed_remint_signature migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS landed_remint_signature TEXT;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("landed_remint_signature migration complete");

        // A release the program refused is proof no payout occurred and the only
        // such proof that outlives a bitmap rotation, so it is persisted with the
        // pending remint. NOT NULL DEFAULT FALSE: every row written before this
        // column existed was queued without a refusal, so false is its true value.
        info!("Running release_refused_on_chain migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS release_refused_on_chain BOOLEAN NOT NULL DEFAULT FALSE;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("release_refused_on_chain migration complete");

        // Confidential transfers. NOT NULL DEFAULT FALSE: every older row is public.
        // `not_before` and `wait_started_at` hold a confidential release's wait for
        // a provable balance; NULL means no wait. An undecryptable deposit keeps its
        // raw event in `confidential_raw` and poisons its mint while flagged.
        sqlx::query(
            "ALTER TABLE transactions
                ADD COLUMN IF NOT EXISTS confidential BOOLEAN NOT NULL DEFAULT FALSE,
                ADD COLUMN IF NOT EXISTS not_before TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS wait_started_at TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS confidential_undecrypted BOOLEAN NOT NULL DEFAULT FALSE,
                ADD COLUMN IF NOT EXISTS confidential_raw BYTEA",
        )
        .execute(&self.pool)
        .await?;
        // The poisoned-mint lookup runs per confidential withdrawal and per reconciliation tick;
        // flagged rows are rare, so a partial index keeps it off a full table scan.
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_transactions_confidential_undecrypted_mint \
             ON transactions (mint) WHERE confidential_undecrypted",
        )
        .execute(&self.pool)
        .await?;
        // The label a confidential release parks with once its journal gate proves no attempt
        // landed. Persisted so a restart during that wait still parks instead of reminting.
        sqlx::query(
            "ALTER TABLE transactions ADD COLUMN IF NOT EXISTS confidential_park_label TEXT",
        )
        .execute(&self.pool)
        .await?;
        // The available the withdraw sender verified after its last landed transaction per mint,
        // so a restart keeps a candidate the opening check can still confirm.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS confidential_mint_state (
                mint TEXT PRIMARY KEY,
                verified_available NUMERIC(20,0) NOT NULL,
                slot BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;
        // Mints whose escrow account was seen configured under another key. Read at boot, since
        // such a mint may have no other row; an account is never re-keyed, so rows never go.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS confidential_foreign_mints (mint TEXT PRIMARY KEY)",
        )
        .execute(&self.pool)
        .await?;
        // The landing slot of the withdraw sender's last own confirmed confidential transaction.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS confidential_sender_state (
                id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
                last_landing_slot BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Widen a legacy BIGINT amount column to NUMERIC(20,0). BIGINT wraps amounts
        // above i64::MAX negative; the cast is lossless and the guard makes it a no-op
        // once already NUMERIC. Required because the BigDecimal decoder rejects BIGINT.
        info!("Running amount NUMERIC widening migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                IF EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_name = 'transactions'
                      AND column_name = 'amount'
                      AND data_type = 'bigint'
                ) THEN
                    ALTER TABLE transactions ALTER COLUMN amount TYPE NUMERIC(20,0);
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("amount NUMERIC widening migration complete");

        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_transactions_trace_id ON transactions (trace_id)",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_transactions_counterpart_signature ON transactions (counterpart_signature) WHERE counterpart_signature IS NOT NULL",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_transactions_withdrawal_nonce_unique ON transactions (withdrawal_nonce) WHERE withdrawal_nonce IS NOT NULL AND transaction_type = 'withdrawal'",
        )
        .execute(&self.pool)
        .await?;

        // Create withdrawal nonce sequence
        sqlx::query(
            r#"
            CREATE SEQUENCE IF NOT EXISTS withdrawal_nonce_seq START 0 MINVALUE 0;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Create trigger to auto-assign withdrawal_nonce for withdrawal transactions
        sqlx::query(
            r#"
            CREATE OR REPLACE FUNCTION assign_withdrawal_nonce()
            RETURNS TRIGGER AS $$
            BEGIN
                IF NEW.transaction_type = 'withdrawal' AND NEW.withdrawal_nonce IS NULL THEN
                    NEW.withdrawal_nonce := NEXTVAL('withdrawal_nonce_seq');
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Create only if missing. Live workers insert during boot, so dropping and
        // recreating would let a withdrawal land without a nonce between the two.
        // A change to this definition therefore needs its own migration; only the
        // function body above is applied to existing databases.
        sqlx::query(
            r#"
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'trigger_assign_withdrawal_nonce' AND tgrelid = 'transactions'::regclass) THEN
                    CREATE TRIGGER trigger_assign_withdrawal_nonce BEFORE INSERT ON transactions
                    FOR EACH ROW EXECUTE FUNCTION assign_withdrawal_nonce();
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Create indexer_state table for checkpoint tracking
        sqlx::query(
            r#"
            -- last_committed_slot stays nullable so only the checkpoint writer can claim
            -- a slot. A default would let a row created for a rotation target read back
            -- as "indexed through genesis" on a ledger nothing has ever indexed.
            CREATE TABLE IF NOT EXISTS indexer_state (
                program_type TEXT PRIMARY KEY,
                last_committed_slot BIGINT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_indexer_state_program ON indexer_state (program_type)",
        )
        .execute(&self.pool)
        .await?;

        // The channel fence. Additive and nullable so older binaries ignore it.
        sqlx::query(
            "ALTER TABLE indexer_state
                ADD COLUMN IF NOT EXISTS fence_slot BIGINT,
                ADD COLUMN IF NOT EXISTS fence_blockhash TEXT",
        )
        .execute(&self.pool)
        .await?;

        // Widen an already-created table. Rows written before this still hold their
        // defaulted zero, which no migration can tell apart from a real genesis
        // checkpoint, so this only stops new phantom rows being made.
        sqlx::query(
            "ALTER TABLE indexer_state
                ALTER COLUMN last_committed_slot DROP DEFAULT,
                ALTER COLUMN last_committed_slot DROP NOT NULL",
        )
        .execute(&self.pool)
        .await?;

        // Create updated_at trigger function
        sqlx::query(
            r#"
            CREATE OR REPLACE FUNCTION update_updated_at_column()
            RETURNS TRIGGER AS $$
            BEGIN
                NEW.updated_at = NOW();
                RETURN NEW;
            END;
            $$ language 'plpgsql';
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Add triggers for updated_at
        sqlx::query(
            r#"
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'update_transactions_updated_at') THEN
                    CREATE TRIGGER update_transactions_updated_at BEFORE UPDATE ON transactions
                    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
                END IF;

            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // A park label and a wait belong to one park: leaving manual_review by any path, the
        // runbooks' re-arm SQL included, drops both.
        sqlx::query(
            r#"
            CREATE OR REPLACE FUNCTION clear_park_on_rearm()
            RETURNS TRIGGER AS $$
            BEGIN
                IF OLD.status = 'manual_review' AND NEW.status <> 'manual_review' THEN
                    NEW.confidential_park_label = NULL;
                    NEW.wait_started_at = NULL;
                    NEW.not_before = NULL;
                END IF;
                RETURN NEW;
            END;
            $$ language 'plpgsql';
            "#,
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            r#"
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'clear_transactions_park_on_rearm') THEN
                    CREATE TRIGGER clear_transactions_park_on_rearm BEFORE UPDATE OF status ON transactions
                    FOR EACH ROW EXECUTE FUNCTION clear_park_on_rearm();
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Add trigger for indexer_state updated_at
        sqlx::query(
            r#"
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'update_indexer_state_updated_at') THEN
                    CREATE TRIGGER update_indexer_state_updated_at BEFORE UPDATE ON indexer_state
                    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Create mints table for simple lookup
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS mints (
                mint_address TEXT PRIMARY KEY,
                decimals SMALLINT NOT NULL,
                token_program TEXT NOT NULL,
                withdraw_fee NUMERIC(20,0) NOT NULL,
                min_withdraw_amount NUMERIC(20,0) NOT NULL DEFAULT 0,
                allow_mint_slot BIGINT NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Current allow/block state. Existing rows backfill to 'allowed' via the
        // default; the point-in-time history lives in mint_status_history.
        sqlx::query(
            "ALTER TABLE mints ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'allowed'",
        )
        .execute(&self.pool)
        .await?;

        // Current withdrawal gate, mirrored from mint_status_history the same way
        // status is. The withdrawal pre-flight reads this per withdrawal, so an
        // admin blocking a live mint no longer needs an operator restart to land.
        // Existing rows backfill to open, which is what they were.
        sqlx::query(
            "ALTER TABLE mints ADD COLUMN IF NOT EXISTS withdrawals_blocked BOOLEAN NOT NULL DEFAULT FALSE",
        )
        .execute(&self.pool)
        .await?;

        // From the AllowMint event: a ConfidentialMintBurn mint, whose channel
        // config refuses public withdrawals. Existing rows backfill to false; a
        // mint-burn mint allowed before this needs its AllowMint run again.
        sqlx::query(
            "ALTER TABLE mints ADD COLUMN IF NOT EXISTS confidential_only BOOLEAN NOT NULL DEFAULT FALSE",
        )
        .execute(&self.pool)
        .await?;

        // Add failed_reminted status for withdrawal remint recovery
        sqlx::query(
            r#"
            ALTER TYPE transaction_status ADD VALUE IF NOT EXISTS 'failed_reminted';
            "#,
        )
        .execute(&self.pool)
        .await?;

        // A reminted row must carry the remint that refunded it, whoever writes
        // it, or a later re-arm cannot tell the row was already refunded.
        sqlx::query(
            r#"
            DO $$ BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conname = 'failed_reminted_has_landed_signature'
                      AND conrelid = 'transactions'::regclass
                ) THEN
                    ALTER TABLE transactions
                    ADD CONSTRAINT failed_reminted_has_landed_signature
                    CHECK (status <> 'failed_reminted' OR landed_remint_signature IS NOT NULL);
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Add manual_review status for unconfirmed remints requiring investigation
        sqlx::query(
            r#"
            ALTER TYPE transaction_status ADD VALUE IF NOT EXISTS 'manual_review';
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Add pending_remint status for withdrawals that failed and have to be processed for remint
        sqlx::query(
            r#"
            ALTER TYPE transaction_status ADD VALUE IF NOT EXISTS 'pending_remint';
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Add parked status for withdrawals blocked by an unresolved ambiguous nonce
        sqlx::query(
            r#"
            ALTER TYPE transaction_status ADD VALUE IF NOT EXISTS 'parked';
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS mint_status_history (
                mint_address      TEXT       NOT NULL,
                status            TEXT       NOT NULL CHECK (status IN ('allowed','blocked')),
                effective_slot    BIGINT     NOT NULL,
                transaction_index INTEGER    NOT NULL,
                instruction_index INTEGER    NOT NULL,
                inner_index       INTEGER,
                signature         TEXT       NOT NULL,
                created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // The withdrawal gate as of each transition. Rows predating the split
        // backfill to open: BlockMint could not gate withdrawals independently
        // then, so that is what they meant.
        sqlx::query(
            "ALTER TABLE mint_status_history ADD COLUMN IF NOT EXISTS withdrawals_blocked BOOLEAN NOT NULL DEFAULT FALSE",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_mint_status_history_lookup
             ON mint_status_history (mint_address, effective_slot DESC)",
        )
        .execute(&self.pool)
        .await?;

        // One row per source instruction, so a replay is skipped but two changes
        // in one slot are both kept.
        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_mint_status_history_source
             ON mint_status_history (signature, instruction_index, COALESCE(inner_index, -1))",
        )
        .execute(&self.pool)
        .await?;

        // Broadcast release signatures written at send time; recovery reads
        // them to verify a release landed before demoting (avoids double-payout).
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS pending_release_signatures (
                id BIGSERIAL PRIMARY KEY,
                transaction_id BIGINT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
                signature TEXT NOT NULL,
                last_valid_block_height BIGINT NOT NULL,
                blockhash_slot BIGINT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_prs_transaction_id ON pending_release_signatures(transaction_id)",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_prs_signature ON pending_release_signatures(signature)",
        )
        .execute(&self.pool)
        .await?;

        // Every ReleaseFunds the indexer saw succeed on chain, keyed by the nonce
        // it consumed. A refund reads this to tell a nonce that was never paid out
        // from one that was, which nothing else can answer once the nonce's
        // generation has rotated. The nonce is the primary key because the program
        // lets exactly one release consume it.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS observed_releases (
                withdrawal_nonce BIGINT PRIMARY KEY,
                signature TEXT NOT NULL,
                slot BIGINT NOT NULL,
                amount NUMERIC(20,0),
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Nullable on purpose: rows written before this column fall back to the withdrawal
        // row's own amount, so the upgrade needs no backfill.
        sqlx::query("ALTER TABLE observed_releases ADD COLUMN IF NOT EXISTS amount NUMERIC(20,0)")
            .execute(&self.pool)
            .await?;

        // Widen a legacy BIGINT amount to NUMERIC(20,0) so a release past i64::MAX is
        // recorded in full. Lossless, and a no-op once already NUMERIC.
        sqlx::query(
            r#"
            DO $$ BEGIN
                IF EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_name = 'observed_releases'
                      AND column_name = 'amount'
                      AND data_type = 'bigint'
                ) THEN
                    ALTER TABLE observed_releases ALTER COLUMN amount TYPE NUMERIC(20,0);
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Channel mints a consumed-set walk authenticated. A later walk stops at the newest
        // mint the DB knows, which recovery itself moves, so what an earlier walk found
        // below that point is kept here. Restored with the rows it explains.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS consumed_channel_mints (
                source_event_id TEXT PRIMARY KEY,
                signature TEXT NOT NULL,
                kind TEXT NOT NULL,
                mint TEXT NOT NULL,
                recipient_ata TEXT NOT NULL,
                token_program TEXT NOT NULL,
                amount NUMERIC(20,0) NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Write-ahead log for compensating remint MintTo signatures. Separate
        // from pending_release_signatures because these land on the source
        // (PrivateChannel) chain and are classified against source_rpc_client,
        // never the destination chain the release signatures belong to.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS pending_remint_signatures (
                id BIGSERIAL PRIMARY KEY,
                transaction_id BIGINT NOT NULL REFERENCES transactions(id) ON DELETE CASCADE,
                signature TEXT NOT NULL,
                last_valid_block_height BIGINT NOT NULL,
                blockhash_slot BIGINT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Slot the broadcast blockhash was read at. A transaction cannot land in a
        // block older than its blockhash, so this is an exact lower bound on where
        // the signature could be, independent of the node's blockhash window at
        // verdict time. NULL on rows written before this column existed; those fall
        // back to deriving the bound from the window.
        info!("Running blockhash_slot migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE pending_release_signatures
                ADD COLUMN IF NOT EXISTS blockhash_slot BIGINT;
                ALTER TABLE pending_remint_signatures
                ADD COLUMN IF NOT EXISTS blockhash_slot BIGINT;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;
        info!("blockhash_slot migration complete");

        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_prms_transaction_id ON pending_remint_signatures(transaction_id)",
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_prms_signature ON pending_remint_signatures(signature)",
        )
        .execute(&self.pool)
        .await?;

        // Two senders sign the same remint against different blockhashes, so they
        // produce different signatures and a signature-keyed insert accepts both.
        // Retiring a beaten attempt instead of deleting it keeps it classifiable,
        // which matters because a superseded attempt can still land late.
        info!("Running pending_remint_signatures superseded migration if needed...");
        sqlx::query(
            r#"
            DO $$ BEGIN
                ALTER TABLE pending_remint_signatures
                ADD COLUMN IF NOT EXISTS superseded BOOLEAN NOT NULL DEFAULT FALSE;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Rows written before the column existed all default to live, so retire
        // every attempt but the newest per transaction first. Building the partial
        // unique index against those duplicates would fail and brick startup.
        sqlx::query(
            r#"
            UPDATE pending_remint_signatures p
            SET superseded = TRUE
            WHERE NOT p.superseded
              AND p.id < (
                  SELECT MAX(q.id) FROM pending_remint_signatures q
                  WHERE q.transaction_id = p.transaction_id
              )
            "#,
        )
        .execute(&self.pool)
        .await?;

        // The arbiter: at most one live attempt per transaction. Only a unique
        // index actually serializes two senders; under READ COMMITTED a
        // check-then-insert lets both pass because neither sees the other's
        // uncommitted row.
        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_prms_one_live
             ON pending_remint_signatures(transaction_id) WHERE NOT superseded",
        )
        .execute(&self.pool)
        .await?;
        info!("pending_remint_signatures superseded migration complete");

        // Durable single-row reconciliation halt flag. The CHECK(id) plus the
        // fixed TRUE default pins the table to at most one row, so both operators'
        // fetchers read the same flag. Absent row (fresh deploy) means not halted.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS reconciliation_halt (
                id          BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
                halted      BOOLEAN NOT NULL,
                reason      TEXT NOT NULL,
                halted_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                insolvency  BOOLEAN NOT NULL DEFAULT TRUE
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Every halt written before this column was an insolvency halt, hence the default.
        sqlx::query(
            "ALTER TABLE reconciliation_halt ADD COLUMN IF NOT EXISTS insolvency BOOLEAN NOT NULL DEFAULT TRUE",
        )
        .execute(&self.pool)
        .await?;

        // Grafana's dashboards only count withdrawals by status and over time.
        // The rest of `transactions` — signature, initiator, recipient, mint,
        // amount, memo, withdrawal_nonce — identifies participants, so the
        // datasource reads this and holds no grant on the table behind it. A
        // view runs with its owner's rights, so that grant is not needed.
        sqlx::query(
            r#"
            CREATE OR REPLACE VIEW transaction_monitoring AS
            SELECT status, transaction_type, created_at FROM transactions
            "#,
        )
        .execute(&self.pool)
        .await?;

        // The grant lives here because only the owner of the view can issue it.
        // Skipped when the role is absent, as it is in tests and in single-login
        // dev setups.
        sqlx::query(
            r#"
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'private_channel_grafana') THEN
                    GRANT SELECT ON transaction_monitoring TO private_channel_grafana;
                END IF;
            END $$;
            "#,
        )
        .execute(&self.pool)
        .await?;

        // Set while a resync has deleted rows it has not rebuilt yet; workers refuse to start on it.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS resync_state (
                id           BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
                program_type TEXT NOT NULL,
                started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;
        // Lowest and highest slot any interrupted wipe deleted, so a rerun cannot pick a
        // genesis above the first or rebuild to a tip below the second.
        sqlx::query(
            "ALTER TABLE resync_state ADD COLUMN IF NOT EXISTS earliest_slot BIGINT,
                                      ADD COLUMN IF NOT EXISTS latest_slot BIGINT",
        )
        .execute(&self.pool)
        .await?;

        // Operator rebalances between the escrow's public and confidential balances. The
        // operator's `request_id` is used once, so a rerun of the same request never runs.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS rebalance_requests (
                id BIGSERIAL PRIMARY KEY,
                mint TEXT NOT NULL,
                direction TEXT NOT NULL CHECK (direction IN ('to_public', 'to_confidential')),
                amount NUMERIC(20,0) NOT NULL,
                expected_available NUMERIC(20,0) NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                signature TEXT,
                error TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            "ALTER TABLE rebalance_requests ADD COLUMN IF NOT EXISTS last_valid_block_height BIGINT,
                                           ADD COLUMN IF NOT EXISTS blockhash_slot BIGINT,
                                           ADD COLUMN IF NOT EXISTS request_id TEXT",
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_rebalance_requests_request_id
                 ON rebalance_requests (request_id)",
        )
        .execute(&self.pool)
        .await?;

        // Every apply and AES repair the withdraw sender sends, journaled before broadcast.
        // One still `sent` blocks later confidential writes on its mint until settled.
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS confidential_operator_attempts (
                id BIGSERIAL PRIMARY KEY,
                mint TEXT NOT NULL,
                kind TEXT NOT NULL,
                signature TEXT NOT NULL,
                last_valid_block_height BIGINT NOT NULL,
                blockhash_slot BIGINT NOT NULL,
                prior_available NUMERIC(20,0),
                applied_pending NUMERIC(20,0),
                status TEXT NOT NULL DEFAULT 'sent'
                    CHECK (status IN ('sent', 'landed', 'dead')),
                landed_slot BIGINT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            "#,
        )
        .execute(&self.pool)
        .await?;
        sqlx::query(
            "CREATE INDEX IF NOT EXISTS idx_confidential_operator_attempts_mint_status \
             ON confidential_operator_attempts (mint, status)",
        )
        .execute(&self.pool)
        .await?;

        info!("Database schema initialized");
        Ok(())
    }

    pub async fn drop_tables(&self) -> Result<(), sqlx::Error> {
        info!("Dropping database tables...");
        for statement in DROP_STATEMENTS {
            sqlx::query(statement).execute(&self.pool).await?;
        }
        info!("Database tables dropped successfully");
        Ok(())
    }

    /// Delete `program`'s rows on `conn`, the session holding the live-state lock, so the
    /// delete cannot outlive the lock. Scoped to one program because a resync rebuilds only
    /// that program; the other's rows, nonces, journals and checkpoint must survive it.
    pub async fn wipe_program_on(
        conn: &mut PgConnection,
        program: ProgramType,
    ) -> Result<(), StorageError> {
        let key = program_key(program);
        info!(program = %key, "Deleting this program's rows for the rebuild...");
        let mut tx = conn.begin().await?;

        // The marker commits with the deletes, so an ambiguous COMMIT cannot leave one without the other.
        // It keeps the lowest and highest slot ever deleted, since a rerun no longer sees those rows.
        let claimed = sqlx::query(
            "INSERT INTO resync_state (program_type, earliest_slot, latest_slot)
             VALUES ($1,
                     (SELECT MIN(slot) FROM transactions WHERE transaction_type = $2),
                     (SELECT MAX(slot) FROM transactions WHERE transaction_type = $2))
             ON CONFLICT (id) DO UPDATE
             SET earliest_slot = LEAST(resync_state.earliest_slot, EXCLUDED.earliest_slot),
                 latest_slot = GREATEST(resync_state.latest_slot, EXCLUDED.latest_slot)
             WHERE resync_state.program_type = EXCLUDED.program_type",
        )
        .bind(&key)
        .bind(program.owned_transaction_type())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if claimed != 1 {
            return Err(StorageError::DatabaseError {
                message: format!(
                    "an unfinished resync of another program owns this database; refusing to wipe {key}"
                ),
            });
        }

        // Operators that predate the marker still honour the halt and stop fetching value work.
        // A halt someone else set is evidence, so it is never overwritten.
        // Written as a non-outage kind so an inputs-dark halt cannot replace this reason.
        let halted = sqlx::query(
            "INSERT INTO reconciliation_halt (id, halted, reason, halted_at, insolvency)
             VALUES (TRUE, TRUE, $1, NOW(), TRUE)
             ON CONFLICT (id) DO UPDATE
             SET halted = TRUE, reason = EXCLUDED.reason, halted_at = NOW(), insolvency = TRUE
             WHERE NOT reconciliation_halt.halted
                OR reconciliation_halt.reason = EXCLUDED.reason",
        )
        .bind(resync_halt_reason(program))
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if halted != 1 {
            return Err(StorageError::DatabaseError {
                message: format!("a reconciliation halt is already set; refusing to wipe {key}"),
            });
        }

        // Journals go with their rows through ON DELETE CASCADE.
        sqlx::query("DELETE FROM transactions WHERE transaction_type = $1")
            .bind(program.owned_transaction_type())
            .execute(&mut *tx)
            .await?;
        // `mints` is kept: withdrawals survive an escrow resync, and reconciliation only sees
        // mints listed there. The rebuild upserts rows and replays status changes after genesis.
        if program == ProgramType::Withdraw {
            // Every withdrawal row is gone, so nonces restart at 0. RESTART is transactional,
            // unlike setval, so a wipe that rolls back leaves the sequence where it was.
            sqlx::query("ALTER SEQUENCE withdrawal_nonce_seq RESTART WITH 0")
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("DELETE FROM indexer_state WHERE program_type = $1")
            .bind(&key)
            .execute(&mut *tx)
            .await?;

        tx.commit().await?;
        info!(program = %key, "Program rows deleted");
        Ok(())
    }

    /// The program whose resync deleted rows and has not finished rebuilding them, if any.
    pub async fn get_unfinished_resync_internal(&self) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT program_type FROM resync_state WHERE id = TRUE")
            .fetch_optional(&self.pool)
            .await
    }

    /// Clear the marker and this resync's own halt in one transaction on `conn`, the session
    /// holding the live-state lock. A halt with any other reason was set by someone else and stays.
    pub async fn clear_unfinished_resync_on(
        conn: &mut PgConnection,
        program: ProgramType,
    ) -> Result<(), sqlx::Error> {
        let mut tx = conn.begin().await?;
        sqlx::query("DELETE FROM resync_state")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE reconciliation_halt SET halted = FALSE, halted_at = NOW()
             WHERE id = TRUE AND halted AND reason = $1",
        )
        .bind(resync_halt_reason(program))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn insert_transaction_internal(
        &self,
        transaction: &DbTransaction,
    ) -> Result<i64, sqlx::Error> {
        let existing: Option<(i64,)> = sqlx::query_as(&format!(
            "SELECT {} FROM transactions WHERE {} = $1 AND {} = $2 \
             AND COALESCE({}, -1) = COALESCE($3, -1)",
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
        ))
        .bind(&transaction.signature)
        .bind(transaction.instruction_index)
        .bind(transaction.inner_index)
        .fetch_optional(&self.pool)
        .await?;

        if let Some((id,)) = existing {
            return Ok(id);
        }

        let result: Option<(i64,)> = sqlx::query_as(&format!(
            r#"
            INSERT INTO transactions (
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT {} DO NOTHING
            RETURNING {}
            "#,
            transaction_cols::SIGNATURE,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::STATUS,
            transaction_cols::TRACE_ID,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            TX_CONFLICT_TARGET,
            transaction_cols::ID,
        ))
        .bind(&transaction.signature)
        .bind(transaction.instruction_index)
        .bind(transaction.inner_index)
        .bind(transaction.slot)
        .bind(&transaction.initiator)
        .bind(&transaction.recipient)
        .bind(&transaction.mint)
        .bind(transaction.amount)
        .bind(&transaction.memo)
        .bind(transaction.transaction_type)
        .bind(transaction.status)
        .bind(&transaction.trace_id)
        .bind(transaction.confidential)
        .bind(transaction.confidential_undecrypted)
        .bind(&transaction.confidential_raw)
        .fetch_optional(&self.pool)
        .await?;

        if let Some((id,)) = result {
            return Ok(id);
        }

        // Conflict occurred, fetch existing ID
        let (id,): (i64,) = sqlx::query_as(&format!(
            "SELECT {} FROM transactions WHERE {} = $1 AND {} = $2 \
             AND COALESCE({}, -1) = COALESCE($3, -1)",
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
        ))
        .bind(&transaction.signature)
        .bind(transaction.instruction_index)
        .bind(transaction.inner_index)
        .fetch_one(&self.pool)
        .await?;

        Ok(id)
    }

    pub async fn insert_transactions_batch_internal(
        &self,
        transactions: &[DbTransaction],
    ) -> Result<Vec<i64>, sqlx::Error> {
        if transactions.is_empty() {
            return Ok(Vec::new());
        }

        let mut ids = Vec::with_capacity(transactions.len());

        // Use a transaction for batch insert
        let mut tx = self.pool.begin().await?;

        for transaction in transactions {
            // Check if already exists
            let existing: Option<(i64,)> = sqlx::query_as(&format!(
                "SELECT {} FROM transactions WHERE {} = $1 AND {} = $2 \
                 AND COALESCE({}, -1) = COALESCE($3, -1)",
                transaction_cols::ID,
                transaction_cols::SIGNATURE,
                transaction_cols::INSTRUCTION_INDEX,
                transaction_cols::INNER_INDEX,
            ))
            .bind(&transaction.signature)
            .bind(transaction.instruction_index)
            .bind(transaction.inner_index)
            .fetch_optional(&mut *tx)
            .await?;

            if let Some((id,)) = existing {
                ids.push(id);
                continue;
            }

            // Insert new transaction. counterpart_signature / landed_remint_signature are
            // bound too: on a normal indexing path both are NULL (identical to the column
            // defaults), while a resync reconcile-in-place carries the serviced row's
            // terminal signature so the rebuilt row records it in the same insert.
            let result: Option<(i64,)> = sqlx::query_as(&format!(
                r#"
                INSERT INTO transactions (
                    {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
                ON CONFLICT {} DO NOTHING
                RETURNING {}
                "#,
                transaction_cols::SIGNATURE,
                transaction_cols::INSTRUCTION_INDEX,
                transaction_cols::INNER_INDEX,
                transaction_cols::SLOT,
                transaction_cols::INITIATOR,
                transaction_cols::RECIPIENT,
                transaction_cols::MINT,
                transaction_cols::AMOUNT,
                transaction_cols::MEMO,
                transaction_cols::TRANSACTION_TYPE,
                transaction_cols::STATUS,
                transaction_cols::TRACE_ID,
                transaction_cols::COUNTERPART_SIGNATURE,
                transaction_cols::LANDED_REMINT_SIGNATURE,
                transaction_cols::CONFIDENTIAL,
                transaction_cols::CONFIDENTIAL_UNDECRYPTED,
                transaction_cols::CONFIDENTIAL_RAW,
                TX_CONFLICT_TARGET,
                transaction_cols::ID,
            ))
            .bind(&transaction.signature)
            .bind(transaction.instruction_index)
            .bind(transaction.inner_index)
            .bind(transaction.slot)
            .bind(&transaction.initiator)
            .bind(&transaction.recipient)
            .bind(&transaction.mint)
            .bind(transaction.amount)
            .bind(&transaction.memo)
            .bind(transaction.transaction_type)
            .bind(transaction.status)
            .bind(&transaction.trace_id)
            .bind(&transaction.counterpart_signature)
            .bind(&transaction.landed_remint_signature)
            .bind(transaction.confidential)
            .bind(transaction.confidential_undecrypted)
            .bind(&transaction.confidential_raw)
            .fetch_optional(&mut *tx)
            .await?;

            if let Some((id,)) = result {
                ids.push(id);
            } else {
                // Conflict occurred, fetch existing ID
                let (id,): (i64,) = sqlx::query_as(&format!(
                    "SELECT {} FROM transactions WHERE {} = $1 AND {} = $2 \
                     AND COALESCE({}, -1) = COALESCE($3, -1)",
                    transaction_cols::ID,
                    transaction_cols::SIGNATURE,
                    transaction_cols::INSTRUCTION_INDEX,
                    transaction_cols::INNER_INDEX,
                ))
                .bind(&transaction.signature)
                .bind(transaction.instruction_index)
                .bind(transaction.inner_index)
                .fetch_one(&mut *tx)
                .await?;
                ids.push(id);
            }
        }

        tx.commit().await?;
        Ok(ids)
    }

    pub async fn get_pending_withdrawals_internal(
        &self,
        transaction_type: TransactionType,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = $1 AND {} = $2
            ORDER BY {} ASC
            LIMIT $3
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::STATUS,
            transaction_cols::TRANSACTION_TYPE,
            // Ordering
            transaction_cols::ID,
        ))
        .bind(TransactionStatus::Pending)
        .bind(transaction_type)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    /// Counts PendingRemint withdrawals with `id > after_id`, the backlog not yet loaded.
    pub async fn count_pending_remint_transactions_internal(
        &self,
        after_id: i64,
    ) -> Result<i64, sqlx::Error> {
        let (count,): (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM transactions WHERE {} = $1 AND {} = $2 AND {} > $3",
            transaction_cols::STATUS,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::ID,
        ))
        .bind(TransactionStatus::PendingRemint)
        .bind(TransactionType::Withdrawal)
        .bind(after_id)
        .fetch_one(&self.pool)
        .await?;

        Ok(count)
    }

    /// Returns one page of PendingRemint withdrawals with `id > after_id`, oldest id first.
    /// The sender loads its remint queue page by page, so memory stays bounded.
    pub async fn get_pending_remint_transactions_internal(
        &self,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = $1 AND {} = $2 AND {} > $3
            ORDER BY {} ASC
            LIMIT $4
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::STATUS,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::ID,
            // Ordering (FIFO)
            transaction_cols::ID,
        ))
        .bind(TransactionStatus::PendingRemint)
        .bind(TransactionType::Withdrawal)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    /// Fetch the withdrawal row owning `nonce`, whatever its status.
    pub async fn get_withdrawal_by_nonce_internal(
        &self,
        nonce: i64,
    ) -> Result<Option<DbTransaction>, sqlx::Error> {
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = $1 AND {} = $2
            ORDER BY {} DESC
            LIMIT 1
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::TRANSACTION_TYPE,
            // Newest first, so a re-armed row wins over an abandoned predecessor.
            transaction_cols::ID,
        ))
        .bind(nonce)
        .bind(TransactionType::Withdrawal)
        .fetch_optional(&self.pool)
        .await
    }

    /// Try to acquire the advisory lock for `key`. The lock lives on the pinned
    /// connection; holding it keeps the connection out of the pool so Postgres
    /// keeps the lock held. Returns `None` if another holder exists.
    ///
    /// On success the handle is also installed as this process's sender fence,
    /// so every sender-owned write from here on executes in the locked session.
    pub(crate) async fn try_acquire_sender_lock(
        &self,
        key: i64,
        program_type: &'static str,
        operator_token: tokio_util::sync::CancellationToken,
    ) -> Result<Option<Arc<LockConnection>>, sqlx::Error> {
        let mut conn = self.pool.acquire().await?;
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(key)
            .fetch_one(&mut *conn)
            .await?;
        if !acquired {
            return Ok(None);
        }

        let lock = Arc::new(LockConnection::new(conn, key, program_type, operator_token));
        lock.apply_lock_timeout().await;
        *self
            .sender_fence
            .lock()
            .expect("sender fence mutex poisoned") = Some(lock.clone());
        Ok(Some(lock))
    }

    /// Try to take the live-state lock in `mode`. `None` means a conflicting
    /// holder exists, and the connection goes straight back to the pool.
    ///
    /// The session is detached from the pool on success. It has to outlive every
    /// database write the caller makes, and shutdown closes the pool while waiting
    /// for checked-out connections, so a pooled one would stall every shutdown
    /// until that wait timed out.
    ///
    /// Detaching frees the pool's permit rather than shrinking it, so the pool can
    /// still open `max_connections`. That means a worker holds one server-side
    /// session more than its pool size, which the server's own `max_connections`
    /// has to have room for.
    pub(crate) async fn try_acquire_live_lock(
        &self,
        mode: LiveLockMode,
    ) -> Result<Option<PgConnection>, sqlx::Error> {
        let mut conn = self.pool.acquire().await?;
        // Before the lock, so a session that takes it is already reapable. Doing it
        // after would leave a window where a dying process holds the lock for hours,
        // which is the failure these settings exist to prevent. A refused acquire
        // returns the connection to the pool still carrying them, which is harmless.
        apply_lock_session_keepalives(&mut conn).await;
        apply_lock_session_lock_timeout(&mut conn).await;
        let acquired: bool = sqlx::query_scalar(mode.acquire_sql())
            .bind(LIVE_STATE_LOCK_KEY)
            .fetch_one(&mut *conn)
            .await?;
        if !acquired {
            return Ok(None);
        }
        Ok(Some(conn.detach()))
    }

    /// Get all transactions of a given type regardless of status
    pub async fn get_all_transactions_internal(
        &self,
        transaction_type: TransactionType,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = $1
            ORDER BY {} DESC
            LIMIT $2
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::STATUS,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filter
            transaction_cols::TRANSACTION_TYPE,
            // Ordering
            transaction_cols::CREATED_AT,
        ))
        .bind(transaction_type)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_committed_checkpoint_internal(
        &self,
        program_type: &str,
    ) -> Result<Option<u64>, sqlx::Error> {
        // A row can exist with no slot yet, so an unset column reads as absence too.
        let result: Option<(Option<i64>,)> =
            sqlx::query_as("SELECT last_committed_slot FROM indexer_state WHERE program_type = $1")
                .bind(program_type)
                .fetch_optional(&self.pool)
                .await?;

        result
            .and_then(|(slot,)| slot)
            .map(|slot| indexer_state_slot("last_committed_slot", program_type, slot))
            .transpose()
    }

    pub async fn update_committed_checkpoint_internal(
        &self,
        program_type: &str,
        slot: u64,
        fence: Option<&ChannelFence>,
    ) -> Result<(), sqlx::Error> {
        // Monotonic guard: GREATEST() prevents a lower slot (e.g. backfill
        // replay after a flushed Yellowstone update) from regressing the cursor.
        // The fence moves only forward too, both columns together.
        sqlx::query(
            r#"
            INSERT INTO indexer_state (program_type, last_committed_slot, fence_slot, fence_blockhash, updated_at)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (program_type)
            DO UPDATE SET
                last_committed_slot = GREATEST(indexer_state.last_committed_slot, EXCLUDED.last_committed_slot),
                fence_slot = CASE
                    WHEN EXCLUDED.fence_slot > COALESCE(indexer_state.fence_slot, -1)
                    THEN EXCLUDED.fence_slot ELSE indexer_state.fence_slot END,
                fence_blockhash = CASE
                    WHEN EXCLUDED.fence_slot > COALESCE(indexer_state.fence_slot, -1)
                    THEN EXCLUDED.fence_blockhash ELSE indexer_state.fence_blockhash END,
                updated_at = NOW()
            "#,
        )
        .bind(program_type)
        .bind(slot as i64)
        .bind(fence.map(|f| f.slot as i64))
        .bind(fence.map(|f| f.blockhash.clone()))
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_channel_fence_internal(&self) -> Result<Option<FenceRecord>, sqlx::Error> {
        let program_type = program_key(ProgramType::Withdraw);
        let row: Option<(Option<i64>, Option<String>, Option<i64>)> = sqlx::query_as(
            "SELECT fence_slot, fence_blockhash, last_committed_slot FROM indexer_state \
             WHERE program_type = $1",
        )
        .bind(&program_type)
        .fetch_optional(&self.pool)
        .await?;
        let Some((Some(slot), Some(blockhash), checkpoint)) = row else {
            return Ok(None);
        };
        let slot = indexer_state_slot("fence_slot", &program_type, slot)?;
        // Checked before the two are compared, or a valid fence would hide a negative one.
        let checkpoint = checkpoint
            .map(|checkpoint| indexer_state_slot("last_committed_slot", &program_type, checkpoint))
            .transpose()?;
        Ok(Some(FenceRecord {
            fence: ChannelFence { slot, blockhash },
            checkpoint: checkpoint.map_or(slot, |checkpoint| checkpoint.max(slot)),
        }))
    }

    pub async fn get_newest_known_mint_signatures_internal(
        &self,
        mint: &str,
        kind: TransactionType,
    ) -> Result<Vec<String>, sqlx::Error> {
        let query = match kind {
            TransactionType::Deposit => {
                r#"
                SELECT counterpart_signature FROM transactions
                 WHERE mint = $1 AND transaction_type = 'deposit' AND status = 'completed'
                   AND counterpart_signature IS NOT NULL
                 ORDER BY processed_at DESC NULLS LAST, id DESC LIMIT 1
                "#
            }
            TransactionType::Withdrawal => {
                r#"
                SELECT landed_remint_signature FROM transactions
                 WHERE mint = $1 AND transaction_type = 'withdrawal' AND status = 'failed_reminted'
                   AND landed_remint_signature IS NOT NULL
                 ORDER BY processed_at DESC NULLS LAST, id DESC LIMIT 1
                "#
            }
        };
        sqlx::query_scalar(query)
            .bind(mint)
            .fetch_all(&self.pool)
            .await
    }

    pub async fn insert_consumed_mints_internal(
        &self,
        mints: &[DbConsumedMint],
    ) -> Result<(), sqlx::Error> {
        for mint in mints {
            sqlx::query(
                r#"
                INSERT INTO consumed_channel_mints
                    (source_event_id, signature, kind, mint, recipient_ata, token_program, amount)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (source_event_id) DO NOTHING
                "#,
            )
            .bind(&mint.source_event_id)
            .bind(&mint.signature)
            .bind(&mint.kind)
            .bind(&mint.mint)
            .bind(&mint.recipient_ata)
            .bind(&mint.token_program)
            .bind(mint.amount)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    pub async fn get_consumed_mints_internal(&self) -> Result<Vec<DbConsumedMint>, sqlx::Error> {
        sqlx::query_as::<_, DbConsumedMint>(
            "SELECT source_event_id, signature, kind, mint, recipient_ata, token_program, amount \
             FROM consumed_channel_mints",
        )
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_max_withdrawal_nonce_internal(&self) -> Result<Option<u64>, sqlx::Error> {
        let max: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(withdrawal_nonce) FROM transactions WHERE transaction_type = 'withdrawal'",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(max.map(|nonce| nonce as u64))
    }

    pub async fn try_mark_reminted_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
        remint_signature: String,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'failed_reminted',
                landed_remint_signature = $3,
                processed_at = NOW()
            WHERE id = $1
              AND status IN ('processing', 'pending_remint')
              AND updated_at = $2
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .bind(remint_signature)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn get_and_lock_pending_transactions_internal(
        &self,
        transaction_type: TransactionType,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        // Claim a deposit only once the escrow checkpoint covers its slot, so the mint gate
        // never reads history a gap repair still owes. No checkpoint reads NULL and claims none.
        let checkpoint_filter = match transaction_type {
            TransactionType::Deposit => format!(
                "AND {} <= (SELECT last_committed_slot FROM indexer_state WHERE program_type = $4)",
                transaction_cols::SLOT
            ),
            TransactionType::Withdrawal => String::new(),
        };

        // Use a transaction to ensure atomicity
        let mut tx = self.pool.begin().await?;

        // Lock rows with FOR UPDATE SKIP LOCKED
        let sql = format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = $1 AND {} = $2 {checkpoint_filter}
              AND ({} IS NULL OR {} <= NOW())
              AND NOT {}
            ORDER BY {} ASC
            LIMIT $3
            FOR UPDATE SKIP LOCKED
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::STATUS,
            transaction_cols::TRANSACTION_TYPE,
            // A waiting row stays out of the fetch so the rows behind it keep flowing.
            transaction_cols::NOT_BEFORE,
            transaction_cols::NOT_BEFORE,
            // An undecrypted deposit has no known amount, so it is never minted.
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            // Ordering (FIFO)
            transaction_cols::CREATED_AT,
        );
        let mut query = sqlx::query_as::<_, DbTransaction>(&sql)
            .bind(TransactionStatus::Pending)
            .bind(transaction_type)
            .bind(limit);
        if transaction_type == TransactionType::Deposit {
            query = query.bind(program_key(ProgramType::Escrow));
        }
        let mut transactions = query.fetch_all(&mut *tx).await?;

        // Update status to Processing, returning the trigger-bumped `updated_at`
        // so the fetched row carries its true post-lock token; the sender CASes
        // on that at broadcast, not on the stale Pending value.
        if !transactions.is_empty() {
            let ids: Vec<i64> = transactions.iter().map(|txn| txn.id).collect();
            let bumped: Vec<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(&format!(
                "UPDATE transactions SET {} = $1 WHERE {} = ANY($2) RETURNING {}",
                transaction_cols::STATUS,
                transaction_cols::ID,
                transaction_cols::UPDATED_AT,
            ))
            .bind(TransactionStatus::Processing)
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await?;

            // NOW() is constant across this transaction, so every locked row got
            // the same post-lock timestamp; apply that one value to all of them.
            if let Some(&post_lock_updated_at) = bumped.first() {
                for txn in transactions.iter_mut() {
                    txn.status = TransactionStatus::Processing;
                    txn.updated_at = post_lock_updated_at;
                }
            }
        }

        // Commit to release locks with Processing status
        tx.commit().await?;

        Ok(transactions)
    }

    /// Returns true if the row was updated; false if already terminal.
    pub async fn update_transaction_status_internal(
        &self,
        transaction_id: i64,
        status: TransactionStatus,
        counterpart_signature: Option<String>,
        processed_at: chrono::DateTime<chrono::Utc>,
        release_signatures: Option<Vec<String>>,
    ) -> Result<bool, sqlx::Error> {
        // Only write non-terminal source states — blocks late writes after recovery.
        // release_signatures is COALESCE-guarded so a None never wipes provenance.
        // failed_reminted is refused: only record_remint_result may set it, since
        // only it stores the landed signature with it.
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET
                status = $2,
                counterpart_signature = $3,
                processed_at = $4,
                release_signatures = COALESCE($5, release_signatures)
            WHERE id = $1
              AND status IN ('processing', 'pending_remint')
              AND $2 <> 'failed_reminted'
            "#,
        )
        .bind(transaction_id)
        .bind(status)
        .bind(counterpart_signature)
        .bind(processed_at)
        .bind(release_signatures)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// Stale `Processing` rows of one type older than the threshold, oldest-first.
    pub async fn get_stale_processing_transactions_internal(
        &self,
        threshold: Duration,
        limit: i64,
        transaction_type: TransactionType,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        let threshold_secs = threshold.as_secs() as f64;
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = 'processing'
              AND {} < NOW() - make_interval(secs => $1)
              AND {} = $3
            ORDER BY {} ASC
            LIMIT $2
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::STATUS,
            transaction_cols::UPDATED_AT,
            transaction_cols::TRANSACTION_TYPE,
            // Ordering (FIFO over stale)
            transaction_cols::UPDATED_AT,
        ))
        .bind(threshold_secs)
        .bind(limit)
        .bind(transaction_type)
        .fetch_all(&self.pool)
        .await
    }

    /// CAS `Processing` → `Pending` keyed on `updated_at`; no-op if stale.
    pub async fn try_requeue_processing_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'pending',
                recovery_requeue_attempts = recovery_requeue_attempts + 1
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// CAS `Processing` to `Pending`, spending no requeue attempt, for a halt-refused row with no
    /// journaled signature. A row with an earlier attempt still goes to recovery, since only an
    /// on-chain check can rule it out, and that path can spend an attempt.
    pub async fn requeue_halted_claim_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'pending'
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
              AND EXISTS (
                  SELECT 1 FROM reconciliation_halt WHERE id = TRUE AND halted = TRUE
              )
              AND NOT EXISTS (
                  SELECT 1 FROM pending_release_signatures WHERE transaction_id = $1
              )
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// `requeue_halted_claim_internal` without the halt predicate, for a claim the operator
    /// refused in process before it was made. Same lease CAS and same journal guard.
    pub async fn requeue_unclaimed_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'pending'
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
              AND NOT EXISTS (
                  SELECT 1 FROM pending_release_signatures WHERE transaction_id = $1
              )
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Status-only CAS `Processing` to `Pending` for pre-broadcast build/sign
    /// failures. Bumps `recovery_requeue_attempts` so the recovery quarantine cap
    /// survives restarts.
    ///
    /// Gated on `updated_at`, so a stale caller matches nothing. Even at the cap
    /// the write bumps the row, which would fail the claim of an incarnation
    /// someone else owns, and the bumped value it returns is only a lease
    /// because the write proved the caller still owned the row.
    pub async fn try_requeue_prebroadcast_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
        max_attempts: i32,
    ) -> Result<RequeueOutcome, sqlx::Error> {
        // One atomic write enforces the cap: the CASE requeues (and increments) only
        // while under max_attempts, otherwise leaves the row Processing. RETURNING the
        // post-update count plus whether the row is now Pending distinguishes the
        // three outcomes without a separate counter read that could fail. The
        // trigger bumps `updated_at` even at the cap, so it is returned as the lease.
        let row: Option<(i32, bool, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
            r#"
            UPDATE transactions
            SET status = CASE WHEN recovery_requeue_attempts < $2
                              THEN 'pending'::transaction_status ELSE status END,
                recovery_requeue_attempts = CASE WHEN recovery_requeue_attempts < $2
                              THEN recovery_requeue_attempts + 1
                              ELSE recovery_requeue_attempts END
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $3
            RETURNING recovery_requeue_attempts, (status = 'pending') AS requeued, updated_at
            "#,
        )
        .bind(transaction_id)
        .bind(max_attempts)
        .bind(expected_updated_at)
        .fetch_optional(&self.pool)
        .await?;

        Ok(match row {
            None => RequeueOutcome::NotProcessing,
            Some((attempts, true, _)) => RequeueOutcome::Requeued { attempts },
            Some((_, false, lease)) => RequeueOutcome::AtCap { lease },
        })
    }

    /// CAS `Processing`/`Parked` → `Parked`. Accepts an already-parked row so the
    /// drain's per-tick re-park bumps `updated_at` (the heartbeat).
    pub async fn try_park_processing_internal(
        &self,
        transaction_id: i64,
    ) -> Result<bool, sqlx::Error> {
        let result = self
            .run_sender_owned(|conn| {
                Box::pin(async move {
                    sqlx::query(
                        r#"
                        UPDATE transactions
                        SET status = 'parked'
                        WHERE id = $1
                          AND status IN ('processing', 'parked')
                        "#,
                    )
                    .bind(transaction_id)
                    .execute(conn)
                    .await
                })
            })
            .await?;

        Ok(result.rows_affected() == 1)
    }

    /// CAS `Parked` to `Processing`. Strict on purpose: if recovery requeued the
    /// row and a new processor already took it back to `processing`, this returns
    /// `Ok(None)` so the drain drops its stale builder instead of double-sending.
    ///
    /// The winner gets the post-update `updated_at` back. Park and unpark each bump
    /// the row, so the token the parked builder arrived with is already dead; this
    /// is the incarnation the sender's release claim must present.
    pub async fn try_unpark_to_processing_internal(
        &self,
        transaction_id: i64,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, sqlx::Error> {
        self.run_sender_owned(|conn| {
            Box::pin(async move {
                sqlx::query_scalar::<_, chrono::DateTime<chrono::Utc>>(
                    r#"
                        UPDATE transactions
                        SET status = 'processing'
                        WHERE id = $1
                          AND status = 'parked'
                        RETURNING updated_at
                        "#,
                )
                .bind(transaction_id)
                .fetch_optional(conn)
                .await
            })
        })
        .await
    }

    /// Stale `Parked` rows of one type older than the threshold, oldest-first.
    pub async fn get_stale_parked_transactions_internal(
        &self,
        threshold: Duration,
        limit: i64,
        transaction_type: TransactionType,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        let threshold_secs = threshold.as_secs() as f64;
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = 'parked'
              AND {} < NOW() - make_interval(secs => $1)
              AND {} = $3
            ORDER BY {} ASC
            LIMIT $2
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::STATUS,
            transaction_cols::UPDATED_AT,
            transaction_cols::TRANSACTION_TYPE,
            // Ordering (FIFO over stale)
            transaction_cols::UPDATED_AT,
        ))
        .bind(threshold_secs)
        .bind(limit)
        .bind(transaction_type)
        .fetch_all(&self.pool)
        .await
    }

    /// CAS `Parked` → `Pending` keyed on `updated_at`; no-op if stale.
    pub async fn try_requeue_parked_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'pending'
            WHERE id = $1
              AND status = 'parked'
              AND updated_at = $2
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// CAS `Processing` → `Completed` keyed on `updated_at`; sig may be `None`.
    /// `release_signatures` is COALESCE-guarded so `None` never clobbers a value.
    pub async fn try_complete_processing_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
        counterpart_signature: Option<String>,
        release_signatures: Option<Vec<String>>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'completed',
                counterpart_signature = COALESCE($3, counterpart_signature),
                release_signatures = COALESCE($4, release_signatures),
                processed_at = NOW()
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .bind(counterpart_signature)
        .bind(release_signatures)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// CAS `Processing` → `Failed` on `updated_at`; `Ok(false)` if stale.
    pub async fn try_fail_processing_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'failed',
                processed_at = NOW()
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// CAS `Processing` → `ManualReview`; reason rides on the webhook, not DB.
    ///
    /// The optional signature arrays are persisted by the same statement rather
    /// than a preceding one. Splitting them is not merely slower, it cannot
    /// work: the `updated_at` trigger fires on the first write, after which this
    /// statement's `updated_at` compare can never match and the row would be
    /// stranded in `processing` forever. `COALESCE` keeps a `None` call inert,
    /// so callers with no evidence to record leave both columns as they were. The park label
    /// is this park's own, so `None` clears an older one.
    pub async fn try_quarantine_processing_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
        remint_signatures: Option<Vec<String>>,
        remint_last_valid_block_heights: Option<Vec<i64>>,
        park_label: Option<&str>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'manual_review',
                remint_signatures = COALESCE($3, remint_signatures),
                remint_last_valid_block_heights = COALESCE($4, remint_last_valid_block_heights),
                confidential_park_label = $5,
                processed_at = NOW()
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .bind(remint_signatures)
        .bind(remint_last_valid_block_heights)
        .bind(park_label)
        .execute(&self.pool)
        .await?;

        Ok(result.rows_affected() == 1)
    }

    /// Withdrawals stalled in `status` that still carry stored release
    /// signatures, keyed forward from `after_id`.
    ///
    /// The evidence predicates are in SQL so a row that can never be classified
    /// (structurally corrupt, or quarantined before anything was broadcast) is
    /// never fetched and never costs an RPC round trip. A NULL nonce is excluded
    /// for the same reason: no nonce means no release was ever built, so the row
    /// cannot account for a bit the on-chain bitmap is holding. The two arrays
    /// are index-paired, and they arrived in separate migrations, so a row can
    /// legitimately carry signatures with no heights; that is unclassifiable too.
    ///
    /// A row whose refund was already claimed or landed is excluded as well:
    /// completing it on release evidence alone would pay the nonce twice and
    /// then let the GC drop the claim. The bitmap check adjudicates those.
    ///
    /// Paging is keyed on `id` rather than offset by `updated_at`. A row that
    /// does not classify is left untouched by design, so its `updated_at` never
    /// moves; ordering on it would return the same blocked rows on every sweep
    /// and starve everything behind them. `id` gives the caller a cursor that
    /// always advances.
    pub async fn get_stalled_withdrawals_with_signatures_internal(
        &self,
        status: TransactionStatus,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, sqlx::Error> {
        sqlx::query_as::<_, DbTransaction>(&format!(
            r#"
            SELECT
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}
            FROM transactions
            WHERE {} = 'withdrawal'
              AND {} = $1
              AND {} IS NOT NULL
              AND {} IS NOT NULL
              AND array_length({}, 1) > 0
              AND {} IS NOT NULL
              AND {} IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM pending_remint_signatures p
                  WHERE p.transaction_id = transactions.{}
              )
              AND {} > $2
            ORDER BY {} ASC
            LIMIT $3
            "#,
            transaction_cols::ID,
            transaction_cols::SIGNATURE,
            transaction_cols::TRACE_ID,
            transaction_cols::SLOT,
            transaction_cols::INITIATOR,
            transaction_cols::RECIPIENT,
            transaction_cols::MINT,
            transaction_cols::AMOUNT,
            transaction_cols::MEMO,
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::STATUS,
            transaction_cols::CREATED_AT,
            transaction_cols::UPDATED_AT,
            transaction_cols::PROCESSED_AT,
            transaction_cols::COUNTERPART_SIGNATURE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            transaction_cols::PENDING_REMINT_DEADLINE_AT,
            transaction_cols::FINALITY_CHECK_ATTEMPTS,
            transaction_cols::RECOVERY_REQUEUE_ATTEMPTS,
            transaction_cols::INSTRUCTION_INDEX,
            transaction_cols::INNER_INDEX,
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::RELEASE_REFUSED_ON_CHAIN,
            transaction_cols::CONFIDENTIAL,
            transaction_cols::NOT_BEFORE,
            transaction_cols::WAIT_STARTED_AT,
            transaction_cols::CONFIDENTIAL_UNDECRYPTED,
            transaction_cols::CONFIDENTIAL_RAW,
            // Filters
            transaction_cols::TRANSACTION_TYPE,
            transaction_cols::STATUS,
            transaction_cols::WITHDRAWAL_NONCE,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_SIGNATURES,
            transaction_cols::REMINT_LAST_VALID_BLOCK_HEIGHTS,
            // Refund interlock
            transaction_cols::LANDED_REMINT_SIGNATURE,
            transaction_cols::ID,
            // Keyset cursor
            transaction_cols::ID,
            // Ordering must match the cursor so paging cannot repeat or skip
            transaction_cols::ID,
        ))
        .bind(status)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    /// CAS a stalled withdrawal to `Completed` once its release is proven landed.
    ///
    /// `from_status` is bound by the caller, but the statement additionally pins
    /// the allowed source statuses inline. That redundancy is deliberate: the
    /// guard is what stops this from resurrecting a terminal row or stealing a
    /// `processing` row from a live sender, and it belongs in the SQL rather
    /// than resting on every present and future caller binding the right value.
    ///
    /// A `pending_remint` row belongs to the sender, which may be reminting it, so
    /// completing one runs on the sender lock session and fails once the lock is
    /// gone. `manual_review` has no owner and stays on the pool.
    pub async fn try_complete_stalled_withdrawal_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
        from_status: TransactionStatus,
        counterpart_signature: Option<String>,
    ) -> Result<bool, sqlx::Error> {
        if from_status == TransactionStatus::PendingRemint {
            return self
                .run_sender_owned(move |conn| {
                    Box::pin(complete_stalled_withdrawal(
                        conn,
                        transaction_id,
                        expected_updated_at,
                        from_status,
                        counterpart_signature,
                    ))
                })
                .await;
        }

        // The caller awaits this to its outcome rather than timing it out, since a
        // dropped future leaves the statement running. So bound it in Postgres:
        // a row lock someone else holds fails it instead of wedging the sweep.
        // Transaction-local, so the pooled connection keeps its defaults.
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(UNFENCED_COMPLETION_LOCK_TIMEOUT_MS)
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(UNFENCED_COMPLETION_STATEMENT_TIMEOUT_MS)
            .execute(&mut *tx)
            .await?;
        let completed = complete_stalled_withdrawal(
            &mut tx,
            transaction_id,
            expected_updated_at,
            from_status,
            counterpart_signature,
        )
        .await?;
        tx.commit().await?;
        Ok(completed)
    }

    /// Transitions a withdrawal to PendingRemint status, storing the withdrawal
    /// signatures needed for the finality check on restart and whether the
    /// program itself refused the release. The refusal rides in this same UPDATE
    /// so a crash can never leave a queued refund without the proof that lets it
    /// be paid out once the bitmap has rotated past the nonce.
    ///
    /// Idempotent for an identical payload: a row already PendingRemint with the
    /// same signatures is re-written, so a retry after a lost acknowledgement
    /// succeeds. A different payload still fails, and no other status matches.
    pub async fn set_pending_remint_internal(
        &self,
        transaction_id: i64,
        remint_signatures: Vec<String>,
        remint_last_valid_block_heights: Vec<i64>,
        deadline_at: chrono::DateTime<chrono::Utc>,
        release_refused_on_chain: bool,
    ) -> Result<(), sqlx::Error> {
        let result = self
            .run_sender_owned(move |conn| {
                Box::pin(async move {
                    sqlx::query(
                        r#"
                        UPDATE transactions
                        SET
                            status = $2,
                            remint_signatures = $3,
                            remint_last_valid_block_heights = $4,
                            pending_remint_deadline_at = $5,
                            release_refused_on_chain = $6,
                            updated_at = NOW()
                        WHERE id = $1
                            AND (status = 'processing'
                                 OR (status = 'pending_remint' AND remint_signatures = $3))
                        "#,
                    )
                    .bind(transaction_id)
                    .bind(TransactionStatus::PendingRemint)
                    .bind(remint_signatures)
                    .bind(remint_last_valid_block_heights)
                    .bind(deadline_at)
                    .bind(release_refused_on_chain)
                    .execute(conn)
                    .await
                })
            })
            .await?;

        if result.rows_affected() == 0 {
            return Err(sqlx::Error::RowNotFound);
        }

        Ok(())
    }

    /// Persists an incremented defer counter and the extended deadline for an
    /// already-PendingRemint row. The status guard prevents resurrecting a
    /// terminal row (Completed / FailedReminted / ManualReview).
    pub async fn bump_pending_remint_finality_attempt_internal(
        &self,
        transaction_id: i64,
        attempts: i32,
        new_deadline: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), sqlx::Error> {
        let result = self
            .run_sender_owned(|conn| {
                Box::pin(async move {
                    sqlx::query(
                        r#"
                        UPDATE transactions
                        SET
                            finality_check_attempts = $2,
                            pending_remint_deadline_at = $3,
                            updated_at = NOW()
                        WHERE id = $1
                            AND status = 'pending_remint'
                        "#,
                    )
                    .bind(transaction_id)
                    .bind(attempts)
                    .bind(new_deadline)
                    .execute(conn)
                    .await
                })
            })
            .await?;

        if result.rows_affected() == 0 {
            return Err(sqlx::Error::RowNotFound);
        }

        Ok(())
    }

    /// Current status of one row, or `None` if it does not exist.
    pub async fn get_transaction_status_internal(
        &self,
        transaction_id: i64,
    ) -> Result<Option<TransactionStatus>, sqlx::Error> {
        sqlx::query_scalar::<_, TransactionStatus>("SELECT status FROM transactions WHERE id = $1")
            .bind(transaction_id)
            .fetch_optional(&self.pool)
            .await
    }

    /// Durably record a confirmed remint: flip status to FailedReminted and
    /// store the signature in one UPDATE. The `pending_remint` guard makes it a
    /// no-op on an already-terminal row, so a replayed call can never resurrect
    /// or double-record.
    pub async fn record_remint_result_internal(
        &self,
        transaction_id: i64,
        remint_signature: String,
    ) -> Result<(), sqlx::Error> {
        // Shares the closure so the read runs on the same session as the UPDATE it explains.
        let (applied, current) = self
            .run_sender_owned(move |conn| {
                Box::pin(async move {
                    let result = sqlx::query(
                        r#"
                        UPDATE transactions
                        SET
                            status = $2,
                            landed_remint_signature = $3,
                            processed_at = NOW(),
                            updated_at = NOW()
                        WHERE id = $1
                            AND status = 'pending_remint'
                        "#,
                    )
                    .bind(transaction_id)
                    .bind(TransactionStatus::FailedReminted)
                    .bind(remint_signature)
                    .execute(&mut *conn)
                    .await?;

                    if result.rows_affected() != 0 {
                        return Ok((true, None));
                    }
                    let current: Option<String> =
                        sqlx::query_scalar("SELECT status::text FROM transactions WHERE id = $1")
                            .bind(transaction_id)
                            .fetch_optional(conn)
                            .await?;
                    Ok((false, current))
                })
            })
            .await?;

        if !applied {
            // The guarded UPDATE matched nothing. Distinguish the two cases for
            // on-call: a missing row is a bug (the id came from a live
            // PendingRemint row), a non-pending_remint status is expected on an
            // idempotent replay. Both still signal RowNotFound so the caller
            // reads the row back to see who owns it.
            match current.as_deref() {
                None => warn!("record_remint_result: transaction {transaction_id} not found"),
                Some(status) => info!(
                    "record_remint_result: transaction {transaction_id} not pending_remint \
                     (status {status:?}); skipping"
                ),
            }
            return Err(sqlx::Error::RowNotFound);
        }

        Ok(())
    }

    /// Persist a broadcast release signature so recovery can verify finality
    /// before demoting. Idempotent on `signature`.
    pub async fn insert_release_signature_internal(
        &self,
        transaction_id: i64,
        signature: String,
        last_valid_block_height: i64,
        blockhash_slot: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            INSERT INTO pending_release_signatures
                (transaction_id, signature, last_valid_block_height, blockhash_slot)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (signature) DO NOTHING
            "#,
        )
        .bind(transaction_id)
        .bind(signature)
        .bind(last_valid_block_height)
        .bind(blockhash_slot)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Atomically claim a `Processing` row and persist its broadcast signature in
    /// one transaction. The CAS on `updated_at` bumps the row so a racing recovery
    /// demote (also a CAS on that column) loses; sharing one transaction leaves no
    /// bumped-but-unsigned window. `Ok(Some(lease))` returns the committed
    /// post-claim `updated_at`, valid as the next CAS token; `Ok(None)` means the
    /// row was demoted or re-locked, or a reconciliation halt is active, so the
    /// caller must not broadcast.
    ///
    /// Nothing here is type-specific: the deposit mint and the withdrawal release
    /// both need exactly this ownership proof before they move funds.
    pub async fn claim_and_persist_signature_internal(
        &self,
        transaction_id: i64,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
        signature: String,
        last_valid_block_height: i64,
        blockhash_slot: Option<i64>,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, sqlx::Error> {
        let mut tx = self.pool.begin().await?;

        // RETURNING yields the post-trigger committed value, so the lease handed
        // back is exactly the token a subsequent CAS must present.
        let claimed = sqlx::query_scalar::<_, chrono::DateTime<chrono::Utc>>(
            r#"
            UPDATE transactions
            SET updated_at = NOW()
            WHERE id = $1
              AND status = 'processing'
              AND updated_at = $2
              -- Last gate before any value moves. A claim whose statement read no halt counts as before it, so only its one send can follow.
              AND NOT EXISTS (
                  SELECT 1 FROM reconciliation_halt WHERE id = TRUE AND halted = TRUE
              )
              -- A landed remint already refunded the row; releasing it would pay twice.
              AND landed_remint_signature IS NULL
            RETURNING updated_at
            "#,
        )
        .bind(transaction_id)
        .bind(expected_updated_at)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(lease) = claimed else {
            tx.rollback().await?;
            return Ok(None);
        };

        sqlx::query(
            r#"
            INSERT INTO pending_release_signatures
                (transaction_id, signature, last_valid_block_height, blockhash_slot)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (signature) DO NOTHING
            "#,
        )
        .bind(transaction_id)
        .bind(signature)
        .bind(last_valid_block_height)
        .bind(blockhash_slot)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(Some(lease))
    }

    /// Return a transaction's release signatures as (signature, lvbh).
    pub async fn get_release_signatures_internal(
        &self,
        transaction_id: i64,
    ) -> Result<Vec<StoredSig>, sqlx::Error> {
        sqlx::query_as::<_, StoredSig>(
            r#"
            SELECT signature, last_valid_block_height, blockhash_slot
            FROM pending_release_signatures
            WHERE transaction_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(transaction_id)
        .fetch_all(&self.pool)
        .await
    }

    /// Processing withdrawals with at least one journaled release signature, for the
    /// promotion pass. Keyset paging on `id`, like the stalled-withdrawal sweep, so rows
    /// that are not final yet cannot starve the ones behind them. A row with a refund
    /// claimed or landed is left to recovery, which checks the bitmap first.
    pub async fn get_released_withdrawals_internal(
        &self,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<ReleasedWithdrawal>, sqlx::Error> {
        sqlx::query_as::<_, ReleasedWithdrawal>(
            r#"
            SELECT t.id, t.updated_at, array_agg(p.signature ORDER BY p.id) AS signatures
            FROM transactions t
            JOIN pending_release_signatures p ON p.transaction_id = t.id
            WHERE t.transaction_type = 'withdrawal'
              AND t.status = 'processing'
              AND t.landed_remint_signature IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM pending_remint_signatures r WHERE r.transaction_id = t.id
              )
              AND t.id > $1
            GROUP BY t.id, t.updated_at
            ORDER BY t.id ASC
            LIMIT $2
            "#,
        )
        .bind(after_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    /// Delete all stored release signatures for a transaction.
    pub async fn delete_release_signatures_internal(
        &self,
        transaction_id: i64,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM pending_release_signatures WHERE transaction_id = $1")
            .bind(transaction_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Delete one stored release signature, keeping the transaction's others.
    pub async fn delete_release_signature_internal(
        &self,
        transaction_id: i64,
        signature: &str,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "DELETE FROM pending_release_signatures WHERE transaction_id = $1 AND signature = $2",
        )
        .bind(transaction_id)
        .bind(signature)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Record the releases seen in one slot; idempotent on the nonce.
    pub async fn insert_observed_releases_batch_internal(
        &self,
        releases: &[DbObservedRelease],
    ) -> Result<(), sqlx::Error> {
        for release in releases {
            sqlx::query(
                r#"
                INSERT INTO observed_releases (withdrawal_nonce, signature, slot, amount)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (withdrawal_nonce) DO NOTHING
                "#,
            )
            .bind(release.withdrawal_nonce)
            .bind(&release.signature)
            .bind(release.slot)
            .bind(release.amount)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    /// Mints with at least one undecrypted confidential deposit.
    pub async fn get_confidential_poisoned_mints_internal(
        &self,
    ) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT DISTINCT mint FROM transactions WHERE confidential_undecrypted ORDER BY mint",
        )
        .fetch_all(&self.pool)
        .await
    }

    pub async fn record_confidential_foreign_mints_internal(
        &self,
        mints: &[String],
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO confidential_foreign_mints (mint) SELECT UNNEST($1::text[]) \
             ON CONFLICT DO NOTHING",
        )
        .bind(mints)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_confidential_foreign_mints_internal(
        &self,
    ) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT mint FROM confidential_foreign_mints ORDER BY mint")
            .fetch_all(&self.pool)
            .await
    }

    /// A mint's undecrypted deposits as `(id, raw event)`.
    pub async fn get_confidential_undecrypted_internal(
        &self,
        mint: &str,
    ) -> Result<Vec<(i64, Vec<u8>)>, sqlx::Error> {
        sqlx::query_as(
            "SELECT id, confidential_raw FROM transactions
             WHERE confidential_undecrypted AND mint = $1 AND confidential_raw IS NOT NULL
             ORDER BY id",
        )
        .bind(mint)
        .fetch_all(&self.pool)
        .await
    }

    /// Recovery's write: every re-decrypted amount and its cleared flag, one transaction.
    /// Only still-flagged rows change, so a rerun is a no-op.
    pub async fn recover_confidential_on(
        conn: &mut PgConnection,
        recovered: &[(i64, TokenAmount)],
    ) -> Result<(), StorageError> {
        let mut tx = conn.begin().await?;
        for (id, amount) in recovered {
            // A zero deposit mints nothing, as at index time, so its row goes.
            let query = if amount.0 == 0 {
                sqlx::query("DELETE FROM transactions WHERE id = $1 AND confidential_undecrypted")
                    .bind(id)
            } else {
                sqlx::query(
                    "UPDATE transactions SET amount = $2, confidential_undecrypted = FALSE,
                         updated_at = NOW()
                     WHERE id = $1 AND confidential_undecrypted",
                )
                .bind(id)
                .bind(amount)
            };
            query.execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// The release recorded for `nonce`, if the indexer has seen one.
    pub async fn get_observed_release_internal(
        &self,
        nonce: i64,
    ) -> Result<Option<DbObservedRelease>, sqlx::Error> {
        sqlx::query_as::<_, DbObservedRelease>(
            r#"
            SELECT withdrawal_nonce, signature, slot, amount
            FROM observed_releases
            WHERE withdrawal_nonce = $1
            "#,
        )
        .bind(nonce)
        .fetch_optional(&self.pool)
        .await
    }

    /// Drop release signatures whose parent transaction is no longer
    /// `processing`. Returns the number of rows removed.
    /// Only genuinely terminal rows are reclaimed; every non-terminal
    /// status keeps its write-ahead journal. A demoted, quarantined, parked, or
    /// pending-remint row can still be picked up or reminted, and the pre-mint
    /// gate re-verifies those signatures before it would broadcast again, so
    /// deleting them early would let a landed mint be re-issued.
    pub async fn gc_stale_release_signatures_internal(&self) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(&format!(
            "DELETE FROM pending_release_signatures
             WHERE transaction_id IN (SELECT id FROM transactions
                                      WHERE status IN {TERMINAL_STATUSES})"
        ))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Write-ahead record of a remint MintTo signature, persisted before the
    /// broadcast so restart recovery can classify it instead of reminting blind,
    /// and in the same step the exclusive claim on that broadcast.
    ///
    /// The claim is keyed on the transaction, not the signature: two senders sign
    /// against different blockhashes, so a signature-keyed insert accepts both and
    /// both mint. `superseded_signatures` must contain only attempts the caller has
    /// already proven dead on-chain, and retiring them is scoped to exactly that
    /// observed set, so a claim another sender took in the meantime is never
    /// cleared. `ON CONFLICT DO NOTHING` does not abort the surrounding
    /// transaction, so a lost claim still retires the attempts it proved dead.
    ///
    /// The claim also writes the parent row, so it cannot interleave with a
    /// completion of that row. A plain `WHERE EXISTS` check would not do: both
    /// sides could read `pending_remint` and commit. The write takes the row lock
    /// and its trigger bumps `updated_at`, so a completion pinned on the old
    /// version no longer matches once a claim commits.
    ///
    /// The parent write is also refused when a release for the row's nonce is on
    /// record, so one indexed after the caller's own lookup still blocks the refund.
    pub async fn claim_remint_attempt_internal(
        &self,
        transaction_id: i64,
        signature: String,
        last_valid_block_height: i64,
        blockhash_slot: Option<i64>,
        superseded_signatures: &[String],
    ) -> Result<RemintClaim, sqlx::Error> {
        // All statements are sender-owned, so the transaction moves whole and never mixes fenced work.
        let superseded_signatures = superseded_signatures.to_vec();
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                let mut tx = conn.begin().await?;

                let parent = sqlx::query(
                    r#"
                    UPDATE transactions
                    SET status = status
                    WHERE id = $1
                      AND status = 'pending_remint'
                      AND transaction_type = 'withdrawal'
                      AND NOT EXISTS (
                          SELECT 1 FROM observed_releases o
                          WHERE o.withdrawal_nonce = transactions.withdrawal_nonce
                      )
                    "#,
                )
                .bind(transaction_id)
                .execute(&mut *tx)
                .await?;
                if parent.rows_affected() == 0 {
                    // Zero rows is a moved row, or a recorded release on a row still ours; only the latter escalates.
                    let observed: bool = sqlx::query_scalar(
                        r#"
                        SELECT EXISTS (
                            SELECT 1 FROM transactions t
                            JOIN observed_releases o ON o.withdrawal_nonce = t.withdrawal_nonce
                            WHERE t.id = $1 AND t.status = 'pending_remint'
                        )
                        "#,
                    )
                    .bind(transaction_id)
                    .fetch_one(&mut *tx)
                    .await?;
                    tx.rollback().await?;
                    return Ok(if observed {
                        RemintClaim::ReleaseObserved
                    } else {
                        RemintClaim::RowMoved
                    });
                }

                sqlx::query(
                    r#"
                    UPDATE pending_remint_signatures
                    SET superseded = TRUE
                    WHERE transaction_id = $1
                      AND signature = ANY($2)
                      AND NOT superseded
                    "#,
                )
                .bind(transaction_id)
                .bind(&superseded_signatures)
                .execute(&mut *tx)
                .await?;

                let claimed = sqlx::query(
                    r#"
                    INSERT INTO pending_remint_signatures
                        (transaction_id, signature, last_valid_block_height, blockhash_slot)
                    VALUES ($1, $2, $3, $4)
                    ON CONFLICT (transaction_id) WHERE NOT superseded DO NOTHING
                    "#,
                )
                .bind(transaction_id)
                .bind(signature)
                .bind(last_valid_block_height)
                .bind(blockhash_slot)
                .execute(&mut *tx)
                .await?;

                tx.commit().await?;
                Ok(if claimed.rows_affected() == 1 {
                    RemintClaim::Claimed
                } else {
                    RemintClaim::HeldElsewhere
                })
            })
        })
        .await
    }

    /// Return a transaction's remint signatures as (signature, lvbh).
    pub async fn get_remint_signatures_internal(
        &self,
        transaction_id: i64,
    ) -> Result<Vec<StoredSig>, sqlx::Error> {
        sqlx::query_as::<_, StoredSig>(
            r#"
            SELECT signature, last_valid_block_height, blockhash_slot
            FROM pending_remint_signatures
            WHERE transaction_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(transaction_id)
        .fetch_all(&self.pool)
        .await
    }

    /// Delete all stored remint signatures for a transaction.
    pub async fn delete_remint_signatures_internal(
        &self,
        transaction_id: i64,
    ) -> Result<(), sqlx::Error> {
        self.run_sender_owned(|conn| {
            Box::pin(async move {
                sqlx::query("DELETE FROM pending_remint_signatures WHERE transaction_id = $1")
                    .bind(transaction_id)
                    .execute(conn)
                    .await
            })
        })
        .await?;
        Ok(())
    }

    /// Drop remint signatures whose parent transaction is terminal. Returns the
    /// number of rows removed. A `manual_review` row keeps its journal: its
    /// MintTo may still land, and recovery needs the signature to rule that out.
    /// A `failed_reminted` parent always carries its landed signature (table
    /// CHECK), so dropping its journal loses no evidence.
    pub async fn gc_stale_remint_signatures_internal(&self) -> Result<u64, sqlx::Error> {
        let result = sqlx::query(&format!(
            "DELETE FROM pending_remint_signatures
             WHERE transaction_id IN (SELECT id FROM transactions
                                      WHERE status IN {TERMINAL_STATUSES})"
        ))
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Flip active withdrawals at or above `min_nonce` to `ManualReview`.
    ///
    /// `exclude_id` is the poison row that the caller has already quarantined
    /// via the async `storage_tx` writer. That update may not have hit the DB
    /// yet when this sweep runs, so the row's status is still active here;
    /// excluding it prevents a second `ManualReview` webhook for the same
    /// transaction.
    ///
    /// `min_nonce` is the poison row's own nonce. Bounding the sweep keeps
    /// lower-nonce rows out of it: such a row may already be signed or
    /// broadcast by the sender, and terminalizing one drops its later
    /// `Completed` write. A NULL `withdrawal_nonce` never satisfies the
    /// comparison, so such a row is left alone. `None` sweeps everything.
    ///
    /// Terminal rows are left untouched so the webhook does not re-alert on
    /// already-handled transactions. Returns the number of rows affected.
    ///
    /// Journalled release signatures are copied onto the row, because the
    /// reconcile sweep only fetches rows carrying those columns. The rows are
    /// locked first, so a claim in flight commits its journal before the copy
    /// reads it.
    ///
    /// Scope is intentionally DB-wide over `transaction_type = 'withdrawal'`
    /// to match the fetcher's own scope. The data model assumes a single
    /// withdrawal operator per database; multi-instance isolation would
    /// require an `instance_pda` column on `transactions` that does not exist
    /// today.
    pub async fn quarantine_active_withdrawals_internal(
        &self,
        exclude_id: Option<i64>,
        min_nonce: Option<i64>,
    ) -> Result<u64, sqlx::Error> {
        let mut tx = self.pool.begin().await?;

        // Lock first: this waits out a claim in flight, whose journal insert
        // commits under the same row lock, and rechecks the status after it.
        let ids: Vec<i64> = sqlx::query_scalar(
            r#"
            SELECT id FROM transactions
            WHERE transaction_type = 'withdrawal'
              AND status IN ('pending', 'processing', 'parked')
              AND ($1::BIGINT IS NULL OR id <> $1)
              AND ($2::BIGINT IS NULL OR withdrawal_nonce >= $2)
            ORDER BY id
            FOR UPDATE
            "#,
        )
        .bind(exclude_id)
        .bind(min_nonce)
        .fetch_all(&mut *tx)
        .await?;

        // A new statement reads a new snapshot, so the copy sees every journal
        // committed before the locks were taken.
        let result = sqlx::query(
            r#"
            UPDATE transactions
            SET status = 'manual_review',
                updated_at = NOW(),
                remint_signatures = COALESCE(
                    (SELECT array_agg(p.signature ORDER BY p.id)
                     FROM pending_release_signatures p
                     WHERE p.transaction_id = transactions.id),
                    remint_signatures
                ),
                remint_last_valid_block_heights = COALESCE(
                    (SELECT array_agg(p.last_valid_block_height ORDER BY p.id)
                     FROM pending_release_signatures p
                     WHERE p.transaction_id = transactions.id),
                    remint_last_valid_block_heights
                )
            WHERE id = ANY($1)
              AND status IN ('pending', 'processing', 'parked')
            "#,
        )
        .bind(&ids)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(result.rows_affected())
    }

    pub async fn upsert_mints_batch_internal(&self, mints: &[DbMint]) -> Result<(), StorageError> {
        if mints.is_empty() {
            return Ok(());
        }

        // Use a transaction for batch upsert
        let mut tx = self.pool.begin().await?;

        for mint in mints {
            sqlx::query(
                r#"
                INSERT INTO mints
                    (mint_address, decimals, token_program, status, withdraw_fee,
                     min_withdraw_amount, allow_mint_slot, confidential_only)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (mint_address) DO UPDATE
                SET decimals = EXCLUDED.decimals,
                    token_program = EXCLUDED.token_program,
                    withdraw_fee = EXCLUDED.withdraw_fee,
                    min_withdraw_amount = EXCLUDED.min_withdraw_amount,
                    allow_mint_slot = EXCLUDED.allow_mint_slot,
                    confidential_only = EXCLUDED.confidential_only
                -- Slot-ordered: a backfill or resync replaying an older
                -- AllowMint cannot restore older values.
                WHERE mints.allow_mint_slot <= EXCLUDED.allow_mint_slot
                "#,
            )
            .bind(&mint.mint_address)
            .bind(mint.decimals)
            .bind(&mint.token_program)
            .bind(&mint.status)
            .bind(mint.withdraw_fee)
            .bind(mint.min_withdraw_amount)
            .bind(mint.allow_mint_slot)
            .bind(mint.confidential_only)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    /// Set each mint's `status` mirror to its latest `mint_status_history`
    /// transition by block position; a mint with no row is untouched.
    pub async fn sync_mint_status_internal(
        &self,
        mint_addresses: &[String],
    ) -> Result<(), StorageError> {
        if mint_addresses.is_empty() {
            return Ok(());
        }

        sqlx::query(
            r#"
            UPDATE mints m
            SET status = h.status,
                withdrawals_blocked = h.withdrawals_blocked
            FROM (
                SELECT DISTINCT ON (mint_address)
                    mint_address, status, withdrawals_blocked
                FROM mint_status_history
                WHERE mint_address = ANY($1)
                ORDER BY mint_address, effective_slot DESC, transaction_index DESC,
                         instruction_index DESC, COALESCE(inner_index, -1) DESC
            ) h
            WHERE m.mint_address = h.mint_address
            "#,
        )
        .bind(mint_addresses)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn insert_mint_statuses_batch_internal(
        &self,
        statuses: &[DbMintStatus],
    ) -> Result<(), StorageError> {
        if statuses.is_empty() {
            return Ok(());
        }

        let mut tx = self.pool.begin().await?;

        for status in statuses {
            sqlx::query(
                r#"
                INSERT INTO mint_status_history
                    (mint_address, status, withdrawals_blocked, effective_slot,
                     transaction_index, instruction_index, inner_index, signature)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (signature, instruction_index, COALESCE(inner_index, -1)) DO NOTHING
                "#,
            )
            .bind(&status.mint_address)
            .bind(&status.status)
            .bind(status.withdrawals_blocked)
            .bind(status.effective_slot)
            .bind(status.transaction_index)
            .bind(status.instruction_index)
            .bind(status.inner_index)
            .bind(&status.signature)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_mint_status_at_slot_internal(
        &self,
        mint_address: &str,
        slot: i64,
    ) -> Result<MintStatusAtSlot, StorageError> {
        // The status coming into the slot, plus every change inside it.
        let statuses: Vec<(String,)> = sqlx::query_as(
            r#"
            (SELECT status FROM mint_status_history
             WHERE mint_address = $1 AND effective_slot < $2
             ORDER BY effective_slot DESC, transaction_index DESC,
                      instruction_index DESC, COALESCE(inner_index, -1) DESC
             LIMIT 1)
            UNION ALL
            SELECT status FROM mint_status_history
            WHERE mint_address = $1 AND effective_slot = $2
            "#,
        )
        .bind(mint_address)
        .bind(slot)
        .fetch_all(&self.pool)
        .await?;

        // A deposit row proves the gate was open when it ran, so any allow passes it.
        if statuses.iter().any(|(status,)| status == "allowed") {
            return Ok(MintStatusAtSlot::Allowed);
        }
        if statuses.is_empty() {
            return Ok(MintStatusAtSlot::NeverAllowed);
        }
        // Unrecognized status is data corruption; fail closed to `Blocked` and log loudly.
        if let Some((other,)) = statuses.iter().find(|(status,)| status != "blocked") {
            warn!(
                mint_address,
                slot,
                status = %other,
                "Unrecognized mint status in mint_status_history; treating as Blocked"
            );
        }
        Ok(MintStatusAtSlot::Blocked)
    }

    pub async fn get_mint_internal(
        &self,
        mint_address: &str,
    ) -> Result<Option<DbMint>, StorageError> {
        Ok(
            sqlx::query_as::<_, DbMint>("SELECT * FROM mints WHERE mint_address = $1")
                .bind(mint_address)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    /// Per-mint ledger for startup and runtime reconciliation: every deposit at or below
    /// `as_of_slot` in any status, minus withdrawals whose release was observed at or below it.
    /// The bound sits in the JOIN, not WHERE, so a mint with no qualifying rows still reports 0.
    pub async fn get_mint_balances_for_reconciliation_internal(
        &self,
        as_of_slot: i64,
    ) -> Result<Vec<MintDbBalance>, sqlx::Error> {
        // Withdrawal rows carry a channel slot, not a Solana one, so the bound limits deposits only.
        // Status is not trusted for withdrawals: it turns completed after the payout and has no Solana slot.
        sqlx::query_as::<_, MintDbBalance>(&mint_balances_query(RELEASED_BY_OBSERVATION))
            .bind(as_of_slot)
            .fetch_all(&self.pool)
            .await
    }

    /// The same ledger for a caller that cannot pin the indexer to `as_of_slot`, which also
    /// counts a withdrawal the operator marked `completed` as paid out: that status is only
    /// written once the release confirms, so it stands in for a release row not yet indexed.
    pub async fn get_mint_balances_for_unpinned_reconciliation_internal(
        &self,
        as_of_slot: i64,
    ) -> Result<Vec<MintDbBalance>, sqlx::Error> {
        sqlx::query_as::<_, MintDbBalance>(&mint_balances_query(RELEASED_BY_OBSERVATION_OR_STATUS))
            .bind(as_of_slot)
            .fetch_all(&self.pool)
            .await
    }

    /// Every `mints` row with its token program, which custody needs to derive the escrow ATA.
    /// With `get_unlisted_mints_internal` it is the universe runtime reconciliation checks.
    pub async fn get_mint_addresses_internal(&self) -> Result<Vec<(String, String)>, sqlx::Error> {
        sqlx::query_as("SELECT mint_address, token_program FROM mints")
            .fetch_all(&self.pool)
            .await
    }

    /// Mints with status history, deposit rows or released withdrawals but no `mints` row. A
    /// `BlockMint` in range writes only history, and an indexer that started after the
    /// `AllowMint` has no row.
    pub async fn get_unlisted_mints_internal(&self) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar(&format!(
            "SELECT mint_address FROM ({UNLISTED_MINT_SOURCES}) u \
             WHERE NOT EXISTS (SELECT 1 FROM mints m WHERE m.mint_address = u.mint_address)"
        ))
        .fetch_all(&self.pool)
        .await
    }

    /// Per-mint sum of unsettled deposits (the in-flight envelope). Withdrawals stay out: their
    /// burn is already in the supply read, and a wider envelope would hide a real shortfall.
    ///
    /// Settled deposits above their mint's custody slot, and withdrawals above `supply_anchor`
    /// whose release the escrow indexer saw land at or before that slot, are summed apart as
    /// the adjustment; one statement, so each row is counted once. `custody_slots[n]` is the
    /// slot `custody_mints[n]` was read at; a mint not listed gets no adjustment.
    pub async fn get_in_flight_amounts_by_mint_internal(
        &self,
        custody_mints: &[String],
        custody_slots: &[i64],
        supply_anchor: Option<i64>,
    ) -> Result<Vec<MintInFlightAmount>, sqlx::Error> {
        // `slot` holds Solana slots for deposits and channel slots for withdrawals, so each arm
        // has its own bound. A withdrawal explains supply above custody only when its burn is
        // newer than the supply anchor and its release left custody by the custody read; one
        // still in flight is in custody, and counting it would hide a real shortfall.
        //
        // The inner query narrows by the lowest custody slot and the anchor, which the slot
        // indexes serve; the outer one judges each row at its own mint's slot. A NULL bound
        // matches nothing, so a missing one skips its arm.
        let sql = format!(
            r#"
            SELECT t.mint AS mint_address,
                   COALESCE(SUM(t.amount) FILTER (WHERE t.in_envelope), 0)::NUMERIC
                       AS in_flight_amount,
                   COALESCE(SUM(t.amount) FILTER (WHERE NOT t.in_envelope), 0)::NUMERIC
                       AS adjustment_amount
            FROM (
                SELECT mint, amount, slot, transaction_type, withdrawal_nonce,
                       {ENVELOPE_ROWS} AS in_envelope
                FROM transactions
                WHERE {ENVELOPE_ROWS}
                   OR (transaction_type = 'deposit' AND slot > $3)
                   OR (transaction_type = 'withdrawal' AND slot > $4)
            ) t
            LEFT JOIN UNNEST($1::TEXT[], $2::BIGINT[]) AS custody(mint, slot)
                   ON custody.mint = t.mint
            WHERE t.in_envelope
               OR (t.transaction_type = 'deposit' AND t.slot > custody.slot)
               OR (t.transaction_type = 'withdrawal' AND EXISTS (
                      SELECT 1 FROM observed_releases r
                       WHERE r.withdrawal_nonce = t.withdrawal_nonce
                         AND r.slot <= custody.slot))
            GROUP BY t.mint
            "#
        );
        sqlx::query_as::<_, MintInFlightAmount>(&sql)
            .bind(custody_mints)
            .bind(custody_slots)
            .bind(custody_slots.iter().min())
            .bind(supply_anchor)
            .fetch_all(&self.pool)
            .await
    }

    /// Set (or refresh) the durable reconciliation halt flag. Idempotent on the
    /// single row so repeated trips do not error or duplicate.
    pub async fn set_reconciliation_halt_internal(&self, reason: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            INSERT INTO reconciliation_halt (id, halted, reason, halted_at, insolvency)
            VALUES (TRUE, TRUE, $1, NOW(), TRUE)
            ON CONFLICT (id) DO UPDATE
            SET halted = TRUE, reason = EXCLUDED.reason, halted_at = NOW(), insolvency = TRUE
            "#,
        )
        .bind(reason)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Set the halt for unreadable reconciliation inputs. An active insolvency halt is kept, so
    /// its reason survives; returns false in that case, when the flag was already set.
    pub async fn set_outage_halt_internal(&self, reason: &str) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(
            r#"
            INSERT INTO reconciliation_halt (id, halted, reason, halted_at, insolvency)
            VALUES (TRUE, TRUE, $1, NOW(), FALSE)
            ON CONFLICT (id) DO UPDATE
            SET halted = TRUE, reason = EXCLUDED.reason, halted_at = NOW(), insolvency = FALSE
            WHERE NOT (reconciliation_halt.halted AND reconciliation_halt.insolvency)
            "#,
        )
        .bind(reason)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Return the halt reason/timestamp when the flag is set, else `None`.
    /// A row with `halted = FALSE` (cleared) also reads as not halted.
    pub async fn is_reconciliation_halted_internal(&self) -> Result<Option<HaltInfo>, sqlx::Error> {
        sqlx::query_as::<_, HaltInfo>(
            r#"
            SELECT reason, halted_at, insolvency
            FROM reconciliation_halt
            WHERE id = TRUE AND halted = TRUE
            "#,
        )
        .fetch_optional(&self.pool)
        .await
    }

    /// Clear the halt so the pipelines can resume. Manual/runbook use only.
    pub async fn clear_reconciliation_halt_internal(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            r#"
            UPDATE reconciliation_halt
            SET halted = FALSE, halted_at = NOW()
            WHERE id = TRUE
            "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// `transactions.id` for every `deposit` row the escrow checkpoint covers whose mint
    /// was not allowed coming into the deposit's slot or by a change inside it.
    pub async fn get_orphan_deposit_ids_internal(&self) -> Result<Vec<i64>, sqlx::Error> {
        let rows: Vec<(i64,)> = sqlx::query_as(
            r#"
            SELECT t.id
            FROM transactions t
            LEFT JOIN LATERAL (
                SELECT status
                FROM mint_status_history h
                WHERE h.mint_address = t.mint
                  AND h.effective_slot < t.slot
                ORDER BY h.effective_slot DESC, h.transaction_index DESC,
                         h.instruction_index DESC, COALESCE(h.inner_index, -1) DESC
                LIMIT 1
            ) coming_in ON true
            WHERE t.transaction_type = 'deposit'
              -- Judged only once the escrow checkpoint covers the slot, so a gap repair cannot fake an orphan.
              AND t.slot <= (SELECT last_committed_slot FROM indexer_state WHERE program_type = $1)
              -- Same rule as the gate: allowed coming into the slot, or any allow inside it.
              AND coming_in.status IS DISTINCT FROM 'allowed'
              AND NOT EXISTS (
                  SELECT 1
                  FROM mint_status_history h
                  WHERE h.mint_address = t.mint
                    AND h.effective_slot = t.slot
                    AND h.status = 'allowed'
              )
            ORDER BY t.id ASC
            "#,
        )
        .bind(program_key(ProgramType::Escrow))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn close(&self) -> Result<(), sqlx::Error> {
        info!("Closing database connection pool...");
        self.pool.close().await;
        info!("Database connection pool closed");
        Ok(())
    }

    pub async fn count_pending_transactions_internal(
        &self,
        transaction_type: TransactionType,
    ) -> Result<PendingBacklog, sqlx::Error> {
        // Same exclusions as the fetch, so /health only sees rows it could pick up now.
        let (claimable, undecrypted, public_waiting, oldest_public_wait_secs): (i64, i64, i64, i64) =
            sqlx::query_as(&format!(
                "SELECT COUNT(*) FILTER (WHERE NOT {undecrypted} AND ({not_before} IS NULL OR {not_before} <= NOW())),
                        COUNT(*) FILTER (WHERE {undecrypted}),
                        COUNT(*) FILTER (WHERE {waiting}),
                        COALESCE(EXTRACT(EPOCH FROM NOW() - MIN({started}) FILTER (WHERE {waiting}))::BIGINT, 0)
                 FROM transactions WHERE {} = $1 AND {} = $2",
                transaction_cols::STATUS,
                transaction_cols::TRANSACTION_TYPE,
                undecrypted = transaction_cols::CONFIDENTIAL_UNDECRYPTED,
                not_before = transaction_cols::NOT_BEFORE,
                started = transaction_cols::WAIT_STARTED_AT,
                waiting = format_args!(
                    "NOT {} AND {} > NOW()",
                    transaction_cols::CONFIDENTIAL,
                    transaction_cols::NOT_BEFORE
                ),
            ))
            .bind(TransactionStatus::Pending)
            .bind(transaction_type)
            .fetch_one(&self.pool)
            .await?;

        Ok(PendingBacklog {
            claimable,
            undecrypted,
            public_waiting,
            oldest_public_wait_secs,
        })
    }

    /// Lowest and highest withdrawal nonce at or above `min_nonce` that still
    /// owes a release.
    ///
    /// The status set is the complement of the terminal ones. `completed` was
    /// released, `failed` and `failed_reminted` were written off or refunded, and
    /// none of the three can ever need their generation's window again, so the
    /// rotation is free to move past them. Everything else may still have to land
    /// on the bitmap as it stands today, `manual_review` included, because a human
    /// can still resolve one of those rows into a release.
    ///
    /// Both aggregates are NULL together when nothing matches, and MIN/MAX skip
    /// NULL nonces on their own, so a row without one contributes no bound.
    pub async fn unreleased_withdrawal_nonce_bounds_internal(
        &self,
        min_nonce: i64,
    ) -> Result<Option<(i64, i64)>, sqlx::Error> {
        let bounds: (Option<i64>, Option<i64>) = sqlx::query_as(&format!(
            r#"
            SELECT MIN({nonce}), MAX({nonce}) FROM transactions
            WHERE {ttype} = $1
              AND {nonce} >= $2
              AND {status} IN ('pending', 'processing', 'parked', 'pending_remint', 'manual_review')
            "#,
            nonce = transaction_cols::WITHDRAWAL_NONCE,
            ttype = transaction_cols::TRANSACTION_TYPE,
            status = transaction_cols::STATUS,
        ))
        .bind(TransactionType::Withdrawal)
        .bind(min_nonce)
        .fetch_one(&self.pool)
        .await?;

        Ok(match bounds {
            (Some(lowest), Some(highest)) => Some((lowest, highest)),
            _ => None,
        })
    }

    /// Read what a resync of `own` rows must check before wiping them, in one statement.
    pub async fn get_resync_blockers_internal(
        &self,
        own: TransactionType,
    ) -> Result<ResyncBlockers, sqlx::Error> {
        let (unsettled_work, failed_withdrawals, observed_releases, earliest_slot, latest_slot): (
            bool,
            bool,
            bool,
            Option<i64>,
            Option<i64>,
        ) = sqlx::query_as(&format!(
            "SELECT
                   EXISTS (
                     SELECT 1 FROM transactions t
                     WHERE t.transaction_type = $1
                       AND (t.status IN {UNSETTLED_STATUSES}
                            OR (t.status NOT IN {TERMINAL_STATUSES}
                                AND (EXISTS (SELECT 1 FROM pending_release_signatures j
                                             WHERE j.transaction_id = t.id)
                                     OR EXISTS (SELECT 1 FROM pending_remint_signatures j
                                                WHERE j.transaction_id = t.id))))),
                   EXISTS (SELECT 1 FROM transactions
                           WHERE transaction_type = 'withdrawal' AND status = 'failed'),
                   EXISTS (SELECT 1 FROM observed_releases),
                   LEAST((SELECT MIN(slot) FROM transactions WHERE transaction_type = $1),
                         (SELECT earliest_slot FROM resync_state WHERE program_type = $2)),
                   GREATEST((SELECT MAX(slot) FROM transactions WHERE transaction_type = $1),
                            (SELECT latest_slot FROM resync_state WHERE program_type = $2))"
        ))
        .bind(own)
        .bind(program_key(match own {
            TransactionType::Deposit => ProgramType::Escrow,
            TransactionType::Withdrawal => ProgramType::Withdraw,
        }))
        .fetch_one(&self.pool)
        .await?;
        Ok(ResyncBlockers {
            unsettled_work,
            failed_withdrawals,
            observed_releases,
            earliest_slot,
            latest_slot,
        })
    }

    /// One page of `own` rows the channel has serviced: completed deposits, reminted withdrawals.
    pub async fn get_serviced_rows_internal(
        &self,
        own: TransactionType,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<ServicedRow>, sqlx::Error> {
        let status = match own {
            TransactionType::Deposit => TransactionStatus::Completed,
            TransactionType::Withdrawal => TransactionStatus::FailedReminted,
        };
        sqlx::query_as(
            "SELECT id, signature, instruction_index, inner_index FROM transactions
             WHERE transaction_type = $1 AND status = $2 AND id > $3
             ORDER BY id LIMIT $4",
        )
        .bind(own)
        .bind(status)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn get_completed_withdrawal_nonces_internal(
        &self,
        min_nonce: i64,
        max_nonce: i64,
    ) -> Result<Vec<i64>, sqlx::Error> {
        let nonces: Vec<(i64,)> = sqlx::query_as(
            r#"
            SELECT withdrawal_nonce FROM transactions
            WHERE transaction_type = 'withdrawal'
              AND status = 'completed'
              AND withdrawal_nonce >= $1
              AND withdrawal_nonce < $2
            ORDER BY withdrawal_nonce ASC
            "#,
        )
        .bind(min_nonce)
        .bind(max_nonce)
        .fetch_all(&self.pool)
        .await?;

        Ok(nonces.into_iter().map(|(n,)| n).collect())
    }
}

// Confidential sender: balance waits, the read-freshness seed and rebalance requests.
impl PostgresDb {
    pub async fn requeue_confidential_wait_internal(
        &self,
        transaction_id: i64,
        lease: chrono::DateTime<chrono::Utc>,
        not_before: chrono::DateTime<chrono::Utc>,
        wait_started_at: chrono::DateTime<chrono::Utc>,
        expired_below: Option<i64>,
    ) -> Result<bool, sqlx::Error> {
        let result = self
            .run_sender_owned(move |conn| {
                Box::pin(async move {
                    sqlx::query(REQUEUE_WAIT_SQL)
                        .bind(transaction_id)
                        .bind(lease)
                        .bind(not_before)
                        .bind(wait_started_at)
                        .bind(expired_below)
                        .execute(conn)
                        .await
                })
            })
            .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn requeue_withdrawal_wait_internal(
        &self,
        transaction_id: i64,
        lease: chrono::DateTime<chrono::Utc>,
        not_before: chrono::DateTime<chrono::Utc>,
        wait_started_at: chrono::DateTime<chrono::Utc>,
        expired_below: Option<i64>,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(REQUEUE_WAIT_SQL)
            .bind(transaction_id)
            .bind(lease)
            .bind(not_before)
            .bind(wait_started_at)
            .bind(expired_below)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn has_unrecorded_release_internal(
        &self,
        mint: &str,
        as_of_slot: i64,
        except_id: i64,
    ) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM transactions t
                WHERE t.transaction_type = 'withdrawal'
                  AND t.mint = $1
                  AND t.id <> $3
                  AND t.status IN ('processing', 'pending_remint')
                  AND EXISTS (
                      SELECT 1 FROM pending_release_signatures s WHERE s.transaction_id = t.id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM observed_releases r
                      WHERE r.withdrawal_nonce = t.withdrawal_nonce AND r.slot <= $2
                  )
            )
            "#,
        )
        .bind(mint)
        .bind(as_of_slot)
        .bind(except_id)
        .fetch_one(&self.pool)
        .await
    }

    pub async fn refresh_release_lease_internal(
        &self,
        transaction_id: i64,
        lease: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, sqlx::Error> {
        // The trigger bumps `updated_at`; the CAS proves the row is still this lease's.
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                sqlx::query_scalar::<_, chrono::DateTime<chrono::Utc>>(
                    r#"
                    UPDATE transactions
                    SET status = status
                    WHERE id = $1
                      AND status = 'processing'
                      AND updated_at = $2
                    RETURNING updated_at
                    "#,
                )
                .bind(transaction_id)
                .bind(lease)
                .fetch_optional(conn)
                .await
            })
        })
        .await
    }

    pub async fn oldest_confidential_park_internal(
        &self,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT MIN(updated_at) FROM transactions \
             WHERE confidential AND status = 'manual_review' AND transaction_type = 'withdrawal'",
        )
        .fetch_one(&self.pool)
        .await
    }

    pub async fn set_confidential_park_label_internal(
        &self,
        transaction_id: i64,
        label: &str,
    ) -> Result<(), sqlx::Error> {
        let label = label.to_string();
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                sqlx::query(
                    "UPDATE transactions SET confidential_park_label = $2 \
                     WHERE id = $1 AND status IN ('processing', 'pending_remint')",
                )
                .bind(transaction_id)
                .bind(label)
                .execute(conn)
                .await
            })
        })
        .await?;
        Ok(())
    }

    pub async fn get_confidential_park_labels_internal(
        &self,
    ) -> Result<Vec<(i64, String)>, sqlx::Error> {
        sqlx::query_as(
            "SELECT id, confidential_park_label FROM transactions \
             WHERE confidential AND confidential_park_label IS NOT NULL \
               AND status IN ('processing', 'pending_remint') ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await
    }

    pub async fn record_confidential_mint_state_internal(
        &self,
        mint: &str,
        verified_available: u64,
        slot: u64,
    ) -> Result<(), sqlx::Error> {
        let mint = mint.to_string();
        let slot = i64::try_from(slot).unwrap_or(i64::MAX);
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                sqlx::query(
                    "INSERT INTO confidential_mint_state (mint, verified_available, slot) \
                     VALUES ($1, $2, $3) \
                     ON CONFLICT (mint) DO UPDATE SET verified_available = $2, slot = $3, \
                       updated_at = NOW()",
                )
                .bind(mint)
                .bind(TokenAmount(verified_available))
                .bind(slot)
                .execute(conn)
                .await
            })
        })
        .await?;
        Ok(())
    }

    pub async fn confidential_mint_states_internal(
        &self,
    ) -> Result<Vec<(String, u64)>, sqlx::Error> {
        let rows: Vec<(String, TokenAmount)> = sqlx::query_as(
            "SELECT mint, verified_available FROM confidential_mint_state ORDER BY mint",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(mint, available)| (mint, available.value()))
            .collect())
    }

    pub async fn record_confidential_landing_slot_internal(
        &self,
        slot: u64,
    ) -> Result<(), sqlx::Error> {
        let slot = i64::try_from(slot).unwrap_or(i64::MAX);
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                sqlx::query(
                    "INSERT INTO confidential_sender_state (id, last_landing_slot) VALUES (TRUE, $1) \
                     ON CONFLICT (id) DO UPDATE SET \
                       last_landing_slot = GREATEST(confidential_sender_state.last_landing_slot, $1), \
                       updated_at = NOW()",
                )
                .bind(slot)
                .execute(conn)
                .await
            })
        })
        .await?;
        Ok(())
    }

    pub async fn confidential_landing_slot_internal(&self) -> Result<Option<u64>, sqlx::Error> {
        let slot: Option<i64> =
            sqlx::query_scalar("SELECT last_landing_slot FROM confidential_sender_state WHERE id")
                .fetch_optional(&self.pool)
                .await?;
        Ok(slot.and_then(|slot| u64::try_from(slot).ok()))
    }

    pub async fn max_release_journal_slot_internal(&self) -> Result<Option<u64>, sqlx::Error> {
        let slot: Option<i64> =
            sqlx::query_scalar("SELECT MAX(blockhash_slot) FROM pending_release_signatures")
                .fetch_one(&self.pool)
                .await?;
        Ok(slot.and_then(|slot| u64::try_from(slot).ok()))
    }

    pub async fn insert_rebalance_request_internal(
        &self,
        mint: &str,
        direction: crate::storage::common::storage::confidential_sender::RebalanceDirection,
        amount: u64,
        expected_available: u64,
        request_id: &str,
    ) -> Result<Option<i64>, sqlx::Error> {
        let mint = mint.to_string();
        let request_id = request_id.to_string();
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                sqlx::query_scalar(
                    r#"
                    INSERT INTO rebalance_requests
                        (mint, direction, amount, expected_available, request_id)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (request_id) DO NOTHING
                    RETURNING id
                    "#,
                )
                .bind(mint)
                .bind(direction.as_str())
                .bind(TokenAmount(amount))
                .bind(TokenAmount(expected_available))
                .bind(request_id)
                .fetch_optional(conn)
                .await
            })
        })
        .await
    }

    pub async fn get_rebalance_requests_internal(
        &self,
        status: &str,
    ) -> Result<
        Vec<crate::storage::common::storage::confidential_sender::RebalanceRequest>,
        sqlx::Error,
    > {
        use crate::storage::common::storage::confidential_sender::{
            RebalanceDirection, RebalanceRequest,
        };
        type Row = (
            i64,
            String,
            String,
            TokenAmount,
            TokenAmount,
            Option<String>,
            String,
            Option<String>,
            Option<String>,
            Option<i64>,
            Option<i64>,
        );
        let rows: Vec<Row> = sqlx::query_as(
            r#"
            SELECT id, mint, direction, amount, expected_available, request_id, status,
                   signature, error, last_valid_block_height, blockhash_slot
            FROM rebalance_requests
            WHERE status = $1
            ORDER BY id ASC
            "#,
        )
        .bind(status)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(
                |(
                    id,
                    mint,
                    direction,
                    amount,
                    expected,
                    request_id,
                    status,
                    signature,
                    error,
                    last_valid_block_height,
                    blockhash_slot,
                )| {
                    let direction = RebalanceDirection::parse(&direction).ok_or_else(|| {
                        sqlx::Error::Decode(
                            format!("unknown rebalance direction {direction}").into(),
                        )
                    })?;
                    Ok(RebalanceRequest {
                        id,
                        mint,
                        direction,
                        amount: amount.value(),
                        expected_available: expected.value(),
                        request_id: request_id.unwrap_or_default(),
                        status,
                        signature,
                        error,
                        last_valid_block_height: last_valid_block_height
                            .and_then(|h| u64::try_from(h).ok()),
                        blockhash_slot: blockhash_slot.and_then(|s| u64::try_from(s).ok()),
                    })
                },
            )
            .collect()
    }

    pub async fn claim_rebalance_request_internal(
        &self,
        id: i64,
        signature: &str,
        last_valid_block_height: u64,
        blockhash_slot: u64,
    ) -> Result<bool, sqlx::Error> {
        // On the lock's session, so a sender that lost its lock cannot claim and then broadcast.
        let signature = signature.to_string();
        let result = self
            .run_sender_owned(move |conn| {
                Box::pin(async move {
                    sqlx::query(
                        r#"
                        UPDATE rebalance_requests
                        SET status = 'sent',
                            signature = $2,
                            last_valid_block_height = $3,
                            blockhash_slot = $4,
                            updated_at = NOW()
                        WHERE id = $1 AND status = 'pending'
                        "#,
                    )
                    .bind(id)
                    .bind(signature)
                    .bind(i64::try_from(last_valid_block_height).unwrap_or(i64::MAX))
                    .bind(i64::try_from(blockhash_slot).unwrap_or(i64::MAX))
                    .execute(conn)
                    .await
                })
            })
            .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn transition_rebalance_request_internal(
        &self,
        id: i64,
        from: &str,
        to: &str,
        signature: Option<String>,
        error: Option<String>,
    ) -> Result<bool, sqlx::Error> {
        let (from, to) = (from.to_string(), to.to_string());
        let result = self
            .run_sender_owned(move |conn| {
                Box::pin(async move {
                    sqlx::query(
                        r#"
                        UPDATE rebalance_requests
                        SET status = $3,
                            signature = COALESCE($4, signature),
                            error = COALESCE($5, error),
                            updated_at = NOW()
                        WHERE id = $1 AND status = $2
                        "#,
                    )
                    .bind(id)
                    .bind(from)
                    .bind(to)
                    .bind(signature)
                    .bind(error)
                    .execute(conn)
                    .await
                })
            })
            .await?;
        Ok(result.rows_affected() == 1)
    }
}

type OperatorAttemptRow = (
    i64,
    String,
    String,
    String,
    i64,
    i64,
    Option<TokenAmount>,
    Option<TokenAmount>,
    String,
    Option<i64>,
    chrono::DateTime<chrono::Utc>,
);

const OPERATOR_ATTEMPT_COLS: &str = "id, mint, kind, signature, last_valid_block_height, \
     blockhash_slot, prior_available, applied_pending, status, landed_slot, created_at";

fn operator_attempt(
    row: OperatorAttemptRow,
) -> crate::storage::common::storage::confidential_sender::OperatorAttempt {
    let (id, mint, kind, signature, lvbh, blockhash_slot, prior, applied, status, landed, at) = row;
    crate::storage::common::storage::confidential_sender::OperatorAttempt {
        id,
        mint,
        kind,
        signature,
        last_valid_block_height: u64::try_from(lvbh).unwrap_or(0),
        blockhash_slot: u64::try_from(blockhash_slot).unwrap_or(0),
        prior_available: prior.map(|a| a.value()),
        applied_pending: applied.map(|a| a.value()),
        status,
        landed_slot: landed.and_then(|slot| u64::try_from(slot).ok()),
        created_at: at,
    }
}

// Confidential sender: the apply journal and the pending-balance inputs.
impl PostgresDb {
    pub async fn journal_operator_attempt_internal(
        &self,
        attempt: &crate::storage::common::storage::confidential_sender::OperatorAttempt,
    ) -> Result<i64, sqlx::Error> {
        // On the lock's session, so a sender that lost its lock cannot journal and then broadcast.
        let attempt = attempt.clone();
        self.run_sender_owned(move |conn| {
            Box::pin(async move {
                sqlx::query_scalar(
                    r#"
                    INSERT INTO confidential_operator_attempts
                        (mint, kind, signature, last_valid_block_height, blockhash_slot,
                         prior_available, applied_pending)
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    RETURNING id
                    "#,
                )
                .bind(&attempt.mint)
                .bind(&attempt.kind)
                .bind(&attempt.signature)
                .bind(i64::try_from(attempt.last_valid_block_height).unwrap_or(i64::MAX))
                .bind(i64::try_from(attempt.blockhash_slot).unwrap_or(i64::MAX))
                .bind(attempt.prior_available.map(TokenAmount))
                .bind(attempt.applied_pending.map(TokenAmount))
                .fetch_one(conn)
                .await
            })
        })
        .await
    }

    pub async fn outstanding_operator_attempts_internal(
        &self,
        mint: Option<&str>,
    ) -> Result<
        Vec<crate::storage::common::storage::confidential_sender::OperatorAttempt>,
        sqlx::Error,
    > {
        let rows: Vec<OperatorAttemptRow> = sqlx::query_as(&format!(
            "SELECT {OPERATOR_ATTEMPT_COLS} FROM confidential_operator_attempts \
             WHERE status = 'sent' AND ($1::TEXT IS NULL OR mint = $1) ORDER BY id"
        ))
        .bind(mint)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(operator_attempt).collect())
    }

    pub async fn settle_operator_attempt_internal(
        &self,
        id: i64,
        landed_slot: Option<u64>,
    ) -> Result<bool, sqlx::Error> {
        let landed_slot = landed_slot.map(|slot| i64::try_from(slot).unwrap_or(i64::MAX));
        let result = self
            .run_sender_owned(move |conn| {
                Box::pin(async move {
                    sqlx::query(
                        "UPDATE confidential_operator_attempts \
                         SET status = CASE WHEN $2::BIGINT IS NULL THEN 'dead' ELSE 'landed' END, \
                             landed_slot = $2, updated_at = NOW() \
                         WHERE id = $1 AND status = 'sent'",
                    )
                    .bind(id)
                    .bind(landed_slot)
                    .execute(conn)
                    .await
                })
            })
            .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn last_landed_operator_attempt_internal(
        &self,
        mint: &str,
    ) -> Result<
        Option<crate::storage::common::storage::confidential_sender::OperatorAttempt>,
        sqlx::Error,
    > {
        let row: Option<OperatorAttemptRow> = sqlx::query_as(&format!(
            "SELECT {OPERATOR_ATTEMPT_COLS} FROM confidential_operator_attempts \
             WHERE mint = $1 AND status = 'landed' ORDER BY landed_slot DESC, id DESC LIMIT 1"
        ))
        .bind(mint)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(operator_attempt))
    }

    pub async fn last_landed_operator_attempts_internal(
        &self,
    ) -> Result<
        Vec<crate::storage::common::storage::confidential_sender::OperatorAttempt>,
        sqlx::Error,
    > {
        let rows: Vec<OperatorAttemptRow> = sqlx::query_as(&format!(
            "SELECT DISTINCT ON (mint) {OPERATOR_ATTEMPT_COLS} FROM confidential_operator_attempts \
             WHERE status = 'landed' ORDER BY mint, landed_slot DESC, id DESC"
        ))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(operator_attempt).collect())
    }

    pub async fn confidential_pending_inputs_internal(
        &self,
        mint: &str,
        from_slot: u64,
        since: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<crate::storage::common::storage::confidential_sender::PendingInputs, sqlx::Error>
    {
        let deposits: Vec<(i64, TokenAmount, bool)> = sqlx::query_as(
            "SELECT slot, amount, confidential_undecrypted FROM transactions \
             WHERE mint = $1 AND confidential AND transaction_type = 'deposit' AND slot >= $2 \
             ORDER BY slot, id",
        )
        .bind(mint)
        .bind(i64::try_from(from_slot).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        let moves: Vec<TokenAmount> = sqlx::query_scalar(
            "SELECT amount FROM rebalance_requests \
             WHERE mint = $1 AND direction = 'to_confidential' AND status = 'completed' \
               AND ($2::TIMESTAMPTZ IS NULL OR updated_at > $2) ORDER BY id",
        )
        .bind(mint)
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        Ok(
            crate::storage::common::storage::confidential_sender::PendingInputs {
                deposits: deposits
                    .into_iter()
                    .map(|(slot, amount, undecrypted)| {
                        (
                            u64::try_from(slot).unwrap_or(0),
                            (!undecrypted).then(|| amount.value()),
                        )
                    })
                    .collect(),
                moves: moves.into_iter().map(|amount| amount.value()).collect(),
            },
        )
    }

    pub async fn confidential_release_unsettled_internal(
        &self,
        mint: &str,
        except: &[i64],
    ) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM transactions t \
               WHERE t.mint = $1 AND t.confidential AND t.transaction_type = 'withdrawal' \
                 AND t.status IN ('processing', 'pending_remint') AND NOT (t.id = ANY($2)) \
                 AND EXISTS (SELECT 1 FROM pending_release_signatures p \
                             WHERE p.transaction_id = t.id))",
        )
        .bind(mint)
        .bind(except)
        .fetch_one(&self.pool)
        .await
    }
}

#[cfg(test)]
mod password_guard_tests {
    use super::database_url_password_is_blank;

    #[test]
    fn flags_blank_and_missing_password() {
        // Set-but-empty password (blanked template) is flagged.
        assert!(database_url_password_is_blank(
            "postgres://user:@host:5434/indexer"
        ));
        // No password at all is flagged.
        assert!(database_url_password_is_blank(
            "postgres://user@host:5434/indexer"
        ));
        // No userinfo at all is flagged.
        assert!(database_url_password_is_blank(
            "postgres://host:5434/indexer"
        ));
        // A real password is not blank.
        assert!(!database_url_password_is_blank(
            "postgres://user:secret@host:5434/indexer"
        ));
        // A percent-encoded password is a real, non-empty credential.
        assert!(!database_url_password_is_blank(
            "postgres://user:p%40ss@host:5434/indexer"
        ));
        // Unparseable URLs are not flagged; sqlx surfaces the real connect error.
        assert!(!database_url_password_is_blank("not-a-valid-url"));
    }
}
