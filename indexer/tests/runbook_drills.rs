//! Manually-triggered drills that verify the operations runbooks under
//! `docs/runbooks/`. Every drill is `#[ignore]`-flagged so default
//! `cargo test` skips them; trigger explicitly:
//!
//!     cargo test --test runbook_drills -- --ignored --nocapture
//!     cargo test --test runbook_drills -- --ignored --nocapture drill_2
//!
//! Drills are NOT in CI. They exist so a human running through a runbook can
//! verify the diagnostic and recovery commands in it actually work against
//! a real Postgres schema. Each drill prints, in order:
//!
//! 1. Which runbook + section it verifies.
//! 2. The seeded condition.
//! 3. The diagnostic SQL output.
//! 4. The post-recovery state.
//!
//! Use `RUST_LOG=trace cargo test --test runbook_drills -- --ignored` to see
//! tracing output if a drill needs debugging.

use bigdecimal::BigDecimal;
use chrono::Utc;
use private_channel_indexer::{
    storage::{
        common::{
            amount::TokenAmount,
            models::{ChannelFence, DbObservedRelease, DbTransactionBuilder},
        },
        PostgresDb, Storage, TransactionType,
    },
    PostgresConfig,
};
use solana_sdk::{pubkey::Pubkey, signature::Signature};
use sqlx::{PgPool, Row};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

// ── Harness ──────────────────────────────────────────────────────────────────

/// Spin up a fresh Postgres container with the indexer schema applied.
/// The container handle must be kept alive for the duration of the drill.
async fn start_postgres(
) -> Result<(PgPool, Storage, testcontainers::ContainerAsync<Postgres>), Box<dyn std::error::Error>>
{
    let container = Postgres::default()
        .with_db_name("runbook_drills")
        .with_user("postgres")
        .with_password("password")
        .start()
        .await?;
    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432).await?;
    let url = format!("postgres://postgres:password@{host}:{port}/runbook_drills");
    let pool = PgPool::connect(&url).await?;
    let storage = Storage::Postgres(
        PostgresDb::new(&PostgresConfig {
            database_url: url,
            max_connections: 5,
        })
        .await?,
    );
    storage.init_schema().await?;
    Ok((pool, storage, container))
}

/// Insert a withdrawal row directly into the desired state. Bypasses the
/// operator code path: drills verify the runbook against the post-trigger
/// DB shape, so seeding the shape directly is correct.
///
/// `error_message` is descriptive only. The `transactions` table has no
/// such column - the operator surfaces it on the alert webhook payload,
/// not in DB state. The argument exists so caller-side test code reads
/// like the runbook's dispatch table.
async fn seed_withdrawal(
    pool: &PgPool,
    status: &str,
    nonce: i64,
    _error_message: Option<&str>,
) -> Result<i64, sqlx::Error> {
    let row = sqlx::query(
        r#"
        INSERT INTO transactions
            (signature, slot, initiator, recipient, mint, amount,
             transaction_type, status, withdrawal_nonce,
             trace_id, processed_at, created_at, updated_at,
             landed_remint_signature)
        VALUES
            ($1, 100, $2, $3, $4, 1000,
             'withdrawal'::transaction_type,
             $5::transaction_status, $6,
             $7, $8, NOW(), NOW(),
             $9)
        RETURNING id
        "#,
    )
    .bind(Signature::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(status)
    .bind(nonce)
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(Utc::now())
    // A reminted row must carry its landed remint (table CHECK).
    .bind((status == "failed_reminted").then(|| Signature::new_unique().to_string()))
    .fetch_one(pool)
    .await?
    .get::<i64, _>(0);
    Ok(row)
}

/// Insert a deposit row directly. Deposits have no `withdrawal_nonce` (the
/// schema's auto-assign trigger only fires on withdrawals).
async fn seed_deposit(pool: &PgPool, status: &str) -> Result<i64, sqlx::Error> {
    let row = sqlx::query(
        r#"
        INSERT INTO transactions
            (signature, slot, initiator, recipient, mint, amount,
             transaction_type, status, trace_id, processed_at,
             created_at, updated_at)
        VALUES
            ($1, 100, $2, $3, $4, 1000,
             'deposit'::transaction_type,
             $5::transaction_status, $6, NOW(), NOW(), NOW())
        RETURNING id
        "#,
    )
    .bind(Signature::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(status)
    .bind(uuid::Uuid::new_v4().to_string())
    .fetch_one(pool)
    .await?
    .get::<i64, _>(0);
    Ok(row)
}

/// Seed a `failed_reminted` withdrawal row with the supplied remint
/// signatures bound to the `remint_signatures TEXT[]` column. The runbook
/// `withdrawal_failed_reminted.md` Step 1 hard-requires this column to be
/// non-empty for the reconciliation flow to mean anything; the upstream
/// production path enforces that via `set_pending_remint(…)` running
/// before the `FailedReminted` status transition (see
/// `sender/remint.rs::attempt_remint`). Drills bypass that path and seed
/// directly, so they need a helper that mirrors the post-transition
/// shape.
async fn seed_failed_reminted(
    pool: &PgPool,
    nonce: i64,
    remint_sigs: &[&str],
) -> Result<i64, sqlx::Error> {
    let sigs: Vec<String> = remint_sigs.iter().map(|s| s.to_string()).collect();
    let row = sqlx::query(
        r#"
        INSERT INTO transactions
            (signature, slot, initiator, recipient, mint, amount,
             transaction_type, status, withdrawal_nonce,
             remint_signatures, trace_id, processed_at, created_at, updated_at,
             landed_remint_signature)
        VALUES
            ($1, 100, $2, $3, $4, 1000,
             'withdrawal'::transaction_type,
             'failed_reminted'::transaction_status, $5,
             $6, $7, $8, NOW(), NOW(),
             $9)
        RETURNING id
        "#,
    )
    .bind(Signature::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(nonce)
    .bind(&sigs)
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(Utc::now())
    .bind(Signature::new_unique().to_string())
    .fetch_one(pool)
    .await?
    .get::<i64, _>(0);
    Ok(row)
}

/// Convenience: read the status of a row.
async fn status_of(pool: &PgPool, id: i64) -> Result<String, sqlx::Error> {
    let s: String = sqlx::query_scalar("SELECT status::text FROM transactions WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await?;
    Ok(s)
}

/// Convenience: count rows by status.
async fn count_status(pool: &PgPool, status: &str) -> Result<i64, sqlx::Error> {
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE status::text = $1")
        .bind(status)
        .fetch_one(pool)
        .await?;
    Ok(n)
}

/// Print a banner so `--nocapture` output makes it obvious which runbook
/// section a given drill is verifying.
fn drill_header(runbook: &str, section: &str) {
    eprintln!("\n──────────────────────────────────────────────");
    eprintln!("DRILL: docs/runbooks/{runbook}");
    eprintln!("       § {section}");
    eprintln!("──────────────────────────────────────────────");
}

/// Join Rust string-literal line continuations so a contract substring that is
/// contiguous at runtime still matches the source text. A literal wrapped with a
/// trailing `\` drops the newline and the next line's indentation at compile
/// time, so grepping the raw file for the assembled message would miss it.
fn join_continuations(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut rest = src;
    while let Some(idx) = rest.find("\\\n") {
        out.push_str(&rest[..idx]);
        rest = rest[idx + 2..].trim_start_matches([' ', '\t']);
    }
    out.push_str(rest);
    out
}

// ── Drill 1: dispatch table — error_message contracts ───────────────────────
//
// The dispatch table in withdrawal_manual_review.md keys recovery on
// substrings of `error_message`. Those substrings live in the operator
// source. If a contributor changes a string without updating the runbook,
// dispatch silently breaks.
//
// This drill greps the source for each contract substring and fails if any
// one is missing. It does not need Postgres.

#[test]
#[ignore]
fn drill_1_error_message_contracts_present_in_source() {
    drill_header(
        "withdrawal_manual_review.md",
        "Triage — dispatch by error_message",
    );

    // Each entry: (substring the runbook dispatches on, file expected to contain it).
    // Substrings are matched literally, including the unicode em-dash where
    // the source uses it.
    let contracts: &[(&str, &str)] = &[
        // Withdrawal — processor side.
        ("invalid_pubkey", "indexer/src/operator/processor.rs"),
        ("invalid_builder", "indexer/src/operator/processor.rs"),
        ("program_error", "indexer/src/operator/processor.rs"),
        ("mint paused:", "indexer/src/operator/processor.rs"),
        (
            "insufficient escrow balance:",
            "indexer/src/operator/processor.rs",
        ),
        (
            "unsupported withdrawal mint:",
            "indexer/src/operator/processor.rs",
        ),
        (
            "withdrawal mint absent on target chain:",
            "indexer/src/operator/processor.rs",
        ),
        (
            "transfer-hook validation account invalid for mint",
            "indexer/src/operator/processor.rs",
        ),
        (
            "transfer-hook accounts exceed the per-transfer cap",
            "indexer/src/operator/processor.rs",
        ),
        (
            "does not compile with its transfer-hook accounts",
            "indexer/src/operator/processor.rs",
        ),
        (
            "withdrawal pipeline halted after poison-pill",
            "indexer/src/operator/processor.rs",
        ),
        // Withdrawal — sender side.
        ("remint failed:", "indexer/src/operator/sender/remint.rs"),
        (
            "remint idempotency classification unavailable",
            "indexer/src/operator/sender/remint.rs",
        ),
        (
            "no signatures to verify, remint unsafe",
            "indexer/src/operator/sender/transaction.rs",
        ),
        (
            "remint attempt cap reached",
            "indexer/src/operator/sender/remint.rs",
        ),
        (
            "no release is on record for nonce",
            "indexer/src/operator/sender/remint.rs",
        ),
        // Pre-broadcast requeue cap (Path I). The marker text lives in
        // recovery.rs; both escalation sites must keep using it.
        (
            "requeue cap reached before this attempt broadcast",
            "indexer/src/operator/recovery.rs",
        ),
        (
            "{PREBROADCAST_CAP_REACHED}, build/sign failed",
            "indexer/src/operator/sender/transaction.rs",
        ),
        (
            "{PREBROADCAST_CAP_REACHED}, chain state unreadable",
            "indexer/src/operator/sender/transaction.rs",
        ),
        (
            "{PREBROADCAST_CAP_REACHED}, never handed to the sender",
            "indexer/src/operator/processor.rs",
        ),
        // Withdrawal, recovery worker. The signatureless-row verdicts; the
        // proof-gated requeue never reaches manual review, so only the two
        // terminal ones are dispatchable.
        (
            "with no recorded broadcast signature",
            "indexer/src/operator/recovery.rs",
        ),
        (
            "release still unproven after",
            "indexer/src/operator/recovery.rs",
        ),
        (
            "release signature lookup failed:",
            "indexer/src/operator/recovery.rs",
        ),
        (
            "malformed stored release signature",
            "indexer/src/operator/recovery.rs",
        ),
        (
            "no escrow instance configured to verify the release against",
            "indexer/src/operator/recovery.rs",
        ),
        // Deposit — sender side. The processor-side strings (invalid_pubkey,
        // invalid_builder, program_error) are shared with withdrawals via
        // `classify_processor_error` and already covered above.
        (
            "Mint initialization failed",
            "indexer/src/operator/sender/transaction.rs",
        ),
        (
            "Unexpected mint error",
            "indexer/src/operator/sender/transaction.rs",
        ),
        (
            "Confirmation failed - transaction status unknown, unsafe to retry",
            "indexer/src/operator/sender/transaction.rs",
        ),
        // Deposit — sender side, post-JIT ManualReview path.
        // `deposit_manual_review.md` § Path D dispatches on these.
        // Constructed in full inside mint.rs (the caller arm in
        // transaction.rs passes the reason through unchanged) so this
        // drill can grep for the literals in a single source file.
        (
            "Mint instruction failed after JIT: mint_authority mismatch",
            "indexer/src/operator/sender/mint.rs",
        ),
        (
            "Mint instruction failed after JIT: corrupt mint state",
            "indexer/src/operator/sender/mint.rs",
        ),
        (
            "Mint instruction failed after JIT: permanent delegate mismatch",
            "indexer/src/operator/sender/mint.rs",
        ),
        // Deposit — idempotency memo prefix. Anchors `_verify_onchain_mint.md`
        // step 3.
        (
            "private_channel:mint-idempotency:",
            "indexer/src/operator/constants.rs",
        ),
        // Deposit — processor-side allowlist gate (Path F). The runbook
        // dispatches on the user-visible portion of
        // `OperatorError::MintNotAllowed`'s `#[error(...)]` template; if
        // that string is refactored, the triage table desyncs silently.
        (
            "has no allowed status in mint_status_history",
            "indexer/src/error/operator.rs",
        ),
    ];

    // The integration test runs from the indexer crate root.
    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");

    let mut missing: Vec<String> = Vec::new();
    for (substr, path) in contracts {
        let full = workspace_root.join(path);
        let content = join_continuations(
            &std::fs::read_to_string(&full).unwrap_or_else(|e| panic!("read {full:?}: {e}")),
        );
        // Production code only: a test asserting on the text must not satisfy the contract.
        let content = content
            .split("\n#[cfg(test)]\nmod tests")
            .next()
            .unwrap_or_default();
        if content.contains(substr) {
            eprintln!("OK   {path}: {substr:?}");
        } else {
            eprintln!("MISS {path}: {substr:?}");
            missing.push(format!("{path}: {substr:?}"));
        }
    }

    assert!(
        missing.is_empty(),
        "runbook dispatch table contracts missing in source: {missing:#?}"
    );
}

// ── Drill 2: Path A — data error, re-arm collateral, mark trigger Failed ────
//
// Verifies that `withdrawal_manual_review.md § Path A` recovery SQL works:
//   1. Triage query returns rows in the right order (poison row first).
//   2. Mark-failed SQL terminates the trigger row.
//   3. Re-arm SQL flips collateral rows back to `pending`, leaves the
//      trigger row and every held row alone (`id <> ALL(:excluded_ids)`).

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_2_path_a_data_error_recovery() -> Result<(), Box<dyn std::error::Error>> {
    drill_header("withdrawal_manual_review.md", "Path A — data error");

    let (pool, _storage, _pg) = start_postgres().await?;

    // Seed 1 poison row + 4 collateral sweep rows, all in `manual_review`.
    // Poison has the older `updated_at` so it sorts first in the triage
    // query; collateral rows have NULL error_message (the runbook treats
    // empty error_message as the marker for collateral).
    let poison_id = seed_withdrawal(&pool, "manual_review", 1, Some("invalid_pubkey")).await?;

    // Force the poison row's updated_at to be older so it sorts first.
    sqlx::query("UPDATE transactions SET updated_at = NOW() - INTERVAL '1 minute' WHERE id = $1")
        .bind(poison_id)
        .execute(&pool)
        .await?;

    let mut collateral_ids = Vec::new();
    for n in 2..=5 {
        let id = seed_withdrawal(&pool, "manual_review", n, None).await?;
        collateral_ids.push(id);
    }

    // A row an earlier incident left held in `manual_review`: Path C Step 3
    // could not prove its source burn either way, so it must not re-enter
    // the queue. The halt sweep does not restamp `manual_review` rows, so
    // held rows outlive their incident and land in this triage.
    let held_id = seed_withdrawal(&pool, "manual_review", 6, None).await?;

    // ── Triage query (verbatim from runbook) ────────────────────────────
    let rows = sqlx::query(
        r#"
        SELECT id, withdrawal_nonce, updated_at
          FROM transactions
         WHERE transaction_type = 'withdrawal'
           AND status = 'manual_review'
         ORDER BY updated_at ASC
         LIMIT 20
        "#,
    )
    .fetch_all(&pool)
    .await?;
    eprintln!("triage returned {} rows", rows.len());
    let first_id: i64 = rows[0].get("id");
    assert_eq!(
        first_id, poison_id,
        "triage must return poison row first (oldest updated_at)"
    );
    assert_eq!(rows.len(), 6, "all 6 manual_review rows visible");

    // ── Mark trigger as failed (verbatim from runbook step 3) ──────────
    sqlx::query("UPDATE transactions SET status = 'failed', updated_at = NOW() WHERE id = $1")
        .bind(poison_id)
        .execute(&pool)
        .await?;
    assert_eq!(status_of(&pool, poison_id).await?, "failed");

    // ── Re-arm collateral (verbatim from runbook step 4) ───────────────
    // Note: drill seeds collateral with error_message = NULL, so the runbook's
    // `error_message IS NULL` filter applies cleanly. (The DB schema has no
    // error_message column today; the runbook semantics rely on the alert
    // payload, but the recovery SQL itself is column-free for the dispatch.)
    let excluded_ids = [poison_id, held_id];
    let updated = sqlx::query(
        r#"
        UPDATE transactions
           SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
         WHERE transaction_type = 'withdrawal'
           AND status = 'manual_review'
           AND id <> ALL($1)
           AND landed_remint_signature IS NULL
           AND NOT EXISTS (SELECT 1 FROM pending_remint_signatures r
                            WHERE r.transaction_id = transactions.id)
        "#,
    )
    .bind(&excluded_ids[..])
    .execute(&pool)
    .await?;
    assert_eq!(
        updated.rows_affected(),
        4,
        "exactly 4 collateral rows re-armed"
    );

    // ── Post-state assertions ──────────────────────────────────────────
    assert_eq!(count_status(&pool, "manual_review").await?, 1);
    assert_eq!(count_status(&pool, "failed").await?, 1);
    assert_eq!(count_status(&pool, "pending").await?, 4);
    for id in collateral_ids {
        assert_eq!(status_of(&pool, id).await?, "pending");
    }
    assert_eq!(
        status_of(&pool, held_id).await?,
        "manual_review",
        "a held row must survive Path A recovery; re-arming it would release \
         escrowed funds against an unproven burn"
    );

    eprintln!("Path A recovery SQL verified end-to-end; held row not re-armed.");
    Ok(())
}

// ── Drill 3: Path B — stranded, on-chain LANDED → mark Completed ────────────
//
// Verifies the most dangerous Path B branch: when on-chain verification
// reveals the original release actually landed, the runbook says to mark
// the row Completed with the observed signature. This is the path that
// prevents double-credit when remint failure obscures a successful release.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_3_path_b_landed_marks_completed_with_signature(
) -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path B — stranded; on-chain LANDED branch",
    );

    let (pool, _storage, _pg) = start_postgres().await?;

    // Seed: row in manual_review (post-remint-failure), nonce 7. The
    // webhook payload for this row would carry
    // error_message="<orig> | remint failed: <err>".
    let id = seed_withdrawal(&pool, "manual_review", 7, Some("remint failed: timeout")).await?;

    // Drill simulates the operator running `_verify_onchain_release.md`
    // and getting verdict `LANDED <observed_sig>`.
    let observed_sig = Signature::new_unique().to_string();
    eprintln!("simulated on-chain verification: LANDED {observed_sig}");

    // ── Recovery (verbatim from runbook Path B step 1, LANDED branch) ──
    let updated = sqlx::query(
        r#"
        UPDATE transactions
           SET status = 'completed',
               counterpart_signature = $2,
               updated_at = NOW()
         WHERE id = $1
        "#,
    )
    .bind(id)
    .bind(&observed_sig)
    .execute(&pool)
    .await?;
    assert_eq!(updated.rows_affected(), 1);

    // ── Post-state ────────────────────────────────────────────────────
    let row = sqlx::query(
        "SELECT status::text AS status, counterpart_signature FROM transactions WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await?;
    let status: String = row.get("status");
    let cs: Option<String> = row.get("counterpart_signature");
    assert_eq!(status, "completed");
    assert_eq!(cs.as_deref(), Some(observed_sig.as_str()));

    // The unique index on counterpart_signature WHERE NOT NULL must accept this.
    eprintln!("Path B LANDED-branch recovery verified — row marked completed with observed sig.");
    Ok(())
}

// ── Drill 4: Path C, NOT_LANDED - both Step 3 branches ──────────────────────
//
// Step 3 branches on whether the source-side burn landed, and the two
// branches must stay asymmetric:
//
//   (1) Burned, no release -> re-arm to `pending`. The re-arm must preserve
//       `withdrawal_nonce` (the on-chain leaf is keyed on it, so a
//       re-attempt has to hit the same leaf), and the unique-nonce
//       constraint must not block re-arming the same row.
//   (2) Not burned -> terminal, never re-armed. Nothing backs such a row:
//       `build_release_funds` reads mint/recipient/amount/nonce straight
//       off it, and the escrow program cannot verify a burn on another
//       chain, so a re-arm releases escrowed funds against a withdrawal
//       that was never requested.
//
// Both branches sit in one drill so the asymmetry is visible in one place;
// splitting them is how the runbook drifted into re-arming branch (2).

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_4_path_c_not_landed_recovery_flows() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path C - NOT_LANDED (Step 3 branches)",
    );

    let (pool, storage, _pg) = start_postgres().await?;

    // ── (1) Burned, no release -> re-arm to pending ────────────────────
    // Seed: row in manual_review with a specific nonce. Webhook
    // error_message would be e.g. "no signatures to verify — remint unsafe".
    let original_nonce: i64 = 42;
    let id = seed_withdrawal(
        &pool,
        "manual_review",
        original_nonce,
        Some("no signatures to verify — remint unsafe"),
    )
    .await?;

    // Simulated verdict: NOT_LANDED (on-chain confirmed nothing happened).
    eprintln!("simulated on-chain verification: NOT_LANDED");

    // ── Recovery (Path C, NOT_LANDED branch — re-arm to pending) ──────
    let updated =
        sqlx::query("UPDATE transactions SET status = 'pending', updated_at = NOW() WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await?;
    assert_eq!(updated.rows_affected(), 1);

    // ── Post-state: status flipped, nonce preserved ───────────────────
    let row =
        sqlx::query("SELECT status::text AS s, withdrawal_nonce FROM transactions WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    let status: String = row.get("s");
    let nonce: Option<i64> = row.get("withdrawal_nonce");
    assert_eq!(status, "pending");
    assert_eq!(
        nonce,
        Some(original_nonce),
        "nonce must be preserved across re-arm - the bitmap bit is keyed on it"
    );

    // ── Verify the nonce uniqueness constraint still holds ────────────
    // If we tried to insert a second withdrawal with the same nonce, the
    // unique partial index `idx_transactions_withdrawal_nonce_unique`
    // should reject it. The runbook implicitly relies on this — re-arming
    // is safe because no other row can claim the same nonce.
    let dup = sqlx::query(
        r#"
        INSERT INTO transactions
            (signature, slot, initiator, recipient, mint, amount,
             transaction_type, status, withdrawal_nonce,
             trace_id, created_at, updated_at)
        VALUES
            ($1, 100, $2, $3, $4, 1000,
             'withdrawal'::transaction_type,
             'pending'::transaction_status, $5,
             $6, NOW(), NOW())
        "#,
    )
    .bind(Signature::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(Pubkey::new_unique().to_string())
    .bind(original_nonce)
    .bind(uuid::Uuid::new_v4().to_string())
    .execute(&pool)
    .await;
    assert!(
        dup.is_err(),
        "nonce uniqueness must reject a second withdrawal with the same nonce"
    );

    eprintln!("(1) burned branch: re-arm verified; nonce identity preserved.");

    // ── (2) Not burned -> terminal; never re-armed ─────────────────────
    // A withdrawal row whose source burn never finalized has nothing
    // backing it. The runbook marks it `failed`; this pins that the row
    // leaves the executable queue and that the runbook offers no re-arm.
    let unburned_nonce: i64 = 43;
    let unburned_id = seed_withdrawal(
        &pool,
        "manual_review",
        unburned_nonce,
        Some("could not verify release landed ("),
    )
    .await?;
    let sibling_nonce: i64 = 44;
    let sibling_id = seed_withdrawal(&pool, "manual_review", sibling_nonce, None).await?;

    eprintln!("simulated verification: release NOT_LANDED, source burn NOT landed");

    sqlx::query("UPDATE transactions SET status = 'failed', updated_at = NOW() WHERE id = $1")
        .bind(unburned_id)
        .execute(&pool)
        .await?;

    assert_eq!(
        status_of(&pool, unburned_id).await?,
        "failed",
        "not-burned branch must terminalize the row, never re-arm it"
    );
    assert_eq!(
        status_of(&pool, sibling_id).await?,
        "manual_review",
        "terminal SQL must be row-scoped and leave sibling manual_review rows alone"
    );

    // The assertion that carries the branch: the fetcher's own query must
    // not return the row. Driven through the real storage method so a
    // future change to the pending-selection SQL is caught here. The
    // branch-(1) row is the positive control - it was re-armed, so the
    // query must return it, which proves the absence check is not vacuous.
    let queued = storage
        .get_pending_db_transactions(TransactionType::Withdrawal, 100)
        .await?;
    assert!(
        queued.iter().any(|txn| txn.id == id),
        "the re-armed branch-(1) row must be in the fetcher's pending queue"
    );
    assert!(
        !queued.iter().any(|txn| txn.id == unburned_id),
        "a row with no source burn must never re-enter the executable withdrawal queue"
    );

    // The runbook text itself must offer no re-arm in this branch. Scoped
    // to the branch: Paths A, C-burned and G all re-arm legitimately, so a
    // whole-file scan would be meaningless here.
    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let runbook_path = workspace_root.join("docs/runbooks/withdrawal_manual_review.md");
    let runbook = std::fs::read_to_string(&runbook_path)
        .unwrap_or_else(|e| panic!("read {runbook_path:?}: {e}"));
    // Narrow to the Path C section first. A bare search for the bullet
    // would silently follow a `Not burned` bullet added to any earlier
    // path, and pass while Path C itself regressed.
    let section_start = runbook
        .find("\n## Path C ")
        .expect("withdrawal_manual_review.md must contain a Path C section");
    let section_len = runbook[section_start + 1..]
        .find("\n## ")
        .expect("Path C must be followed by another section heading");
    let path_c = &runbook[section_start..section_start + 1 + section_len];
    let branch_start = path_c
        .find("- Not burned")
        .expect("Path C Step 3 must contain a `Not burned` branch");
    let branch_end = path_c[branch_start..]
        .find("\n4. ")
        .expect("the `Not burned` branch must be followed by Step 4");
    let branch = &path_c[branch_start..branch_start + branch_end];
    assert!(
        branch.contains("do not re-arm"),
        "the `Not burned` branch must forbid re-arming; got:\n{branch}"
    );
    assert!(
        !branch.contains("'pending'"),
        "the `Not burned` branch must contain no re-arm SQL; got:\n{branch}"
    );
    // Terminalizing is only safe on a *proven* absence. `solana confirm`
    // returns `not found` both for a burn that never happened and for one
    // the endpoint no longer covers, so an unproven verdict has to escalate
    // rather than mark the row failed - the same fence
    // `sender/remint.rs::coverage_verdict` applies to absent signatures.
    assert!(
        branch.contains("Tier 2"),
        "Step 3 must route an unproven burn verdict to Tier 2 instead of \
         terminalizing a possibly-burned row; got:\n{branch}"
    );
    // Coverage takes both bounds. A ledger floor below the row's slot only
    // proves nothing was pruned; a node that never advanced to that slot
    // returns the same `not found`. Dropping either bound silently restores
    // the misclassification, so pin both.
    let step_3 = &path_c[..branch_start];
    assert!(
        step_3.contains("first-available-block") && step_3.contains("--commitment finalized"),
        "Step 3 must require both coverage bounds (ledger floor below the \
         row's slot AND finalized tip above it); got:\n{step_3}"
    );

    eprintln!("(2) not-burned branch: terminal only on proven absence, unproven escalates.");
    Ok(())
}

// ── Drill 5: pipeline halt sweep ────────────────────────────────────────────
//
// Verifies the bulk sweep used in `withdrawal_manual_review.md § Path A.halting`:
// the operator's `quarantine_active_withdrawals` flips every active
// withdrawal at or above the poison nonce to ManualReview, with one row
// excluded. The poison sits at nonce 1 and every other row is above it, so
// the floor changes nothing here. Drives it via the actual storage method
// (not raw SQL) so a future change to the implementation is caught.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_5_halt_sweep_excludes_poison_only() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path A.halting - quarantine_active_withdrawals semantics",
    );

    let (pool, storage, _pg) = start_postgres().await?;

    // Seed: 1 poison (already manual_review), 3 pending, 2 processing,
    // plus a `completed` row that must NOT be touched (terminal).
    let poison_id = seed_withdrawal(&pool, "manual_review", 1, Some("invalid_pubkey")).await?;
    let mut pending_ids = Vec::new();
    for n in 2..=4 {
        pending_ids.push(seed_withdrawal(&pool, "pending", n, None).await?);
    }
    let mut processing_ids = Vec::new();
    for n in 5..=6 {
        processing_ids.push(seed_withdrawal(&pool, "processing", n, None).await?);
    }
    let completed_id = seed_withdrawal(&pool, "completed", 7, None).await?;

    // Run the actual sweep used by the operator's halt path, with the floor
    // the processor would pass: the poison row's own nonce.
    let affected = storage
        .quarantine_active_withdrawals(Some(poison_id), Some(1))
        .await?;

    // Should affect exactly the 5 pending+processing rows.
    eprintln!("sweep affected {affected} rows");
    assert_eq!(
        affected, 5,
        "sweep must touch exactly Pending+Processing rows other than the poison id"
    );

    // Poison stays as it was, completed untouched, the 5 actives now manual_review.
    assert_eq!(status_of(&pool, poison_id).await?, "manual_review");
    assert_eq!(status_of(&pool, completed_id).await?, "completed");
    for id in pending_ids.iter().chain(processing_ids.iter()) {
        assert_eq!(
            status_of(&pool, *id).await?,
            "manual_review",
            "row {id} should have been swept"
        );
    }

    // Final shape must match what the runbook tells the operator to expect:
    // 6 rows in manual_review (poison + 5 swept), 1 completed.
    assert_eq!(count_status(&pool, "manual_review").await?, 6);
    assert_eq!(count_status(&pool, "pending").await?, 0);
    assert_eq!(count_status(&pool, "processing").await?, 0);
    assert_eq!(count_status(&pool, "completed").await?, 1);

    eprintln!("Halt sweep semantics verified — exclude_id is honored, terminals untouched.");
    Ok(())
}

// ── Drill 6: PendingRemint recovery — terminal statuses do not re-queue ────
//
// The glossary lists `pending_remint` as the only status reloaded by the
// recovery query on operator restart. Path B and Path C recovery actions
// flip rows to `completed` / `failed_reminted` / `manual_review` — those
// must NOT re-enter the remint queue, otherwise a runbook recovery could
// trigger a duplicate remint on the next operator restart.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_6_recovery_query_skips_terminal_statuses() -> Result<(), Box<dyn std::error::Error>>
{
    drill_header("_glossary.md", "PendingRemint recovery contract");

    let (pool, storage, _pg) = start_postgres().await?;

    let deadline = Utc::now() + chrono::Duration::seconds(32);
    let sig = Signature::new_unique().to_string();

    // Seed three rows that all *started* in pending_remint, then were
    // resolved by recovery actions per the runbook.
    let to_completed = seed_withdrawal(&pool, "processing", 100, None).await?;
    storage
        .set_pending_remint(to_completed, vec![sig.clone()], vec![0], deadline, false)
        .await?;
    let to_failed_reminted = seed_withdrawal(&pool, "processing", 101, None).await?;
    storage
        .set_pending_remint(
            to_failed_reminted,
            vec![sig.clone()],
            vec![0],
            deadline,
            false,
        )
        .await?;
    let to_manual_review = seed_withdrawal(&pool, "processing", 102, None).await?;
    storage
        .set_pending_remint(
            to_manual_review,
            vec![sig.clone()],
            vec![0],
            deadline,
            false,
        )
        .await?;
    // Plus one that stays in pending_remint — the only one recovery should return.
    let still_pending = seed_withdrawal(&pool, "processing", 103, None).await?;
    storage
        .set_pending_remint(still_pending, vec![sig.clone()], vec![0], deadline, false)
        .await?;

    // Apply the recovery actions the runbook prescribes.
    sqlx::query("UPDATE transactions SET status='completed', counterpart_signature=$2 WHERE id=$1")
        .bind(to_completed)
        .bind(&sig)
        .execute(&pool)
        .await?;
    sqlx::query(
        "UPDATE transactions SET status='failed_reminted', landed_remint_signature=$2 WHERE id=$1",
    )
    .bind(to_failed_reminted)
    .bind(Signature::new_unique().to_string())
    .execute(&pool)
    .await?;
    sqlx::query("UPDATE transactions SET status='manual_review' WHERE id=$1")
        .bind(to_manual_review)
        .execute(&pool)
        .await?;

    // Recovery query returns only the unresolved row.
    let pending = storage.get_pending_remint_transactions(0, i64::MAX).await?;
    assert_eq!(
        pending.len(),
        1,
        "exactly one PendingRemint row should re-enter the queue on restart"
    );
    assert_eq!(pending[0].id, still_pending);

    eprintln!("Recovery query verified — no re-queue for completed/failed_reminted/manual_review.");
    Ok(())
}

// ── Drill 7: terminal statuses are immune to halt sweep ─────────────────────
//
// The glossary marks `completed`, `failed`, `failed_reminted`, and
// `manual_review` as terminal. The halt sweep must not touch any of them.
// This drill confirms the WHERE clause
// `status IN ('pending', 'processing', 'parked')` is the actual gate.
// Change it to `status NOT IN ('completed', ...)` and the runbook's
// terminality claim breaks.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_7_halt_sweep_does_not_touch_terminals() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "_glossary.md",
        "Terminal statuses (Completed / Failed / FailedReminted / ManualReview)",
    );

    let (pool, storage, _pg) = start_postgres().await?;

    // One row in each terminal status.
    let completed = seed_withdrawal(&pool, "completed", 1, None).await?;
    let failed = seed_withdrawal(&pool, "failed", 2, None).await?;
    let failed_reminted = seed_withdrawal(&pool, "failed_reminted", 3, None).await?;
    let manual_review = seed_withdrawal(&pool, "manual_review", 4, None).await?;
    // Plus one active row so the sweep has *something* to do.
    let active = seed_withdrawal(&pool, "pending", 5, None).await?;

    let affected = storage.quarantine_active_withdrawals(None, None).await?;
    assert_eq!(
        affected, 1,
        "sweep should only touch the one Pending row; terminals are immune"
    );

    assert_eq!(status_of(&pool, completed).await?, "completed");
    assert_eq!(status_of(&pool, failed).await?, "failed");
    assert_eq!(status_of(&pool, failed_reminted).await?, "failed_reminted");
    assert_eq!(
        status_of(&pool, manual_review).await?,
        "manual_review",
        "manual_review row should not double-flip"
    );
    assert_eq!(status_of(&pool, active).await?, "manual_review");

    eprintln!("Terminal-status immunity to sweep verified.");
    Ok(())
}

// ── Drill 8: webhook contract — alertable set matches README dispatch ───────
//
// The README dispatches alerts on three webhook statuses: `failed`,
// `failed_reminted`, `manual_review`. The glossary makes the same claim.
// Both depend on `db_transaction_writer.rs::is_alertable`. This drill
// pins the contract by reading the source — drift in either direction
// (adding an unalerted terminal, or alerting on a non-terminal) breaks
// the runbook dispatch.

#[test]
#[ignore]
fn drill_8_alertable_set_matches_runbook_dispatch() {
    drill_header("README.md", "Alert dispatch table — alertable status set");

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let writer = workspace_root.join("indexer/src/operator/db_transaction_writer.rs");
    let src = std::fs::read_to_string(&writer).expect("read db_transaction_writer.rs");

    // Locate the `is_alertable` match block.
    let start = src
        .find("let is_alertable = matches!(")
        .expect("is_alertable definition not found — runbook dispatch may be stale");
    let end = src[start..]
        .find(");")
        .expect("malformed is_alertable block")
        + start;
    let block = &src[start..end];
    eprintln!("is_alertable block:\n{block}");

    // Each runbook-claimed alertable status must appear in the match block.
    for variant in [
        "TransactionStatus::Failed",
        "TransactionStatus::FailedReminted",
        "TransactionStatus::ManualReview",
    ] {
        assert!(
            block.contains(variant),
            "runbook claims {variant} fires webhook but is_alertable does not list it"
        );
    }

    // Conversely: any non-terminal that is_alertable lists would be a
    // surprise to the runbook. Pin the count of variants in the match.
    let variant_count = block.matches("TransactionStatus::").count();
    assert_eq!(
        variant_count, 3,
        "is_alertable lists {variant_count} variants; runbook README + glossary expect exactly 3 \
         (Failed, FailedReminted, ManualReview). Update both if this changes."
    );

    eprintln!("Webhook alertable-set contract verified against runbook dispatch.");
}

// ── Drill 9: Path B recovery — counterpart_signature uniqueness fence ──────
//
// The schema has a unique partial index on counterpart_signature where it is
// not null (`idx_transactions_counterpart_signature`, `db.rs::init_schema`).
// This is a safety fence: if an operator running Path B's "mark Completed
// with the observed signature" recovery somehow misidentifies which row the
// on-chain action belonged to, the UPDATE must fail rather than silently
// attaching the same signature to two rows.
//
// Two sub-scenarios:
//   (a) Idempotent re-run — a recovery executed twice with the same sig
//       on the same row succeeds (no-op effect).
//   (b) Cross-row collision — the sig is already attached to a *different*
//       row; the UPDATE must be rejected.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_9_path_b_signature_uniqueness_fence() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path B — counterpart_signature uniqueness fence (safety)",
    );

    let (pool, _storage, _pg) = start_postgres().await?;

    // ── Sub-scenario (a): idempotent re-run ───────────────────────────
    let id_a = seed_withdrawal(&pool, "manual_review", 100, Some("remint failed: x")).await?;
    let sig = Signature::new_unique().to_string();

    // First recovery: attach sig.
    sqlx::query(
        "UPDATE transactions SET status='completed', counterpart_signature=$2, updated_at=NOW()
          WHERE id=$1",
    )
    .bind(id_a)
    .bind(&sig)
    .execute(&pool)
    .await?;
    assert_eq!(status_of(&pool, id_a).await?, "completed");

    // Second recovery on the same row with the same sig: must succeed (idempotent).
    let rerun = sqlx::query(
        "UPDATE transactions SET status='completed', counterpart_signature=$2, updated_at=NOW()
          WHERE id=$1",
    )
    .bind(id_a)
    .bind(&sig)
    .execute(&pool)
    .await;
    assert!(
        rerun.is_ok(),
        "idempotent re-run of Path B recovery must succeed; got {rerun:?}"
    );
    eprintln!("(a) idempotent Path B re-run: ok");

    // ── Sub-scenario (b): cross-row collision ─────────────────────────
    // Seed a second row in manual_review (a different incident).
    let id_b = seed_withdrawal(&pool, "manual_review", 101, Some("remint failed: y")).await?;

    // Operator runs Path B on row B but supplies the SAME signature already
    // attached to row A. This would silently double-credit if not rejected;
    // the schema must reject it.
    let bad = sqlx::query(
        "UPDATE transactions SET status='completed', counterpart_signature=$2, updated_at=NOW()
          WHERE id=$1",
    )
    .bind(id_b)
    .bind(&sig)
    .execute(&pool)
    .await;
    assert!(
        bad.is_err(),
        "cross-row counterpart_signature collision must be rejected by unique index"
    );
    eprintln!(
        "(b) cross-row Path B with conflicting sig rejected: {}",
        bad.err().unwrap()
    );

    // Row B must still be in manual_review (UPDATE rolled back).
    assert_eq!(status_of(&pool, id_b).await?, "manual_review");

    eprintln!("Path B signature uniqueness fence verified.");
    Ok(())
}

// ── Drill 10: deposit_failed.md recovery flows ──────────────────────────────
//
// Walks both LANDED and NOT_LANDED branches of `deposit_failed.md § Step 2`.
// Deposits use the same SQL shape as withdrawals (mark Completed with sig /
// re-arm to Pending) but no nonce identity to preserve.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_10_deposit_failed_recovery_flows() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "deposit_failed.md",
        "Step 2 — branch on verdict (LANDED / NOT_LANDED)",
    );

    let (pool, _storage, _pg) = start_postgres().await?;

    // ── LANDED branch ──────────────────────────────────────────────────
    let landed_id = seed_deposit(&pool, "failed").await?;
    let observed_sig = Signature::new_unique().to_string();
    eprintln!("LANDED branch: simulated verdict {observed_sig}");

    sqlx::query(
        "UPDATE transactions SET status='completed', counterpart_signature=$2, updated_at=NOW()
          WHERE id=$1",
    )
    .bind(landed_id)
    .bind(&observed_sig)
    .execute(&pool)
    .await?;
    assert_eq!(status_of(&pool, landed_id).await?, "completed");
    let cs: Option<String> =
        sqlx::query_scalar("SELECT counterpart_signature FROM transactions WHERE id=$1")
            .bind(landed_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(cs.as_deref(), Some(observed_sig.as_str()));

    // ── NOT_LANDED branch — re-arm to pending ─────────────────────────
    let not_landed_id = seed_deposit(&pool, "failed").await?;
    eprintln!("NOT_LANDED branch: re-arming");
    sqlx::query(
        "UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
          WHERE id = $1",
    )
    .bind(not_landed_id)
    .execute(&pool)
    .await?;
    assert_eq!(status_of(&pool, not_landed_id).await?, "pending");

    // Deposits have no nonce, so no nonce-uniqueness contract to verify here
    // (unlike withdrawals — see drill_4). Two pending deposits coexist freely.
    let _other = seed_deposit(&pool, "pending").await?;

    // ── deposit_manual_review.md — Path A (mark failed) ───────────────
    let mr_id = seed_deposit(&pool, "manual_review").await?;
    sqlx::query("UPDATE transactions SET status='failed', updated_at=NOW() WHERE id=$1")
        .bind(mr_id)
        .execute(&pool)
        .await?;
    assert_eq!(status_of(&pool, mr_id).await?, "failed");

    eprintln!("Deposit recovery flows verified end-to-end.");
    Ok(())
}

// ── Drill 14: deposit_manual_review.md § Path D recovery flows ─────────────
//
// `deposit_manual_review.md` § Path D documents recovery for the
// sender-side post-JIT ManualReview path. This drill pins:
//
//   1. The two new error_message substrings exist in mint.rs (also
//      covered by drill_1 globally; re-asserted here so the drill is
//      self-contained for an operator running it ad-hoc).
//   2. The idempotency memo prefix is still anchored: resync and
//      `_verify_onchain_mint.md` search for it. The re-arm to `pending`
//      itself is guarded by the row's write-ahead journal, which a
//      `manual_review` row keeps and the pre-mint gate re-checks.
//   3. Recovery SQL flips `manual_review` → `pending` for the trigger
//      row only; collateral and terminal rows are untouched.
//   4. Recovery SQL is targeted by `id`, not by `error_message` — pins
//      that drill_14's contract is fungible across the two new
//      runbook substrings (and any future ones in the same Path D
//      table).
//   5. Webhook alertability is structurally guaranteed by drill_8 —
//      this drill only narrates the dependency for the on-call reader.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_14_deposit_manual_review_post_jit_recovery_flows(
) -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "deposit_manual_review.md",
        "Path D — sender-side post-JIT failure",
    );

    // ── Step 1: source contract presence ──────────────────────────────
    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    for substr in [
        "Mint instruction failed after JIT: mint_authority mismatch",
        "Mint instruction failed after JIT: corrupt mint state",
        "Mint instruction failed after JIT: permanent delegate mismatch",
    ] {
        let path = workspace_root.join("indexer/src/operator/sender/mint.rs");
        let content =
            std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path:?}: {e}"));
        assert!(
            content.contains(substr),
            "Path D dispatch substring missing from mint.rs: {substr:?}",
        );
        eprintln!("OK   mint.rs: {substr:?}");
    }

    // ── Step 2: idempotency memo prefix anchored ──────────────────────
    let constants_path = workspace_root.join("indexer/src/operator/constants.rs");
    let constants_content = std::fs::read_to_string(&constants_path)
        .unwrap_or_else(|e| panic!("read {constants_path:?}: {e}"));
    assert!(
        constants_content.contains("private_channel:mint-idempotency:"),
        "idempotency memo prefix must remain anchored: resync and the \
         verify-on-chain procedure search for it",
    );
    eprintln!("OK   constants.rs: idempotency memo prefix anchored");

    // ── Steps 3 + 4: recovery SQL is structural and targeted by id ────
    let (pool, _storage, _pg) = start_postgres().await?;

    // Seed three deposits: trigger (manual_review), collateral
    // (pending), terminal (completed). The Path D re-arm SQL must
    // touch only the trigger row.
    let trigger_id = seed_deposit(&pool, "manual_review").await?;
    let collateral_id = seed_deposit(&pool, "pending").await?;
    let terminal_id = seed_deposit(&pool, "completed").await?;

    sqlx::query(
        "UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
          WHERE id = $1",
    )
    .bind(trigger_id)
    .execute(&pool)
    .await?;

    assert_eq!(
        status_of(&pool, trigger_id).await?,
        "pending",
        "Path D re-arm must flip the trigger row to pending"
    );
    assert_eq!(
        status_of(&pool, collateral_id).await?,
        "pending",
        "collateral row must be untouched by Path D re-arm"
    );
    assert_eq!(
        status_of(&pool, terminal_id).await?,
        "completed",
        "terminal row must be untouched by Path D re-arm"
    );

    // Repeat the re-arm against a different ManualReview row — the SQL
    // is fungible across error_message values (Path D's two
    // substrings, and the processor-side ManualReview substrings from
    // Paths A/B/C). This catches a future "smart" runbook edit that
    // adds a `WHERE error_message LIKE …` clause and breaks
    // fungibility with drill_10.
    let other_mr_id = seed_deposit(&pool, "manual_review").await?;
    sqlx::query(
        "UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
          WHERE id = $1",
    )
    .bind(other_mr_id)
    .execute(&pool)
    .await?;
    assert_eq!(
        status_of(&pool, other_mr_id).await?,
        "pending",
        "re-arm must work regardless of which ManualReview substring was the trigger"
    );

    // ── Step 5: webhook alertability cross-reference ─────────────────
    eprintln!(
        "Webhook alertability for ManualReview is pinned structurally by drill_8 — \
         drill_14 does not re-test that contract."
    );

    eprintln!("Path D recovery flows verified end-to-end.");
    Ok(())
}

// ── Drill 17: deposit_manual_review.md § Path F recovery flows ─────────────
//
// `deposit_manual_review.md` § Path F documents recovery for the
// processor-side allowlist gate (`assert_mint_allowed_at_slot` rejects a
// deposit whose mint was not in `allowed` status at the deposit's slot).
// This drill pins:
//
//   1. The dispatch substring exists in source — `OperatorError::MintNotAllowed`'s
//      `#[error(...)]` template lives in `error/operator.rs`, and is also
//      anchored globally by drill_1.
//   2. The classifier routes `MintNotAllowed` to a quarantine reason of
//      `mint_not_allowed`, and the call to `assert_mint_allowed_at_slot`
//      is still wired into `process_deposit_funds`. A future refactor
//      that drops either of these breaks Path F silently.
//   3. Path F recovery SQL: 3a re-arms to `pending`; 3b `DELETE`s the
//      row (the orphan reconciliation query has no status filter, so
//      DELETE is the only way to silence it). Both are id-targeted and
//      leave unrelated rows alone.
//   4. The reconciliation cross-signal contract — the runbook references
//      the orphan alert and reconciliation actually runs the
//      orphan-mint check.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_17_deposit_manual_review_allowlist_gate_recovery_flows(
) -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "deposit_manual_review.md",
        "Path F — processor-side allowlist gate",
    );

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");

    // ── Step 1: dispatch substring + variant present in operator.rs ──
    let operator_err_path = workspace_root.join("indexer/src/error/operator.rs");
    let operator_err = std::fs::read_to_string(&operator_err_path)
        .unwrap_or_else(|e| panic!("read {operator_err_path:?}: {e}"));
    assert!(
        operator_err.contains("MintNotAllowed"),
        "Path F depends on OperatorError::MintNotAllowed — variant missing from operator.rs",
    );
    assert!(
        operator_err.contains("has no allowed status in mint_status_history"),
        "Path F triage dispatches on this substring — missing from operator.rs",
    );
    eprintln!("OK   error/operator.rs: MintNotAllowed + dispatch substring");

    // ── Step 2: classifier label + processor wiring ──────────────────
    let processor_path = workspace_root.join("indexer/src/operator/processor.rs");
    let processor = std::fs::read_to_string(&processor_path)
        .unwrap_or_else(|e| panic!("read {processor_path:?}: {e}"));
    assert!(
        processor.contains("mint_not_allowed"),
        "Classifier must label MintNotAllowed quarantines as \"mint_not_allowed\" — \
         drives the OPERATOR_TRANSACTION_QUARANTINED metric the runbook references",
    );
    assert!(
        processor.contains("assert_mint_allowed_at_slot"),
        "process_deposit_funds must call assert_mint_allowed_at_slot — Path F's \
         entire trigger surface depends on this gate firing before the sender path",
    );
    eprintln!("OK   processor.rs: \"mint_not_allowed\" label + assert_mint_allowed_at_slot call");

    // ── Step 3: cross-signal contract with reconciliation ────────────
    // Path F's recovery for the terminal branch tells the on-call that
    // the reconciliation orphan check is the same incident — so the
    // runbook must reference that check, and reconciliation must
    // actually run the orphan-row check. Anchor each side concretely.
    let reconciliation_path = workspace_root.join("indexer/src/operator/reconciliation.rs");
    let reconciliation = std::fs::read_to_string(&reconciliation_path)
        .unwrap_or_else(|e| panic!("read {reconciliation_path:?}: {e}"));
    assert!(
        reconciliation.contains("check_orphan_deposit_rows"),
        "Reconciliation must run `check_orphan_deposit_rows` — the orphan \
         alert Path F's recovery refers to",
    );
    let runbook_path = workspace_root.join("docs/runbooks/deposit_manual_review.md");
    let runbook = std::fs::read_to_string(&runbook_path)
        .unwrap_or_else(|e| panic!("read {runbook_path:?}: {e}"));
    // Match the common stem so the assertion survives minor wording
    // tweaks ("orphan alert" / "orphan check" / "orphan log") — what we
    // anchor is the existence of the cross-link, not its exact phrasing.
    assert!(
        runbook.contains("reconciliation orphan"),
        "deposit_manual_review.md Path F must reference the reconciliation \
         orphan check — without it, on-call triages the same incident twice",
    );
    eprintln!("OK   reconciliation.rs + runbook: orphan-alert cross-link");

    // ── Step 4: recovery SQL fungibility (3a re-arm, 3b mark-failed) ─
    let (pool, _storage, _pg) = start_postgres().await?;

    // Three deposits: one for each sub-branch we exercise, plus a
    // terminal control to confirm the recovery SQL is targeted by id
    // and never sweeps unrelated rows.
    let branch_3a_id = seed_deposit(&pool, "manual_review").await?;
    let branch_3b_id = seed_deposit(&pool, "manual_review").await?;
    let control_id = seed_deposit(&pool, "completed").await?;

    // 3a — indexer-gap branch: after the operator backfills `mints` AND
    // `mint_status_history` (the slot-aware gate reads the latter), re-arm
    // the row to `pending`. SQL must be id-targeted and not reference
    // `error_message` (drill_14's fungibility contract).
    sqlx::query(
        "UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
          WHERE id = $1",
    )
    .bind(branch_3a_id)
    .execute(&pool)
    .await?;
    assert_eq!(
        status_of(&pool, branch_3a_id).await?,
        "pending",
        "Path F branch 3a re-arm must flip manual_review → pending",
    );

    // 3b — not-allowlisted branch: DELETE the row (the orphan
    // reconciliation query has no status filter, so leaving a `failed`
    // row in place would keep firing the orphan alert forever — the
    // runbook prescribes DELETE for noise reduction after refund is
    // coordinated out-of-band).
    let rows_deleted = sqlx::query("DELETE FROM transactions WHERE id=$1")
        .bind(branch_3b_id)
        .execute(&pool)
        .await?
        .rows_affected();
    assert_eq!(
        rows_deleted, 1,
        "Path F branch 3b must DELETE exactly the trigger row"
    );
    let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE id=$1")
        .bind(branch_3b_id)
        .fetch_one(&pool)
        .await?;
    assert_eq!(exists, 0, "Path F branch 3b row must be gone after DELETE");

    // Control: a completed row must be untouched by either recovery —
    // and specifically not swept by the 3b DELETE.
    assert_eq!(
        status_of(&pool, control_id).await?,
        "completed",
        "unrelated terminal rows must be untouched by Path F recovery",
    );

    // 3c — foreign-instance branch: documented as escalate-only, no
    // recovery SQL. The contract here is the absence of any mutating
    // SQL after the Step 3c heading; mirror drill_13's "no mutating
    // SQL" check rather than execute anything against the pool.
    let step_3c_idx = runbook
        .find("Step 3c")
        .expect("Path F Step 3c heading must exist");
    let step_3c_section = &runbook[step_3c_idx..];
    // Step 3c is a `####` heading and ends at whichever heading comes next,
    // today `### Path G`. Matching only "\n## " runs straight past that and
    // swallows Path G's own recovery SQL, so take the nearest of all three
    // depths rather than assuming which one follows.
    let rest = &step_3c_section[1..];
    let next_section_idx = [
        rest.find("\n## "),
        rest.find("\n### "),
        rest.find("\n#### "),
    ]
    .into_iter()
    .flatten()
    .min()
    .map(|i| i + 1)
    .unwrap_or(step_3c_section.len());
    let step_3c_body = &step_3c_section[..next_section_idx];
    assert!(
        !step_3c_body.contains("UPDATE transactions")
            && !step_3c_body.contains("INSERT INTO")
            && !step_3c_body.contains("DELETE FROM"),
        "Path F Step 3c (foreign-instance) must contain no mutating SQL — \
         escalate-only per the runbook",
    );
    eprintln!("OK   Step 3c body contains no mutating SQL");

    eprintln!("Path F recovery flows verified end-to-end.");
    Ok(())
}

// ── Drill 11: program_type label contract ───────────────────────────────────
//
// The README + glossary tell operators to filter metrics by
// `program_type="withdraw"` for withdrawals and `program_type="escrow"` for
// deposits (not "deposit" — easy to get wrong). Pin the source.

#[test]
#[ignore]
fn drill_11_program_type_labels_match_runbooks() {
    drill_header("_glossary.md", "Metrics — program_type label values");

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let cfg = workspace_root.join("indexer/src/config.rs");
    let src = std::fs::read_to_string(&cfg).expect("read config.rs");

    // Locate `as_label` and confirm the two arms emit the expected strings.
    let start = src.find("fn as_label(").expect("as_label not found");
    let end = src[start..]
        .find('}')
        .map(|i| start + i + 1)
        .expect("malformed");
    let block = &src[start..end];
    eprintln!("as_label block:\n{block}");

    assert!(
        block.contains("ProgramType::Escrow => \"escrow\""),
        "deposit operator's program_type label must be \"escrow\" \
         (runbooks reference it explicitly; \"deposit\" would silently miss)"
    );
    assert!(
        block.contains("ProgramType::Withdraw => \"withdraw\""),
        "withdrawal operator's program_type label must be \"withdraw\""
    );

    eprintln!("program_type label contract verified.");
}

// ── Drill 12: withdrawal_failed.md recovery flows ───────────────────────────
//
// `withdrawal_failed.md` covers the rare case of a withdrawal row reaching
// the terminal `failed` status (per `_glossary.md:14-22`, this normally
// only happens for deposits, withdrawals go through `pending_remint`).
// The runbook routes by the on-chain release verdict from
// `_verify_onchain_release.md`. This drill walks each branch:
//
//   - LANDED  → mark Completed with the observed signature (code-defect
//                path: the row should never have been `failed`).
//   - NOT_LANDED → `failed` is terminal; the runbook says "Do not re-arm".
//   - AMBIGUOUS  → no SQL; escalate Tier 2.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_12_withdrawal_failed_recovery_flows() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_failed.md",
        "Step 2 — branch on verdict (LANDED / NOT_LANDED / AMBIGUOUS)",
    );

    let (pool, _storage, _pg) = start_postgres().await?;

    // ── (1) LANDED branch — mark Completed with observed sig ──────────────
    // The runbook's recovery query at `withdrawal_failed.md:30-35`. Verifies
    // the SQL still parses against the schema and produces the documented
    // end-state on a `failed` starting state.
    let nonce_a: i64 = 200;
    let id_a = seed_withdrawal(
        &pool,
        "failed",
        nonce_a,
        Some("misrouted to send_fatal_error"),
    )
    .await?;
    let observed_sig = Signature::new_unique().to_string();
    eprintln!("(1) LANDED branch: simulated verdict {observed_sig}");

    let updated = sqlx::query(
        "UPDATE transactions SET status='completed', counterpart_signature=$2, updated_at=NOW()
          WHERE id=$1",
    )
    .bind(id_a)
    .bind(&observed_sig)
    .execute(&pool)
    .await?;
    assert_eq!(updated.rows_affected(), 1);

    let row = sqlx::query(
        "SELECT status::text AS s, counterpart_signature, withdrawal_nonce
           FROM transactions WHERE id=$1",
    )
    .bind(id_a)
    .fetch_one(&pool)
    .await?;
    assert_eq!(row.get::<String, _>("s"), "completed");
    assert_eq!(
        row.get::<Option<String>, _>("counterpart_signature")
            .as_deref(),
        Some(observed_sig.as_str())
    );
    assert_eq!(
        row.get::<Option<i64>, _>("withdrawal_nonce"),
        Some(nonce_a),
        "nonce must be preserved - the bitmap bit is keyed on it"
    );

    // ── (2) Cross-row signature uniqueness fence ──────────────────────────
    // Mirrors drill_9 sub-(b), starting state `failed` instead of
    // `manual_review`. Pins that the same double-credit fence active on
    // manual_review recovery also fires for `failed` recovery — a future
    // schema change that scoped the unique partial index to specific
    // statuses would fail this assertion.
    let id_b = seed_withdrawal(&pool, "failed", 201, Some("second incident")).await?;
    let bad = sqlx::query(
        "UPDATE transactions SET status='completed', counterpart_signature=$2, updated_at=NOW()
          WHERE id=$1",
    )
    .bind(id_b)
    .bind(&observed_sig) // collision with row A
    .execute(&pool)
    .await;
    assert!(
        bad.is_err(),
        "cross-row counterpart_signature collision must be rejected by unique index"
    );
    assert_eq!(
        status_of(&pool, id_b).await?,
        "failed",
        "row B must remain `failed` after rejected UPDATE"
    );
    eprintln!("(2) cross-row sig fence active on `failed` recovery: ok");

    // ── (3) NOT_LANDED branch — `failed` is terminal ──────────────────────
    // The runbook says: "Do not re-arm a `failed` row - the status is
    // terminal by contract." Pin via two complementary checks.
    //
    // (3a) Markdown scan: `withdrawal_failed.md` does not contain a
    //      `failed → pending` UPDATE. Direct test of the runbook itself.
    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let runbook = workspace_root.join("docs/runbooks/withdrawal_failed.md");
    let runbook_text = std::fs::read_to_string(&runbook).expect("read withdrawal_failed.md");
    assert!(
        !runbook_text.contains("status = 'pending'") && !runbook_text.contains("status='pending'"),
        "withdrawal_failed.md must not contain a `failed → pending` UPDATE — \
         the runbook's terminal-status contract would be silently violated"
    );

    // (3b) Code grep: no operator code path re-arms a `failed` row to
    //      `pending` via *literal* SQL. Note: the operator uses sqlx
    //      parameterised queries, so this tripwire only catches literal-
    //      SQL violations (rare in this codebase). The primary defense is
    //      sub-3a (markdown scan); 3b is defense-in-depth for the case
    //      where someone bypasses the storage abstraction with raw SQL.
    let operator_dir = workspace_root.join("indexer/src/operator");
    let mut violations: Vec<String> = Vec::new();
    for entry in walkdir(&operator_dir) {
        if entry.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let src = match std::fs::read_to_string(&entry) {
            Ok(s) => s,
            Err(_) => continue,
        };
        // Look for any UPDATE that mentions both status='failed' as a
        // selector and status='pending' as a setter in close proximity.
        // The substring search is conservative — it matches the SQL
        // shape the operator code would have to use to violate the
        // contract.
        let mentions_failed = src.contains("status='failed'") || src.contains("status = 'failed'");
        let flips_to_pending =
            src.contains("SET status='pending'") || src.contains("SET status = 'pending'");
        if mentions_failed && flips_to_pending {
            violations.push(entry.display().to_string());
        }
    }
    assert!(
        violations.is_empty(),
        "operator code must not re-arm `failed` rows to `pending`; found in: {violations:?}"
    );
    eprintln!("(3) NOT_LANDED branch terminal contract verified (markdown + code grep)");

    // ── (4) AMBIGUOUS branch — no SQL, escalate Tier 2 ────────────────────
    // Pin via markdown scan: the AMBIGUOUS paragraph contains no SQL and
    // contains the word "Escalate".
    let ambiguous_idx = runbook_text
        .find("`AMBIGUOUS`")
        .expect("withdrawal_failed.md must mention AMBIGUOUS verdict");
    let ambiguous_para =
        &runbook_text[ambiguous_idx..ambiguous_idx + 200.min(runbook_text.len() - ambiguous_idx)];
    assert!(
        ambiguous_para.contains("Escalate") || ambiguous_para.contains("escalate"),
        "AMBIGUOUS branch must escalate; got:\n{ambiguous_para}"
    );
    assert!(
        !ambiguous_para.contains("UPDATE"),
        "AMBIGUOUS branch must contain no SQL; got:\n{ambiguous_para}"
    );
    eprintln!("(4) AMBIGUOUS branch: escalate, no SQL — verified");

    eprintln!("withdrawal_failed.md recovery flows verified end-to-end.");
    Ok(())
}

// ── Drill 13: withdrawal_failed_reminted.md reconciliation contract ─────────
//
// `withdrawal_failed_reminted.md` is a SUCCESS-OUTCOME runbook — the
// original withdrawal failed on Solana, then the channel-side remint
// succeeded, and no funds are stranded. The reconciliation is read-only:
// confirm the remint signature on-chain, confirm the original release did
// NOT land, close the alert. The runbook contains zero recovery SQL.
//
// This drill pins:
//   (1) the upstream production path that writes `remint_signatures`
//       before the FailedReminted transition,
//   (2) the Step 1 query shape,
//   (3) the read-only contract — no mutating SQL in the runbook,
//   (4) the double-credit fence — if release LANDED, escalate, do not
//       silently mark Completed,
//   (5) the webhook ↔ DB naming asymmetry: webhook payload uses
//       `remint_signature` (singular), DB column is `remint_signatures`
//       (plural array). Per `_glossary.md:35`.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_13_withdrawal_failed_reminted_reconcile() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_failed_reminted.md",
        "Reconciliation contract (read-only) + double-credit fence",
    );

    let (pool, _storage, _pg) = start_postgres().await?;

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");

    // ── (1) Production code path: FailedReminted preceded by remint_signatures ─
    // The runbook's Step 1 hard-requires non-empty `remint_signatures`. The
    // schema does NOT enforce this (no CHECK constraint); the upstream
    // operator code does, and it does so across two files (deliberately
    // decoupled — signatures are stashed during the original send so a
    // restart between send and confirmation can recover). Pin both legs:
    //
    //   (1a) sender/transaction.rs calls `set_pending_remint(tx_id, sigs, …)`
    //        — this is the persistence call site; runs BEFORE any
    //        FailedReminted transition.
    //   (1b) sender/remint.rs is the only file that writes the
    //        FailedReminted status — confirms the transition has a single
    //        source we can reason about.
    //   (1c) the storage layer's set_pending_remint binds the
    //        `remint_signatures` column — runbook Step 1's column lookup
    //        will find what was written.
    let tx_src = workspace_root.join("indexer/src/operator/sender/transaction.rs");
    let tx_text = std::fs::read_to_string(&tx_src).expect("read sender/transaction.rs");
    assert!(
        tx_text.contains(".set_pending_remint(") || tx_text.contains("set_pending_remint("),
        "(1a) sender/transaction.rs must call set_pending_remint(…) to stash \
         remint signatures before any FailedReminted transition"
    );

    let remint_src = workspace_root.join("indexer/src/operator/sender/remint.rs");
    let remint_text = std::fs::read_to_string(&remint_src).expect("read sender/remint.rs");
    assert!(
        remint_text.contains("TransactionStatus::FailedReminted"),
        "(1b) sender/remint.rs must contain the FailedReminted status transition"
    );

    let storage_src = workspace_root.join("indexer/src/storage/postgres/db.rs");
    let storage_text = std::fs::read_to_string(&storage_src).expect("read db.rs");
    let spr_idx = storage_text
        .find("fn set_pending_remint")
        .expect("(1c) db.rs must define set_pending_remint");
    let spr_window = &storage_text[spr_idx..(spr_idx + 1500).min(storage_text.len())];
    assert!(
        spr_window.contains("remint_signatures"),
        "(1c) db.rs::set_pending_remint must bind the `remint_signatures` column"
    );
    eprintln!("(1) FailedReminted ↔ remint_signatures persistence pinned across both files: ok");

    // ── (2) Step 1 query shape works on a well-formed seeded row ──────────
    // Seeds with two signatures (mirrors retry-attempt array shape). Runs
    // the implicit query backing Step 1: read the column, expect an array
    // of length ≥ 1.
    let sig1 = Signature::new_unique().to_string();
    let sig2 = Signature::new_unique().to_string();
    let id = seed_failed_reminted(&pool, 300, &[&sig1, &sig2]).await?;

    let stored_sigs: Vec<String> =
        sqlx::query_scalar("SELECT remint_signatures FROM transactions WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await?;
    assert!(
        !stored_sigs.is_empty(),
        "seeded failed_reminted row must have non-empty remint_signatures"
    );
    assert_eq!(stored_sigs.len(), 2);
    eprintln!(
        "(2) Step 1 query returned {} remint signatures: {:?}",
        stored_sigs.len(),
        stored_sigs
    );

    // ── (3) Read-only contract — no mutating SQL in the runbook ───────────
    // The whole runbook is "verify and close". A future edit that sneaks in
    // an UPDATE/INSERT/DELETE on the row's status would silently shift the
    // contract. Markdown scan: zero mutating SQL keywords.
    let runbook = workspace_root.join("docs/runbooks/withdrawal_failed_reminted.md");
    let runbook_text =
        std::fs::read_to_string(&runbook).expect("read withdrawal_failed_reminted.md");
    for keyword in &["UPDATE transactions", "INSERT INTO", "DELETE FROM"] {
        assert!(
            !runbook_text.contains(keyword),
            "withdrawal_failed_reminted.md must not contain `{keyword}` — \
             the runbook is read-only by design (success-outcome reconciliation)"
        );
    }
    eprintln!("(3) read-only contract verified — no mutating SQL in runbook");

    // ── (4) Double-credit fence on LANDED verdict ─────────────────────────
    // If `_verify_onchain_release.md` returns LANDED, the user has been
    // double-credited. Runbook prescribes Tier 1 escalation, NOT a status
    // flip. Pin via two checks:
    //
    // (4a) No `SET status='completed'` in the file. Already implied by (3),
    //      but called out separately because the contract semantics differ.
    assert!(
        !runbook_text.contains("status = 'completed'")
            && !runbook_text.contains("status='completed'"),
        "withdrawal_failed_reminted.md must not contain a `SET status='completed'` — \
         that would silently absorb a double-credit on LANDED verdict"
    );

    // (4b) The LANDED paragraph (lines 26-28 of the runbook at time of
    //      writing) escalates to Tier 1.
    let landed_idx = runbook_text
        .find("If `LANDED`")
        .expect("runbook must discuss LANDED branch");
    let landed_para_end = (landed_idx + 400).min(runbook_text.len());
    let landed_para = &runbook_text[landed_idx..landed_para_end];
    assert!(
        landed_para.contains("escalate") || landed_para.contains("Escalate"),
        "LANDED branch must escalate; got:\n{landed_para}"
    );
    assert!(
        landed_para.contains("Tier 1"),
        "LANDED branch must escalate Tier 1 (double-credit is funds-at-risk); got:\n{landed_para}"
    );
    eprintln!("(4) double-credit fence pinned: no completed-flip; LANDED → Tier 1");

    // ── (5) Webhook ↔ DB naming asymmetry ─────────────────────────────────
    // Glossary at `_glossary.md:35` declares the webhook payload uses
    // `remint_signature` (singular). The DB column is `remint_signatures`
    // (plural array). Both must be present; if either is renamed without
    // the other, the runbook reader's mental model breaks.
    let writer_src = workspace_root.join("indexer/src/operator/db_transaction_writer.rs");
    let writer_text = std::fs::read_to_string(&writer_src).expect("read db_transaction_writer.rs");
    assert!(
        writer_text.contains("\"remint_signature\""),
        "webhook serializer in db_transaction_writer.rs must emit JSON key \
         `remint_signature` (singular) — matches _glossary.md:35"
    );

    let db_src = workspace_root.join("indexer/src/storage/postgres/db.rs");
    let db_text = std::fs::read_to_string(&db_src).expect("read db.rs");
    assert!(
        db_text.contains("remint_signatures TEXT[]"),
        "DB column must be `remint_signatures TEXT[]` (plural array) — \
         matches the migration at db.rs ALTER TABLE"
    );
    eprintln!("(5) webhook/DB asymmetry pinned: `remint_signature` ↔ `remint_signatures TEXT[]`");

    eprintln!("withdrawal_failed_reminted.md reconciliation contract verified.");
    Ok(())
}

// Minimal recursive-walk helper used by drill_12's code grep. Avoids
// pulling in `walkdir` as a new dev-dep just for two drills.
fn walkdir(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out: Vec<std::path::PathBuf> = Vec::new();
    let mut stack: Vec<std::path::PathBuf> = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(e) => e,
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out
}

// Drill 15: pins Path E triage substring + row-scoped re-arm SQL.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_15_deposit_manual_review_recovery_idempotency_failure_flow(
) -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "deposit_manual_review.md",
        "Path E — recovery-worker idempotency lookup failed",
    );

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let recovery_path = workspace_root.join("indexer/src/operator/recovery.rs");
    let recovery = std::fs::read_to_string(&recovery_path)
        .unwrap_or_else(|e| panic!("read {recovery_path:?}: {e}"));
    assert!(
        recovery.contains("could not verify mint landed"),
        "Path E dispatch substring missing from recovery.rs"
    );
    eprintln!("OK   recovery.rs: \"could not verify mint landed\"");

    // ── Re-arm SQL is row-scoped and fungible across Path-E substrings ──
    let (pool, _storage, _pg) = start_postgres().await?;

    let trigger_id = seed_deposit(&pool, "manual_review").await?;
    let collateral_id = seed_deposit(&pool, "manual_review").await?;

    sqlx::query(
        "UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
          WHERE id = $1",
    )
    .bind(trigger_id)
    .execute(&pool)
    .await?;

    assert_eq!(
        status_of(&pool, trigger_id).await?,
        "pending",
        "Path E re-arm must flip the trigger row to pending"
    );
    assert_eq!(
        status_of(&pool, collateral_id).await?,
        "manual_review",
        "Path E re-arm must NOT touch sibling manual_review rows"
    );

    eprintln!("Path E triage substring + re-arm SQL verified.");
    Ok(())
}

// Drill 16: pins Path F triage substring + row-scoped terminal SQL.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_16_withdrawal_manual_review_recovery_missing_nonce_flow(
) -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path F — corrupt withdrawal row (missing nonce)",
    );

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let workspace_root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let recovery_path = workspace_root.join("indexer/src/operator/recovery.rs");
    let recovery = std::fs::read_to_string(&recovery_path)
        .unwrap_or_else(|e| panic!("read {recovery_path:?}: {e}"));
    assert!(
        recovery.contains("withdrawal row missing nonce"),
        "Path F dispatch substring missing from recovery.rs"
    );
    eprintln!("OK   recovery.rs: \"withdrawal row missing nonce\"");

    // ── Terminal SQL is row-scoped, ManualReview → Failed ──
    let (pool, _storage, _pg) = start_postgres().await?;

    let trigger_id = seed_withdrawal(&pool, "manual_review", 1, None).await?;
    // Force-null the nonce to mirror the recovery-worker quarantine condition.
    sqlx::query("UPDATE transactions SET withdrawal_nonce = NULL WHERE id = $1")
        .bind(trigger_id)
        .execute(&pool)
        .await?;
    let sibling_id = seed_withdrawal(&pool, "manual_review", 2, None).await?;

    // Step 3 → Burn landed → mark failed (terminal).
    sqlx::query("UPDATE transactions SET status='failed', updated_at=NOW() WHERE id=$1")
        .bind(trigger_id)
        .execute(&pool)
        .await?;

    assert_eq!(
        status_of(&pool, trigger_id).await?,
        "failed",
        "Path F § Step 3 burn-landed branch must terminalize the row to failed"
    );
    assert_eq!(
        status_of(&pool, sibling_id).await?,
        "manual_review",
        "Path F terminal SQL must NOT touch sibling manual_review rows"
    );

    // ── Path F Step 3 must not DELETE on an unproven burn verdict ──
    // `solana confirm` returns `not found` both for a burn that never
    // happened and for one the endpoint no longer covers. This path's
    // not-landed branch deletes the row, which is the only record of the
    // burn, so an unproven verdict has to escalate instead.
    let runbook_path = workspace_root.join("docs/runbooks/withdrawal_manual_review.md");
    let runbook = std::fs::read_to_string(&runbook_path)
        .unwrap_or_else(|e| panic!("read {runbook_path:?}: {e}"));
    let section_start = runbook
        .find("\n## Path F ")
        .expect("withdrawal_manual_review.md must contain a Path F section");
    let section_len = runbook[section_start + 1..]
        .find("\n## ")
        .expect("Path F must be followed by another section heading");
    let path_f = &runbook[section_start..section_start + 1 + section_len];
    let unproven_start = path_f
        .find("Burn state unproven")
        .expect("Path F must carry an unproven-burn branch, not just landed/not-landed");
    let unproven = &path_f[unproven_start..];
    assert!(
        unproven.contains("Tier 2") && !unproven.contains("DELETE"),
        "Path F's unproven-burn branch must escalate Tier 2 and must not \
         delete the row; got:\n{unproven}"
    );
    eprintln!("OK   Path F § Step 3: unproven burn escalates without deleting");

    eprintln!("Path F triage substring + terminal SQL verified.");
    Ok(())
}

// ── Drill 18: halt sweep respects the nonce floor ───────────────────────────
//
// `withdrawal_manual_review.md § Path A.halting` tells the operator that the
// halt only terminalizes rows at or above the poison nonce, and that lower
// rows are deliberately left `processing`/`parked` for the recovery worker.
// Those lower rows are the sender-owned ones: flipping one to a terminal
// status drops its later `Completed` write, and the next boot then diffs a
// completed set that disagrees with the bitmap. This drill pins the floor against
// real Postgres, including the `parked` arm the mock only approximates.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_18_halt_sweep_respects_nonce_floor() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path A.halting - sweep is bounded below by the poison nonce",
    );

    let (pool, storage, _pg) = start_postgres().await?;

    // Below the floor: one row per active status, all releasable.
    let below_pending = seed_withdrawal(&pool, "pending", 0, None).await?;
    let below_processing = seed_withdrawal(&pool, "processing", 1, None).await?;
    let below_parked = seed_withdrawal(&pool, "parked", 2, None).await?;
    // The poison, already flipped by the per-row quarantine (as drill_5 seeds it).
    let poison_id = seed_withdrawal(&pool, "manual_review", 3, Some("invalid_pubkey")).await?;
    // Above the floor: these are the rows the halt is meant to stop.
    let above_a = seed_withdrawal(&pool, "pending", 4, None).await?;
    let above_b = seed_withdrawal(&pool, "pending", 5, None).await?;
    // Terminal, never touched.
    let completed_id = seed_withdrawal(&pool, "completed", 6, None).await?;

    let affected = storage
        .quarantine_active_withdrawals(Some(poison_id), Some(3))
        .await?;

    eprintln!("sweep affected {affected} rows (floor = nonce 3)");
    assert_eq!(
        affected, 2,
        "only the two active rows above the poison nonce may be swept"
    );

    // Pre-fix this sweep flipped these three as well, which is the whole bug.
    assert_eq!(
        status_of(&pool, below_pending).await?,
        "pending",
        "nonce 0 is below the floor and must stay dequeuable"
    );
    assert_eq!(
        status_of(&pool, below_processing).await?,
        "processing",
        "nonce 1 is sender-owned; recovery must still be able to promote it"
    );
    assert_eq!(
        status_of(&pool, below_parked).await?,
        "parked",
        "nonce 2 belongs to the stale-parked sweep, not the halt"
    );

    assert_eq!(status_of(&pool, poison_id).await?, "manual_review");
    assert_eq!(status_of(&pool, above_a).await?, "manual_review");
    assert_eq!(status_of(&pool, above_b).await?, "manual_review");
    assert_eq!(status_of(&pool, completed_id).await?, "completed");

    // Discriminates the fix: the unbounded sweep leaves zero pending rows.
    assert_eq!(
        count_status(&pool, "pending").await?,
        1,
        "the sub-poison pending row must survive the halt"
    );
    assert_eq!(count_status(&pool, "processing").await?, 1);
    assert_eq!(count_status(&pool, "parked").await?, 1);
    assert_eq!(count_status(&pool, "manual_review").await?, 3);

    eprintln!("Nonce floor verified: sub-poison rows survive, poison and above are quarantined.");
    Ok(())
}

// ── Drill 19: a freshness miss at the processor requeue cap dispatches to J ──
//
// The processor's cap message carries the freshness error and also matches the
// Path I row, so the J row must say it outranks I or triage loses J's steps.

#[test]
#[ignore]
fn drill_19_freshness_cap_message_dispatches_to_path_j() {
    drill_header(
        "withdrawal_manual_review.md",
        "Triage - freshness row outranks Path I",
    );

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let runbook = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root")
        .join("docs/runbooks/withdrawal_manual_review.md");
    let text = std::fs::read_to_string(&runbook).expect("read withdrawal_manual_review.md");

    let row = text
        .lines()
        .find(|line| line.starts_with("| `(freshness)`"))
        .expect("the triage table must have a freshness row");
    assert!(
        row.contains("use this, not I"),
        "the freshness row must outrank Path I: {row}"
    );
}

// ── Drill 20: confidential custody diagnostics ──────────────────────────────
//
// The reconciliation runbook diagnoses a poisoned confidential mint with a SQL query.
// This drill runs it as written, checks it agrees with what reconciliation reads, and
// checks every custody state reconciliation can report has a table row and an end.

/// The runbook's SQL block tagged `-- drill: <name>`, with each `:param` as a bind, in order.
fn runbook_sql(text: &str, name: &str, params: &[&str]) -> String {
    let tag = format!("-- drill: {name}\n");
    let start = text
        .find(&tag)
        .unwrap_or_else(|| panic!("runbook has no `{tag}` block"))
        + tag.len();
    let end = text[start..].find("```").expect("unterminated sql block") + start;
    let mut sql = text[start..end].trim().trim_end_matches(';').to_string();
    for (position, param) in params.iter().enumerate() {
        sql = sql.replace(&format!(":{param}"), &format!("${}", position + 1));
    }
    sql
}

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_20_confidential_custody_diagnostics() -> Result<(), Box<dyn std::error::Error>> {
    drill_header("reconciliation_halt_runbook.md", "Confidential custody");

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let runbook = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root")
        .join("docs/runbooks/reconciliation_halt_runbook.md");
    let text = std::fs::read_to_string(&runbook)?;
    let (pool, storage, _pg) = start_postgres().await?;

    let (healthy, poisoned) = (
        Pubkey::new_unique().to_string(),
        Pubkey::new_unique().to_string(),
    );
    let deposit = |mint: &str, signature: &str, amount: u64| {
        DbTransactionBuilder::new(signature.to_string(), 11, mint.to_string(), amount)
            .initiator("user".into())
            .recipient("user".into())
            .transaction_type(TransactionType::Deposit)
            .confidential(true)
    };
    storage
        .insert_db_transactions_batch(&[
            deposit(&healthy, "ok", 70_000).build(),
            deposit(&poisoned, "ok2", 5).build(),
            deposit(&poisoned, "bad", 0)
                .undecrypted(vec![1, 2, 3])
                .build(),
        ])
        .await?;

    // The poison query names exactly the poisoned mint, which reconciliation holds.
    let rows = sqlx::query(&runbook_sql(&text, "poisoned_rows", &[]))
        .fetch_all(&pool)
        .await?;
    let found: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r.get::<String, _>("mint"), r.get::<String, _>("signature")))
        .collect();
    eprintln!("poisoned: {found:?}");
    assert_eq!(found, vec![(poisoned.clone(), "bad".to_string())]);
    assert_eq!(
        storage.get_confidential_poisoned_mints().await?,
        vec![poisoned]
    );

    // Every hold reason the code exports, plus mismatch, has a state row and an end.
    use private_channel_indexer::operator::confidential_custody::ConfidentialHold;
    let section = &text[text.find("### Confidential custody").expect("section")..];
    let section = &section[..section[4..].find("\n### ").map_or(section.len(), |e| e + 4)];
    for state in ConfidentialHold::LABELS.iter().chain(&["mismatch"]) {
        assert!(
            section.contains(&format!("\n| {state} |")),
            "runbook has no state row for `{state}`"
        );
        assert!(
            section.contains(&format!("\n- **{state}**:")),
            "runbook has no end for `{state}`"
        );
    }

    eprintln!("Confidential custody diagnostics verified against the reconciliation read.");
    Ok(())
}

// ── Drill 21: Path F burn landed, manual remint or release resolution ──────
//
// `withdrawal_manual_review.md` § Path F Step 3 "Burn landed" resolves a
// missing-nonce row as `failed_reminted` or `completed`, never `failed`.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_21_withdrawal_manual_review_missing_nonce_burn_landed_resolution(
) -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "withdrawal_manual_review.md",
        "Path F Step 3 - burn landed (manual remint / manual release)",
    );

    let (pool, _storage, _pg) = start_postgres().await?;

    // High seed nonces so the sequence (starts at 0) cannot collide with them.
    let remint_id = seed_withdrawal(&pool, "manual_review", 1001, None).await?;
    let release_id = seed_withdrawal(&pool, "manual_review", 1002, None).await?;
    for id in [remint_id, release_id] {
        sqlx::query("UPDATE transactions SET withdrawal_nonce = NULL WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await?;
    }
    let sibling_id = seed_withdrawal(&pool, "manual_review", 1003, None).await?;

    // ── Manual remint (verbatim from runbook) ─────────────────────────
    let remint_sig = Signature::new_unique().to_string();
    sqlx::query(
        r#"
        UPDATE transactions
           SET status = 'failed_reminted', landed_remint_signature = $2,
               processed_at = NOW(), updated_at = NOW()
         WHERE id = $1
        "#,
    )
    .bind(remint_id)
    .bind(&remint_sig)
    .execute(&pool)
    .await?;
    assert_eq!(
        status_of(&pool, remint_id).await?,
        "failed_reminted",
        "Path F burn-landed remint must end the row in failed_reminted"
    );
    let landed: Option<String> =
        sqlx::query_scalar("SELECT landed_remint_signature FROM transactions WHERE id = $1")
            .bind(remint_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(landed.as_deref(), Some(remint_sig.as_str()));

    // ── Manual release: assign a nonce, then mark completed (verbatim) ──
    sqlx::query(
        "UPDATE transactions SET withdrawal_nonce =
  nextval('withdrawal_nonce_seq') WHERE id = $1",
    )
    .bind(release_id)
    .execute(&pool)
    .await?;
    let nonce: Option<i64> =
        sqlx::query_scalar("SELECT withdrawal_nonce FROM transactions WHERE id = $1")
            .bind(release_id)
            .fetch_one(&pool)
            .await?;
    assert!(
        nonce.is_some(),
        "release path must give the row a nonce first"
    );

    let release_sig = Signature::new_unique().to_string();
    sqlx::query(
        r#"
        UPDATE transactions
           SET status = 'completed', counterpart_signature = $2,
               processed_at = NOW(), updated_at = NOW()
         WHERE id = $1
        "#,
    )
    .bind(release_id)
    .bind(&release_sig)
    .execute(&pool)
    .await?;
    assert_eq!(
        status_of(&pool, release_id).await?,
        "completed",
        "Path F burn-landed release must end the row in completed"
    );
    let cs: Option<String> =
        sqlx::query_scalar("SELECT counterpart_signature FROM transactions WHERE id = $1")
            .bind(release_id)
            .fetch_one(&pool)
            .await?;
    assert_eq!(cs.as_deref(), Some(release_sig.as_str()));

    assert_eq!(
        status_of(&pool, sibling_id).await?,
        "manual_review",
        "Path F resolution SQL must NOT touch sibling manual_review rows"
    );

    eprintln!("Path F burn-landed resolution SQL verified.");
    Ok(())
}

// ── Drill 22: repair of a ledger with more withdrawn than deposited ─────────
//
// `reconciliation_halt_runbook.md` § Repair sets a halt by hand and blocks deposits a
// resync brings back. A missed row there mints twice, so both statements run as written.
// The `UPGRADING.md` query must name the mints the new startup check refuses.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_22_overdrawn_ledger_repair() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "reconciliation_halt_runbook.md",
        "Repair a ledger with more withdrawn than deposited",
    );

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let root = std::path::Path::new(&crate_root)
        .parent()
        .expect("workspace root");
    let runbook =
        std::fs::read_to_string(root.join("docs/runbooks/reconciliation_halt_runbook.md"))?;
    let upgrading = std::fs::read_to_string(root.join("UPGRADING.md"))?;
    let (pool, storage, _pg) = start_postgres().await?;

    // Step 1: the halt lands with no halt row, updates an outage, and spares an insolvency.
    let halt_sql = runbook_sql(&runbook, "set_outage_halt", &["reason"]);
    for reason in ["negative total", "negative total, set again"] {
        sqlx::query(&halt_sql).bind(reason).execute(&pool).await?;
        let halt = storage.is_reconciliation_halted().await?.expect("halted");
        assert_eq!(halt.reason, reason);
        assert!(!halt.insolvency);
    }
    let insolvency = "custody short";
    storage.set_reconciliation_halt(insolvency).await?;
    sqlx::query(&halt_sql)
        .bind("negative total")
        .execute(&pool)
        .await?;
    let halt = storage.is_reconciliation_halted().await?.expect("halted");
    assert_eq!(halt.reason, insolvency);
    assert!(halt.insolvency);
    eprintln!("OK   Step 1: halt SQL");

    // Step 8: one deposit is blocked by its whole key, NULL inner_index included.
    let signature = "shared-signature";
    let deposit = |instruction_index: i32, inner_index: Option<i32>| {
        DbTransactionBuilder::new(signature.to_string(), 11, "blocked-mint".into(), 5)
            .initiator("user".into())
            .recipient("user".into())
            .transaction_type(TransactionType::Deposit)
            .instruction_index(instruction_index)
            .inner_index(inner_index)
            .build()
    };
    let ids = storage
        .insert_db_transactions_batch(&[
            deposit(0, None),
            deposit(0, Some(0)),
            deposit(1, None),
            deposit(2, None),
        ])
        .await?;
    let (outer, inner, other, minted) = (ids[0], ids[1], ids[2], ids[3]);
    sqlx::query("UPDATE transactions SET status = 'completed' WHERE id = $1")
        .bind(minted)
        .execute(&pool)
        .await?;

    let block_sql = runbook_sql(
        &runbook,
        "block_deposit",
        &["signature", "instruction_index", "inner_index"],
    );
    let blocked_rows = |instruction_index: i32, inner_index: Option<i32>| {
        sqlx::query(&block_sql)
            .bind(signature)
            .bind(instruction_index)
            .bind(inner_index)
            .execute(&pool)
    };
    assert_eq!(blocked_rows(0, None).await?.rows_affected(), 1);
    assert_eq!(status_of(&pool, outer).await?, "failed");
    assert_eq!(status_of(&pool, inner).await?, "pending");
    assert_eq!(status_of(&pool, other).await?, "pending");
    assert_eq!(blocked_rows(0, Some(0)).await?.rows_affected(), 1);
    assert_eq!(status_of(&pool, inner).await?, "failed");
    assert_eq!(
        blocked_rows(2, None).await?.rows_affected(),
        0,
        "a deposit that is not pending must be left for a human"
    );
    assert_eq!(status_of(&pool, minted).await?, "completed");
    eprintln!("OK   Step 8: do-not-mint SQL");

    // UPGRADING.md: (mint, deposited, withdrawn, withdrawal status, observed release amount).
    let ledger = [
        ("healthy", 100, 40, "completed", Some(40)),
        ("unreleased", 10, 50, "pending", None),
        ("release-above-its-row", 30, 30, "completed", Some(99)),
        ("overdrawn-by-status", 10, 25, "completed", None),
        ("overdrawn-by-release", 10, 30, "processing", Some(20)),
    ];
    for (nonce, (mint, deposited, withdrawn, status, released)) in (100_i64..).zip(ledger) {
        for (transaction_type, amount) in [("deposit", deposited), ("withdrawal", withdrawn)] {
            let is_withdrawal = transaction_type == "withdrawal";
            sqlx::query(
                "INSERT INTO transactions
                     (signature, slot, initiator, recipient, mint, amount, transaction_type,
                      status, withdrawal_nonce)
                 VALUES ($1, 11, 'user', 'user', $2, $3, $4::transaction_type,
                         $5::transaction_status, $6)",
            )
            .bind(format!("{mint}-{transaction_type}"))
            .bind(mint)
            .bind(amount)
            .bind(transaction_type)
            .bind(if is_withdrawal { status } else { "completed" })
            .bind(is_withdrawal.then_some(nonce))
            .execute(&pool)
            .await?;
        }
        if let Some(released) = released {
            storage
                .insert_observed_releases_batch(&[DbObservedRelease {
                    withdrawal_nonce: nonce,
                    signature: format!("{mint}-release"),
                    slot: 11,
                    amount: Some(TokenAmount(released)),
                }])
                .await?;
        }
    }

    let mut found: Vec<(String, BigDecimal)> =
        sqlx::query_as(&runbook_sql(&upgrading, "overdrawn_mints", &[]))
            .fetch_all(&pool)
            .await?;
    found.sort();
    let mut refused: Vec<(String, BigDecimal)> = storage
        .get_mint_balances_for_unpinned_reconciliation(1_000)
        .await?
        .into_iter()
        .filter(|row| row.total_withdrawals > row.total_deposits)
        .map(|row| (row.mint_address, row.total_deposits - row.total_withdrawals))
        .collect();
    refused.sort();
    assert_eq!(
        found,
        vec![
            ("overdrawn-by-release".to_string(), BigDecimal::from(-10)),
            ("overdrawn-by-status".to_string(), BigDecimal::from(-15)),
        ]
    );
    assert_eq!(found, refused, "the query and the startup check must agree");
    eprintln!("OK   UPGRADING.md: overdrawn mints query");
    Ok(())
}

// ── Drill 23: repair of a negative checkpoint or fence slot ─────────────────
//
// `reconciliation_halt_runbook.md` § Repair a negative checkpoint or fence slot. A valid
// checkpoint raised by hand skips blocks, and a valid fence cleared by hand hides a restored
// channel, so both statements must change a negative value only.

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn drill_23_negative_slot_repair() -> Result<(), Box<dyn std::error::Error>> {
    drill_header(
        "reconciliation_halt_runbook.md",
        "Repair a negative checkpoint or fence slot",
    );

    let crate_root = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    let runbook = std::fs::read_to_string(
        std::path::Path::new(&crate_root)
            .parent()
            .expect("workspace root")
            .join("docs/runbooks/reconciliation_halt_runbook.md"),
    )?;
    let set_checkpoint = runbook_sql(&runbook, "set_checkpoint", &["slot", "program"]);
    let clear_fence = runbook_sql(&runbook, "clear_negative_fence", &[]);
    let (pool, storage, _pg) = start_postgres().await?;

    let (escrow_slot, withdraw_slot, repaired_slot) = (200, 100, 90);
    let fence = |slot: u64| ChannelFence {
        slot,
        blockhash: format!("hash-{slot}"),
    };
    storage
        .update_committed_checkpoint("escrow", escrow_slot)
        .await?;
    storage
        .update_committed_checkpoint_with_fence("withdraw", withdraw_slot, Some(&fence(98)))
        .await?;

    // Valid values: neither statement changes a row. Negative ones: each changes one.
    for expected_rows in [0, 1] {
        let repaired = sqlx::query(&set_checkpoint)
            .bind(repaired_slot as i64)
            .bind("withdraw")
            .execute(&pool)
            .await?;
        let cleared = sqlx::query(&clear_fence).execute(&pool).await?;
        assert_eq!(repaired.rows_affected(), expected_rows);
        assert_eq!(cleared.rows_affected(), expected_rows);
        if expected_rows == 0 {
            sqlx::query(
                "UPDATE indexer_state SET last_committed_slot = -5, fence_slot = -5
                  WHERE program_type = 'withdraw'",
            )
            .execute(&pool)
            .await?;
            assert!(storage.get_committed_checkpoint("withdraw").await.is_err());
            assert!(storage.get_channel_fence().await.is_err());
        }
    }
    assert_eq!(
        storage.get_committed_checkpoint("withdraw").await?,
        Some(repaired_slot)
    );
    assert_eq!(storage.get_channel_fence().await?, None);
    assert_eq!(
        storage.get_committed_checkpoint("escrow").await?,
        Some(escrow_slot),
        "the other program's row is untouched"
    );
    eprintln!("OK   Steps 2 and 3: checkpoint and fence SQL");

    // The withdraw indexer's next save writes a new fence.
    storage
        .update_committed_checkpoint_with_fence("withdraw", withdraw_slot, Some(&fence(99)))
        .await?;
    let record = storage.get_channel_fence().await?.expect("a new fence");
    assert_eq!(record.fence, fence(99));
    assert_eq!(record.checkpoint, withdraw_slot);
    eprintln!("OK   Step 4: a new fence is written");
    Ok(())
}
