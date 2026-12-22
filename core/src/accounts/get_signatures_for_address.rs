use {
    super::{postgres::PostgresAccountsDB, traits::AccountsDB},
    crate::accounts::types::StoredTransaction,
    anyhow::Result,
    solana_rpc_client_api::response::RpcConfirmedTransactionStatusWithSignature,
    solana_sdk::{pubkey::Pubkey, signature::Signature},
    solana_transaction_status::{extract_memos::extract_and_fmt_memos, TransactionWithStatusMeta},
    solana_transaction_status_client_types::TransactionConfirmationStatus,
    sqlx::{PgPool, Row},
    std::sync::Arc,
};

pub async fn get_signatures_for_address(
    db: &AccountsDB,
    address: &Pubkey,
    limit: usize,
    before: Option<&Signature>,
    until: Option<&Signature>,
    slot_ranges: Option<&[(i64, i64)]>,
) -> Result<Vec<RpcConfirmedTransactionStatusWithSignature>> {
    match db {
        AccountsDB::Postgres(postgres_db) => {
            get_signatures_for_address_postgres(
                postgres_db,
                address,
                limit,
                before,
                until,
                slot_ranges,
            )
            .await
        }
        // Served from the source of truth, and no address index is cached. One
        // would hold only signatures written since the cache attached, so a
        // short history would read as a complete one. The cached form also
        // never supported before/until cursors.
        AccountsDB::Redis(redis_db) => {
            get_signatures_for_address_postgres(
                &redis_db.fallback,
                address,
                limit,
                before,
                until,
                slot_ranges,
            )
            .await
        }
    }
}

// Shared with the test below so it plans the exact production query.
// OFFSET 0 keeps the signature apart from the other conditions, so Postgres finds it first,
// a few rows at most. Together it could walk the address's whole history in the primary key.
// $3 and $4 are the scope arrays of the main query's $7 and $8.
const RESOLVE_CURSOR_SQL: &str = "SELECT slot, signature \
     FROM (SELECT address, slot, signature \
           FROM address_signatures \
           WHERE signature = $1 \
           OFFSET 0) AS hit \
     WHERE address = $2 \
       AND ($3::int8[] IS NULL \
            OR EXISTS ( \
                SELECT 1 FROM UNNEST($3::int8[], $4::int8[]) AS scope(first_slot, last_slot) \
                WHERE hit.slot BETWEEN scope.first_slot AND scope.last_slot))";

/// Resolves a pagination cursor signature to its `(slot, raw_signature_bytes)`
/// position in the history of `address`, within the caller's scope arrays.
///
/// Returns `Ok(None)` when `sig` is `None` (no cursor supplied by the caller).
///
/// Returns `Err` when the signature is supplied but not found there. One from another
/// address, or from slots outside the scope, gets the same error, so this method does not
/// reveal that it exists or touched `address`.
/// `getSignatureStatuses` still reveals that it exists, by design, to anyone holding it.
/// We treat it as an explicit error instead,
/// since the silent fallback breaks pagination in a non-obvious way.
///
/// The resolved `(slot, signature)` pair is passed as plain bind parameters
/// to the main query, avoiding correlated subqueries in the WHERE clause.
async fn resolve_cursor(
    pool: &PgPool,
    address: &Pubkey,
    sig: Option<&Signature>,
    range_starts: Option<&[i64]>,
    range_ends: Option<&[i64]>,
    label: &str,
) -> Result<Option<(i64, Vec<u8>)>> {
    let sig = match sig {
        None => return Ok(None),
        Some(s) => s,
    };

    let row = sqlx::query(RESOLVE_CURSOR_SQL)
        .bind(sig.as_ref() as &[u8])
        .bind(address.as_ref())
        .bind(range_starts)
        .bind(range_ends)
        .fetch_optional(pool)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to look up '{}' cursor: {}", label, e))?;

    match row {
        Some(r) => Ok(Some((r.get("slot"), r.get("signature")))),
        None => Err(anyhow::anyhow!(
            "Transaction history for signature provided in '{}' is unavailable",
            label,
        )),
    }
}

async fn get_signatures_for_address_postgres(
    db: &PostgresAccountsDB,
    address: &Pubkey,
    limit: usize,
    before: Option<&Signature>,
    until: Option<&Signature>,
    slot_ranges: Option<&[(i64, i64)]>,
) -> Result<Vec<RpcConfirmedTransactionStatusWithSignature>> {
    let pool = Arc::clone(&db.pool);
    let addr_bytes = address.to_bytes();

    // Applied in the query so `limit` counts rows the caller may actually see.
    // Filtering afterwards would return short pages whose dropped entries the
    // caller then has no cursor to page past.
    let (range_starts, range_ends): (Option<Vec<i64>>, Option<Vec<i64>>) = match slot_ranges {
        Some(ranges) => (
            Some(ranges.iter().map(|(start, _)| *start).collect()),
            Some(ranges.iter().map(|(_, end)| *end).collect()),
        ),
        None => (None, None),
    };

    // ── Resolve pagination cursors ─────────────────────────────────────────
    //
    // Each cursor is validated and resolved to a (slot, signature) position in
    // one query per cursor. This achieves two things:
    //
    //   1. Early error on unknown cursor — if the signature isn't in the
    //      address's history, or not in the caller's windows of it, we return
    //      an explicit error rather than silently producing a wrong or empty
    //      result set.
    //
    //   2. Simpler main query — the resolved positions are passed as plain bind
    //      parameters so the WHERE clause uses direct row comparisons rather
    //      than correlated subqueries.
    let before_pos = resolve_cursor(
        pool.as_ref(),
        address,
        before,
        range_starts.as_deref(),
        range_ends.as_deref(),
        "before",
    )
    .await?;
    let until_pos = resolve_cursor(
        pool.as_ref(),
        address,
        until,
        range_starts.as_deref(),
        range_ends.as_deref(),
        "until",
    )
    .await?;

    // Unpack into separate slot / signature components for sqlx binding.
    // sqlx does not support binding tuple types directly.
    let before_slot: Option<i64> = before_pos.as_ref().map(|(slot, _)| *slot);
    let before_sig: Option<&[u8]> = before_pos.as_ref().map(|(_, sig)| sig.as_slice());
    let until_slot: Option<i64> = until_pos.as_ref().map(|(slot, _)| *slot);
    let until_sig: Option<&[u8]> = until_pos.as_ref().map(|(_, sig)| sig.as_slice());

    // ── Main query ────────────────────────────────────────────────────────
    //
    // Join address_signatures with transactions to fetch the signature, slot,
    // and full transaction blob in a single round-trip.
    //
    // Results are ordered newest-first (ORDER BY slot DESC, signature DESC).
    // The signature tiebreaker keeps the sort stable when multiple transactions
    // land in the same slot.
    //
    // Cursor conditions use PostgreSQL row comparison so the composite
    // (slot, signature) ordering mirrors the ORDER BY exactly:
    //
    //   before (exclusive): (slot, sig) < ($2, $3)
    //     Returns transactions strictly older than the before cursor.
    //
    //   until  (inclusive): (slot, sig) >= ($4, $5)
    //     Returns transactions as old as — and including — the until cursor.
    //
    // When a cursor was not supplied its slot parameter ($2 or $4) is NULL,
    // which short-circuits the OR to FALSE and skips that filter entirely. The
    // scope arrays ($7, $8) work the same way: NULL means unscoped, while an
    // empty pair of arrays matches nothing and hides the whole page.
    //
    // LEFT JOIN: a missing transactions row surfaces as NULL data rather than
    // silently dropping the row. We treat a NULL as data corruption below.
    //
    // Hide rows below the oldest retained block. Truncation deletes them with their
    // transactions; this keeps an orphan left below the floor from reading as corruption.
    // Same floor as getFirstAvailableBlock, in this snapshot; the metadata row goes first
    // because MIN(slot) walks dead index entries until VACUUM.
    let rows = sqlx::query(
        "SELECT address_signatures.signature,
                address_signatures.slot,
                transactions.data
         FROM address_signatures
         LEFT JOIN transactions ON address_signatures.signature = transactions.signature
         WHERE address_signatures.address = $1
           AND ($2::bigint IS NULL
                OR (address_signatures.slot, address_signatures.signature) < ($2, $3::bytea))
           AND ($4::bigint IS NULL
                OR (address_signatures.slot, address_signatures.signature) >= ($4, $5::bytea))
           AND ($7::int8[] IS NULL
                OR EXISTS (
                    SELECT 1 FROM UNNEST($7::int8[], $8::int8[]) AS scope(first_slot, last_slot)
                    WHERE address_signatures.slot BETWEEN scope.first_slot AND scope.last_slot))
           AND address_signatures.slot >= COALESCE(
                (SELECT CASE WHEN length(value) = 8 THEN
                            get_byte(value, 0)::int8
                            | (get_byte(value, 1)::int8 << 8)
                            | (get_byte(value, 2)::int8 << 16)
                            | (get_byte(value, 3)::int8 << 24)
                            | (get_byte(value, 4)::int8 << 32)
                            | (get_byte(value, 5)::int8 << 40)
                            | (get_byte(value, 6)::int8 << 48)
                            | (get_byte(value, 7)::int8 << 56)
                        END
                 FROM metadata WHERE key = 'first_available_block'),
                (SELECT MIN(slot) FROM blocks),
                0)
         ORDER BY address_signatures.slot DESC, address_signatures.signature DESC
         LIMIT $6",
    )
    .bind(&addr_bytes[..])
    .bind(before_slot)
    .bind(before_sig)
    .bind(until_slot)
    .bind(until_sig)
    .bind(limit as i64)
    .bind(range_starts)
    .bind(range_ends)
    .fetch_all(pool.as_ref())
    .await
    .map_err(|e| anyhow::anyhow!("Failed to query signatures for {}: {}", address, e))?;

    let mut results = Vec::with_capacity(rows.len());
    for row in rows {
        let sig_bytes: Vec<u8> = row.get("signature");
        let slot: i64 = row.get("slot");
        // NULL when the transaction row is missing. Rows at or above the floor always
        // have one, since the index is only written after its block commits.
        let tx_data: Option<Vec<u8>> = row.get("data");

        let signature = match Signature::try_from(sig_bytes.as_slice()) {
            Ok(s) => s,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Failed to deserialize signature from address_signatures: {}",
                    e
                ));
            }
        };

        // Above the floor a missing transaction row is data corruption.
        let tx_data = match tx_data {
            Some(data) => data,
            None => {
                return Err(anyhow::anyhow!(
                    "Transaction data missing for signature {} — address_signatures index is inconsistent",
                    signature
                ));
            }
        };

        let stored_tx = match StoredTransaction::from_bytes(&tx_data) {
            Ok(tx) => tx,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Failed to deserialize transaction {}: {}",
                    signature,
                    e
                ));
            }
        };

        let err = stored_tx.meta.err.clone();
        let memo = match stored_tx.transaction_with_status_meta() {
            TransactionWithStatusMeta::Complete(versioned) => extract_and_fmt_memos(&versioned),
            _ => None,
        };

        results.push(RpcConfirmedTransactionStatusWithSignature {
            signature: signature.to_string(),
            slot: slot as u64,
            err: err.map(Into::into),
            memo,
            block_time: Some(stored_tx.block_time),
            confirmation_status: Some(TransactionConfirmationStatus::Finalized),
            // A row is keyed by signature and records no position in its block,
            // so the field is omitted rather than guessed.
            transaction_index: None,
        });
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accounts::postgres::ensure_address_signatures_signature_index;
    use crate::accounts::write_batch::AddressSignatureRow;
    use crate::test_helpers::{flush_address_signatures_sync, start_test_postgres_raw};

    /// The cursor lookup SQL must plan through the signature index, not a walk of the whole PK.
    #[tokio::test(flavor = "multi_thread")]
    async fn resolve_cursor_sql_plans_through_signature_index() {
        let (db, _pg) = start_test_postgres_raw().await;
        ensure_address_signatures_signature_index(db.pool.as_ref())
            .await
            .unwrap();
        let rows: Vec<AddressSignatureRow> = (0..100)
            .map(|slot| AddressSignatureRow {
                address: Pubkey::new_unique().to_bytes().to_vec(),
                slot,
                signature: Signature::new_unique().as_ref().to_vec(),
            })
            .collect();
        flush_address_signatures_sync(&AccountsDB::Postgres(db.clone()), &rows).await;

        // Without this the planner seq-scans a table this small.
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query("SET LOCAL enable_seqscan = off")
            .execute(&mut *tx)
            .await
            .unwrap();
        // A plain EXPLAIN plan does not depend on the bound values, so any will do.
        let plan: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN {RESOLVE_CURSOR_SQL}"))
            .bind(Signature::new_unique().as_ref() as &[u8])
            .bind(Pubkey::new_unique().to_bytes().to_vec())
            .bind(vec![0_i64])
            .bind(vec![i64::MAX])
            .fetch_all(&mut *tx)
            .await
            .unwrap();
        let plan = plan.join("\n");

        assert!(plan.contains("address_signatures_signature_idx"), "{plan}");
        assert!(!plan.contains("address_signatures_pkey"), "{plan}");
    }
}
