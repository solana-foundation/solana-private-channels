use crate::error::StorageError;
use crate::storage::common::models::{
    ChannelFence, DbConsumedMint, DbMint, DbMintStatus, DbObservedRelease, DbTransaction,
    FenceRecord, HaltInfo, MintDbBalance, MintInFlightAmount, MintStatusAtSlot, ReleasedWithdrawal,
    ResyncBlockers, ServicedRow, StoredSig, TransactionStatus, TransactionType,
};
use crate::storage::common::storage::{RemintClaim, RequeueOutcome};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Recorded status update from `update_transaction_status`.
pub type StatusUpdateRecord = (i64, TransactionStatus, Option<String>, DateTime<Utc>);

/// What a PendingRemint transition persists, in tuple order: the transaction id,
/// the withdrawal signatures, their last_valid_block_heights, the deadline the
/// finality check waits out, and whether the program itself refused the release.
/// Tests read this to check what the sender actually wrote.
pub type PendingRemintRecord = (i64, Vec<String>, Vec<i64>, DateTime<Utc>, bool);

/// In-memory mirror of `pending_release_signatures`, keyed by transaction id.
pub type ReleaseSignatureMap = HashMap<i64, Vec<StoredSig>>;

/// Envelope read bounds as (deposits_after, withdrawals_after).
type EnvelopeBounds = (Option<u64>, Option<u64>);

#[derive(Clone, Default)]
pub struct MockStorage {
    pub committed_checkpoints: std::sync::Arc<Mutex<HashMap<String, u64>>>,
    /// Mirrors the fence columns on the `indexer_state` rows, keyed by program.
    pub channel_fences: std::sync::Arc<Mutex<HashMap<String, ChannelFence>>>,
    /// Checkpoint reads answered in order before the stored value, for a ledger moving mid-test.
    pub checkpoint_script: std::sync::Arc<Mutex<std::collections::VecDeque<u64>>>,
    pub should_fail: std::sync::Arc<Mutex<HashMap<String, bool>>>,
    /// Per-op transient-failure counters: fail the first N calls of an op, then succeed.
    pub fail_times: std::sync::Arc<Mutex<HashMap<String, usize>>>,
    /// Per-op call counts (bumped in `check_should_fail`); tests assert loop convergence.
    pub call_counts: std::sync::Arc<Mutex<HashMap<String, usize>>>,
    /// Storage operation names in call order, for tests that pin read ordering.
    pub call_order: std::sync::Arc<Mutex<Vec<String>>>,
    /// Bounds the last envelope read was given.
    pub last_envelope_bounds: std::sync::Arc<Mutex<Option<EnvelopeBounds>>>,
    /// Per-op latency, for tests that need a write still in flight when a deadline passes.
    pub delays: std::sync::Arc<Mutex<HashMap<String, std::time::Duration>>>,
    pub mints: std::sync::Arc<Mutex<HashMap<String, DbMint>>>,
    pub mint_balances: std::sync::Arc<Mutex<Vec<MintDbBalance>>>,
    /// Rows the unpinned reconciliation read answers with; `None` mirrors `mint_balances`.
    pub unpinned_mint_balances: std::sync::Arc<Mutex<Option<Vec<MintDbBalance>>>>,
    /// Slot the last reconciliation balance read was bounded by, so a test can prove the
    /// bound reached storage. The stored balances are pre-aggregated with no slot of
    /// their own, so the mock records the bound rather than applying it.
    pub last_reconciliation_slot: std::sync::Arc<Mutex<Option<u64>>>,
    /// Rows a pinned reconciliation read answers with at one slot, overriding `mint_balances`.
    pub mint_balances_at: std::sync::Arc<Mutex<HashMap<u64, Vec<MintDbBalance>>>>,
    pub pending_transactions: std::sync::Arc<Mutex<Vec<DbTransaction>>>,
    pub inserted_transactions: std::sync::Arc<Mutex<Vec<Vec<DbTransaction>>>>,
    pub inserted_single_transactions: std::sync::Arc<Mutex<Vec<DbTransaction>>>,
    pub status_updates: std::sync::Arc<Mutex<Vec<StatusUpdateRecord>>>,
    /// Signatures stored per transaction on PendingRemint transition, keyed as (transaction_id, remint_signatures, deadline_at).                                                  
    /// Used in tests to verify the correct withdrawal signatures were persisted.                                                                         
    pub pending_remint_signatures: std::sync::Arc<Mutex<Vec<PendingRemintRecord>>>,
    /// Transactions currently in PendingRemint status, used in tests to simulate startup recovery.
    pub pending_remint_transactions: std::sync::Arc<Mutex<Vec<DbTransaction>>>,
    pub mint_status_history: Arc<Mutex<Vec<DbMintStatus>>>,
    /// Mirrors the `confidential_foreign_mints` table.
    pub confidential_foreign_mints: Arc<Mutex<std::collections::BTreeSet<String>>>,
    /// Mirrors the `pending_release_signatures` table for verify-before-demote.
    pub release_signatures: Arc<Mutex<ReleaseSignatureMap>>,
    /// Mirrors the `consumed_channel_mints` table, keyed by source event.
    pub consumed_mints: Arc<Mutex<HashMap<String, DbConsumedMint>>>,
    /// Rebalance requests the confidential sender reads and writes.
    pub confidential_sender:
        Arc<Mutex<crate::storage::common::storage::confidential_sender::ConfidentialSenderMock>>,
    /// Mirrors the `observed_releases` table, keyed by withdrawal nonce.
    pub observed_releases: Arc<Mutex<HashMap<i64, DbObservedRelease>>>,
    /// Nonce floors the rotation gate has asked for, oldest first. Tests read
    /// this to pin how much of the table each pass has to aggregate over.
    pub unreleased_bounds_floors: Arc<Mutex<Vec<i64>>>,
    /// Mirrors the `pending_remint_signatures` write-ahead table.
    pub remint_signatures: Arc<Mutex<ReleaseSignatureMap>>,
    /// Mirrors the `superseded` column: attempts retired after being proven dead.
    pub superseded_remint_signatures: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Transactions whose live remint claim is held by a second sender process.
    /// A single in-process mock is the shared database, so this is the only way
    /// to represent the other operator's row that the partial unique index
    /// arbitrates against. The real arbiter is covered against Postgres.
    pub foreign_remint_claims: Arc<Mutex<std::collections::HashSet<i64>>>,
    /// Transactions whose row left `pending_remint` behind the sender's back, so a
    /// claim finds nothing to refund. Kept apart from `pending_transactions` because
    /// most remint tests never seed a row.
    pub moved_remint_parents: Arc<Mutex<std::collections::HashSet<i64>>>,
    /// Mirrors the durable `transactions.release_signatures` column: the full
    /// attempt list written on an SMT-confirmed completion. COALESCE-guarded.
    pub completed_release_signatures: Arc<Mutex<HashMap<i64, Vec<String>>>>,
    /// Mirrors the single-row `reconciliation_halt` table; `None` = not halted.
    pub reconciliation_halt: Arc<Mutex<Option<HaltInfo>>>,
    /// Mirrors the single-row `resync_state` table: the program whose resync has not finished.
    pub unfinished_resync: Arc<Mutex<Option<String>>>,
    /// Mirrors `resync_state.earliest_slot`: the lowest slot an unfinished wipe deleted.
    pub resync_earliest_slot: Arc<Mutex<Option<i64>>>,
    /// Mirrors `resync_state.latest_slot`: the highest slot an unfinished wipe deleted.
    pub resync_latest_slot: Arc<Mutex<Option<i64>>>,
}

impl MockStorage {
    pub fn new() -> Self {
        Self::default()
    }

    fn check_should_fail(&self, operation: &str) -> Result<(), StorageError> {
        self.call_order.lock().unwrap().push(operation.to_string());
        *self
            .call_counts
            .lock()
            .unwrap()
            .entry(operation.to_string())
            .or_default() += 1;
        // Transient injection takes precedence: fail the first N calls, then
        // fall through to the sticky bool (and otherwise succeed).
        {
            let mut times = self.fail_times.lock().unwrap();
            if let Some(remaining) = times.get_mut(operation) {
                if *remaining > 0 {
                    *remaining -= 1;
                    return Err(StorageError::DatabaseError {
                        message: format!("Simulated transient {operation} failure"),
                    });
                }
            }
        }
        if self
            .should_fail
            .lock()
            .unwrap()
            .get(operation)
            .copied()
            .unwrap_or(false)
        {
            return Err(StorageError::DatabaseError {
                message: format!("Simulated {operation} failure"),
            });
        }
        Ok(())
    }

    /// Answer the next committed-checkpoint reads with `slots`, in order, for any program.
    pub fn script_checkpoints(&self, slots: Vec<u64>) {
        self.checkpoint_script.lock().unwrap().extend(slots);
    }

    pub fn set_checkpoint(&self, program_type: &str, slot: u64) {
        self.committed_checkpoints
            .lock()
            .unwrap()
            .insert(program_type.to_string(), slot);
    }

    /// Seed the channel fence the withdraw checkpoint row carries.
    pub fn set_channel_fence(&self, slot: u64, blockhash: &str) {
        self.channel_fences.lock().unwrap().insert(
            "withdraw".to_string(),
            ChannelFence {
                slot,
                blockhash: blockhash.to_string(),
            },
        );
    }

    pub fn set_should_fail(&self, program_type: &str, should_fail: bool) {
        self.should_fail
            .lock()
            .unwrap()
            .insert(program_type.to_string(), should_fail);
    }

    /// Make every call to `operation` take `delay` before it applies.
    pub fn set_delay(&self, operation: &str, delay: std::time::Duration) {
        self.delays
            .lock()
            .unwrap()
            .insert(operation.to_string(), delay);
    }

    /// How many times `operation` has been invoked on this mock.
    pub fn calls(&self, operation: &str) -> usize {
        self.call_counts
            .lock()
            .unwrap()
            .get(operation)
            .copied()
            .unwrap_or(0)
    }

    /// Make `operation` fail its next `times` calls, then succeed. Used to
    /// simulate a transient storage blip that the write retry rides out.
    pub fn set_fail_times(&self, operation: &str, times: usize) {
        self.fail_times
            .lock()
            .unwrap()
            .insert(operation.to_string(), times);
    }

    pub fn add_mint(&mut self, mint: DbMint) {
        self.mints
            .lock()
            .unwrap()
            .insert(mint.mint_address.clone(), mint);
    }

    pub async fn init_schema(&self) -> Result<(), StorageError> {
        self.check_should_fail("init_schema")
    }

    /// Empties the row tables so a test can tell a drop that ran from one that
    /// was refused, instead of only counting calls.
    pub async fn drop_tables(&self) -> Result<(), StorageError> {
        self.check_should_fail("drop_tables")?;
        self.pending_transactions.lock().unwrap().clear();
        self.mints.lock().unwrap().clear();
        self.mint_status_history.lock().unwrap().clear();
        self.consumed_mints.lock().unwrap().clear();
        self.confidential_foreign_mints.lock().unwrap().clear();
        self.committed_checkpoints.lock().unwrap().clear();
        Ok(())
    }

    /// Same rules as the Postgres wipe: own-type rows, own checkpoint, marker and halt.
    pub fn wipe_program(&self, program: crate::config::ProgramType) -> Result<(), StorageError> {
        self.check_should_fail("wipe_program")?;
        let key = crate::indexer::checkpoint::program_key(program);
        let mut marker = self.unfinished_resync.lock().unwrap();
        if marker.as_ref().is_some_and(|owner| *owner != key) {
            return Err(StorageError::DatabaseError {
                message: format!("an unfinished resync of another program owns this database; refusing to wipe {key}"),
            });
        }
        let reason = crate::storage::common::storage::resync_state::resync_halt_reason(program);
        let mut halt = self.reconciliation_halt.lock().unwrap();
        if halt.as_ref().is_some_and(|h| h.reason != reason) {
            return Err(StorageError::DatabaseError {
                message: format!("a reconciliation halt is already set; refusing to wipe {key}"),
            });
        }
        *halt = Some(HaltInfo {
            reason,
            halted_at: Utc::now(),
            insolvency: true,
        });
        *marker = Some(key.clone());
        let own = program.owned_transaction_type();
        let mut rows = self.pending_transactions.lock().unwrap();
        let deleted: Vec<i64> = rows
            .iter()
            .filter(|t| t.transaction_type == own)
            .map(|t| t.slot)
            .collect();
        let mut floor = self.resync_earliest_slot.lock().unwrap();
        *floor = floor.iter().chain(&deleted).copied().min();
        let mut ceiling = self.resync_latest_slot.lock().unwrap();
        *ceiling = ceiling.iter().chain(&deleted).copied().max();
        rows.retain(|t| t.transaction_type != own);
        self.committed_checkpoints.lock().unwrap().remove(&key);
        Ok(())
    }

    /// Mirrors the fenced recovery: every recovered row changes, or none does.
    pub async fn recover_confidential(
        &self,
        recovered: &[(i64, crate::storage::common::amount::TokenAmount)],
    ) -> Result<(), StorageError> {
        self.check_should_fail("recover_confidential")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for (id, amount) in recovered {
            let flagged = |row: &DbTransaction| row.id == *id && row.confidential_undecrypted;
            if amount.0 == 0 {
                pending.retain(|row| !flagged(row));
            } else if let Some(row) = pending.iter_mut().find(|row| flagged(row)) {
                row.amount = *amount;
                row.confidential_undecrypted = false;
            }
        }
        Ok(())
    }

    pub fn get_unfinished_resync(&self) -> Result<Option<String>, StorageError> {
        self.check_should_fail("get_unfinished_resync")?;
        Ok(self.unfinished_resync.lock().unwrap().clone())
    }

    /// Clears the marker and only this resync's own halt, like the Postgres clear.
    pub fn clear_unfinished_resync(
        &self,
        program: crate::config::ProgramType,
    ) -> Result<(), StorageError> {
        self.check_should_fail("clear_unfinished_resync")?;
        *self.unfinished_resync.lock().unwrap() = None;
        *self.resync_earliest_slot.lock().unwrap() = None;
        *self.resync_latest_slot.lock().unwrap() = None;
        let reason = crate::storage::common::storage::resync_state::resync_halt_reason(program);
        let mut halt = self.reconciliation_halt.lock().unwrap();
        if halt.as_ref().is_some_and(|h| h.reason == reason) {
            *halt = None;
        }
        Ok(())
    }

    pub async fn insert_db_transaction(
        &self,
        transaction: &DbTransaction,
    ) -> Result<i64, StorageError> {
        self.check_should_fail("insert_db_transaction")?;
        let mut store = self.inserted_single_transactions.lock().unwrap();
        let id = store.len() as i64 + 1;
        store.push(transaction.clone());
        Ok(id)
    }

    pub async fn insert_db_transactions_batch(
        &self,
        transactions: &[DbTransaction],
    ) -> Result<Vec<i64>, StorageError> {
        self.check_should_fail("insert_db_transactions_batch")?;
        let mut store = self.inserted_transactions.lock().unwrap();
        let base = store.iter().map(|b| b.len()).sum::<usize>() as i64;
        store.push(transactions.to_vec());
        let ids: Vec<i64> = (base + 1..=base + transactions.len() as i64).collect();
        Ok(ids)
    }

    pub async fn get_pending_db_transactions(
        &self,
        transaction_type: TransactionType,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, StorageError> {
        let pending = self.pending_transactions.lock().unwrap();
        let result: Vec<DbTransaction> = pending
            .iter()
            .filter(|t| t.transaction_type == transaction_type)
            .take(limit as usize)
            .cloned()
            .collect();
        Ok(result)
    }

    pub async fn get_all_db_transactions(
        &self,
        transaction_type: TransactionType,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, Box<dyn std::error::Error + Send + Sync>> {
        let pending = self.pending_transactions.lock().unwrap();
        let result: Vec<DbTransaction> = pending
            .iter()
            .filter(|t| t.transaction_type == transaction_type)
            .take(limit as usize)
            .cloned()
            .collect();
        Ok(result)
    }

    pub async fn get_and_lock_pending_transactions(
        &self,
        transaction_type: TransactionType,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, StorageError> {
        self.check_should_fail("get_and_lock_pending_transactions")?;
        // Same deposit gate as Postgres: only slots the escrow checkpoint covers.
        let escrow_checkpoint = self
            .committed_checkpoints
            .lock()
            .unwrap()
            .get(&crate::indexer::checkpoint::program_key(
                crate::config::ProgramType::Escrow,
            ))
            .copied();
        let mut pending = self.pending_transactions.lock().unwrap();

        // Mirror the Postgres dequeue: Pending rows of this type in created_at
        // order, with no nonce frontier. Locked rows stay in the store as
        // Processing so a later claim's CAS can find them, and are handed back
        // carrying the post-lock token the RETURNING clause supplies.
        let mut order: Vec<usize> = (0..pending.len())
            .filter(|&i| {
                pending[i].transaction_type == transaction_type
                    && pending[i].status == TransactionStatus::Pending
                    && pending[i].not_before.is_none_or(|at| at <= Utc::now())
                    && !pending[i].confidential_undecrypted
                    && (transaction_type == TransactionType::Withdrawal
                        || escrow_checkpoint.is_some_and(|cp| pending[i].slot <= cp as i64))
            })
            .collect();
        order.sort_by_key(|&i| pending[i].created_at);
        order.truncate(limit.max(0) as usize);

        let mut matched = Vec::new();
        for i in order {
            pending[i].status = TransactionStatus::Processing;
            pending[i].updated_at = Utc::now();
            matched.push(pending[i].clone());
        }
        Ok(matched)
    }

    pub async fn get_committed_checkpoint(
        &self,
        program_type: &str,
    ) -> Result<Option<u64>, StorageError> {
        self.check_should_fail("get_committed_checkpoint")?;
        if let Some(slot) = self.checkpoint_script.lock().unwrap().pop_front() {
            return Ok(Some(slot));
        }
        Ok(self
            .committed_checkpoints
            .lock()
            .unwrap()
            .get(program_type)
            .copied())
    }

    pub async fn update_committed_checkpoint(
        &self,
        program_type: &str,
        slot: u64,
    ) -> Result<(), StorageError> {
        self.update_committed_checkpoint_with_fence(program_type, slot, None)
            .await
    }

    pub async fn update_committed_checkpoint_with_fence(
        &self,
        program_type: &str,
        slot: u64,
        fence: Option<&ChannelFence>,
    ) -> Result<(), StorageError> {
        self.check_should_fail(program_type)?;
        if let Some(fence) = fence {
            let mut fences = self.channel_fences.lock().unwrap();
            let newer = fences
                .get(program_type)
                .is_none_or(|stored| fence.slot > stored.slot);
            if newer {
                fences.insert(program_type.to_string(), fence.clone());
            }
        }
        // Mirrors postgres GREATEST(): monotonic, lower writes are ignored.
        // Use `set_checkpoint` to seed arbitrary values in tests.
        let mut map = self.committed_checkpoints.lock().unwrap();
        map.entry(program_type.to_string())
            .and_modify(|existing| {
                if slot > *existing {
                    *existing = slot;
                }
            })
            .or_insert(slot);
        Ok(())
    }

    pub async fn update_transaction_status(
        &self,
        transaction_id: i64,
        status: TransactionStatus,
        counterpart_signature: Option<String>,
        processed_at: DateTime<Utc>,
        release_signatures: Option<Vec<String>>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("update_transaction_status")?;
        // COALESCE mirror: only overwrite the durable list when one is supplied.
        if let Some(sigs) = release_signatures {
            self.completed_release_signatures
                .lock()
                .unwrap()
                .insert(transaction_id, sigs);
        }
        // Mirror the Postgres status filter (Processing or PendingRemint only),
        // and its refusal to set FailedReminted.
        let mut pending = self.pending_transactions.lock().unwrap();
        let updated = if let Some(txn) = pending.iter_mut().find(|t| t.id == transaction_id) {
            if matches!(
                txn.status,
                TransactionStatus::Processing | TransactionStatus::PendingRemint
            ) && status != TransactionStatus::FailedReminted
            {
                txn.status = status;
                if counterpart_signature.is_some() {
                    txn.counterpart_signature = counterpart_signature.clone();
                }
                txn.processed_at = Some(processed_at);
                txn.updated_at = Utc::now();
                true
            } else {
                false
            }
        } else {
            // Unknown id — record the attempt anyway (tests assert on
            // `status_updates`), but report no row updated.
            false
        };
        self.status_updates.lock().unwrap().push((
            transaction_id,
            status,
            counterpart_signature,
            processed_at,
        ));
        Ok(updated)
    }

    pub async fn upsert_mints_batch(&self, mints: &[DbMint]) -> Result<(), StorageError> {
        self.check_should_fail("upsert_mints_batch")?;
        let mut store = self.mints.lock().unwrap();
        for mint in mints {
            // Must mirror the Postgres `ON CONFLICT DO UPDATE`: refresh the row
            // only from a same-or-newer slot. A blanket `insert` here would silently
            // disagree with prod and let tests lock in the wrong behavior. Neither
            // gate is touched on conflict — `sync_mint_status` is the sole writer
            // of both mirrors.
            match store.get_mut(&mint.mint_address) {
                Some(existing) => {
                    if existing.allow_mint_slot <= mint.allow_mint_slot {
                        existing.decimals = mint.decimals;
                        existing.token_program = mint.token_program.clone();
                        existing.withdraw_fee = mint.withdraw_fee;
                        existing.min_withdraw_amount = mint.min_withdraw_amount;
                        existing.confidential_only = mint.confidential_only;
                        existing.allow_mint_slot = mint.allow_mint_slot;
                    }
                }
                None => {
                    store.insert(mint.mint_address.clone(), mint.clone());
                }
            }
        }
        Ok(())
    }

    /// Mirrors `sync_mint_status_internal`: set each mint's `status` to its
    /// latest `mint_status_history` transition; a missing row is a no-op.
    pub async fn sync_mint_status(&self, mint_addresses: &[String]) -> Result<(), StorageError> {
        self.check_should_fail("sync_mint_status")?;
        // Resolve the latest transition per address without holding both locks.
        // Both gates come from the same winning row, as in the Postgres query.
        let latest: std::collections::HashMap<String, (String, bool)> = {
            let history = self.mint_status_history.lock().unwrap();
            mint_addresses
                .iter()
                .filter_map(|addr| {
                    history
                        .iter()
                        .filter(|record| &record.mint_address == addr)
                        .max_by_key(|record| block_position(record))
                        .map(|record| {
                            (
                                addr.clone(),
                                (record.status.clone(), record.withdrawals_blocked),
                            )
                        })
                })
                .collect()
        };
        let mut store = self.mints.lock().unwrap();
        for (addr, (status, withdrawals_blocked)) in latest {
            if let Some(existing) = store.get_mut(&addr) {
                existing.status = status;
                existing.withdrawals_blocked = withdrawals_blocked;
            }
        }
        Ok(())
    }

    pub async fn get_mint(&self, mint_address: &str) -> Result<Option<DbMint>, StorageError> {
        // Inert unless a test opts in via set_fail_times/set_should_fail; lets
        // the read-retry backoff around get_mint be unit-tested.
        self.check_should_fail("get_mint")?;
        Ok(self.mints.lock().unwrap().get(mint_address).cloned())
    }

    pub async fn insert_mint_statuses_batch(
        &self,
        statuses: &[DbMintStatus],
    ) -> Result<(), StorageError> {
        self.check_should_fail("insert_mint_statuses_batch")?;
        let mut store = self.mint_status_history.lock().unwrap();
        for status in statuses {
            // Mirrors the Postgres unique key: one row per source instruction.
            let exists = store.iter().any(|record| {
                record.signature == status.signature
                    && record.instruction_index == status.instruction_index
                    && record.inner_index == status.inner_index
            });
            if !exists {
                store.push(status.clone());
            }
        }
        Ok(())
    }

    pub async fn get_mint_status_at_slot(
        &self,
        mint_address: &str,
        slot: i64,
    ) -> Result<MintStatusAtSlot, StorageError> {
        let store = self.mint_status_history.lock().unwrap();
        // The status coming into the slot, plus every change inside it.
        let before = store
            .iter()
            .filter(|record| record.mint_address == mint_address && record.effective_slot < slot)
            .max_by_key(|record| block_position(record));
        let within = store
            .iter()
            .filter(|record| record.mint_address == mint_address && record.effective_slot == slot);
        let statuses: Vec<&DbMintStatus> = before.into_iter().chain(within).collect();

        // A deposit row proves the gate was open when it ran, so any allow passes it.
        if statuses.iter().any(|record| record.status == "allowed") {
            Ok(MintStatusAtSlot::Allowed)
        } else if statuses.is_empty() {
            Ok(MintStatusAtSlot::NeverAllowed)
        } else {
            // Blocked, or an unrecognized status, which fails closed like Postgres.
            Ok(MintStatusAtSlot::Blocked)
        }
    }

    pub fn set_mint_balances(&self, balances: Vec<MintDbBalance>) {
        *self.mint_balances.lock().unwrap() = balances;
    }

    /// Rows the unpinned read answers with. Unset means it mirrors `set_mint_balances`.
    pub fn set_unpinned_mint_balances(&self, balances: Vec<MintDbBalance>) {
        *self.unpinned_mint_balances.lock().unwrap() = Some(balances);
    }

    pub async fn get_mint_balances_for_reconciliation(
        &self,
        as_of_slot: u64,
    ) -> Result<Vec<MintDbBalance>, StorageError> {
        self.check_should_fail("get_mint_balances_for_reconciliation")?;
        *self.last_reconciliation_slot.lock().unwrap() = Some(as_of_slot);
        if let Some(rows) = self.mint_balances_at.lock().unwrap().get(&as_of_slot) {
            return Ok(rows.clone());
        }
        Ok(self.mint_balances.lock().unwrap().clone())
    }

    pub async fn get_mint_balances_for_unpinned_reconciliation(
        &self,
        as_of_slot: u64,
    ) -> Result<Vec<MintDbBalance>, StorageError> {
        self.check_should_fail("get_mint_balances_for_unpinned_reconciliation")?;
        *self.last_reconciliation_slot.lock().unwrap() = Some(as_of_slot);
        match self.unpinned_mint_balances.lock().unwrap().clone() {
            Some(rows) => Ok(rows),
            None => Ok(self.mint_balances.lock().unwrap().clone()),
        }
    }

    /// Slot the last reconciliation balance read was bounded by.
    pub fn last_reconciliation_slot(&self) -> Option<u64> {
        *self.last_reconciliation_slot.lock().unwrap()
    }

    /// Reads the mints map, mirroring the Postgres query's `mints` table source.
    pub async fn get_mint_addresses(&self) -> Result<Vec<(String, String)>, StorageError> {
        self.check_should_fail("get_mint_addresses")?;
        Ok(self
            .mints
            .lock()
            .unwrap()
            .values()
            .map(|m| (m.mint_address.clone(), m.token_program.clone()))
            .collect())
    }

    /// Mirrors the Postgres query: history mints, deposit mints and the mints of withdrawals with
    /// an observed release, across every store, minus `mints`.
    pub async fn get_unlisted_mints(&self) -> Result<Vec<String>, StorageError> {
        self.check_should_fail("get_unlisted_mints")?;
        let mut found: std::collections::BTreeSet<String> = self
            .mint_status_history
            .lock()
            .unwrap()
            .iter()
            .map(|h| h.mint_address.clone())
            .collect();
        {
            let pending = self.pending_transactions.lock().unwrap();
            let singles = self.inserted_single_transactions.lock().unwrap();
            let batches = self.inserted_transactions.lock().unwrap();
            let released = self.observed_releases.lock().unwrap();
            found.extend(
                pending
                    .iter()
                    .chain(singles.iter())
                    .chain(batches.iter().flatten())
                    .filter(|t| match t.transaction_type {
                        TransactionType::Deposit => true,
                        TransactionType::Withdrawal => t
                            .withdrawal_nonce
                            .is_some_and(|nonce| released.contains_key(&nonce)),
                    })
                    .map(|t| t.mint.clone()),
            );
        }
        let listed = self.mints.lock().unwrap();
        Ok(found
            .into_iter()
            .filter(|mint| !listed.contains_key(mint))
            .collect())
    }

    pub async fn get_in_flight_amounts_by_mint(
        &self,
        custody_slot: Option<u64>,
        supply_anchor: Option<u64>,
    ) -> Result<Vec<MintInFlightAmount>, StorageError> {
        self.check_should_fail("get_in_flight_amounts_by_mint")?;
        *self.last_envelope_bounds.lock().unwrap() = Some((custody_slot, supply_anchor));
        // Mirror the Postgres query: per mint, unsettled deposits into the envelope and, into the
        // adjustment, settled deposits above the custody slot and withdrawals above the supply
        // anchor whose release was seen by the custody slot, across every store, deduped by id.
        let released_by_custody: std::collections::HashSet<i64> = match custody_slot {
            Some(custody_slot) => {
                let custody_slot = i64::try_from(custody_slot).unwrap_or(i64::MAX);
                self.observed_releases
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|release| release.slot <= custody_slot)
                    .map(|release| release.withdrawal_nonce)
                    .collect()
            }
            None => std::collections::HashSet::new(),
        };
        let mut seen_ids = std::collections::HashSet::new();
        let mut sums: HashMap<String, (BigDecimal, BigDecimal)> = HashMap::new();
        {
            let pending = self.pending_transactions.lock().unwrap();
            let singles = self.inserted_single_transactions.lock().unwrap();
            let batches = self.inserted_transactions.lock().unwrap();
            for t in pending
                .iter()
                .chain(singles.iter())
                .chain(batches.iter().flatten())
            {
                if !seen_ids.insert(t.id) {
                    continue;
                }
                let in_envelope = t.transaction_type == TransactionType::Deposit
                    && matches!(
                        t.status,
                        TransactionStatus::Pending
                            | TransactionStatus::Processing
                            | TransactionStatus::Parked
                            | TransactionStatus::PendingRemint
                    );
                let counts = match t.transaction_type {
                    TransactionType::Deposit => {
                        custody_slot.is_some_and(|b| t.slot > i64::try_from(b).unwrap_or(i64::MAX))
                    }
                    TransactionType::Withdrawal => {
                        supply_anchor.is_some_and(|b| t.slot > i64::try_from(b).unwrap_or(i64::MAX))
                            && t.withdrawal_nonce
                                .is_some_and(|nonce| released_by_custody.contains(&nonce))
                    }
                };
                if !in_envelope && !counts {
                    continue;
                }
                let entry = sums.entry(t.mint.clone()).or_default();
                let amount = BigDecimal::from(t.amount.value());
                if in_envelope {
                    entry.0 += amount;
                } else {
                    entry.1 += amount;
                }
            }
        }
        Ok(sums
            .into_iter()
            .map(
                |(mint_address, (in_flight_amount, adjustment_amount))| MintInFlightAmount {
                    mint_address,
                    in_flight_amount,
                    adjustment_amount,
                },
            )
            .collect())
    }

    pub async fn set_reconciliation_halt(&self, reason: &str) -> Result<(), StorageError> {
        let delay = self
            .delays
            .lock()
            .unwrap()
            .get("set_reconciliation_halt")
            .copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        self.check_should_fail("set_reconciliation_halt")?;
        *self.reconciliation_halt.lock().unwrap() = Some(HaltInfo {
            reason: reason.to_string(),
            halted_at: Utc::now(),
            insolvency: true,
        });
        Ok(())
    }

    pub async fn set_outage_halt(&self, reason: &str) -> Result<bool, StorageError> {
        let delay = self.delays.lock().unwrap().get("set_outage_halt").copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        self.check_should_fail("set_outage_halt")?;
        let mut halt = self.reconciliation_halt.lock().unwrap();
        // Mirror the conditional upsert: an active insolvency halt is kept.
        if halt.as_ref().is_some_and(|h| h.insolvency) {
            return Ok(false);
        }
        *halt = Some(HaltInfo {
            reason: reason.to_string(),
            halted_at: Utc::now(),
            insolvency: false,
        });
        Ok(true)
    }

    /// Same rules as the Postgres query: own-type in-flight rows, failed withdrawals, observed releases.
    pub fn get_resync_blockers(
        &self,
        own: TransactionType,
    ) -> Result<ResyncBlockers, StorageError> {
        self.check_should_fail("get_resync_blockers")?;
        // Taken before the rows, in the same lock order as `wipe_program`.
        let own_program = match own {
            TransactionType::Deposit => crate::config::ProgramType::Escrow,
            TransactionType::Withdrawal => crate::config::ProgramType::Withdraw,
        };
        let (marker_floor, marker_ceiling) = match self.unfinished_resync.lock().unwrap().as_deref()
        {
            Some(key) if key == crate::indexer::checkpoint::program_key(own_program) => (
                *self.resync_earliest_slot.lock().unwrap(),
                *self.resync_latest_slot.lock().unwrap(),
            ),
            _ => (None, None),
        };
        let journaled = |id: i64| {
            let has = |map: &Arc<Mutex<ReleaseSignatureMap>>| {
                map.lock()
                    .unwrap()
                    .get(&id)
                    .is_some_and(|sigs| !sigs.is_empty())
            };
            has(&self.release_signatures) || has(&self.remint_signatures)
        };
        let rows = self.pending_transactions.lock().unwrap();
        let unsettled_work = rows.iter().any(|t| {
            t.transaction_type == own
                && match t.status {
                    TransactionStatus::Processing
                    | TransactionStatus::PendingRemint
                    | TransactionStatus::ManualReview => true,
                    TransactionStatus::Completed
                    | TransactionStatus::Failed
                    | TransactionStatus::FailedReminted => false,
                    TransactionStatus::Pending | TransactionStatus::Parked => journaled(t.id),
                }
        });
        let failed_withdrawals = rows.iter().any(|t| {
            t.transaction_type == TransactionType::Withdrawal
                && t.status == TransactionStatus::Failed
        });
        Ok(ResyncBlockers {
            unsettled_work,
            failed_withdrawals,
            observed_releases: !self.observed_releases.lock().unwrap().is_empty(),
            earliest_slot: rows
                .iter()
                .filter(|t| t.transaction_type == own)
                .map(|t| t.slot)
                .chain(marker_floor)
                .min(),
            latest_slot: rows
                .iter()
                .filter(|t| t.transaction_type == own)
                .map(|t| t.slot)
                .chain(marker_ceiling)
                .max(),
        })
    }

    /// Same selection and paging as the Postgres query.
    pub fn get_serviced_rows(
        &self,
        own: TransactionType,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<ServicedRow>, StorageError> {
        self.check_should_fail("get_serviced_rows")?;
        let status = match own {
            TransactionType::Deposit => TransactionStatus::Completed,
            TransactionType::Withdrawal => TransactionStatus::FailedReminted,
        };
        let mut rows: Vec<ServicedRow> = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.transaction_type == own && t.status == status && t.id > after_id)
            .map(|t| ServicedRow {
                id: t.id,
                signature: t.signature.clone(),
                instruction_index: t.instruction_index,
                inner_index: t.inner_index,
            })
            .collect();
        rows.sort_by_key(|r| r.id);
        rows.truncate(usize::try_from(limit).unwrap_or(0));
        Ok(rows)
    }

    pub async fn is_reconciliation_halted(&self) -> Result<Option<HaltInfo>, StorageError> {
        self.check_should_fail("is_reconciliation_halted")?;
        Ok(self.reconciliation_halt.lock().unwrap().clone())
    }

    pub async fn clear_reconciliation_halt(&self) -> Result<(), StorageError> {
        self.check_should_fail("clear_reconciliation_halt")?;
        *self.reconciliation_halt.lock().unwrap() = None;
        Ok(())
    }

    pub async fn get_orphan_deposit_ids(&self) -> Result<Vec<i64>, StorageError> {
        self.check_should_fail("get_orphan_deposit_ids")?;
        // Same checkpoint bound as Postgres: an uncovered deposit is not judged yet.
        let escrow_checkpoint = self
            .committed_checkpoints
            .lock()
            .unwrap()
            .get(&crate::indexer::checkpoint::program_key(
                crate::config::ProgramType::Escrow,
            ))
            .copied();
        // Mirror Postgres, which scans the whole `transactions` table regardless
        // of status: union every transaction store the mock holds, deduped by id.
        let deposits: Vec<DbTransaction> = {
            let pending = self.pending_transactions.lock().unwrap();
            let singles = self.inserted_single_transactions.lock().unwrap();
            let batches = self.inserted_transactions.lock().unwrap();
            let mut seen_ids = std::collections::HashSet::new();
            pending
                .iter()
                .chain(singles.iter())
                .chain(batches.iter().flatten())
                .filter(|t| t.transaction_type == TransactionType::Deposit)
                .filter(|t| escrow_checkpoint.is_some_and(|cp| t.slot <= cp as i64))
                .filter(|t| seen_ids.insert(t.id))
                .cloned()
                .collect()
        };
        let mut ids = Vec::new();
        for t in deposits {
            let status = self.get_mint_status_at_slot(&t.mint, t.slot).await?;
            if !matches!(status, MintStatusAtSlot::Allowed) {
                ids.push(t.id);
            }
        }
        ids.sort();
        Ok(ids)
    }

    pub async fn close(&self) -> Result<(), StorageError> {
        Ok(())
    }

    pub async fn count_pending_transactions(
        &self,
        transaction_type: TransactionType,
    ) -> Result<super::count_pending_transactions::PendingBacklog, StorageError> {
        let pending = self.pending_transactions.lock().unwrap();
        let rows = pending.iter().filter(|t| {
            t.transaction_type == transaction_type && t.status == TransactionStatus::Pending
        });
        let mut backlog = super::count_pending_transactions::PendingBacklog::default();
        for row in rows {
            if row.confidential_undecrypted {
                backlog.undecrypted += 1;
            } else if row.not_before.is_none_or(|at| at <= Utc::now()) {
                backlog.claimable += 1;
            } else if !row.confidential {
                backlog.public_waiting += 1;
                let age = row
                    .wait_started_at
                    .map_or(0, |at| (Utc::now() - at).num_seconds().max(0));
                backlog.oldest_public_wait_secs = backlog.oldest_public_wait_secs.max(age);
            }
        }
        Ok(backlog)
    }

    pub fn get_completed_withdrawal_nonces(
        &self,
        min_nonce: u64,
        max_nonce: u64,
    ) -> Result<Vec<u64>, StorageError> {
        let nonces: Vec<u64> = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|t| {
                t.transaction_type == TransactionType::Withdrawal
                    && t.status == TransactionStatus::Completed
                    && t.withdrawal_nonce.is_some()
            })
            .filter_map(|t| t.withdrawal_nonce.map(|n| n as u64))
            .filter(|n| n >= &min_nonce && n < &max_nonce)
            .collect();
        Ok(nonces)
    }

    pub async fn get_channel_fence(&self) -> Result<Option<FenceRecord>, StorageError> {
        self.check_should_fail("get_channel_fence")?;
        let checkpoint = self
            .committed_checkpoints
            .lock()
            .unwrap()
            .get("withdraw")
            .copied();
        Ok(self
            .channel_fences
            .lock()
            .unwrap()
            .get("withdraw")
            .map(|fence| FenceRecord {
                checkpoint: checkpoint.unwrap_or(fence.slot).max(fence.slot),
                fence: fence.clone(),
            }))
    }

    pub async fn get_newest_known_mint_signatures(
        &self,
        mint: &str,
        kind: TransactionType,
    ) -> Result<Vec<String>, StorageError> {
        self.check_should_fail("get_newest_known_mint_signatures")?;
        let rows = self.pending_transactions.lock().unwrap();
        let status = match kind {
            TransactionType::Deposit => TransactionStatus::Completed,
            TransactionType::Withdrawal => TransactionStatus::FailedReminted,
        };
        Ok(rows
            .iter()
            .filter(|t| t.mint == mint && t.transaction_type == kind && t.status == status)
            .filter_map(|t| match kind {
                TransactionType::Deposit => t.counterpart_signature.clone(),
                TransactionType::Withdrawal => t.landed_remint_signature.clone(),
            })
            .next_back()
            .into_iter()
            .collect())
    }

    pub async fn insert_consumed_mints(
        &self,
        mints: &[DbConsumedMint],
    ) -> Result<(), StorageError> {
        self.check_should_fail("insert_consumed_mints")?;
        let mut store = self.consumed_mints.lock().unwrap();
        for mint in mints {
            store
                .entry(mint.source_event_id.clone())
                .or_insert_with(|| mint.clone());
        }
        Ok(())
    }

    pub async fn get_consumed_mints(&self) -> Result<Vec<DbConsumedMint>, StorageError> {
        self.check_should_fail("get_consumed_mints")?;
        Ok(self
            .consumed_mints
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect())
    }

    pub async fn get_max_withdrawal_nonce(&self) -> Result<Option<u64>, StorageError> {
        self.check_should_fail("get_max_withdrawal_nonce")?;
        Ok(self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.transaction_type == TransactionType::Withdrawal)
            .filter_map(|t| t.withdrawal_nonce)
            .max()
            .map(|nonce| nonce as u64))
    }

    pub async fn try_mark_reminted(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
        remint_signature: String,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_mark_reminted")?;
        let mut rows = self.pending_transactions.lock().unwrap();
        let Some(txn) = rows.iter_mut().find(|t| {
            t.id == transaction_id
                && matches!(
                    t.status,
                    TransactionStatus::Processing | TransactionStatus::PendingRemint
                )
                && t.updated_at == expected_updated_at
        }) else {
            return Ok(false);
        };
        let now = Utc::now();
        txn.status = TransactionStatus::FailedReminted;
        txn.landed_remint_signature = Some(remint_signature);
        txn.processed_at = Some(now);
        txn.updated_at = now;
        Ok(true)
    }

    pub async fn get_withdrawal_by_nonce(
        &self,
        nonce: u64,
    ) -> Result<Option<DbTransaction>, StorageError> {
        self.check_should_fail("get_withdrawal_by_nonce")?;
        Ok(self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|t| {
                t.transaction_type == TransactionType::Withdrawal
                    && t.withdrawal_nonce == Some(nonce as i64)
            })
            .cloned())
    }

    /// Mirror `set_pending_remint_internal`: transition a Processing row to
    /// PendingRemint and store the finality-check payload. Replaying an
    /// identical payload on an already-PendingRemint row succeeds; any other
    /// status, a different payload, or a missing row is a guard miss, matching
    /// the Postgres semantics. Honors `should_fail("set_pending_remint")`.
    pub async fn set_pending_remint(
        &self,
        transaction_id: i64,
        remint_signatures: Vec<String>,
        remint_last_valid_block_heights: Vec<i64>,
        deadline_at: DateTime<Utc>,
        release_refused_on_chain: bool,
    ) -> Result<(), StorageError> {
        self.check_should_fail("set_pending_remint")?;

        {
            let mut rows = self.pending_transactions.lock().unwrap();
            let row = rows
                .iter_mut()
                .find(|t| t.id == transaction_id)
                .ok_or_else(|| StorageError::DatabaseError {
                    message: format!("no row for id {transaction_id}"),
                })?;
            let replay = row.status == TransactionStatus::PendingRemint
                && row.remint_signatures.as_ref() == Some(&remint_signatures);
            if row.status != TransactionStatus::Processing && !replay {
                return Err(StorageError::DatabaseError {
                    message: format!(
                        "id {transaction_id} is {:?}, not a PendingRemint transition",
                        row.status
                    ),
                });
            }
            row.status = TransactionStatus::PendingRemint;
            row.remint_signatures = Some(remint_signatures.clone());
            row.remint_last_valid_block_heights = Some(remint_last_valid_block_heights.clone());
            row.pending_remint_deadline_at = Some(deadline_at);
            row.release_refused_on_chain = release_refused_on_chain;
            row.updated_at = Utc::now();

            // Keep the rehydration list in step, so `get_pending_remint_transactions`
            // sees the row exactly as a restart would.
            let transitioned = row.clone();
            let mut rehydrate = self.pending_remint_transactions.lock().unwrap();
            match rehydrate.iter_mut().find(|t| t.id == transaction_id) {
                Some(existing) => *existing = transitioned,
                None => rehydrate.push(transitioned),
            }
        }

        self.pending_remint_signatures.lock().unwrap().push((
            transaction_id,
            remint_signatures,
            remint_last_valid_block_heights,
            deadline_at,
            release_refused_on_chain,
        ));
        Ok(())
    }

    /// Status of one row. `pending_transactions` is the live mirror of the
    /// table, so it wins; `pending_remint_transactions` is the fallback for
    /// tests that only seeded the rehydration list.
    pub async fn get_transaction_status(
        &self,
        transaction_id: i64,
    ) -> Result<Option<TransactionStatus>, StorageError> {
        self.check_should_fail("get_transaction_status")?;
        if let Some(txn) = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.id == transaction_id)
        {
            return Ok(Some(txn.status));
        }
        Ok(self
            .pending_remint_transactions
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.id == transaction_id)
            .map(|t| t.status))
    }

    /// Update the in-memory pending_remint row for `transaction_id` with the
    /// new attempt counter and deadline. Returns `RowNotFound` if no row
    /// exists, matching the Postgres semantics so a test can observe a
    /// missing-row failure. Honors `should_fail("bump_pending_remint_finality_attempt")`.
    pub async fn bump_pending_remint_finality_attempt(
        &self,
        transaction_id: i64,
        attempts: i32,
        new_deadline: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        self.check_should_fail("bump_pending_remint_finality_attempt")?;
        let mut rows = self.pending_remint_transactions.lock().unwrap();
        let row = rows
            .iter_mut()
            .find(|t| t.id == transaction_id)
            .ok_or_else(|| StorageError::DatabaseError {
                message: format!("no PendingRemint row for id {transaction_id}"),
            })?;
        row.finality_check_attempts = attempts;
        row.pending_remint_deadline_at = Some(new_deadline);
        Ok(())
    }

    /// Mirror `record_remint_result_internal`: flip a PendingRemint row to
    /// FailedReminted and store the signature. The status guard means a row
    /// that already moved on is RowNotFound, matching Postgres semantics.
    /// Honors `should_fail("record_remint_result")`.
    pub async fn record_remint_result(
        &self,
        transaction_id: i64,
        remint_signature: String,
    ) -> Result<(), StorageError> {
        self.check_should_fail("record_remint_result")?;
        let mut rows = self.pending_remint_transactions.lock().unwrap();
        let row = rows
            .iter_mut()
            .find(|t| t.id == transaction_id && t.status == TransactionStatus::PendingRemint)
            .ok_or_else(|| StorageError::DatabaseError {
                message: format!("no PendingRemint row for id {transaction_id}"),
            })?;
        row.status = TransactionStatus::FailedReminted;
        row.landed_remint_signature = Some(remint_signature);
        row.processed_at = Some(Utc::now());
        Ok(())
    }

    pub async fn count_pending_remint_transactions(
        &self,
        after_id: i64,
    ) -> Result<i64, StorageError> {
        self.check_should_fail("count_pending_remint_transactions")?;
        let pending = self.pending_remint_transactions.lock().unwrap();
        let count = pending
            .iter()
            .filter(|t| t.status == TransactionStatus::PendingRemint && t.id > after_id)
            .count();
        Ok(count as i64)
    }

    pub async fn get_pending_remint_transactions(
        &self,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, StorageError> {
        self.check_should_fail("get_pending_remint_transactions")?;
        // Match the Postgres query's status filter: a row that already moved to
        // FailedReminted (via record_remint_result) is not re-hydrated, so a
        // landed remint cannot be replayed on restart.
        let pending = self.pending_remint_transactions.lock().unwrap();
        let mut page: Vec<DbTransaction> = pending
            .iter()
            .filter(|t| t.status == TransactionStatus::PendingRemint && t.id > after_id)
            .cloned()
            .collect();
        page.sort_by_key(|t| t.id);
        page.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        Ok(page)
    }

    pub async fn unreleased_withdrawal_nonce_bounds(
        &self,
        min_nonce: i64,
    ) -> Result<Option<(i64, i64)>, StorageError> {
        self.unreleased_bounds_floors
            .lock()
            .unwrap()
            .push(min_nonce);
        self.check_should_fail("unreleased_withdrawal_nonce_bounds")?;
        let pending = self.pending_transactions.lock().unwrap();
        // Mirror the SQL's complement-of-terminal status set.
        let nonces: Vec<i64> = pending
            .iter()
            .filter(|txn| {
                txn.transaction_type == TransactionType::Withdrawal
                    && matches!(
                        txn.status,
                        TransactionStatus::Pending
                            | TransactionStatus::Processing
                            | TransactionStatus::Parked
                            | TransactionStatus::PendingRemint
                            | TransactionStatus::ManualReview
                    )
            })
            // A NULL nonce is skipped by MIN/MAX, so it sets no bound here either.
            .filter_map(|txn| txn.withdrawal_nonce)
            .filter(|nonce| *nonce >= min_nonce)
            .collect();

        Ok(match (nonces.iter().min(), nonces.iter().max()) {
            (Some(lowest), Some(highest)) => Some((*lowest, *highest)),
            _ => None,
        })
    }

    pub async fn quarantine_active_withdrawals(
        &self,
        exclude_id: Option<i64>,
        min_nonce: Option<i64>,
    ) -> Result<u64, StorageError> {
        self.check_should_fail("quarantine_active_withdrawals")?;
        // Snapshot the journal before taking the row lock so the two guards are
        // never held at once.
        let journal = self.release_signatures.lock().unwrap().clone();
        let mut pending = self.pending_transactions.lock().unwrap();
        let mut affected = 0u64;
        for txn in pending.iter_mut() {
            // Mirror the SQL's active-status set: pending, processing, parked.
            let quarantinable = matches!(
                txn.status,
                TransactionStatus::Pending
                    | TransactionStatus::Processing
                    | TransactionStatus::Parked
            );
            let excluded = exclude_id.is_some_and(|id| txn.id == id);
            // A NULL nonce fails the SQL comparison, so it is never swept
            // once a floor is set.
            let above_floor = min_nonce
                .is_none_or(|floor| txn.withdrawal_nonce.is_some_and(|nonce| nonce >= floor));
            if txn.transaction_type == TransactionType::Withdrawal
                && quarantinable
                && !excluded
                && above_floor
            {
                txn.status = TransactionStatus::ManualReview;
                // Mirror the SQL COALESCE: journalled release signatures are
                // carried onto the row so the reconcile sweep can still see it.
                if let Some(stored) = journal.get(&txn.id).filter(|s| !s.is_empty()) {
                    let (sigs, heights): (Vec<String>, Vec<i64>) = stored
                        .iter()
                        .map(|e| (e.signature.clone(), e.last_valid_block_height))
                        .unzip();
                    txn.remint_signatures = Some(sigs);
                    txn.remint_last_valid_block_heights = Some(heights);
                }
                affected += 1;
            }
        }
        Ok(affected)
    }

    pub async fn get_stale_processing_transactions(
        &self,
        threshold: std::time::Duration,
        limit: i64,
        transaction_type: TransactionType,
    ) -> Result<Vec<DbTransaction>, StorageError> {
        self.check_should_fail("get_stale_processing_transactions")?;
        let threshold_chrono = chrono::Duration::from_std(threshold)
            // Defensive: an overflowing Duration falls back to a 1-day cutoff.
            .unwrap_or_else(|_| chrono::Duration::days(1));
        let cutoff = Utc::now() - threshold_chrono;
        let pending = self.pending_transactions.lock().unwrap();
        // Mirrors the Postgres type filter: recovery only sees its own row type.
        let mut matched: Vec<DbTransaction> = pending
            .iter()
            .filter(|t| {
                t.transaction_type == transaction_type
                    && t.status == TransactionStatus::Processing
                    && t.updated_at < cutoff
            })
            .cloned()
            .collect();
        matched.sort_by_key(|t| t.updated_at);
        matched.truncate(limit as usize);
        Ok(matched)
    }

    pub async fn try_requeue_processing(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_requeue_processing")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.status == TransactionStatus::Processing
                && txn.updated_at == expected_updated_at
            {
                txn.status = TransactionStatus::Pending;
                txn.recovery_requeue_attempts += 1;
                txn.updated_at = Utc::now();
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn requeue_halted_claim(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("requeue_halted_claim")?;
        // Snapshot the other guards first so no two locks are held at once.
        let halted = self.reconciliation_halt.lock().unwrap().is_some();
        let journaled = self
            .release_signatures
            .lock()
            .unwrap()
            .get(&transaction_id)
            .is_some_and(|sigs| !sigs.is_empty());
        if !halted || journaled {
            return Ok(false);
        }
        let mut pending = self.pending_transactions.lock().unwrap();
        let Some(txn) = pending.iter_mut().find(|t| {
            t.id == transaction_id
                && t.status == TransactionStatus::Processing
                && t.updated_at == expected_updated_at
        }) else {
            return Ok(false);
        };
        txn.status = TransactionStatus::Pending;
        txn.updated_at = Utc::now();
        Ok(true)
    }

    pub async fn requeue_unclaimed(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("requeue_unclaimed")?;
        let journaled = self
            .release_signatures
            .lock()
            .unwrap()
            .get(&transaction_id)
            .is_some_and(|sigs| !sigs.is_empty());
        if journaled {
            return Ok(false);
        }
        let mut pending = self.pending_transactions.lock().unwrap();
        let Some(txn) = pending.iter_mut().find(|t| {
            t.id == transaction_id
                && t.status == TransactionStatus::Processing
                && t.updated_at == expected_updated_at
        }) else {
            return Ok(false);
        };
        txn.status = TransactionStatus::Pending;
        txn.updated_at = Utc::now();
        Ok(true)
    }

    pub async fn try_requeue_prebroadcast(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
        max_attempts: i32,
    ) -> Result<RequeueOutcome, StorageError> {
        self.check_should_fail("try_requeue_prebroadcast")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.status == TransactionStatus::Processing
                && txn.updated_at == expected_updated_at
            {
                // The capped write still matches the row, so the trigger bumps it.
                if txn.recovery_requeue_attempts >= max_attempts {
                    txn.updated_at = Utc::now();
                    return Ok(RequeueOutcome::AtCap {
                        lease: txn.updated_at,
                    });
                }
                txn.status = TransactionStatus::Pending;
                txn.recovery_requeue_attempts += 1;
                txn.updated_at = Utc::now();
                return Ok(RequeueOutcome::Requeued {
                    attempts: txn.recovery_requeue_attempts,
                });
            }
        }
        Ok(RequeueOutcome::NotProcessing)
    }

    pub async fn try_park_processing(&self, transaction_id: i64) -> Result<bool, StorageError> {
        self.check_should_fail("try_park_processing")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && matches!(
                    txn.status,
                    TransactionStatus::Processing | TransactionStatus::Parked
                )
            {
                txn.status = TransactionStatus::Parked;
                txn.updated_at = Utc::now();
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn try_unpark_to_processing(
        &self,
        transaction_id: i64,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        self.check_should_fail("try_unpark_to_processing")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id && txn.status == TransactionStatus::Parked {
                txn.status = TransactionStatus::Processing;
                txn.updated_at = Utc::now();
                return Ok(Some(txn.updated_at));
            }
        }
        Ok(None)
    }

    pub async fn get_stale_parked_transactions(
        &self,
        threshold: std::time::Duration,
        limit: i64,
        transaction_type: TransactionType,
    ) -> Result<Vec<DbTransaction>, StorageError> {
        self.check_should_fail("get_stale_parked_transactions")?;
        let threshold_chrono = chrono::Duration::from_std(threshold)
            // Defensive: an overflowing Duration falls back to a 1-day cutoff.
            .unwrap_or_else(|_| chrono::Duration::days(1));
        let cutoff = Utc::now() - threshold_chrono;
        let pending = self.pending_transactions.lock().unwrap();
        // Mirrors the Postgres type filter: recovery only sees its own row type.
        let mut matched: Vec<DbTransaction> = pending
            .iter()
            .filter(|t| {
                t.transaction_type == transaction_type
                    && t.status == TransactionStatus::Parked
                    && t.updated_at < cutoff
            })
            .cloned()
            .collect();
        matched.sort_by_key(|t| t.updated_at);
        matched.truncate(limit as usize);
        Ok(matched)
    }

    pub async fn try_requeue_parked(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_requeue_parked")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.status == TransactionStatus::Parked
                && txn.updated_at == expected_updated_at
            {
                txn.status = TransactionStatus::Pending;
                txn.updated_at = Utc::now();
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn try_fail_processing(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_fail_processing")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.status == TransactionStatus::Processing
                && txn.updated_at == expected_updated_at
            {
                txn.status = TransactionStatus::Failed;
                let now = Utc::now();
                txn.processed_at = Some(now);
                txn.updated_at = now;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn try_complete_processing(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
        counterpart_signature: Option<String>,
        release_signatures: Option<Vec<String>>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_complete_processing")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.status == TransactionStatus::Processing
                && txn.updated_at == expected_updated_at
            {
                txn.status = TransactionStatus::Completed;
                if counterpart_signature.is_some() {
                    txn.counterpart_signature = counterpart_signature;
                }
                // COALESCE: only overwrite when a list is supplied, never wipe.
                if let Some(sigs) = release_signatures {
                    self.completed_release_signatures
                        .lock()
                        .unwrap()
                        .insert(transaction_id, sigs);
                }
                let now = Utc::now();
                txn.processed_at = Some(now);
                txn.updated_at = now;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Mirror `get_released_withdrawals_internal`: processing withdrawals with a journal,
    /// no refund claimed or landed, keyed forward from `after_id`.
    pub async fn get_released_withdrawals(
        &self,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<ReleasedWithdrawal>, StorageError> {
        self.check_should_fail("get_released_withdrawals")?;
        let journal = self.release_signatures.lock().unwrap();
        let claimed = self.remint_signatures.lock().unwrap();
        let pending = self.pending_transactions.lock().unwrap();
        let mut matched: Vec<ReleasedWithdrawal> = pending
            .iter()
            .filter(|t| t.transaction_type == TransactionType::Withdrawal)
            .filter(|t| t.status == TransactionStatus::Processing)
            .filter(|t| t.landed_remint_signature.is_none())
            .filter(|t| claimed.get(&t.id).is_none_or(|sigs| sigs.is_empty()))
            .filter(|t| t.id > after_id)
            .filter_map(|t| {
                let sigs = journal.get(&t.id).filter(|sigs| !sigs.is_empty())?;
                Some(ReleasedWithdrawal {
                    id: t.id,
                    updated_at: t.updated_at,
                    signatures: sigs.iter().map(|s| s.signature.clone()).collect(),
                })
            })
            .collect();
        matched.sort_by_key(|r| r.id);
        matched.truncate(limit as usize);
        Ok(matched)
    }

    /// Mirror `get_stalled_withdrawals_with_signatures_internal`, including the
    /// evidence predicates: a missing nonce, an absent/empty signature array, or
    /// a missing heights array makes the row unclassifiable, so it is not
    /// returned. A row whose refund was already claimed or landed is excluded
    /// too, so a release promotion cannot pay the nonce a second time.
    pub async fn get_stalled_withdrawals_with_signatures(
        &self,
        status: TransactionStatus,
        after_id: i64,
        limit: i64,
    ) -> Result<Vec<DbTransaction>, StorageError> {
        self.check_should_fail("get_stalled_withdrawals_with_signatures")?;
        let claimed = self.remint_signatures.lock().unwrap();
        let pending = self.pending_transactions.lock().unwrap();
        let mut matched: Vec<DbTransaction> = pending
            .iter()
            .filter(|t| t.transaction_type == TransactionType::Withdrawal && t.status == status)
            .filter(|t| t.withdrawal_nonce.is_some())
            .filter(|t| t.remint_signatures.as_ref().is_some_and(|s| !s.is_empty()))
            .filter(|t| t.remint_last_valid_block_heights.is_some())
            .filter(|t| t.landed_remint_signature.is_none())
            .filter(|t| claimed.get(&t.id).is_none_or(|sigs| sigs.is_empty()))
            .filter(|t| t.id > after_id)
            .cloned()
            .collect();
        matched.sort_by_key(|t| t.id);
        matched.truncate(limit as usize);
        Ok(matched)
    }

    /// Mirror `try_complete_stalled_withdrawal_internal`: the source status is
    /// pinned to the two stalled statuses regardless of what the caller binds.
    pub async fn try_complete_stalled_withdrawal(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
        from_status: TransactionStatus,
        counterpart_signature: Option<String>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_complete_stalled_withdrawal")?;
        let delay = self
            .delays
            .lock()
            .unwrap()
            .get("try_complete_stalled_withdrawal")
            .copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        if !matches!(
            from_status,
            TransactionStatus::ManualReview | TransactionStatus::PendingRemint
        ) {
            return Ok(false);
        }
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.transaction_type == TransactionType::Withdrawal
                && txn.status == from_status
                && txn.updated_at == expected_updated_at
            {
                txn.status = TransactionStatus::Completed;
                if counterpart_signature.is_some() {
                    txn.counterpart_signature = counterpart_signature;
                }
                let now = Utc::now();
                txn.processed_at = Some(now);
                txn.updated_at = now;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Mirror `try_quarantine_processing_internal`, `COALESCE` included: a
    /// `None` argument leaves the existing column value in place.
    pub async fn try_quarantine_processing(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
        remint_signatures: Option<Vec<String>>,
        remint_last_valid_block_heights: Option<Vec<i64>>,
        park_label: Option<&str>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("try_quarantine_processing")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        for txn in pending.iter_mut() {
            if txn.id == transaction_id
                && txn.status == TransactionStatus::Processing
                && txn.updated_at == expected_updated_at
            {
                txn.status = TransactionStatus::ManualReview;
                if remint_signatures.is_some() {
                    txn.remint_signatures = remint_signatures;
                }
                if remint_last_valid_block_heights.is_some() {
                    txn.remint_last_valid_block_heights = remint_last_valid_block_heights;
                }
                let mut sender = self.confidential_sender.lock().unwrap();
                match park_label {
                    Some(label) => sender.park_labels.insert(transaction_id, label.to_string()),
                    None => sender.park_labels.remove(&transaction_id),
                };
                drop(sender);
                let now = Utc::now();
                txn.processed_at = Some(now);
                txn.updated_at = now;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn insert_release_signature(
        &self,
        transaction_id: i64,
        signature: String,
        last_valid_block_height: i64,
        blockhash_slot: Option<i64>,
    ) -> Result<(), StorageError> {
        self.check_should_fail("insert_release_signature")?;
        let mut map = self.release_signatures.lock().unwrap();
        // Mirror Postgres `ON CONFLICT (signature) DO NOTHING`.
        if map_contains_signature(&map, &signature) {
            return Ok(());
        }
        map.entry(transaction_id).or_default().push(StoredSig {
            signature,
            last_valid_block_height,
            blockhash_slot,
        });
        Ok(())
    }

    /// Mirror `claim_and_persist_signature_internal`: CAS the row on
    /// `(id, Processing, updated_at)`; on a hit bump `updated_at`, persist the
    /// signature (mirroring the `ON CONFLICT (signature)` dedup) and return
    /// `Ok(Some(new_updated_at))`; on a miss return `Ok(None)` and persist
    /// nothing.
    pub async fn claim_and_persist_signature(
        &self,
        transaction_id: i64,
        expected_updated_at: DateTime<Utc>,
        signature: String,
        last_valid_block_height: i64,
        blockhash_slot: Option<i64>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        let delay = self
            .delays
            .lock()
            .unwrap()
            .get("claim_and_persist_signature")
            .copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        self.check_should_fail("claim_and_persist_signature")?;
        // Mirrors the SQL halt predicate; read before the row lock so the guards never nest.
        if self.reconciliation_halt.lock().unwrap().is_some() {
            return Ok(None);
        }
        // Scope the guard so it is released before the await below.
        let lease = {
            let mut pending = self.pending_transactions.lock().unwrap();
            let owned = pending.iter().any(|t| {
                t.id == transaction_id
                    && t.status == TransactionStatus::Processing
                    && t.updated_at == expected_updated_at
                    && t.landed_remint_signature.is_none()
            });
            // CAS miss: Postgres updates no row and never reaches the insert.
            if !owned {
                return Ok(None);
            }
            // A simulated insert failure rolls the whole transaction back in
            // Postgres, so it must abort here with no bump once the row is owned.
            self.check_should_fail("insert_release_signature")?;
            let lease = Utc::now();
            let txn = pending
                .iter_mut()
                .find(|t| {
                    t.id == transaction_id
                        && t.status == TransactionStatus::Processing
                        && t.updated_at == expected_updated_at
                })
                .expect("row present: ownership checked under the same lock");
            txn.updated_at = lease;
            lease
        };

        // Reuse the write-ahead insert (mirrors the ON CONFLICT (signature) dedup).
        self.insert_release_signature(
            transaction_id,
            signature,
            last_valid_block_height,
            blockhash_slot,
        )
        .await?;
        Ok(Some(lease))
    }

    pub async fn get_release_signatures(
        &self,
        transaction_id: i64,
    ) -> Result<Vec<StoredSig>, StorageError> {
        self.check_should_fail("get_release_signatures")?;
        Ok(self
            .release_signatures
            .lock()
            .unwrap()
            .get(&transaction_id)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn delete_release_signatures(&self, transaction_id: i64) -> Result<(), StorageError> {
        self.check_should_fail("delete_release_signatures")?;
        self.release_signatures
            .lock()
            .unwrap()
            .remove(&transaction_id);
        Ok(())
    }

    pub async fn delete_release_signature(
        &self,
        transaction_id: i64,
        signature: &str,
    ) -> Result<(), StorageError> {
        self.check_should_fail("delete_release_signature")?;
        let mut map = self.release_signatures.lock().unwrap();
        if let Some(signatures) = map.get_mut(&transaction_id) {
            signatures.retain(|stored| stored.signature != signature);
            if signatures.is_empty() {
                map.remove(&transaction_id);
            }
        }
        Ok(())
    }

    pub async fn insert_observed_releases_batch(
        &self,
        releases: &[DbObservedRelease],
    ) -> Result<(), StorageError> {
        self.check_should_fail("insert_observed_releases_batch")?;
        let mut store = self.observed_releases.lock().unwrap();
        for release in releases {
            // Mirror `ON CONFLICT (withdrawal_nonce) DO NOTHING`: first write wins.
            store
                .entry(release.withdrawal_nonce)
                .or_insert_with(|| release.clone());
        }
        Ok(())
    }

    pub async fn record_confidential_foreign_mints(
        &self,
        mints: &[String],
    ) -> Result<(), StorageError> {
        self.check_should_fail("record_confidential_foreign_mints")?;
        self.confidential_foreign_mints
            .lock()
            .unwrap()
            .extend(mints.iter().cloned());
        Ok(())
    }

    pub async fn get_confidential_foreign_mints(&self) -> Result<Vec<String>, StorageError> {
        self.check_should_fail("get_confidential_foreign_mints")?;
        Ok(self
            .confidential_foreign_mints
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect())
    }

    pub async fn get_confidential_poisoned_mints(&self) -> Result<Vec<String>, StorageError> {
        self.check_should_fail("get_confidential_poisoned_mints")?;
        // Rows the processor inserted count as well as seeded ones.
        let inserted = self.inserted_transactions.lock().unwrap().concat();
        let mut mints: Vec<String> = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .chain(&inserted)
            .filter(|row| row.confidential_undecrypted)
            .map(|row| row.mint.clone())
            .collect();
        mints.sort();
        mints.dedup();
        Ok(mints)
    }

    pub async fn get_confidential_undecrypted(
        &self,
        mint: &str,
    ) -> Result<Vec<(i64, Vec<u8>)>, StorageError> {
        self.check_should_fail("get_confidential_undecrypted")?;
        Ok(self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|row| row.confidential_undecrypted && row.mint == mint)
            .filter_map(|row| Some((row.id, row.confidential_raw.clone()?)))
            .collect())
    }

    pub async fn get_observed_release(
        &self,
        nonce: i64,
    ) -> Result<Option<DbObservedRelease>, StorageError> {
        self.check_should_fail("get_observed_release")?;
        Ok(self.observed_releases.lock().unwrap().get(&nonce).cloned())
    }

    pub async fn gc_stale_release_signatures(&self) -> Result<u64, StorageError> {
        self.check_should_fail("gc_stale_release_signatures")?;
        // Mirror the Postgres predicate: reclaim only sigs whose parent row is
        // terminal (completed, failed, failed_reminted). Every non-terminal row
        // keeps its write-ahead journal for the pre-mint gate to re-verify; a
        // sig with no matching row is retained, matching the SQL subquery.
        let terminal_ids: std::collections::HashSet<i64> = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|t| {
                matches!(
                    t.status,
                    TransactionStatus::Completed
                        | TransactionStatus::Failed
                        | TransactionStatus::FailedReminted
                )
            })
            .map(|t| t.id)
            .collect();
        let mut map = self.release_signatures.lock().unwrap();
        let mut removed = 0u64;
        map.retain(|txn_id, sigs| {
            if terminal_ids.contains(txn_id) {
                removed += sigs.len() as u64;
                false
            } else {
                true
            }
        });
        Ok(removed)
    }

    /// Mirror `claim_remint_attempt_internal`: retire the named proven-dead
    /// attempts, then take the one live slot the partial unique index allows.
    /// A moved parent, or a release recorded for the row's nonce, writes nothing at all.
    pub async fn claim_remint_attempt(
        &self,
        transaction_id: i64,
        signature: String,
        last_valid_block_height: i64,
        blockhash_slot: Option<i64>,
        superseded_signatures: &[String],
    ) -> Result<RemintClaim, StorageError> {
        self.check_should_fail("claim_remint_attempt")?;
        let nonce = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.id == transaction_id)
            .and_then(|t| t.withdrawal_nonce);
        if self
            .moved_remint_parents
            .lock()
            .unwrap()
            .contains(&transaction_id)
        {
            return Ok(RemintClaim::RowMoved);
        }
        if nonce.is_some_and(|nonce| self.observed_releases.lock().unwrap().contains_key(&nonce)) {
            return Ok(RemintClaim::ReleaseObserved);
        }
        let mut map = self.remint_signatures.lock().unwrap();
        let mut superseded = self.superseded_remint_signatures.lock().unwrap();

        // Compare-and-swap scoped to the observed attempts: a slot another
        // sender took in the meantime carries a signature we never classified,
        // so it can never be retired here.
        for stored in map.get(&transaction_id).into_iter().flatten() {
            if superseded_signatures.contains(&stored.signature) {
                superseded.insert(stored.signature.clone());
            }
        }

        // A lost claim still commits the supersedes above, matching Postgres:
        // `ON CONFLICT DO NOTHING` does not abort the surrounding transaction.
        let live = map
            .get(&transaction_id)
            .into_iter()
            .flatten()
            .any(|stored| !superseded.contains(&stored.signature));
        if live
            || self
                .foreign_remint_claims
                .lock()
                .unwrap()
                .contains(&transaction_id)
        {
            return Ok(RemintClaim::HeldElsewhere);
        }

        map.entry(transaction_id).or_default().push(StoredSig {
            signature,
            last_valid_block_height,
            blockhash_slot,
        });
        Ok(RemintClaim::Claimed)
    }

    pub async fn get_remint_signatures(
        &self,
        transaction_id: i64,
    ) -> Result<Vec<StoredSig>, StorageError> {
        self.check_should_fail("get_remint_signatures")?;
        Ok(self
            .remint_signatures
            .lock()
            .unwrap()
            .get(&transaction_id)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn delete_remint_signatures(&self, transaction_id: i64) -> Result<(), StorageError> {
        self.check_should_fail("delete_remint_signatures")?;
        let removed = self
            .remint_signatures
            .lock()
            .unwrap()
            .remove(&transaction_id);
        // Deleting the rows drops their `superseded` column values with them.
        let mut superseded = self.superseded_remint_signatures.lock().unwrap();
        for stored in removed.into_iter().flatten() {
            superseded.remove(&stored.signature);
        }
        Ok(())
    }

    pub async fn gc_stale_remint_signatures(&self) -> Result<u64, StorageError> {
        self.check_should_fail("gc_stale_remint_signatures")?;
        // Mirror the Postgres predicate: reclaim only sigs whose parent is
        // terminal; an unknown transaction id is kept, matching the subquery.
        // The SQL reads one table, so the live mirror wins over the rehydration
        // list for any row that appears in both.
        let live = self.pending_transactions.lock().unwrap();
        let rehydrate = self.pending_remint_transactions.lock().unwrap();
        let terminal_ids: std::collections::HashSet<i64> = live
            .iter()
            .chain(
                rehydrate
                    .iter()
                    .filter(|t| !live.iter().any(|l| l.id == t.id)),
            )
            .filter(|t| {
                matches!(
                    t.status,
                    TransactionStatus::Completed
                        | TransactionStatus::Failed
                        | TransactionStatus::FailedReminted
                )
            })
            .map(|t| t.id)
            .collect();
        drop(live);
        drop(rehydrate);
        let mut map = self.remint_signatures.lock().unwrap();
        let mut removed = 0u64;
        map.retain(|txn_id, sigs| {
            if terminal_ids.contains(txn_id) {
                removed += sigs.len() as u64;
                false
            } else {
                true
            }
        });
        Ok(removed)
    }
}

/// True if `signature` is already recorded for any transaction in the map.
fn map_contains_signature(map: &ReleaseSignatureMap, signature: &str) -> bool {
    map.values()
        .any(|sigs| sigs.iter().any(|s| s.signature == signature))
}

/// Where a history row sits in the chain. `None < Some` matches Postgres'
/// `COALESCE(inner_index, -1)`.
fn block_position(record: &DbMintStatus) -> (i64, i32, i32, Option<i32>) {
    (
        record.effective_slot,
        record.transaction_index,
        record.instruction_index,
        record.inner_index,
    )
}

// Confidential sender: balance waits, the read-freshness seed and rebalance requests.
impl MockStorage {
    pub async fn requeue_confidential_wait(
        &self,
        transaction_id: i64,
        lease: DateTime<Utc>,
        not_before: DateTime<Utc>,
        wait_started_at: DateTime<Utc>,
        expired_below: Option<u64>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("requeue_confidential_wait")?;
        let live = self
            .release_signatures
            .lock()
            .unwrap()
            .get(&transaction_id)
            .is_some_and(|sigs| {
                sigs.iter().any(|sig| {
                    expired_below.is_none_or(|h| sig.last_valid_block_height >= h as i64)
                })
            });
        if live {
            return Ok(false);
        }
        let mut pending = self.pending_transactions.lock().unwrap();
        let Some(txn) = pending.iter_mut().find(|t| {
            t.id == transaction_id
                && t.status == TransactionStatus::Processing
                && t.updated_at == lease
        }) else {
            return Ok(false);
        };
        txn.status = TransactionStatus::Pending;
        txn.not_before = Some(not_before);
        txn.wait_started_at = Some(txn.wait_started_at.unwrap_or(wait_started_at));
        txn.updated_at = Utc::now();
        Ok(true)
    }

    pub async fn has_unrecorded_release(
        &self,
        mint: &str,
        as_of_slot: u64,
        except_id: i64,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("has_unrecorded_release")?;
        let journals = self.release_signatures.lock().unwrap();
        let observed = self.observed_releases.lock().unwrap();
        Ok(self.pending_transactions.lock().unwrap().iter().any(|t| {
            t.transaction_type == TransactionType::Withdrawal
                && t.mint == mint
                && t.id != except_id
                && matches!(
                    t.status,
                    TransactionStatus::Processing | TransactionStatus::PendingRemint
                )
                && journals.get(&t.id).is_some_and(|sigs| !sigs.is_empty())
                && t.withdrawal_nonce
                    .and_then(|nonce| observed.get(&nonce))
                    .is_none_or(|r| r.slot as u64 > as_of_slot)
        }))
    }

    pub async fn refresh_release_lease(
        &self,
        transaction_id: i64,
        lease: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        self.check_should_fail("refresh_release_lease")?;
        let mut pending = self.pending_transactions.lock().unwrap();
        let Some(txn) = pending.iter_mut().find(|t| {
            t.id == transaction_id
                && t.status == TransactionStatus::Processing
                && t.updated_at == lease
        }) else {
            return Ok(None);
        };
        txn.updated_at = Utc::now().max(lease + chrono::Duration::microseconds(1));
        Ok(Some(txn.updated_at))
    }

    pub async fn oldest_confidential_park(&self) -> Result<Option<DateTime<Utc>>, StorageError> {
        self.check_should_fail("oldest_confidential_park")?;
        Ok(self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|t| {
                t.confidential
                    && t.status == TransactionStatus::ManualReview
                    && t.transaction_type == TransactionType::Withdrawal
            })
            .map(|t| t.updated_at)
            .min())
    }

    pub async fn set_confidential_park_label(
        &self,
        transaction_id: i64,
        label: &str,
    ) -> Result<(), StorageError> {
        self.check_should_fail("set_confidential_park_label")?;
        // The row's updated_at trigger fires on this write as on any other.
        let waiting = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter_mut()
            .find(|t| {
                t.id == transaction_id
                    && matches!(
                        t.status,
                        TransactionStatus::Processing | TransactionStatus::PendingRemint
                    )
            })
            .map(|t| t.updated_at = Utc::now())
            .is_some();
        if waiting {
            self.confidential_sender
                .lock()
                .unwrap()
                .park_labels
                .insert(transaction_id, label.to_string());
        }
        Ok(())
    }

    pub async fn get_confidential_park_labels(&self) -> Result<Vec<(i64, String)>, StorageError> {
        self.check_should_fail("get_confidential_park_labels")?;
        let rows = self.pending_transactions.lock().unwrap();
        let mut labels: Vec<_> = self
            .confidential_sender
            .lock()
            .unwrap()
            .park_labels
            .iter()
            .filter(|(id, _)| {
                rows.iter().any(|t| {
                    t.id == **id
                        && t.confidential
                        && matches!(
                            t.status,
                            TransactionStatus::Processing | TransactionStatus::PendingRemint
                        )
                })
            })
            .map(|(id, label)| (*id, label.clone()))
            .collect();
        labels.sort();
        Ok(labels)
    }

    pub async fn record_confidential_landing_slot(&self, slot: u64) -> Result<(), StorageError> {
        self.check_should_fail("record_confidential_landing_slot")?;
        let mut state = self.confidential_sender.lock().unwrap();
        state.landing_slot = Some(state.landing_slot.map_or(slot, |old| old.max(slot)));
        Ok(())
    }

    pub async fn confidential_landing_slot(&self) -> Result<Option<u64>, StorageError> {
        self.check_should_fail("confidential_landing_slot")?;
        Ok(self.confidential_sender.lock().unwrap().landing_slot)
    }

    pub async fn max_release_journal_slot(&self) -> Result<Option<u64>, StorageError> {
        self.check_should_fail("max_release_journal_slot")?;
        Ok(self
            .release_signatures
            .lock()
            .unwrap()
            .values()
            .flatten()
            .filter_map(|sig| sig.blockhash_slot)
            .filter_map(|slot| u64::try_from(slot).ok())
            .max())
    }

    pub async fn insert_rebalance_request(
        &self,
        mint: &str,
        direction: crate::storage::common::storage::confidential_sender::RebalanceDirection,
        amount: u64,
        expected_available: u64,
        request_id: &str,
    ) -> Result<Option<i64>, StorageError> {
        use crate::storage::common::storage::confidential_sender::{
            rebalance_status, RebalanceRequest,
        };
        self.check_should_fail("insert_rebalance_request")?;
        let mut state = self.confidential_sender.lock().unwrap();
        if state
            .rebalance_requests
            .iter()
            .any(|r| r.request_id == request_id)
        {
            return Ok(None);
        }
        let id = state.rebalance_requests.len() as i64 + 1;
        state.rebalance_requests.push(RebalanceRequest {
            id,
            mint: mint.to_string(),
            direction,
            amount,
            expected_available,
            request_id: request_id.to_string(),
            status: rebalance_status::PENDING.to_string(),
            signature: None,
            error: None,
            last_valid_block_height: None,
            blockhash_slot: None,
        });
        Ok(Some(id))
    }

    pub async fn get_rebalance_requests(
        &self,
        status: &str,
    ) -> Result<
        Vec<crate::storage::common::storage::confidential_sender::RebalanceRequest>,
        StorageError,
    > {
        self.check_should_fail("get_rebalance_requests")?;
        Ok(self
            .confidential_sender
            .lock()
            .unwrap()
            .rebalance_requests
            .iter()
            .filter(|request| request.status == status)
            .cloned()
            .collect())
    }

    pub async fn claim_rebalance_request(
        &self,
        id: i64,
        signature: &str,
        last_valid_block_height: u64,
        blockhash_slot: u64,
    ) -> Result<bool, StorageError> {
        use crate::storage::common::storage::confidential_sender::rebalance_status;
        self.check_should_fail("claim_rebalance_request")?;
        let mut state = self.confidential_sender.lock().unwrap();
        let Some(request) = state
            .rebalance_requests
            .iter_mut()
            .find(|request| request.id == id && request.status == rebalance_status::PENDING)
        else {
            return Ok(false);
        };
        request.status = rebalance_status::SENT.to_string();
        request.signature = Some(signature.to_string());
        request.last_valid_block_height = Some(last_valid_block_height);
        request.blockhash_slot = Some(blockhash_slot);
        Ok(true)
    }

    pub async fn transition_rebalance_request(
        &self,
        id: i64,
        from: &str,
        to: &str,
        signature: Option<String>,
        error: Option<String>,
    ) -> Result<bool, StorageError> {
        self.check_should_fail("transition_rebalance_request")?;
        let mut state = self.confidential_sender.lock().unwrap();
        let Some(request) = state
            .rebalance_requests
            .iter_mut()
            .find(|request| request.id == id && request.status == from)
        else {
            return Ok(false);
        };
        request.status = to.to_string();
        request.signature = signature.or(request.signature.take());
        request.error = error.or(request.error.take());
        state.rebalance_updated_at.insert(id, Utc::now());
        Ok(true)
    }

    pub async fn journal_operator_attempt(
        &self,
        attempt: &crate::storage::common::storage::confidential_sender::OperatorAttempt,
    ) -> Result<i64, StorageError> {
        use crate::storage::common::storage::confidential_sender::attempt_status;
        self.check_should_fail("journal_operator_attempt")?;
        let mut state = self.confidential_sender.lock().unwrap();
        let id = state.attempts.len() as i64 + 1;
        state.attempts.push(
            crate::storage::common::storage::confidential_sender::OperatorAttempt {
                id,
                status: attempt_status::SENT.to_string(),
                landed_slot: None,
                created_at: Utc::now(),
                ..attempt.clone()
            },
        );
        Ok(id)
    }

    pub async fn outstanding_operator_attempts(
        &self,
        mint: Option<&str>,
    ) -> Result<
        Vec<crate::storage::common::storage::confidential_sender::OperatorAttempt>,
        StorageError,
    > {
        use crate::storage::common::storage::confidential_sender::attempt_status;
        self.check_should_fail("outstanding_operator_attempts")?;
        Ok(self
            .confidential_sender
            .lock()
            .unwrap()
            .attempts
            .iter()
            .filter(|a| a.status == attempt_status::SENT && mint.is_none_or(|m| a.mint == m))
            .cloned()
            .collect())
    }

    pub async fn settle_operator_attempt(
        &self,
        id: i64,
        landed_slot: Option<u64>,
    ) -> Result<bool, StorageError> {
        use crate::storage::common::storage::confidential_sender::attempt_status;
        self.check_should_fail("settle_operator_attempt")?;
        let mut state = self.confidential_sender.lock().unwrap();
        let Some(attempt) = state
            .attempts
            .iter_mut()
            .find(|a| a.id == id && a.status == attempt_status::SENT)
        else {
            return Ok(false);
        };
        attempt.status = match landed_slot {
            Some(_) => attempt_status::LANDED,
            None => attempt_status::DEAD,
        }
        .to_string();
        attempt.landed_slot = landed_slot;
        Ok(true)
    }

    pub async fn last_landed_operator_attempt(
        &self,
        mint: &str,
    ) -> Result<
        Option<crate::storage::common::storage::confidential_sender::OperatorAttempt>,
        StorageError,
    > {
        use crate::storage::common::storage::confidential_sender::attempt_status;
        self.check_should_fail("last_landed_operator_attempt")?;
        Ok(self
            .confidential_sender
            .lock()
            .unwrap()
            .attempts
            .iter()
            .filter(|a| a.mint == mint && a.status == attempt_status::LANDED)
            .max_by_key(|a| (a.landed_slot, a.id))
            .cloned())
    }

    pub async fn last_landed_operator_attempts(
        &self,
    ) -> Result<
        Vec<crate::storage::common::storage::confidential_sender::OperatorAttempt>,
        StorageError,
    > {
        use crate::storage::common::storage::confidential_sender::attempt_status;
        self.check_should_fail("last_landed_operator_attempts")?;
        let mut last = std::collections::BTreeMap::new();
        for attempt in &self.confidential_sender.lock().unwrap().attempts {
            if attempt.status != attempt_status::LANDED {
                continue;
            }
            let entry = last
                .entry(attempt.mint.clone())
                .or_insert_with(|| attempt.clone());
            if (attempt.landed_slot, attempt.id) > (entry.landed_slot, entry.id) {
                *entry = attempt.clone();
            }
        }
        Ok(last.into_values().collect())
    }

    pub async fn confidential_pending_inputs(
        &self,
        mint: &str,
        from_slot: u64,
        since: Option<DateTime<Utc>>,
    ) -> Result<crate::storage::common::storage::confidential_sender::PendingInputs, StorageError>
    {
        use crate::storage::common::storage::confidential_sender::{
            rebalance_status, PendingInputs, RebalanceDirection,
        };
        self.check_should_fail("confidential_pending_inputs")?;
        let deposits = self
            .pending_transactions
            .lock()
            .unwrap()
            .iter()
            .filter(|t| {
                t.mint == mint
                    && t.confidential
                    && t.transaction_type == TransactionType::Deposit
                    && u64::try_from(t.slot).is_ok_and(|slot| slot >= from_slot)
            })
            .map(|t| {
                (
                    u64::try_from(t.slot).unwrap_or(0),
                    (!t.confidential_undecrypted).then(|| t.amount.value()),
                )
            })
            .collect();
        let state = self.confidential_sender.lock().unwrap();
        let moves = state
            .rebalance_requests
            .iter()
            .filter(|r| {
                r.mint == mint
                    && r.direction == RebalanceDirection::ToConfidential
                    && r.status == rebalance_status::COMPLETED
                    && since.is_none_or(|since| {
                        state
                            .rebalance_updated_at
                            .get(&r.id)
                            .is_some_and(|at| *at > since)
                    })
            })
            .map(|r| r.amount)
            .collect();
        Ok(PendingInputs { deposits, moves })
    }

    pub async fn confidential_release_unsettled(
        &self,
        mint: &str,
        except: &[i64],
    ) -> Result<bool, StorageError> {
        self.check_should_fail("confidential_release_unsettled")?;
        let journals = self.release_signatures.lock().unwrap();
        Ok(self.pending_transactions.lock().unwrap().iter().any(|t| {
            t.mint == mint
                && t.confidential
                && t.transaction_type == TransactionType::Withdrawal
                && matches!(
                    t.status,
                    TransactionStatus::Processing | TransactionStatus::PendingRemint
                )
                && !except.contains(&t.id)
                && journals.get(&t.id).is_some_and(|sigs| !sigs.is_empty())
        }))
    }
}
