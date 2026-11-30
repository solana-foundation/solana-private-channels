use crate::metrics;
use crate::{
    channel_utils::send_guaranteed,
    config::ProgramType,
    error::{IndexerError, StorageError},
    indexer::{
        checkpoint::{CheckpointMsg, CheckpointUpdate},
        confidential,
        datasource::common::{
            parser::{
                escrow_instance_of, ConfidentialEventBody, EscrowInstruction, WithdrawInstruction,
            },
            types::{InstructionWithMetadata, ProcessorMessage, ProgramInstruction},
        },
    },
    operator::{
        instruction_util::SourceEventId, sender::check_consumed_mint, ConsumedMintKind, ConsumedSet,
    },
    storage::{
        common::{
            amount::TokenAmount,
            models::{
                DbMint, DbMintStatus, DbObservedRelease, DbTransaction, DbTransactionBuilder,
                TransactionStatus, TransactionType,
            },
        },
        Storage,
    },
};
use private_channel_confidential::Keys;
use private_channel_metrics::{HealthState, MetricLabel};
use solana_sdk::pubkey::Pubkey;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Production defaults for the per-slot DB-write retry. Sized to ride out a
/// routine Postgres restart or failover (about 15s of cumulative backoff)
/// before the processor gives up and exits so a restart can replay the slot.
const DEFAULT_WRITE_MAX_ATTEMPTS: usize = 6;
const DEFAULT_WRITE_BASE_DELAY: Duration = Duration::from_millis(500);
const DEFAULT_WRITE_MAX_DELAY: Duration = Duration::from_secs(8);

/// Bounded exponential-backoff policy for a slot's DB writes.
#[derive(Clone, Copy, Debug)]
pub struct WriteRetryPolicy {
    pub max_attempts: usize,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for WriteRetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_WRITE_MAX_ATTEMPTS,
            base_delay: DEFAULT_WRITE_BASE_DELAY,
            max_delay: DEFAULT_WRITE_MAX_DELAY,
        }
    }
}

impl WriteRetryPolicy {
    /// Backoff before the next attempt: `base_delay * 2^(attempt-1)`, capped at
    /// `max_delay`. A zero base delay yields a zero wait (used by tests).
    fn backoff(&self, attempt: usize) -> Duration {
        let shift = attempt.saturating_sub(1).min(31) as u32;
        self.base_delay
            .saturating_mul(1u32 << shift)
            .min(self.max_delay)
    }
}

/// Transaction processor that converts instructions to transactions and saves to DB
/// Tracks slot-level success/failure and emits committed checkpoints
///
/// Current implementation: Sequential slot processing with batch inserts per slot (Option 3)
pub struct TransactionProcessor {
    storage: Arc<Storage>,
    checkpoint_tx: mpsc::Sender<CheckpointMsg>,

    // Per-slot instruction buffers, so a foreign SlotComplete finalizes only its own slot's rows.
    slot_buffers: HashMap<u64, Vec<InstructionWithMetadata>>,

    // Optional health state — bumped on each SlotComplete so /health knows the
    // indexer pipeline is making progress. None in tests / standalone uses.
    health: Option<Arc<HealthState>>,

    configured_escrow_instance_id: Option<Pubkey>,

    // The escrow's confidential keys; `None` leaves confidential events undecrypted.
    confidential_keys: Option<Arc<Keys>>,

    // Bounded-backoff policy applied to a slot's DB writes before the failure
    // is treated as fatal.
    retry: WriteRetryPolicy,
    // Set only on a reconciling resync. When present, the per-slot insert rebuilds an
    // already-serviced deposit/remint into its terminal status instead of `pending`.
    // `None` on every normal/backfill/live path, so the hot path is unchanged.
    consumed: Option<Arc<ConsumedSet>>,
    // Resync's pre-drop pass: derive rows and check them against `consumed`, but write
    // nothing and send no checkpoint, so the live database is left as it was.
    validate_only: bool,
    // Filled with each derived row's mint in the validate-only pass, so resync knows which
    // receipt mints' histories to scan. Ignored on every other path.
    row_mints: Option<Arc<Mutex<BTreeSet<String>>>>,
    // Mints whose escrow account is configured under a key that is not ours: from the boot
    // check, plus every foreign configure seen since. Such an account can never be re-keyed.
    foreign_mints: BTreeSet<String>,
}

impl TransactionProcessor {
    pub fn new(storage: Arc<Storage>, checkpoint_tx: mpsc::Sender<CheckpointMsg>) -> Self {
        Self {
            storage,
            checkpoint_tx,
            slot_buffers: HashMap::new(),
            health: None,
            configured_escrow_instance_id: None,
            confidential_keys: None,
            retry: WriteRetryPolicy::default(),
            consumed: None,
            validate_only: false,
            row_mints: None,
            foreign_mints: BTreeSet::new(),
        }
    }

    pub fn with_health(mut self, health: Arc<HealthState>) -> Self {
        self.health = Some(health);
        self
    }

    pub fn with_write_retry(mut self, retry: WriteRetryPolicy) -> Self {
        self.retry = retry;
        self
    }

    pub fn with_escrow_instance_id(mut self, escrow_instance_id: Pubkey) -> Self {
        self.configured_escrow_instance_id = Some(escrow_instance_id);
        self
    }

    pub fn with_confidential_keys(mut self, keys: Option<Arc<Keys>>) -> Self {
        self.confidential_keys = keys;
        self
    }

    /// Mints the boot key check found configured under another key.
    pub fn with_foreign_mints(mut self, foreign_mints: BTreeSet<String>) -> Self {
        self.foreign_mints = foreign_mints;
        self
    }

    /// Inject the pre-drop consumed-set so the rebuild reconciles each row in place.
    pub fn with_consumed_set(mut self, consumed: Arc<ConsumedSet>) -> Self {
        self.consumed = Some(consumed);
        self
    }

    /// Collect each derived row's mint into `sink` during the validate-only pass.
    pub fn with_row_mint_sink(mut self, sink: Arc<Mutex<BTreeSet<String>>>) -> Self {
        self.row_mints = Some(sink);
        self
    }

    /// Check every derived row against the consumed-set and write nothing. A mismatch
    /// ends the run with `ConsumedMintMismatch`.
    pub fn validate_only(mut self) -> Self {
        self.validate_only = true;
        self
    }

    /// Fail on the first row whose consumed-set entry does not pay it.
    fn validate_against_consumed(
        &self,
        transactions: &[DbTransaction],
    ) -> Result<(), IndexerError> {
        let Some(consumed) = self.consumed.as_ref() else {
            return Ok(());
        };
        for transaction in transactions {
            if let Some(consumed_mint) = consumed.get(&SourceEventId::from_row(transaction)) {
                check_consumed_mint(consumed_mint, transaction)?;
            }
        }
        Ok(())
    }

    /// Rewrite a serviced deposit/remint row to its terminal status from the consumed-set
    /// so the rebuilt table never contains a serviceable `pending` row for an event the
    /// channel already minted. A recorded mint that does not pay this row goes to
    /// `ManualReview`. No-op when no consumed-set is configured.
    fn reconcile_against_consumed(&self, slot: u64, transactions: &mut [DbTransaction]) {
        let Some(consumed) = self.consumed.as_ref() else {
            return;
        };
        let (mut completed, mut reminted, mut quarantined, mut pending) = (0u64, 0u64, 0u64, 0u64);
        for transaction in transactions.iter_mut() {
            let id = SourceEventId::from_row(transaction);
            let Some(consumed_mint) = consumed.get(&id) else {
                pending += 1;
                continue;
            };
            // Same event id but a different kind, mint, recipient or amount: the channel
            // mint does not prove this row was paid, and `pending` could pay it twice.
            if let Err(mismatch) = check_consumed_mint(consumed_mint, transaction) {
                error!(
                    slot,
                    "{mismatch}; quarantining the rebuilt row to manual_review"
                );
                transaction.status = TransactionStatus::ManualReview;
                quarantined += 1;
                continue;
            }
            match consumed_mint.kind {
                ConsumedMintKind::Deposit => {
                    transaction.status = TransactionStatus::Completed;
                    transaction.counterpart_signature = Some(consumed_mint.signature.to_string());
                    completed += 1;
                }
                ConsumedMintKind::Remint => {
                    transaction.status = TransactionStatus::FailedReminted;
                    transaction.landed_remint_signature = Some(consumed_mint.signature.to_string());
                    reminted += 1;
                }
            }
        }
        if completed + reminted + quarantined > 0 {
            info!(
                slot,
                completed_from_chain = completed,
                failed_reminted_from_chain = reminted,
                quarantined,
                pending,
                "Resync reconcile-in-place applied"
            );
        }
    }

    /// Start processing messages from the channel
    pub async fn start(
        mut self,
        mut instruction_rx: mpsc::Receiver<ProcessorMessage>,
    ) -> Result<(), IndexerError> {
        info!("Starting TransactionProcessor");

        while let Some(message) = instruction_rx.recv().await {
            match message {
                ProcessorMessage::Instruction(instruction_meta) => {
                    self.slot_buffers
                        .entry(instruction_meta.slot)
                        .or_default()
                        .push(instruction_meta);
                }
                ProcessorMessage::SlotComplete {
                    slot,
                    program_type,
                    blockhash,
                } => {
                    let start = std::time::Instant::now();
                    self.finalize_and_checkpoint(slot, program_type, blockhash)
                        .await?;
                    metrics::INDEXER_SLOT_PROCESSING_DURATION
                        .with_label_values(&[program_type.as_label()])
                        .observe(start.elapsed().as_secs_f64());
                    if let Some(h) = &self.health {
                        h.record_progress();
                    }
                }
                // Validation writes no checkpoints, so there is no gate to re-arm.
                ProcessorMessage::Regate { .. } if self.validate_only => {}
                ProcessorMessage::Regate {
                    program_type,
                    from,
                    target,
                } => {
                    // Forward the gate re-arm in-band, ahead of the slot it precedes. No
                    // DB write and no health bump: it is a control signal, not slot
                    // progress. A send failure means the writer is gone, so exit.
                    if send_guaranteed(
                        &self.checkpoint_tx,
                        CheckpointMsg::Regate {
                            program_type,
                            from,
                            target,
                        },
                        "regate",
                    )
                    .await
                    .is_err()
                    {
                        error!(
                            "Regate send failed for {:?} target {}",
                            program_type, target
                        );
                        return Err(IndexerError::CheckpointChannelClosed);
                    }
                }
            }
        }

        info!("TransactionProcessor stopped");
        Ok(())
    }

    /// Finalize and checkpoint a slot
    /// Saves any buffered transactions and always sends checkpoint (even if empty)
    ///
    /// Slot's write fail is a fatal error so the caller exits and restart replays
    /// the slot from the last durable checkpoint.
    async fn finalize_and_checkpoint(
        &mut self,
        slot: u64,
        program_type: ProgramType,
        blockhash: Option<String>,
    ) -> Result<(), IndexerError> {
        let mut mints = Vec::new();
        let mut mint_statuses: Vec<DbMintStatus> = Vec::new();
        let mut transactions = Vec::new();
        let mut observed_releases: Vec<DbObservedRelease> = Vec::new();
        let mut poisoned_mints: BTreeSet<String> = BTreeSet::new();

        let slot_instructions = self.slot_buffers.remove(&slot).unwrap_or_default();
        // Decryption is CPU-bound, so it runs off the async executor; rows keep their order.
        // In execution order, so a foreign configure parks a deposit later in the same slot.
        let instance = self.configured_escrow_instance_id;
        let keys = self.confidential_keys.clone();
        let mut foreign = self.foreign_mints.clone();
        let (slot_instructions, confidential_rows, foreign) =
            match tokio::task::spawn_blocking(move || {
                // Decoders emit top-level instructions before CPIs; a CPI runs inside its parent.
                let mut order: Vec<usize> = (0..slot_instructions.len()).collect();
                order.sort_by_key(|&k| {
                    let ix = &slot_instructions[k];
                    let inner = ix.inner_index.map_or(0, |inner| u64::from(inner) + 1);
                    (ix.transaction_index, ix.instruction_index, inner)
                });
                let mut rows: Vec<_> = slot_instructions.iter().map(|_| None).collect();
                for k in order {
                    rows[k] = convert_confidential(
                        &slot_instructions[k],
                        instance.as_ref(),
                        keys.as_deref(),
                        &mut foreign,
                    );
                }
                (slot_instructions, rows, foreign)
            })
            .await
            {
                Ok(converted) => converted,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(_) => return Err(IndexerError::ProcessorPanicked),
            };
        let new_foreign: Vec<String> = foreign.difference(&self.foreign_mints).cloned().collect();
        self.foreign_mints = foreign;
        for (instruction_meta, confidential) in slot_instructions.iter().zip(confidential_rows) {
            if let Some(rows) = confidential {
                poisoned_mints.extend(rows.poisoned);
                transactions.extend(rows.transaction);
                observed_releases.extend(rows.release);
                continue;
            }
            let (mint_opt, status_opt, transaction_opt, release_opt) = convert_to_db_models(
                instruction_meta,
                self.configured_escrow_instance_id.as_ref(),
            );

            if let Some(change) = status_opt {
                if let Some(sig) = instruction_meta.signature.clone() {
                    mint_statuses.push(DbMintStatus {
                        mint_address: change.mint_address,
                        status: change.status.as_str().to_string(),
                        withdrawals_blocked: change.withdrawals_blocked,
                        effective_slot: slot as i64,
                        transaction_index: instruction_meta.transaction_index as i32,
                        instruction_index: instruction_meta.instruction_index as i32,
                        inner_index: instruction_meta.inner_index.map(|inner| inner as i32),
                        signature: sig,
                        created_at: chrono::Utc::now(),
                    });
                }
            }

            if let Some(mint) = mint_opt {
                mints.push(mint);
            }

            if let Some(transaction) = transaction_opt {
                transactions.push(transaction);
            }

            if let Some(release) = release_opt {
                observed_releases.push(release);
            }
        }

        if self.validate_only {
            if let Some(row_mints) = &self.row_mints {
                // A poisoned set of strings is still complete, and dropping it would skip mints.
                row_mints
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend(
                        transactions
                            .iter()
                            .map(|transaction| transaction.mint.clone()),
                    );
            }
            return self.validate_against_consumed(&transactions);
        }

        // Reconcile rebuilt rows against already-serviced channel mints (resync only).
        // Mutates `transactions` to terminal status in place BEFORE the write, so the
        // rebuilt table never persists a serviceable `pending` row for a serviced event.
        self.reconcile_against_consumed(slot, &mut transactions);

        // Retry the whole write sequence on failure; every write is idempotent.
        let mut attempt = 1;
        loop {
            match self
                .write_slot(
                    slot,
                    program_type,
                    &mints,
                    &mint_statuses,
                    &transactions,
                    &observed_releases,
                    &new_foreign,
                )
                .await
            {
                Ok(()) => break,
                Err(e) => {
                    if attempt >= self.retry.max_attempts {
                        error!(
                            "Slot {} writes failed after {} attempt(s); giving up: {}",
                            slot, attempt, e
                        );
                        // Count the slot once, only when the retry budget is spent;
                        // a transient failure ridden out by the retry is not an error.
                        metrics::INDEXER_SLOT_SAVE_ERRORS
                            .with_label_values(&[program_type.as_label()])
                            .inc();
                        return Err(e.into());
                    }
                    let backoff = self.retry.backoff(attempt);
                    if !backoff.is_zero() {
                        tokio::time::sleep(backoff).await;
                    }
                    attempt += 1;
                }
            }
        }

        for mint in &poisoned_mints {
            confidential::report_poisoned(mint);
        }

        // Count saved mints once here rather than in write_slot, which may
        // re-run the idempotent mints upsert across retries.
        if !mints.is_empty() {
            metrics::INDEXER_MINTS_SAVED
                .with_label_values(&[program_type.as_label()])
                .inc_by(mints.len() as f64);
        }

        // Send the checkpoint only after the writes commit. send_guaranteed
        // reserves capacity first, so it errors only when the checkpoint writer
        // is gone; that never recovers, so exit and let a restart rebuild the
        // pipeline instead of retrying a closed channel.
        match send_guaranteed(
            &self.checkpoint_tx,
            CheckpointMsg::Slot(CheckpointUpdate {
                program_type,
                slot,
                blockhash,
            }),
            "checkpoint",
        )
        .await
        {
            Ok(_) => {
                metrics::INDEXER_SLOTS_PROCESSED
                    .with_label_values(&[program_type.as_label()])
                    .inc();
                metrics::INDEXER_CURRENT_SLOT
                    .with_label_values(&[program_type.as_label()])
                    .set(slot as f64);
                Ok(())
            }
            Err(e) => {
                error!("Checkpoint send failed for slot {}: {}", slot, e);
                Err(IndexerError::CheckpointChannelClosed)
            }
        }
    }

    /// Run one attempt of a slot's DB writes in order: mints, then mint-status
    /// history, then the status mirror, then transactions. Short-circuits on the
    /// first failing write so a deposit is never inserted without its backing
    /// mint-status row.
    #[allow(clippy::too_many_arguments)]
    async fn write_slot(
        &self,
        slot: u64,
        program_type: ProgramType,
        mints: &[DbMint],
        mint_statuses: &[DbMintStatus],
        transactions: &[DbTransaction],
        observed_releases: &[DbObservedRelease],
        foreign_mints: &[String],
    ) -> Result<(), StorageError> {
        // Insert mints FIRST (before transactions that might reference them)
        if !mints.is_empty() {
            info!("Finalizing slot {} with {} mint(s)", slot, mints.len());

            match self.storage.upsert_mints_batch(mints).await {
                Ok(_) => {
                    info!(
                        "Successfully saved {} mint(s) from slot {}",
                        mints.len(),
                        slot
                    );
                }
                Err(e) => {
                    error!("Failed to save mints from slot {}: {}", slot, e);
                    return Err(e);
                }
            }
        }

        if !mint_statuses.is_empty() {
            match self.storage.insert_mint_statuses_batch(mint_statuses).await {
                Ok(_) => {
                    info!(
                        "Successfully saved {} mint status row(s) from slot {}",
                        mint_statuses.len(),
                        slot,
                    );
                }
                Err(e) => {
                    error!(
                        "Failed to save mint status history from slot {}: {}",
                        slot, e
                    );
                    return Err(e);
                }
            }

            // Derive the `mints.status` mirror for each touched mint from history.
            // Gated on the writes above, so the mirror never leads the timeline.
            let mut touched: Vec<String> = mint_statuses
                .iter()
                .map(|s| s.mint_address.clone())
                .collect();
            touched.sort_unstable();
            touched.dedup();
            if let Err(e) = self.storage.sync_mint_status(&touched).await {
                error!("Failed to sync mint status mirror for slot {}: {}", slot, e);
                return Err(e);
            }
        }

        // Before the checkpoint, so a restart after it still seeds these mints at boot.
        if !foreign_mints.is_empty() {
            if let Err(e) = self
                .storage
                .record_confidential_foreign_mints(foreign_mints)
                .await
            {
                error!(
                    "Failed to record foreign-key mints for slot {}: {}",
                    slot, e
                );
                return Err(e);
            }
        }

        // Written inside the retried attempt, before the checkpoint can advance
        // past this slot: that is what lets a committed checkpoint stand for
        // release coverage. Returning Err fails the slot rather than withholding
        // the checkpoint, so the next slot cannot leapfrog an unrecorded one.
        if !observed_releases.is_empty() {
            match self
                .storage
                .insert_observed_releases_batch(observed_releases)
                .await
            {
                Ok(_) => {
                    info!(
                        "Recorded {} observed release(s) from slot {}",
                        observed_releases.len(),
                        slot
                    );
                }
                Err(e) => {
                    error!(
                        "Failed to record observed releases for slot {}: {}",
                        slot, e
                    );
                    return Err(e);
                }
            }
        }

        if transactions.is_empty() {
            // Empty slot, just checkpoint it
            debug!("Finalizing empty slot {}", slot);
        } else {
            info!(
                "Finalizing slot {} with {} transactions",
                slot,
                transactions.len()
            );

            match self
                .storage
                .insert_db_transactions_batch(transactions)
                .await
            {
                Ok(ids) => {
                    info!(
                        "Successfully saved {} transactions from slot {}",
                        ids.len(),
                        slot
                    );
                    metrics::INDEXER_TRANSACTIONS_SAVED
                        .with_label_values(&[program_type.as_label()])
                        .inc_by(ids.len() as f64);
                }
                Err(e) => {
                    error!("Failed to save transactions from slot {}: {}", slot, e);
                    return Err(e);
                }
            }
        }

        Ok(())
    }

    #[cfg(test)]
    fn buffer(&mut self, ix: InstructionWithMetadata) {
        self.slot_buffers.entry(ix.slot).or_default().push(ix);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MintStatus {
    Allowed,
    Blocked,
}

impl MintStatus {
    /// The string stored in the `status` columns.
    fn as_str(self) -> &'static str {
        match self {
            MintStatus::Allowed => "allowed",
            MintStatus::Blocked => "blocked",
        }
    }
}

/// A mint allow/block transition to record in `mint_status_history`.
struct MintStatusChange {
    mint_address: String,
    /// The deposit gate.
    status: MintStatus,
    /// The withdrawal gate, carried separately because the two are independent
    /// on chain.
    withdrawals_blocked: bool,
}

/// Convert an instruction to a `(DbMint, MintStatusChange, DbTransaction,
/// DbObservedRelease)` tuple, each element independently optional:
/// - `AllowMint` → mints-row upsert + `"allowed"` transition.
/// - `BlockMint` → deposit-gate transition only (mints row already exists).
/// - `Deposit` / `WithdrawFunds` → transaction row only.
/// - `ReleaseFunds` yields an observed-release row only.
///
/// Returns all-`None` for untracked instructions and for escrow instructions
/// whose `accounts.instance` doesn't match the configured instance — the
/// per-instruction scoping that keeps a foreign instance from being persisted.
fn convert_to_db_models(
    instruction_meta: &InstructionWithMetadata,
    configured_escrow_instance_id: Option<&Pubkey>,
) -> (
    Option<DbMint>,
    Option<MintStatusChange>,
    Option<DbTransaction>,
    Option<DbObservedRelease>,
) {
    let signature = match instruction_meta.signature.as_ref() {
        Some(sig) => sig,
        None => return (None, None, None, None),
    };

    match &instruction_meta.instruction {
        ProgramInstruction::Escrow(escrow_ix) => {
            // Drop any escrow ix not scoped to the configured instance.
            // `None` configured => drop all (fail-closed).
            if configured_escrow_instance_id != Some(&escrow_instance_of(escrow_ix)) {
                debug!(
                    ix = ?escrow_ix,
                    configured = ?configured_escrow_instance_id,
                    "dropping escrow instruction: instance mismatch"
                );
                return (None, None, None, None);
            }
            match escrow_ix.as_ref() {
                EscrowInstruction::Deposit {
                    accounts,
                    data,
                    event,
                } => {
                    // The escrow rejects these, so one reaching here means the program regressed.
                    if event.amount == 0 {
                        warn!(%signature, "dropping deposit with zero received amount");
                        return (None, None, None, None);
                    }

                    let recipient = data
                        .recipient
                        .map(|r| r.to_string())
                        .unwrap_or_else(|| accounts.user.to_string());

                    (
                        None,
                        None,
                        Some(
                            DbTransactionBuilder::new(
                                signature.clone(),
                                instruction_meta.slot,
                                accounts.mint.to_string(),
                                event.amount,
                            )
                            .initiator(accounts.user.to_string())
                            .recipient(recipient)
                            .transaction_type(TransactionType::Deposit)
                            .instruction_index(instruction_meta.instruction_index as i32)
                            .inner_index(instruction_meta.inner_index.map(|i| i as i32))
                            .build(),
                        ),
                        None,
                    )
                }
                EscrowInstruction::AllowMint {
                    accounts,
                    data,
                    event,
                } => {
                    let mint_address = accounts.mint.to_string();
                    (
                        Some(DbMint {
                            min_withdraw_amount: TokenAmount(data.min_withdraw_amount),
                            confidential_only: event.confidential_only,
                            allow_mint_slot: instruction_meta.slot as i64,
                            ..DbMint::new(
                                mint_address.clone(),
                                event.decimals as i16,
                                accounts.token_program.to_string(),
                                TokenAmount(data.withdraw_fee),
                            )
                        }),
                        Some(MintStatusChange {
                            mint_address,
                            status: MintStatus::Allowed,
                            // AllowMint re-opens both gates on chain, so a
                            // re-allow must clear the withdrawal gate too.
                            withdrawals_blocked: false,
                        }),
                        None,
                        None,
                    )
                }
                // Both gates are recorded. `status` feeds the deposit-slot check;
                // `withdrawals_blocked` is mirrored onto the mints row and read by
                // the withdrawal pre-flight, so a mint blocked mid-run stops
                // releasing without an operator restart.
                EscrowInstruction::BlockMint { accounts, data } => (
                    None,
                    Some(MintStatusChange {
                        mint_address: accounts.mint.to_string(),
                        status: if data.block_deposits {
                            MintStatus::Blocked
                        } else {
                            MintStatus::Allowed
                        },
                        withdrawals_blocked: data.block_withdrawals,
                    }),
                    None,
                    None,
                ),
                // Only successful transactions reach the processor, so this
                // instruction is a payout that actually happened rather than one
                // that was attempted. Both account layouts carry the nonce, so a
                // resync from the genesis slot records the older ones too.
                EscrowInstruction::ReleaseFunds { data, .. } => (
                    None,
                    None,
                    None,
                    Some(DbObservedRelease {
                        withdrawal_nonce: data.transaction_nonce as i64,
                        signature: signature.clone(),
                        slot: instruction_meta.slot as i64,
                        amount: Some(TokenAmount(data.amount)),
                    }),
                ),
                _ => (None, None, None, None),
            }
        }

        ProgramInstruction::Withdraw(withdraw_ix) => match withdraw_ix.as_ref() {
            WithdrawInstruction::WithdrawFunds { accounts, data } => {
                let recipient = data.destination.to_string();

                (
                    None,
                    None,
                    Some(
                        DbTransactionBuilder::new(
                            signature.clone(),
                            instruction_meta.slot,
                            accounts.mint.to_string(),
                            data.amount,
                        )
                        .initiator(accounts.user.to_string())
                        .recipient(recipient)
                        .transaction_type(TransactionType::Withdrawal)
                        .instruction_index(instruction_meta.instruction_index as i32)
                        .inner_index(instruction_meta.inner_index.map(|i| i as i32))
                        .confidential(data.confidential)
                        .build(),
                    ),
                    None,
                )
            }
        },
    }
}

/// What one confidential instruction writes: a deposit row or an observed release when it
/// carries one, and the mint when the instruction poisons it.
struct ConfidentialRows {
    transaction: Option<DbTransaction>,
    release: Option<DbObservedRelease>,
    poisoned: Option<String>,
}

/// Convert a confidential escrow instruction on the configured instance. `None` for anything
/// else. An undecryptable deposit is stored flagged with its raw event, and a configure under
/// a key that is not ours is reported and joins `foreign_mints`. A deposit on a mint in that
/// set is stored flagged too, since a zero opening decrypts under any key. Each poisons the
/// mint, and the slot still indexes.
fn convert_confidential(
    instruction_meta: &InstructionWithMetadata,
    configured_escrow_instance_id: Option<&Pubkey>,
    keys: Option<&Keys>,
    foreign_mints: &mut BTreeSet<String>,
) -> Option<ConfidentialRows> {
    let signature = instruction_meta.signature.as_ref()?;
    let ProgramInstruction::Escrow(escrow_ix) = &instruction_meta.instruction else {
        return None;
    };
    let EscrowInstruction::Confidential {
        accounts,
        release,
        event,
    } = escrow_ix.as_ref()
    else {
        return None;
    };
    if configured_escrow_instance_id != Some(&accounts.instance) {
        debug!(%signature, "dropping confidential instruction: instance mismatch");
        return None;
    }
    let mint = accounts.mint.to_string();
    let mut rows = ConfidentialRows {
        transaction: None,
        release: None,
        poisoned: None,
    };
    let failed = |kind: &'static str| {
        metrics::CONFIDENTIAL_DECRYPT_FAILURES
            .with_label_values(&[kind])
            .inc();
        error!(
            %signature,
            %mint,
            kind,
            "confidential event not readable with our key; the mint is poisoned"
        );
    };

    if confidential::configured_with_foreign_key(event, keys) {
        failed("configure");
        rows.poisoned = Some(mint.clone());
        foreign_mints.insert(mint.clone());
    } else if let ConfidentialEventBody::Configure { elgamal_pubkey } = &event.body {
        use base64::Engine;
        let elgamal_pubkey = base64::engine::general_purpose::STANDARD.encode(elgamal_pubkey);
        info!(%mint, %elgamal_pubkey, %signature, "{}", confidential::CONFIGURED_UNDER_INSTANCE_KEY);
    }
    if let ConfidentialEventBody::Deposit { user, recipient } = &event.body {
        // Tokens sent to an account no instance key can spend must not be credited.
        let amount = if foreign_mints.contains(&mint) {
            warn!(%mint, %signature, "deposit on a mint configured under another key; stored undecrypted");
            None
        } else {
            confidential::deposit_amount(event, keys)
        };
        if amount.is_none() {
            failed("deposit");
            rows.poisoned = Some(mint.clone());
        }
        // Zero deposits are dropped like public ones; undecryptable ones keep a row.
        if amount != Some(0) {
            let builder = DbTransactionBuilder::new(
                signature.clone(),
                instruction_meta.slot,
                mint.clone(),
                amount.unwrap_or(0),
            )
            .initiator(user.to_string())
            .recipient(recipient.to_string())
            .transaction_type(TransactionType::Deposit)
            .instruction_index(instruction_meta.instruction_index as i32)
            .inner_index(instruction_meta.inner_index.map(|i| i as i32))
            .confidential(true);
            rows.transaction = Some(match amount {
                Some(_) => builder.build(),
                None => builder.undecrypted(event.raw.clone()).build(),
            });
        }
    }
    // Written even when the amount is unknown, so remint still sees the nonce was paid.
    if let Some(data) = release {
        let amount = confidential::release_amount(event, keys);
        if amount.is_none() {
            failed("release");
        }
        rows.release = Some(DbObservedRelease {
            withdrawal_nonce: data.transaction_nonce as i64,
            signature: signature.clone(),
            slot: instruction_meta.slot as i64,
            amount: amount.map(TokenAmount),
        });
    }
    Some(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ReconciliationError;
    use crate::indexer::checkpoint::CheckpointWriter;
    use crate::indexer::datasource::common::parser::{
        AllowMintAccounts, AllowMintData, AllowMintEvent, BlockMintAccounts, BlockMintData,
        DepositAccounts, DepositData, DepositEvent, ReleaseFundsAccounts, ReleaseFundsData,
        RotateBitmapAccounts, WithdrawFundsAccounts, WithdrawFundsData,
    };
    use crate::operator::ConsumedMint;
    use crate::storage::common::amount::TokenAmount;
    use crate::storage::common::storage::mock::MockStorage;
    use solana_sdk::pubkey::Pubkey;
    use spl_associated_token_account::get_associated_token_address_with_program_id;

    fn make_pubkey(i: u8) -> Pubkey {
        let mut bytes = [0u8; 32];
        bytes[0] = i;
        Pubkey::new_from_array(bytes)
    }

    /// Instance pubkey hardcoded by `make_deposit_instruction`.
    fn deposit_instance() -> Pubkey {
        make_pubkey(11)
    }

    /// Instance pubkey hardcoded by `make_allow_mint_instruction`.
    fn allow_mint_instance() -> Pubkey {
        make_pubkey(12)
    }

    /// Instance pubkey hardcoded by `make_rotate_bitmap_instruction`.
    fn rotate_bitmap_instance() -> Pubkey {
        make_pubkey(21)
    }

    fn make_deposit_instruction(
        slot: u64,
        sig: Option<String>,
        recipient: Option<Pubkey>,
    ) -> InstructionWithMetadata {
        // event.amount differs from data.amount (1000) to prove the operator
        // is fed the event-reported received amount (e.g. net of a
        // Token-2022 transfer fee), not the caller-requested amount.
        make_deposit_instruction_on_instance(slot, sig, recipient, deposit_instance(), 990)
    }

    /// Like `make_deposit_instruction` but on a caller-chosen instance and
    /// event amount, so a deposit can share a slot with an AllowMint on the
    /// same instance.
    fn make_deposit_instruction_on_instance(
        slot: u64,
        sig: Option<String>,
        recipient: Option<Pubkey>,
        instance: Pubkey,
        event_amount: u64,
    ) -> InstructionWithMetadata {
        let user = make_pubkey(1);
        let mint = make_pubkey(2);
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::Deposit {
                accounts: DepositAccounts {
                    payer: make_pubkey(10),
                    user,
                    instance,
                    mint,
                    allowed_mint: make_pubkey(12),
                    user_ata: make_pubkey(13),
                    instance_ata: make_pubkey(14),
                    system_program: make_pubkey(15),
                    token_program: make_pubkey(16),
                    associated_token_program: make_pubkey(17),
                    event_authority: make_pubkey(18),
                    private_channel_escrow_program: make_pubkey(19),
                },
                data: DepositData {
                    amount: 1000,
                    recipient,
                },
                event: DepositEvent {
                    amount: event_amount,
                },
            })),
            slot,
            program_type: ProgramType::Escrow,
            signature: sig,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    const ALLOW_MINT_WITHDRAW_FEE: u64 = 1_234_567;
    const ALLOW_MINT_MIN_WITHDRAW_AMOUNT: u64 = 7_654_321;

    fn make_allow_mint_instruction(
        slot: u64,
        sig: Option<String>,
        decimals: u8,
    ) -> InstructionWithMetadata {
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::AllowMint {
                accounts: AllowMintAccounts {
                    payer: make_pubkey(10),
                    admin: make_pubkey(11),
                    instance: allow_mint_instance(),
                    mint: make_pubkey(2),
                    allowed_mint: make_pubkey(13),
                    instance_ata: make_pubkey(14),
                    system_program: make_pubkey(15),
                    token_program: make_pubkey(16),
                    associated_token_program: make_pubkey(17),
                    event_authority: make_pubkey(18),
                    private_channel_escrow_program: make_pubkey(19),
                },
                data: AllowMintData {
                    bump: 255,
                    withdraw_fee: ALLOW_MINT_WITHDRAW_FEE,
                    min_withdraw_amount: ALLOW_MINT_MIN_WITHDRAW_AMOUNT,
                },
                event: AllowMintEvent {
                    decimals,
                    confidential_only: false,
                },
            })),
            slot,
            program_type: ProgramType::Escrow,
            signature: sig,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    /// BlockMint scoped to `allow_mint_instance()` so it follows an AllowMint on
    /// the same watched instance, mirroring the on-chain allow-then-block order.
    fn make_block_mint_instruction(
        slot: u64,
        sig: Option<String>,
        block_deposits: bool,
        block_withdrawals: bool,
    ) -> InstructionWithMetadata {
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::BlockMint {
                accounts: BlockMintAccounts {
                    payer: make_pubkey(10),
                    admin: make_pubkey(11),
                    instance: allow_mint_instance(),
                    mint: make_pubkey(2),
                    allowed_mint: make_pubkey(13),
                    event_authority: make_pubkey(18),
                    private_channel_escrow_program: make_pubkey(19),
                },
                data: BlockMintData {
                    block_deposits,
                    block_withdrawals,
                },
            })),
            slot,
            program_type: ProgramType::Escrow,
            signature: sig,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    fn make_withdraw_instruction(slot: u64, sig: Option<String>) -> InstructionWithMetadata {
        InstructionWithMetadata {
            instruction: ProgramInstruction::Withdraw(Box::new(
                WithdrawInstruction::WithdrawFunds {
                    accounts: WithdrawFundsAccounts {
                        user: make_pubkey(1),
                        mint: make_pubkey(2),
                        token_account: make_pubkey(3),
                        token_program: make_pubkey(4),
                        associated_token_program: make_pubkey(5),
                    },
                    data: WithdrawFundsData {
                        amount: 500,
                        destination: make_pubkey(20),
                        confidential: false,
                    },
                },
            )),
            slot,
            program_type: ProgramType::Withdraw,
            signature: sig,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    fn make_rotate_bitmap_instruction(slot: u64, sig: Option<String>) -> InstructionWithMetadata {
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::RotateBitmap {
                accounts: RotateBitmapAccounts {
                    payer: make_pubkey(10),
                    operator: make_pubkey(11),
                    instance: rotate_bitmap_instance(),
                    withdrawal_bitmap: make_pubkey(12),
                    operator_pda: make_pubkey(13),
                    event_authority: make_pubkey(14),
                    private_channel_escrow_program: make_pubkey(15),
                },
            })),
            slot,
            program_type: ProgramType::Escrow,
            signature: sig,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    /// Instance pubkey hardcoded by `make_release_funds_instruction`.
    fn release_funds_instance() -> Pubkey {
        make_pubkey(22)
    }

    /// A successful `ReleaseFunds` on the instance this processor watches.
    fn make_release_funds_instruction(
        slot: u64,
        sig: Option<String>,
        nonce: u64,
        amount: u64,
    ) -> InstructionWithMetadata {
        make_release_funds_instruction_on_instance(
            slot,
            sig,
            nonce,
            amount,
            release_funds_instance(),
        )
    }

    fn make_release_funds_instruction_on_instance(
        slot: u64,
        sig: Option<String>,
        nonce: u64,
        amount: u64,
        instance: Pubkey,
    ) -> InstructionWithMetadata {
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::ReleaseFunds {
                accounts: ReleaseFundsAccounts {
                    payer: make_pubkey(10),
                    operator: make_pubkey(11),
                    instance,
                    withdrawal_bitmap: make_pubkey(12),
                    operator_pda: make_pubkey(13),
                    mint: make_pubkey(2),
                    allowed_mint: make_pubkey(14),
                    user_ata: make_pubkey(15),
                    instance_ata: make_pubkey(16),
                    token_program: make_pubkey(17),
                    associated_token_program: make_pubkey(18),
                    event_authority: make_pubkey(19),
                    private_channel_escrow_program: make_pubkey(20),
                },
                data: ReleaseFundsData {
                    amount,
                    user: make_pubkey(1),
                    transaction_nonce: nonce,
                },
            })),
            slot,
            program_type: ProgramType::Escrow,
            signature: sig,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    // ========================================================================
    // convert_to_db_models tests
    // ========================================================================

    #[test]
    fn convert_deposit_with_explicit_recipient() {
        let recipient = make_pubkey(99);
        let ix = make_deposit_instruction(100, Some("sig1".to_string()), Some(recipient));
        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&deposit_instance()));
        assert!(mint.is_none());
        assert!(status.is_none());
        let txn = txn.unwrap();
        assert_eq!(txn.signature, "sig1");
        assert_eq!(txn.slot, 100);
        // event.amount = 990, data.amount = 1000 (see make_deposit_instruction).
        // The DB row must carry the event-reported amount.
        assert_eq!(txn.amount, TokenAmount(990));
        assert_eq!(txn.recipient, recipient.to_string());
        assert_eq!(txn.initiator, make_pubkey(1).to_string());
        assert!(matches!(txn.transaction_type, TransactionType::Deposit));
    }

    #[test]
    fn convert_deposit_none_recipient_defaults_to_user() {
        let ix = make_deposit_instruction(50, Some("sig2".to_string()), None);
        let (_, _, txn, _) = convert_to_db_models(&ix, Some(&deposit_instance()));
        let txn = txn.unwrap();
        // recipient should default to accounts.user
        assert_eq!(txn.recipient, make_pubkey(1).to_string());
    }

    #[test]
    fn convert_deposit_with_zero_received_amount_is_dropped() {
        let ix = make_deposit_instruction_on_instance(
            60,
            Some("sig-zero".to_string()),
            None,
            deposit_instance(),
            0,
        );
        let (_, _, txn, _) = convert_to_db_models(&ix, Some(&deposit_instance()));
        assert!(txn.is_none());
    }

    #[test]
    fn convert_allow_mint_returns_mint_no_txn() {
        let mut ix = make_allow_mint_instruction(200, Some("sig3".to_string()), 6);
        let ProgramInstruction::Escrow(escrow) = &mut ix.instruction else {
            unreachable!("built as an escrow instruction");
        };
        let EscrowInstruction::AllowMint { event, .. } = escrow.as_mut() else {
            unreachable!("built as AllowMint");
        };
        event.confidential_only = true;
        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&allow_mint_instance()));
        assert!(txn.is_none());
        let status = status.expect("AllowMint must emit a status change");
        assert_eq!(status.status, MintStatus::Allowed);
        assert_eq!(status.mint_address, make_pubkey(2).to_string());
        // AllowMint re-opens both gates on chain, so a re-allow must clear a
        // withdrawal block the mirror is still carrying.
        assert!(!status.withdrawals_blocked);
        let mint = mint.unwrap();
        assert_eq!(mint.mint_address, make_pubkey(2).to_string());
        assert_eq!(mint.decimals, 6);
        assert_eq!(mint.status, "allowed");
        assert_eq!(mint.withdraw_fee, TokenAmount(ALLOW_MINT_WITHDRAW_FEE));
        assert_eq!(
            mint.min_withdraw_amount,
            TokenAmount(ALLOW_MINT_MIN_WITHDRAW_AMOUNT)
        );
        assert!(mint.confidential_only);
        assert_eq!(
            mint.allow_mint_slot, 200,
            "the fee is stamped with its AllowMint's slot"
        );
    }

    #[test]
    fn convert_block_mint_returns_blocked_status_no_mint_no_txn() {
        let ix = make_block_mint_instruction(210, Some("sig-block-1".to_string()), true, false);
        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&allow_mint_instance()));
        // Block never upserts a mints row and never produces a transaction —
        // only a "blocked" status transition for the already-allowed mint.
        assert!(mint.is_none());
        assert!(txn.is_none());
        let status = status.expect("BlockMint must emit a status change");
        assert_eq!(status.status, MintStatus::Blocked);
        assert_eq!(status.mint_address, make_pubkey(2).to_string());
        // Deposits only: the withdrawal gate must not be dragged along with it.
        assert!(!status.withdrawals_blocked);
    }

    // The status column tracks the deposit gate, so a withdrawals-only block
    // leaves deposits recorded as allowed.
    #[test]
    fn convert_block_mint_withdrawals_only_keeps_deposits_allowed() {
        let ix = make_block_mint_instruction(
            211,
            Some("sig-block-withdrawals".to_string()),
            false,
            true,
        );
        let (_, status, _, _) = convert_to_db_models(&ix, Some(&allow_mint_instance()));
        let status = status.expect("BlockMint must emit a status change");
        assert_eq!(status.status, MintStatus::Allowed);
        // This is the flag the withdrawal pre-flight reads once it is mirrored.
        assert!(status.withdrawals_blocked);
    }

    #[test]
    fn convert_withdraw_funds() {
        let ix = make_withdraw_instruction(300, Some("sig4".to_string()));
        let (mint, status, txn, _) = convert_to_db_models(&ix, None);
        assert!(mint.is_none());
        assert!(status.is_none());
        let txn = txn.unwrap();
        assert_eq!(txn.amount, TokenAmount(500));
        assert_eq!(txn.recipient, make_pubkey(20).to_string());
        assert!(matches!(txn.transaction_type, TransactionType::Withdrawal));
    }

    #[test]
    fn convert_threads_instruction_index_into_db_rows() {
        let sig = "shared_sig".to_string();

        let mut ix0 = make_deposit_instruction(100, Some(sig.clone()), None);
        ix0.instruction_index = 0;
        let mut ix1 = make_deposit_instruction(100, Some(sig.clone()), None);
        ix1.instruction_index = 1;

        let (_, _, txn0, _) = convert_to_db_models(&ix0, Some(&deposit_instance()));
        let (_, _, txn1, _) = convert_to_db_models(&ix1, Some(&deposit_instance()));

        let txn0 = txn0.unwrap();
        let txn1 = txn1.unwrap();
        assert_eq!(txn0.signature, sig);
        assert_eq!(txn1.signature, sig);
        assert_eq!(txn0.instruction_index, 0);
        assert_eq!(txn1.instruction_index, 1);
    }

    #[test]
    fn convert_no_signature_returns_none() {
        let ix = make_deposit_instruction(100, None, None);
        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&deposit_instance()));
        assert!(mint.is_none());
        assert!(status.is_none());
        assert!(txn.is_none());
    }

    #[test]
    fn convert_catchall_escrow_variant_returns_none() {
        let ix = make_rotate_bitmap_instruction(100, Some("sig5".to_string()));
        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&rotate_bitmap_instance()));
        assert!(mint.is_none());
        assert!(status.is_none());
        assert!(txn.is_none());
    }

    #[test]
    fn convert_drops_deposit_targeting_foreign_instance() {
        let watched = deposit_instance();
        let foreign = make_pubkey(99);

        let ix = InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::Deposit {
                accounts: DepositAccounts {
                    payer: make_pubkey(10),
                    user: make_pubkey(1),
                    instance: foreign,
                    mint: make_pubkey(2),
                    allowed_mint: make_pubkey(12),
                    user_ata: make_pubkey(13),
                    instance_ata: make_pubkey(14),
                    system_program: make_pubkey(15),
                    token_program: make_pubkey(16),
                    associated_token_program: make_pubkey(17),
                    event_authority: make_pubkey(18),
                    private_channel_escrow_program: make_pubkey(19),
                },
                data: DepositData {
                    amount: 1000,
                    recipient: None,
                },
                event: DepositEvent { amount: 1000 },
            })),
            slot: 100,
            program_type: ProgramType::Escrow,
            signature: Some("sig_exploit".to_string()),
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        };

        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&watched));
        assert!(mint.is_none());
        assert!(status.is_none());
        assert!(txn.is_none());
    }

    #[test]
    fn convert_drops_allow_mint_targeting_foreign_instance() {
        let watched = allow_mint_instance();
        let foreign = make_pubkey(99);

        let ix = InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::AllowMint {
                accounts: AllowMintAccounts {
                    payer: make_pubkey(10),
                    admin: make_pubkey(11),
                    instance: foreign,
                    mint: make_pubkey(2),
                    allowed_mint: make_pubkey(13),
                    instance_ata: make_pubkey(14),
                    system_program: make_pubkey(15),
                    token_program: make_pubkey(16),
                    associated_token_program: make_pubkey(17),
                    event_authority: make_pubkey(18),
                    private_channel_escrow_program: make_pubkey(19),
                },
                data: AllowMintData {
                    bump: 255,
                    withdraw_fee: ALLOW_MINT_WITHDRAW_FEE,
                    min_withdraw_amount: ALLOW_MINT_MIN_WITHDRAW_AMOUNT,
                },
                event: AllowMintEvent {
                    decimals: 6,
                    confidential_only: false,
                },
            })),
            slot: 200,
            program_type: ProgramType::Escrow,
            signature: Some("sig_exploit".to_string()),
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        };

        let (mint, status, txn, _) = convert_to_db_models(&ix, Some(&watched));
        assert!(mint.is_none());
        assert!(status.is_none());
        assert!(txn.is_none());
    }

    // ========================================================================
    // TransactionProcessor tests
    // ========================================================================

    /// Fast retry policy for tests: a couple of attempts, no sleeping, so a
    /// permanent failure exhausts immediately and a transient one self-heals.
    fn fast_retry() -> WriteRetryPolicy {
        WriteRetryPolicy {
            max_attempts: 2,
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
        }
    }

    /// Unwrap the next message as a slot checkpoint, panicking on a Regate; keeps
    /// the slot-oriented recv sites terse now that the channel carries CheckpointMsg.
    async fn recv_slot(rx: &mut mpsc::Receiver<CheckpointMsg>) -> CheckpointUpdate {
        match rx.recv().await.expect("expected a checkpoint message") {
            CheckpointMsg::Slot(update) => update,
            CheckpointMsg::Regate { target, .. } => {
                panic!("expected a Slot checkpoint, got Regate(target={target})")
            }
        }
    }

    /// Poll the committed checkpoint until it reaches `want`, so a test can await a
    /// durable flush without racing the writer's batch timer.
    async fn wait_for_checkpoint(mock: &MockStorage, program: &str, want: u64) {
        for _ in 0..200 {
            if mock.get_committed_checkpoint(program).await.unwrap() == Some(want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("checkpoint for {program} never reached {want}");
    }

    fn make_processor_and_rx(
        escrow_instance_id: Pubkey,
    ) -> (
        TransactionProcessor,
        tokio::sync::mpsc::Receiver<CheckpointMsg>,
    ) {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let (checkpoint_tx, checkpoint_rx) = tokio::sync::mpsc::channel(100);
        let processor = TransactionProcessor::new(storage, checkpoint_tx)
            .with_escrow_instance_id(escrow_instance_id)
            .with_write_retry(fast_retry());
        (processor, checkpoint_rx)
    }

    fn make_processor_with_mock(
        escrow_instance_id: Pubkey,
    ) -> (
        TransactionProcessor,
        tokio::sync::mpsc::Receiver<CheckpointMsg>,
        MockStorage,
    ) {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let (checkpoint_tx, checkpoint_rx) = tokio::sync::mpsc::channel(100);
        let processor = TransactionProcessor::new(storage, checkpoint_tx)
            .with_escrow_instance_id(escrow_instance_id)
            .with_write_retry(fast_retry());
        (processor, checkpoint_rx, mock)
    }

    #[tokio::test]
    async fn finalize_empty_slot_sends_checkpoint() {
        let (mut processor, mut checkpoint_rx) = make_processor_and_rx(deposit_instance());
        processor
            .finalize_and_checkpoint(42, ProgramType::Escrow, None)
            .await
            .unwrap();
        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 42);
        assert_eq!(cp.program_type, ProgramType::Escrow);
        assert!(processor.slot_buffers.is_empty());
    }

    #[tokio::test]
    async fn finalize_with_deposits_inserts_batch() {
        let (mut processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        processor.buffer(make_deposit_instruction(100, Some("s1".to_string()), None));
        processor
            .finalize_and_checkpoint(100, ProgramType::Escrow, None)
            .await
            .unwrap();

        {
            let inserted = mock.inserted_transactions.lock().unwrap();
            assert_eq!(inserted.len(), 1);
            assert_eq!(inserted[0].len(), 1);
        }

        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 100);
    }

    #[tokio::test]
    async fn finalize_with_mints_upserts_first() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(allow_mint_instance());
        processor.buffer(make_allow_mint_instruction(200, Some("s2".to_string()), 6));
        processor
            .finalize_and_checkpoint(200, ProgramType::Escrow, None)
            .await
            .unwrap();

        {
            let mints = mock.mints.lock().unwrap();
            assert_eq!(mints.len(), 1);
            assert!(mints.contains_key(&make_pubkey(2).to_string()));
        }

        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 200);
    }

    /// A gap repair finalizing an older AllowMint after a live one must not regress the profile.
    #[tokio::test]
    async fn finalize_keeps_newer_mint_profile_over_older_slot() {
        let (mut processor, _checkpoint_rx, mock) = make_processor_with_mock(allow_mint_instance());
        let live_slot = 106;
        let live_decimals = 9;
        let repaired_slot = 103;

        processor.buffer(make_allow_mint_instruction(
            live_slot,
            Some("sig-live".to_string()),
            live_decimals,
        ));
        processor
            .finalize_and_checkpoint(live_slot, ProgramType::Escrow, None)
            .await
            .unwrap();

        processor.buffer(make_allow_mint_instruction(
            repaired_slot,
            Some("sig-repaired".to_string()),
            6,
        ));
        processor
            .finalize_and_checkpoint(repaired_slot, ProgramType::Escrow, None)
            .await
            .unwrap();

        let mints = mock.mints.lock().unwrap();
        let row = &mints[&make_pubkey(2).to_string()];
        assert_eq!(row.decimals, live_decimals as i16);
        assert_eq!(row.allow_mint_slot, live_slot as i64);
    }

    #[tokio::test]
    async fn finalize_writes_mint_status_history_on_allow_mint() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(allow_mint_instance());
        processor.buffer(make_allow_mint_instruction(
            200,
            Some("sig-allow-1".to_string()),
            6,
        ));
        processor
            .finalize_and_checkpoint(200, ProgramType::Escrow, None)
            .await
            .unwrap();

        {
            let rows = mock.mint_status_history.lock().unwrap();
            assert_eq!(rows.len(), 1, "exactly one status row should be written");
            assert_eq!(rows[0].mint_address, make_pubkey(2).to_string());
            assert_eq!(rows[0].status, "allowed");
            assert_eq!(rows[0].effective_slot, 200);
            assert_eq!(rows[0].signature, "sig-allow-1");
        }

        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 200);
    }

    #[tokio::test]
    async fn finalize_writes_blocked_status_on_block_mint() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(allow_mint_instance());
        // Seed the allowed mints row the prior AllowMint would have created.
        mock.mints.lock().unwrap().insert(
            make_pubkey(2).to_string(),
            DbMint::new(
                make_pubkey(2).to_string(),
                6,
                spl_token::id().to_string(),
                TokenAmount(ALLOW_MINT_WITHDRAW_FEE),
            ),
        );
        processor.buffer(make_block_mint_instruction(
            250,
            Some("sig-block-2".to_string()),
            true,
            false,
        ));
        processor
            .finalize_and_checkpoint(250, ProgramType::Escrow, None)
            .await
            .unwrap();

        {
            let rows = mock.mint_status_history.lock().unwrap();
            assert_eq!(rows.len(), 1, "exactly one status row should be written");
            assert_eq!(rows[0].mint_address, make_pubkey(2).to_string());
            assert_eq!(rows[0].status, "blocked");
            assert_eq!(rows[0].effective_slot, 250);
            assert_eq!(rows[0].signature, "sig-block-2");
        }
        {
            // Block flips the existing row to "blocked" without creating a new one.
            let mints = mock.mints.lock().unwrap();
            assert_eq!(mints.len(), 1, "BlockMint must not create a new mints row");
            assert_eq!(
                mints.get(&make_pubkey(2).to_string()).unwrap().status,
                "blocked"
            );
        }

        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 250);
    }

    /// A history row keeps the block position of the instruction it came from.
    #[tokio::test]
    async fn finalize_writes_block_position_on_mint_status_history() {
        let (mut processor, _checkpoint_rx, mock) = make_processor_with_mock(allow_mint_instance());
        let slot = 250;
        let (transaction_index, instruction_index, inner_index) = (4, 2, 1);
        processor.buffer(InstructionWithMetadata {
            transaction_index,
            instruction_index,
            inner_index: Some(inner_index),
            ..make_block_mint_instruction(slot, Some("sig-block".to_string()), true, false)
        });
        processor
            .finalize_and_checkpoint(slot, ProgramType::Escrow, None)
            .await
            .unwrap();

        let rows = mock.mint_status_history.lock().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].transaction_index, transaction_index as i32);
        assert_eq!(rows[0].instruction_index, instruction_index as i32);
        assert_eq!(rows[0].inner_index, Some(inner_index as i32));
    }

    // ========================================================================
    // observed release recording
    // ========================================================================

    /// One row of the observed-release table.
    struct ObservedReleaseCase {
        label: &'static str,
        nonce: u64,
        slot: u64,
        signature: &'static str,
        amount: u64,
    }

    /// The refund gate reads this record, so a release the indexer saw land has
    /// to reach storage with its nonce, signature and slot intact. Reconciliation
    /// subtracts its amount, so that must survive the full u64 range too.
    #[tokio::test]
    async fn finalize_records_observed_release() {
        let cases = [
            ObservedReleaseCase {
                label: "first release",
                nonce: 42,
                slot: 300,
                signature: "sig-release-current",
                amount: 750,
            },
            ObservedReleaseCase {
                label: "later release",
                nonce: 43,
                slot: 301,
                signature: "sig-release-later",
                amount: 750,
            },
            ObservedReleaseCase {
                label: "release just past i64::MAX",
                nonce: 47,
                slot: 302,
                signature: "sig-release-past-i64",
                amount: i64::MAX as u64 + 1,
            },
            ObservedReleaseCase {
                label: "release of u64::MAX",
                nonce: 48,
                slot: 303,
                signature: "sig-release-u64-max",
                amount: u64::MAX,
            },
        ];

        for case in cases {
            let (mut processor, mut checkpoint_rx, mock) =
                make_processor_with_mock(release_funds_instance());
            processor.buffer(make_release_funds_instruction(
                case.slot,
                Some(case.signature.to_string()),
                case.nonce,
                case.amount,
            ));
            processor
                .finalize_and_checkpoint(case.slot, ProgramType::Escrow, None)
                .await
                .expect("the slot must finalize");

            let recorded = mock
                .get_observed_release(case.nonce as i64)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{} must record the release", case.label));
            assert_eq!(
                recorded.withdrawal_nonce, case.nonce as i64,
                "{}",
                case.label
            );
            assert_eq!(recorded.signature, case.signature, "{}", case.label);
            assert_eq!(recorded.slot, case.slot as i64, "{}", case.label);
            assert_eq!(
                recorded.amount,
                Some(TokenAmount(case.amount)),
                "{}",
                case.label
            );

            let cp = recv_slot(&mut checkpoint_rx).await;
            assert_eq!(cp.slot, case.slot, "{}", case.label);
        }
    }

    /// Live indexing, a backfill and a resync all see the same release, so
    /// re-observing one must neither error nor leave a second row behind. The
    /// first observation is the one kept, so a replay cannot rewrite the
    /// signature a refund would be judged against.
    #[tokio::test]
    async fn finalize_reobserving_a_release_is_idempotent() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(release_funds_instance());

        for _ in 0..2 {
            processor.buffer(make_release_funds_instruction(
                310,
                Some("sig-release-replay".to_string()),
                44,
                750,
            ));
            processor
                .finalize_and_checkpoint(310, ProgramType::Escrow, None)
                .await
                .expect("the slot must finalize");
            recv_slot(&mut checkpoint_rx).await;
        }

        let store = mock.observed_releases.lock().unwrap();
        assert_eq!(store.len(), 1, "a replayed release must not duplicate");
        assert_eq!(store.get(&44).unwrap().signature, "sig-release-replay");
    }

    /// A release on an instance this indexer does not watch is not ours to
    /// record. Recording it would let anyone who can call the escrow program on
    /// an instance of their own choosing plant a record that blocks a refund
    /// this operator owes.
    #[tokio::test]
    async fn finalize_drops_observed_release_on_foreign_instance() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(release_funds_instance());
        processor.buffer(make_release_funds_instruction_on_instance(
            320,
            Some("sig-release-foreign".to_string()),
            45,
            750,
            make_pubkey(99),
        ));
        processor
            .finalize_and_checkpoint(320, ProgramType::Escrow, None)
            .await
            .expect("the slot must finalize");

        assert!(mock.observed_releases.lock().unwrap().is_empty());
        recv_slot(&mut checkpoint_rx).await;
    }

    /// The checkpoint is what says a slot's releases are on record, so a slot
    /// whose releases will not write has to fail outright. Merely withholding
    /// the checkpoint is not enough: `CheckpointState::apply` takes a plain
    /// `max`, so the next slot would leapfrog this one and the hole would read
    /// as a clean negative forever after.
    #[tokio::test]
    async fn finalize_observed_release_failure_fails_the_slot() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(release_funds_instance());
        mock.set_should_fail("insert_observed_releases_batch", true);
        processor.buffer(make_release_funds_instruction(
            330,
            Some("sig-release-fail".to_string()),
            46,
            750,
        ));
        let result = processor
            .finalize_and_checkpoint(330, ProgramType::Escrow, None)
            .await;

        assert!(
            result.is_err(),
            "a release write that outlives the retry budget must fail the slot"
        );
        assert!(checkpoint_rx.try_recv().is_err());
    }

    /// A transient write failure is ridden out by the retry: the slot finalizes
    /// Ok, the row lands, and exactly one checkpoint is sent.
    #[tokio::test]
    async fn finalize_retries_then_succeeds_transient() {
        let (mut processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        // Fail the first call, then succeed on retry (fast policy allows 2).
        mock.set_fail_times("insert_db_transactions_batch", 1);
        processor.buffer(make_deposit_instruction(
            401,
            Some("s-retry".to_string()),
            None,
        ));

        processor
            .finalize_and_checkpoint(401, ProgramType::Escrow, None)
            .await
            .expect("transient failure should self-heal");

        {
            let inserted = mock.inserted_transactions.lock().unwrap();
            assert_eq!(inserted.len(), 1, "row lands once after the retry");
            assert_eq!(inserted[0][0].slot, 401);
        }
        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 401);
        // Exactly one checkpoint - the failed attempt did not also send one.
        assert!(checkpoint_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn finalize_mint_status_failure_exhausts_returns_err() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(allow_mint_instance());
        mock.set_should_fail("insert_mint_statuses_batch", true);
        processor.buffer(make_allow_mint_instruction(
            201,
            Some("sig-allow-2".to_string()),
            6,
        ));
        let result = processor
            .finalize_and_checkpoint(201, ProgramType::Escrow, None)
            .await;

        assert!(result.is_err(), "permanent write failure is fatal");
        assert!(checkpoint_rx.try_recv().is_err());
    }

    /// AllowMint + Deposit for the same mint in one slot: if the mint-status
    /// write fails permanently, the deposit row must be withheld (else the gate
    /// would quarantine it) and the slot fails fatally so it replays.
    #[tokio::test]
    async fn finalize_mint_status_failure_withholds_deposit_then_exhausts() {
        // Both instructions must target the configured instance, or the
        // instance filter would drop one and defeat the test's intent.
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(allow_mint_instance());
        mock.set_should_fail("insert_mint_statuses_batch", true);
        processor.buffer(make_allow_mint_instruction(
            202,
            Some("sig-allow-3".to_string()),
            6,
        ));
        processor.buffer(make_deposit_instruction_on_instance(
            202,
            Some("sig-deposit-3".to_string()),
            None,
            allow_mint_instance(),
            990,
        ));
        let result = processor
            .finalize_and_checkpoint(202, ProgramType::Escrow, None)
            .await;

        assert!(result.is_err(), "permanent write failure is fatal");
        // Checkpoint withheld so the slot replays.
        assert!(checkpoint_rx.try_recv().is_err());
        // Deposit row must not be committed without its backing status row.
        assert!(
            mock.inserted_transactions.lock().unwrap().is_empty(),
            "deposit must be withheld when the mint-status write failed"
        );
    }

    #[tokio::test]
    async fn finalize_upsert_mints_failure_exhausts_returns_err() {
        let (mut processor, mut checkpoint_rx, mock) =
            make_processor_with_mock(allow_mint_instance());
        mock.set_should_fail("upsert_mints_batch", true);
        processor.buffer(make_allow_mint_instruction(300, Some("s3".to_string()), 6));
        let result = processor
            .finalize_and_checkpoint(300, ProgramType::Escrow, None)
            .await;

        assert!(result.is_err(), "permanent write failure is fatal");
        assert!(checkpoint_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn finalize_transaction_failure_exhausts_returns_err() {
        let (mut processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        mock.set_should_fail("insert_db_transactions_batch", true);
        processor.buffer(make_deposit_instruction(400, Some("s4".to_string()), None));
        let result = processor
            .finalize_and_checkpoint(400, ProgramType::Escrow, None)
            .await;

        assert!(result.is_err(), "permanent write failure is fatal");
        assert!(checkpoint_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn start_processes_instruction_then_slot_complete() {
        let (processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        let ix = make_deposit_instruction(500, Some("s5".to_string()), None);
        tx.send(ProcessorMessage::Instruction(ix)).await.unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: 500,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        let result = processor.start(rx).await;
        assert!(result.is_ok());

        {
            let inserted = mock.inserted_transactions.lock().unwrap();
            assert_eq!(inserted.len(), 1);
        }

        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 500);
    }

    /// The processor forwards a Regate in-band ahead of the slot it precedes and
    /// does no DB write for it, locking the FIFO ordering the gate re-arm depends on.
    #[tokio::test]
    async fn processor_forwards_regate_before_slot_in_order() {
        let (processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            500,
            Some("s5".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::Regate {
            program_type: ProgramType::Escrow,
            from: 100,
            target: 110,
        })
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: 500,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        processor.start(rx).await.unwrap();

        // Regate is forwarded first, ahead of slot 500's checkpoint.
        match checkpoint_rx.recv().await.unwrap() {
            CheckpointMsg::Regate {
                program_type,
                from,
                target,
            } => {
                assert_eq!(program_type, ProgramType::Escrow);
                assert_eq!(from, 100);
                assert_eq!(target, 110);
            }
            other => panic!("expected Regate first, got {other:?}"),
        }
        let cp = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(cp.slot, 500);

        // No DB write for the Regate: only slot 500's deposit row landed.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert_eq!(inserted.len(), 1);
        assert_eq!(inserted[0][0].slot, 500);
    }

    /// Finalizing slot A inserts only A's rows and leaves B buffered until B's own SlotComplete.
    #[tokio::test]
    async fn interleaved_slots_finalize_independently() {
        const SLOT_A: u64 = 600;
        const SLOT_B: u64 = 601;
        let (processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            SLOT_A,
            Some("a".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            SLOT_B,
            Some("b".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: SLOT_A,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: SLOT_B,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        processor.start(rx).await.unwrap();

        // Scope the std Mutex guard so it is dropped before the awaits below.
        {
            let batches = mock.inserted_transactions.lock().unwrap();
            assert_eq!(batches.len(), 2, "each slot finalizes its own batch");
            assert_eq!(batches[0][0].signature, "a");
            assert_eq!(batches[0][0].slot, SLOT_A as i64);
            assert_eq!(batches[1][0].signature, "b");
            assert_eq!(batches[1][0].slot, SLOT_B as i64);
        }

        let first = recv_slot(&mut checkpoint_rx).await;
        let second = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(first.slot, SLOT_A);
        assert_eq!(second.slot, SLOT_B);
    }

    /// A foreign SlotComplete between a same-slot AllowMint and Deposit must not split the
    /// finalize: the later permanent mint-status failure still withholds the deposit,
    /// withholds SLOT_S's checkpoint, and fails the processor fatally.
    #[tokio::test]
    async fn same_slot_atomicity_survives_foreign_slotcomplete() {
        const SLOT_S: u64 = 700;
        const LIVE_TIP: u64 = 9_000_000;
        let (processor, mut checkpoint_rx, mock) = make_processor_with_mock(allow_mint_instance());
        mock.set_should_fail("insert_mint_statuses_batch", true);
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        tx.send(ProcessorMessage::Instruction(make_allow_mint_instruction(
            SLOT_S,
            Some("allow".to_string()),
            6,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: LIVE_TIP,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        tx.send(ProcessorMessage::Instruction(
            make_deposit_instruction_on_instance(
                SLOT_S,
                Some("deposit".to_string()),
                None,
                allow_mint_instance(),
                990,
            ),
        ))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: SLOT_S,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        let result = processor.start(rx).await;
        assert!(
            result.is_err(),
            "permanent same-slot write failure is fatal"
        );

        let mut checkpointed = Vec::new();
        while let Ok(msg) = checkpoint_rx.try_recv() {
            if let CheckpointMsg::Slot(cp) = msg {
                checkpointed.push(cp.slot);
            }
        }
        assert_eq!(
            checkpointed,
            vec![LIVE_TIP],
            "only the empty live tip checkpoints; SLOT_S is withheld"
        );
        assert!(
            mock.inserted_transactions.lock().unwrap().is_empty(),
            "deposit must be withheld when its same-slot mint-status write failed"
        );
    }

    // ========================================================================
    // Reconcile-in-place (resync consumed-set) tests
    // ========================================================================

    use solana_sdk::signature::Signature;

    const RECONCILE_SLOT: u64 = 800;
    const SERVICED_DEPOSIT_SIG: &str = "serviced-deposit-sig";
    const SERVICED_WITHDRAW_SIG: &str = "serviced-withdraw-sig";
    /// Amounts the deposit (event) and withdraw fixtures carry.
    const DEPOSIT_EVENT_AMOUNT: u64 = 990;
    const WITHDRAW_AMOUNT: u64 = 500;

    /// The channel mint the operator would have landed for a fixture row: `amount` of
    /// the fixture mint into `owner`'s spl-token ATA.
    fn landed_mint(
        signature: Signature,
        kind: ConsumedMintKind,
        owner: Pubkey,
        amount: u64,
    ) -> ConsumedMint {
        let mint = make_pubkey(2);
        ConsumedMint {
            signature,
            kind,
            mint,
            recipient_ata: get_associated_token_address_with_program_id(
                &owner,
                &mint,
                &spl_token::id(),
            ),
            token_program: spl_token::id(),
            amount,
        }
    }

    fn make_processor_with_consumed(
        escrow_instance_id: Pubkey,
        consumed: ConsumedSet,
    ) -> (
        TransactionProcessor,
        tokio::sync::mpsc::Receiver<CheckpointMsg>,
        MockStorage,
    ) {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let (checkpoint_tx, checkpoint_rx) = tokio::sync::mpsc::channel(100);
        let processor = TransactionProcessor::new(storage, checkpoint_tx)
            .with_escrow_instance_id(escrow_instance_id)
            .with_consumed_set(Arc::new(consumed));
        (processor, checkpoint_rx, mock)
    }

    /// Source-event-id for a top-level deposit row.
    fn deposit_event_id(signature: &str) -> SourceEventId {
        SourceEventId::new(signature, 0, None)
    }

    /// A deposit already minted on the channel rebuilds `completed` with its mint sig,
    /// never `pending` (so the fetcher cannot re-mint it).
    #[tokio::test]
    async fn resync_reconcile_completes_serviced_deposit() {
        let mint_sig = Signature::new_unique();
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            landed_mint(
                mint_sig,
                ConsumedMintKind::Deposit,
                make_pubkey(1),
                DEPOSIT_EVENT_AMOUNT,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(deposit_instance(), consumed);
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::Completed);
        assert_eq!(
            row.counterpart_signature.as_deref(),
            Some(mint_sig.to_string().as_str())
        );
    }

    /// A new, unserviced deposit rebuilds `pending` (no false-completed) even with a
    /// non-empty consumed-set that does not contain it.
    #[tokio::test]
    async fn resync_reconcile_leaves_new_deposit_pending() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id("some-other-deposit"),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Deposit,
                make_pubkey(1),
                DEPOSIT_EVENT_AMOUNT,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(deposit_instance(), consumed);
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::Pending);
        assert!(row.counterpart_signature.is_none());
    }

    /// A withdrawal whose release failed and was reminted rebuilds `failed_reminted`
    /// with its remint sig, so the operator never releases (double-pays) it.
    #[tokio::test]
    async fn resync_reconcile_reclassifies_reminted_withdrawal() {
        let remint_sig = Signature::new_unique();
        let mut consumed = ConsumedSet::new();
        let id = SourceEventId::new(SERVICED_WITHDRAW_SIG, 0, None);
        consumed.insert(
            id,
            landed_mint(
                remint_sig,
                ConsumedMintKind::Remint,
                make_pubkey(1),
                WITHDRAW_AMOUNT,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(Pubkey::default(), consumed);
        processor.buffer(make_withdraw_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_WITHDRAW_SIG.to_string()),
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::FailedReminted);
        assert_eq!(
            row.landed_remint_signature.as_deref(),
            Some(remint_sig.to_string().as_str())
        );
    }

    /// A recorded mint whose amount differs from the rebuilt deposit is quarantined, not
    /// completed: the channel mint does not prove this deposit was issued.
    #[tokio::test]
    async fn resync_reconcile_quarantines_deposit_with_wrong_amount() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Deposit,
                make_pubkey(1),
                DEPOSIT_EVENT_AMOUNT + 1,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(deposit_instance(), consumed);
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::ManualReview);
        assert!(row.counterpart_signature.is_none());
    }

    /// A recorded mint into another owner's ATA is quarantined, not completed.
    #[tokio::test]
    async fn resync_reconcile_quarantines_deposit_with_wrong_recipient() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Deposit,
                make_pubkey(99),
                DEPOSIT_EVENT_AMOUNT,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(deposit_instance(), consumed);
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::ManualReview);
        assert!(row.counterpart_signature.is_none());
    }

    /// A recorded mint of another token is quarantined, not completed.
    #[tokio::test]
    async fn resync_reconcile_quarantines_deposit_with_wrong_mint() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            ConsumedMint {
                mint: make_pubkey(98),
                ..landed_mint(
                    Signature::new_unique(),
                    ConsumedMintKind::Deposit,
                    make_pubkey(1),
                    DEPOSIT_EVENT_AMOUNT,
                )
            },
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(deposit_instance(), consumed);
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::ManualReview);
        assert!(row.counterpart_signature.is_none());
    }

    /// A recorded remint whose amount differs from the rebuilt withdrawal is quarantined,
    /// not marked reminted.
    #[tokio::test]
    async fn resync_reconcile_quarantines_remint_with_wrong_amount() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            SourceEventId::new(SERVICED_WITHDRAW_SIG, 0, None),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Remint,
                make_pubkey(1),
                WITHDRAW_AMOUNT + 1,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(Pubkey::default(), consumed);
        processor.buffer(make_withdraw_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_WITHDRAW_SIG.to_string()),
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::ManualReview);
        assert!(row.landed_remint_signature.is_none());
    }

    /// A deposit id tagged as a remint is contradictory evidence of an authority-signed
    /// mint. Resync dropped the signature journal, so `pending` would let the gate mint
    /// again; the row is quarantined instead.
    #[tokio::test]
    async fn resync_reconcile_quarantines_kind_type_mismatch() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Remint,
                make_pubkey(1),
                DEPOSIT_EVENT_AMOUNT,
            ),
        );
        let (mut processor, _rx, mock) = make_processor_with_consumed(deposit_instance(), consumed);
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        let row = &inserted[0][0];
        assert_eq!(row.status, TransactionStatus::ManualReview);
        assert!(row.counterpart_signature.is_none());
    }

    /// The pre-drop validation pass derives rows exactly as the rebuild does but must
    /// leave the live database untouched: no rows, no checkpoint. It reports each row's mint.
    #[tokio::test]
    async fn validate_only_writes_nothing() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Deposit,
                make_pubkey(1),
                DEPOSIT_EVENT_AMOUNT,
            ),
        );
        let (processor, mut checkpoint_rx, mock) =
            make_processor_with_consumed(deposit_instance(), consumed);
        let row_mints = Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new()));
        let mut processor = processor
            .validate_only()
            .with_row_mint_sink(row_mints.clone());
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));

        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        assert!(mock.inserted_transactions.lock().unwrap().is_empty());
        assert!(
            checkpoint_rx.try_recv().is_err(),
            "no checkpoint may be sent"
        );
        assert_eq!(
            *row_mints.lock().unwrap(),
            std::collections::BTreeSet::from([make_pubkey(2).to_string()]),
            "the sink must hold exactly the rebuilt row's mint"
        );
    }

    /// Contradictory channel evidence aborts the validation pass, which is what lets
    /// resync refuse before it drops anything.
    #[tokio::test]
    async fn validate_only_rejects_mismatch() {
        let mut consumed = ConsumedSet::new();
        consumed.insert(
            deposit_event_id(SERVICED_DEPOSIT_SIG),
            landed_mint(
                Signature::new_unique(),
                ConsumedMintKind::Deposit,
                make_pubkey(1),
                DEPOSIT_EVENT_AMOUNT + 1,
            ),
        );
        let (processor, _checkpoint_rx, mock) =
            make_processor_with_consumed(deposit_instance(), consumed);
        let mut processor = processor.validate_only();
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));

        let result = processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::ConsumedMintMismatch { .. }
                ))
            ),
            "a mismatch must abort validation: {result:?}"
        );
        assert!(mock.inserted_transactions.lock().unwrap().is_empty());
    }

    /// The mismatch error names the source event, the channel mint and both sides of the
    /// field that differs, so the aborted resync says exactly what contradicted what.
    #[test]
    fn check_consumed_mint_reports_both_sides() {
        let channel_signature = Signature::new_unique();
        let row = DbTransactionBuilder::new(
            SERVICED_DEPOSIT_SIG.to_string(),
            RECONCILE_SLOT,
            make_pubkey(2).to_string(),
            DEPOSIT_EVENT_AMOUNT,
        )
        .initiator(make_pubkey(1).to_string())
        .recipient(make_pubkey(1).to_string())
        .transaction_type(TransactionType::Deposit)
        .build();
        let consumed_mint = landed_mint(
            channel_signature,
            ConsumedMintKind::Deposit,
            make_pubkey(1),
            DEPOSIT_EVENT_AMOUNT + 1,
        );

        let err = check_consumed_mint(&consumed_mint, &row)
            .expect_err("an amount mismatch must be reported")
            .to_string();
        for expected in [
            SourceEventId::from_row(&row).as_str().to_string(),
            SERVICED_DEPOSIT_SIG.to_string(),
            channel_signature.to_string(),
            DEPOSIT_EVENT_AMOUNT.to_string(),
            (DEPOSIT_EVENT_AMOUNT + 1).to_string(),
        ] {
            assert!(err.contains(&expected), "error must name {expected}: {err}");
        }
    }

    /// Regression contract: with no consumed-set configured, a deposit that *would*
    /// match rebuilds `pending` exactly as on the normal indexing path.
    #[tokio::test]
    async fn resync_reconcile_none_set_leaves_pending() {
        let (mut processor, _rx, mock) = make_processor_with_mock(deposit_instance());
        processor.buffer(make_deposit_instruction(
            RECONCILE_SLOT,
            Some(SERVICED_DEPOSIT_SIG.to_string()),
            None,
        ));
        processor
            .finalize_and_checkpoint(RECONCILE_SLOT, ProgramType::Escrow, None)
            .await
            .unwrap();

        let inserted = mock.inserted_transactions.lock().unwrap();
        assert_eq!(inserted[0][0].status, TransactionStatus::Pending);
        assert!(inserted[0][0].counterpart_signature.is_none());
    }

    #[tokio::test]
    async fn start_channel_close_exits_ok() {
        let (processor, _checkpoint_rx) = make_processor_and_rx(deposit_instance());
        let (_tx, rx) = tokio::sync::mpsc::channel(10);
        drop(_tx);

        let result = processor.start(rx).await;
        assert!(result.is_ok());
    }

    /// A permanently-failing slot write exhausts the retry and propagates out of
    /// the start loop as a fatal Err.
    #[tokio::test]
    async fn start_propagates_fatal_after_exhaustion() {
        const N: u64 = 800;
        let (processor, _checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        mock.set_should_fail("insert_db_transactions_batch", true);
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            N,
            Some("dep-n".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: N,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        let result = processor.start(rx).await;
        assert!(result.is_err());
    }

    /// The key no-leapfrog proof: when slot N's write fails permanently, start
    /// exits Err BEFORE processing N+1, so no checkpoint is sent and N+1 is
    /// never persisted. A restart would therefore replay from below N.
    #[tokio::test]
    async fn start_exhaustion_does_not_leapfrog_next_slot() {
        const N: u64 = 900;
        const N_NEXT: u64 = 901;
        let (processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        mock.set_should_fail("insert_db_transactions_batch", true);
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            N,
            Some("dep-n".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: N,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            N_NEXT,
            Some("dep-n-next".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: N_NEXT,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        let result = processor.start(rx).await;
        assert!(result.is_err(), "the failed slot is fatal");

        // No checkpoint for N or N+1.
        assert!(
            checkpoint_rx.try_recv().is_err(),
            "a withheld slot must not be leapfrogged"
        );
        // N+1's row was never written - the loop exited before processing it.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert!(
            inserted.iter().flatten().all(|t| t.slot != N_NEXT as i64),
            "N+1 must not be persisted after N fails"
        );
    }

    /// A slot that fails within the retry budget then succeeds does not break the
    /// happy path: N and N+1 both checkpoint in order and start ends Ok.
    #[tokio::test]
    async fn start_recovers_within_retries_continues() {
        const N: u64 = 1000;
        const N_NEXT: u64 = 1001;
        let (processor, mut checkpoint_rx, mock) = make_processor_with_mock(deposit_instance());
        // Fail N's write once, then succeed (fast policy allows 2 attempts).
        mock.set_fail_times("insert_db_transactions_batch", 1);
        let (tx, rx) = tokio::sync::mpsc::channel(10);

        for (slot, sig) in [(N, "dep-n"), (N_NEXT, "dep-n-next")] {
            tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
                slot,
                Some(sig.to_string()),
                None,
            )))
            .await
            .unwrap();
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }
        drop(tx);

        let result = processor.start(rx).await;
        assert!(result.is_ok(), "retry self-heal keeps the loop running");

        let first = recv_slot(&mut checkpoint_rx).await;
        let second = recv_slot(&mut checkpoint_rx).await;
        assert_eq!(first.slot, N);
        assert_eq!(second.slot, N_NEXT);
    }

    // ========================================================================
    // Channel-level integration: processor + checkpoint writer over real mpsc
    // ========================================================================

    /// Wire a real processor + checkpoint writer over real channels on one `MockStorage`, optionally gated, as the indexer does.
    fn spawn_pipeline(
        escrow_instance_id: Pubkey,
        gate: Option<(u64, u64)>,
    ) -> (
        mpsc::Sender<ProcessorMessage>,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
        MockStorage,
    ) {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let (instruction_tx, instruction_rx) = mpsc::channel(64);
        let (checkpoint_tx, checkpoint_rx) = mpsc::channel(64);

        let mut writer = CheckpointWriter::new(storage.clone())
            .with_batch_interval(1)
            .with_max_batch_size(1);
        if let Some((from_slot, target)) = gate {
            writer = writer.with_gate(from_slot, target);
        }
        let checkpoint_handle = writer.start(checkpoint_rx);

        let processor = TransactionProcessor::new(storage, checkpoint_tx)
            .with_escrow_instance_id(escrow_instance_id)
            .with_write_retry(fast_retry());
        let processor_handle = tokio::spawn(async move {
            processor.start(instruction_rx).await.unwrap();
        });

        (instruction_tx, processor_handle, checkpoint_handle, mock)
    }

    /// A live-tip SlotComplete during backfill must not advance the checkpoint past the unfilled gap (gate `(100, 105]`, fill 101..=105).
    #[tokio::test]
    async fn concurrent_backfill_live_interleave_never_skips() {
        const FROM: u64 = 100;
        const T0: u64 = 105;
        const DEPOSIT_SLOT: u64 = 103;
        const LIVE_TIP: u64 = 1_000_000;
        let (tx, processor_handle, checkpoint_handle, mock) =
            spawn_pipeline(deposit_instance(), Some((FROM, T0)));

        // A historical deposit, then the attack: a live-tip SlotComplete arrives
        // before backfill has filled the gap.
        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            DEPOSIT_SLOT,
            Some("dep-103".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: LIVE_TIP,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();

        // Backfill now closes the gap contiguously.
        for slot in (FROM + 1)..=T0 {
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }

        drop(tx);
        processor_handle.await.unwrap();
        checkpoint_handle.await.unwrap();

        // The persisted checkpoint ends at T0 and never reached the live tip.
        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            committed, T0,
            "checkpoint hands off at T0, never the live tip"
        );
        assert!(
            committed < LIVE_TIP,
            "checkpoint must never cross the unfilled gap to the live tip"
        );

        // The historical deposit row exists, and a restart would re-backfill from
        // a checkpoint at/above DEPOSIT_SLOT — the slot is not skipped.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert_eq!(inserted.len(), 1);
        assert_eq!(inserted[0][0].slot, DEPOSIT_SLOT as i64);
        assert!(committed >= DEPOSIT_SLOT);
    }

    /// With the shared startup boundary the live source resumes at target+1, so the
    /// frontier folds through the gap and continues into the live slots with no hole:
    /// gate `(100, 105]`, backfill fills 101..=105, live sends 106 and 107.
    #[tokio::test]
    async fn concurrent_backfill_hands_off_contiguously_to_live_start() {
        const FROM: u64 = 100;
        const T0: u64 = 105;
        const DEPOSIT_SLOT: u64 = 103;
        const LIVE_START: u64 = T0 + 1; // live source begins one past backfill's target
        const LIVE_END: u64 = 107;
        let (tx, processor_handle, checkpoint_handle, mock) =
            spawn_pipeline(deposit_instance(), Some((FROM, T0)));

        // A historical deposit inside the gap, then backfill closes the gap.
        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            DEPOSIT_SLOT,
            Some("dep-103".to_string()),
            None,
        )))
        .await
        .unwrap();
        for slot in (FROM + 1)..=T0 {
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }

        // The live source, starting at target+1, continues contiguously.
        for slot in LIVE_START..=LIVE_END {
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }

        drop(tx);
        processor_handle.await.unwrap();
        checkpoint_handle.await.unwrap();

        // The checkpoint advances through the gap into the live slots with no hole.
        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            committed, LIVE_END,
            "checkpoint hands off from backfill's target into the live slots"
        );

        // The historical deposit row exists and every slot 101..=107 was covered.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert_eq!(inserted.len(), 1);
        assert_eq!(inserted[0][0].slot, DEPOSIT_SLOT as i64);
        assert!(
            committed >= LIVE_END,
            "no slot in 101..=107 is skipped between backfill and live"
        );
    }

    /// The exact reconnect residual-gap reproduction, end-to-end through the real
    /// pipeline: the residual window (T_gf, T_sub] must be indexed, never leapfrogged by
    /// the live tip that resumes above it. Removing the writer's Regate arm makes this
    /// drive the checkpoint straight to the tip and skip the window, so it is the
    /// authoritative guard that value-bearing events there are never lost.
    #[tokio::test]
    async fn reconnect_residual_gap_is_not_leapfrogged() {
        const T_GF: u64 = 100; // stale tip the old gap-fill stopped at
        const T_SUB: u64 = 110; // real live resume slot observed on reconnect
        const RESIDUAL_DEPOSIT: u64 = 105; // a value-bearing event inside the window
        const LIVE_TIP: u64 = 9_000_000;
        let (tx, processor_handle, checkpoint_handle, mock) =
            spawn_pipeline(deposit_instance(), None);

        // Steady state before the reconnect: durable checkpoint and in-memory
        // frontier both sit at T_gf.
        tx.send(ProcessorMessage::SlotComplete {
            slot: T_GF,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        wait_for_checkpoint(&mock, "escrow", T_GF).await;

        // Reconnect: arm the gate to the observed resume slot, then the live tip and
        // the live resume slot arrive BEFORE the residual (100, 110] is backfilled.
        tx.send(ProcessorMessage::Regate {
            program_type: ProgramType::Escrow,
            from: T_GF,
            target: T_SUB,
        })
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: LIVE_TIP,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: T_SUB,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();

        // The durable checkpoint must stay frozen at T_gf even though slot 9_000_000
        // was processed - this is the leapfrog the ungated code commits.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            committed, T_GF,
            "checkpoint must not leapfrog the unfilled residual window"
        );

        // Backfill closes (100, 110] contiguously, including a real deposit at 105.
        for slot in (T_GF + 1)..=T_SUB {
            if slot == RESIDUAL_DEPOSIT {
                tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
                    RESIDUAL_DEPOSIT,
                    Some("dep-105".to_string()),
                    None,
                )))
                .await
                .unwrap();
            }
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }
        // A later live slot advances the checkpoint past the now-contiguous window.
        tx.send(ProcessorMessage::SlotComplete {
            slot: LIVE_TIP + 1,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();

        drop(tx);
        processor_handle.await.unwrap();
        checkpoint_handle.await.unwrap();

        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert!(
            committed > T_SUB,
            "checkpoint advances past the window once it is contiguous"
        );
        // The residual-window deposit was indexed, not silently lost.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert!(
            inserted
                .iter()
                .flatten()
                .any(|t| t.slot == RESIDUAL_DEPOSIT as i64),
            "the residual-window deposit must be indexed"
        );
    }

    /// A crash mid-backfill persists the contiguous frontier, not the tip, so resume re-backfills with no tail skipped.
    #[tokio::test]
    async fn interrupt_mid_backfill_resumes_from_frontier() {
        const FROM: u64 = 100;
        const T0: u64 = 110;
        let (tx, processor_handle, checkpoint_handle, mock) =
            spawn_pipeline(deposit_instance(), Some((FROM, T0)));

        for slot in [101u64, 102] {
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }

        // Simulated crash: drop the channel before the gap is filled.
        drop(tx);
        processor_handle.await.unwrap();
        checkpoint_handle.await.unwrap();

        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed, 102, "frontier persisted, not T0");
        assert!(
            committed < T0,
            "the unfilled tail (103..=110) is not skipped"
        );
    }

    /// Like `spawn_pipeline` but exposes the processor's Result so a fatal write
    /// exhaustion can be observed instead of unwrapped.
    #[allow(clippy::type_complexity)]
    fn spawn_pipeline_result(
        escrow_instance_id: Pubkey,
    ) -> (
        mpsc::Sender<ProcessorMessage>,
        tokio::task::JoinHandle<Result<(), IndexerError>>,
        tokio::task::JoinHandle<()>,
        MockStorage,
    ) {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let (instruction_tx, instruction_rx) = mpsc::channel(64);
        let (checkpoint_tx, checkpoint_rx) = mpsc::channel(64);

        let writer = CheckpointWriter::new(storage.clone())
            .with_batch_interval(1)
            .with_max_batch_size(1);
        let checkpoint_handle = writer.start(checkpoint_rx);

        let processor = TransactionProcessor::new(storage, checkpoint_tx)
            .with_escrow_instance_id(escrow_instance_id)
            .with_write_retry(fast_retry());
        let processor_handle = tokio::spawn(processor.start(instruction_rx));

        (instruction_tx, processor_handle, checkpoint_handle, mock)
    }

    /// End-to-end self-heal: a transient write blip on slot N is ridden out by
    /// the retry, so the durable checkpoint advances through N with no restart.
    #[tokio::test]
    async fn live_transient_blip_self_heals_no_gap() {
        const N: u64 = 200;
        const N1: u64 = 201;
        const N2: u64 = 202;
        let (tx, processor_handle, checkpoint_handle, mock) =
            spawn_pipeline(deposit_instance(), None);
        // Fail N's transaction write once, then succeed on retry.
        mock.set_fail_times("insert_db_transactions_batch", 1);

        for (slot, sig) in [(N, "dep-n"), (N1, "dep-n1"), (N2, "dep-n2")] {
            tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
                slot,
                Some(sig.to_string()),
                None,
            )))
            .await
            .unwrap();
            tx.send(ProcessorMessage::SlotComplete {
                slot,
                program_type: ProgramType::Escrow,
                blockhash: None,
            })
            .await
            .unwrap();
        }

        drop(tx);
        processor_handle.await.unwrap();
        checkpoint_handle.await.unwrap();

        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert!(
            committed >= N2,
            "checkpoint advanced through all slots after the healed one, not stalled at N"
        );
        // N's deposit row is present despite the transient failure.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert!(inserted.iter().flatten().any(|t| t.slot == N as i64));
    }

    /// End-to-end exhaustion: a permanent write failure on slot N freezes the
    /// durable checkpoint at the last good slot below N, the processor exits
    /// Err, and N+1 is never persisted - so a restart replays from below N.
    #[tokio::test]
    async fn live_exhaustion_freezes_checkpoint_below_failed_slot() {
        const M: u64 = 300;
        const N: u64 = 301;
        const N1: u64 = 302;
        let (tx, processor_handle, checkpoint_handle, mock) =
            spawn_pipeline_result(deposit_instance());
        mock.set_should_fail("insert_db_transactions_batch", true);

        // M is an empty slot that checkpoints cleanly (last good slot).
        tx.send(ProcessorMessage::SlotComplete {
            slot: M,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        // N carries a deposit whose write fails permanently.
        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            N,
            Some("dep-n".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: N,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        // N+1 is queued but must never be processed.
        tx.send(ProcessorMessage::Instruction(make_deposit_instruction(
            N1,
            Some("dep-n1".to_string()),
            None,
        )))
        .await
        .unwrap();
        tx.send(ProcessorMessage::SlotComplete {
            slot: N1,
            program_type: ProgramType::Escrow,
            blockhash: None,
        })
        .await
        .unwrap();
        drop(tx);

        let result = processor_handle.await.unwrap();
        assert!(
            result.is_err(),
            "permanent write failure exits the processor"
        );
        checkpoint_handle.await.unwrap();

        let committed = mock
            .get_committed_checkpoint("escrow")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            committed, M,
            "checkpoint frozen at the last good slot below N"
        );
        assert!(committed < N);
        // Neither N nor N+1 was persisted.
        let inserted = mock.inserted_transactions.lock().unwrap();
        assert!(inserted.iter().flatten().all(|t| t.slot != N1 as i64));
    }
}

#[cfg(test)]
mod confidential_tests {
    use super::*;
    use crate::indexer::datasource::common::parser::{
        decode_confidential_event, ConfidentialAccounts, ConfidentialReleaseData, DepositAccounts,
        DepositData, DepositEvent, WithdrawFundsAccounts, WithdrawFundsData,
    };
    use crate::storage::common::storage::mock::MockStorage;
    use private_channel_confidential::{test_support as cts, Ciphertext, Keys};

    const MINT_A: [u8; 32] = [21; 32];
    const MINT_B: [u8; 32] = [22; 32];

    fn instance() -> Pubkey {
        Pubkey::new_from_array([200; 32])
    }

    fn processor_with(keys: Option<Keys>) -> (TransactionProcessor, MockStorage) {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        // The receiver is dropped on purpose: tests inspect storage, not checkpoints.
        let (checkpoint_tx, checkpoint_rx) = mpsc::channel(100);
        std::mem::forget(checkpoint_rx);
        let processor = TransactionProcessor::new(storage, checkpoint_tx)
            .with_escrow_instance_id(instance())
            .with_confidential_keys(keys.map(Arc::new))
            .with_write_retry(WriteRetryPolicy {
                max_attempts: 1,
                base_delay: Duration::ZERO,
                max_delay: Duration::ZERO,
            });
        (processor, mock)
    }

    struct At {
        slot: u64,
        signature: &'static str,
        transaction_index: u32,
        instruction_index: u32,
        inner_index: Option<u32>,
    }

    fn at(slot: u64, signature: &'static str) -> At {
        At {
            slot,
            signature,
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        }
    }

    fn confidential_ix(
        position: &At,
        discriminator: u8,
        mint: [u8; 32],
        raw: Vec<u8>,
        nonce: Option<u64>,
    ) -> InstructionWithMetadata {
        let event = decode_confidential_event(discriminator, &raw).expect("valid event");
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::Confidential {
                accounts: ConfidentialAccounts {
                    signer: Pubkey::new_from_array([1; 32]),
                    instance: instance(),
                    mint: Pubkey::new_from_array(mint),
                    instance_ata: Pubkey::new_from_array([2; 32]),
                },
                release: nonce.map(|transaction_nonce| ConfidentialReleaseData {
                    user: Pubkey::new_from_array([3; 32]),
                    transaction_nonce,
                    withdrawer: Pubkey::new_from_array([3; 32]),
                }),
                event,
            })),
            slot: position.slot,
            program_type: ProgramType::Escrow,
            signature: Some(position.signature.to_string()),
            transaction_index: position.transaction_index,
            instruction_index: position.instruction_index,
            inner_index: position.inner_index,
        }
    }

    fn configure(position: &At, mint: [u8; 32], pubkey: [u8; 32]) -> InstructionWithMetadata {
        confidential_ix(
            position,
            12,
            mint,
            cts::configure_event([0; 32], mint, pubkey),
            None,
        )
    }

    /// A deposit of `amount` net of `fee`, encrypted under `encrypted_for`, onto an empty pending.
    fn deposit(
        position: &At,
        mint: [u8; 32],
        encrypted_for: &Keys,
        amount: u64,
        fee: u64,
    ) -> InstructionWithMetadata {
        let zero: Ciphertext = [0; 64];
        let (lo, hi) = cts::net_of_fee(amount, fee);
        let (lo_after, hi_after) = cts::credit(encrypted_for, &zero, &zero, lo, hi);
        let raw = cts::deposit_event(
            [0; 32], [4; 32], [5; 32], mint, &zero, &zero, &lo_after, &hi_after,
        );
        confidential_ix(position, 13, mint, raw, None)
    }

    fn release(
        position: &At,
        mint: [u8; 32],
        encrypted_for: &Keys,
        amount: u64,
        nonce: u64,
    ) -> InstructionWithMetadata {
        let (lo, hi) = private_channel_confidential::split(amount);
        let raw = cts::release_event(
            [0; 32],
            [6; 32],
            [3; 32],
            mint,
            &cts::encrypt(encrypted_for, lo),
            &cts::encrypt(encrypted_for, hi),
        );
        confidential_ix(position, 14, mint, raw, Some(nonce))
    }

    fn apply(position: &At, mint: [u8; 32], credits: u64) -> InstructionWithMetadata {
        let zero: Ciphertext = [0; 64];
        confidential_ix(
            position,
            15,
            mint,
            cts::apply_event([0; 32], [6; 32], mint, &zero, &zero, credits),
            None,
        )
    }

    fn public_deposit(slot: u64, signature: &str) -> InstructionWithMetadata {
        InstructionWithMetadata {
            instruction: ProgramInstruction::Escrow(Box::new(EscrowInstruction::Deposit {
                accounts: DepositAccounts {
                    payer: Pubkey::new_unique(),
                    user: Pubkey::new_unique(),
                    instance: instance(),
                    mint: Pubkey::new_from_array(MINT_A),
                    allowed_mint: Pubkey::new_unique(),
                    user_ata: Pubkey::new_unique(),
                    instance_ata: Pubkey::new_unique(),
                    system_program: Pubkey::new_unique(),
                    token_program: Pubkey::new_unique(),
                    associated_token_program: Pubkey::new_unique(),
                    event_authority: Pubkey::new_unique(),
                    private_channel_escrow_program: Pubkey::new_unique(),
                },
                data: DepositData {
                    amount: 10,
                    recipient: None,
                },
                event: DepositEvent { amount: 10 },
            })),
            slot,
            program_type: ProgramType::Escrow,
            signature: Some(signature.to_string()),
            transaction_index: 0,
            instruction_index: 9,
            inner_index: None,
        }
    }

    async fn run_slot(
        processor: &mut TransactionProcessor,
        slot: u64,
        instructions: Vec<InstructionWithMetadata>,
    ) -> Result<(), IndexerError> {
        for ix in instructions {
            processor.buffer(ix);
        }
        processor
            .finalize_and_checkpoint(slot, ProgramType::Escrow, None)
            .await
    }

    fn inserted(mock: &MockStorage) -> Vec<DbTransaction> {
        mock.inserted_transactions
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .cloned()
            .collect()
    }

    fn mint(bytes: [u8; 32]) -> String {
        Pubkey::new_from_array(bytes).to_string()
    }

    fn gauge(mint_bytes: [u8; 32]) -> f64 {
        metrics::CONFIDENTIAL_MINT_POISONED
            .with_label_values(&[&mint(mint_bytes)])
            .get()
    }

    #[tokio::test]
    async fn confidential_deposit_writes_a_confidential_row_net_of_fee() {
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        run_slot(
            &mut processor,
            10,
            vec![
                configure(&at(10, "cfg"), MINT_A, keys.pubkey()),
                deposit(&at(10, "dep"), MINT_A, &keys, 70_000, 5_000),
            ],
        )
        .await
        .unwrap();

        let rows = inserted(&mock);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].confidential);
        assert!(!rows[0].confidential_undecrypted);
        assert_eq!(rows[0].confidential_raw, None);
        assert_eq!(rows[0].amount, TokenAmount(65_000));
        assert_eq!(rows[0].transaction_type, TransactionType::Deposit);
        assert_eq!(rows[0].mint, mint(MINT_A));
        assert_eq!(
            rows[0].initiator,
            Pubkey::new_from_array([4; 32]).to_string()
        );
        assert_eq!(
            rows[0].recipient,
            Pubkey::new_from_array([5; 32]).to_string()
        );
        assert!(mock
            .get_confidential_poisoned_mints()
            .await
            .unwrap()
            .is_empty());
    }

    /// Decryption runs off the async executor: on a single-threaded runtime another task
    /// keeps running while a slot of confidential deposits is decrypted, and rows keep
    /// instruction order.
    #[tokio::test(flavor = "current_thread")]
    async fn a_slot_of_confidential_deposits_decrypts_off_the_executor_in_order() {
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        let amounts = [1u64, 65_535, 65_536, 70_000, 4_294_967_295];
        let signatures = ["d0", "d1", "d2", "d3", "d4"];
        let mut slot: Vec<_> = amounts
            .iter()
            .zip(signatures)
            .map(|(amount, signature)| deposit(&at(10, signature), MINT_A, &keys, *amount, 0))
            .collect();
        slot.insert(2, public_deposit(10, "public"));

        let ticks = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let ticker = {
            let ticks = ticks.clone();
            tokio::spawn(async move {
                loop {
                    ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
        };
        tokio::task::yield_now().await;
        let before = ticks.load(std::sync::atomic::Ordering::Relaxed);
        run_slot(&mut processor, 10, slot).await.unwrap();
        let during = ticks.load(std::sync::atomic::Ordering::Relaxed) - before;
        ticker.abort();
        assert!(during > 5, "the executor was blocked ({during} ticks)");

        let rows = inserted(&mock);
        let order: Vec<_> = rows.iter().map(|row| row.signature.as_str()).collect();
        assert_eq!(order, ["d0", "d1", "public", "d2", "d3", "d4"]);
        let confidential: Vec<_> = rows
            .iter()
            .filter(|row| row.confidential)
            .map(|row| row.amount.value())
            .collect();
        assert_eq!(confidential, amounts);
    }

    #[tokio::test]
    async fn zero_confidential_deposit_is_dropped() {
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        run_slot(
            &mut processor,
            10,
            vec![deposit(&at(10, "zero"), MINT_A, &keys, 0, 0)],
        )
        .await
        .unwrap();
        assert!(inserted(&mock).is_empty());
    }

    #[tokio::test]
    async fn confidential_withdrawal_row_is_flagged() {
        let (mut processor, mock) = processor_with(None);
        let ix = InstructionWithMetadata {
            instruction: ProgramInstruction::Withdraw(Box::new(
                WithdrawInstruction::WithdrawFunds {
                    accounts: WithdrawFundsAccounts {
                        user: Pubkey::new_unique(),
                        mint: Pubkey::new_unique(),
                        token_account: Pubkey::new_unique(),
                        token_program: Pubkey::new_unique(),
                        associated_token_program: Pubkey::new_unique(),
                    },
                    data: WithdrawFundsData {
                        amount: 5,
                        destination: Pubkey::new_unique(),
                        confidential: true,
                    },
                },
            )),
            slot: 3,
            program_type: ProgramType::Withdraw,
            signature: Some("w".to_string()),
            transaction_index: 0,
            instruction_index: 0,
            inner_index: None,
        };
        processor.buffer(ix);
        processor
            .finalize_and_checkpoint(3, ProgramType::Withdraw, None)
            .await
            .unwrap();
        assert!(inserted(&mock)[0].confidential);
    }

    #[tokio::test]
    async fn undecryptable_deposit_is_stored_flagged_and_poisons_only_its_mint() {
        let keys = cts::keys();
        let foreign = cts::other_keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        let bad = deposit(&at(10, "bad"), MINT_A, &foreign, 1_000, 0);
        let ProgramInstruction::Escrow(escrow) = &bad.instruction else {
            unreachable!()
        };
        let EscrowInstruction::Confidential { event, .. } = escrow.as_ref() else {
            unreachable!()
        };
        let raw = event.raw.clone();
        run_slot(
            &mut processor,
            10,
            vec![
                bad,
                deposit(&at(10, "good"), MINT_B, &keys, 2_000, 0),
                public_deposit(10, "public"),
                release(&at(10, "rel"), MINT_A, &foreign, 300, 11),
            ],
        )
        .await
        .unwrap();

        let rows = inserted(&mock);
        assert_eq!(rows.len(), 3, "{rows:?}");
        let flagged = rows.iter().find(|r| r.signature == "bad").unwrap();
        assert!(flagged.confidential && flagged.confidential_undecrypted);
        assert_eq!(flagged.amount, TokenAmount(0));
        assert_eq!(flagged.confidential_raw.as_deref(), Some(raw.as_slice()));
        let good = rows.iter().find(|r| r.signature == "good").unwrap();
        assert_eq!(
            (good.confidential_undecrypted, good.amount.0),
            (false, 2_000)
        );
        let public = rows.iter().find(|r| r.signature == "public").unwrap();
        assert_eq!((public.confidential, public.amount.0), (false, 10));

        assert_eq!(
            mock.get_confidential_poisoned_mints().await.unwrap(),
            vec![mint(MINT_A)]
        );
        assert_eq!(gauge(MINT_A), 1.0);

        // Written for the poisoned mint too, so remint sees the nonce was paid.
        let observed = mock.get_observed_release(11).await.unwrap().unwrap();
        assert_eq!(observed.signature, "rel");
        assert_eq!(observed.amount, None);
    }

    #[tokio::test]
    async fn deposit_without_a_key_is_stored_flagged() {
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(None);
        run_slot(
            &mut processor,
            10,
            vec![deposit(&at(10, "dep"), MINT_A, &keys, 900, 0)],
        )
        .await
        .unwrap();
        assert!(inserted(&mock)[0].confidential_undecrypted);
        assert_eq!(
            mock.get_confidential_poisoned_mints().await.unwrap(),
            vec![mint(MINT_A)]
        );
    }

    #[tokio::test]
    async fn release_records_its_decrypted_amount() {
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        run_slot(
            &mut processor,
            10,
            vec![release(&at(10, "rel"), MINT_A, &keys, 70_000, 12)],
        )
        .await
        .unwrap();
        let observed = mock.get_observed_release(12).await.unwrap().unwrap();
        assert_eq!(observed.amount, Some(TokenAmount(70_000)));
        assert!(inserted(&mock).is_empty());
    }

    #[tokio::test]
    async fn configure_with_a_foreign_key_poisons_the_mint() {
        // Mints no other test touches, since the gauge is process wide.
        const FOREIGN: [u8; 32] = [24; 32];
        const OURS: [u8; 32] = [25; 32];
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        run_slot(
            &mut processor,
            10,
            vec![
                configure(&at(10, "foreign"), FOREIGN, cts::other_keys().pubkey()),
                configure(&at(10, "ours"), OURS, cts::keys().pubkey()),
                apply(&at(10, "apply"), OURS, 1),
            ],
        )
        .await
        .unwrap();
        assert_eq!(gauge(FOREIGN), 1.0);
        assert_eq!(gauge(OURS), 0.0);
        assert!(inserted(&mock).is_empty());
    }

    /// A configure under our key logs one INFO line naming the mint and the ElGamal pubkey,
    /// worded exactly as the setup ceremony tells the operator to look for it.
    #[test]
    fn configure_under_our_key_logs_the_mint_and_pubkey() {
        use base64::Engine;
        #[derive(Clone, Default)]
        struct Captured(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        const OURS: [u8; 32] = [26; 32];
        const FOREIGN: [u8; 32] = [27; 32];
        let keys = cts::keys();
        tracing::subscriber::with_default(subscriber, || {
            for (name, mint, pubkey) in [
                ("ours", OURS, keys.pubkey()),
                ("foreign", FOREIGN, cts::other_keys().pubkey()),
            ] {
                let ix = configure(&at(10, name), mint, pubkey);
                convert_confidential(&ix, Some(&instance()), Some(&keys), &mut BTreeSet::new());
            }
        });
        let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        let expected = format!(
            "{} mint={} elgamal_pubkey={}",
            crate::indexer::confidential::CONFIGURED_UNDER_INSTANCE_KEY,
            Pubkey::new_from_array(OURS),
            base64::engine::general_purpose::STANDARD.encode(keys.pubkey()),
        );
        let lines: Vec<_> = logs.lines().filter(|l| l.contains(&expected)).collect();
        assert_eq!(lines.len(), 1, "{logs}");
        assert!(lines[0].contains("INFO"), "{logs}");
        // configure_confidential and the runbook quote this text.
        assert_eq!(
            crate::indexer::confidential::CONFIGURED_UNDER_INSTANCE_KEY,
            "escrow account configured under the instance key"
        );
        let foreign = Pubkey::new_from_array(FOREIGN).to_string();
        assert!(!logs.lines().any(|l| l.contains(&foreign)
            && l.contains(crate::indexer::confidential::CONFIGURED_UNDER_INSTANCE_KEY)));
    }

    fn decrypt_failures() -> f64 {
        metrics::CONFIDENTIAL_DECRYPT_FAILURES
            .with_label_values(&["deposit"])
            .get()
    }

    fn raw_of(ix: &InstructionWithMetadata) -> Vec<u8> {
        match &ix.instruction {
            ProgramInstruction::Escrow(escrow) => match escrow.as_ref() {
                EscrowInstruction::Confidential { event, .. } => event.raw.clone(),
                _ => unreachable!(),
            },
            _ => unreachable!(),
        }
    }

    /// The parked row an undecryptable deposit gets: amount 0, flagged, raw event kept.
    fn assert_parked(row: &DbTransaction, raw: &[u8]) {
        assert!(row.confidential_undecrypted, "{row:?}");
        assert_eq!(row.amount.0, 0);
        assert_eq!(row.confidential_raw.as_deref(), Some(raw));
    }

    /// A zero-opening deposit decrypts under any key, so on a mint configured under another
    /// key a deposit is parked whatever its ciphertext says. A mint under our key is unchanged.
    #[tokio::test]
    async fn a_deposit_that_decrypts_on_a_foreign_key_mint_is_stored_undecrypted() {
        const FOREIGN: [u8; 32] = [41; 32];
        const OURS: [u8; 32] = [42; 32];
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        run_slot(
            &mut processor,
            10,
            vec![
                configure(&at(10, "cfg-f"), FOREIGN, cts::other_keys().pubkey()),
                configure(&at(10, "cfg-o"), OURS, keys.pubkey()),
            ],
        )
        .await
        .unwrap();
        let failures = decrypt_failures();
        let parked = deposit(&at(11, "dep-f"), FOREIGN, &keys, 70_000, 5_000);
        let raw = raw_of(&parked);
        run_slot(
            &mut processor,
            11,
            vec![
                parked,
                deposit(&at(11, "dep-o"), OURS, &keys, 70_000, 5_000),
            ],
        )
        .await
        .unwrap();

        let rows = inserted(&mock);
        let row = |sig: &str| rows.iter().find(|r| r.signature == sig).unwrap().clone();
        assert_parked(&row("dep-f"), &raw);
        let ours = row("dep-o");
        assert!(!ours.confidential_undecrypted);
        assert_eq!(ours.amount.0, 65_000);
        assert_eq!(gauge(OURS), 0.0);
        assert!(decrypt_failures() >= failures + 1.0);
    }

    #[tokio::test]
    async fn a_foreign_configure_and_its_deposit_in_one_slot_are_ordered() {
        const FOREIGN: [u8; 32] = [43; 32];
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        let parked = deposit(&at(10, "dep"), FOREIGN, &keys, 70_000, 5_000);
        let raw = raw_of(&parked);
        run_slot(
            &mut processor,
            10,
            vec![
                configure(&at(10, "cfg"), FOREIGN, cts::other_keys().pubkey()),
                parked,
            ],
        )
        .await
        .unwrap();
        assert_parked(&inserted(&mock)[0], &raw);
    }

    /// The decoders emit a transaction's top-level instructions before its CPIs, so a configure
    /// run by CPI in instruction 0 arrives after a top-level deposit in instruction 1.
    #[tokio::test]
    async fn a_foreign_configure_by_cpi_parks_a_later_top_level_deposit() {
        const FOREIGN: [u8; 32] = [47; 32];
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        let parked = deposit(
            &At {
                instruction_index: 1,
                ..at(10, "tx")
            },
            FOREIGN,
            &keys,
            70_000,
            5_000,
        );
        let raw = raw_of(&parked);
        let by_cpi = configure(
            &At {
                inner_index: Some(0),
                ..at(10, "tx")
            },
            FOREIGN,
            cts::other_keys().pubkey(),
        );
        run_slot(&mut processor, 10, vec![parked, by_cpi])
            .await
            .unwrap();
        assert_parked(&inserted(&mock)[0], &raw);
    }

    /// The restart case: the boot check seeds the set from the chain, and no configure is seen.
    #[tokio::test]
    async fn foreign_mints_from_the_boot_check_park_deposits_without_a_configure_event() {
        const FOREIGN: [u8; 32] = [44; 32];
        let keys = cts::keys();
        let (processor, mock) = processor_with(Some(cts::keys()));
        let mut processor = processor.with_foreign_mints(BTreeSet::from([mint(FOREIGN)]));
        let parked = deposit(&at(10, "dep"), FOREIGN, &keys, 70_000, 5_000);
        let raw = raw_of(&parked);
        run_slot(&mut processor, 10, vec![parked]).await.unwrap();
        assert_parked(&inserted(&mock)[0], &raw);
    }

    /// A foreign configure is recorded, so a restart before any other row for the mint still
    /// seeds it; the boot check reads only mints the database knows.
    #[tokio::test]
    async fn a_foreign_configure_is_recorded_for_the_next_boot() {
        const FOREIGN: [u8; 32] = [46; 32];
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        let slot = vec![
            configure(&at(10, "cfg-f"), FOREIGN, cts::other_keys().pubkey()),
            configure(&at(10, "cfg"), MINT_A, cts::keys().pubkey()),
        ];
        run_slot(&mut processor, 10, slot).await.unwrap();
        assert_eq!(
            mock.confidential_foreign_mints.lock().unwrap().clone(),
            BTreeSet::from([mint(FOREIGN)])
        );
    }

    /// Two keyed processors fed the same confidential slot write the same rows. The live versus
    /// resync comparison is e2e test 39, `e2e_escrow_resync_rebuilds_confidential_rows_identically`.
    #[tokio::test]
    async fn two_keyed_processors_write_identical_confidential_rows() {
        const FOREIGN: [u8; 32] = [45; 32];
        let keys = cts::keys();
        // Built once: ciphertexts are randomized, and a rebuild reads the same bytes.
        let slot = vec![
            configure(&at(10, "cfg"), MINT_A, keys.pubkey()),
            deposit(&at(10, "dep"), MINT_A, &keys, 70_000, 5_000),
            deposit(&at(10, "bad"), MINT_A, &cts::other_keys(), 9, 0),
            release(&at(10, "rel"), MINT_A, &keys, 300, 21),
            configure(&at(10, "cfg-f"), FOREIGN, cts::other_keys().pubkey()),
            deposit(&at(10, "dep-f"), FOREIGN, &keys, 70_000, 5_000),
        ];
        let (mut live, live_mock) = processor_with(Some(cts::keys()));
        run_slot(&mut live, 10, slot.clone()).await.unwrap();
        let (mut rebuild, rebuild_mock) = processor_with(Some(cts::keys()));
        run_slot(&mut rebuild, 10, slot).await.unwrap();

        // Everything but the per-insert trace id and timestamps.
        let key = |mock: &MockStorage| {
            inserted(mock)
                .into_iter()
                .map(|r| {
                    (
                        r.signature,
                        r.instruction_index,
                        r.inner_index,
                        r.amount,
                        r.confidential,
                        r.confidential_undecrypted,
                        r.confidential_raw,
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(key(&live_mock).len(), 3);
        assert_eq!(key(&live_mock), key(&rebuild_mock));
        let foreign = BTreeSet::from([mint(FOREIGN)]);
        assert_eq!(live.foreign_mints, foreign);
        assert_eq!(rebuild.foreign_mints, foreign);
        assert!(inserted(&live_mock)
            .iter()
            .any(|r| r.signature == "dep-f" && r.confidential_undecrypted));
        let release = |mock: &MockStorage| mock.observed_releases.lock().unwrap().clone();
        assert_eq!(release(&live_mock).len(), 1);
        assert_eq!(
            format!("{:?}", release(&live_mock)),
            format!("{:?}", release(&rebuild_mock))
        );
    }

    #[tokio::test]
    async fn confidential_events_on_another_instance_are_dropped() {
        let keys = cts::keys();
        let (mut processor, mock) = processor_with(Some(cts::keys()));
        let mut ix = deposit(&at(10, "dep"), MINT_A, &keys, 5, 0);
        if let ProgramInstruction::Escrow(escrow) = &mut ix.instruction {
            if let EscrowInstruction::Confidential { accounts, .. } = escrow.as_mut() {
                accounts.instance = Pubkey::new_unique();
            }
        }
        run_slot(&mut processor, 10, vec![ix]).await.unwrap();
        assert!(inserted(&mock).is_empty());
    }
}
