use crate::channel_utils::send_guaranteed;
use crate::error::{AccountError, OperatorError, ProgramError};
use crate::metrics;
use crate::operator::confidential_custody::{judge_confidential_custody, ConfidentialCustody};
use crate::operator::constants::confidential_constants::DRAIN_CHECK_WAIT_CEILING;
use crate::operator::escrow_sweep::ConfidentialBalances;
use crate::operator::instruction_util::ConfidentialReleaseRequest;
use crate::operator::instruction_util::{
    mint_idempotency_memo, MintToBuilder, SourceEventId, TransactionBuilder, WithdrawConfigSetup,
    WithdrawalRemintInfo,
};
use crate::operator::reconciliation::ledger_liability;
use crate::operator::recovery::{
    check_deposit, expired_journal_height, DepositOutcome, MAX_RECOVERY_REQUEUE_ATTEMPTS,
    PREBROADCAST_CAP_REACHED,
};
use crate::operator::sender::confidential::next_wait;
use crate::operator::sender::types::InstructionWithSigners;
use crate::operator::sender::{
    ConsumedClaims, ConsumedLookup, FinalityRpc, TransactionStatusUpdate,
};
use crate::operator::utils::mint_util::{
    destination_readiness, ConfidentialAccountRead, ConfidentialAccountView, DestinationReadiness,
    HookExtras, MintCache,
};
use crate::operator::utils::storage_util::{
    fenced_terminal_write, with_storage_backoff, FencedWrite,
};
use crate::operator::utils::transaction_util::{compile_v1, V1BuildError};
use crate::operator::{
    find_allowed_mint_pda, find_allowed_wallet_pda, find_event_authority_pda, find_operator_pda,
    find_withdrawal_bitmap_pda, MintToBuilderWithTxnId, ReleaseFundsBuilderWithNonce, SignerUtil,
    DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT,
};
use crate::storage::common::models::{DbTransaction, TransactionStatus};
use crate::storage::common::storage::RequeueOutcome;
use crate::storage::Storage;
use crate::ProgramType;
use chrono::Utc;
use private_channel_escrow_program_client::instructions::{
    ConfidentialReleaseFundsBuilder, ReleaseFundsBuilder,
};
use private_channel_escrow_program_client::programs::PRIVATE_CHANNEL_ESCROW_PROGRAM_ID;
use private_channel_escrow_program_client::AllowedMint;
use private_channel_metrics::MetricLabel;
use solana_sdk::hash::Hash;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use spl_associated_token_account::get_associated_token_address_with_program_id;
use spl_token_2022::extension::ExtensionType;
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, error, info, info_span, warn, Instrument};

pub struct ProcessorState {
    pub admin_pubkey: Pubkey,
    pub release_funds_state: Option<ReleaseFundsState>,
    pub mint_cache: MintCache,
    /// Channel mints the DB may have forgotten, checked before every mint and release.
    pub(crate) consumed: Option<ConsumedClaims>,
    /// Instance keys for confidential withdrawals; `None` parks them.
    pub confidential_keys: Option<Arc<private_channel_confidential::Keys>>,
}

pub struct ReleaseFundsState {
    pub instance_pda: Pubkey,
    pub withdrawal_bitmap_pda: Pubkey,
    pub operator_pubkey: Pubkey,
    pub operator_pda: Pubkey,
    pub event_authority_pda: Pubkey,
}

impl ProcessorState {
    pub fn new_with_release_funds_state(
        instance_pda: Pubkey,
        storage: Arc<Storage>,
        rpc_client: Arc<crate::operator::RpcClientWithRetry>,
    ) -> Self {
        let operator_pubkey = SignerUtil::get_operator_pubkey();
        let operator_pda = find_operator_pda(&instance_pda, &operator_pubkey);

        let event_authority_pda = find_event_authority_pda();

        Self {
            admin_pubkey: SignerUtil::get_admin_pubkey(),
            release_funds_state: Some(ReleaseFundsState {
                instance_pda,
                withdrawal_bitmap_pda: find_withdrawal_bitmap_pda(&instance_pda),
                operator_pubkey,
                operator_pda,
                event_authority_pda,
            }),
            mint_cache: MintCache::with_rpc(storage, rpc_client),
            consumed: None,
            confidential_keys: None,
        }
    }

    pub fn new_with_storage(
        storage: Arc<Storage>,
        mint_rpc_client: Arc<crate::operator::RpcClientWithRetry>,
    ) -> Self {
        Self {
            admin_pubkey: SignerUtil::get_admin_pubkey(),
            release_funds_state: None,
            mint_cache: MintCache::with_rpc(storage, mint_rpc_client),
            consumed: None,
            confidential_keys: None,
        }
    }
}

/// Error classification for per-transaction handling.
///
/// `Quarantine` errors are deterministic — the row itself is bad and will keep
/// failing if retried.  The processor marks the row `ManualReview`, emits a
/// webhook (via the DbTransactionWriter path), and moves on so the pipeline
/// keeps flowing.
///
/// `Transient` errors are infrastructure issues that should heal on their
/// own — we bubble them up so the task exits and the supervisor restarts us.
/// This is deliberately conservative: on restart the row is re-locked and
/// re-attempted from `Pending` by the fetcher.
///
/// `Fatal` errors mean the processor itself is misconfigured (missing
/// builder, dead downstream channel) — letting the task exit fast surfaces
/// the problem at the supervisor instead of silently dropping work.
enum ErrorDisposition {
    Quarantine(&'static str),
    Transient,
    Fatal,
}

/// Classify an `OperatorError` surfaced inside the per-transaction body.
/// The reason string is used as a metric label
fn classify_processor_error(err: &OperatorError) -> ErrorDisposition {
    match err {
        OperatorError::InvalidPubkey { .. } => ErrorDisposition::Quarantine("invalid_pubkey"),
        OperatorError::MintNotAllowed { .. } => ErrorDisposition::Quarantine("mint_not_allowed"),
        OperatorError::Program(ProgramError::InvalidBuilder { .. }) => {
            ErrorDisposition::Quarantine("invalid_builder")
        }
        // A bitmap the node would not serve says nothing about the row.
        OperatorError::Program(ProgramError::BitmapUnavailable { .. }) => {
            ErrorDisposition::Transient
        }
        // Other Program(_) variants are from the sender-side proof/root checks and
        // cannot originate in the processor today — label them generically if they
        // ever surface here.
        OperatorError::Program(_) => ErrorDisposition::Quarantine("program_error"),
        // MissingBuilder means the processor was constructed without the state it
        // needs — configuration bug, not a row problem.  Exit to surface it.
        // Sender-lock, config and supervisor errors never reach the processor,
        // but they're Fatal in spirit, so classify them alongside.
        OperatorError::MissingBuilder
        | OperatorError::SenderAlreadyRunning { .. }
        | OperatorError::SenderLockLostAtBoot { .. }
        | OperatorError::CriticalTaskExited { .. }
        | OperatorError::SenderLockLost { .. }
        | OperatorError::ChannelFence { .. }
        | OperatorError::InvalidConfig(_) => ErrorDisposition::Fatal,
        // A dead downstream channel means the sender or storage writer died; the
        // supervisor handles this by aborting the whole operator.
        OperatorError::ChannelSend(_)
        | OperatorError::ChannelClosed { .. }
        | OperatorError::ShutdownChannelSend => ErrorDisposition::Fatal,
        // DB + RPC + webhook errors are treated as infrastructure — retry on restart.
        OperatorError::Storage(_)
        | OperatorError::RpcError(_)
        | OperatorError::ChannelFenceUnchecked { .. }
        | OperatorError::ConsumedSet { .. }
        | OperatorError::WebhookError(_)
        | OperatorError::Account(_)
        | OperatorError::Transaction(_) => ErrorDisposition::Transient,
    }
}

/// A row-specific reason to park one withdrawal without stopping the pipeline.
/// `label` is the metric dimension and `message` lands on the row and its alert.
/// Poison rows take the error classifier instead, which sweeps every active row.
struct BailReason {
    label: &'static str,
    message: String,
    /// The row cannot be judged yet: it waits in `Pending` with the backoff instead.
    wait: bool,
    /// For a waiting row with a journal, the confirmed height every signature expired below.
    expired_below: Option<u64>,
}

impl BailReason {
    fn new(label: &'static str, message: String) -> Self {
        Self {
            label,
            message,
            wait: false,
            expired_below: None,
        }
    }
}

/// Move one row to `ManualReview` and alert on it. Returns whether the park
/// counts: false when the row has moved past this incarnation, which sends
/// nothing, or the write could not be verified, which still alerts.
///
/// The write is a CAS on the fetch-time `updated_at`, so a park for an
/// incarnation recovery already requeued cannot terminalize the next one. The
/// update sent afterwards only fires the alert and never writes the row.
async fn quarantine_single(
    storage: &Storage,
    storage_tx: &mpsc::Sender<TransactionStatusUpdate>,
    pt_label: &str,
    transaction: &DbTransaction,
    error_message: String,
) -> bool {
    quarantine_labelled(
        storage,
        storage_tx,
        pt_label,
        transaction,
        error_message,
        None,
    )
    .await
}

/// `quarantine_single`, keeping `park_label` on a confidential row.
async fn quarantine_labelled(
    storage: &Storage,
    storage_tx: &mpsc::Sender<TransactionStatusUpdate>,
    pt_label: &str,
    transaction: &DbTransaction,
    error_message: String,
    park_label: Option<&str>,
) -> bool {
    let outcome = fenced_terminal_write(
        storage,
        pt_label,
        "quarantine",
        transaction.id,
        TransactionStatus::ManualReview,
        &error_message,
        || {
            storage.try_quarantine_processing(
                transaction.id,
                transaction.updated_at,
                None,
                None,
                park_label,
            )
        },
    )
    .await;
    if outcome == FencedWrite::Stale {
        return false;
    }

    let update = TransactionStatusUpdate {
        transaction_id: transaction.id,
        trace_id: Some(transaction.trace_id.clone()),
        status: TransactionStatus::ManualReview,
        counterpart_signature: None,
        processed_at: Some(Utc::now()),
        error_message: Some(outcome.alert_message(&error_message)),
        remint_signature: None,
        remint_attempted: false,
        alert_only: true,
    };
    // send_guaranteed: this send is the park's only alert.
    if let Err(e) = send_guaranteed(storage_tx, update, "quarantine status update").await {
        // The only way this can fail is a closed channel, which means the storage
        // writer is already gone and the supervisor is about to restart us anyway.
        error!(
            txn_id = transaction.id,
            trace_id = %transaction.trace_id,
            "Failed to send quarantine update (storage writer down): {}", e
        );
    }
    outcome == FencedWrite::Applied
}

/// Park one row in `ManualReview` and record why, leaving the pipeline running.
async fn park_row(
    storage: &Storage,
    storage_tx: &mpsc::Sender<TransactionStatusUpdate>,
    pt_label: &str,
    transaction: &DbTransaction,
    bail: BailReason,
) {
    if bail.wait {
        requeue_to_wait(storage, transaction, bail.expired_below, &bail.message).await;
        return;
    }
    // The label leads the alert so it maps straight to its runbook entry.
    let message = format!("{}: {}", bail.label, bail.message);
    if quarantine_labelled(
        storage,
        storage_tx,
        pt_label,
        transaction,
        message,
        Some(bail.label),
    )
    .await
    {
        metrics::OPERATOR_TRANSACTION_QUARANTINED
            .with_label_values(&[pt_label, bail.label])
            .inc();
    }
}

/// Hand the row back to the fetcher after the persisted backoff. A row that is no longer
/// ours, one whose journal may still land, or a failed write, is left `Processing`.
async fn requeue_to_wait(
    storage: &Storage,
    transaction: &DbTransaction,
    expired_below: Option<u64>,
    reason: &str,
) {
    let (not_before, started) = next_wait(Utc::now(), transaction.wait_started_at);
    match storage
        .requeue_withdrawal_wait(
            transaction.id,
            transaction.updated_at,
            not_before,
            started,
            expired_below,
        )
        .await
    {
        Ok(true) => info!(txn_id = transaction.id, %not_before, "Withdrawal waits: {reason}"),
        Ok(false) => warn!(
            txn_id = transaction.id,
            "Withdrawal not requeued: no longer ours or its journal may still land; leaving it"
        ),
        Err(e) => warn!(
            txn_id = transaction.id,
            "Could not requeue the waiting withdrawal; recovery will: {e}"
        ),
    }
}

/// Close a claimed row the channel already paid, before anything is built for it. Returns
/// `true` when the row is settled here. Run after the reopened-row gates, so a journaled
/// in-flight mint is still classified by its own signatures first.
async fn settle_if_consumed(
    consumed: Option<&ConsumedClaims>,
    storage: &Storage,
    storage_tx: &mpsc::Sender<TransactionStatusUpdate>,
    pt_label: &str,
    transaction: &DbTransaction,
) -> Result<bool, OperatorError> {
    let Some(claims) = consumed else {
        return Ok(false);
    };
    let kind = match transaction.transaction_type {
        crate::storage::TransactionType::Deposit => "deposit",
        crate::storage::TransactionType::Withdrawal => "remint",
    };
    let lookup = claims
        .lookup(storage, transaction)
        .await
        .map_err(|reason| OperatorError::ConsumedSet { reason })?;
    let consumed = match lookup {
        ConsumedLookup::Miss => return Ok(false),
        ConsumedLookup::Mismatch(reason) => {
            metrics::CONSUMED_SET_HITS
                .with_label_values(&[pt_label, kind, "mismatch"])
                .inc();
            park_row(
                storage,
                storage_tx,
                pt_label,
                transaction,
                BailReason::new("consumed_mint_mismatch", reason),
            )
            .await;
            return Ok(true);
        }
        ConsumedLookup::Hit(consumed) => consumed,
    };

    let signature = consumed.signature.to_string();
    let (status, op_name) = match transaction.transaction_type {
        crate::storage::TransactionType::Deposit => {
            (TransactionStatus::Completed, "consumed-set complete")
        }
        crate::storage::TransactionType::Withdrawal => {
            (TransactionStatus::FailedReminted, "consumed-set remint")
        }
    };
    let written = fenced_terminal_write(
        storage,
        pt_label,
        op_name,
        transaction.id,
        status,
        "the channel already paid this row",
        || {
            let signature = signature.clone();
            async move {
                match transaction.transaction_type {
                    crate::storage::TransactionType::Deposit => {
                        storage
                            .try_complete_processing(
                                transaction.id,
                                transaction.updated_at,
                                Some(signature),
                                None,
                            )
                            .await
                    }
                    crate::storage::TransactionType::Withdrawal => {
                        storage
                            .try_mark_reminted(transaction.id, transaction.updated_at, signature)
                            .await
                    }
                }
            }
        },
    )
    .await;
    // Nothing is sent for the row in any case; an unverified write leaves it for recovery.
    let outcome = match written {
        FencedWrite::Applied => {
            warn!(
                signature,
                "Claimed row was already paid on the channel; settled from its mint history"
            );
            "settled"
        }
        FencedWrite::Stale => "raced",
        FencedWrite::Unverified => "write_failed",
    };
    metrics::CONSUMED_SET_HITS
        .with_label_values(&[pt_label, kind, outcome])
        .inc();
    Ok(true)
}

/// Halt the withdrawal pipeline after a poison-pill is detected.
///
/// The bitmap rotates on boundary nonces, so draining on while a row waits on
/// a human could rotate past that row's generation. The program then rejects
/// its nonce for good and the re-arm path dies. Halting keeps the bitmap still:
/// drain the fetcher channel, then flip remaining active rows at or above the
/// poison's nonce to `ManualReview`.
///
/// The floor spares lower rows: one may already be signed or broadcast, and
/// terminalizing it discards its later `Completed` write. Those stay
/// `Processing`/`Parked` for the recovery worker to pick up.
///
/// `poison` supplies both the excluded id (no duplicate webhook) and the
/// floor. Recovery is manual, see `withdrawal_manual_review.md`.
async fn halt_withdrawal_pipeline(
    storage: &Storage,
    storage_tx: &mpsc::Sender<TransactionStatusUpdate>,
    pt_label: &str,
    fetcher_rx: &mut mpsc::Receiver<DbTransaction>,
    poison: Option<&DbTransaction>,
) {
    // Drain anything already delivered by the fetcher.  These rows were
    // flipped to `Processing` by `get_and_lock_pending_transactions` but
    // have not yet been handed to the sender, so they would otherwise be
    // stranded in `Processing`.
    let mut drained = 0u64;
    while let Ok(buffered) = fetcher_rx.try_recv() {
        quarantine_single(
            storage,
            storage_tx,
            pt_label,
            &buffered,
            "withdrawal pipeline halted after poison-pill".to_string(),
        )
        .await;
        drained += 1;
    }

    // Sweep the rest of the pipeline: any row at or above the poison's nonce
    // still `Pending` (never fetched), `Processing` (fetched, and possibly
    // claimed and sent by the sender mid-sweep) or `Parked` is flipped to
    // `ManualReview`. A poison row with no nonce yields no floor, so the sweep
    // stays unbounded.
    let poison_id = poison.map(|txn| txn.id);
    let min_nonce = poison.and_then(|txn| txn.withdrawal_nonce);
    match storage
        .quarantine_active_withdrawals(poison_id, min_nonce)
        .await
    {
        Ok(affected) => {
            warn!(
                drained_from_channel = drained,
                db_rows_quarantined = affected,
                nonce_floor = min_nonce,
                "Halted withdrawal pipeline; active rows at or above the poison nonce moved to ManualReview"
            );
        }
        Err(e) => {
            // Even on DB failure we have already quarantined the poison row
            // plus anything buffered in the channel, so the offending leaf is
            // visible in the alert stream. Log and continue to shutdown —
            // the supervisor restart path will re-attempt on next boot via
            // the runbook.
            error!(
                drained_from_channel = drained,
                "quarantine_active_withdrawals failed: {}", e
            );
        }
    }
}

/// CAS one owned, unsent withdrawal `Processing -> Pending` so the fetcher can
/// re-claim it. Safe because a transient error before the sender handoff proves
/// nothing was broadcast and no signature was recorded. Mirrors the sender's
/// pre-broadcast requeue: only `Requeued` flips the row, and `AtCap`,
/// `NotProcessing` and a failed write all leave it Processing for recovery.
async fn requeue_single_prebroadcast(
    storage: &Storage,
    pt_label: &str,
    transaction: &DbTransaction,
) {
    match storage
        .try_requeue_prebroadcast(
            transaction.id,
            transaction.updated_at,
            MAX_RECOVERY_REQUEUE_ATTEMPTS,
        )
        .await
    {
        Ok(RequeueOutcome::Requeued { attempts }) => {
            metrics::OPERATOR_TRANSACTION_ERRORS
                .with_label_values(&[pt_label, "prebroadcast_requeued"])
                .inc();
            info!(
                txn_id = transaction.id,
                trace_id = %transaction.trace_id,
                attempts,
                "Requeued withdrawal to Pending after a pre-broadcast transient error"
            );
        }
        Ok(RequeueOutcome::AtCap { .. }) => {
            metrics::OPERATOR_TRANSACTION_ERRORS
                .with_label_values(&[pt_label, "prebroadcast_requeue_cap"])
                .inc();
            warn!(
                txn_id = transaction.id,
                trace_id = %transaction.trace_id,
                "Pre-broadcast requeue skipped: recovery cap reached, row left Processing"
            );
        }
        Ok(RequeueOutcome::NotProcessing) => warn!(
            txn_id = transaction.id,
            trace_id = %transaction.trace_id,
            "Pre-broadcast requeue skipped: row has moved past this incarnation"
        ),
        Err(e) => warn!(
            txn_id = transaction.id,
            trace_id = %transaction.trace_id,
            "Pre-broadcast requeue failed, row left Processing for recovery: {e}"
        ),
    }
}

/// Rescue the head withdrawal after a transient error, which happened before
/// anything was handed to the sender, instead of dropping it stranded in
/// `Processing` on `return Err`. No DB sweep: a blanket flip could hit an
/// in-flight sender row whose signature is not yet persisted, so only this owned
/// row and the channel-buffered ones are provably safe.
///
/// Capped on the durable counter the fetched row carries, so an error that only
/// looks transient cannot loop the operator in a restart storm; at the cap the
/// row is quarantined for a human instead.
async fn requeue_or_quarantine_head(
    storage: &Storage,
    storage_tx: &mpsc::Sender<TransactionStatusUpdate>,
    pt_label: &str,
    transaction: &DbTransaction,
    reason: String,
) {
    if transaction.recovery_requeue_attempts >= MAX_RECOVERY_REQUEUE_ATTEMPTS {
        metrics::OPERATOR_TRANSACTION_ERRORS
            .with_label_values(&[pt_label, "prebroadcast_requeue_cap"])
            .inc();
        warn!(
            txn_id = transaction.id,
            trace_id = %transaction.trace_id,
            attempts = transaction.recovery_requeue_attempts,
            "Withdrawal failed after max pre-broadcast requeues; quarantining"
        );
        let reason = format!("{PREBROADCAST_CAP_REACHED}, never handed to the sender: {reason}");
        quarantine_single(storage, storage_tx, pt_label, transaction, reason).await;
    } else {
        requeue_single_prebroadcast(storage, pt_label, transaction).await;
    }
}

/// Requeue every row still buffered in `fetcher_rx`. The fetcher flipped them to
/// `Processing` but never handed them on, so nothing about them was broadcast
/// and requeueing is always safe. Mirrors the drain in `halt_withdrawal_pipeline`
/// but hands the rows back rather than quarantining them.
async fn drain_and_requeue_buffered(
    storage: &Storage,
    fetcher_rx: &mut mpsc::Receiver<DbTransaction>,
    pt_label: &str,
) {
    while let Ok(buffered) = fetcher_rx.try_recv() {
        requeue_single_prebroadcast(storage, pt_label, &buffered).await;
    }
}

/// Processes and validates transactions before sending to blockchain
///
/// Receives transactions from fetcher, validates them, and forwards to sender.
/// Per-transaction errors are classified and handled locally so a single bad
/// row does not propagate out of the task.
#[allow(clippy::too_many_arguments)]
pub async fn run_processor(
    fetcher_rx: mpsc::Receiver<DbTransaction>,
    sender_tx: mpsc::Sender<TransactionBuilder>,
    storage_tx: mpsc::Sender<TransactionStatusUpdate>,
    program_type: ProgramType,
    instance_pda: Pubkey,
    storage: Arc<Storage>,
    rpc_client: Arc<crate::operator::RpcClientWithRetry>,
    fallback_rpc_client: Option<Arc<crate::operator::RpcClientWithRetry>>,
    source_rpc_client: Option<Arc<crate::operator::RpcClientWithRetry>>,
    consumed: Option<ConsumedClaims>,
) {
    info!("Starting processor");

    match program_type {
        ProgramType::Withdraw => {
            let mut processor_state = ProcessorState::new_with_release_funds_state(
                instance_pda,
                storage.clone(),
                rpc_client,
            );
            processor_state.consumed = consumed;
            // Malformed keys are refused at sender start; here they only mean "none".
            processor_state.confidential_keys = private_channel_confidential::Keys::from_env()
                .ok()
                .flatten()
                .map(Arc::new);

            if let Err(e) = process_release_funds(
                &mut processor_state,
                fetcher_rx,
                sender_tx,
                storage_tx,
                storage,
                program_type,
            )
            .await
            {
                tracing::error!("Process release funds error: {}", e);
            }
        }
        ProgramType::Escrow => {
            // Use source_rpc_client for mint cache if available, otherwise fall back to rpc_client
            let mint_rpc_client = source_rpc_client.unwrap_or_else(|| rpc_client.clone());
            let gate_storage = storage.clone();
            let mut processor_state = ProcessorState::new_with_storage(storage, mint_rpc_client);
            processor_state.consumed = consumed;

            if let Err(e) = process_deposit_funds(
                &mut processor_state,
                fetcher_rx,
                sender_tx,
                storage_tx,
                gate_storage,
                rpc_client,
                fallback_rpc_client,
                program_type,
            )
            .await
            {
                tracing::error!("Deposit funds error: {}", e);
            }
        }
    }
}

/// Build the release_funds TransactionBuilder for a single withdrawal.
///
/// Kept out of the loop so error handling in the caller is a single
/// Result<TransactionBuilder, OperatorError> to match on.
fn build_release_funds(
    processor_state: &ProcessorState,
    transaction: &DbTransaction,
    allowed_mint: &AllowedMint,
) -> Result<TransactionBuilder, OperatorError> {
    // `withdrawal_nonce IS NOT NULL` is enforced by the insert-trigger for
    // withdrawal rows; a NULL here means the row was inserted by something
    // other than the normal path and cannot be processed safely.
    let Some(nonce_i64) = transaction.withdrawal_nonce else {
        return Err(OperatorError::Program(ProgramError::InvalidBuilder {
            reason: format!(
                "withdrawal row {} has NULL withdrawal_nonce",
                transaction.id
            ),
        }));
    };
    let nonce = nonce_i64 as u64;

    let release_funds_state = processor_state
        .release_funds_state
        .as_ref()
        .ok_or(OperatorError::MissingBuilder)?;

    let mut builder = ReleaseFundsBuilder::new();

    let mint = Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
        pubkey: transaction.mint.clone(),
        reason: e.to_string(),
    })?;
    let recipient =
        Pubkey::from_str(&transaction.recipient).map_err(|e| OperatorError::InvalidPubkey {
            pubkey: transaction.recipient.clone(),
            reason: e.to_string(),
        })?;
    // The wallet whose channel burn this settles. The release names it so the
    // escrow whitelist can check who withdrew, and the remint below credits it.
    let initiator =
        Pubkey::from_str(&transaction.initiator).map_err(|e| OperatorError::InvalidPubkey {
            pubkey: transaction.initiator.clone(),
            reason: e.to_string(),
        })?;

    // A recreated mint can change token program, and AllowMint re-pins it here.
    let token_program = allowed_mint.token_program;

    let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);
    let instance_ata = get_associated_token_address_with_program_id(
        &release_funds_state.instance_pda,
        &mint,
        &token_program,
    );

    let recipient_ata =
        get_associated_token_address_with_program_id(&recipient, &mint, &token_program);

    builder
        .payer(processor_state.admin_pubkey)
        .operator(release_funds_state.operator_pubkey)
        .instance(release_funds_state.instance_pda)
        .withdrawal_bitmap(release_funds_state.withdrawal_bitmap_pda)
        .operator_pda(release_funds_state.operator_pda)
        .mint(mint)
        .allowed_mint(allowed_mint_pda)
        .user_ata(recipient_ata)
        .instance_ata(instance_ata)
        .token_program(token_program)
        .user(recipient)
        // The generated client's defaults for these two accounts are stale (they
        // point at the previous escrow program and its event-authority PDA), so
        // set them explicitly from the configured program id. Without this the
        // release fails `verify_current_program` with IncorrectProgramId.
        .event_authority(release_funds_state.event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        // Read only while the instance whitelists withdrawals, which then requires
        // both wallets to be allowed to withdraw. A refusal fails the release like
        // any other program error, and the remint path refunds it.
        .user_allowed_wallet_pda(find_allowed_wallet_pda(
            &release_funds_state.instance_pda,
            &recipient,
        ))
        .withdrawer_allowed_wallet_pda(find_allowed_wallet_pda(
            &release_funds_state.instance_pda,
            &initiator,
        ))
        .withdrawer(initiator)
        .transaction_nonce(nonce);

    let amount = transaction.amount.value();
    builder.amount(amount);

    // Remint info for recovery-on-permanent-failure.  PrivateChannel token program, not
    // mainnet — remint happens on PrivateChannel.
    let private_channel_token_program = processor_state
        .mint_cache
        .get_private_channel_token_program();
    // The burn debited the initiator, so the remint credits them, not `recipient`
    // (the Solana destination).
    let remint_user_ata = get_associated_token_address_with_program_id(
        &initiator,
        &mint,
        &private_channel_token_program,
    );
    let remint_info = WithdrawalRemintInfo {
        transaction_id: transaction.id,
        source_event_id: SourceEventId::from_row(transaction),
        trace_id: transaction.trace_id.clone(),
        mint,
        user: initiator,
        user_ata: remint_user_ata,
        token_program: private_channel_token_program,
        amount,
    };

    Ok(TransactionBuilder::ReleaseFunds(Box::new(
        ReleaseFundsBuilderWithNonce {
            builder,
            nonce,
            transaction_id: transaction.id,
            trace_id: transaction.trace_id.clone(),
            remint_info: Some(remint_info),
            // The post-lock token the sender proves ownership against.
            fetched_updated_at: transaction.updated_at,
        },
    )))
}

/// Build the request the sender turns into a confidential release. Same accounts and
/// remint info as a public release; the proofs are added at send time.
fn build_confidential_release(
    processor_state: &ProcessorState,
    transaction: &DbTransaction,
    allowed_mint: &AllowedMint,
    ready: ConfidentialReady,
) -> Result<TransactionBuilder, OperatorError> {
    let TransactionBuilder::ReleaseFunds(public) =
        build_release_funds(processor_state, transaction, allowed_mint)?
    else {
        return Err(OperatorError::MissingBuilder);
    };
    let release_funds_state = processor_state
        .release_funds_state
        .as_ref()
        .ok_or(OperatorError::MissingBuilder)?;
    // Parsed again only because the public builder's fields are private.
    let mint = Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
        pubkey: transaction.mint.clone(),
        reason: e.to_string(),
    })?;
    let recipient =
        Pubkey::from_str(&transaction.recipient).map_err(|e| OperatorError::InvalidPubkey {
            pubkey: transaction.recipient.clone(),
            reason: e.to_string(),
        })?;
    let initiator =
        Pubkey::from_str(&transaction.initiator).map_err(|e| OperatorError::InvalidPubkey {
            pubkey: transaction.initiator.clone(),
            reason: e.to_string(),
        })?;
    let token_program = allowed_mint.token_program;
    let instance = release_funds_state.instance_pda;
    let instance_ata =
        get_associated_token_address_with_program_id(&instance, &mint, &token_program);

    let mut builder = ConfidentialReleaseFundsBuilder::new();
    builder
        .payer(processor_state.admin_pubkey)
        .operator(release_funds_state.operator_pubkey)
        .instance(instance)
        .withdrawal_bitmap(release_funds_state.withdrawal_bitmap_pda)
        .operator_pda(release_funds_state.operator_pda)
        .mint(mint)
        .allowed_mint(find_allowed_mint_pda(&instance, &mint))
        .user_ata(get_associated_token_address_with_program_id(
            &recipient,
            &mint,
            &token_program,
        ))
        .instance_ata(instance_ata)
        .token_program(token_program)
        .event_authority(release_funds_state.event_authority_pda)
        .private_channel_escrow_program(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
        .user_allowed_wallet_pda(find_allowed_wallet_pda(&instance, &recipient))
        .withdrawer_allowed_wallet_pda(find_allowed_wallet_pda(&instance, &initiator))
        .user(recipient)
        .withdrawer(initiator)
        .transaction_nonce(public.nonce);

    Ok(TransactionBuilder::ConfidentialReleaseFunds(Box::new(
        ConfidentialReleaseRequest {
            builder,
            nonce: public.nonce,
            transaction_id: public.transaction_id,
            trace_id: public.trace_id,
            remint_info: public.remint_info,
            fetched_updated_at: public.fetched_updated_at,
            mint,
            instance_ata,
            amount: transaction.amount.value(),
            destination: ready.destination,
            preflight_slot: ready.preflight_slot,
            hook_extras: Vec::new(),
            wait_started_at: transaction.wait_started_at,
        },
    )))
}

/// Read the withdrawal's `AllowedMint`, rejecting one the escrow would not accept a
/// release for. The predicate is the same account `release_funds` requires, so a row
/// that fails here could never have landed and a row that passes is not blocked.
///
/// Read on every withdrawal rather than cached. The account carries mutable admin
/// state (the withdrawal gate) and the mint profile the admin last reviewed, both of
/// which change while the operator is running; a verdict kept for the process
/// lifetime answers for a mint that may no longer be the one at that address. The
/// returned account is the operator's only source for those properties, so the
/// pre-flight and hook resolution take it from here instead of resolving the mint
/// themselves. It comes with the slot the read answered at, which the pre-flight
/// reads bind to.
async fn read_withdrawal_allowed_mint(
    processor_state: &mut ProcessorState,
    storage: &Storage,
    transaction: &DbTransaction,
) -> Result<Result<(AllowedMint, u64), BailReason>, OperatorError> {
    let mint = Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
        pubkey: transaction.mint.clone(),
        reason: e.to_string(),
    })?;

    let instance_pda = processor_state
        .release_funds_state
        .as_ref()
        .ok_or(OperatorError::MissingBuilder)?
        .instance_pda;
    let allowed_mint_pda = find_allowed_mint_pda(&instance_pda, &mint);

    let rpc = processor_state
        .mint_cache
        .rpc_client()
        .ok_or_else(|| OperatorError::RpcError("mint allowlist check requires RPC".to_string()))?;
    let commitment = rpc.rpc_client.commitment();

    // A backend behind the bound errors instead of serving gate state an admin has
    // since changed. The tip comes from the same endpoint, so a lagging backend can
    // report its own old one. The escrow checkpoint covers every change at or below
    // it on this chain, pause and freeze included, and the high-water mark every slot
    // this process has seen. No backend can lower either.
    let tip = rpc
        .get_latest_blockhash_with_context(commitment)
        .await
        .map_err(|e| OperatorError::RpcError(format!("allowlist freshness anchor: {e}")))?
        .0;
    let checkpoint = with_storage_backoff("escrow checkpoint read", transaction.id, || {
        storage.get_committed_checkpoint(ProgramType::Escrow.as_label())
    })
    .await?;
    let min_slot = tip
        .max(checkpoint.unwrap_or(0))
        .max(processor_state.mint_cache.slot_high_water());

    let response = rpc
        .get_account_with_context_min_slot(&allowed_mint_pda, commitment, Some(min_slot))
        .await
        .map_err(|e| OperatorError::RpcError(format!("get_account({allowed_mint_pda}): {e}")))?;

    // Raised before the bails below, so a blocked gate cannot leave the bar behind.
    let gate_slot = response.context.slot;
    processor_state.mint_cache.observe_slot(gate_slot);

    // Owned by anything else means the address collides with an unrelated account
    // rather than carrying the escrow's permission, which release would reject.
    let Some(account) = response
        .value
        .filter(|account| account.owner == PRIVATE_CHANNEL_ESCROW_PROGRAM_ID)
    else {
        return Ok(Err(BailReason::new(
            metrics::BAIL_REASON_UNSUPPORTED_MINT,
            format!("unsupported withdrawal mint: {mint} (no escrow allowlist account)"),
        )));
    };

    // Escrow-owned at the canonical PDA but undecodable means a layout this
    // operator does not know. A release against it would fail anyway, so park
    // instead of raising a transient the task would restart on forever.
    let Ok(allowed_mint) = AllowedMint::from_bytes(&account.data) else {
        return Ok(Err(BailReason::new(
            metrics::BAIL_REASON_UNSUPPORTED_MINT,
            format!("unsupported withdrawal mint: {mint} (allowlist account failed to decode)"),
        )));
    };

    // release_funds rejects a withdrawal-blocked mint on-chain, and that failure is
    // permanent, so letting it broadcast would terminalize the row through the
    // remint path. Parking keeps it re-armable once the admin re-opens the gate.
    if allowed_mint.withdrawals_blocked {
        return Ok(Err(BailReason::new(
            metrics::BAIL_REASON_WITHDRAWALS_BLOCKED,
            format!("withdrawals blocked for mint: {mint}"),
        )));
    }

    // Creating that account required the escrow to read the mint, so the mint existed
    // at or before this slot. The pre-flight reads bind to it, which is what lets a
    // missing mint be permanent instead of a node that has not caught up.
    processor_state
        .mint_cache
        .record_existence_floor(&mint, gate_slot);
    Ok(Ok((allowed_mint, gate_slot)))
}

/// `ExtensionType` discriminants, as the escrow program folds them into
/// `AllowedMint.extensions`: bit N is set when the mint carries type N. Only the
/// ones a withdrawal has to act on are named here.
///
/// These four pin *presence*, which is fixed when a mint is created and can only
/// change through a close and recreate that `Deposit` then rejects. The state behind
/// each one is still read live, because it moves at any time: a pausable mint can be
/// paused, a delegate can drain, a hook authority can swap the hook program, and a
/// confidential-transfer account owner can turn off ordinary credits.
const EXTENSION_BIT_PERMANENT_DELEGATE: u8 = ExtensionType::PermanentDelegate as u8;
const EXTENSION_BIT_TRANSFER_HOOK: u8 = ExtensionType::TransferHook as u8;
const EXTENSION_BIT_PAUSABLE: u8 = ExtensionType::Pausable as u8;
const EXTENSION_BIT_CONFIDENTIAL_TRANSFER: u8 = ExtensionType::ConfidentialTransferMint as u8;

fn has_extension(extensions: u64, bit: u8) -> bool {
    extensions & (1u64 << bit) != 0
}

/// Token-2022 pre-flight for a withdrawal.
///
/// Returns:
/// - `Ok(None)` — clean: proceed to build + dispatch.
/// - `Ok(Some(bail))` — row-specific bail: caller parks the row and continues
///   the loop. Used for paused mints, permanent-delegate drains, destinations
///   that refuse non-confidential credits, and mints the target chain does not
///   have, where the row's data is fine but the on-chain state would cause an
///   immediate release-funds failure.
/// - `Err(_)` — transient infrastructure issue (RPC failure, malformed
///   mint data). Caller's classifier treats as Transient and restarts the
///   task, which is preferable to mass-quarantining rows during an RPC
///   blip.
async fn check_withdrawal_preflights(
    processor_state: &mut ProcessorState,
    transaction: &DbTransaction,
    allowed_mint: &AllowedMint,
    gate_slot: u64,
) -> Result<Option<BailReason>, OperatorError> {
    // The reads below only report a mint absent once the node has passed the slot that
    // allowlisted it, so the account was closed rather than merely not yet visible.
    // Neither that nor a drifted profile is fixed by retrying, so both park the row
    // instead of restarting us.
    match check_withdrawal_preflights_inner(processor_state, transaction, allowed_mint, gate_slot)
        .await
    {
        Err(OperatorError::Account(AccountError::TargetMintMissing { pubkey })) => {
            Ok(Some(BailReason::new(
                metrics::BAIL_REASON_TARGET_MINT_MISSING,
                format!("withdrawal mint absent on target chain: {pubkey}"),
            )))
        }
        // A mint that dropped something the profile pinned was recreated. No
        // release can be built for it, so park rather than raise a transient the
        // task would restart on forever.
        Err(OperatorError::Account(AccountError::MintProfileMismatch { pubkey, reason })) => {
            Ok(Some(BailReason::new(
                metrics::BAIL_REASON_MINT_PROFILE_MISMATCH,
                format!(
                    "withdrawal mint {pubkey} no longer matches its reviewed profile: {reason}"
                ),
            )))
        }
        other => other,
    }
}

/// The pre-flight checks themselves, wrapped above so one error shape can be
/// turned into a bail without repeating the conversion at each call that can
/// produce it.
async fn check_withdrawal_preflights_inner(
    processor_state: &mut ProcessorState,
    transaction: &DbTransaction,
    allowed_mint: &AllowedMint,
    gate_slot: u64,
) -> Result<Option<BailReason>, OperatorError> {
    let mint = Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
        pubkey: transaction.mint.clone(),
        reason: e.to_string(),
    })?;

    let token_program = allowed_mint.token_program;
    let instance_pda = processor_state
        .release_funds_state
        .as_ref()
        .ok_or(OperatorError::MissingBuilder)?
        .instance_pda;
    let instance_ata =
        get_associated_token_address_with_program_id(&instance_pda, &mint, &token_program);

    // A freeze_authority holder can freeze the pooled escrow ATA, which strands
    // every depositor for that mint. This runs before the Token-2022 gate below
    // because freeze_authority is a base-layout field on both token programs.
    // Gated on the mint having one at all, so a mint nobody can freeze costs no
    // per-withdrawal read. Gaining a freeze authority needs a close and recreate,
    // which Deposit rejects against the pinned profile, so a mint pinned without
    // one cannot be holding a balance it could freeze.
    if allowed_mint.has_freeze_authority
        && processor_state
            .mint_cache
            .is_ata_frozen(&instance_ata, gate_slot)
            .await?
    {
        return Ok(Some(BailReason::new(
            metrics::BAIL_REASON_ESCROW_FROZEN,
            format!("escrow ATA frozen for mint: {mint}"),
        )));
    }

    // PausableConfig and PermanentDelegate only exist on Token-2022 mints.
    // For legacy SPL Token, stop here — saves an RPC round-trip on every
    // withdrawal for mints that can't carry the extensions in the first place.
    if token_program != spl_token_2022::ID {
        return Ok(None);
    }

    let is_pausable = has_extension(allowed_mint.extensions, EXTENSION_BIT_PAUSABLE);
    let has_permanent_delegate =
        has_extension(allowed_mint.extensions, EXTENSION_BIT_PERMANENT_DELEGATE);

    if is_pausable
        && processor_state
            .mint_cache
            .check_paused(&mint, gate_slot)
            .await?
    {
        return Ok(Some(BailReason::new(
            metrics::BAIL_REASON_MINT_PAUSED,
            format!("mint paused: {mint}"),
        )));
    }

    // A confidential release moves neither the public balance nor an ordinary credit,
    // so the public pre-flights below do not apply; its own run in the caller.
    if transaction.confidential {
        return Ok(None);
    }

    // Only a confidential-transfer mint's accounts can turn off ordinary credits,
    // and a release into one fails on-chain after the operator has paid for it.
    // Best-effort: the owner can flip the flag after this read, and then the
    // withdraw fee is what bounds the retries.
    if has_extension(allowed_mint.extensions, EXTENSION_BIT_CONFIDENTIAL_TRANSFER) {
        let recipient =
            Pubkey::from_str(&transaction.recipient).map_err(|e| OperatorError::InvalidPubkey {
                pubkey: transaction.recipient.clone(),
                reason: e.to_string(),
            })?;
        let recipient_ata =
            get_associated_token_address_with_program_id(&recipient, &mint, &token_program);

        if processor_state
            .mint_cache
            .refuses_non_confidential_credits(&recipient_ata, gate_slot)
            .await?
        {
            return Ok(Some(BailReason::new(
                metrics::BAIL_REASON_DESTINATION_REFUSES_CREDITS,
                format!("destination {recipient_ata} refuses non-confidential credits"),
            )));
        }

        // Custody can sit in the confidential balance, so the public one may be short.
        let amount = transaction.amount.value();
        let (escrow, slot) = processor_state
            .mint_cache
            .read_confidential_account(&instance_ata, gate_slot)
            .await?;
        if let ConfidentialAccountRead::Configured(view) = escrow {
            if view.public_amount < amount {
                return short_public_balance(processor_state, transaction, &mint, &view, slot)
                    .await
                    .map(Some);
            }
            return Ok(None);
        }
    }

    if has_permanent_delegate {
        let amount = transaction.amount.value();

        let on_chain = processor_state
            .mint_cache
            .get_ata_balance(&instance_ata, gate_slot)
            .await?;
        if on_chain < amount {
            return Ok(Some(BailReason::new(
                metrics::BAIL_REASON_ESCROW_DRAINED,
                format!("insufficient escrow balance: on_chain={on_chain}, needed={amount}"),
            )));
        }
    }

    Ok(None)
}

/// A short public balance on a configured mint parks as a drain only when the whole custody
/// is proven short of what the ledger owes. While a release is unrecorded or the custody is
/// held by lag the sender clears, the row waits, up to a ceiling; anything else unproven
/// parks `public_balance_low`, whose runbook starts by ruling out a drain.
async fn short_public_balance(
    processor_state: &ProcessorState,
    transaction: &DbTransaction,
    mint: &Pubkey,
    view: &ConfidentialAccountView,
    slot: u64,
) -> Result<BailReason, OperatorError> {
    let amount = transaction.amount.value();
    let public = view.public_amount;
    let storage = processor_state.mint_cache.storage();
    let mint_address = mint.to_string();
    let low = |why: String| {
        BailReason::new(
            metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            format!("escrow public balance {public} below release {amount} for mint {mint}; {why}"),
        )
    };
    let waited_out = transaction.wait_started_at.is_some_and(|started| {
        (Utc::now() - started).to_std().unwrap_or_default() >= DRAIN_CHECK_WAIT_CEILING
    });
    let wait = |why: String| async move {
        if waited_out {
            return low(format!(
                "{why} after {} min; rule out a drain",
                DRAIN_CHECK_WAIT_CEILING.as_secs() / 60
            ));
        }
        BailReason {
            label: metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            message: format!(
                "escrow public balance {public} below release {amount} for mint {mint}; waiting: {why}"
            ),
            wait: true,
            expired_below: match processor_state.mint_cache.rpc_client() {
                Some(rpc) => expired_journal_height(storage, rpc, transaction.id).await,
                None => None,
            },
        }
    };
    // A release that paid out but is not yet recorded would count as owed and look like a drain.
    if storage
        .has_unrecorded_release(&mint_address, slot, transaction.id)
        .await
        .map_err(OperatorError::Storage)?
    {
        return Ok(wait("releases of the mint in flight are not recorded yet".into()).await);
    }
    let custody = judge_confidential_custody(
        storage,
        processor_state.confidential_keys.as_deref(),
        mint,
        public,
        &ConfidentialBalances::from(view),
    )
    .await
    .map_err(OperatorError::Storage)?;
    let counted = match custody {
        ConfidentialCustody::Counted(total) => total,
        // No confidential deposit is ever credited under a foreign key.
        ConfidentialCustody::Held(hold) if hold.reconciled_on_public() => public,
        ConfidentialCustody::Held(hold) if hold.is_transient() => {
            return Ok(wait(format!("confidential custody is held ({})", hold.label())).await);
        }
        ConfidentialCustody::Held(hold) => {
            return Ok(low(format!(
                "confidential custody is held ({}); rule out a drain",
                hold.label()
            )));
        }
        ConfidentialCustody::Mismatch(reason) => {
            return Ok(low(format!(
                "confidential custody is not proven ({reason}); rule out a drain"
            )));
        }
    };
    let owed = storage
        .get_mint_balances_for_unpinned_reconciliation(slot)
        .await
        .map_err(OperatorError::Storage)?
        .iter()
        .find(|row| row.mint_address == mint_address)
        .map_or(0, ledger_liability);
    // Logged and sent to the webhook: the custody and liability figures reveal the
    // confidential balance, so only the verdict is given.
    Ok(if counted >= owed {
        low("custody covers liabilities; rebalance to public".into())
    } else {
        BailReason::new(
            metrics::BAIL_REASON_ESCROW_DRAINED,
            format!(
                "insufficient escrow balance: public {public} below release {amount} for mint {mint} and custody below liabilities; \
                 possible drain, do not re-arm"
            ),
        )
    })
}

/// What a confidential release needs from its pre-flight. The destination's key and the
/// mint's auditor and fee are not kept: the sender reads them for every proof build.
struct ConfidentialReady {
    destination: Pubkey,
    /// Newest slot the escrow or destination account was read at.
    preflight_slot: u64,
}

/// Pre-flights only a confidential release has. Every bail is a release that could
/// only fail on-chain, so the row parks before anything is sent.
async fn confidential_preflights(
    processor_state: &ProcessorState,
    storage: &Storage,
    transaction: &DbTransaction,
    allowed_mint: &AllowedMint,
    gate_slot: u64,
) -> Result<Result<ConfidentialReady, BailReason>, OperatorError> {
    let mint = Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
        pubkey: transaction.mint.clone(),
        reason: e.to_string(),
    })?;
    let not_configured = |why: &str| {
        Ok(Err(BailReason::new(
            metrics::BAIL_REASON_CONFIDENTIAL_MINT_NOT_CONFIGURED,
            format!("confidential release for mint {mint}: {why}"),
        )))
    };
    if allowed_mint.token_program != spl_token_2022::ID
        || !has_extension(allowed_mint.extensions, EXTENSION_BIT_CONFIDENTIAL_TRANSFER)
    {
        return not_configured("the mint has no confidential transfer extension");
    }
    let Some(keys) = processor_state.confidential_keys.as_deref() else {
        return not_configured("no instance confidential keys are loaded");
    };

    let poisoned = with_storage_backoff("confidential poison read", transaction.id, || {
        storage.get_confidential_poisoned_mints()
    })
    .await?;
    if poisoned.contains(&transaction.mint) {
        return Ok(Err(BailReason::new(
            metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED,
            format!("mint {mint} has confidential deposits the key could not decrypt"),
        )));
    }

    let instance_pda = processor_state
        .release_funds_state
        .as_ref()
        .ok_or(OperatorError::MissingBuilder)?
        .instance_pda;
    let instance_ata =
        get_associated_token_address_with_program_id(&instance_pda, &mint, &spl_token_2022::ID);
    let (escrow, escrow_slot) = processor_state
        .mint_cache
        .read_confidential_account(&instance_ata, gate_slot)
        .await?;
    match escrow {
        ConfidentialAccountRead::Configured(view) if view.elgamal_pubkey == keys.pubkey() => {}
        // Configured under a key we do not hold: nothing it holds can be proven or spent.
        ConfidentialAccountRead::Configured(_) => {
            return Ok(Err(BailReason::new(
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED,
                format!("escrow account for mint {mint} is configured with a foreign key"),
            )))
        }
        _ => return not_configured("the escrow account is not configured"),
    }

    let recipient =
        Pubkey::from_str(&transaction.recipient).map_err(|e| OperatorError::InvalidPubkey {
            pubkey: transaction.recipient.clone(),
            reason: e.to_string(),
        })?;
    let recipient_ata =
        get_associated_token_address_with_program_id(&recipient, &mint, &spl_token_2022::ID);
    let (destination, destination_slot) = processor_state
        .mint_cache
        .read_confidential_account(&recipient_ata, gate_slot)
        .await?;
    if let DestinationReadiness::NotReady(reason) = destination_readiness(&destination) {
        return Ok(Err(BailReason::new(
            metrics::BAIL_REASON_DESTINATION_NOT_READY,
            format!("destination {recipient_ata}: {reason}"),
        )));
    }

    if !processor_state
        .mint_cache
        .is_confidential_mint(&mint, gate_slot)
        .await?
    {
        return not_configured("the mint does not decode as confidential");
    }
    Ok(Ok(ConfidentialReady {
        destination: recipient_ata,
        preflight_slot: escrow_slot.max(destination_slot),
    }))
}

/// The program's cap on extras (`MAX_HOOK_REMAINING_ACCOUNTS` in its `token_utils`,
/// which codama does not export), checked before the list is resolved. A v1 release
/// holds all 32; `attach_hook_extras` still compiles the built release against the v1
/// caps.
const MAX_HOOK_EXTRAS: usize = 32;

/// Append the mint's transfer-hook accounts to a built release, so Token-2022
/// can resolve the hook. A no-op for mints without one.
///
/// Returns a bail when the mint's validation account is unparseable, declares
/// more accounts than the program takes, or makes the release too large for a
/// v1 transaction: no release of that withdrawal can be sent, so the row parks
/// rather than the task restarting on a transient forever. A failed read stays
/// an error, since that is a node problem and not a row problem.
async fn attach_hook_extras(
    processor_state: &mut ProcessorState,
    transaction: &DbTransaction,
    release_funds_tx: &mut TransactionBuilder,
    allowed_mint: &AllowedMint,
    gate_slot: u64,
) -> Result<Option<BailReason>, OperatorError> {
    let compute_unit_price = release_funds_tx.compute_unit_price();
    let compute_budget = release_funds_tx.compute_budget();
    // Token-2022 calls the hook with u64::MAX for a confidential transfer.
    let hook_amount = match release_funds_tx {
        TransactionBuilder::ReleaseFunds(_) => transaction.amount.value(),
        TransactionBuilder::ConfidentialReleaseFunds(_) => u64::MAX,
        _ => return Ok(None),
    };

    // Hook presence comes from the reviewed profile rather than a resolved-once
    // flag. A mint recreated with a hook can only hold a releasable balance after
    // an admin re-allows it, which re-pins this bit, so it cannot say "no hook"
    // for a mint whose transfers now require one.
    if !has_extension(allowed_mint.extensions, EXTENSION_BIT_TRANSFER_HOOK) {
        return Ok(None);
    }

    let mint = Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
        pubkey: transaction.mint.clone(),
        reason: e.to_string(),
    })?;

    let token_program = allowed_mint.token_program;

    let recipient =
        Pubkey::from_str(&transaction.recipient).map_err(|e| OperatorError::InvalidPubkey {
            pubkey: transaction.recipient.clone(),
            reason: e.to_string(),
        })?;
    let recipient_ata =
        get_associated_token_address_with_program_id(&recipient, &mint, &token_program);

    let instance_pda = processor_state
        .release_funds_state
        .as_ref()
        .ok_or(OperatorError::MissingBuilder)?
        .instance_pda;
    let instance_ata =
        get_associated_token_address_with_program_id(&instance_pda, &mint, &token_program);

    let hook_extras = match processor_state
        .mint_cache
        .resolve_hook_extras(
            &mint,
            &instance_ata,
            &recipient_ata,
            &instance_pda,
            hook_amount,
            MAX_HOOK_EXTRAS,
            gate_slot,
        )
        .await?
    {
        HookExtras::Resolved(hook_extras) => hook_extras,
        HookExtras::ValidationInvalid(reason) => {
            return Ok(Some(BailReason::new(
                metrics::BAIL_REASON_HOOK_UNRESOLVABLE,
                format!("transfer-hook validation account invalid for mint {mint}: {reason}"),
            )));
        }
        HookExtras::OverCap { extras } => {
            return Ok(Some(BailReason::new(
                metrics::BAIL_REASON_HOOK_UNRESOLVABLE,
                format!(
                    "transfer-hook accounts exceed the per-transfer cap for mint {mint}: {extras} > {MAX_HOOK_EXTRAS}"
                ),
            )));
        }
    };

    let release = match release_funds_tx {
        TransactionBuilder::ReleaseFunds(release) => release,
        // A v1 release has room for every extra; the sender checks the v1 size.
        TransactionBuilder::ConfidentialReleaseFunds(request) => {
            request.hook_extras = hook_extras;
            return Ok(None);
        }
        _ => return Ok(None),
    };
    if !hook_extras.is_empty() {
        release.builder.add_remaining_accounts(&hook_extras);
    }

    // Compiled as the sender builds it, since only the compiled message drops a repeated key.
    let sized = InstructionWithSigners {
        instructions: vec![release.builder.instruction()],
        fee_payer: processor_state.admin_pubkey,
        signers: Vec::new(),
        compute_unit_price,
        compute_budget,
    };
    match compile_v1(
        &sized,
        Hash::default(),
        DEFAULT_LOADED_ACCOUNTS_DATA_SIZE_LIMIT,
    ) {
        Ok(_) => Ok(None),
        Err(e @ V1BuildError::Compile(_)) => Ok(Some(BailReason::new(
            metrics::BAIL_REASON_HOOK_UNRESOLVABLE,
            format!(
                "the release for mint {mint} does not compile with its transfer-hook accounts: {e}"
            ),
        ))),
        Err(e) => Ok(Some(BailReason::new(
            metrics::BAIL_REASON_HOOK_UNRESOLVABLE,
            format!("transfer-hook accounts exceed the per-transfer cap for mint {mint}: {e}"),
        ))),
    }
}

/// Park a release whose burn the channel no longer holds. A channel restored without the
/// indexer DB can erase a burn that a pending row still names, and paying it pays twice.
/// A channel that cannot answer yet makes the row wait. `None` means send.
async fn check_burn_on_channel(
    processor_state: &ProcessorState,
    transaction: &DbTransaction,
) -> Result<Option<BailReason>, OperatorError> {
    let Some(claims) = &processor_state.consumed else {
        return Ok(None);
    };
    let channel = claims.channel_rpc();
    let (Ok(burn), Ok(burn_slot)) = (
        Signature::from_str(&transaction.signature),
        u64::try_from(transaction.slot),
    ) else {
        return Err(OperatorError::Program(ProgramError::InvalidBuilder {
            reason: format!(
                "withdrawal row {} has an unreadable burn signature or slot",
                transaction.id
            ),
        }));
    };
    let label = metrics::BAIL_REASON_BURN_NOT_ON_CHANNEL;
    // An expired release journal must not block the wait, or recovery would park the row
    // under the requeue cap instead. Counted, since a waiting row shows on no other alert.
    let wait = |why: String| async move {
        metrics::OPERATOR_BURN_CHECK_WAITS
            .with_label_values(&[transaction.mint.as_str()])
            .inc();
        BailReason {
            label,
            message: format!("burn {burn} not checked on the channel yet: {why}"),
            wait: true,
            expired_below: match processor_state.mint_cache.rpc_client() {
                Some(rpc) => {
                    expired_journal_height(
                        processor_state.mint_cache.storage(),
                        rpc,
                        transaction.id,
                    )
                    .await
                }
                None => None,
            },
        }
    };

    // Read first: a node serving a block at or after the burn slot holds every block up to
    // it, so the status read next cannot come from before the burn.
    let reached = match channel.get_blocks_with_limit(burn_slot, 1).await {
        Ok(slots) => !slots.is_empty(),
        Err(e) => return Ok(Some(wait(format!("block list unreadable: {e}")).await)),
    };
    let status = match channel.get_signature_statuses_with_history(&[burn]).await {
        Ok(response) if response.value.len() == 1 => response.value.into_iter().next().flatten(),
        Ok(response) => {
            let entries = response.value.len();
            return Ok(Some(
                wait(format!(
                    "status reply has {entries} entries for 1 signature"
                ))
                .await,
            ));
        }
        Err(e) => return Ok(Some(wait(format!("status unreadable: {e}")).await)),
    };
    match status {
        Some(status) if status.err.is_none() => return Ok(None),
        Some(_) => {}
        None if !reached => {
            return Ok(Some(
                wait(format!("the channel has not reached slot {burn_slot}")).await,
            ))
        }
        None => match channel.get_first_available_block().await {
            Ok(floor) if burn_slot < floor => {
                warn!(
                    txn_id = transaction.id,
                    %burn,
                    burn_slot,
                    floor,
                    "Burn is below the channel's retained history; releasing it unchecked"
                );
                return Ok(None);
            }
            Ok(_) => {}
            Err(e) => {
                return Ok(Some(
                    wait(format!("first available block unreadable: {e}")).await,
                ))
            }
        },
    }
    Ok(Some(BailReason::new(
        label,
        format!("burn {burn} at slot {burn_slot} is missing or failed on the channel"),
    )))
}

pub async fn process_release_funds(
    processor_state: &mut ProcessorState,
    mut fetcher_rx: mpsc::Receiver<DbTransaction>,
    sender_tx: mpsc::Sender<TransactionBuilder>,
    storage_tx: mpsc::Sender<TransactionStatusUpdate>,
    storage: Arc<Storage>,
    program_type: ProgramType,
) -> Result<(), OperatorError> {
    if processor_state.release_funds_state.is_none() {
        return Err(OperatorError::MissingBuilder);
    }

    let pt_label = program_type.as_label();

    while let Some(transaction) = fetcher_rx.recv().await {
        let span = info_span!("process", trace_id = %transaction.trace_id, txn_id = transaction.id);

        let outcome: Result<(), OperatorError> =
            async {
                // A withdrawal whose remint already landed must not also be released.
                if settle_if_consumed(
                    processor_state.consumed.as_ref(),
                    &storage,
                    &storage_tx,
                    pt_label,
                    &transaction,
                )
                .await?
                {
                    return Ok(());
                }

                // Settle whether the escrow will accept a release for this mint before
                // building one, so a mint it would reject costs no further work and no
                // target-chain lookup that would read as an infrastructure failure.
                // The account also carries the reviewed mint profile, which the steps
                // below read instead of resolving the mint themselves.
                let (allowed_mint, gate_slot) =
                    match read_withdrawal_allowed_mint(processor_state, &storage, &transaction)
                        .await?
                    {
                        Ok(gate_read) => gate_read,
                        Err(bail) => {
                            park_row(&storage, &storage_tx, pt_label, &transaction, bail).await;
                            return Ok(());
                        }
                    };

                // Build first so row-data poison, such as a NULL nonce or an
                // unparseable pubkey, surfaces here as an `InvalidBuilder` for the
                // classifier to halt the pipeline on.
                let mut release_funds_tx = if transaction.confidential {
                    build_release_funds(processor_state, &transaction, &allowed_mint)?;
                    // Shared pre-flights first: a frozen escrow or paused mint parks either kind.
                    if let Some(bail) = check_withdrawal_preflights(
                        processor_state,
                        &transaction,
                        &allowed_mint,
                        gate_slot,
                    )
                    .await?
                    {
                        park_row(&storage, &storage_tx, pt_label, &transaction, bail).await;
                        return Ok(());
                    }
                    match confidential_preflights(
                        processor_state,
                        &storage,
                        &transaction,
                        &allowed_mint,
                        gate_slot,
                    )
                    .await?
                    {
                        Ok(ready) => build_confidential_release(
                            processor_state,
                            &transaction,
                            &allowed_mint,
                            ready,
                        )?,
                        Err(bail) => {
                            park_row(&storage, &storage_tx, pt_label, &transaction, bail).await;
                            return Ok(());
                        }
                    }
                } else {
                    build_release_funds(processor_state, &transaction, &allowed_mint)?
                };

                // Pre-flight for Token-2022 pause / permanent-delegate drain. These
                // are row-specific, so bails route to ManualReview and continue the
                // loop rather than halting the pipeline (reserved for poison rows).
                // It is best-effort: a delegate can still drain between this read and
                // the on-chain CPI, leaving that to the sender retry path. RPC errors
                // bubble up as Transient and restart the task.
                if !transaction.confidential {
                    if let Some(bail) = check_withdrawal_preflights(
                        processor_state,
                        &transaction,
                        &allowed_mint,
                        gate_slot,
                    )
                    .await?
                    {
                        park_row(&storage, &storage_tx, pt_label, &transaction, bail).await;
                        return Ok(());
                    }
                }

                // Runs after the pre-flights so a mint that is not payable anyway
                // never pays for hook resolution.
                if let Some(bail) = attach_hook_extras(
                    processor_state,
                    &transaction,
                    &mut release_funds_tx,
                    &allowed_mint,
                    gate_slot,
                )
                .await?
                {
                    park_row(&storage, &storage_tx, pt_label, &transaction, bail).await;
                    return Ok(());
                }

                // Last before the send: a channel restored on its own can erase this burn.
                if let Some(bail) = check_burn_on_channel(processor_state, &transaction).await? {
                    park_row(&storage, &storage_tx, pt_label, &transaction, bail).await;
                    return Ok(());
                }

                info!("Processing withdrawal");
                send_guaranteed(&sender_tx, release_funds_tx, "processed release funds")
                    .await
                    .map_err(OperatorError::ChannelSend)?;

                Ok(())
            }
            .instrument(span.clone())
            .await;

        // A per-row error is classified.  For a deterministic poison-pill
        // we quarantine the row, halt the whole withdrawal pipeline, and
        // return so the supervisor can shut down cleanly.  Transient or
        // fatal errors bubble up directly.
        if let Err(err) = outcome {
            match classify_processor_error(&err) {
                ErrorDisposition::Quarantine(reason) => {
                    warn!(
                        txn_id = transaction.id,
                        trace_id = %transaction.trace_id,
                        reason,
                        "Quarantining withdrawal and halting pipeline: {}",
                        err
                    );
                    if quarantine_single(
                        &storage,
                        &storage_tx,
                        pt_label,
                        &transaction,
                        err.to_string(),
                    )
                    .await
                    {
                        metrics::OPERATOR_TRANSACTION_QUARANTINED
                            .with_label_values(&[pt_label, reason])
                            .inc();
                    }
                    halt_withdrawal_pipeline(
                        &storage,
                        &storage_tx,
                        pt_label,
                        &mut fetcher_rx,
                        Some(&transaction),
                    )
                    .await;
                    return Ok(());
                }
                ErrorDisposition::Transient => {
                    // Nothing reached the sender, for this row or for the ones
                    // still buffered, so hand them back to the fetcher instead
                    // of leaving them Processing until the recovery sweep.
                    requeue_or_quarantine_head(
                        &storage,
                        &storage_tx,
                        pt_label,
                        &transaction,
                        err.to_string(),
                    )
                    .await;
                    drain_and_requeue_buffered(&storage, &mut fetcher_rx, pt_label).await;
                    // Surface the error so the supervisor can restart us cleanly.
                    return Err(err);
                }
                ErrorDisposition::Fatal => {
                    error!(
                        txn_id = transaction.id,
                        "Fatal processor error, exiting task: {}", err
                    );
                    return Err(err);
                }
            }
        }
    }

    Ok(())
}

/// Resolve a reopened deposit against its persisted write-ahead mint signatures.
///
/// Returns `true` when the row is settled here and must not be minted again. The
/// gate never quarantines: anything it cannot prove dead is left `Processing` for
/// the recovery sweep, which re-checks on the same chain and self-heals a blip.
async fn gate_reopened_deposit(
    storage: &Storage,
    finality: &FinalityRpc<'_>,
    pt_label: &str,
    transaction: &DbTransaction,
) -> bool {
    match check_deposit(transaction, storage, finality).await {
        DepositOutcome::NotLanded => false,
        DepositOutcome::Landed { signature } => {
            // CAS on the fetch-time token; a miss means another writer took the
            // row, and either way nothing is minted. Exhausted retries leave the
            // row Processing for recovery to complete.
            let completed =
                with_storage_backoff("reopened-deposit complete", transaction.id, || {
                    storage.try_complete_processing(
                        transaction.id,
                        transaction.updated_at,
                        Some(signature.clone()),
                        // Deposit completion carries no release-attempt list.
                        None,
                    )
                })
                .await;
            let outcome = match completed {
                Ok(true) => {
                    info!(
                        signature,
                        "Reopened deposit's prior mint landed; completed without re-mint"
                    );
                    "completed"
                }
                Ok(false) => {
                    debug!("reopened-deposit complete skipped; another writer touched the row");
                    "complete_raced"
                }
                Err(e) => {
                    warn!(
                        "reopened-deposit complete write error after retries; leaving for recovery: {}",
                        e
                    );
                    "complete_write_failed"
                }
            };
            metrics::OPERATOR_REOPENED_DEPOSIT_GATE
                .with_label_values(&[pt_label, outcome])
                .inc();
            true
        }
        DepositOutcome::Live { reason } => {
            info!(
                reason = %reason,
                "Reopened deposit's prior mint may still land; deferring to recovery"
            );
            metrics::OPERATOR_REOPENED_DEPOSIT_GATE
                .with_label_values(&[pt_label, "deferred_live"])
                .inc();
            true
        }
        DepositOutcome::Ambiguous { reason } => {
            warn!(
                reason = %reason,
                "Reopened deposit's prior mint unverifiable; deferring to recovery"
            );
            metrics::OPERATOR_REOPENED_DEPOSIT_GATE
                .with_label_values(&[pt_label, "deferred_unverifiable"])
                .inc();
            true
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn process_deposit_funds(
    processor_state: &mut ProcessorState,
    mut fetcher_rx: mpsc::Receiver<DbTransaction>,
    sender_tx: mpsc::Sender<TransactionBuilder>,
    storage_tx: mpsc::Sender<TransactionStatusUpdate>,
    storage: Arc<Storage>,
    channel_rpc: Arc<crate::operator::RpcClientWithRetry>,
    channel_fallback: Option<Arc<crate::operator::RpcClientWithRetry>>,
    program_type: ProgramType,
) -> Result<(), OperatorError> {
    let pt_label = program_type.as_label();

    // Deposit mints land on the channel, so the write-ahead journal is classified there.
    let gate_finality = FinalityRpc::channel(&channel_rpc, channel_fallback.as_deref());

    while let Some(transaction) = fetcher_rx.recv().await {
        let span = info_span!("process", trace_id = %transaction.trace_id, txn_id = transaction.id);

        let outcome: Result<(), OperatorError> = async {
            // Idempotency gate for a reopened row: a prior attempt's persisted
            // signature may already have minted. A first-time row has no journal
            // and falls straight through with no RPC.
            if gate_reopened_deposit(&storage, &gate_finality, pt_label, &transaction).await {
                return Ok(());
            }
            if settle_if_consumed(
                processor_state.consumed.as_ref(),
                &storage,
                &storage_tx,
                pt_label,
                &transaction,
            )
            .await?
            {
                return Ok(());
            }

            let proc_t0 = tokio::time::Instant::now();
            let mint =
                Pubkey::from_str(&transaction.mint).map_err(|e| OperatorError::InvalidPubkey {
                    pubkey: transaction.mint.clone(),
                    reason: e.to_string(),
                })?;
            let recipient = Pubkey::from_str(&transaction.recipient).map_err(|e| {
                OperatorError::InvalidPubkey {
                    pubkey: transaction.recipient.clone(),
                    reason: e.to_string(),
                }
            })?;

            // Refuse to mint when the mint was not allowed coming into the
            // deposit's slot or by a change inside it, per `mint_status_history`.
            // If we minted anyway, two things would break:
            //   1. We'd issue PrivateChannel tokens with no Mainnet escrow
            //      backing them.
            //   2. Reconciliation wouldn't catch it: the balance check
            //      only scans mints listed in `mints`, so the mismatch
            //      never fires.
            processor_state
                .mint_cache
                .assert_mint_allowed_at_slot(&mint, transaction.slot, transaction.id)
                .await?;

            // The fee and minimum come from the latest AllowMint's `mints` row.
            // Read it here rather than through MintCache, which never refreshes,
            // so a re-allow reprices without a restart. An indexed AllowMint writes
            // the row before its allowed status, so the row is only missing when
            // the AllowMint was never indexed and a later BlockMint re-opened
            // deposits. Without them this deposit cannot write the channel's
            // config, and the balance it mints could not be withdrawn, or would
            // follow stale values.
            let Some(mint_row) =
                with_storage_backoff("mint withdraw config read", transaction.id, || {
                    storage.get_mint(&transaction.mint)
                })
                .await?
            else {
                park_row(
                    &storage,
                    &storage_tx,
                    pt_label,
                    &transaction,
                    BailReason::new(
                        metrics::BAIL_REASON_WITHDRAW_CONFIG_UNKNOWN,
                        format!("no mints row for {mint}, withdraw config unknown"),
                    ),
                )
                .await;
                return Ok(());
            };

            let token_program = processor_state
                .mint_cache
                .get_private_channel_token_program();

            let recipient_ata =
                get_associated_token_address_with_program_id(&recipient, &mint, &token_program);

            let mut builder = MintToBuilder::new();
            builder
                .mint(mint)
                .recipient(recipient)
                .recipient_ata(recipient_ata)
                .payer(processor_state.admin_pubkey)
                .mint_authority(processor_state.admin_pubkey)
                .token_program(token_program)
                .amount(transaction.amount.value())
                // Chain-derived so the marker still matches after a resync renumbers
                // rows; the row id would not.
                .idempotency_memo(mint_idempotency_memo(&SourceEventId::from_row(
                    &transaction,
                )))
                // The admin is the treasury: it pays the SOL a failed release
                // burns, so it collects the fee that pays for it.
                .withdraw_config_setup(WithdrawConfigSetup {
                    fee: mint_row.withdraw_fee.value(),
                    // Lets the program drop this write if a deposit built after
                    // a reprice has already landed.
                    allow_mint_slot: mint_row.allow_mint_slot as u64,
                    treasury: processor_state.admin_pubkey,
                    min_withdraw_amount: mint_row.min_withdraw_amount.value(),
                    confidential_only: mint_row.confidential_only,
                });

            let proc_elapsed_ms = proc_t0.elapsed().as_millis();
            info!(proc_elapsed_ms, "Processing deposit");

            let wrapped = TransactionBuilder::Mint(Box::new(MintToBuilderWithTxnId {
                builder,
                txn_id: transaction.id,
                trace_id: transaction.trace_id.clone(),
                // The post-lock token the sender proves ownership against.
                fetched_updated_at: transaction.updated_at,
            }));

            let send_t0 = tokio::time::Instant::now();
            send_guaranteed(&sender_tx, wrapped, "processed deposit")
                .await
                .map_err(OperatorError::ChannelSend)?;
            let send_elapsed_ms = send_t0.elapsed().as_millis();
            // Any wait >1ms means the sender channel is full — sender is the bottleneck.
            if send_elapsed_ms > 1 {
                debug!(
                    send_elapsed_ms,
                    sender_capacity = sender_tx.capacity(),
                    "Processor blocked sending to sender (sender back-pressure)"
                );
            }

            Ok(())
        }
        .instrument(span)
        .await;

        // Deposit-side quarantine. Unlike withdrawals, deposits have no
        // nonce, so a bad row is simply moved to
        // ManualReview and the loop continues. The user's on-chain tokens
        // are still locked in escrow until a human reviews the row.
        if let Err(err) = outcome {
            match classify_processor_error(&err) {
                ErrorDisposition::Quarantine(reason) => {
                    warn!(
                        txn_id = transaction.id,
                        trace_id = %transaction.trace_id,
                        reason,
                        "Quarantining deposit to ManualReview: {}",
                        err
                    );
                    if quarantine_single(
                        &storage,
                        &storage_tx,
                        pt_label,
                        &transaction,
                        err.to_string(),
                    )
                    .await
                    {
                        metrics::OPERATOR_TRANSACTION_QUARANTINED
                            .with_label_values(&[pt_label, reason])
                            .inc();
                    }
                }
                ErrorDisposition::Transient | ErrorDisposition::Fatal => {
                    return Err(err);
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{AccountError, StorageError, TransactionError};
    use crate::operator::bitmap_constants::NONCES_PER_GENERATION;
    use crate::operator::find_allowed_mint_pda;
    use crate::operator::rpc_util::RpcClientWithRetry;
    use crate::operator::utils::account_util::bitmap_account_bytes;
    use crate::storage::common::amount::TokenAmount;
    use crate::storage::common::models::DbMint;
    use crate::storage::common::models::TransactionType;
    use crate::storage::common::storage::mock::MockStorage;
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;
    use private_channel_withdraw_program_client::PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID;
    use solana_client::rpc_request::RpcRequest;
    use solana_sdk::hash::Hash;
    use solana_sdk::instruction::AccountMeta;
    use solana_sdk::program_option::COption;
    use solana_sdk::program_pack::Pack;
    use spl_tlv_account_resolution::account::ExtraAccountMeta;
    use spl_tlv_account_resolution::state::ExtraAccountMetaList;
    use spl_token_2022::extension::{
        confidential_transfer::ConfidentialTransferAccount, pausable::PausableConfig,
        BaseStateWithExtensionsMut, StateWithExtensionsMut,
    };
    use spl_token_2022::state::{
        Account as Token2022AccountState, AccountState, Mint as Token2022MintState,
    };
    use spl_transfer_hook_interface::instruction::ExecuteInstruction;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Fee the seeded mints rows carry, as their AllowMint would have set it.
    const TEST_WITHDRAW_FEE: u64 = 1_000;

    fn make_release_funds_state() -> ReleaseFundsState {
        let instance_pda = Pubkey::new_unique();
        ReleaseFundsState {
            instance_pda,
            withdrawal_bitmap_pda: find_withdrawal_bitmap_pda(&instance_pda),
            operator_pubkey: Pubkey::new_unique(),
            operator_pda: Pubkey::new_unique(),
            event_authority_pda: Pubkey::new_unique(),
        }
    }

    /// Insert a minimal `mints` row AND a slot-0 `allowed` status history
    /// entry so `assert_mint_allowed_at_slot` accepts the mint at any slot.
    fn insert_mint_row(storage: &Arc<Storage>, mint: &Pubkey) {
        let mock_storage = match storage.as_ref() {
            Storage::Mock(m) => m,
            _ => unreachable!("test helper expects Storage::Mock"),
        };
        mock_storage.mints.lock().unwrap().insert(
            mint.to_string(),
            DbMint {
                withdrawals_blocked: false,
                withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                allow_mint_slot: 0,
                min_withdraw_amount: TokenAmount(0),
                confidential_only: false,
                mint_address: mint.to_string(),
                decimals: 6,
                token_program: spl_token::id().to_string(),
                created_at: chrono::Utc::now(),
                status: "allowed".to_string(),
            },
        );
        mock_storage.mint_status_history.lock().unwrap().push(
            crate::storage::common::models::DbMintStatus {
                withdrawals_blocked: false,
                mint_address: mint.to_string(),
                status: "allowed".to_string(),
                effective_slot: 0,
                transaction_index: 0,
                instruction_index: 0,
                inner_index: None,
                signature: format!("test-seed-{mint}"),
                created_at: chrono::Utc::now(),
            },
        );
    }

    /// Channel endpoint for tests whose deposit rows carry no journalled mint
    /// signature: the re-mint gate short-circuits before any RPC is issued.
    fn unreachable_rpc() -> RpcClientWithRetry {
        rpc_at("http://127.0.0.1:1")
    }

    fn rpc_at(url: &str) -> RpcClientWithRetry {
        RpcClientWithRetry::with_retry_config(
            url.to_string(),
            crate::operator::RetryConfig {
                max_attempts: 1,
                base_delay: std::time::Duration::from_millis(1),
                max_delay: std::time::Duration::from_millis(1),
            },
            solana_commitment_config::CommitmentConfig::confirmed(),
        )
    }

    /// A Token-2022 `mints` row with both extension flags unresolved, so the
    /// pre-flight has to read the mint account from the chain.
    fn insert_token_2022_mint_row(storage: &Arc<Storage>, mint: &Pubkey) {
        let mock_storage = match storage.as_ref() {
            Storage::Mock(m) => m,
            _ => unreachable!("test helper expects Storage::Mock"),
        };
        mock_storage.mints.lock().unwrap().insert(
            mint.to_string(),
            DbMint {
                withdrawals_blocked: false,
                withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                allow_mint_slot: 0,
                min_withdraw_amount: TokenAmount(0),
                confidential_only: false,
                mint_address: mint.to_string(),
                decimals: 6,
                token_program: spl_token_2022::id().to_string(),
                created_at: chrono::Utc::now(),
                status: "allowed".to_string(),
            },
        );
    }

    /// Mocked `getAccountInfo` response for a withdrawal bitmap account on the
    /// given generation, used to drive the boundary-rotation read.
    fn bitmap_account_response(generation: u64) -> serde_json::Value {
        let bytes = bitmap_account_bytes(generation, &[], 255);
        serde_json::json!({
            "context": {"slot": 1},
            "value": {
                "owner": Pubkey::new_unique().to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode(&bytes), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        })
    }

    fn make_db_transaction(
        id: i64,
        mint: &str,
        recipient: &str,
        nonce: Option<i64>,
        txn_type: crate::storage::common::models::TransactionType,
    ) -> DbTransaction {
        DbTransaction {
            id,
            signature: format!("sig_{id}"),
            trace_id: format!("trace-{id}"),
            slot: 100,
            initiator: Pubkey::new_unique().to_string(),
            recipient: recipient.to_string(),
            mint: mint.to_string(),
            amount: TokenAmount(1000),
            memo: None,
            transaction_type: txn_type,
            withdrawal_nonce: nonce,
            status: TransactionStatus::Processing,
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

    /// Treat `mint` as already proved to exist on the target chain, so mint reads
    /// can report a missing account as permanent.
    ///
    /// This no longer skips any gate: the withdrawal gate and the mint profile
    /// are read from the `AllowedMint` account on every withdrawal, so a test
    /// reaching the pre-flight must still answer that read.
    fn assume_mint_allowlisted(ps: &mut ProcessorState, mint: &Pubkey) {
        ps.mint_cache.record_existence_floor(mint, 1);
    }

    /// On-wire bytes of an `AllowedMint`: discriminator, bump, one byte per gate,
    /// decimals, token_program, then the pinned profile — extensions bitmask and
    /// has_freeze_authority — and min_deposit_amount (0). The token program is
    /// legacy SPL, which never carries extensions, so the mask stays zero.
    fn allowed_mint_bytes(
        deposits_blocked: bool,
        withdrawals_blocked: bool,
        has_freeze_authority: bool,
    ) -> Vec<u8> {
        let mut data = vec![
            2u8,
            255u8,
            deposits_blocked as u8,
            withdrawals_blocked as u8,
            6u8,
        ];
        data.extend_from_slice(spl_token::id().as_ref());
        data.extend_from_slice(&0u64.to_le_bytes());
        data.push(has_freeze_authority as u8);
        data.extend_from_slice(&0u64.to_le_bytes());
        data
    }

    /// Mocked `getAccountInfo` reply for an escrow-owned AllowedMint account.
    fn allowed_mint_account_response(
        slot: u64,
        deposits_blocked: bool,
        withdrawals_blocked: bool,
    ) -> serde_json::Value {
        serde_json::json!({
            "context": {"slot": slot},
            "value": {
                "owner": PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [
                    STANDARD.encode(allowed_mint_bytes(
                        deposits_blocked,
                        withdrawals_blocked,
                        false,
                    )),
                    "base64"
                ],
                "executable": false,
                "rentEpoch": 0
            }
        })
    }

    fn absent_account_response() -> serde_json::Value {
        serde_json::json!({"context": {"slot": 1}, "value": null})
    }

    /// `AllowedMint` bytes for a Token-2022 mint carrying `extensions`, with both
    /// gates open and no freeze authority. The pre-flight reads the pause and
    /// permanent-delegate gates out of this mask.
    fn allowed_mint_bytes_token_2022(extensions: u64) -> Vec<u8> {
        let mut data = vec![2u8, 255u8, 0, 0, 6u8];
        data.extend_from_slice(spl_token_2022::id().as_ref());
        data.extend_from_slice(&extensions.to_le_bytes());
        data.push(0u8);
        data.extend_from_slice(&0u64.to_le_bytes());
        data
    }

    /// An RPC that answers every account read with a clean `AllowedMint`. For tests
    /// whose subject is a later step of the loop and which read no other account —
    /// the withdrawal gate is on that account, so even those must answer it now.
    fn allowlist_only_rpc() -> RpcClientWithRetry {
        let mut mocks = std::collections::HashMap::new();
        mocks.insert(
            solana_client::rpc_request::RpcRequest::GetAccountInfo,
            allowed_mint_account_response(500, false, false),
        );
        RpcClientWithRetry::new_mocked(mocks)
    }

    /// A processor whose target chain answers this mint's `AllowedMint` read with
    /// `allowed_mint`.
    ///
    /// Every withdrawal reads that account now, so a test whose subject is a later
    /// step of the loop still has to answer it. Tests needing further accounts add
    /// their own mocks to the returned server, whose guard must be held for the
    /// length of the test or the endpoint goes away.
    async fn processor_state_for(
        storage: &Arc<Storage>,
        mint: &Pubkey,
        allowed_mint: Vec<u8>,
    ) -> (ProcessorState, mockito::ServerGuard) {
        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, mint);

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, 1);
        mock_account_read(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint,
        );

        let processor_state = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(RpcClientWithRetry::with_retry_config(
                    server.url(),
                    Default::default(),
                    solana_commitment_config::CommitmentConfig::confirmed(),
                )),
            ),
            consumed: None,
            confidential_keys: None,
        };
        (processor_state, server)
    }

    /// Answer the read of `mint`'s escrow account with `amount`, for the escrow-drain check.
    fn mock_escrow_balance(
        server: &mut mockito::ServerGuard,
        ps: &ProcessorState,
        mint: &Pubkey,
        amount: u64,
    ) -> mockito::Mock {
        let instance = ps.release_funds_state.as_ref().unwrap().instance_pda;
        mock_account_read(
            server,
            &get_associated_token_address_with_program_id(&instance, mint, &spl_token_2022::id()),
            &spl_token_2022::id(),
            token_2022_account_bytes(amount),
        )
    }

    /// Answer `getAccountInfo` for one specific address. The canned mock keys on
    /// request type alone, so a test needing two different accounts in one run
    /// has to match on the address in the body instead.
    fn mock_account_read(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        owner: &Pubkey,
        data: Vec<u8>,
    ) -> mockito::Mock {
        mock_account_read_from(server, address, owner, data, 500)
    }

    /// `mock_account_read`, answered by a backend at `slot`.
    fn mock_account_read_from(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        owner: &Pubkey,
        data: Vec<u8>,
        slot: u64,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getAccountInfo""#.into()),
                // Base58 is alphanumeric, so the address is already regex-safe.
                mockito::Matcher::Regex(address.to_string()),
            ]))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "context": {"slot": slot},
                        "value": {
                            "owner": owner.to_string(),
                            "lamports": 1_000_000u64,
                            "data": [STANDARD.encode(&data), "base64"],
                            "executable": false,
                            "rentEpoch": 0
                        }
                    }
                })
                .to_string(),
            )
            .expect_at_least(1)
            .create()
    }

    /// A Token-2022 account with no extensions holding `amount`.
    fn token_2022_account_bytes(amount: u64) -> Vec<u8> {
        let mut data = vec![0u8; Token2022AccountState::LEN];
        Token2022AccountState {
            mint: Pubkey::new_unique(),
            owner: Pubkey::new_unique(),
            amount,
            state: AccountState::Initialized,
            ..Default::default()
        }
        .pack_into_slice(&mut data);
        data
    }

    /// Answer `getLatestBlockhash` at `slot`, the tip the allowlist read binds to.
    fn mock_tip(server: &mut mockito::ServerGuard, slot: u64) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getLatestBlockhash""#.into(),
            ))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "context": {"slot": slot},
                        "value": {
                            "blockhash": Hash::new_unique().to_string(),
                            "lastValidBlockHeight": 1_000u64
                        }
                    }
                })
                .to_string(),
            )
            .create()
    }

    /// Answer `getAccountInfo` for `address` only when the read is bound to
    /// `min_context_slot`, standing in for a backend whose state is as of that slot.
    fn mock_account_read_at_slot(
        server: &mut mockito::ServerGuard,
        address: &Pubkey,
        owner: &Pubkey,
        data: Vec<u8>,
        min_context_slot: u64,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getAccountInfo""#.into()),
                mockito::Matcher::Regex(address.to_string()),
                mockito::Matcher::Regex(format!(r#""minContextSlot"\s*:\s*{min_context_slot}\b"#)),
            ]))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "context": {"slot": min_context_slot},
                        "value": {
                            "owner": owner.to_string(),
                            "lamports": 1_000_000u64,
                            "data": [STANDARD.encode(&data), "base64"],
                            "executable": false,
                            "rentEpoch": 0
                        }
                    }
                })
                .to_string(),
            )
            .create()
    }

    /// A claim cache that already walked `mint` and holds one channel mint for `txn`'s
    /// source event, paying `owner` exactly unless `amount` differs.
    fn consumed_claims_for(
        txn: &DbTransaction,
        owner: &str,
        kind: crate::operator::ConsumedMintKind,
        amount: u64,
    ) -> (
        crate::operator::sender::ConsumedClaims,
        solana_sdk::signature::Signature,
    ) {
        let mint = Pubkey::from_str(&txn.mint).unwrap();
        let owner = Pubkey::from_str(owner).unwrap();
        let signature = solana_sdk::signature::Signature::new_unique();
        let token_program = spl_token::id();
        let consumed = crate::operator::ConsumedMint {
            signature,
            kind,
            mint,
            recipient_ata: get_associated_token_address_with_program_id(
                &owner,
                &mint,
                &token_program,
            ),
            token_program,
            amount,
        };
        let cache = crate::operator::sender::ConsumedSetCache::with_entries(
            &[mint],
            vec![(SourceEventId::from_row(txn), consumed)],
        );
        (
            crate::operator::sender::ConsumedClaims::new(cache, Arc::new(unreachable_rpc()), true),
            signature,
        )
    }

    /// Run one deposit through `process_deposit_funds` with `consumed` armed.
    async fn run_one_deposit(
        consumed: Option<crate::operator::sender::ConsumedClaims>,
        txn: DbTransaction,
    ) -> (
        Arc<Storage>,
        MockStorage,
        Option<TransactionStatusUpdate>,
        Option<TransactionBuilder>,
    ) {
        let mock = MockStorage::new();
        mock.pending_transactions.lock().unwrap().push(txn.clone());
        let storage = Arc::new(Storage::Mock(mock.clone()));
        insert_mint_row(&storage, &Pubkey::from_str(&txn.mint).unwrap());
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed,
            confidential_keys: None,
        };
        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);
        process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await
        .expect("deposit loop");
        (
            storage,
            mock,
            storage_rx.try_recv().ok(),
            sender_rx.try_recv().ok(),
        )
    }

    /// After an indexer restore a deposit the channel already minted comes back
    /// pending. The channel's own mint history completes it, no second mint.
    #[tokio::test]
    async fn deposit_claim_consumed_hit_completes() {
        let recipient = Pubkey::new_unique().to_string();
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &recipient,
            None,
            TransactionType::Deposit,
        );
        let (claims, signature) = consumed_claims_for(
            &txn,
            &recipient,
            crate::operator::ConsumedMintKind::Deposit,
            1000,
        );
        let (_storage, mock, update, sent) = run_one_deposit(Some(claims), txn).await;
        assert!(
            sent.is_none(),
            "a consumed deposit must not be minted again"
        );
        assert!(update.is_none());
        let rows = mock.pending_transactions.lock().unwrap();
        assert_eq!(rows[0].status, TransactionStatus::Completed);
        assert_eq!(rows[0].counterpart_signature, Some(signature.to_string()));
    }

    #[tokio::test]
    async fn deposit_claim_consumed_mismatch_parks() {
        let recipient = Pubkey::new_unique().to_string();
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &recipient,
            None,
            TransactionType::Deposit,
        );
        let (claims, _) = consumed_claims_for(
            &txn,
            &recipient,
            crate::operator::ConsumedMintKind::Deposit,
            999,
        );
        let (_storage, _mock, update, sent) = run_one_deposit(Some(claims), txn).await;
        assert!(
            sent.is_none(),
            "a mismatched channel mint must not be followed by another"
        );
        assert_eq!(
            update.map(|u| u.status),
            Some(TransactionStatus::ManualReview)
        );
    }

    #[tokio::test]
    async fn deposit_claim_consumed_miss_mints() {
        let recipient = Pubkey::new_unique().to_string();
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &recipient,
            None,
            TransactionType::Deposit,
        );
        let (claims, _) = consumed_claims_for(
            &txn,
            &recipient,
            crate::operator::ConsumedMintKind::Deposit,
            1000,
        );
        let mut other = txn.clone();
        other.signature = "a-different-event".to_string();
        let (_storage, _mock, update, sent) = run_one_deposit(Some(claims), other).await;
        assert!(update.is_none());
        assert!(matches!(sent, Some(TransactionBuilder::Mint(_))));
    }

    /// A withdrawal whose remint already landed comes back pending after an indexer
    /// restore. Releasing it would pay the user twice, so it is closed.
    #[tokio::test]
    async fn release_claim_consumed_remint_hit_marks_reminted() {
        let mock = MockStorage::new();
        let txn = make_db_transaction(
            7,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(3),
            TransactionType::Withdrawal,
        );
        mock.pending_transactions.lock().unwrap().push(txn.clone());
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let initiator = txn.initiator.clone();
        let (claims, signature) = consumed_claims_for(
            &txn,
            &initiator,
            crate::operator::ConsumedMintKind::Remint,
            1000,
        );
        let mut ps = processor_state_answering(&storage, serde_json::Value::Null);
        ps.consumed = Some(claims);

        let (outcome, update, sent) = run_one_withdrawal(&mut ps, storage, txn).await;
        outcome.expect("withdrawal loop");
        assert!(sent.is_none(), "a reminted withdrawal must not be released");
        assert!(update.is_none());
        let rows = mock.pending_transactions.lock().unwrap();
        assert_eq!(rows[0].status, TransactionStatus::FailedReminted);
        assert_eq!(rows[0].landed_remint_signature, Some(signature.to_string()));
    }

    /// A withdrawal processor whose target chain answers every account read with
    /// `response`, which for these tests is the allowlist account the gate reads.
    fn processor_state_answering(
        storage: &Arc<Storage>,
        response: serde_json::Value,
    ) -> ProcessorState {
        let mut mocks = std::collections::HashMap::new();
        mocks.insert(RpcRequest::GetAccountInfo, response);
        ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(RpcClientWithRetry::new_mocked(mocks)),
            ),
            consumed: None,
            confidential_keys: None,
        }
    }

    /// Drive one withdrawal through `process_release_funds` and return whatever
    /// reached the storage writer and the sender, plus the loop's own result.
    async fn run_one_withdrawal(
        ps: &mut ProcessorState,
        storage: Arc<Storage>,
        txn: DbTransaction,
    ) -> (
        Result<(), OperatorError>,
        Option<TransactionStatusUpdate>,
        Option<TransactionBuilder>,
    ) {
        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(4);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        // Mirror the fetcher, which leaves the row Processing in storage.
        if let Storage::Mock(ref mock) = *storage {
            let mut rows = mock.pending_transactions.lock().unwrap();
            if !rows.iter().any(|row| row.id == txn.id) {
                rows.push(txn.clone());
            }
        }

        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let outcome = process_release_funds(
            ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;

        (
            outcome,
            storage_rx.try_recv().ok(),
            sender_rx.try_recv().ok(),
        )
    }

    /// Bytes of a Token-2022 account carrying `ConfidentialTransferAccount`, the
    /// only kind that can turn off non-confidential credits.
    fn confidential_account_bytes(allow_non_confidential_credits: bool) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<Token2022AccountState>(&[
            ExtensionType::ConfidentialTransferAccount,
        ])
        .expect("a fixed-length extension has a calculable account length");
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022AccountState>::unpack_uninitialized(&mut data)
                .expect("a zeroed buffer holds an uninitialized account");
        state
            .init_extension::<ConfidentialTransferAccount>(true)
            .expect("the extension fits the calculated length")
            .allow_non_confidential_credits = allow_non_confidential_credits.into();
        state.base = Token2022AccountState {
            mint: Pubkey::new_unique(),
            owner: Pubkey::new_unique(),
            state: AccountState::Initialized,
            ..Default::default()
        };
        state.pack_base();
        state
            .init_account_type()
            .expect("the account type matches the extension");
        data
    }

    /// Bytes of a Token-2022 mint carrying `PausableConfig` with `paused` as given.
    fn pausable_mint_bytes(paused: bool) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<Token2022MintState>(&[
            ExtensionType::Pausable,
        ])
        .expect("a fixed-length extension has a calculable mint length");
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022MintState>::unpack_uninitialized(&mut data)
                .expect("a zeroed buffer holds an uninitialized mint");
        state
            .init_extension::<PausableConfig>(true)
            .expect("the extension fits the calculated length")
            .paused = paused.into();
        state.base = Token2022MintState {
            decimals: 6,
            is_initialized: true,
            ..Default::default()
        };
        state.pack_base();
        state
            .init_account_type()
            .expect("the account type matches the extension");
        data
    }

    /// A withdrawal row for `mint` at `nonce`.
    fn withdrawal_for(mint: &Pubkey, nonce: i64) -> DbTransaction {
        make_db_transaction(
            9,
            &mint.to_string(),
            &Pubkey::new_unique().to_string(),
            Some(nonce),
            TransactionType::Withdrawal,
        )
    }

    // ── escrow allowlist gate ───────────────────────────────────────

    /// No escrow allowlist account means the escrow program would reject the
    /// release, so the row is parked rather than retried forever.
    #[tokio::test]
    async fn unsupported_mint_is_parked_without_stopping_the_loop() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut ps = processor_state_answering(&storage, absent_account_response());

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "one bad mint must not end the loop");
        let update = update.expect("row must be routed to ManualReview");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert!(update
            .error_message
            .expect("error_message must be set")
            .contains("unsupported withdrawal mint:"));
        assert!(builder.is_none(), "nothing may be dispatched");
    }

    /// An allowlisted mint passes the gate untouched, and passing records the
    /// slot it was seen at so a later missing mint reads as permanent.
    #[tokio::test]
    async fn allowlisted_mint_proceeds_and_records_the_existence_floor() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        let mut ps =
            processor_state_answering(&storage, allowed_mint_account_response(500, false, false));

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        assert!(update.is_none(), "a supported mint must not be quarantined");
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
        assert!(
            ps.mint_cache.has_existence_floor(&mint),
            "the gate must record what it proved"
        );
    }

    /// An account squatting the allowlist address carries no escrow permission,
    /// so presence alone must not open the gate.
    #[tokio::test]
    async fn foreign_owned_allowlist_account_is_rejected() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        let mut ps = processor_state_answering(&storage, bitmap_account_response(0));

        let (outcome, update, _) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        assert_eq!(
            update.expect("row must be parked").status,
            TransactionStatus::ManualReview,
            "only an escrow-owned account grants permission"
        );
    }

    /// A withdrawal-blocked mint's release is rejected on-chain, and that failure is
    /// permanent, so it would terminalize the row through remint. Parking keeps it
    /// re-armable once the admin re-opens the gate.
    #[tokio::test]
    async fn process_release_funds_withdrawals_blocked_mint_parks_rather_than_dispatching() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        let mut ps =
            processor_state_answering(&storage, allowed_mint_account_response(500, false, true));

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        let update = update.expect("row must be parked");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert!(update
            .error_message
            .expect("error_message must be set")
            .contains("withdrawals blocked for mint:"));
        assert!(
            builder.is_none(),
            "a release that cannot land is not dispatched"
        );
        assert!(
            !ps.mint_cache.has_existence_floor(&mint),
            "a blocked mint must not be cached as clear, or unblocking would need a restart"
        );
    }

    /// Blocking deposits must not stop a release, which is the whole point of the
    /// gates being independent.
    #[tokio::test]
    async fn process_release_funds_deposits_blocked_mint_still_dispatches() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        let mut ps =
            processor_state_answering(&storage, allowed_mint_account_response(500, true, false));

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        assert!(update.is_none(), "a deposit-blocked mint is still payable");
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// Answer one channel RPC `method` with `result`.
    fn mock_channel_reply(
        server: &mut mockito::ServerGuard,
        method: &str,
        result: serde_json::Value,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(format!(
                r#""method"\s*:\s*"{method}""#
            )))
            .with_status(200)
            .with_body(
                serde_json::json!({ "jsonrpc": "2.0", "id": 1, "result": result }).to_string(),
            )
            .create()
    }

    /// A channel restored without the indexer DB can lose a burn that a pending row still
    /// names, so a release goes out only while the channel holds its burn. A channel that
    /// cannot answer yet makes the row wait instead of failing the pipeline.
    #[tokio::test]
    async fn a_release_is_sent_only_while_the_channel_holds_its_burn() {
        let burn_slot: u64 = 1_000;
        let later_block = burn_slot + 5;
        let landed = serde_json::json!({
            "slot": burn_slot, "confirmations": null, "err": null,
            "status": { "Ok": null }, "confirmationStatus": "finalized"
        });
        let failed = serde_json::json!({
            "slot": burn_slot, "confirmations": null, "err": "AccountInUse",
            "status": { "Err": "AccountInUse" }, "confirmationStatus": "finalized"
        });
        let absent = serde_json::Value::Null;
        // (case, blocks from the burn slot, or None for an unreachable channel, burn status,
        //  first available block, want)
        type Case = (
            &'static str,
            Option<Vec<u64>>,
            serde_json::Value,
            u64,
            &'static str,
        );
        let cases: Vec<Case> = vec![
            (
                "burn on the channel",
                Some(vec![burn_slot]),
                landed,
                0,
                "sent",
            ),
            (
                "burn failed on the channel",
                Some(vec![burn_slot]),
                failed,
                0,
                "parked",
            ),
            (
                "burn missing past its slot",
                Some(vec![later_block]),
                absent.clone(),
                0,
                "parked",
            ),
            (
                "channel not at the burn slot yet",
                Some(vec![]),
                absent.clone(),
                0,
                "waiting",
            ),
            (
                "burn below the retained history",
                Some(vec![later_block]),
                absent.clone(),
                burn_slot + 1,
                "sent",
            ),
            ("channel unreachable", None, absent, 0, "waiting"),
        ];
        for (case, blocks, burn_status, first_available_block, want) in cases {
            let mint = Pubkey::new_unique();
            let mock = MockStorage::new();
            let storage = Arc::new(Storage::Mock(mock.clone()));
            insert_mint_row(&storage, &mint);
            let mut channel = mockito::Server::new_async().await;
            let _channel_replies = blocks.map(|blocks| {
                [
                    mock_channel_reply(&mut channel, "getBlocksWithLimit", serde_json::json!(blocks)),
                    mock_channel_reply(
                        &mut channel,
                        "getSignatureStatuses",
                        serde_json::json!({ "context": { "slot": later_block }, "value": [burn_status] }),
                    ),
                    mock_channel_reply(
                        &mut channel,
                        "getFirstAvailableBlock",
                        serde_json::json!(first_available_block),
                    ),
                ]
            });
            let mut ps = processor_state_answering(
                &storage,
                allowed_mint_account_response(500, true, false),
            );
            ps.consumed = Some(crate::operator::sender::ConsumedClaims::new(
                crate::operator::sender::ConsumedSetCache::with_entries(&[mint], vec![]),
                Arc::new(rpc_at(&channel.url())),
                true,
            ));
            let mut withdrawal = withdrawal_for(&mint, 5);
            withdrawal.signature = solana_sdk::signature::Signature::new_unique().to_string();
            withdrawal.slot = burn_slot as i64;

            let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage, withdrawal).await;

            assert!(outcome.is_ok(), "{case}: {outcome:?}");
            let row_status = mock.pending_transactions.lock().unwrap()[0].status;
            let parked = update.and_then(|parked| parked.error_message);
            let got = match (&builder, parked.as_deref(), row_status) {
                (Some(TransactionBuilder::ReleaseFunds(_)), None, _) => "sent",
                (None, Some(message), _) if message.starts_with("burn_not_on_channel") => "parked",
                (None, None, TransactionStatus::Pending) => "waiting",
                _ => "something else",
            };
            assert_eq!(
                got, want,
                "{case}: park message {parked:?}, row {row_status:?}"
            );
        }
    }

    /// A row whose earlier release attempt expired still waits for an unreachable channel.
    /// Left in `Processing`, recovery would requeue it until the cap parked it under the
    /// wrong label.
    #[tokio::test]
    async fn a_row_with_an_expired_release_attempt_waits_for_the_channel() {
        let expired_height: i64 = 100;
        let confirmed_height = 400;
        let mint = Pubkey::new_unique();
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        insert_mint_row(&storage, &mint);
        let mut withdrawal = withdrawal_for(&mint, 5);
        withdrawal.signature = solana_sdk::signature::Signature::new_unique().to_string();
        mock.release_signatures.lock().unwrap().insert(
            withdrawal.id,
            vec![crate::storage::common::models::StoredSig {
                signature: solana_sdk::signature::Signature::new_unique().to_string(),
                last_valid_block_height: expired_height,
                blockhash_slot: Some(8),
            }],
        );
        let mut target = std::collections::HashMap::new();
        target.insert(
            RpcRequest::GetAccountInfo,
            allowed_mint_account_response(500, true, false),
        );
        target.insert(
            RpcRequest::GetBlockHeight,
            serde_json::json!(confirmed_height),
        );
        target.insert(
            RpcRequest::GetSignatureStatuses,
            serde_json::json!({ "context": { "slot": 500 }, "value": [null] }),
        );
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(RpcClientWithRetry::new_mocked(target)),
            ),
            consumed: Some(crate::operator::sender::ConsumedClaims::new(
                crate::operator::sender::ConsumedSetCache::with_entries(&[mint], vec![]),
                Arc::new(unreachable_rpc()),
                true,
            )),
            confidential_keys: None,
        };

        let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage, withdrawal).await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(
            update.is_none(),
            "{:?}",
            update.and_then(|u| u.error_message)
        );
        assert!(
            builder.is_none(),
            "nothing is sent before the burn is checked"
        );
        let row = mock.pending_transactions.lock().unwrap()[0].clone();
        assert_eq!(
            row.status,
            TransactionStatus::Pending,
            "not left for recovery"
        );
        assert!(row.not_before.is_some_and(|at| at > Utc::now()));
        assert_eq!(
            metrics::OPERATOR_BURN_CHECK_WAITS
                .with_label_values(&[&mint.to_string()])
                .get(),
            1.0,
            "the wait is counted, so a stuck burn check can alert"
        );
    }

    /// Hook presence comes from the reviewed profile, never from a value this
    /// process resolved once and kept. A Token-2022 mint pinned without
    /// `TransferHook` must resolve no hook at all: the only account mocked here is
    /// the allowlist, so any attempt to read the mint or its validation account
    /// fails the run rather than passing quietly.
    #[tokio::test]
    async fn process_release_funds_pinned_hookless_mint_resolves_no_hook() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        let (mut ps, _server) =
            processor_state_for(&storage, &mint, allowed_mint_bytes_token_2022(0)).await;
        ps.mint_cache.record_existence_floor(&mint, 1);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(
            outcome.is_ok(),
            "no account beyond the allowlist may be read"
        );
        assert!(update.is_none(), "a hook-free mint is payable");
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// An admin blocks a mint while the operator is running, which is when they
    /// would actually do it. A mint this process has already served once must still
    /// stop: an earlier build cached the allowlist verdict for the process lifetime,
    /// so releases kept going out and the sender reminted the rows instead of
    /// parking them. Reintroducing any such short-circuit fails here.
    #[tokio::test]
    async fn process_release_funds_blocked_mint_parks_even_when_already_seen() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);

        // Deposits stay open, which also pins that the two gates are independent.
        let (mut ps, _server) =
            processor_state_for(&storage, &mint, allowed_mint_bytes(false, true, false)).await;
        // Stands in for a mint this process has already served.
        assume_mint_allowlisted(&mut ps, &mint);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "one blocked mint must not end the loop");
        let update = update.expect("row must be parked");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert!(update
            .error_message
            .expect("error_message must be set")
            .contains("withdrawals blocked for mint:"));
        assert!(
            builder.is_none(),
            "a release the program would reject is not dispatched"
        );
    }

    /// An admin blocked and then reopened the gate while the operator kept running.
    /// The floor recorded before the block is still satisfied by a backend that has
    /// not seen the reopen, and that backend answers with the gate blocked. Binding
    /// the read to the current tip instead keeps the row from parking on stale state.
    #[tokio::test]
    async fn a_reopened_gate_is_read_at_the_tip_not_the_existence_floor() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);

        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);
        let floor_slot = 100;
        let tip_slot = 1_000;

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, tip_slot);
        // A backend from before the reopen still has the gate blocked.
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, true, false),
            floor_slot,
        );
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, false, false),
            tip_slot,
        );

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(rpc_at(&server.url())),
            ),
            consumed: None,
            confidential_keys: None,
        };
        // Recorded when this process last served the mint, before the block.
        ps.mint_cache.record_existence_floor(&mint, floor_slot);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        assert!(
            update.is_none(),
            "a reopened gate must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// The tip comes from the same endpoint as the gate read, so a lagging backend
    /// can report its own old tip and then serve the gate as it was before the
    /// reopen. The escrow checkpoint already covers the indexed reopen, and nothing
    /// that backend says can lower it.
    #[tokio::test]
    async fn a_lagging_tip_is_overruled_by_the_escrow_checkpoint() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        let lagging_tip_slot = 900;
        let checkpoint_slot = 1_000;
        storage
            .update_committed_checkpoint(ProgramType::Escrow.as_label(), checkpoint_slot)
            .await
            .unwrap();

        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, lagging_tip_slot);
        // The lagging backend has not seen the reopen.
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, true, false),
            lagging_tip_slot,
        );
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, false, false),
            checkpoint_slot,
        );

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(rpc_at(&server.url())),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        assert!(
            update.is_none(),
            "a reopen the indexer has seen must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// Once a gate read has answered at a slot, no later read may answer below it,
    /// even when that read bailed. The old floor skipped the bail, which is how a
    /// block left it behind the reopen.
    #[tokio::test]
    async fn a_slot_already_seen_is_never_lowered() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);

        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);
        let seen_slot = 1_000;
        let lagging_tip_slot = 900;

        // Blocked for real when first read.
        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, seen_slot);
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, true, false),
            seen_slot,
        );

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(rpc_at(&server.url())),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let (_, first_update, _) =
            run_one_withdrawal(&mut ps, storage.clone(), withdrawal_for(&mint, 5)).await;
        assert!(
            first_update.is_some(),
            "the first withdrawal must park on the blocked gate"
        );

        // Reopened, but the next request lands on a backend that has not seen it.
        server.reset();
        mock_tip(&mut server, lagging_tip_slot);
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, true, false),
            lagging_tip_slot,
        );
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, false, false),
            seen_slot,
        );

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 6)).await;

        assert!(outcome.is_ok());
        assert!(
            update.is_none(),
            "a read below a slot already seen must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// The pause read is bound to the slot the gate read just answered at. A backend
    /// from before an unpause still satisfies the old floor and answers with the
    /// mint paused, so that slot has to come from the tip too.
    #[tokio::test]
    async fn an_unpaused_mint_is_read_at_the_tip_not_the_existence_floor() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);
        let allowed_mint = allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PAUSABLE);
        let floor_slot = 100;
        let tip_slot = 1_000;

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, tip_slot);
        // The gate is open on every backend, so only the pause read can park the row.
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint.clone(),
            floor_slot,
        );
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint,
            tip_slot,
        );
        // A backend from before the unpause still has the mint paused.
        mock_account_read_at_slot(
            &mut server,
            &mint,
            &spl_token_2022::id(),
            pausable_mint_bytes(true),
            floor_slot,
        );
        mock_account_read_at_slot(
            &mut server,
            &mint,
            &spl_token_2022::id(),
            pausable_mint_bytes(false),
            tip_slot,
        );

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(rpc_at(&server.url())),
            ),
            consumed: None,
            confidential_keys: None,
        };
        // Recorded when this process last served the mint, before the pause.
        ps.mint_cache.record_existence_floor(&mint, floor_slot);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok());
        assert!(
            update.is_none(),
            "an unpaused mint must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// The issuer froze and then thawed the escrow ATA while the operator kept
    /// running. A backend that has not seen the thaw still reports it frozen, so the
    /// ATA read has to carry the slot the gate read answered at. Only a read bound to
    /// that slot is answered here.
    #[tokio::test]
    async fn a_thawed_escrow_is_read_at_the_gate_slot() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);

        let release_funds_state = make_release_funds_state();
        let instance_pda = release_funds_state.instance_pda;
        let allowed_mint_pda = find_allowed_mint_pda(&instance_pda, &mint);
        let instance_ata =
            get_associated_token_address_with_program_id(&instance_pda, &mint, &spl_token::id());
        let gate_slot = 1_000;

        // Token account, 165-byte base layout: state at 108, 1 means Initialized.
        let mut thawed_ata = vec![0u8; 165];
        thawed_ata[108] = 1;

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, gate_slot);
        // Pinned with a freeze authority, which is what makes the pre-flight read
        // the escrow ATA.
        mock_account_read_at_slot(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, false, true),
            gate_slot,
        );
        mock_account_read_at_slot(
            &mut server,
            &instance_ata,
            &spl_token::id(),
            thawed_ata,
            gate_slot,
        );

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(rpc_at(&server.url())),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(
            outcome.is_ok(),
            "the escrow ATA read must carry the gate slot: {outcome:?}"
        );
        assert!(update.is_none(), "a thawed escrow must not park the row");
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// The escrow of a delegated mint was funded after a lagging backend's last slot. Its
    /// old balance must not park the row as drained, so the read carries the gate slot.
    #[tokio::test]
    async fn a_delegated_escrow_balance_is_read_at_the_gate_slot() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);
        // `processor_state_for` answers the gate read at this slot.
        let gate_slot = 500;
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PERMANENT_DELEGATE),
        )
        .await;
        assume_mint_allowlisted(&mut ps, &mint);
        let instance = ps.release_funds_state.as_ref().unwrap().instance_pda;
        let escrow_ata =
            get_associated_token_address_with_program_id(&instance, &mint, &spl_token_2022::id());
        // The lagging backend's view: nothing deposited yet.
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getTokenAccountBalance""#.into(),
            ))
            .with_body(
                r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":1},"value":{"amount":"0","decimals":6,"uiAmount":0.0,"uiAmountString":"0"}}}"#,
            )
            .create();
        mock_account_read_at_slot(
            &mut server,
            &escrow_ata,
            &spl_token_2022::id(),
            token_2022_account_bytes(5_000),
            gate_slot,
        );

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(
            update.is_none(),
            "a funded escrow must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// A backend that cannot answer at the tip refuses the gate read. That has to stay
    /// a transient error the row is requeued on, never a park, or a lagging backend
    /// strands the row again.
    #[tokio::test]
    async fn a_backend_behind_the_tip_leaves_the_row_transient() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        let txn = withdrawal_for(&mint, 5);
        let txn_id = txn.id;
        seed_processing_row(&storage, &txn);

        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, 1_000);
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getAccountInfo""#.into()),
                mockito::Matcher::Regex(allowed_mint_pda.to_string()),
            ]))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {
                        "code": -32016,
                        "message": "Minimum context slot has not been reached"
                    }
                })
                .to_string(),
            )
            .create();

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(rpc_at(&server.url())),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage.clone(), txn).await;

        assert!(
            matches!(outcome, Err(OperatorError::RpcError(_))),
            "a refused read must surface as transient, got {outcome:?}"
        );
        assert!(update.is_none(), "a refused read must not park the row");
        assert!(builder.is_none(), "nothing may be dispatched");
        assert_eq!(
            row_status(&storage, txn_id),
            Some(TransactionStatus::Pending),
            "the row must be requeued for another attempt"
        );
    }

    /// A backend a slot or two behind the bar refuses the gate read, and the next one
    /// answers. That skew has to clear inside the read, not restart the operator and
    /// spend one of the row's requeue attempts.
    #[tokio::test]
    async fn a_gate_read_refused_by_a_lagging_backend_is_retried() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);

        let release_funds_state = make_release_funds_state();
        let allowed_mint_pda = find_allowed_mint_pda(&release_funds_state.instance_pda, &mint);
        let tip_slot = 1_000;
        let allowed_mint = allowed_mint_bytes(false, false, false);

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, tip_slot);
        // The first backend has not reached the tip yet, the next one has.
        let gate_reads = Arc::new(AtomicUsize::new(0));
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getAccountInfo""#.into()),
                mockito::Matcher::Regex(allowed_mint_pda.to_string()),
            ]))
            .with_status(200)
            .with_body_from_request(move |_| {
                let reply = if gate_reads.fetch_add(1, Ordering::SeqCst) == 0 {
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "error": {
                            "code": -32016,
                            "message": "Minimum context slot has not been reached"
                        }
                    })
                } else {
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "context": {"slot": tip_slot},
                            "value": {
                                "owner": PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string(),
                                "lamports": 1_000_000u64,
                                "data": [STANDARD.encode(&allowed_mint), "base64"],
                                "executable": false,
                                "rentEpoch": 0
                            }
                        }
                    })
                };
                reply.to_string().into_bytes()
            })
            .create();

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(RpcClientWithRetry::with_retry_config(
                    server.url(),
                    crate::operator::RetryConfig {
                        max_attempts: 2,
                        base_delay: std::time::Duration::from_millis(1),
                        max_delay: std::time::Duration::from_millis(1),
                    },
                    solana_commitment_config::CommitmentConfig::confirmed(),
                )),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(
            outcome.is_ok(),
            "a refusal the next attempt clears must not restart the task: {outcome:?}"
        );
        assert!(
            update.is_none(),
            "a refusal the next attempt clears must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// A `freeze_authority` holder can freeze the pooled escrow ATA, stranding every
    /// depositor for that mint. Parking makes that visible instead of dispatching a
    /// release the token program is certain to reject.
    ///
    /// Needs two different accounts answered in one run — the allowlist account
    /// that pins the freeze authority, then the escrow ATA — which the canned
    /// single-response mock cannot do, so this one dispatches on the requested
    /// address.
    #[tokio::test]
    async fn process_release_funds_frozen_escrow_ata_parks() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);

        let release_funds_state = make_release_funds_state();
        let instance_pda = release_funds_state.instance_pda;
        let allowed_mint_pda = find_allowed_mint_pda(&instance_pda, &mint);
        let instance_ata =
            get_associated_token_address_with_program_id(&instance_pda, &mint, &spl_token::id());

        // Token account, 165-byte base layout: state at 108, 2 means Frozen.
        let mut ata_data = vec![0u8; 165];
        ata_data[108] = 2;

        let mut server = mockito::Server::new_async().await;
        mock_tip(&mut server, 1);
        // Pinned with a freeze authority, which is the only reason the pre-flight
        // reads the escrow ATA at all.
        let _allowlist_mock = mock_account_read(
            &mut server,
            &allowed_mint_pda,
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, false, true),
        );
        let _ata_mock = mock_account_read(
            &mut server,
            &instance_ata,
            &spl_token::id(),
            ata_data.clone(),
        );

        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(RpcClientWithRetry::with_retry_config(
                    server.url(),
                    Default::default(),
                    solana_commitment_config::CommitmentConfig::confirmed(),
                )),
            ),
            consumed: None,
            confidential_keys: None,
        };
        ps.mint_cache.record_existence_floor(&mint, 1);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "one frozen mint must not end the loop");
        let update = update.expect("row must be parked");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert!(update
            .error_message
            .expect("error_message must be set")
            .contains("escrow ATA frozen for mint:"));
        assert!(builder.is_none(), "nothing may be dispatched");
    }

    /// A Token-2022 mint is closed at zero supply, recreated as SPL and re-allowed
    /// while the operator keeps running. The next release must use SPL, not
    /// anything left over from the first withdrawal.
    #[tokio::test]
    async fn release_follows_a_recreated_mint_in_a_running_operator() {
        let mint = Pubkey::new_unique();
        let spl = spl_token::id();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));

        // First withdrawal runs against the Token-2022 profile.
        let (mut ps, mut server) =
            processor_state_for(&storage, &mint, allowed_mint_bytes_token_2022(0)).await;
        assume_mint_allowlisted(&mut ps, &mint);
        let instance_pda = ps.release_funds_state.as_ref().unwrap().instance_pda;

        let (_, _, first) =
            run_one_withdrawal(&mut ps, storage.clone(), withdrawal_for(&mint, 5)).await;
        let Some(TransactionBuilder::ReleaseFunds(first)) = first else {
            panic!("the first withdrawal must be dispatched");
        };
        assert_eq!(
            first.builder.instruction().accounts[9].pubkey,
            spl_token_2022::id()
        );

        // Recreated as SPL: the same AllowedMint account now pins the SPL program.
        server.reset();
        mock_tip(&mut server, 1);
        mock_account_read(
            &mut server,
            &find_allowed_mint_pda(&instance_pda, &mint),
            &PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
            allowed_mint_bytes(false, false, false),
        );

        let txn = withdrawal_for(&mint, 6);
        let recipient = Pubkey::from_str(&txn.recipient).unwrap();
        let (outcome, _, builder) = run_one_withdrawal(&mut ps, storage, txn).await;

        assert!(outcome.is_ok(), "the second withdrawal must not error");
        let Some(TransactionBuilder::ReleaseFunds(release)) = builder else {
            panic!("the second withdrawal must be dispatched");
        };
        // ReleaseFunds places user_ata, instance_ata and token_program at 7, 8, 9.
        let accounts = release.builder.instruction().accounts;
        assert_eq!(accounts[9].pubkey, spl);
        assert_eq!(
            accounts[8].pubkey,
            get_associated_token_address_with_program_id(&instance_pda, &mint, &spl)
        );
        assert_eq!(
            accounts[7].pubkey,
            get_associated_token_address_with_program_id(&recipient, &mint, &spl)
        );
    }

    /// The pre-flight reads the escrow ATA too, so it has to derive it from the same
    /// fresh profile. Only the SPL ATA is answered here: reading the one the stale
    /// Token-2022 view derives goes unanswered and fails the run.
    #[tokio::test]
    async fn frozen_check_reads_the_escrow_ata_of_the_allowed_mint_program() {
        let mint = Pubkey::new_unique();
        let spl = spl_token::id();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        // Pinned with a freeze authority, which is what makes the pre-flight read
        // the escrow ATA.
        let (mut ps, mut server) =
            processor_state_for(&storage, &mint, allowed_mint_bytes(false, false, true)).await;
        assume_mint_allowlisted(&mut ps, &mint);
        let instance_pda = ps.release_funds_state.as_ref().unwrap().instance_pda;
        let instance_ata = get_associated_token_address_with_program_id(&instance_pda, &mint, &spl);

        // Token account, 165-byte base layout: state at 108, 2 means Frozen.
        let mut ata_data = vec![0u8; 165];
        ata_data[108] = 2;
        let _ata_mock = mock_account_read(&mut server, &instance_ata, &spl, ata_data);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "the escrow ATA read must be answered");
        let update = update.expect("row must be parked");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert!(update
            .error_message
            .expect("error_message must be set")
            .contains("escrow ATA frozen for mint:"));
        assert!(builder.is_none(), "nothing may be dispatched");
    }

    /// An allowlist account whose layout this operator cannot decode parks the row
    /// instead of raising a transient the task would restart on forever.
    #[tokio::test]
    async fn process_release_funds_undecodable_allowlist_account_parks() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_mint_row(&storage, &mint);
        // Escrow-owned at the right address, but too short to be an AllowedMint.
        let truncated = serde_json::json!({
            "context": {"slot": 500},
            "value": {
                "owner": PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string(),
                "lamports": 1_000_000u64,
                "data": [STANDARD.encode([2u8, 255u8]), "base64"],
                "executable": false,
                "rentEpoch": 0
            }
        });
        let mut ps = processor_state_answering(&storage, truncated);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "a bad account must not end the loop");
        assert_eq!(
            update.expect("row must be parked").status,
            TransactionStatus::ManualReview
        );
        assert!(builder.is_none(), "nothing may be dispatched");
    }

    /// A release into an account that turned off non-confidential credits fails
    /// on-chain after the operator has paid for it, so the row parks unsent.
    #[tokio::test]
    async fn a_destination_that_refuses_non_confidential_credits_parks_the_row() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_CONFIDENTIAL_TRANSFER),
        )
        .await;
        let txn = withdrawal_for(&mint, 5);
        let recipient_ata = get_associated_token_address_with_program_id(
            &Pubkey::from_str(&txn.recipient).unwrap(),
            &mint,
            &spl_token_2022::id(),
        );
        let _destination = mock_account_read(
            &mut server,
            &recipient_ata,
            &spl_token_2022::id(),
            confidential_account_bytes(false),
        );
        assume_mint_allowlisted(&mut ps, &mint);

        let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage, txn).await;

        assert!(
            outcome.is_ok(),
            "a refusing destination must not end the loop"
        );
        let update = update.expect("row must be parked");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        let msg = update.error_message.expect("error_message must be set");
        assert!(
            msg.contains("refuses non-confidential credits"),
            "unexpected error_message: {msg}"
        );
        assert!(builder.is_none(), "no release may be dispatched");
    }

    /// The same confidential-transfer mint releases normally when the destination
    /// still takes ordinary credits.
    #[tokio::test]
    async fn a_destination_accepting_non_confidential_credits_is_released() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_CONFIDENTIAL_TRANSFER),
        )
        .await;
        let txn = withdrawal_for(&mint, 5);
        let recipient_ata = get_associated_token_address_with_program_id(
            &Pubkey::from_str(&txn.recipient).unwrap(),
            &mint,
            &spl_token_2022::id(),
        );
        let _destination = mock_account_read(
            &mut server,
            &recipient_ata,
            &spl_token_2022::id(),
            confidential_account_bytes(true),
        );
        // A public release on a confidential mint also reads the escrow's public balance.
        let instance = ps.release_funds_state.as_ref().unwrap().instance_pda;
        let escrow_ata =
            get_associated_token_address_with_program_id(&instance, &mint, &spl_token_2022::id());
        let _escrow = mock_account_read(
            &mut server,
            &escrow_ata,
            &spl_token_2022::id(),
            confidential_preflight::create_mock_token_2022_account_data(),
        );
        assume_mint_allowlisted(&mut ps, &mint);

        let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage, txn).await;

        assert!(outcome.is_ok());
        assert!(update.is_none(), "the row must not be parked");
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the release must be dispatched"
        );
    }

    /// The recipient turned ordinary credits back on after a lagging backend's last slot.
    /// Its old flag must not park the row, so the read carries the gate slot.
    #[tokio::test]
    async fn a_destination_credit_flag_is_read_at_the_gate_slot() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);
        // `processor_state_for` answers the gate read at this slot.
        let gate_slot = 500;
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_CONFIDENTIAL_TRANSFER),
        )
        .await;
        let txn = withdrawal_for(&mint, 5);
        let recipient_ata = get_associated_token_address_with_program_id(
            &Pubkey::from_str(&txn.recipient).unwrap(),
            &mint,
            &spl_token_2022::id(),
        );
        // The first mock that matches answers: a read bound to the gate slot gets the
        // current state, any other read gets the lagging backend.
        mock_account_read_at_slot(
            &mut server,
            &recipient_ata,
            &spl_token_2022::id(),
            confidential_account_bytes(true),
            gate_slot,
        );
        mock_account_read(
            &mut server,
            &recipient_ata,
            &spl_token_2022::id(),
            confidential_account_bytes(false),
        );
        mock_escrow_balance(&mut server, &ps, &mint, 5_000);
        assume_mint_allowlisted(&mut ps, &mint);

        let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage, txn).await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(
            update.is_none(),
            "an accepting destination must not park the row: {:?}",
            update.and_then(|parked| parked.error_message)
        );
        assert!(
            matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
            "the withdrawal must be dispatched"
        );
    }

    /// A mint proved to exist but absent from the target chain was closed, not
    /// merely unseen, so the row is parked instead of restarting the operator.
    #[tokio::test]
    async fn a_mint_absent_from_the_target_chain_parks_the_row() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        // Pausable is pinned, so the pre-flight reads the mint to check the live
        // paused flag — and that read is the one that must find nothing.
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PAUSABLE),
        )
        .await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(mint.to_string()))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {"context": {"slot": 500}, "value": null}
                })
                .to_string(),
            )
            .create();
        assume_mint_allowlisted(&mut ps, &mint);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "a missing mint must not exit the task");
        let msg = update
            .expect("row must be parked")
            .error_message
            .expect("error_message must be set");
        assert!(
            msg.contains("withdrawal mint absent on target chain")
                && msg.contains(&mint.to_string()),
            "unexpected error_message: {msg}"
        );
        assert!(builder.is_none(), "no builder may be dispatched");
    }

    /// The profile pins Pausable but the live mint no longer carries the
    /// extension, which is what a recreate looks like. No release can be built
    /// for it, so the row parks instead of raising a transient the supervisor
    /// would restart on forever.
    #[tokio::test]
    async fn a_mint_that_lost_a_pinned_extension_parks_the_row() {
        let mint = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);

        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PAUSABLE),
        )
        .await;

        // A base Token-2022 mint: parses fine, carries no extensions at all.
        let mut mint_bytes = vec![0u8; Token2022MintState::LEN];
        Token2022MintState::pack_into_slice(
            &Token2022MintState {
                mint_authority: COption::None,
                supply: 1_000_000,
                decimals: 6,
                is_initialized: true,
                freeze_authority: COption::None,
            },
            &mut mint_bytes,
        );

        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(mint.to_string()))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "context": {"slot": 500},
                        "value": {
                            "owner": spl_token_2022::id().to_string(),
                            "lamports": 1_000_000u64,
                            "data": [STANDARD.encode(&mint_bytes), "base64"],
                            "executable": false,
                            "rentEpoch": 0
                        }
                    }
                })
                .to_string(),
            )
            .create();
        assume_mint_allowlisted(&mut ps, &mint);

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "a drifted mint must not exit the task");
        let msg = update
            .expect("row must be parked")
            .error_message
            .expect("error_message must be set");
        assert!(
            msg.contains("no longer matches its reviewed profile")
                && msg.contains(&mint.to_string()),
            "unexpected error_message: {msg}"
        );
        assert!(builder.is_none(), "no builder may be dispatched");
    }

    /// The remint reverses a burn on the private channel, so it must credit the
    /// account that was debited (`initiator`), not the withdrawal's Solana
    /// destination (`recipient`). The release carries whitelist entries for both,
    /// which only the program checks once an instance whitelists withdrawals, so
    /// a swap would pass every test that runs with it off.
    #[tokio::test]
    async fn build_release_funds_remints_to_initiator_not_destination() {
        let mint_pubkey = Pubkey::new_unique();
        let initiator = Pubkey::new_unique();
        let destination = Pubkey::new_unique();

        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let allowed_mint = AllowedMint::from_bytes(&allowed_mint_bytes(false, false, false))
            .expect("the SPL allowlist bytes decode");

        let release_funds_state = make_release_funds_state();
        let instance_pda = release_funds_state.instance_pda;

        let processor_state = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(release_funds_state),
            mint_cache: crate::operator::MintCache::new(storage),
            consumed: None,
            confidential_keys: None,
        };

        let mut txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &destination.to_string(),
            Some(3),
            TransactionType::Withdrawal,
        );
        txn.initiator = initiator.to_string();

        let builder = build_release_funds(&processor_state, &txn, &allowed_mint)
            .expect("a valid withdrawal row must build");
        let TransactionBuilder::ReleaseFunds(release) = builder else {
            panic!("a withdrawal must build a ReleaseFunds builder");
        };

        // Accounts 14 and 15 are user_allowed_wallet_pda and withdrawer_allowed_wallet_pda,
        // after memo_program. The withdrawer argument follows discriminator (1),
        // amount (8), user (32) and transaction_nonce (8).
        const WITHDRAWER_DATA_OFFSET: usize = 49;
        let instruction = release.builder.instruction();
        assert_eq!(
            instruction.accounts[14].pubkey,
            find_allowed_wallet_pda(&instance_pda, &destination),
            "the destination slot must carry the destination's whitelist entry"
        );
        assert_eq!(
            instruction.accounts[15].pubkey,
            find_allowed_wallet_pda(&instance_pda, &initiator),
            "the withdrawer slot must carry the initiator's whitelist entry"
        );
        assert_eq!(
            &instruction.data[WITHDRAWER_DATA_OFFSET..WITHDRAWER_DATA_OFFSET + 32],
            initiator.as_ref(),
            "the release must name the initiator as its withdrawer"
        );

        let remint = release
            .remint_info
            .expect("a withdrawal must carry remint info");

        assert_eq!(remint.user, initiator);
        assert_ne!(remint.user, destination);
        assert_eq!(
            remint.user_ata,
            get_associated_token_address_with_program_id(
                &initiator,
                &mint_pubkey,
                &spl_token_2022::id()
            ),
            "remint must mint into the initiator's private channel ATA"
        );
    }

    /// The remint's memo has to outlive a resync too, so the withdrawal carries the
    /// durable id of its source event rather than the row id the wipe renumbers.
    #[tokio::test]
    async fn build_release_funds_carries_the_durable_source_event_id() {
        let mint_pubkey = Pubkey::new_unique();

        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let allowed_mint = AllowedMint::from_bytes(&allowed_mint_bytes(false, false, false))
            .expect("the SPL allowlist bytes decode");

        let processor_state = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage),
            consumed: None,
            confidential_keys: None,
        };

        let mut txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &Pubkey::new_unique().to_string(),
            Some(3),
            TransactionType::Withdrawal,
        );
        txn.signature = "withdrawal-source-signature".to_string();
        txn.instruction_index = 4;
        txn.inner_index = Some(2);

        let builder = build_release_funds(&processor_state, &txn, &allowed_mint)
            .expect("a valid withdrawal row must build");
        let TransactionBuilder::ReleaseFunds(release) = builder else {
            panic!("a withdrawal must build a ReleaseFunds builder");
        };
        let remint = release
            .remint_info
            .expect("a withdrawal must carry remint info");

        let mut rebuilt = txn.clone();
        rebuilt.id = 4242;
        assert_eq!(remint.source_event_id, SourceEventId::from_row(&rebuilt));
    }

    #[tokio::test]
    async fn process_release_funds_missing_state_errors() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };
        let (_tx, rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, _sender_rx) = mpsc::channel(1);
        let (storage_tx, _storage_rx) = mpsc::channel(1);

        let result = process_release_funds(
            &mut ps,
            rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(
            matches!(result, Err(crate::error::OperatorError::MissingBuilder)),
            "expected MissingBuilder, got: {:?}",
            result
        );
    }

    /// A valid withdrawal transaction is enriched with PDAs and ATA addresses then forwarded
    /// to the sender channel as a ReleaseFunds builder.
    #[tokio::test]
    async fn process_release_funds_sends_transaction_builder() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(allowlist_only_rpc()),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();
        {
            let mock_storage = match storage.as_ref() {
                Storage::Mock(m) => m,
                _ => unreachable!(),
            };
            mock_storage.mints.lock().unwrap().insert(
                mint_pubkey.to_string(),
                crate::storage::common::models::DbMint {
                    withdrawals_blocked: false,
                    withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                    allow_mint_slot: 0,
                    min_withdraw_amount: TokenAmount(0),
                    confidential_only: false,
                    mint_address: mint_pubkey.to_string(),
                    decimals: 6,
                    token_program: spl_token::id().to_string(),
                    created_at: chrono::Utc::now(),
                    status: "allowed".to_string(),
                },
            );
        }

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, _storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &recipient.to_string(),
            Some(5),
            crate::storage::common::models::TransactionType::Withdrawal,
        );

        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        let msg = sender_rx.recv().await.unwrap();
        let TransactionBuilder::ReleaseFunds(b) = msg else {
            panic!("expected ReleaseFunds, got a different variant");
        };
        assert_eq!(b.nonce, 5);
        assert_eq!(b.transaction_id, 1);
        assert_eq!(b.trace_id, "trace-1");
    }

    /// A boundary nonce is an ordinary withdrawal here. Rotation is driven from
    /// the bitmap's own state elsewhere, so coupling it back to one row would
    /// reintroduce a single point of failure for every withdrawal after it.
    #[tokio::test]
    async fn boundary_nonce_dispatches_only_the_release() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));

        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();

        // Two accounts in one run — the allowlist read, then the bitmap the
        // rotation check reads — so the mock has to dispatch on address.
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint_pubkey,
            allowed_mint_bytes(false, false, false),
        )
        .await;
        // On-chain tree index 0 < boundary target 1, so the rotation must fire.
        let bitmap_pda = ps
            .release_funds_state
            .as_ref()
            .expect("release state")
            .withdrawal_bitmap_pda;
        mock_account_read(
            &mut server,
            &bitmap_pda,
            &Pubkey::new_unique(),
            bitmap_account_bytes(0, &[], 255),
        );
        {
            let mock_storage = match storage.as_ref() {
                Storage::Mock(m) => m,
                _ => unreachable!(),
            };
            mock_storage.mints.lock().unwrap().insert(
                mint_pubkey.to_string(),
                crate::storage::common::models::DbMint {
                    withdrawals_blocked: false,
                    withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                    allow_mint_slot: 0,
                    min_withdraw_amount: TokenAmount(0),
                    confidential_only: false,
                    mint_address: mint_pubkey.to_string(),
                    decimals: 6,
                    token_program: spl_token::id().to_string(),
                    created_at: chrono::Utc::now(),
                    status: "allowed".to_string(),
                },
            );
        }

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, _storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &recipient.to_string(),
            Some(NONCES_PER_GENERATION as i64),
            crate::storage::common::models::TransactionType::Withdrawal,
        );

        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        let msg = sender_rx.recv().await.unwrap();
        let TransactionBuilder::ReleaseFunds(b) = msg else {
            panic!("a boundary nonce must dispatch its release and nothing else");
        };
        assert_eq!(b.nonce, NONCES_PER_GENERATION);
        assert_eq!(b.transaction_id, 1);

        assert!(
            sender_rx.try_recv().is_err(),
            "the processor must not dispatch a rotation"
        );
    }

    /// A boundary nonce that bails its pre-flight is quarantined like any other
    /// row and dispatches nothing at all. Nothing here is owed to the bitmap, so
    /// the row's fate cannot decide whether a later generation ever opens.
    #[tokio::test]
    async fn boundary_row_preflight_bail_dispatches_nothing() {
        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();

        let mock = MockStorage::new();
        mock.mints.lock().unwrap().insert(
            mint_pubkey.to_string(),
            DbMint {
                withdrawals_blocked: false,
                withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                allow_mint_slot: 0,
                min_withdraw_amount: TokenAmount(0),
                confidential_only: false,
                mint_address: mint_pubkey.to_string(),
                decimals: 6,
                token_program: spl_token_2022::id().to_string(),
                created_at: chrono::Utc::now(),
                status: "allowed".to_string(),
            },
        );
        let storage = Arc::new(Storage::Mock(mock));

        // The permanent delegate is pinned in the reviewed profile, which is what
        // makes the pre-flight check the escrow balance at all.
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint_pubkey,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PERMANENT_DELEGATE),
        )
        .await;
        // Escrow balance 500 is short of the 1000 the withdrawal needs.
        mock_escrow_balance(&mut server, &ps, &mint_pubkey, 500);

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &recipient.to_string(),
            Some(NONCES_PER_GENERATION as i64),
            TransactionType::Withdrawal,
        );
        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await
        .unwrap();

        assert!(
            sender_rx.try_recv().is_err(),
            "a bailed row must dispatch nothing, not even on a boundary nonce"
        );

        // The boundary row is quarantined to ManualReview.
        let update = storage_rx.try_recv().expect("ManualReview update expected");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert!(update
            .error_message
            .expect("error_message must be set")
            .contains("insufficient escrow balance"));
    }

    /// A mint field that cannot be parsed as a Pubkey halts the pipeline.
    /// The poison row is marked ManualReview and subsequent active withdrawals
    /// are quarantined. A boundary nonce is no exception: nothing it could have
    /// dispatched is load-bearing for the bitmap any more.
    #[tokio::test]
    async fn process_release_funds_invalid_mint_quarantines_and_halts() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            "not_a_valid_pubkey",
            &Pubkey::new_unique().to_string(),
            Some(1),
            crate::storage::common::models::TransactionType::Withdrawal,
        );

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        // Task must NOT crash on a poison row.
        assert!(
            result.is_ok(),
            "expected Ok on quarantine, got: {:?}",
            result
        );

        // A ManualReview status update was sent for the poison row.
        let update = storage_rx.recv().await.expect("quarantine update sent");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert_eq!(update.transaction_id, 1);

        // Sender must not have received anything — rotation is no longer
        // part of the quarantine path.
        assert!(
            sender_rx.try_recv().is_err(),
            "unexpected message on sender channel"
        );
    }

    // ── transient rescue before the sender handoff ──────────────────

    /// Seed `mock` with `txn` as a Processing row, which is the state the
    /// fetcher leaves behind when it hands a row to the processor.
    fn seed_processing_row(storage: &Arc<Storage>, txn: &DbTransaction) {
        let Storage::Mock(ref mock) = **storage else {
            unreachable!("test helper expects Storage::Mock");
        };
        mock.pending_transactions.lock().unwrap().push(txn.clone());
    }

    fn row_status(storage: &Arc<Storage>, id: i64) -> Option<TransactionStatus> {
        let Storage::Mock(ref mock) = **storage else {
            unreachable!("test helper expects Storage::Mock");
        };
        let rows = mock.pending_transactions.lock().unwrap();
        rows.iter().find(|txn| txn.id == id).map(|txn| txn.status)
    }

    /// A transient error stops the loop before anything reaches the sender, so
    /// neither the head row nor the rows the fetcher already handed over were
    /// broadcast. Leaving them Processing strands them until the recovery sweep
    /// ages them out; requeueing hands them straight back to the fetcher.
    #[tokio::test]
    async fn transient_error_requeues_the_head_and_the_buffered_rows() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        // No RPC, so the allowlist read fails as transient.
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(2);
        let (sender_tx, _sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let mint = Pubkey::new_unique().to_string();
        for id in [1, 2] {
            let txn = make_db_transaction(
                id,
                &mint,
                &Pubkey::new_unique().to_string(),
                Some(id),
                TransactionType::Withdrawal,
            );
            seed_processing_row(&storage, &txn);
            fetcher_tx.send(txn).await.unwrap();
        }
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            ProgramType::Withdraw,
        )
        .await;

        assert!(result.is_err(), "a transient error still restarts the task");
        assert_eq!(
            row_status(&storage, 1),
            Some(TransactionStatus::Pending),
            "the head row never reached the sender and must be re-claimable"
        );
        assert_eq!(
            row_status(&storage, 2),
            Some(TransactionStatus::Pending),
            "a buffered row was never even looked at"
        );
        assert!(
            storage_rx.try_recv().is_err(),
            "a transient error is not a terminal verdict on any row"
        );
    }

    /// A Token-2022 mint whose `TransferHook` points at `hook_program`.
    fn transfer_hook_mint_bytes(hook_program: &Pubkey) -> Vec<u8> {
        use spl_token_2022::extension::transfer_hook::TransferHook;
        let len = ExtensionType::try_calculate_account_len::<Token2022MintState>(&[
            ExtensionType::TransferHook,
        ])
        .expect("a fixed-length extension has a calculable mint length");
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<Token2022MintState>::unpack_uninitialized(&mut data)
                .expect("a zeroed buffer holds an uninitialized mint");
        state
            .init_extension::<TransferHook>(true)
            .expect("the extension fits the calculated length")
            .program_id = Some(*hook_program).try_into().unwrap();
        state.base = Token2022MintState {
            decimals: 6,
            is_initialized: true,
            ..Default::default()
        };
        state.pack_base();
        state
            .init_account_type()
            .expect("the account type matches the extension");
        data
    }

    /// A hook validation account the node can only answer below the gate slot is lag,
    /// not a missing account: the row takes the transient route (requeued, task
    /// restarted), and once out of requeues it parks with a reason naming freshness.
    #[tokio::test]
    async fn hook_freshness_error_takes_the_transient_route() {
        for attempts in [0, MAX_RECOVERY_REQUEUE_ATTEMPTS] {
            let mint = Pubkey::new_unique();
            let hook_program = Pubkey::new_unique();
            let storage = Arc::new(Storage::Mock(MockStorage::new()));
            insert_token_2022_mint_row(&storage, &mint);
            let hook_bit = 1u64 << EXTENSION_BIT_TRANSFER_HOOK;
            let (mut ps, mut server) =
                processor_state_for(&storage, &mint, allowed_mint_bytes_token_2022(hook_bit)).await;
            mock_account_read(
                &mut server,
                &mint,
                &spl_token_2022::id(),
                transfer_hook_mint_bytes(&hook_program),
            );
            let validation_pda =
                spl_transfer_hook_interface::get_extra_account_metas_address(&mint, &hook_program);
            // The allowlist answered at 500; this node only knows slot 400.
            server
                .mock("POST", "/")
                .match_body(mockito::Matcher::Regex(validation_pda.to_string()))
                .with_status(200)
                .with_body(
                    r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":400},"value":null}}"#,
                )
                .create();
            let mut txn = withdrawal_for(&mint, 5);
            txn.recovery_requeue_attempts = attempts;
            let misses = metrics::OPERATOR_TRANSACTION_ERRORS
                .with_label_values(&["withdraw", "hook_freshness_unproven"]);
            let misses_before = misses.get();

            let (outcome, update, builder) =
                run_one_withdrawal(&mut ps, storage.clone(), txn).await;

            assert!(misses.get() > misses_before, "the miss is counted");
            let err = outcome.expect_err("lag restarts the task");
            assert!(err.to_string().contains("freshness"), "{err}");
            assert!(builder.is_none(), "nothing reaches the sender");
            if attempts == 0 {
                assert!(update.is_none(), "no terminal verdict on lag");
                assert_eq!(row_status(&storage, 9), Some(TransactionStatus::Pending));
            } else {
                let update = update.expect("out of requeues");
                assert_eq!(update.status, TransactionStatus::ManualReview);
                assert!(
                    update
                        .error_message
                        .as_deref()
                        .is_some_and(|message| message.contains("freshness")),
                    "{update:?}"
                );
            }
        }
    }

    /// A hook mint with no validation account is released with the hook program as its
    /// only trailing account, which Token-2022 runs with the base accounts alone, rather
    /// than the row being retried or parked.
    #[tokio::test]
    async fn base_only_hook_withdrawal_is_released_with_the_hook_program() {
        let mint = Pubkey::new_unique();
        let hook_program = Pubkey::new_unique();
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        insert_token_2022_mint_row(&storage, &mint);
        let hook_bit = 1u64 << EXTENSION_BIT_TRANSFER_HOOK;
        let (mut ps, mut server) =
            processor_state_for(&storage, &mint, allowed_mint_bytes_token_2022(hook_bit)).await;
        mock_account_read(
            &mut server,
            &mint,
            &spl_token_2022::id(),
            transfer_hook_mint_bytes(&hook_program),
        );
        let validation_pda =
            spl_transfer_hook_interface::get_extra_account_metas_address(&mint, &hook_program);
        // Absent at the slot the allowlist answered at, from a node whose tip is live.
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(validation_pda.to_string()))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":500},"value":null}}"#)
            .create();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getBlockTime""#.into(),
            ))
            .with_status(200)
            .with_body(
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": Utc::now().timestamp()})
                    .to_string(),
            )
            .create();

        let (outcome, update, builder) =
            run_one_withdrawal(&mut ps, storage, withdrawal_for(&mint, 5)).await;

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(update.is_none(), "a base-only hook is payable");
        let Some(TransactionBuilder::ReleaseFunds(release)) = builder else {
            panic!("the withdrawal must be dispatched");
        };
        let accounts = release.builder.instruction().accounts;
        assert_eq!(
            accounts.last(),
            Some(&AccountMeta::new_readonly(hook_program, false))
        );
        assert!(accounts.iter().all(|meta| meta.pubkey != validation_pda));
    }

    /// A v1 release holds the program's cap of hook accounts whoever pays and wherever it
    /// goes, so only the cap parks a release.
    #[tokio::test]
    async fn a_hook_release_parks_only_past_the_program_cap() {
        // (hook accounts, to the withdrawer's own wallet, operator key is the fee payer's, released)
        let cases = [
            (MAX_HOOK_EXTRAS, false, false, true),
            (MAX_HOOK_EXTRAS, true, false, true),
            (MAX_HOOK_EXTRAS, false, true, true),
            (MAX_HOOK_EXTRAS + 1, false, false, false),
        ];

        for (hook_accounts, to_own_wallet, shared_key, released) in cases {
            // The entries plus the hook program and the validation account.
            let entry_count = hook_accounts - 2;
            let mint = Pubkey::new_unique();
            let hook_program = Pubkey::new_unique();
            let storage = Arc::new(Storage::Mock(MockStorage::new()));
            insert_token_2022_mint_row(&storage, &mint);
            let hook_bit = 1u64 << EXTENSION_BIT_TRANSFER_HOOK;
            let (mut ps, mut server) =
                processor_state_for(&storage, &mint, allowed_mint_bytes_token_2022(hook_bit)).await;
            mock_account_read(
                &mut server,
                &mint,
                &spl_token_2022::id(),
                transfer_hook_mint_bytes(&hook_program),
            );

            if shared_key {
                ps.admin_pubkey = ps
                    .release_funds_state
                    .as_ref()
                    .expect("the release state is set")
                    .operator_pubkey;
            }

            let entry_addresses: Vec<Pubkey> =
                (0..entry_count).map(|_| Pubkey::new_unique()).collect();
            let entries: Vec<ExtraAccountMeta> = entry_addresses
                .iter()
                .map(|address| {
                    ExtraAccountMeta::new_with_pubkey(address, false, false)
                        .expect("a literal entry is valid")
                })
                .collect();
            let mut validation_data =
                vec![0u8; ExtraAccountMetaList::size_of(entries.len()).expect("the list sizes")];
            ExtraAccountMetaList::init::<ExecuteInstruction>(&mut validation_data, &entries)
                .expect("the list fits its sized buffer");
            let validation_pda =
                spl_transfer_hook_interface::get_extra_account_metas_address(&mint, &hook_program);
            mock_account_read(&mut server, &validation_pda, &hook_program, validation_data);

            let mut txn = withdrawal_for(&mint, 5);
            if to_own_wallet {
                txn.recipient = txn.initiator.clone();
            }

            // The resolver reads the transfer's accounts and every entry; none need exist.
            let instance_pda = ps
                .release_funds_state
                .as_ref()
                .expect("the release state is set")
                .instance_pda;
            let recipient = Pubkey::from_str(&txn.recipient).expect("the recipient is a pubkey");
            let token_program = spl_token_2022::id();
            let transfer_accounts = [
                get_associated_token_address_with_program_id(&instance_pda, &mint, &token_program),
                get_associated_token_address_with_program_id(&recipient, &mint, &token_program),
                instance_pda,
            ];
            for address in transfer_accounts.iter().chain(&entry_addresses) {
                server
                    .mock("POST", "/")
                    .match_body(mockito::Matcher::Regex(address.to_string()))
                    .with_status(200)
                    .with_body(
                        r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":500},"value":null}}"#,
                    )
                    .create();
            }

            let (outcome, update, builder) = run_one_withdrawal(&mut ps, storage, txn).await;

            let case = format!(
                "hook_accounts={hook_accounts} to_own_wallet={to_own_wallet} shared_key={shared_key}"
            );
            assert!(outcome.is_ok(), "{case}: {outcome:?}");
            if released {
                assert!(update.is_none(), "{case}: {update:?}");
                assert!(
                    matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))),
                    "{case}: the withdrawal must be dispatched"
                );
            } else {
                let update = update.expect("a release past the cap parks");
                assert_eq!(update.status, TransactionStatus::ManualReview, "{case}");
                assert!(
                    update
                        .error_message
                        .as_deref()
                        .is_some_and(|message| message.contains("exceed the per-transfer cap")),
                    "{case}: {update:?}"
                );
                assert!(builder.is_none(), "{case}: nothing reaches the sender");
            }
        }
    }

    /// The rescue is capped on the durable counter the fetched row carries, so
    /// an error only looking transient cannot loop the operator forever.
    #[tokio::test]
    async fn a_head_row_out_of_requeues_is_quarantined_instead() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, _sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let mut txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(1),
            TransactionType::Withdrawal,
        );
        txn.recovery_requeue_attempts = MAX_RECOVERY_REQUEUE_ATTEMPTS;
        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            ProgramType::Withdraw,
        )
        .await;

        assert!(result.is_err());
        let update = storage_rx
            .try_recv()
            .expect("a row out of requeues must be escalated");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert_eq!(update.transaction_id, 1);
        // The runbook needs both phrases to route this to the nothing-broadcast path.
        let message = update.error_message.expect("escalation carries a message");
        assert!(message.contains(PREBROADCAST_CAP_REACHED), "{message}");
        assert!(message.contains("never handed to the sender"), "{message}");
    }

    /// A valid deposit transaction is wrapped as a Mint builder with the correct ATA and
    /// idempotency memo, then forwarded to the sender channel.
    #[tokio::test]
    async fn process_deposit_funds_sends_mint_builder() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let admin = Pubkey::new_unique();
        let allow_mint_slot = 42u64;
        let min_withdraw_amount = 2_468_024u64;
        let mut ps = ProcessorState {
            admin_pubkey: admin,
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();
        insert_mint_row(&storage, &mint_pubkey);
        {
            let mut mints = mock.mints.lock().unwrap();
            let mint_row = mints.get_mut(&mint_pubkey.to_string()).unwrap();
            mint_row.allow_mint_slot = allow_mint_slot as i64;
            mint_row.min_withdraw_amount = TokenAmount(min_withdraw_amount);
            mint_row.confidential_only = true;
        }

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, _storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &recipient.to_string(),
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );

        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(result.is_ok());

        let msg = sender_rx.recv().await.unwrap();
        let TransactionBuilder::Mint(b) = msg else {
            panic!("expected Mint, got a different variant");
        };
        assert_eq!(b.txn_id, 1);
        assert_eq!(b.trace_id, "trace-1");

        // The deposit writes the withdraw config: the fee, minimum, flag and their
        // AllowMint slot from the mints row, and the operator admin as treasury.
        // Data is [discriminator][fee u64 LE][allow_mint_slot u64 LE][treasury]
        // [min_withdraw_amount u64 LE][confidential_only u8].
        let instructions = b.builder.instructions().unwrap();
        let set_withdraw_config = &instructions[1];
        assert_eq!(
            set_withdraw_config.program_id,
            PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID
        );
        assert_eq!(
            &set_withdraw_config.data[1..9],
            &TEST_WITHDRAW_FEE.to_le_bytes()
        );
        assert_eq!(
            &set_withdraw_config.data[9..17],
            &allow_mint_slot.to_le_bytes()
        );
        assert_eq!(&set_withdraw_config.data[17..49], admin.as_ref());
        assert_eq!(
            &set_withdraw_config.data[49..57],
            &min_withdraw_amount.to_le_bytes()
        );
        assert_eq!(set_withdraw_config.data[57], 1);
    }

    /// The deposit mint's on-chain memo must key on the event's chain coordinates,
    /// not on the local row id. A resync renumbers rows, so a serial-id memo stops
    /// matching the rebuilt row and the same deposit is minted a second time.
    #[tokio::test]
    async fn deposit_mint_memo_carries_the_durable_source_event_id() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();
        insert_mint_row(&storage, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, _storage_rx) = mpsc::channel(10);

        let mut txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &recipient.to_string(),
            None,
            TransactionType::Deposit,
        );
        txn.signature = "deposit-source-signature".to_string();
        txn.instruction_index = 2;
        txn.inner_index = Some(1);

        fetcher_tx.send(txn.clone()).await.unwrap();
        drop(fetcher_tx);

        process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await
        .expect("a valid deposit row must process");

        let TransactionBuilder::Mint(b) = sender_rx.recv().await.unwrap() else {
            panic!("expected Mint, got a different variant");
        };
        let instructions = b.builder.instructions().expect("mint must build");
        let memo = instructions
            .iter()
            .find(|ix| ix.program_id == spl_memo::id())
            .expect("a deposit mint must carry an idempotency memo");
        let value = String::from_utf8(memo.data.clone()).expect("memo must be utf8");
        let encoded = value
            .strip_prefix(crate::operator::MINT_IDEMPOTENCY_MEMO_PREFIX)
            .expect("memo must carry the mint idempotency prefix");

        // Same on-chain event, fresh row id after a resync wipe: the memo must still
        // resolve to the rebuilt row's id, which is what the reconcile keys on.
        let mut rebuilt = txn.clone();
        rebuilt.id = 4242;
        assert_eq!(
            SourceEventId::from_encoded(encoded),
            Some(SourceEventId::from_row(&rebuilt))
        );
    }

    /// Seed a Processing deposit the gate can CAS, plus one journalled write-ahead
    /// mint signature from the attempt that reopened it.
    async fn seed_reopened_deposit(storage: &Arc<Storage>, txn: &DbTransaction, signature: &str) {
        let Storage::Mock(ref mock) = **storage else {
            unreachable!("test helper expects Storage::Mock")
        };
        mock.pending_transactions.lock().unwrap().push(txn.clone());
        mock.insert_release_signature(txn.id, signature.to_string(), 100, None)
            .await
            .unwrap();
    }

    /// A reopened deposit whose journalled mint already finalized must complete on
    /// that signature and never reach the sender: re-minting would double-credit.
    #[tokio::test]
    async fn reopened_deposit_with_landed_mint_completes_without_reminting() {
        let landed = solana_sdk::signature::Signature::new_unique();
        let mut server = mockito::Server::new_async().await;
        let _status = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getSignatureStatusSnapshot""#.into(),
            ))
            .with_status(200)
            .with_body(
                r#"{"jsonrpc":"2.0","result":{"blockHeight":200,"firstAvailableBlock":0,"value":[{"slot":100,"confirmations":null,"err":null,"status":{"Ok":null},"confirmationStatus":"finalized"}]},"id":1}"#,
            )
            .create();

        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };
        let mint_pubkey = Pubkey::new_unique();
        insert_mint_row(&storage, &mint_pubkey);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &Pubkey::new_unique().to_string(),
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );
        seed_reopened_deposit(&storage, &txn, &landed.to_string()).await;

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(rpc_at(&server.url())),
            None,
            ProgramType::Escrow,
        )
        .await
        .unwrap();

        assert!(
            sender_rx.try_recv().is_err(),
            "a deposit whose mint already landed must not be re-minted"
        );
        assert!(
            storage_rx.try_recv().is_err(),
            "the gate settles the row itself and queues no status update"
        );
        let Storage::Mock(ref mock) = *storage else {
            unreachable!()
        };
        assert_eq!(
            mock.get_transaction_status(1).await.unwrap(),
            Some(TransactionStatus::Completed),
            "the landed signature must complete the row"
        );
    }

    /// An unreadable channel leaves the prior mint unverifiable, so the row stays
    /// Processing for recovery rather than being minted a second time.
    #[tokio::test]
    async fn reopened_deposit_with_unverifiable_mint_defers_instead_of_minting() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };
        let mint_pubkey = Pubkey::new_unique();
        insert_mint_row(&storage, &mint_pubkey);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &Pubkey::new_unique().to_string(),
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );
        seed_reopened_deposit(
            &storage,
            &txn,
            &solana_sdk::signature::Signature::new_unique().to_string(),
        )
        .await;

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await
        .unwrap();

        assert!(
            sender_rx.try_recv().is_err(),
            "an unverifiable prior mint must not authorize a re-mint"
        );
        assert!(
            storage_rx.try_recv().is_err(),
            "the gate never quarantines; the row is left for recovery"
        );
        let Storage::Mock(ref mock) = *storage else {
            unreachable!()
        };
        assert_eq!(
            mock.get_transaction_status(1).await.unwrap(),
            Some(TransactionStatus::Processing),
            "the row must be left Processing for the recovery sweep"
        );
    }

    /// A non-base58 mint string is quarantined rather than propagated — the
    /// deposit task continues so other deposits still land.
    #[tokio::test]
    async fn process_deposit_funds_invalid_mint_quarantines() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, _sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            "not_a_valid_pubkey",
            &Pubkey::new_unique().to_string(),
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(
            result.is_ok(),
            "expected Ok on quarantine, got: {:?}",
            result
        );

        let update = storage_rx.recv().await.expect("quarantine update sent");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert_eq!(update.transaction_id, 1);
    }

    /// An already-closed fetcher channel means there are no transactions to process;
    /// the function should return Ok(()) immediately without touching the sender.
    #[tokio::test]
    async fn process_deposit_funds_empty_channel_returns_ok() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, _storage_rx) = mpsc::channel(10);

        drop(fetcher_tx); // close channel immediately — no transactions to process

        process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await
        .unwrap();

        // Nothing was sent; channel is empty and the sender was dropped by the function
        assert!(
            sender_rx.try_recv().is_err(),
            "expected empty sender channel"
        );
    }

    /// A recipient field that is not a valid base58 pubkey must quarantine
    /// the row (deposit has no tree to rotate — just the ManualReview alert).
    #[tokio::test]
    async fn process_deposit_funds_invalid_recipient_quarantines() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, _sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            "not_a_valid_pubkey",
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(
            result.is_ok(),
            "expected Ok on quarantine, got: {:?}",
            result
        );

        let update = storage_rx.recv().await.expect("quarantine update sent");
        assert_eq!(update.status, TransactionStatus::ManualReview);
    }

    /// An unparseable recipient pubkey on a withdrawal quarantines the row
    /// and halts the pipeline without dispatching a rotation.
    #[tokio::test]
    async fn process_release_funds_invalid_recipient_quarantines_and_halts() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(allowlist_only_rpc()),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let mint_pubkey = Pubkey::new_unique();
        {
            let mock_storage = match storage.as_ref() {
                Storage::Mock(m) => m,
                _ => unreachable!(),
            };
            mock_storage.mints.lock().unwrap().insert(
                mint_pubkey.to_string(),
                crate::storage::common::models::DbMint {
                    withdrawals_blocked: false,
                    withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                    allow_mint_slot: 0,
                    min_withdraw_amount: TokenAmount(0),
                    confidential_only: false,
                    mint_address: mint_pubkey.to_string(),
                    decimals: 6,
                    token_program: spl_token::id().to_string(),
                    created_at: chrono::Utc::now(),
                    status: "allowed".to_string(),
                },
            );
        }

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            "not_a_valid_pubkey",
            Some(5),
            crate::storage::common::models::TransactionType::Withdrawal,
        );

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        let update = storage_rx.recv().await.expect("quarantine update sent");
        assert_eq!(update.status, TransactionStatus::ManualReview);

        assert!(
            sender_rx.try_recv().is_err(),
            "no rotation should be dispatched on quarantine"
        );
    }

    /// A withdrawal row missing `withdrawal_nonce` is poison — the builder
    /// cannot be constructed.  Must quarantine rather than panic so the
    /// task stays alive.
    #[tokio::test]
    async fn process_release_funds_missing_nonce_quarantines() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::with_rpc(
                storage.clone(),
                Arc::new(allowlist_only_rpc()),
            ),
            consumed: None,
            confidential_keys: None,
        };

        let mint_pubkey = Pubkey::new_unique();
        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, _sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            1,
            &mint_pubkey.to_string(),
            &Pubkey::new_unique().to_string(),
            None, // <- the poison: withdrawals should never have a NULL nonce
            crate::storage::common::models::TransactionType::Withdrawal,
        );

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        let update = storage_rx.recv().await.expect("quarantine update sent");
        assert_eq!(update.status, TransactionStatus::ManualReview);
    }

    // ── classify_processor_error ────────────────────────────────────────

    /// Every `OperatorError` variant that can surface inside the per-row
    /// async block must map to exactly one `ErrorDisposition`. A missing or
    /// mis-mapped variant is a silent correctness hole — any new variant
    /// added later will fail this test and force a conscious decision.
    #[test]
    fn classify_processor_error_covers_every_variant() {
        // Quarantine variants — deterministic, cannot succeed on retry.
        let invalid_pubkey = OperatorError::InvalidPubkey {
            pubkey: "xxx".into(),
            reason: "bad".into(),
        };
        assert!(matches!(
            classify_processor_error(&invalid_pubkey),
            ErrorDisposition::Quarantine("invalid_pubkey")
        ));

        let invalid_builder = OperatorError::Program(ProgramError::InvalidBuilder {
            reason: "missing field".into(),
        });
        assert!(matches!(
            classify_processor_error(&invalid_builder),
            ErrorDisposition::Quarantine("invalid_builder")
        ));

        let other_program = OperatorError::Program(ProgramError::InvalidProof {
            reason: "stale".into(),
        });
        assert!(matches!(
            classify_processor_error(&other_program),
            ErrorDisposition::Quarantine("program_error")
        ));

        // Quarantining on an outage would halt the pipeline over an RPC blip.
        let bitmap_unavailable = OperatorError::Program(ProgramError::BitmapUnavailable {
            reason: "rpc down".into(),
        });
        assert!(matches!(
            classify_processor_error(&bitmap_unavailable),
            ErrorDisposition::Transient
        ));

        let mint_not_allowed = OperatorError::MintNotAllowed {
            transaction_id: 1,
            mint: "mint_a".into(),
        };
        assert!(matches!(
            classify_processor_error(&mint_not_allowed),
            ErrorDisposition::Quarantine("mint_not_allowed")
        ));

        // Fatal variants — processor is misconfigured or downstream is dead.
        assert!(matches!(
            classify_processor_error(&OperatorError::MissingBuilder),
            ErrorDisposition::Fatal
        ));
        assert!(matches!(
            classify_processor_error(&OperatorError::ChannelClosed {
                component: "sender".into()
            }),
            ErrorDisposition::Fatal
        ));
        assert!(matches!(
            classify_processor_error(&OperatorError::ShutdownChannelSend),
            ErrorDisposition::Fatal
        ));

        // Transient variants — infra blips, supervisor restart is correct.
        let storage_err = OperatorError::Storage(StorageError::DatabaseError {
            message: "connection reset".into(),
        });
        assert!(matches!(
            classify_processor_error(&storage_err),
            ErrorDisposition::Transient
        ));

        let rpc_err = OperatorError::RpcError("429".into());
        assert!(matches!(
            classify_processor_error(&rpc_err),
            ErrorDisposition::Transient
        ));

        let webhook_err = OperatorError::WebhookError("timeout".into());
        assert!(matches!(
            classify_processor_error(&webhook_err),
            ErrorDisposition::Transient
        ));

        let account_err = OperatorError::Account(AccountError::AccountNotFound {
            pubkey: Pubkey::new_unique(),
        });
        assert!(matches!(
            classify_processor_error(&account_err),
            ErrorDisposition::Transient
        ));

        let txn_err = OperatorError::Transaction(Box::new(TransactionError::Program(
            ProgramError::BitmapUnavailable {
                reason: "rpc down".into(),
            },
        )));
        assert!(matches!(
            classify_processor_error(&txn_err),
            ErrorDisposition::Transient
        ));
    }

    // ── quarantine_single ───────────────────────────────────────────────

    /// `quarantine_single` is the single source of truth for the
    /// ManualReview status update.  Verify every field we write so a future
    /// refactor cannot silently drop an attribute the webhook relies on.
    #[tokio::test]
    async fn quarantine_single_writes_complete_status_update() {
        let (storage_tx, mut storage_rx) = mpsc::channel(1);
        let txn = make_db_transaction(
            77,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(9),
            crate::storage::common::models::TransactionType::Withdrawal,
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        seed_processing_row(&storage, &txn);

        quarantine_single(&storage, &storage_tx, "withdraw", &txn, "bad row".into()).await;

        let update = storage_rx.recv().await.expect("update was sent");
        assert_eq!(update.transaction_id, 77);
        assert_eq!(update.trace_id.as_deref(), Some("trace-77"));
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert_eq!(update.counterpart_signature, None);
        assert!(update.processed_at.is_some());
        assert_eq!(update.error_message.as_deref(), Some("bad row"));
        assert_eq!(update.remint_signature, None);
        assert!(!update.remint_attempted);
        assert!(update.alert_only, "the park already wrote the row");
        assert_eq!(
            row_status(&storage, txn.id),
            Some(TransactionStatus::ManualReview)
        );
    }

    /// A closed `storage_tx` is observable at startup-shutdown race — we
    /// only log, we do not panic.  Without this the supervisor restart
    /// could infinite-loop on a half-torn-down process.
    #[tokio::test]
    async fn quarantine_single_survives_closed_channel() {
        let (storage_tx, storage_rx) = mpsc::channel(1);
        drop(storage_rx);
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(0),
            crate::storage::common::models::TransactionType::Withdrawal,
        );

        // Seeded so the write applies and the send reaches the closed channel.
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        seed_processing_row(&storage, &txn);

        // Must not panic.  send_guaranteed will log and return Err; we swallow it.
        quarantine_single(&storage, &storage_tx, "withdraw", &txn, "closed".into()).await;
    }

    /// A park that reaches the row after recovery requeued it and the fetcher
    /// locked it again belongs to the old incarnation, so it must not
    /// terminalize the new one.
    #[tokio::test]
    async fn a_late_park_cannot_terminalize_a_requeued_incarnation() {
        let mock = MockStorage::new();
        let mut txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(0),
            TransactionType::Withdrawal,
        );
        txn.status = TransactionStatus::Pending;
        mock.pending_transactions.lock().unwrap().push(txn);
        let storage = Storage::Mock(mock.clone());

        let stale = storage
            .get_and_lock_pending_transactions(TransactionType::Withdrawal, 1)
            .await
            .unwrap()
            .remove(0);
        assert!(storage
            .try_requeue_processing(stale.id, stale.updated_at)
            .await
            .unwrap());
        let current = storage
            .get_and_lock_pending_transactions(TransactionType::Withdrawal, 1)
            .await
            .unwrap()
            .remove(0);
        assert_ne!(
            current.updated_at, stale.updated_at,
            "the re-lock is a new incarnation"
        );

        let (storage_tx, mut storage_rx) = mpsc::channel(1);
        quarantine_single(
            &storage,
            &storage_tx,
            "withdraw",
            &stale,
            "withdrawals blocked".to_string(),
        )
        .await;

        assert!(
            storage_rx.try_recv().is_err(),
            "a park for the old incarnation must not reach the writer"
        );
        let row = mock.pending_transactions.lock().unwrap()[0].clone();
        assert_eq!(row.status, TransactionStatus::Processing);
        assert_eq!(row.updated_at, current.updated_at);
    }

    /// A park whose write cannot be verified may have committed, and nothing
    /// retries a committed park, so it still pages. The alert writes nothing, so
    /// a park that never committed stays Processing for recovery.
    #[tokio::test]
    async fn an_unverified_park_still_pages_without_writing() {
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(0),
            TransactionType::Withdrawal,
        );
        let mock = MockStorage::new();
        mock.set_should_fail("try_quarantine_processing", true);
        let storage = Arc::new(Storage::Mock(mock));
        seed_processing_row(&storage, &txn);
        let (storage_tx, mut storage_rx) = mpsc::channel(1);

        let counted = quarantine_single(
            &storage,
            &storage_tx,
            "withdraw",
            &txn,
            "withdrawals blocked".to_string(),
        )
        .await;

        let update = storage_rx
            .try_recv()
            .expect("an unverified park must still page");
        assert!(update.alert_only, "the writer must not write it");
        assert!(update
            .error_message
            .is_some_and(|message| message.contains("unverified")));
        assert!(!counted, "only a verified park counts");
        assert_eq!(
            row_status(&storage, txn.id),
            Some(TransactionStatus::Processing)
        );
    }

    /// A park whose write did not apply is not counted as a quarantine.
    #[tokio::test]
    async fn a_park_that_did_not_apply_is_not_counted() {
        // Only this test uses the label, so no parallel test moves the series.
        let label = "test_park_not_applied";
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(0),
            TransactionType::Withdrawal,
        );
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let (storage_tx, _storage_rx) = mpsc::channel(1);
        let quarantined =
            metrics::OPERATOR_TRANSACTION_QUARANTINED.with_label_values(&["withdraw", label]);
        let before = quarantined.get();

        park_row(
            &storage,
            &storage_tx,
            "withdraw",
            &txn,
            BailReason::new(label, "withdrawals blocked".to_string()),
        )
        .await;

        assert_eq!(quarantined.get() - before, 0.0);
    }

    /// A park whose first write landed rides out a blip on the re-read that
    /// confirms it, so it counts as applied and pages without the unverified flag.
    #[tokio::test]
    async fn a_park_whose_reread_blips_still_alerts() {
        let reason = "withdrawals blocked";
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(0),
            TransactionType::Withdrawal,
        );
        let mock = MockStorage::new();
        // What the first, committed attempt left behind.
        let mut landed = txn.clone();
        landed.status = TransactionStatus::ManualReview;
        mock.pending_transactions.lock().unwrap().push(landed);
        mock.set_fail_times("get_transaction_status", 1);
        let storage = Arc::new(Storage::Mock(mock));
        let (storage_tx, mut storage_rx) = mpsc::channel(1);

        let counted =
            quarantine_single(&storage, &storage_tx, "withdraw", &txn, reason.to_string()).await;

        // An unverified park pages too, so only these tell the retry apart.
        assert!(counted, "the retried re-read must confirm the park");
        let update = storage_rx.try_recv().expect("the park must still page");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert_eq!(update.error_message.as_deref(), Some(reason));
    }

    /// A retried park whose first write landed but whose reply was lost finds the
    /// row already ManualReview. It must still page.
    #[tokio::test]
    async fn a_park_whose_write_already_landed_still_alerts() {
        let txn = make_db_transaction(
            1,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(0),
            TransactionType::Withdrawal,
        );
        let mock = MockStorage::new();
        // What the first, committed attempt left behind.
        let mut landed = txn.clone();
        landed.status = TransactionStatus::ManualReview;
        mock.pending_transactions.lock().unwrap().push(landed);
        let storage = Arc::new(Storage::Mock(mock));
        let (storage_tx, mut storage_rx) = mpsc::channel(1);

        quarantine_single(
            &storage,
            &storage_tx,
            "withdraw",
            &txn,
            "withdrawals blocked".to_string(),
        )
        .await;

        let update = storage_rx.try_recv().expect("the park must still page");
        assert_eq!(update.status, TransactionStatus::ManualReview);
    }

    // ── halt_withdrawal_pipeline ────────────────────────────────────────

    /// Even when no rows are buffered in the fetcher channel, the DB sweep
    /// must still run so pipeline-pause semantics hold: any row a sibling
    /// instance already locked (`Processing`) is swept to `ManualReview`.
    #[tokio::test]
    async fn halt_withdrawal_pipeline_empty_channel_still_sweeps_db() {
        let mock = MockStorage::new();
        {
            let mut db = mock.pending_transactions.lock().unwrap();
            let mut processing = make_db_transaction(
                10,
                &Pubkey::new_unique().to_string(),
                &Pubkey::new_unique().to_string(),
                Some(1),
                TransactionType::Withdrawal,
            );
            processing.status = TransactionStatus::Processing;
            db.push(processing);
        }
        let storage = Storage::Mock(mock);
        let (storage_tx, mut storage_rx) = mpsc::channel(4);
        let (_fetcher_tx, mut fetcher_rx) = mpsc::channel::<DbTransaction>(4);

        halt_withdrawal_pipeline(&storage, &storage_tx, "withdraw", &mut fetcher_rx, None).await;

        // No in-flight rows were buffered — no channel-side quarantines.
        assert!(storage_rx.try_recv().is_err());

        // DB sweep still runs — the Processing row is now ManualReview.
        let rows = match &storage {
            Storage::Mock(m) => m.pending_transactions.lock().unwrap().clone(),
            _ => unreachable!(),
        };
        assert_eq!(rows[0].status, TransactionStatus::ManualReview);
    }

    /// Every row buffered in `fetcher_rx` is individually quarantined —
    /// the loop must drain, not short-circuit on first row.
    #[tokio::test]
    async fn halt_withdrawal_pipeline_drains_every_buffered_row() {
        let mock = MockStorage::new();
        let (storage_tx, mut storage_rx) = mpsc::channel(16);
        let (fetcher_tx, mut fetcher_rx) = mpsc::channel::<DbTransaction>(8);

        for id in 1..=5 {
            let txn = seed_active_withdrawal(&mock, id, Some(id), TransactionStatus::Processing);
            fetcher_tx.send(txn).await.unwrap();
        }
        drop(fetcher_tx);
        let storage = Storage::Mock(mock);

        halt_withdrawal_pipeline(&storage, &storage_tx, "withdraw", &mut fetcher_rx, None).await;

        let mut ids = Vec::new();
        while let Ok(update) = storage_rx.try_recv() {
            assert_eq!(update.status, TransactionStatus::ManualReview);
            ids.push(update.transaction_id);
        }
        ids.sort();
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
    }

    /// A DB sweep failure must not prevent the channel drain from
    /// reporting what it already quarantined.  The offending row + buffered
    /// rows are still visible in the alert stream — a strictly better
    /// outcome than swallowing both.
    #[tokio::test]
    async fn halt_withdrawal_pipeline_db_failure_still_drains_channel() {
        let txn_id = 42;
        let mock = MockStorage::new();
        mock.set_should_fail("quarantine_active_withdrawals", true);
        let (storage_tx, mut storage_rx) = mpsc::channel(4);
        let (fetcher_tx, mut fetcher_rx) = mpsc::channel::<DbTransaction>(4);

        let txn = seed_active_withdrawal(&mock, txn_id, Some(7), TransactionStatus::Processing);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);
        let storage = Storage::Mock(mock);

        // Must not panic; must complete.
        halt_withdrawal_pipeline(&storage, &storage_tx, "withdraw", &mut fetcher_rx, None).await;

        let update = storage_rx.recv().await.expect("buffered row quarantined");
        assert_eq!(update.transaction_id, txn_id);
        assert_eq!(update.status, TransactionStatus::ManualReview);
    }

    /// Seed an active withdrawal into the mock at the given id and nonce.
    fn seed_active_withdrawal(
        mock: &MockStorage,
        id: i64,
        nonce: Option<i64>,
        status: TransactionStatus,
    ) -> DbTransaction {
        let mut txn = make_db_transaction(
            id,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            nonce,
            TransactionType::Withdrawal,
        );
        txn.status = status;
        mock.pending_transactions.lock().unwrap().push(txn.clone());
        txn
    }

    /// Rows below the poison nonce are the ones the sender already signed or
    /// broadcast. Terminalizing one drops its later `Completed` write and
    /// leaves the next boot's bitmap diff seeing a set bit with no `Completed`
    /// row, so the halt sweep has to stop at the poison's own nonce.
    #[tokio::test]
    async fn halt_sweep_spares_withdrawals_below_poison_nonce() {
        let mock = MockStorage::new();
        seed_active_withdrawal(&mock, 10, Some(4), TransactionStatus::Processing);
        let poison = seed_active_withdrawal(&mock, 11, Some(5), TransactionStatus::Processing);
        seed_active_withdrawal(&mock, 12, Some(6), TransactionStatus::Pending);

        let storage = Storage::Mock(mock);
        let (storage_tx, _storage_rx) = mpsc::channel(4);
        let (_fetcher_tx, mut fetcher_rx) = mpsc::channel::<DbTransaction>(4);

        halt_withdrawal_pipeline(
            &storage,
            &storage_tx,
            "withdraw",
            &mut fetcher_rx,
            Some(&poison),
        )
        .await;

        let rows = match &storage {
            Storage::Mock(m) => m.pending_transactions.lock().unwrap().clone(),
            _ => unreachable!(),
        };
        let status_of = |id: i64| rows.iter().find(|t| t.id == id).unwrap().status;
        assert_eq!(status_of(10), TransactionStatus::Processing);
        assert_eq!(status_of(11), TransactionStatus::Processing);
        assert_eq!(status_of(12), TransactionStatus::ManualReview);
    }

    /// A withdrawal reaching the halt with no nonce means the assign-nonce
    /// trigger was bypassed, so the queue cannot be reasoned about at all.
    /// The sweep stays unbounded in that case, which is fail-closed.
    #[tokio::test]
    async fn halt_sweep_with_null_poison_nonce_sweeps_everything() {
        let mock = MockStorage::new();
        let poison = seed_active_withdrawal(&mock, 20, None, TransactionStatus::Processing);
        seed_active_withdrawal(&mock, 21, Some(3), TransactionStatus::Processing);

        let storage = Storage::Mock(mock);
        let (storage_tx, _storage_rx) = mpsc::channel(4);
        let (_fetcher_tx, mut fetcher_rx) = mpsc::channel::<DbTransaction>(4);

        halt_withdrawal_pipeline(
            &storage,
            &storage_tx,
            "withdraw",
            &mut fetcher_rx,
            Some(&poison),
        )
        .await;

        let rows = match &storage {
            Storage::Mock(m) => m.pending_transactions.lock().unwrap().clone(),
            _ => unreachable!(),
        };
        let sibling = rows.iter().find(|t| t.id == 21).unwrap();
        assert_eq!(sibling.status, TransactionStatus::ManualReview);
    }

    // ── process_release_funds: happy paths ──────────────────────────────

    /// Multiple valid withdrawals stream through the processor in FIFO order.
    /// Each emits a `ReleaseFunds` builder, nothing else is dispatched, and
    /// the processor returns `Ok(())` when the channel closes.
    #[tokio::test]
    async fn process_release_funds_streams_multiple_valid_rows() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mint_pubkey = Pubkey::new_unique();
        {
            let mock_storage = match storage.as_ref() {
                Storage::Mock(m) => m,
                _ => unreachable!(),
            };
            mock_storage.mints.lock().unwrap().insert(
                mint_pubkey.to_string(),
                crate::storage::common::models::DbMint {
                    withdrawals_blocked: false,
                    withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                    allow_mint_slot: 0,
                    min_withdraw_amount: TokenAmount(0),
                    confidential_only: false,
                    mint_address: mint_pubkey.to_string(),
                    decimals: 6,
                    token_program: spl_token::id().to_string(),
                    created_at: chrono::Utc::now(),
                    status: "allowed".to_string(),
                },
            );
        }
        // Three rows means three allowlist reads, and the canned mock is consumed
        // after one, so this one needs a server that answers repeatedly.
        let (mut ps, _server) = processor_state_for(
            &storage,
            &mint_pubkey,
            allowed_mint_bytes(false, false, false),
        )
        .await;

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(4);
        let (sender_tx, mut sender_rx) = mpsc::channel(16);
        let (storage_tx, _storage_rx) = mpsc::channel(16);

        let recipients: Vec<Pubkey> = (0..3).map(|_| Pubkey::new_unique()).collect();
        for (i, r) in recipients.iter().enumerate() {
            fetcher_tx
                .send(make_db_transaction(
                    (i + 1) as i64,
                    &mint_pubkey.to_string(),
                    &r.to_string(),
                    Some((i + 1) as i64),
                    crate::storage::common::models::TransactionType::Withdrawal,
                ))
                .await
                .unwrap();
        }
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        let mut nonces = Vec::new();
        while let Ok(msg) = sender_rx.try_recv() {
            match msg {
                TransactionBuilder::ReleaseFunds(b) => nonces.push(b.nonce),
                other => panic!("unexpected builder: {:?}", std::mem::discriminant(&other)),
            }
        }
        assert_eq!(nonces, vec![1, 2, 3]);
    }

    /// A poison boundary row is quarantined and the pipeline halts, with nothing
    /// reaching the sender. The row used to owe the bitmap a rotation, so its
    /// death took every later generation with it; now it owes nothing and only
    /// its own release is lost.
    #[tokio::test]
    async fn boundary_poison_row_quarantines_and_dispatches_nothing() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        // An unparseable mint makes build_release_funds fail, which is the
        // deterministic poison the quarantine path exists for.
        let txn = make_db_transaction(
            1,
            "not_a_valid_pubkey",
            &Pubkey::new_unique().to_string(),
            Some(NONCES_PER_GENERATION as i64),
            crate::storage::common::models::TransactionType::Withdrawal,
        );
        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        let update = storage_rx.recv().await.expect("quarantine fired");
        assert_eq!(update.status, TransactionStatus::ManualReview);

        assert!(
            sender_rx.try_recv().is_err(),
            "no dispatch should happen when build_release_funds fails"
        );
    }

    /// After a halt, the processor must STOP processing further buffered
    /// rows — subsequent rows must be quarantined, not turned into
    /// `ReleaseFunds` builders.
    #[tokio::test]
    async fn process_release_funds_halt_stops_processing_further_rows() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let mint_pubkey = Pubkey::new_unique();
        {
            let mock_storage = match storage.as_ref() {
                Storage::Mock(m) => m,
                _ => unreachable!(),
            };
            mock_storage.mints.lock().unwrap().insert(
                mint_pubkey.to_string(),
                crate::storage::common::models::DbMint {
                    withdrawals_blocked: false,
                    withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                    allow_mint_slot: 0,
                    min_withdraw_amount: TokenAmount(0),
                    confidential_only: false,
                    mint_address: mint_pubkey.to_string(),
                    decimals: 6,
                    token_program: spl_token::id().to_string(),
                    created_at: chrono::Utc::now(),
                    status: "allowed".to_string(),
                },
            );
        }

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(4);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, _storage_rx) = mpsc::channel(10);

        // Row 1: poison.  Row 2: would have been valid.
        fetcher_tx
            .send(make_db_transaction(
                1,
                "not_a_valid_pubkey",
                &Pubkey::new_unique().to_string(),
                Some(1),
                crate::storage::common::models::TransactionType::Withdrawal,
            ))
            .await
            .unwrap();
        fetcher_tx
            .send(make_db_transaction(
                2,
                &mint_pubkey.to_string(),
                &Pubkey::new_unique().to_string(),
                Some(2),
                crate::storage::common::models::TransactionType::Withdrawal,
            ))
            .await
            .unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            ProgramType::Withdraw,
        )
        .await;
        assert!(result.is_ok());

        // No ReleaseFunds builder reached the sender — halt short-circuited row 2.
        assert!(sender_rx.try_recv().is_err());
    }

    // ── process_deposit_funds: happy + corner ───────────────────────────

    /// Multiple valid deposits stream through the processor; every row
    /// becomes a `Mint` builder in FIFO order.
    #[tokio::test]
    async fn process_deposit_funds_streams_multiple_valid_rows() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(4);
        let (sender_tx, mut sender_rx) = mpsc::channel(16);
        let (storage_tx, _storage_rx) = mpsc::channel(16);

        for id in 1..=3 {
            let mint = Pubkey::new_unique();
            insert_mint_row(&storage, &mint);
            fetcher_tx
                .send(make_db_transaction(
                    id,
                    &mint.to_string(),
                    &Pubkey::new_unique().to_string(),
                    None,
                    crate::storage::common::models::TransactionType::Deposit,
                ))
                .await
                .unwrap();
        }
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(result.is_ok());

        let mut ids = Vec::new();
        while let Ok(msg) = sender_rx.try_recv() {
            match msg {
                TransactionBuilder::Mint(m) => ids.push(m.txn_id),
                other => panic!("unexpected builder: {:?}", std::mem::discriminant(&other)),
            }
        }
        assert_eq!(ids, vec![1, 2, 3]);
    }

    /// Deposits have NO pipeline halt — a quarantined deposit must not
    /// stop the loop.  Subsequent valid deposits still reach the sender.
    /// This is the critical asymmetry with withdrawals: deposits have no
    /// nonce gap to worry about.
    #[tokio::test]
    async fn process_deposit_funds_continues_after_quarantine() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(4);
        let (sender_tx, mut sender_rx) = mpsc::channel(16);
        let (storage_tx, mut storage_rx) = mpsc::channel(16);

        let valid_mint_2 = Pubkey::new_unique();
        let valid_mint_4 = Pubkey::new_unique();
        insert_mint_row(&storage, &valid_mint_2);
        insert_mint_row(&storage, &valid_mint_4);

        // poison, valid, poison, valid
        let bad_mint = make_db_transaction(
            1,
            "not_a_valid_pubkey",
            &Pubkey::new_unique().to_string(),
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );
        seed_processing_row(&storage, &bad_mint);
        fetcher_tx.send(bad_mint).await.unwrap();
        fetcher_tx
            .send(make_db_transaction(
                2,
                &valid_mint_2.to_string(),
                &Pubkey::new_unique().to_string(),
                None,
                crate::storage::common::models::TransactionType::Deposit,
            ))
            .await
            .unwrap();
        let bad_recipient = make_db_transaction(
            3,
            &Pubkey::new_unique().to_string(),
            "not_a_valid_pubkey",
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );
        seed_processing_row(&storage, &bad_recipient);
        fetcher_tx.send(bad_recipient).await.unwrap();
        fetcher_tx
            .send(make_db_transaction(
                4,
                &valid_mint_4.to_string(),
                &Pubkey::new_unique().to_string(),
                None,
                crate::storage::common::models::TransactionType::Deposit,
            ))
            .await
            .unwrap();
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(result.is_ok());

        // Exactly two Mint builders (rows 2, 4) and two quarantines (rows 1, 3).
        let mut sent_ids = Vec::new();
        while let Ok(msg) = sender_rx.try_recv() {
            match msg {
                TransactionBuilder::Mint(m) => sent_ids.push(m.txn_id),
                _ => panic!("only Mint expected on deposit path"),
            }
        }
        sent_ids.sort();
        assert_eq!(sent_ids, vec![2, 4]);

        let mut quarantined = Vec::new();
        while let Ok(u) = storage_rx.try_recv() {
            assert_eq!(u.status, TransactionStatus::ManualReview);
            quarantined.push(u.transaction_id);
        }
        quarantined.sort();
        assert_eq!(quarantined, vec![1, 3]);
    }

    /// Poison-pill halts the whole withdrawal pipeline: buffered rows
    /// already in-flight from the fetcher are individually quarantined and
    /// every remaining Pending/Processing withdrawal in the DB is flipped
    /// to ManualReview. The processor does not process the second row.
    #[tokio::test]
    async fn process_release_funds_halt_quarantines_in_flight_and_db() {
        let mock = MockStorage::new();
        // Seed the mock DB with two Pending and one Processing withdrawal.
        // These represent rows that never left the fetcher (Pending) or
        // that a sibling instance locked and hasn't confirmed yet
        // (Processing).
        {
            let mut db = mock.pending_transactions.lock().unwrap();
            let mut pending_a = make_db_transaction(
                100,
                &Pubkey::new_unique().to_string(),
                &Pubkey::new_unique().to_string(),
                Some(42),
                TransactionType::Withdrawal,
            );
            pending_a.status = TransactionStatus::Pending;
            let mut pending_b = make_db_transaction(
                101,
                &Pubkey::new_unique().to_string(),
                &Pubkey::new_unique().to_string(),
                Some(43),
                TransactionType::Withdrawal,
            );
            pending_b.status = TransactionStatus::Pending;
            let mut processing = make_db_transaction(
                102,
                &Pubkey::new_unique().to_string(),
                &Pubkey::new_unique().to_string(),
                Some(44),
                TransactionType::Withdrawal,
            );
            processing.status = TransactionStatus::Processing;
            db.push(pending_a);
            db.push(pending_b);
            db.push(processing);
        }

        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: Some(make_release_funds_state()),
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        // fetcher_rx capacity 4 so we can buffer three rows: the poison,
        // plus two in-flight rows already delivered by the fetcher.
        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(4);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let poison = make_db_transaction(
            1,
            "not_a_valid_pubkey",
            &Pubkey::new_unique().to_string(),
            Some(1),
            TransactionType::Withdrawal,
        );
        let in_flight_a: DbTransaction = make_db_transaction(
            2,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(2),
            TransactionType::Withdrawal,
        );
        let in_flight_b: DbTransaction = make_db_transaction(
            3,
            &Pubkey::new_unique().to_string(),
            &Pubkey::new_unique().to_string(),
            Some(3),
            TransactionType::Withdrawal,
        );
        seed_processing_row(&storage, &poison);
        seed_processing_row(&storage, &in_flight_a);
        seed_processing_row(&storage, &in_flight_b);
        fetcher_tx.send(poison).await.unwrap();
        fetcher_tx.send(in_flight_a).await.unwrap();
        fetcher_tx.send(in_flight_b).await.unwrap();
        drop(fetcher_tx);

        let result = process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            ProgramType::Withdraw,
        )
        .await;
        assert!(
            result.is_ok(),
            "processor must exit cleanly, got {result:?}"
        );

        // Collect all status updates emitted on storage_tx.
        let mut updates = Vec::new();
        while let Ok(update) = storage_rx.try_recv() {
            updates.push(update);
        }
        // The poison row + two in-flight rows should all be marked
        // ManualReview on the channel (3 total).
        assert_eq!(
            updates.len(),
            3,
            "expected 3 channel-side quarantines, got: {updates:?}"
        );
        assert!(updates
            .iter()
            .all(|u| u.status == TransactionStatus::ManualReview));
        let ids: Vec<i64> = updates.iter().map(|u| u.transaction_id).collect();
        assert!(ids.contains(&1));
        assert!(ids.contains(&2));
        assert!(ids.contains(&3));

        // Every seeded DB row sits above the poison's nonce, so the bounded
        // sweep in quarantine_active_withdrawals still flips all of them.
        let mock_ref = match storage.as_ref() {
            Storage::Mock(m) => m,
            _ => unreachable!(),
        };
        let db_rows = mock_ref.pending_transactions.lock().unwrap();
        for txn in db_rows.iter() {
            assert_eq!(
                txn.status,
                TransactionStatus::ManualReview,
                "row {} was not quarantined",
                txn.id
            );
        }

        // No rotation was dispatched to the sender.
        assert!(
            sender_rx.try_recv().is_err(),
            "no sender-side dispatch expected on halt"
        );
    }

    /// When a mint carries the PermanentDelegate extension and the escrow ATA
    /// balance is below the withdrawal amount, the withdrawal must be routed to
    /// ManualReview via `storage_tx` (no TransactionBuilder emitted).
    #[tokio::test]
    async fn process_release_funds_permanent_delegate_insufficient_balance_routes_to_manual_review()
    {
        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();

        let mock = MockStorage::new();
        mock.mints.lock().unwrap().insert(
            mint_pubkey.to_string(),
            crate::storage::common::models::DbMint {
                withdrawals_blocked: false,
                withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                allow_mint_slot: 0,
                min_withdraw_amount: TokenAmount(0),
                confidential_only: false,
                mint_address: mint_pubkey.to_string(),
                decimals: 6,
                token_program: spl_token_2022::id().to_string(),
                created_at: chrono::Utc::now(),
                status: "allowed".to_string(),
            },
        );
        let storage = Arc::new(Storage::Mock(mock));

        let (storage_tx, mut storage_rx) = mpsc::channel(1);

        // The permanent delegate is pinned in the reviewed profile, which is what
        // makes the pre-flight check the escrow balance at all.
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint_pubkey,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PERMANENT_DELEGATE),
        )
        .await;
        // On-chain balance < amount → should bail to ManualReview.
        mock_escrow_balance(&mut server, &ps, &mint_pubkey, 500);

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);

        let txn = DbTransaction {
            id: 42,
            signature: "test_sig".to_string(),
            trace_id: "trace-42".to_string(),
            slot: 100,
            initiator: Pubkey::new_unique().to_string(),
            recipient: recipient.to_string(),
            mint: mint_pubkey.to_string(),
            amount: TokenAmount(1000), // > on-chain balance of 500
            memo: None,
            transaction_type: crate::storage::common::models::TransactionType::Withdrawal,
            withdrawal_nonce: Some(5),
            status: crate::storage::common::models::TransactionStatus::Processing,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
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
        };

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            crate::config::ProgramType::Withdraw,
        )
        .await
        .unwrap();

        let update = storage_rx
            .try_recv()
            .expect("ManualReview status update should have been sent");
        assert_eq!(update.transaction_id, 42);
        assert_eq!(update.status, TransactionStatus::ManualReview);
        let err_msg = update.error_message.expect("error_message must be set");
        assert!(
            err_msg.contains("insufficient escrow balance")
                && err_msg.contains("on_chain=500")
                && err_msg.contains("needed=1000"),
            "unexpected error_message: {err_msg}",
        );
        assert!(
            sender_rx.try_recv().is_err(),
            "no TransactionBuilder should have been emitted",
        );
    }

    /// When the escrow ATA balance is sufficient, the permanent-delegate
    /// pre-flight is a no-op and the withdrawal proceeds to the sender.
    #[tokio::test]
    async fn process_release_funds_permanent_delegate_sufficient_balance_proceeds() {
        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();

        let mock = MockStorage::new();
        mock.mints.lock().unwrap().insert(
            mint_pubkey.to_string(),
            crate::storage::common::models::DbMint {
                withdrawals_blocked: false,
                withdraw_fee: TokenAmount(TEST_WITHDRAW_FEE),
                allow_mint_slot: 0,
                min_withdraw_amount: TokenAmount(0),
                confidential_only: false,
                mint_address: mint_pubkey.to_string(),
                decimals: 6,
                token_program: spl_token_2022::id().to_string(),
                created_at: chrono::Utc::now(),
                status: "allowed".to_string(),
            },
        );
        let storage = Arc::new(Storage::Mock(mock));

        let (storage_tx, mut storage_rx) = mpsc::channel(1);

        // The permanent delegate is pinned in the reviewed profile, which is what
        // makes the pre-flight check the escrow balance at all.
        let (mut ps, mut server) = processor_state_for(
            &storage,
            &mint_pubkey,
            allowed_mint_bytes_token_2022(1 << EXTENSION_BIT_PERMANENT_DELEGATE),
        )
        .await;
        mock_escrow_balance(&mut server, &ps, &mint_pubkey, 5000);

        // The allowlist gate is not this test's subject; treat the mint as proved.
        assume_mint_allowlisted(&mut ps, &mint_pubkey);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);

        let txn = DbTransaction {
            id: 7,
            signature: "test_sig".to_string(),
            trace_id: "trace-7".to_string(),
            slot: 100,
            initiator: Pubkey::new_unique().to_string(),
            recipient: recipient.to_string(),
            mint: mint_pubkey.to_string(),
            amount: TokenAmount(1000), // < on-chain balance of 5000
            memo: None,
            transaction_type: crate::storage::common::models::TransactionType::Withdrawal,
            withdrawal_nonce: Some(5),
            status: crate::storage::common::models::TransactionStatus::Processing,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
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
        };

        // Seeded so a wrong park would land and send, letting the check below fail.
        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        process_release_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage,
            crate::config::ProgramType::Withdraw,
        )
        .await
        .unwrap();

        let msg = sender_rx.recv().await.expect("ReleaseFunds should be sent");
        let TransactionBuilder::ReleaseFunds(b) = msg else {
            panic!("expected ReleaseFunds, got a different variant");
        };
        assert_eq!(b.transaction_id, 7);
        assert!(
            storage_rx.try_recv().is_err(),
            "no ManualReview update should have been sent",
        );
    }

    /// A deposit whose mint has no `mints` row is quarantined for manual
    /// review, the quarantine reason mentions the allow-list, and no
    /// `Mint` builder is forwarded to the sender.
    #[tokio::test]
    async fn process_deposit_funds_quarantines_when_mint_not_in_db() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        // Mint pubkey is valid base58 but is NOT inserted into `mints`.
        let mint_pubkey = Pubkey::new_unique();
        let recipient = Pubkey::new_unique();

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(1);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let txn = make_db_transaction(
            99,
            &mint_pubkey.to_string(),
            &recipient.to_string(),
            None,
            crate::storage::common::models::TransactionType::Deposit,
        );

        seed_processing_row(&storage, &txn);
        fetcher_tx.send(txn).await.unwrap();
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(
            result.is_ok(),
            "quarantine must not propagate as an error, got: {:?}",
            result
        );

        let update = storage_rx
            .try_recv()
            .expect("a quarantine update must be sent");
        assert_eq!(update.status, TransactionStatus::ManualReview);
        assert_eq!(update.transaction_id, 99);
        let reason = update
            .error_message
            .as_deref()
            .expect("quarantine update must include a reason");
        assert!(
            reason.contains("mint_status_history"),
            "expected reason to mention the mint status history gate, got: {reason}",
        );

        assert!(
            sender_rx.try_recv().is_err(),
            "no Mint builder should be forwarded for an unknown mint",
        );
    }

    /// Allowed in `mint_status_history` but no `mints` row: the AllowMint was
    /// never indexed and a later BlockMint re-opened deposits. The fee is unknown,
    /// so the deposit cannot write the channel's config and parks instead of
    /// minting a balance that could not be withdrawn, and the next row still goes
    /// through.
    #[tokio::test]
    async fn process_deposit_funds_parks_when_withdraw_config_unknown() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let mut ps = ProcessorState {
            admin_pubkey: Pubkey::new_unique(),
            release_funds_state: None,
            mint_cache: crate::operator::MintCache::new(storage.clone()),
            consumed: None,
            confidential_keys: None,
        };

        let unknown_fee_mint = Pubkey::new_unique();
        mock.mint_status_history.lock().unwrap().push(
            crate::storage::common::models::DbMintStatus {
                withdrawals_blocked: false,
                mint_address: unknown_fee_mint.to_string(),
                status: "allowed".to_string(),
                effective_slot: 0,
                transaction_index: 0,
                instruction_index: 0,
                inner_index: None,
                signature: format!("test-seed-{unknown_fee_mint}"),
                created_at: chrono::Utc::now(),
            },
        );
        let known_mint = Pubkey::new_unique();
        insert_mint_row(&storage, &known_mint);

        let (fetcher_tx, fetcher_rx) = mpsc::channel::<DbTransaction>(2);
        let (sender_tx, mut sender_rx) = mpsc::channel(10);
        let (storage_tx, mut storage_rx) = mpsc::channel(10);

        let parked_id = 7;
        let minted_id = 8;
        let parked = make_db_transaction(
            parked_id,
            &unknown_fee_mint.to_string(),
            &Pubkey::new_unique().to_string(),
            None,
            TransactionType::Deposit,
        );
        seed_processing_row(&storage, &parked);
        fetcher_tx.send(parked).await.unwrap();
        fetcher_tx
            .send(make_db_transaction(
                minted_id,
                &known_mint.to_string(),
                &Pubkey::new_unique().to_string(),
                None,
                TransactionType::Deposit,
            ))
            .await
            .unwrap();
        drop(fetcher_tx);

        let result = process_deposit_funds(
            &mut ps,
            fetcher_rx,
            sender_tx,
            storage_tx,
            storage.clone(),
            Arc::new(unreachable_rpc()),
            None,
            ProgramType::Escrow,
        )
        .await;
        assert!(result.is_ok(), "a park must not stop the loop: {result:?}");

        let update = storage_rx.try_recv().expect("the row must be parked");
        assert_eq!(update.transaction_id, parked_id);
        assert_eq!(update.status, TransactionStatus::ManualReview);
        let reason = update.error_message.expect("a park carries its reason");
        assert!(
            reason.contains("withdraw config unknown"),
            "expected the fee reason, got: {reason}"
        );

        let TransactionBuilder::Mint(minted) = sender_rx.recv().await.unwrap() else {
            panic!("expected the next row's Mint builder");
        };
        assert_eq!(minted.txn_id, minted_id);
        assert!(
            sender_rx.try_recv().is_err(),
            "the parked row must never reach the sender"
        );
    }

    // ── confidential withdrawals (pre-flights) ─────────────────────

    mod confidential_preflight {
        use super::*;
        use crate::operator::utils::mint_util::confidential_fixtures::{
            account_with_confidential, confidential_mint, AccountSpec,
        };
        use crate::storage::common::models::MintDbBalance;
        use private_channel_confidential::test_support::{self as cts, SimAccount};

        const CT_BIT: u64 = 1 << EXTENSION_BIT_CONFIDENTIAL_TRANSFER;
        /// The destination answers one slot after every other read of a `Case`.
        const DESTINATION_SLOT: u64 = 501;

        fn mock_absent(server: &mut mockito::ServerGuard, address: &Pubkey) -> mockito::Mock {
            server
                .mock("POST", "/")
                .match_body(mockito::Matcher::AllOf(vec![
                    mockito::Matcher::Regex(r#""method"\s*:\s*"getAccountInfo""#.into()),
                    mockito::Matcher::Regex(address.to_string()),
                ]))
                .with_body(
                    r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":500},"value":null}}"#,
                )
                .create()
        }

        /// Escrow and destination specs for a healthy confidential release of `withdrawal_for`.
        fn healthy() -> (AccountSpec, AccountSpec) {
            let keys = cts::keys();
            let mut sim = SimAccount::new(&keys);
            sim.credit(&keys, 10_000, 0);
            sim.apply();
            let escrow = AccountSpec::healthy(&keys, &sim, 0, 10_000);
            let other = cts::other_keys();
            let destination = AccountSpec::healthy(&other, &SimAccount::new(&other), 0, 0);
            (escrow, destination)
        }

        struct Case {
            extensions: u64,
            keys: bool,
            escrow: Option<Vec<u8>>,
            destination: Option<Vec<u8>>,
            poisoned: bool,
            confidential: bool,
            /// Ledger liabilities of the mint (deposits minus released withdrawals).
            owed: u64,
            /// An earlier journaled 500 release of the mint: its status and whether the
            /// escrow indexer observed it.
            earlier: Option<(TransactionStatus, bool)>,
            /// The row's own journal from an attempt before recovery re-armed it: its
            /// last valid block height, and the confirmed block height the chain reports.
            own_journal: Option<(i64, u64)>,
            /// When the row's wait began, as a requeued row carries it.
            wait_started_at: Option<chrono::DateTime<Utc>>,
            /// The status of the row's own journaled signature; it never landed by default.
            own_status: serde_json::Value,
        }

        impl Case {
            fn healthy() -> Self {
                let (escrow, destination) = healthy();
                Self {
                    extensions: CT_BIT,
                    keys: true,
                    escrow: Some(account_with_confidential(&escrow)),
                    destination: Some(account_with_confidential(&destination)),
                    poisoned: false,
                    confidential: true,
                    owed: 0,
                    earlier: None,
                    own_journal: None,
                    wait_started_at: None,
                    own_status: serde_json::Value::Null,
                }
            }

            async fn run(
                self,
            ) -> (
                Result<(), OperatorError>,
                Option<TransactionStatusUpdate>,
                Option<TransactionBuilder>,
            ) {
                self.run_on(Arc::new(Storage::Mock(MockStorage::new())))
                    .await
            }

            async fn run_on(
                self,
                storage: Arc<Storage>,
            ) -> (
                Result<(), OperatorError>,
                Option<TransactionStatusUpdate>,
                Option<TransactionBuilder>,
            ) {
                let mint = Pubkey::new_unique();
                insert_token_2022_mint_row(&storage, &mint);
                let (mut ps, mut server) = processor_state_for(
                    &storage,
                    &mint,
                    allowed_mint_bytes_token_2022(self.extensions),
                )
                .await;
                if self.keys {
                    ps.confidential_keys = Some(Arc::new(cts::keys()));
                }
                let mut txn = withdrawal_for(&mint, 5);
                txn.confidential = self.confidential;
                txn.wait_started_at = self.wait_started_at;
                let instance = ps.release_funds_state.as_ref().unwrap().instance_pda;
                let escrow_ata = get_associated_token_address_with_program_id(
                    &instance,
                    &mint,
                    &spl_token_2022::id(),
                );
                let recipient_ata = get_associated_token_address_with_program_id(
                    &Pubkey::from_str(&txn.recipient).unwrap(),
                    &mint,
                    &spl_token_2022::id(),
                );
                let mut mocks = Vec::new();
                for (address, data, slot) in [
                    (escrow_ata, self.escrow, 500),
                    (recipient_ata, self.destination, DESTINATION_SLOT),
                ] {
                    mocks.push(match data {
                        Some(data) => mock_account_read_from(
                            &mut server,
                            &address,
                            &spl_token_2022::id(),
                            data,
                            slot,
                        ),
                        None => mock_absent(&mut server, &address),
                    });
                }
                mocks.push(mock_account_read(
                    &mut server,
                    &mint,
                    &spl_token_2022::id(),
                    confidential_mint(Some(cts::other_keys().pubkey()), None),
                ));
                let (mut deposits, mut released) = (self.owed, 0u64);
                if let (Some((status, observed)), Storage::Mock(ref mock)) =
                    (self.earlier, &*storage)
                {
                    let mut earlier = withdrawal_for(&mint, 4);
                    earlier.id = 78;
                    earlier.amount = TokenAmount(500);
                    earlier.status = status;
                    mock.pending_transactions.lock().unwrap().push(earlier);
                    deposits += 500;
                    mock.release_signatures.lock().unwrap().insert(
                        78,
                        vec![crate::storage::common::models::StoredSig {
                            signature: solana_sdk::signature::Signature::new_unique().to_string(),
                            last_valid_block_height: 100,
                            blockhash_slot: Some(9),
                        }],
                    );
                    if observed {
                        mock.observed_releases.lock().unwrap().insert(
                            4,
                            crate::storage::common::models::DbObservedRelease {
                                withdrawal_nonce: 4,
                                signature: solana_sdk::signature::Signature::new_unique()
                                    .to_string(),
                                slot: 0,
                                amount: Some(TokenAmount(500)),
                            },
                        );
                    }
                    // What the ledger query counts as paid out.
                    if observed || status == TransactionStatus::Completed {
                        released = 500;
                    }
                }
                if let (Some((lvbh, height)), Storage::Mock(ref mock)) =
                    (self.own_journal, &*storage)
                {
                    mock.release_signatures.lock().unwrap().insert(
                        txn.id,
                        vec![crate::storage::common::models::StoredSig {
                            signature: solana_sdk::signature::Signature::new_unique().to_string(),
                            last_valid_block_height: lvbh,
                            blockhash_slot: Some(8),
                        }],
                    );
                    mocks.push(
                        server
                            .mock("POST", "/")
                            .match_body(mockito::Matcher::Regex(
                                r#""getBlockHeight".*"confirmed""#.into(),
                            ))
                            .with_body(format!(r#"{{"jsonrpc":"2.0","id":1,"result":{height}}}"#))
                            .create(),
                    );
                    mocks.push(
                        server
                            .mock("POST", "/")
                            .match_body(mockito::Matcher::Regex(r#""getSignatureStatuses""#.into()))
                            .with_body(
                                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": {
                                    "context": {"slot": 500}, "value": [self.own_status]
                                }})
                                .to_string(),
                            )
                            .create(),
                    );
                }
                if let Storage::Mock(ref mock) = *storage {
                    mock.mint_balances.lock().unwrap().push(MintDbBalance {
                        mint_address: mint.to_string(),
                        token_program: spl_token_2022::id().to_string(),
                        total_deposits: bigdecimal::BigDecimal::from(deposits),
                        total_withdrawals: bigdecimal::BigDecimal::from(released),
                    });
                }
                if self.poisoned {
                    let mut poison = withdrawal_for(&mint, 6);
                    poison.id = 77;
                    poison.transaction_type = TransactionType::Deposit;
                    poison.confidential_undecrypted = true;
                    if let Storage::Mock(ref mock) = *storage {
                        mock.pending_transactions.lock().unwrap().push(poison);
                    }
                }
                assume_mint_allowlisted(&mut ps, &mint);
                let result = run_one_withdrawal(&mut ps, storage, txn).await;
                drop(mocks);
                result
            }
        }

        fn assert_parked(
            result: (
                Result<(), OperatorError>,
                Option<TransactionStatusUpdate>,
                Option<TransactionBuilder>,
            ),
            label: &str,
        ) -> String {
            let (outcome, update, builder) = result;
            assert!(outcome.is_ok(), "a park must not end the loop: {outcome:?}");
            let update = update.unwrap_or_else(|| panic!("{label}: row must be parked"));
            assert_eq!(update.status, TransactionStatus::ManualReview);
            assert!(builder.is_none(), "{label}: nothing may be dispatched");
            let expected = match label {
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_NOT_CONFIGURED => {
                    "confidential release for mint"
                }
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED => "mint",
                metrics::BAIL_REASON_DESTINATION_NOT_READY => "destination",
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW => "escrow public balance",
                metrics::BAIL_REASON_ESCROW_DRAINED => "do not re-arm",
                other => panic!("no message for {other}"),
            };
            let message = update.error_message.unwrap_or_default();
            assert!(message.contains(expected), "{label}: {message}");
            if label == metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED {
                assert!(
                    message.contains("could not decrypt") || message.contains("foreign key"),
                    "{message}"
                );
            }
            message
        }

        #[tokio::test]
        async fn a_ready_release_reaches_the_sender_with_its_preflight_reads() {
            let (_, builder) = {
                let (outcome, update, builder) = Case::healthy().run().await;
                assert!(outcome.is_ok());
                assert!(
                    update.is_none(),
                    "{:?}",
                    update.and_then(|u| u.error_message)
                );
                (outcome, builder)
            };
            let Some(TransactionBuilder::ConfidentialReleaseFunds(request)) = builder else {
                panic!("a confidential row must become a confidential release");
            };
            assert_ne!(request.destination, Pubkey::default());
            assert_eq!(request.preflight_slot, DESTINATION_SLOT);
            assert_eq!(request.amount, 1000);
            assert!(request.remint_info.is_some());

            // The escrow refuses proofs built against another available balance, so the
            // instruction carries the one they were built from.
            let keys = cts::keys();
            let available = cts::encrypt(&keys, 5_000);
            let proofs = keys
                .prove_release(
                    &available,
                    5_000,
                    1000,
                    &cts::other_keys().pubkey(),
                    None,
                    None,
                )
                .unwrap();
            let release = &request.instructions(&proofs)[0];
            assert_eq!(&release.data[73..137], &available[..]);
        }

        #[tokio::test]
        async fn an_unconfigured_mint_parks() {
            let mut no_extension = Case::healthy();
            no_extension.extensions = 0;
            assert_parked(
                no_extension.run().await,
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_NOT_CONFIGURED,
            );
            let mut no_keys = Case::healthy();
            no_keys.keys = false;
            assert_parked(
                no_keys.run().await,
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_NOT_CONFIGURED,
            );
            let mut plain_escrow = Case::healthy();
            plain_escrow.escrow = Some(create_mock_token_2022_account_data());
            assert_parked(
                plain_escrow.run().await,
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_NOT_CONFIGURED,
            );
        }

        #[tokio::test]
        async fn a_poisoned_or_foreign_keyed_mint_parks() {
            let mut poisoned = Case::healthy();
            poisoned.poisoned = true;
            assert_parked(
                poisoned.run().await,
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED,
            );
            let mut foreign = Case::healthy();
            let (mut escrow, _) = healthy();
            escrow.elgamal_pubkey = cts::other_keys().pubkey();
            foreign.escrow = Some(account_with_confidential(&escrow));
            assert_parked(
                foreign.run().await,
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED,
            );
        }

        /// A pre-flight park keeps its label on the row, where the runbook reads it.
        #[tokio::test]
        async fn a_confidential_preflight_park_keeps_its_label() {
            let mock = MockStorage::new();
            let mut poisoned = Case::healthy();
            poisoned.poisoned = true;
            assert_parked(
                poisoned.run_on(Arc::new(Storage::Mock(mock.clone()))).await,
                metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED,
            );
            let labels = mock.confidential_sender.lock().unwrap().park_labels.clone();
            assert_eq!(
                labels.get(&9).map(String::as_str),
                Some(metrics::BAIL_REASON_CONFIDENTIAL_MINT_POISONED)
            );
        }

        #[tokio::test]
        async fn every_unready_destination_parks() {
            let mutations: Vec<fn(&mut AccountSpec)> = vec![
                (|d: &mut AccountSpec| d.frozen = true),
                (|d: &mut AccountSpec| d.approved = false),
                (|d: &mut AccountSpec| d.allow_confidential_credits = false),
                (|d: &mut AccountSpec| d.pending_credit_counter = d.maximum_pending_credit_counter),
            ];
            for mutate in mutations {
                let mut case = Case::healthy();
                let (_, mut destination) = healthy();
                mutate(&mut destination);
                case.destination = Some(account_with_confidential(&destination));
                assert_parked(case.run().await, metrics::BAIL_REASON_DESTINATION_NOT_READY);
            }
            let mut missing = Case::healthy();
            missing.destination = None;
            assert_parked(
                missing.run().await,
                metrics::BAIL_REASON_DESTINATION_NOT_READY,
            );
            let mut unconfigured = Case::healthy();
            unconfigured.destination = Some(create_mock_token_2022_account_data());
            assert_parked(
                unconfigured.run().await,
                metrics::BAIL_REASON_DESTINATION_NOT_READY,
            );
        }

        #[tokio::test]
        async fn public_preflights_skip_confidential_rows() {
            // An empty public balance with a permanent delegate and a destination refusing
            // ordinary credits would park a public release twice over.
            let mut case = Case::healthy();
            case.extensions = CT_BIT | (1 << EXTENSION_BIT_PERMANENT_DELEGATE);
            let (_, mut destination) = healthy();
            destination.allow_non_confidential_credits = false;
            case.destination = Some(account_with_confidential(&destination));
            let (outcome, update, builder) = case.run().await;
            assert!(outcome.is_ok());
            assert!(
                update.is_none(),
                "{:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(matches!(
                builder,
                Some(TransactionBuilder::ConfidentialReleaseFunds(_))
            ));
        }

        #[tokio::test]
        async fn a_public_release_checks_the_public_balance_only_on_configured_mints() {
            // Configured escrow with 999 public, release 1000: parks.
            let mut short = Case::healthy();
            short.confidential = false;
            let (mut escrow, destination) = healthy();
            escrow.public = 999;
            short.escrow = Some(account_with_confidential(&escrow));
            short.destination = Some(create_mock_token_2022_account_data());
            let _ = destination;
            let mock = MockStorage::new();
            assert_parked(
                short.run_on(Arc::new(Storage::Mock(mock.clone()))).await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
            // The public row keeps its label too, so the runbook query finds it.
            let labels = mock.confidential_sender.lock().unwrap().park_labels.clone();
            assert_eq!(
                labels.get(&9).map(String::as_str),
                Some(metrics::BAIL_REASON_PUBLIC_BALANCE_LOW)
            );

            // Enough public balance: released publicly.
            let mut enough = Case::healthy();
            enough.confidential = false;
            let (mut escrow, _) = healthy();
            escrow.public = 1000;
            enough.escrow = Some(account_with_confidential(&escrow));
            enough.destination = Some(create_mock_token_2022_account_data());
            let (_, update, builder) = enough.run().await;
            assert!(
                update.is_none(),
                "{:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))));

            // Unconfigured escrow: no check at all.
            let mut unconfigured = Case::healthy();
            unconfigured.confidential = false;
            unconfigured.escrow = Some(create_mock_token_2022_account_data());
            unconfigured.destination = Some(create_mock_token_2022_account_data());
            let (_, update, builder) = unconfigured.run().await;
            assert!(
                update.is_none(),
                "{:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(matches!(builder, Some(TransactionBuilder::ReleaseFunds(_))));
        }

        /// A public release of `owed` liabilities against an escrow with 999 public and
        /// 10,000 confidential, under `keys`.
        async fn short_public_release(
            owed: u64,
            foreign_key: bool,
        ) -> (
            Result<(), OperatorError>,
            Option<TransactionStatusUpdate>,
            Option<TransactionBuilder>,
        ) {
            let mut case = Case::healthy();
            case.confidential = false;
            case.owed = owed;
            let (mut escrow, _) = healthy();
            escrow.public = 999;
            if foreign_key {
                escrow.elgamal_pubkey = cts::other_keys().pubkey();
            }
            case.escrow = Some(account_with_confidential(&escrow));
            case.destination = Some(create_mock_token_2022_account_data());
            case.run().await
        }

        /// The reviewer's case: the delegate drained the public balance, so custody no longer
        /// covers the liabilities. That is a drain, not a balance to move to public.
        #[tokio::test]
        async fn a_drained_public_balance_on_a_configured_mint_parks_as_a_drain() {
            assert_parked(
                short_public_release(50_000, false).await,
                metrics::BAIL_REASON_ESCROW_DRAINED,
            );
            // Custody exactly covers the liabilities: the funds are only in confidential.
            assert_parked(
                short_public_release(10_999, false).await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
        }

        /// The park message goes to the log and the webhook, so it gives the verdict without
        /// the custody or the liabilities, which reveal the confidential balance.
        #[tokio::test]
        async fn a_short_public_balance_parks_without_the_custody_figures() {
            let custody = 10_999;
            for (owed, label, verdict) in [
                (
                    50_000,
                    metrics::BAIL_REASON_ESCROW_DRAINED,
                    "custody below liabilities",
                ),
                (
                    10_500,
                    metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
                    "custody covers liabilities",
                ),
            ] {
                let message = assert_parked(short_public_release(owed, false).await, label);
                assert!(message.contains(verdict), "{message}");
                for figure in [custody, owed] {
                    assert!(!message.contains(&figure.to_string()), "{message}");
                }
            }
        }

        /// A foreign-key mint is judged on its public balance alone: a drain only when that
        /// balance is proven short of the liabilities.
        #[tokio::test]
        async fn a_foreign_key_mint_is_judged_on_its_public_balance() {
            assert_parked(
                short_public_release(10_999, true).await,
                metrics::BAIL_REASON_ESCROW_DRAINED,
            );
            assert_parked(
                short_public_release(999, true).await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
        }

        /// A public release of 1,000 against 999 public and 10,000 confidential, after an
        /// earlier 500 release of the mint; `owed` is what the ledger owes once that one is paid.
        async fn short_public_release_after(
            owed: u64,
            earlier: (TransactionStatus, bool),
            mock: &MockStorage,
        ) -> (
            Result<(), OperatorError>,
            Option<TransactionStatusUpdate>,
            Option<TransactionBuilder>,
        ) {
            let mut case = Case::healthy();
            case.confidential = false;
            case.owed = owed;
            case.earlier = Some(earlier);
            let (mut escrow, _) = healthy();
            escrow.public = 999;
            case.escrow = Some(account_with_confidential(&escrow));
            case.destination = Some(create_mock_token_2022_account_data());
            case.run_on(Arc::new(Storage::Mock(mock.clone()))).await
        }

        /// The reviewer's case: an earlier release paid out but its row is still `Processing`,
        /// so the ledger still owes it. The next short withdrawal waits in `Pending` with the
        /// backoff, and once that release settles it parks as a low public balance.
        #[tokio::test]
        async fn a_short_public_balance_waits_while_a_release_of_the_mint_is_in_flight() {
            let mock = MockStorage::new();
            let (outcome, update, builder) =
                short_public_release_after(10_999, (TransactionStatus::Processing, false), &mock)
                    .await;
            assert!(outcome.is_ok(), "{outcome:?}");
            assert!(
                update.is_none(),
                "must not park: {:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(builder.is_none(), "nothing may be dispatched");
            let row = mock
                .pending_transactions
                .lock()
                .unwrap()
                .iter()
                .find(|t| t.id == 9)
                .cloned()
                .unwrap();
            assert_eq!(row.status, TransactionStatus::Pending);
            assert!(row.not_before.is_some_and(|at| at > Utc::now()));
            assert!(row.wait_started_at.is_some());

            assert_parked(
                short_public_release_after(
                    10_999,
                    (TransactionStatus::Completed, false),
                    &MockStorage::new(),
                )
                .await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
        }

        /// A short public release re-armed by recovery, with its own journal and an optional
        /// earlier release of the mint.
        async fn rearmed_short_release(
            own_journal: (i64, u64),
            earlier: Option<(TransactionStatus, bool)>,
            mock: &MockStorage,
        ) -> (
            Result<(), OperatorError>,
            Option<TransactionStatusUpdate>,
            Option<TransactionBuilder>,
        ) {
            let mut case = Case::healthy();
            case.confidential = false;
            case.owed = 10_999;
            case.earlier = earlier;
            case.own_journal = Some(own_journal);
            let (mut escrow, _) = healthy();
            escrow.public = 999;
            case.escrow = Some(account_with_confidential(&escrow));
            case.destination = Some(create_mock_token_2022_account_data());
            case.run_on(Arc::new(Storage::Mock(mock.clone()))).await
        }

        fn row_9(mock: &MockStorage) -> DbTransaction {
            mock.pending_transactions
                .lock()
                .unwrap()
                .iter()
                .find(|t| t.id == 9)
                .cloned()
                .unwrap()
        }

        /// The reviewer's case: a row re-armed with an expired journal does not wait on
        /// itself. Behind another release it waits in `Pending`, then parks once that settles.
        #[tokio::test]
        async fn a_rearmed_withdrawal_waits_without_blocking_on_its_own_expired_journal() {
            assert_parked(
                rearmed_short_release((100, 400), None, &MockStorage::new()).await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );

            let mock = MockStorage::new();
            let (outcome, update, builder) = rearmed_short_release(
                (100, 400),
                Some((TransactionStatus::Processing, false)),
                &mock,
            )
            .await;
            assert!(outcome.is_ok(), "{outcome:?}");
            assert!(
                update.is_none(),
                "{:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(builder.is_none());
            let row = row_9(&mock);
            assert_eq!(
                row.status,
                TransactionStatus::Pending,
                "not left for recovery"
            );
            assert!(row.not_before.is_some_and(|at| at > Utc::now()));

            assert_parked(
                rearmed_short_release(
                    (100, 400),
                    Some((TransactionStatus::Completed, false)),
                    &MockStorage::new(),
                )
                .await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
        }

        /// An expired attempt that landed is left to recovery rather than requeued.
        #[tokio::test]
        async fn a_rearmed_withdrawal_whose_expired_attempt_landed_is_not_requeued() {
            let mock = MockStorage::new();
            let mut case = Case::healthy();
            case.confidential = false;
            case.owed = 10_999;
            case.earlier = Some((TransactionStatus::Processing, false));
            case.own_journal = Some((100, 400));
            case.own_status = serde_json::json!({"slot": 90, "confirmations": null, "err": null,
                "status": {"Ok": null}, "confirmationStatus": "finalized"});
            let (mut escrow, _) = healthy();
            escrow.public = 999;
            case.escrow = Some(account_with_confidential(&escrow));
            case.destination = Some(create_mock_token_2022_account_data());
            let (outcome, update, builder) =
                case.run_on(Arc::new(Storage::Mock(mock.clone()))).await;
            assert!(outcome.is_ok(), "{outcome:?}");
            assert!(update.is_none());
            assert!(builder.is_none());
            let row = row_9(&mock);
            assert_eq!(row.status, TransactionStatus::Processing);
            assert!(row.not_before.is_none());
        }

        /// A journaled signature that can still land keeps the row `Processing`.
        #[tokio::test]
        async fn a_journaled_withdrawal_with_a_live_signature_is_not_requeued() {
            let mock = MockStorage::new();
            let (outcome, update, builder) = rearmed_short_release(
                (500, 400),
                Some((TransactionStatus::Processing, false)),
                &mock,
            )
            .await;
            assert!(outcome.is_ok(), "{outcome:?}");
            assert!(
                update.is_none(),
                "{:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(builder.is_none());
            let row = row_9(&mock);
            assert_eq!(row.status, TransactionStatus::Processing);
            assert!(row.not_before.is_none());
        }

        /// Once the release records cover the read, a real drain still parks as one.
        #[tokio::test]
        async fn a_drain_parks_once_the_releases_of_the_mint_are_recorded() {
            for earlier in [
                (TransactionStatus::Completed, false),
                (TransactionStatus::Processing, true),
            ] {
                assert_parked(
                    short_public_release_after(50_000, earlier, &MockStorage::new()).await,
                    metrics::BAIL_REASON_ESCROW_DRAINED,
                );
            }
        }

        fn assert_waits(
            result: (
                Result<(), OperatorError>,
                Option<TransactionStatusUpdate>,
                Option<TransactionBuilder>,
            ),
            mock: &MockStorage,
        ) {
            let (outcome, update, builder) = result;
            assert!(outcome.is_ok(), "{outcome:?}");
            assert!(
                update.is_none(),
                "must not park: {:?}",
                update.and_then(|u| u.error_message)
            );
            assert!(builder.is_none(), "nothing may be dispatched");
            let row = row_9(mock);
            assert_eq!(row.status, TransactionStatus::Pending);
            assert!(row.not_before.is_some_and(|at| at > Utc::now()));
        }

        fn waited(minutes: i64) -> Option<chrono::DateTime<Utc>> {
            Some(Utc::now() - chrono::Duration::minutes(minutes))
        }

        /// The reviewer's case: releases of the mint keep landing unrecorded. The row waits
        /// until the ceiling, then parks as a low public balance instead of waiting forever.
        #[tokio::test]
        async fn a_short_public_balance_stops_waiting_for_releases_after_the_ceiling() {
            let in_flight = (TransactionStatus::Processing, false);
            let run = |started: Option<chrono::DateTime<Utc>>, mock: MockStorage| async move {
                let mut case = Case::healthy();
                case.confidential = false;
                case.owed = 10_999;
                case.earlier = Some(in_flight);
                case.wait_started_at = started;
                let (mut escrow, _) = healthy();
                escrow.public = 999;
                case.escrow = Some(account_with_confidential(&escrow));
                case.destination = Some(create_mock_token_2022_account_data());
                case.run_on(Arc::new(Storage::Mock(mock))).await
            };
            let mock = MockStorage::new();
            assert_waits(run(waited(29), mock.clone()).await, &mock);
            assert_parked(
                run(waited(31), MockStorage::new()).await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
        }

        /// A public release of 1,000 against 999 public, whose confidential custody is held
        /// by `escrow`, after waiting since `started`.
        async fn short_release_with_custody(
            escrow: AccountSpec,
            poisoned: bool,
            started: Option<chrono::DateTime<Utc>>,
            mock: &MockStorage,
        ) -> (
            Result<(), OperatorError>,
            Option<TransactionStatusUpdate>,
            Option<TransactionBuilder>,
        ) {
            let mut case = Case::healthy();
            case.confidential = false;
            case.owed = 10_999;
            case.poisoned = poisoned;
            case.wait_started_at = started;
            case.escrow = Some(account_with_confidential(&escrow));
            case.destination = Some(create_mock_token_2022_account_data());
            case.run_on(Arc::new(Storage::Mock(mock.clone()))).await
        }

        /// The reviewer's case: a 2,000-token deposit on a 9-decimal mint raced the last
        /// apply, so the AES copy is stale past the gap search. Custody covers everything.
        fn stale_aes_escrow() -> AccountSpec {
            let keys = cts::keys();
            let mut sim = SimAccount::new(&keys);
            sim.credit(&keys, 10_000, 0);
            sim.apply();
            sim.credit(&keys, 2_000_000_000_000, 0);
            sim.apply();
            let mut escrow = AccountSpec::healthy(&keys, &sim, 999, 10_000);
            escrow.expected_pending_credit_counter = 1;
            escrow.actual_pending_credit_counter = 2;
            escrow
        }

        fn pending_too_large_escrow() -> AccountSpec {
            let keys = cts::keys();
            let mut sim = SimAccount::new(&keys);
            sim.credit(&keys, 10_000, 0);
            sim.apply();
            sim.credit(&keys, 1 << 57, 0);
            AccountSpec::healthy(&keys, &sim, 999, 10_000)
        }

        /// Holds the sender clears on its own wait like an unrecorded release, then park as
        /// a low public balance at the ceiling; neither is proof of a drain.
        #[tokio::test]
        async fn a_short_public_balance_waits_out_a_lagging_custody_hold() {
            for escrow in [stale_aes_escrow(), pending_too_large_escrow()] {
                let mock = MockStorage::new();
                assert_waits(
                    short_release_with_custody(escrow.clone(), false, None, &mock).await,
                    &mock,
                );
                let mock = MockStorage::new();
                assert_waits(
                    short_release_with_custody(escrow.clone(), false, waited(29), &mock).await,
                    &mock,
                );
                assert_parked(
                    short_release_with_custody(escrow, false, waited(31), &MockStorage::new())
                        .await,
                    metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
                );
            }
        }

        /// A poisoned mint's custody cannot be counted, which proves no shortfall.
        #[tokio::test]
        async fn a_short_public_balance_on_a_poisoned_mint_parks_as_low_balance() {
            let (mut escrow, _) = healthy();
            escrow.public = 999;
            assert_parked(
                short_release_with_custody(escrow, true, None, &MockStorage::new()).await,
                metrics::BAIL_REASON_PUBLIC_BALANCE_LOW,
            );
        }

        /// A Token-2022 account with no extensions and an empty public balance.
        pub(super) fn create_mock_token_2022_account_data() -> Vec<u8> {
            let mut data = vec![0u8; spl_token_2022::state::Account::LEN];
            spl_token_2022::state::Account {
                mint: Pubkey::new_unique(),
                owner: Pubkey::new_unique(),
                state: spl_token_2022::state::AccountState::Initialized,
                ..Default::default()
            }
            .pack_into_slice(&mut data);
            data
        }
    }
}
