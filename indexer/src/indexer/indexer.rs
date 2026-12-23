use crate::config::{ProgramType, ReconciliationConfig};
use crate::error::{
    CheckpointError, DataSourceError, IndexerError, ReconciliationError, StorageError,
};
use crate::{
    channel_fence::{verify_channel_fence, FenceVerdict, FenceWait},
    indexer::{
        checkpoint::{CheckpointMsg, CheckpointWriter},
        datasource::common::{datasource::DataSource, types::ProcessorMessage},
        reconciliation::{
            capture_custody_snapshot, reconcile_against_snapshot, run_startup_reconciliation,
        },
        transaction_processor::TransactionProcessor,
    },
    operator::{RetryConfig, RpcClientWithRetry},
    shutdown_utils::{
        cleanup_after_backfill, drain_unless_lock_lost, shutdown_indexer, stop_signal, StopReason,
    },
    storage::common::storage::live_lock::{
        under_live_lock, LiveLockMode, LIVE_LOCK_HEARTBEAT_INTERVAL,
    },
    storage::{PostgresDb, Storage},
    DatasourceType, IndexerConfig, PrivateChannelIndexerConfig, StorageType,
};
use private_channel_metrics::MetricLabel;
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use std::collections::BTreeSet;
use std::time::Duration;

#[cfg(feature = "datasource-rpc")]
use crate::{
    channel_utils::send_guaranteed,
    error::BackfillError,
    indexer::{
        backfill::{BackfillService, StartupRange},
        checkpoint::{
            get_last_checkpoint, live_resume_slot, start_floor, wait_for_checkpoint_commit,
            BACKFILL_START_SETTING, CHECKPOINT_COMMIT_TIMEOUT_SECS, RPC_POLLING_START_SETTING,
        },
    },
    operator::escrow_sweep::CustodySnapshot,
};

#[cfg(all(feature = "datasource-rpc", feature = "datasource-yellowstone"))]
use crate::indexer::backfill::{ensure_startup_anchor, resolve_startup_floor};
use crate::indexer::confidential;

#[cfg(feature = "datasource-rpc")]
use crate::indexer::datasource::rpc_polling::{rpc::RpcPoller, RpcPollingSource};

#[cfg(feature = "datasource-yellowstone")]
use crate::indexer::datasource::yellowstone::YellowstoneSource;
use private_channel_confidential::Keys;
use private_channel_metrics::HealthState;
use solana_sdk::pubkey::Pubkey;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
#[cfg(feature = "datasource-rpc")]
use tracing::warn;
use tracing::{error, info};

/// Buffer depth for both pipeline channels, shared so the two creation sites cannot drift.
const PIPELINE_CHANNEL_CAPACITY: usize = 1000;

/// Which side of the processor, shutdown and startup-fill race fired.
enum Supervision {
    /// The processor task ended on its own, carrying its join result: a clean
    /// stop, a fatal write-exhaustion error, or a panic.
    ProcessorEnded(Result<Result<(), IndexerError>, tokio::task::JoinError>),
    /// A shutdown signal arrived while the processor was still running.
    ShutdownSignalled(std::io::Result<StopReason>),
    /// The startup fill failed, so its range stays unfilled until a restart refills it.
    BackfillFailed(IndexerError),
}

/// How long boot waits for a restored or lagging channel tip to reach the fence slot.
const FENCE_WAIT: FenceWait = FenceWait::UntilTip {
    poll: Duration::from_secs(1),
    budget: Duration::from_secs(600),
};

/// Withdraw role: refuse to start on a channel that no longer holds the block this DB's
/// checkpoint was built on.
async fn verify_fence_at_boot(
    storage: &Storage,
    common_config: &PrivateChannelIndexerConfig,
    indexer_config: &IndexerConfig,
) -> Result<(), IndexerError> {
    let fence = storage.get_channel_fence().await?;
    let commitment = indexer_config
        .rpc_polling
        .as_ref()
        .map(|c| c.commitment)
        .unwrap_or(CommitmentLevel::Confirmed);
    let rpc = RpcClientWithRetry::with_retry_config(
        common_config.rpc_url.clone(),
        RetryConfig::default(),
        CommitmentConfig { commitment },
    );
    match verify_channel_fence(&rpc, fence.as_ref(), FENCE_WAIT).await {
        FenceVerdict::Ok => {
            info!(?fence, "Channel fence verified");
            Ok(())
        }
        FenceVerdict::Mismatch(reason) => {
            crate::metrics::CHANNEL_FENCE_MISMATCH
                .with_label_values(&[ProgramType::Withdraw.as_label()])
                .inc();
            error!("Indexer refusing to start: {reason}");
            Err(IndexerError::ChannelFence { reason })
        }
        FenceVerdict::Unavailable(reason) => {
            error!("Indexer refusing to start, channel fence unchecked: {reason}");
            Err(IndexerError::ChannelFenceUnchecked { reason })
        }
    }
}

/// Wind the checkpoint writer down once the processor has ended.
///
/// Closing its channel is the writer's cue to flush, which is what a restart needs. A lost
/// lock turns that into a hazard: a resync may already be dropping these tables, and the
/// flush would commit a durable frontier over the rebuild. So the writer is aborted
/// instead, which costs no more than an abrupt kill since the durable checkpoint stands.
async fn finish_checkpoint_writer(
    lock_lost: &CancellationToken,
    checkpoint_tx: mpsc::Sender<CheckpointMsg>,
    checkpoint_handle: tokio::task::JoinHandle<()>,
) {
    if lock_lost.is_cancelled() {
        error!("Live-state lock lost; abandoning the checkpoint flush");
        checkpoint_handle.abort();
        return;
    }
    drop(checkpoint_tx);
    let _ = tokio::time::timeout(Duration::from_secs(5), checkpoint_handle).await;
}

/// Stop the writers without a flush if the lock is already gone; true when it did.
async fn abandon_writers_on_lost_lock(
    lock_lost: &CancellationToken,
    writers: &[tokio::task::AbortHandle],
) -> bool {
    if !lock_lost.is_cancelled() {
        return false;
    }
    error!("Live-state lock lost; stopping without draining");
    crate::shutdown_utils::abort_and_await_writers(writers).await;
    true
}

/// How long a fill that failed to send waits for the processor it suspects of dying.
const PROCESSOR_ROOT_CAUSE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Turn a failed fill into the processor's ending when the processor caused it.
/// A send failure means the receiver is gone, so the processor gets a bounded wait,
/// which a lost live-state lock cuts short by stopping the writers.
async fn attribute_backfill_failure(
    fill_err: IndexerError,
    processor: &mut tokio::task::JoinHandle<Result<(), IndexerError>>,
    wait: std::time::Duration,
    lock_lost: &CancellationToken,
    cancellation_token: &CancellationToken,
    writers: &[tokio::task::AbortHandle],
) -> Result<Supervision, IndexerError> {
    use crate::error::BackfillError::ChannelSend;
    let send_failed = matches!(
        fill_err,
        IndexerError::Backfill(ChannelSend(_))
            | IndexerError::DataSource(DataSourceError::Backfill(ChannelSend(_)))
    );
    if !send_failed && !processor.is_finished() {
        return Ok(Supervision::BackfillFailed(fill_err));
    }
    let waited = drain_unless_lock_lost(
        lock_lost,
        cancellation_token,
        writers,
        tokio::time::timeout(wait, &mut *processor),
    )
    .await
    .inspect_err(|_| {
        error!(
            "Startup backfill failed before the lock was lost: {}",
            fill_err
        )
    })?;
    Ok(match waited {
        // A clean stop cannot happen while run() holds a sender; keep the fill error.
        Ok(Ok(Ok(()))) => Supervision::ProcessorEnded(Ok(Err(fill_err))),
        Ok(res) => Supervision::ProcessorEnded(res),
        Err(_) => Supervision::BackfillFailed(fill_err),
    })
}

/// Race the processor against the shutdown signal and the startup fill, in that biased order.
/// A processor error is the root cause, and a lock seen lost here never reaches a drain.
async fn supervise(
    processor_handle: &mut tokio::task::JoinHandle<Result<(), IndexerError>>,
    shutdown: impl std::future::Future<Output = std::io::Result<StopReason>>,
    backfill: impl std::future::Future<Output = IndexerError>,
) -> Supervision {
    tokio::select! {
        biased;
        res = &mut *processor_handle => Supervision::ProcessorEnded(res),
        sig = shutdown => Supervision::ShutdownSignalled(sig),
        err = backfill => Supervision::BackfillFailed(err),
    }
}

/// Resolves only if the startup fill fails or panics; otherwise it stays pending forever.
async fn backfill_failure(
    task: Option<&mut tokio::task::JoinHandle<Result<(), IndexerError>>>,
) -> IndexerError {
    let Some(handle) = task else {
        return std::future::pending().await;
    };
    match handle.await {
        Ok(Ok(())) => std::future::pending().await,
        Ok(Err(e)) => e,
        Err(join_err) => {
            error!("Startup backfill task panicked: {:?}", join_err);
            IndexerError::BackfillPanicked
        }
    }
}

/// Metric label for the live-state lock this role holds.
const INDEXER_LOCK_ROLE: &str = "indexer";

/// Reconcile attempts before a mismatch is treated as real rather than as a deposit that
/// landed while startup was still catching up.
#[cfg(feature = "datasource-rpc")]
const RECONCILE_MAX_ATTEMPTS: u32 = 3;

/// Pause between reconcile attempts, so the next one has new slots to pull in.
#[cfg(all(feature = "datasource-rpc", not(test)))]
const RECONCILE_RETRY_DELAY_MS: u64 = 2_000;
#[cfg(all(feature = "datasource-rpc", test))]
const RECONCILE_RETRY_DELAY_MS: u64 = 10;

/// Whether another attempt could clear this: a mismatch the next fill may explain, or a
/// custody read from a node not yet caught up (behind the ledger, stale or unsettled).
/// Anything else, a supply breach included, compares the same numbers every time.
#[cfg(feature = "datasource-rpc")]
fn reconcile_error_may_clear(error: &IndexerError) -> bool {
    matches!(
        error,
        IndexerError::Reconciliation(
            ReconciliationError::MismatchExceedsThreshold { .. }
                | ReconciliationError::CustodyBehindLedger { .. }
                | ReconciliationError::CustodySlotUnsettled { .. }
                | ReconciliationError::CustodyStale { .. }
        )
    )
}

/// Compare on-chain escrow custody against the indexed ledger.
///
/// A non-escrow program has no custody to check and returns immediately. The instance id
/// is validated once at startup, so its absence here can only mean a non-escrow program.
async fn reconcile_escrow(
    config: &ReconciliationConfig,
    common_config: &PrivateChannelIndexerConfig,
    storage: &Arc<Storage>,
    confidential_keys: Option<&Keys>,
) -> Result<(), IndexerError> {
    let Some(instance_id) = common_config.escrow_instance_id else {
        return Ok(());
    };

    run_startup_reconciliation(
        config,
        common_config.program_type,
        storage,
        &common_config.rpc_url,
        // For the escrow indexer, source_rpc_url is the channel (gateway) handle used
        // only for the supply invariant; None skips it.
        common_config.source_rpc_url.as_deref(),
        &instance_id,
        confidential_keys,
    )
    .await
}

/// Compare custody captured before the fill against the ledger it has since caught up to.
#[cfg(feature = "datasource-rpc")]
async fn reconcile_escrow_against(
    config: &ReconciliationConfig,
    common_config: &PrivateChannelIndexerConfig,
    storage: &Arc<Storage>,
    snapshot: &CustodySnapshot,
    confidential_keys: Option<&Keys>,
) -> Result<(), IndexerError> {
    let Some(instance_id) = common_config.escrow_instance_id else {
        return Ok(());
    };

    reconcile_against_snapshot(
        config,
        common_config.program_type,
        storage,
        &common_config.rpc_url,
        common_config.source_rpc_url.as_deref(),
        &instance_id,
        snapshot,
        confidential_keys,
    )
    .await
}

/// Work out the startup range, refusing to start rather than running past an unfilled gap.
#[cfg(feature = "datasource-rpc")]
async fn resolve_startup_range(
    backfill_service: &BackfillService,
) -> Result<StartupRange, IndexerError> {
    backfill_service.resolve_range().await.inspect_err(|e| {
        error!(
            "Backfill range resolution failed; refusing to start rather than running ungated \
             past the unfilled gap: {}",
            e
        );
    })
}

/// Arm the checkpoint gate to the range about to be filled.
///
/// Sent in band on the instruction channel, so the gate is always applied before any slot
/// the fill emits and can never be leapfrogged by one that arrives first.
#[cfg(feature = "datasource-rpc")]
async fn arm_backfill_gate(
    instruction_tx: &mpsc::Sender<ProcessorMessage>,
    program_type: ProgramType,
    from_slot: u64,
    target: u64,
) -> Result<(), IndexerError> {
    send_guaranteed(
        instruction_tx,
        ProcessorMessage::Regate {
            program_type,
            from: from_slot,
            target,
        },
        "Regate (startup backfill)",
    )
    .await
    .map_err(|e| IndexerError::Backfill(BackfillError::ChannelSend(e)))
}

/// Arm the gate and fill the range, returning once every slot has been sent.
#[cfg(feature = "datasource-rpc")]
async fn arm_and_fill(
    backfill_service: &BackfillService,
    instruction_tx: &mpsc::Sender<ProcessorMessage>,
    program_type: ProgramType,
    from_slot: u64,
    target: u64,
) -> Result<(), IndexerError> {
    arm_backfill_gate(instruction_tx, program_type, from_slot, target).await?;
    backfill_service
        .run_range(from_slot, target, instruction_tx.clone())
        .await
}

/// Build the service that resolves and fills the startup range.
#[cfg(feature = "datasource-rpc")]
fn build_backfill_service(
    storage: Arc<Storage>,
    common_config: &PrivateChannelIndexerConfig,
    indexer_config: &IndexerConfig,
) -> Result<BackfillService, IndexerError> {
    let rpc_polling_config =
        indexer_config
            .rpc_polling
            .as_ref()
            .ok_or_else(|| DataSourceError::InvalidConfig {
                reason: "RPC polling config required for backfill".to_string(),
            })?;

    let rpc_poller = Arc::new(RpcPoller::new(
        indexer_config.backfill.rpc_url.clone(),
        rpc_polling_config.encoding,
        rpc_polling_config.commitment,
    ));

    // Startup backfill runs unattended on every process start and its failure exits the
    // process, so it needs the same archival re-fetch the live paths have; without it a
    // recoverable slot becomes a boot loop. Empty means unset (env renders "" for an
    // unconfigured var).
    let fallback_poller = common_config
        .fallback_rpc_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(|url| {
            Arc::new(RpcPoller::new(
                url.to_string(),
                rpc_polling_config.encoding,
                rpc_polling_config.commitment,
            ))
        });

    Ok(BackfillService::new(
        storage,
        rpc_poller,
        common_config.program_type,
        indexer_config.backfill.clone(),
        common_config.escrow_instance_id,
    )
    .with_fallback_poller(fallback_poller))
}

/// Spawn the processor that turns decoded instructions into rows and checkpoint updates.
fn spawn_transaction_processor(
    storage: Arc<Storage>,
    checkpoint_tx: mpsc::Sender<CheckpointMsg>,
    instruction_rx: mpsc::Receiver<ProcessorMessage>,
    escrow_instance_id: Option<Pubkey>,
    health: Option<Arc<HealthState>>,
    confidential_keys: Option<Arc<Keys>>,
    foreign_mints: BTreeSet<String>,
) -> tokio::task::JoinHandle<Result<(), IndexerError>> {
    let mut transaction_processor = TransactionProcessor::new(storage, checkpoint_tx)
        .with_confidential_keys(confidential_keys)
        .with_foreign_mints(foreign_mints);
    // Wire the escrow instance scope. Config validation guarantees Some for the
    // Escrow program; None here means the Withdraw program, where no instance
    // scoping applies.
    if let Some(instance_id) = escrow_instance_id {
        transaction_processor = transaction_processor.with_escrow_instance_id(instance_id);
    }
    if let Some(h) = health {
        transaction_processor = transaction_processor.with_health(h);
    }
    tokio::spawn(transaction_processor.start(instruction_rx))
}

/// Run a one-shot backfill and exit, with no live datasource behind it.
///
/// This owns the whole short-lived pipeline. The processor is the only component that
/// writes rows and the only source of checkpoint updates, so it has to be running before
/// the fill starts: with nothing draining the instruction channel the fill either fills
/// the buffer and parks forever or finishes and has its whole output dropped unread.
#[cfg(feature = "datasource-rpc")]
#[allow(clippy::too_many_arguments)]
async fn run_backfill_only(
    backfill_service: BackfillService,
    storage: Arc<Storage>,
    program_type: ProgramType,
    escrow_instance_id: Option<Pubkey>,
    configured_start_slot: Option<u64>,
    live_lock_lost: CancellationToken,
    confidential_keys: Option<Arc<Keys>>,
    foreign_mints: BTreeSet<String>,
) -> Result<(), IndexerError> {
    // Resolve first and fail closed: with no live stream there is no ungated fallback.
    let range = backfill_service.resolve_range().await?;

    // A floor above the durable checkpoint means the slots in between are outside the
    // fill, yet the gated writer seeds its frontier at that floor and would walk it to
    // the target, committing a checkpoint over slots nothing ever fetched. Absence of a
    // checkpoint is the one case a configured start slot may set the floor: it is
    // initializing a ledger, not skipping one.
    if let Some(committed) = get_last_checkpoint(&storage, program_type).await? {
        if range.anchor > committed {
            return Err(IndexerError::Checkpoint(
                CheckpointError::StartSlotAheadOfCheckpoint {
                    setting: "indexer.backfill.start_slot",
                    program_type: program_type.as_label(),
                    start_slot: configured_start_slot.unwrap_or(range.anchor + 1),
                    checkpoint: committed,
                },
            ));
        }
    }

    let (instruction_tx, instruction_rx) = mpsc::channel(PIPELINE_CHANNEL_CAPACITY);
    let (checkpoint_tx, checkpoint_rx) = mpsc::channel(PIPELINE_CHANNEL_CAPACITY);

    // Gating to the fill range keeps a failed slot from being leapfrogged by a later one.
    let mut checkpoint_writer = CheckpointWriter::new(storage.clone());
    if let Some((from_slot, target)) = range.gap {
        checkpoint_writer = checkpoint_writer.with_gate(from_slot, target);
    }
    let checkpoint_handle = checkpoint_writer.start(checkpoint_rx);
    info!("CheckpointWriter service started");

    // Health is deliberately left unwired. The indexer health contract demands continuous
    // progress on a 30 second window, which fits a live stream but not a one-shot job:
    // an ordinary slow stretch here, such as a block fetch riding out its retries, would
    // report the process unhealthy and invite a supervisor to restart a repair that is
    // still making progress. A run that never reports progress stays healthy instead.
    let processor_handle = spawn_transaction_processor(
        storage.clone(),
        checkpoint_tx.clone(),
        instruction_rx,
        escrow_instance_id,
        None,
        confidential_keys,
        foreign_mints,
    );
    info!("TransactionProcessor task spawned");

    // Kept so the loss branch below can stop both writers after their join handles have
    // moved into the run future.
    let processor_abort = processor_handle.abort_handle();
    let checkpoint_abort = checkpoint_handle.abort_handle();

    // Everything that writes to the database, as one future. The whole of it is watched
    // below, not just the fill: the checkpoint flush at the end is the most dangerous
    // write here, since a durable frontier committed over a database a resync is
    // rebuilding leaves no gap for a later run to detect.
    let run_fill = async move {
        // Held, not propagated, so the drain below still runs and a partial fill keeps its slots.
        let fill_result = match range.gap {
            Some((from_slot, target)) => {
                backfill_service
                    .run_range(from_slot, target, instruction_tx.clone())
                    .await
            }
            None => {
                info!("No backfill gap to fill");
                Ok(())
            }
        };

        // Releasing the last sender is what ends the processor's receive loop.
        drop(instruction_tx);
        let processor_result = match processor_handle.await {
            Ok(result) => result,
            Err(join_err) => {
                error!("TransactionProcessor task panicked: {:?}", join_err);
                Err(IndexerError::ProcessorPanicked)
            }
        };

        info!("Backfill completed, performing graceful cleanup...");
        // The processor is joined above rather than here for a reason worth stating: it holds
        // a clone of the checkpoint sender, so the writer cannot see its channel close while
        // the processor is alive. Draining first would burn the full drain timeout and then
        // flush a frontier missing every slot the processor had not finished writing yet.
        let cleanup_result = cleanup_after_backfill(
            checkpoint_handle,
            checkpoint_tx,
            storage,
            range.gap.map(|(_, target)| (program_type, target)),
        )
        .await;

        // Order of reporting matters because these failures cause one another. A processor
        // that gives up on a write drops the instruction receiver, which the fill then sees
        // as a send failure, and both leave the checkpoint short of its target. Reporting the
        // processor first names the database error that actually started it, instead of
        // pointing an operator at the channel or at the completeness check downstream of it.
        processor_result?;
        fill_result?;
        cleanup_result
    };

    // A lost lock means a resync may already be dropping these tables, so stop writing
    // rather than race it. The run is repeatable and the durable checkpoint stands, so a
    // rerun resumes from it once the rebuild has finished.
    tokio::select! {
        biased;
        _ = live_lock_lost.cancelled() => {
            error!("Live-state lock lost during the backfill; stopping it");
            // Stopped outright rather than drained. Closing the checkpoint channel is the
            // writer's cue to flush what it has, which is exactly the write that must not
            // land on a database being rebuilt underneath us. Waited on, because returning
            // frees the lock and an aborted write can still be in flight.
            crate::shutdown_utils::abort_and_await_writers(&[processor_abort, checkpoint_abort])
                .await;
            Err(IndexerError::Storage(StorageError::LiveStateLockLost))
        }
        result = run_fill => result,
    }
}

/// Scheme, host and port only: provider URLs carry their API key in the path or query.
fn redact_url(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(u) => {
            let port = u.port().map(|p| format!(":{p}")).unwrap_or_default();
            let tail = if u.path().trim_matches('/').is_empty() && u.query().is_none() {
                ""
            } else {
                "/<redacted>"
            };
            format!(
                "{}://{}{}{}",
                u.scheme(),
                u.host_str().unwrap_or(""),
                port,
                tail
            )
        }
        Err(_) => "<unparseable>".to_string(),
    }
}

pub async fn run(
    common_config: PrivateChannelIndexerConfig,
    indexer_config: IndexerConfig,
    health: Option<Arc<HealthState>>,
) -> Result<(), IndexerError> {
    info!("Starting PrivateChannel Indexer");
    info!("Program: {:?}", common_config.program_type);
    info!("Datasource: {:?}", indexer_config.datasource_type);
    info!("Storage: {:?}", common_config.storage_type);
    info!("RPC URL: {}", redact_url(&common_config.rpc_url));
    info!("Backfill enabled: {}", indexer_config.backfill.enabled);

    // Checked here rather than in the binary so every entry point is covered, including
    // embedders that call run() directly. Needs both halves: the fallback is configured on
    // `common`, the block source it must differ from depends on the datasource.
    crate::config::validate_fallback_endpoint(&common_config, &indexer_config)
        .map_err(|reason| DataSourceError::InvalidConfig { reason })?;
    crate::config::reject_placeholder_instance(common_config.escrow_instance_id)
        .map_err(|reason| DataSourceError::InvalidConfig { reason })?;

    // The binary validates too; repeated so embedders get the same refusal before storage opens.
    common_config
        .postgres
        .validate()
        .map_err(|reason| DataSourceError::InvalidConfig { reason })?;
    indexer_config
        .validate()
        .map_err(|reason| DataSourceError::InvalidConfig { reason })?;
    crate::config::validate_withdraw_datasource(&common_config, &indexer_config)
        .map_err(|reason| DataSourceError::InvalidConfig { reason })?;

    // 1. Initialize storage
    let storage: Arc<Storage> = match common_config.storage_type {
        StorageType::Postgres => Arc::new(Storage::Postgres(
            PostgresDb::new(&common_config.postgres)
                .await
                .map_err(|e| IndexerError::Storage(e.into()))?,
        )),
    };

    // The token every stop reason funnels into, created here so the live-state lock
    // can cancel it. Do not move this below the lock: a lost lock would then have
    // nothing to cancel.
    let cancellation_token = CancellationToken::new();

    // Take the live-state lock before touching the schema. A resync rebuilding this
    // database holds it exclusively, and starting underneath one would write rows into
    // tables it is about to drop. Held for the whole run, so a resync cannot start
    // either. Refusing here is the point: the supervisor retries once the resync exits.
    // The lock gets a token of its own so a lost lock stays distinguishable from an
    // interrupt at the shutdown site. The two earn different treatment: only one of them
    // means a resync may already be dropping the tables underneath us.
    let live_lock_lost = CancellationToken::new();
    let _live_lock = storage
        .try_acquire_live_lock(
            LiveLockMode::Shared,
            INDEXER_LOCK_ROLE,
            live_lock_lost.clone(),
            LIVE_LOCK_HEARTBEAT_INTERVAL,
        )
        .await
        .inspect_err(|e| error!("Indexer refusing to start: {}", e))?;

    under_live_lock(&live_lock_lost, storage.init_schema()).await?;
    // A resync that deleted rows and died no longer holds the lock; its marker is what stops us.
    under_live_lock(&live_lock_lost, storage.ensure_no_unfinished_resync())
        .await
        .inspect_err(|e| error!("Indexer refusing to start: {}", e))?;
    info!("Storage initialized");

    // Confidential keys: optional until an escrow account is configured, then required and
    // checked against the configured accounts. The withdraw indexer never decrypts.
    let (confidential_keys, foreign_mints) =
        match (common_config.program_type, common_config.escrow_instance_id) {
            (ProgramType::Escrow, Some(instance)) => {
                let keys = confidential::load_keys()?;
                let pinned = confidential::load_pinned_pubkey()?;
                // rpc_url is Solana for the escrow indexer, where the escrow accounts live.
                let source = confidential::RpcEscrowKeySource {
                    rpc: Arc::new(
                        crate::operator::utils::RpcClientWithRetry::with_retry_config(
                            common_config.rpc_url.clone(),
                            crate::operator::utils::RetryConfig::default(),
                            solana_commitment_config::CommitmentConfig::confirmed(),
                        ),
                    ),
                };
                let foreign = under_live_lock(
                    &live_lock_lost,
                    confidential::check_keys_at_boot(
                        &storage,
                        keys.as_deref(),
                        pinned,
                        &source,
                        &instance,
                    ),
                )
                .await
                .inspect_err(|e| error!("Indexer refusing to start: {}", e))?;
                (keys, foreign)
            }
            // A missing instance is refused just below.
            _ => (None, BTreeSet::new()),
        };

    // The withdraw indexer DB must never be ahead of the channel. Checked once, before any
    // block is read. A restore done while it runs is not caught: every service must be stopped.
    if common_config.program_type == ProgramType::Withdraw {
        under_live_lock(
            &live_lock_lost,
            verify_fence_at_boot(&storage, &common_config, &indexer_config),
        )
        .await?;
    }

    // 2. Validate the escrow reconciliation wiring before doing any work.
    //
    // Only the config check runs here. The reconciliation itself compares on-chain
    // custody against the database, so it has to wait until backfill has finished
    // importing whatever the database is missing; running it first compares live
    // custody against a ledger that is knowingly stale. This check has no such
    // dependency, so keeping it here makes a misconfiguration fail in milliseconds
    // instead of after a full backfill.
    let backfill_only =
        indexer_config.backfill.enabled && indexer_config.backfill.exit_after_backfill;
    match (common_config.program_type, common_config.escrow_instance_id) {
        (ProgramType::Escrow, None) => {
            return Err(IndexerError::Reconciliation(
                ReconciliationError::InvalidPubkey {
                    pubkey: "<missing>".to_string(),
                    reason: "escrow_instance_id is required for escrow reconciliation".to_string(),
                },
            ));
        }
        // rpc_url is Solana for the escrow indexer, where the instance lives.
        (ProgramType::Escrow, Some(instance)) => {
            let solana_rpc = crate::operator::utils::RpcClientWithRetry::with_retry_config(
                common_config.rpc_url.clone(),
                crate::operator::utils::RetryConfig::default(),
                solana_commitment_config::CommitmentConfig::confirmed(),
            );
            under_live_lock(&live_lock_lost, async {
                use crate::operator::utils::InstanceCheckError;
                crate::operator::utils::verify_escrow_instance(&solana_rpc, &instance)
                    .await
                    .map_err(|e| {
                        IndexerError::from(match e {
                            InstanceCheckError::Unreadable(reason) => {
                                DataSourceError::Rpc(crate::error::DataSourceRpcError::Protocol {
                                    reason,
                                })
                            }
                            InstanceCheckError::Invalid(reason) => {
                                DataSourceError::InvalidConfig { reason }
                            }
                        })
                    })
            })
            .await?;
        }
        _ => {
            info!("Startup reconciliation skipped (non-escrow program)");
        }
    }

    if backfill_only {
        info!("Startup reconciliation skipped (backfill-only mode)");
    } else if !indexer_config.backfill.enabled {
        // No import is configured, so the ledger will not get any more complete than it
        // is right now and the comparison is as meaningful here as anywhere.
        under_live_lock(
            &live_lock_lost,
            reconcile_escrow(
                &indexer_config.reconciliation,
                &common_config,
                &storage,
                confidential_keys.as_deref(),
            ),
        )
        .await?;
    }

    // 3. Backfill-only mode is self-contained: it gates the writer to the fill range,
    //    runs the fill and exits. Nothing below this point applies to it.
    if backfill_only {
        #[cfg(not(feature = "datasource-rpc"))]
        return Err(DataSourceError::InvalidConfig {
            reason: "Datasource rpc needs to be enabled for backfilling".to_string(),
        }
        .into());

        #[cfg(feature = "datasource-rpc")]
        {
            let backfill_service =
                build_backfill_service(storage.clone(), &common_config, &indexer_config)?;

            return run_backfill_only(
                backfill_service,
                storage.clone(),
                common_config.program_type,
                common_config.escrow_instance_id,
                indexer_config.backfill.start_slot,
                live_lock_lost.clone(),
                confidential_keys.clone(),
                foreign_mints,
            )
            .await;
        }
    }

    // 4a. Create channels. Below the block above because backfill-only returns without
    //     them: it owns a short-lived pipeline and builds its own pair.
    let (instruction_tx, instruction_rx) = mpsc::channel(PIPELINE_CHANNEL_CAPACITY);
    let (checkpoint_tx, checkpoint_rx) = mpsc::channel(PIPELINE_CHANNEL_CAPACITY);

    // 4b. Start the checkpoint writer ungated. When a fill runs below it arms the gate
    //     in-band with a Regate that rides ahead of the slots it protects, which also
    //     lets a second attempt re-arm over a range the first one did not cover.
    let checkpoint_handle = CheckpointWriter::new(storage.clone()).start(checkpoint_rx);
    info!("CheckpointWriter service started");

    // 4c. Start the processor before any fill, because the fill blocks on a full
    //     instruction channel and nothing else drains it. Until the datasource starts
    //     the processor simply parks waiting for messages.
    let mut processor_handle = spawn_transaction_processor(
        storage.clone(),
        checkpoint_tx.clone(),
        instruction_rx,
        common_config.escrow_instance_id,
        health.clone(),
        confidential_keys.clone(),
        foreign_mints,
    );

    // First slot the live RPC source must request, captured from the backfill range so
    // both producers share one boundary. None when backfill is disabled or resolves no
    // range, in which case the datasource falls back to the configured from_slot.
    #[cfg(feature = "datasource-rpc")]
    let mut rpc_live_start_slot: Option<u64> = None;

    // Floor of the resolved startup range; None makes the anchor fall back to the chain tip.
    #[cfg(all(feature = "datasource-rpc", feature = "datasource-yellowstone"))]
    let mut startup_anchor_hint: Option<u64> = None;

    // Startup fill that runs alongside the live source; supervised below so its failure exits.
    let mut backfill_task: Option<tokio::task::JoinHandle<Result<(), IndexerError>>> = None;

    // 4d. Fill the missing range. An escrow indexer waits for that fill to become durable
    // and reconciles before the stream starts; every other program type keeps the fill
    // alongside the stream, as it was before, since it has no custody to compare against
    // and nothing to gain from booting later.
    //
    // On the escrow path custody is captured BEFORE the fill and the ledger is compared
    // against it bounded to the slot it was read at. Reading custody afterwards would
    // judge a ledger frozen at the fill target against a chain that had moved on, and any
    // deposit finalizing in between would fail the boot at the default zero tolerance.
    //
    // Waiting for the checkpoint, not merely for the fill to return, is what makes
    // "caught up" verifiable: the gate only lets the checkpoint reach the target once
    // every slot below it has been written.
    //
    // The loop is the safety net for the two things a single snapshot cannot pin down:
    // the sweep's two per-program calls can land on different slots, and a node can answer
    // from behind our own checkpoint. Both clear on a re-read. A mismatch that backfilling
    // cannot explain still fails the boot on the final attempt.
    if indexer_config.backfill.enabled {
        #[cfg(not(feature = "datasource-rpc"))]
        return Err(DataSourceError::InvalidConfig {
            reason: "Datasource rpc needs to be enabled for backfilling".to_string(),
        }
        .into());

        #[cfg(feature = "datasource-rpc")]
        {
            let startup_fill = async {
                let backfill_service =
                    build_backfill_service(storage.clone(), &common_config, &indexer_config)?;

                // Settle the configured floor before any network call. It reads one config
                // field and one row, so surfacing it first keeps a misconfiguration from
                // being reported as whatever RPC failure happened to be hit on the way.
                start_floor(
                    BACKFILL_START_SETTING,
                    common_config.program_type,
                    get_last_checkpoint(&storage, common_config.program_type).await?,
                    indexer_config.backfill.start_slot,
                )?;

                // Only an escrow indexer has custody to compare against, so only it has a
                // reason to hold the stream back until the fill is durable.
                match common_config.escrow_instance_id {
                    Some(instance_id) => {
                        for attempt in 1..=RECONCILE_MAX_ATTEMPTS {
                            // A sweep that never settled on one slot gets the same second
                            // chance a mismatch does: the node was moving under it, and the
                            // next sweep may catch it still. Anything else is fatal here.
                            // Custody may not be older than what the ledger already holds.
                            let ledger_floor =
                                get_last_checkpoint(&storage, common_config.program_type)
                                    .await?
                                    .unwrap_or(0);
                            let snapshot = match capture_custody_snapshot(
                                &common_config.rpc_url,
                                &instance_id,
                                ledger_floor,
                            )
                            .await
                            {
                                Ok(snapshot) => snapshot,
                                Err(e)
                                    if attempt < RECONCILE_MAX_ATTEMPTS
                                        && reconcile_error_may_clear(&e) =>
                                {
                                    warn!(
                                        "Startup reconciliation attempt {}/{} could not take a \
                                     custody snapshot, re-reading: {}",
                                        attempt, RECONCILE_MAX_ATTEMPTS, e
                                    );
                                    tokio::time::sleep(Duration::from_millis(
                                        RECONCILE_RETRY_DELAY_MS,
                                    ))
                                    .await;
                                    continue;
                                }
                                Err(e) => return Err(e),
                            };

                            // The ledger must not already sit above the reading it is about to
                            // be judged by. If it does, the node is answering from behind us
                            // and there is no slot at which the two can be compared, so refuse
                            // rather than reach a verdict from an incomplete custody view.
                            let committed =
                                get_last_checkpoint(&storage, common_config.program_type)
                                    .await?
                                    .unwrap_or(0);
                            if snapshot.slot < committed {
                                let behind = IndexerError::Reconciliation(
                                    ReconciliationError::CustodyBehindLedger {
                                        snapshot_slot: snapshot.slot,
                                        committed,
                                    },
                                );
                                if attempt < RECONCILE_MAX_ATTEMPTS {
                                    warn!(
                                        "Startup reconciliation attempt {}/{}: {}, re-reading",
                                        attempt, RECONCILE_MAX_ATTEMPTS, behind
                                    );
                                    tokio::time::sleep(Duration::from_millis(
                                        RECONCILE_RETRY_DELAY_MS,
                                    ))
                                    .await;
                                    continue;
                                }
                                return Err(behind);
                            }

                            let range = resolve_startup_range(&backfill_service).await?;

                            // The floor, never the target: the range above it is not filled yet.
                            #[cfg(feature = "datasource-yellowstone")]
                            {
                                startup_anchor_hint = Some(range.anchor);
                            }

                            // Fill up to the snapshot's slot rather than the chain tip. Stopping
                            // exactly where custody was measured is what makes the comparison
                            // total: the ledger ends at that slot, custody describes that slot,
                            // and there is no band of rows above it that the comparison would
                            // have to leave unexamined.
                            let ledger_end = if snapshot.slot > range.anchor {
                                arm_and_fill(
                                    &backfill_service,
                                    &instruction_tx,
                                    common_config.program_type,
                                    range.anchor,
                                    snapshot.slot,
                                )
                                .await?;

                                wait_for_checkpoint_commit(
                                    &storage,
                                    common_config.program_type,
                                    snapshot.slot,
                                    Duration::from_secs(CHECKPOINT_COMMIT_TIMEOUT_SECS),
                                )
                                .await?;
                                info!("Backfill completed successfully");
                                snapshot.slot
                            } else {
                                info!("No backfill gap; checkpoint writer left ungated");
                                range.anchor
                            };

                            // One past whatever the ledger now covers. The fill stopped short of
                            // the tip, so the resolved live start would leave everything between
                            // the two unread by either producer.
                            rpc_live_start_slot = Some(ledger_end + 1);

                            match reconcile_escrow_against(
                                &indexer_config.reconciliation,
                                &common_config,
                                &storage,
                                &snapshot,
                                confidential_keys.as_deref(),
                            )
                            .await
                            {
                                Ok(()) => break,
                                Err(e)
                                    if attempt < RECONCILE_MAX_ATTEMPTS
                                        && reconcile_error_may_clear(&e) =>
                                {
                                    warn!(
                                        "Startup reconciliation attempt {}/{} did not balance, \
                                     retrying with a freshly read custody snapshot: {}",
                                        attempt, RECONCILE_MAX_ATTEMPTS, e
                                    );
                                    // Worth repeating only once the node has had a moment to
                                    // settle; an immediate re-read would compare the same two
                                    // numbers and burn the attempt for nothing.
                                    tokio::time::sleep(Duration::from_millis(
                                        RECONCILE_RETRY_DELAY_MS,
                                    ))
                                    .await;
                                }
                                Err(e) => return Err(e),
                            }
                        }
                    }
                    None => {
                        let range = resolve_startup_range(&backfill_service).await?;
                        rpc_live_start_slot = Some(range.live_start_slot);
                        #[cfg(feature = "datasource-yellowstone")]
                        {
                            startup_anchor_hint = Some(range.anchor);
                        }

                        if let Some((from_slot, target)) = range.gap {
                            // Armed out here rather than inside the task so the gate is in
                            // place before the datasource below can emit its first slot.
                            arm_backfill_gate(
                                &instruction_tx,
                                common_config.program_type,
                                from_slot,
                                target,
                            )
                            .await?;

                            let instruction_tx_clone = instruction_tx.clone();
                            backfill_task = Some(tokio::spawn(async move {
                                backfill_service
                                    .run_range(from_slot, target, instruction_tx_clone)
                                    .await
                                    .inspect(|()| info!("Backfill completed successfully"))
                            }));
                        } else {
                            info!("No backfill gap; checkpoint writer left ungated");
                        }
                    }
                }
                Ok::<(), IndexerError>(())
            };

            // The fill writes rows and then blocks until a durable checkpoint lands, so a
            // lock lost part way through means a resync may already be dropping the tables
            // underneath both writes. Stop rather than finish and commit over the rebuild.
            tokio::select! {
                biased;
                _ = live_lock_lost.cancelled() => {
                    error!("Live-state lock lost during the startup fill; stopping without draining");
                    crate::shutdown_utils::abort_and_await_writers(&[
                        processor_handle.abort_handle(),
                        checkpoint_handle.abort_handle(),
                    ])
                    .await;
                    return Err(IndexerError::Storage(StorageError::LiveStateLockLost));
                }
                result = startup_fill => result?,
            }
        }
    }

    // 6. Build and start the datasource. The Yellowstone build writes the startup anchor while
    //    the writers above run, so a lock lost here stops them all without a drain.
    let mut build_writers = vec![
        processor_handle.abort_handle(),
        checkpoint_handle.abort_handle(),
    ];
    if let Some(task) = &backfill_task {
        build_writers.push(task.abort_handle());
    }
    let build = async {
        let mut datasource: Box<dyn DataSource> = match indexer_config.datasource_type {
            #[cfg(feature = "datasource-rpc")]
            DatasourceType::RpcPolling => {
                let rpc_config = indexer_config.rpc_polling.as_ref().ok_or_else(|| {
                    DataSourceError::InvalidConfig {
                        reason: "RPC polling config required for RpcPolling datasource".to_string(),
                    }
                })?;

                // A fill is what recovers slots below wherever the stream starts. Without one
                // the stream is the only producer, so it has to resume from the checkpoint
                // rather than the tip it would otherwise default to.
                let live_start_slot = match rpc_live_start_slot {
                    Some(resolved) => Some(resolved),
                    None => {
                        let checkpoint =
                            get_last_checkpoint(&storage, common_config.program_type).await?;
                        start_floor(
                            RPC_POLLING_START_SETTING,
                            common_config.program_type,
                            checkpoint,
                            rpc_config.from_slot,
                        )?;
                        live_resume_slot(checkpoint, rpc_config.from_slot)
                    }
                };

                let mut source = RpcPollingSource::new(
                    common_config.rpc_url.clone(),
                    live_start_slot,
                    rpc_config.poll_interval_ms,
                    rpc_config.error_retry_interval_ms,
                    rpc_config.batch_size,
                    rpc_config.encoding,
                    rpc_config.commitment,
                    common_config.program_type,
                    common_config.escrow_instance_id,
                    common_config.fallback_rpc_url.clone(),
                );
                if let Some(h) = health.clone() {
                    source = source.with_health(h);
                }
                Box::new(source)
            }

            #[cfg(feature = "datasource-yellowstone")]
            DatasourceType::Yellowstone => {
                let yellowstone_config = indexer_config.yellowstone.as_ref().ok_or_else(|| {
                    DataSourceError::InvalidConfig {
                        reason: "Yellowstone config required for Yellowstone datasource"
                            .to_string(),
                    }
                })?;

                info!(
                    "Starting Yellowstone datasource from {} (commitment: {})",
                    yellowstone_config.endpoint, yellowstone_config.commitment
                );

                let source = YellowstoneSource::new(
                    yellowstone_config.endpoint.clone(),
                    yellowstone_config.x_token.clone(),
                    yellowstone_config.commitment.clone(),
                    common_config.program_type,
                    common_config.escrow_instance_id,
                );

                #[cfg(feature = "datasource-rpc")]
                let source = {
                    use solana_commitment_config::CommitmentLevel as SdkCommitmentLevel;
                    use solana_transaction_status::UiTransactionEncoding;

                    let encoding = indexer_config
                        .rpc_polling
                        .as_ref()
                        .map(|c| c.encoding)
                        .unwrap_or(UiTransactionEncoding::Json);

                    let commitment = match yellowstone_config.commitment.to_lowercase().as_str() {
                        "processed" => SdkCommitmentLevel::Processed,
                        "finalized" => SdkCommitmentLevel::Finalized,
                        _ => SdkCommitmentLevel::Confirmed,
                    };

                    let gap_rpc_poller = Arc::new(RpcPoller::new(
                        indexer_config.backfill.rpc_url.clone(),
                        encoding,
                        commitment,
                    ));

                    // The gap-fill is this datasource's only way back to a slot the stream
                    // failed closed on, and it runs unattended, so it gets the archival
                    // fallback. Empty means unset (env renders an unconfigured var as "").
                    let gap_fallback_poller = common_config
                        .fallback_rpc_url
                        .as_deref()
                        .map(str::trim)
                        .filter(|url| !url.is_empty())
                        .map(|url| Arc::new(RpcPoller::new(url.to_string(), encoding, commitment)));

                    info!(
                        "Yellowstone gap detection enabled (max_gap: {}, batch_size: {})",
                        indexer_config.backfill.max_gap_slots, indexer_config.backfill.batch_size
                    );

                    // Reconnect repair replays from the durable checkpoint, so one has to exist
                    // before the stream can deliver anything. Failing here refuses to start,
                    // which beats streaming past a window that could never be recovered: once a
                    // later slot is checkpointed, the slots below it stop being reachable.
                    let anchor = ensure_startup_anchor(
                        &storage,
                        common_config.program_type,
                        &gap_rpc_poller,
                        startup_anchor_hint,
                    )
                    .await?;

                    // Startup owns everything below its live boundary, so the first stream only
                    // replays above it. With no backfill the anchor is that boundary itself.
                    let startup_floor = resolve_startup_floor(rpc_live_start_slot, anchor)?;

                    source
                        .with_startup_floor(startup_floor)
                        .with_gap_detection(
                            gap_rpc_poller,
                            gap_fallback_poller,
                            indexer_config.backfill.max_gap_slots,
                            indexer_config.backfill.batch_size,
                        )
                        .with_storage(storage.clone())
                };

                let source = if let Some(h) = health.clone() {
                    source.with_health(h)
                } else {
                    source
                };

                Box::new(source)
            }

            // Catch-all for disabled features
            #[allow(unreachable_patterns)]
            _ => {
                return Err(DataSourceError::InvalidConfig {
                    reason: format!(
                        "Datasource {:?} is not compiled. Rebuild with the appropriate \
                         feature flag",
                        indexer_config.datasource_type
                    ),
                }
                .into());
            }
        };

        info!("Starting datasource...");
        let datasource_handle = datasource
            .start(instruction_tx.clone(), cancellation_token.clone())
            .await?;
        Ok::<_, IndexerError>((datasource, datasource_handle))
    };
    let (datasource, datasource_handle) =
        drain_unless_lock_lost(&live_lock_lost, &cancellation_token, &build_writers, build)
            .await??;
    // Start the stall clock at the live handoff, so a source that never delivers reads as
    // stalled. Not earlier, so slow boot steps with no slot traffic do not read as a stall.
    if let Some(h) = &health {
        h.record_progress();
    }

    info!("Indexer started, waiting for shutdown signal...");

    // 9. Race the processor against the shutdown signal. The processor never
    // returns on its own during normal operation (instruction_tx is held here
    // and by the datasource), so the processor side only fires on a fatal write
    // failure or a panic - both must crash the process so the supervisor
    // restarts it and the failed slot replays from the durable checkpoint.
    // A failed startup fill crashes it too, since nothing else would ever refill its range.
    // Kept back from the move below: the processor arm has to ask the same question the
    // signal arm does, and a task dying is exactly when the lock tends to have gone too.
    let processor_end_lock_lost = live_lock_lost.clone();
    let outcome = supervise(
        &mut processor_handle,
        stop_signal(signal::ctrl_c(), live_lock_lost),
        backfill_failure(backfill_task.as_mut()),
    )
    .await;
    // A running fill holds an instruction sender, so stop it before any drain waits on the channel.
    if let Some(handle) = &backfill_task {
        handle.abort();
    }
    // A fill that failed because the processor died is reported as the processor's ending.
    let outcome = match outcome {
        Supervision::BackfillFailed(e) => {
            let writers = [
                processor_handle.abort_handle(),
                checkpoint_handle.abort_handle(),
            ];
            attribute_backfill_failure(
                e,
                &mut processor_handle,
                PROCESSOR_ROOT_CAUSE_WAIT,
                &processor_end_lock_lost,
                &cancellation_token,
                &writers,
            )
            .await?
        }
        other => other,
    };
    match outcome {
        Supervision::ProcessorEnded(res) => {
            // Flush batched checkpoints for already-committed slots so a restart resumes
            // from the latest durable point, unless the lock is gone and the flush would
            // land on a rebuild. A loss mid-flush aborts the writer; `res` below reports it.
            cancellation_token.cancel();
            drop(instruction_tx);
            let writer = [checkpoint_handle.abort_handle()];
            let _ = drain_unless_lock_lost(
                &processor_end_lock_lost,
                &cancellation_token,
                &writer,
                finish_checkpoint_writer(
                    &processor_end_lock_lost,
                    checkpoint_tx,
                    checkpoint_handle,
                ),
            )
            .await;

            match res {
                Ok(Ok(())) => {
                    // Only clean if the lock held throughout. Exiting zero otherwise would
                    // report success for a database that may be being rebuilt underneath.
                    if processor_end_lock_lost.is_cancelled() {
                        error!("Live-state lock lost; the processor stopped without draining");
                        return Err(IndexerError::Storage(StorageError::LiveStateLockLost));
                    }
                    info!("TransactionProcessor stopped cleanly");
                }
                Ok(Err(e)) => {
                    error!("TransactionProcessor failed fatally: {}", e);
                    return Err(e);
                }
                Err(join_err) => {
                    error!("TransactionProcessor task panicked: {:?}", join_err);
                    return Err(IndexerError::ProcessorPanicked);
                }
            }
        }
        Supervision::ShutdownSignalled(signal_res) => {
            let reason = signal_res.map_err(|_| IndexerError::ShutdownChannelSend)?;

            // A lost lock is not a graceful stop. Postgres frees the lock the instant our
            // session dies, so a resync may already be dropping these tables; draining
            // would keep writing into them and flush a checkpoint over the rebuild. Stop
            // the writers outright instead, which costs no more than an abrupt kill: the
            // durable checkpoint stands and a restart replays from it.
            if reason == StopReason::LiveLockLost {
                error!("Live-state lock lost; stopping without draining");
                cancellation_token.cancel();
                crate::shutdown_utils::abort_and_await_writers(&[
                    processor_handle.abort_handle(),
                    checkpoint_handle.abort_handle(),
                ])
                .await;
                return Err(IndexerError::Storage(StorageError::LiveStateLockLost));
            }

            info!("Shutdown signal received, initiating graceful shutdown...");

            // 10. Graceful shutdown, cut short without a flush if the lock is lost mid-way
            let shutdown_token = cancellation_token.clone();
            let writers = [
                processor_handle.abort_handle(),
                checkpoint_handle.abort_handle(),
            ];
            drain_unless_lock_lost(&processor_end_lock_lost, &shutdown_token, &writers, async {
                shutdown_indexer(
                    cancellation_token,
                    storage,
                    datasource,
                    datasource_handle,
                    instruction_tx,
                    checkpoint_tx,
                    checkpoint_handle,
                    processor_handle,
                )
                .await
                .map_err(|e| e.to_string())
            })
            .await?
            .map_err(|_| IndexerError::ShutdownChannelSend)?;
        }
        Supervision::BackfillFailed(e) => {
            error!(
                "Startup backfill failed; stopping so a restart refills the range: {}",
                e
            );

            // A lock already seen lost gets no drain; a later loss is caught by the drain itself.
            cancellation_token.cancel();
            if abandon_writers_on_lost_lock(
                &processor_end_lock_lost,
                &[
                    processor_handle.abort_handle(),
                    checkpoint_handle.abort_handle(),
                ],
            )
            .await
            {
                return Err(e);
            }

            // A graceful flush is safe here: the gate holds the checkpoint below the unfilled slot.
            let shutdown_token = cancellation_token.clone();
            let writers = [
                processor_handle.abort_handle(),
                checkpoint_handle.abort_handle(),
            ];
            if let Err(shutdown_err) =
                drain_unless_lock_lost(&processor_end_lock_lost, &shutdown_token, &writers, async {
                    shutdown_indexer(
                        cancellation_token,
                        storage,
                        datasource,
                        datasource_handle,
                        instruction_tx,
                        checkpoint_tx,
                        checkpoint_handle,
                        processor_handle,
                    )
                    .await
                    .map_err(|e| e.to_string())
                })
                .await?
            {
                error!(
                    "Shutdown after the failed backfill reported: {}",
                    shutdown_err
                );
            }
            return Err(e);
        }
    }

    info!("Indexer shutdown complete");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_keeps_only_scheme_host_and_port() {
        assert_eq!(
            redact_url("https://rpc.example.com/abc-key"),
            "https://rpc.example.com/<redacted>"
        );
        assert_eq!(
            redact_url("https://rpc.example.com/?api-key=abc"),
            "https://rpc.example.com/<redacted>"
        );
        assert_eq!(redact_url("http://validator:8899"), "http://validator:8899");
        assert_eq!(redact_url("not a url"), "<unparseable>");
    }

    /// Embedders that call run() directly get the same placeholder refusal as the binary.
    #[tokio::test]
    async fn run_refuses_the_placeholder_instance() {
        let common = PrivateChannelIndexerConfig {
            program_type: crate::config::ProgramType::Escrow,
            storage_type: crate::config::StorageType::Postgres,
            rpc_url: "http://127.0.0.1:1".to_string(),
            fallback_rpc_url: None,
            source_rpc_url: Some("http://127.0.0.1:1".to_string()),
            postgres: crate::config::PostgresConfig {
                database_url: "postgres://127.0.0.1:1/none".to_string(),
                max_connections: 1,
            },
            escrow_instance_id: Some(solana_sdk::pubkey::Pubkey::default()),
        };
        let indexer = IndexerConfig {
            datasource_type: crate::config::DatasourceType::RpcPolling,
            rpc_polling: None,
            yellowstone: None,
            backfill: crate::config::BackfillConfig {
                enabled: false,
                batch_size: 10,
                max_gap_slots: 10,
                start_slot: None,
                exit_after_backfill: false,
                rpc_url: "http://127.0.0.2:1".to_string(),
            },
            reconciliation: crate::config::ReconciliationConfig::default(),
        };
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run(common, indexer, None),
        )
        .await
        .expect("must refuse before connecting")
        .unwrap_err();
        assert!(err.to_string().contains("placeholder"), "got: {err}");
    }

    /// Only a balance mismatch earns another fill. Retrying the rest would repeat the
    /// whole range resolution and fill twice over before failing with the same error,
    /// and would log an infrastructure fault as if the books were out by a deposit.
    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn only_a_balance_mismatch_is_worth_another_fill() {
        let cases = [
            (
                ReconciliationError::MismatchExceedsThreshold {
                    count: 1,
                    threshold: 0,
                },
                true,
            ),
            (
                ReconciliationError::Rpc {
                    mint: "mint".to_string(),
                    reason: "unreachable".to_string(),
                },
                false,
            ),
            (
                ReconciliationError::SupplyExceedsCustody {
                    count: 1,
                    threshold: 0,
                },
                false,
            ),
            // A refill pulls in new deposits, which could hide the gap without restoring the
            // missing rows.
            (
                ReconciliationError::WithdrawalsExceedDeposits {
                    overdrawn: "mint (net -50)".to_string(),
                    unchecked: "none".to_string(),
                    short: "none".to_string(),
                },
                false,
            ),
            // A lagging node usually catches up, so this one is worth re-reading.
            (
                ReconciliationError::CustodyBehindLedger {
                    snapshot_slot: 90,
                    committed: 100,
                },
                true,
            ),
            // So is a custody read the node could not give at a fresh enough slot.
            (
                ReconciliationError::CustodyStale {
                    floor: 100,
                    reason: String::new(),
                },
                true,
            ),
            (ReconciliationError::MissingChannelRpc, false),
            (
                ReconciliationError::InvalidPubkey {
                    pubkey: "bad".to_string(),
                    reason: "malformed".to_string(),
                },
                false,
            ),
            (
                ReconciliationError::DbBalanceOverflow {
                    mint: "mint".to_string(),
                    net: "1".to_string(),
                },
                false,
            ),
        ];

        for (error, expected) in cases {
            let rendered = error.to_string();
            assert_eq!(
                reconcile_error_may_clear(&IndexerError::Reconciliation(error)),
                expected,
                "wrong retry decision for: {rendered}"
            );
        }
    }

    /// A ready shutdown future must not steal the race from an already-finished
    /// processor: the biased select reports the processor's fatal error so run()
    /// exits non-zero rather than treating it as a clean shutdown.
    #[tokio::test]
    async fn supervise_prefers_finished_processor_over_ready_signal() {
        let mut handle = tokio::spawn(async { Err(IndexerError::CheckpointChannelClosed) });
        // Let the task run to completion so its future is ready when raced.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        let outcome = supervise(
            &mut handle,
            std::future::ready(Ok(StopReason::Interrupted)),
            std::future::pending(),
        )
        .await;

        match outcome {
            Supervision::ProcessorEnded(Ok(Err(IndexerError::CheckpointChannelClosed))) => {}
            _ => panic!("biased select must report the finished processor's fatal error"),
        }
    }

    /// U4. Losing the live-state lock has to stop the indexer, and it has to be
    /// distinguishable from a ctrl-c. A lost lock means a resync may already be
    /// dropping these tables, so the drain a ctrl-c earns would race that drop.
    #[tokio::test]
    async fn shutdown_signal_reports_a_lost_lock_as_its_own_reason() {
        let token = CancellationToken::new();
        let mut handle = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });

        token.cancel();
        let outcome = supervise(
            &mut handle,
            stop_signal(std::future::pending(), token),
            std::future::pending(),
        )
        .await;

        assert!(
            matches!(
                outcome,
                Supervision::ShutdownSignalled(Ok(StopReason::LiveLockLost))
            ),
            "a cancelled lock token must report itself as a lost lock, not as an interrupt"
        );
        handle.abort();
    }

    /// The signal must stay pending while nothing has happened, or every start
    /// would immediately shut itself down.
    #[tokio::test]
    async fn shutdown_signal_stays_pending_without_a_reason() {
        let token = CancellationToken::new();
        let pending = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            stop_signal(std::future::pending(), token),
        )
        .await;

        assert!(
            pending.is_err(),
            "an idle indexer must not shut itself down"
        );
    }

    /// While the processor is still running, a ready shutdown signal wins.
    #[tokio::test]
    async fn supervise_takes_shutdown_when_processor_running() {
        let mut handle = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });

        let outcome = supervise(
            &mut handle,
            std::future::ready(Ok(StopReason::Interrupted)),
            std::future::pending(),
        )
        .await;

        assert!(matches!(
            outcome,
            Supervision::ShutdownSignalled(Ok(StopReason::Interrupted))
        ));
        handle.abort();
    }

    /// A processor panic surfaces as a join error so run() maps it to a fatal
    /// ProcessorPanicked exit rather than a clean shutdown.
    #[tokio::test]
    async fn supervise_surfaces_processor_panic() {
        let mut handle: tokio::task::JoinHandle<Result<(), IndexerError>> =
            tokio::spawn(async { panic!("processor boom") });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        let outcome = supervise(
            &mut handle,
            std::future::pending::<std::io::Result<StopReason>>(),
            std::future::pending(),
        )
        .await;

        assert!(matches!(outcome, Supervision::ProcessorEnded(Err(_))));
    }

    /// Wait until a spawned task has finished, so its handle is ready on the first poll.
    async fn wait_finished<T>(handle: &tokio::task::JoinHandle<T>) {
        while !handle.is_finished() {
            tokio::task::yield_now().await;
        }
    }

    /// Assert a future is still pending after a short wait.
    async fn assert_pending<F: std::future::Future>(fut: F, what: &str) {
        let waited = tokio::time::timeout(std::time::Duration::from_millis(200), fut).await;
        assert!(waited.is_err(), "{what}");
    }

    /// A concrete fill error, so tests can check it comes back unchanged.
    fn unavailable_slot() -> IndexerError {
        IndexerError::Backfill(crate::error::BackfillError::SlotUnavailable { slot: 7 })
    }

    fn is_unavailable_slot(error: &IndexerError) -> bool {
        matches!(
            error,
            IndexerError::Backfill(crate::error::BackfillError::SlotUnavailable { slot: 7 })
        )
    }

    /// A failed fill must hand back its own error, so run() exits with the real cause.
    #[tokio::test]
    async fn backfill_failure_resolves_to_the_fill_error() {
        let mut handle = tokio::spawn(async { Err(unavailable_slot()) });
        wait_finished(&handle).await;

        let error = backfill_failure(Some(&mut handle)).await;

        assert!(is_unavailable_slot(&error), "got {error:?}");
    }

    /// A panicking fill must still stop the indexer, as its own error.
    #[tokio::test]
    async fn backfill_failure_maps_a_panic() {
        let mut handle: tokio::task::JoinHandle<Result<(), IndexerError>> =
            tokio::spawn(async { panic!("backfill boom") });
        wait_finished(&handle).await;

        let error = backfill_failure(Some(&mut handle)).await;

        assert!(
            matches!(error, IndexerError::BackfillPanicked),
            "got {error:?}"
        );
    }

    /// No fill, or a fill that succeeded, must never end the race.
    #[tokio::test]
    async fn backfill_failure_stays_pending_without_a_failure() {
        assert_pending(
            backfill_failure(None),
            "no fill must never stop the indexer",
        )
        .await;

        let mut succeeded = tokio::spawn(async { Ok(()) });
        wait_finished(&succeeded).await;
        assert_pending(
            backfill_failure(Some(&mut succeeded)),
            "a successful fill must never stop the indexer",
        )
        .await;
    }

    /// With the processor running and no stop signal, a failed fill ends the race.
    #[tokio::test]
    async fn supervise_reports_a_failed_backfill() {
        let mut processor = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });

        let outcome = supervise(
            &mut processor,
            std::future::pending::<std::io::Result<StopReason>>(),
            std::future::ready(unavailable_slot()),
        )
        .await;

        match outcome {
            Supervision::BackfillFailed(error) => {
                assert!(is_unavailable_slot(&error), "got {error:?}")
            }
            _ => panic!("a failed fill must be reported as BackfillFailed"),
        }
        processor.abort();
    }

    /// A lost lock must beat a failed fill, so no graceful drain runs over a resync.
    #[tokio::test]
    async fn supervise_prefers_lost_lock_over_failed_backfill() {
        let token = CancellationToken::new();
        token.cancel();
        let mut processor = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });

        let outcome = supervise(
            &mut processor,
            stop_signal(std::future::pending(), token),
            std::future::ready(unavailable_slot()),
        )
        .await;

        assert!(
            matches!(
                outcome,
                Supervision::ShutdownSignalled(Ok(StopReason::LiveLockLost))
            ),
            "a lost lock must win over a failed fill"
        );
        processor.abort();
    }

    /// A finished processor must beat a failed fill, since its error is the root cause.
    #[tokio::test]
    async fn supervise_prefers_finished_processor_over_failed_backfill() {
        let mut processor = tokio::spawn(async { Err(IndexerError::CheckpointChannelClosed) });
        wait_finished(&processor).await;

        let outcome = supervise(
            &mut processor,
            std::future::pending::<std::io::Result<StopReason>>(),
            std::future::ready(unavailable_slot()),
        )
        .await;

        assert!(
            matches!(
                outcome,
                Supervision::ProcessorEnded(Ok(Err(IndexerError::CheckpointChannelClosed)))
            ),
            "a finished processor must win over a failed fill"
        );
    }

    /// A writer stand-in that records whether it saw its channel close, which is the cue
    /// it flushes on. Returns the flag and the pieces `finish_checkpoint_writer` takes.
    fn checkpoint_writer_stub() -> (
        Arc<std::sync::atomic::AtomicBool>,
        mpsc::Sender<CheckpointMsg>,
        tokio::task::JoinHandle<()>,
    ) {
        let flushed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, mut rx) = mpsc::channel::<CheckpointMsg>(1);
        let observed = Arc::clone(&flushed);
        let handle = tokio::spawn(async move {
            while rx.recv().await.is_some() {}
            observed.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        (flushed, tx, handle)
    }

    /// The ordinary processor-death path still has to flush, or a restart would replay
    /// slots that were already committed.
    #[tokio::test]
    async fn checkpoint_writer_flushes_when_the_lock_is_held() {
        let (flushed, tx, handle) = checkpoint_writer_stub();

        finish_checkpoint_writer(&CancellationToken::new(), tx, handle).await;

        assert!(
            flushed.load(std::sync::atomic::Ordering::SeqCst),
            "a processor that ended under a held lock must let the writer flush"
        );
    }

    /// The same path under a lost lock must not flush: a resync may already be dropping
    /// these tables, and the frontier would land on the rebuild.
    #[tokio::test]
    async fn checkpoint_writer_is_abandoned_when_the_lock_is_lost() {
        let (flushed, tx, handle) = checkpoint_writer_stub();
        let lost = CancellationToken::new();
        lost.cancel();

        finish_checkpoint_writer(&lost, tx, handle).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(
            !flushed.load(std::sync::atomic::Ordering::SeqCst),
            "a lost lock must abort the writer rather than cue its flush"
        );
    }

    /// A failed backfill after the lock is lost must stop the writers, never cue a flush.
    #[tokio::test]
    async fn failed_backfill_does_not_flush_after_lock_loss() {
        let (flushed, tx, handle) = checkpoint_writer_stub();
        let lost = CancellationToken::new();
        lost.cancel();

        let abandoned = abandon_writers_on_lost_lock(&lost, &[handle.abort_handle()]).await;
        drop(tx);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(abandoned, "a lost lock must take the no-flush path");
        assert!(
            !flushed.load(std::sync::atomic::Ordering::SeqCst),
            "a lost lock must abort the writer rather than let it flush"
        );
    }

    /// Under a held lock the failed backfill keeps its graceful drain and flush.
    #[tokio::test]
    async fn failed_backfill_keeps_the_flush_while_the_lock_is_held() {
        let (flushed, tx, handle) = checkpoint_writer_stub();

        let abandoned =
            abandon_writers_on_lost_lock(&CancellationToken::new(), &[handle.abort_handle()]).await;
        drop(tx);
        let _ = handle.await;

        assert!(!abandoned, "a held lock must leave the writers running");
        assert!(
            flushed.load(std::sync::atomic::Ordering::SeqCst),
            "a held lock must still let the writer flush"
        );
    }

    /// The fill's send fails before the dying processor is marked finished; report the processor.
    /// Covers both send failures, including the SlotComplete one an empty slot makes.
    #[tokio::test]
    async fn backfill_send_failure_waits_for_a_processor_still_dying() {
        let send_failures = [
            IndexerError::Backfill(crate::error::BackfillError::ChannelSend("closed".into())),
            IndexerError::DataSource(DataSourceError::Backfill(
                crate::error::BackfillError::ChannelSend("closed".into()),
            )),
        ];
        for fill_err in send_failures {
            let mut processor = tokio::spawn(async {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                Err(IndexerError::Storage(StorageError::DatabaseError {
                    message: "disk full".into(),
                }))
            });
            assert!(
                !processor.is_finished(),
                "the race needs a running processor"
            );

            let outcome = attribute_backfill_failure(
                fill_err,
                &mut processor,
                std::time::Duration::from_secs(5),
                &CancellationToken::new(),
                &CancellationToken::new(),
                &[],
            )
            .await
            .expect("the lock is held");

            assert!(
                matches!(
                    outcome,
                    Supervision::ProcessorEnded(Ok(Err(IndexerError::Storage(
                        StorageError::DatabaseError { .. }
                    ))))
                ),
                "the processor's database error must be reported, not the send failure"
            );
        }
    }

    /// Any fill error after the processor has already ended reports the processor's error.
    #[tokio::test]
    async fn backfill_failure_after_the_processor_ended_reports_the_processor() {
        let mut processor = tokio::spawn(async {
            Err(IndexerError::Storage(StorageError::DatabaseError {
                message: "disk full".into(),
            }))
        });
        wait_finished(&processor).await;

        let outcome = attribute_backfill_failure(
            unavailable_slot(),
            &mut processor,
            std::time::Duration::from_secs(5),
            &CancellationToken::new(),
            &CancellationToken::new(),
            &[],
        )
        .await
        .expect("the lock is held");

        assert!(
            matches!(
                outcome,
                Supervision::ProcessorEnded(Ok(Err(IndexerError::Storage(
                    StorageError::DatabaseError { .. }
                ))))
            ),
            "a processor that already ended must be reported over the fill error"
        );
    }

    /// A genuine fill error with a healthy processor is reported as is, without waiting.
    #[tokio::test]
    async fn backfill_rpc_failure_is_reported_unchanged() {
        let mut processor = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            attribute_backfill_failure(
                unavailable_slot(),
                &mut processor,
                std::time::Duration::from_secs(60),
                &CancellationToken::new(),
                &CancellationToken::new(),
                &[],
            ),
        )
        .await
        .expect("a genuine fill error must not wait on the processor")
        .expect("the lock is held");

        match outcome {
            Supervision::BackfillFailed(error) => {
                assert!(is_unavailable_slot(&error), "got {error:?}")
            }
            _ => panic!("a genuine fill error must stay a fill failure"),
        }
        processor.abort();
    }

    /// A send failure with a processor that never ends falls back to the fill error in time.
    #[tokio::test]
    async fn backfill_send_failure_gives_up_waiting_on_a_live_processor() {
        let mut processor = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            attribute_backfill_failure(
                IndexerError::Backfill(crate::error::BackfillError::ChannelSend("closed".into())),
                &mut processor,
                std::time::Duration::from_millis(50),
                &CancellationToken::new(),
                &CancellationToken::new(),
                &[],
            ),
        )
        .await
        .expect("the wait on the processor must be bounded")
        .expect("the lock is held");

        assert!(
            matches!(
                outcome,
                Supervision::BackfillFailed(IndexerError::Backfill(
                    crate::error::BackfillError::ChannelSend(_)
                ))
            ),
            "a processor that never ends must fall back to the fill error"
        );
        processor.abort();
    }

    /// A lock lost while waiting on the processor stops the writers at once, without a flush.
    #[tokio::test]
    async fn backfill_attribution_wait_stops_writers_when_the_lock_is_lost() {
        let (flushed, tx, checkpoint) = checkpoint_writer_stub();
        let mut processor = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            Ok(())
        });
        let writers = [processor.abort_handle(), checkpoint.abort_handle()];
        let lost = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let canceller = lost.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            canceller.cancel();
        });

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            attribute_backfill_failure(
                IndexerError::Backfill(crate::error::BackfillError::ChannelSend("closed".into())),
                &mut processor,
                std::time::Duration::from_secs(60),
                &lost,
                &shutdown,
                &writers,
            ),
        )
        .await
        .expect("a lost lock must cut the wait short");
        drop(tx);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Storage(StorageError::LiveStateLockLost))
            ),
            "a lock lost during the wait must report the lost lock"
        );
        assert!(
            writers.iter().all(|w| w.is_finished()),
            "both writers must be stopped"
        );
        assert!(
            !flushed.load(std::sync::atomic::Ordering::SeqCst),
            "no checkpoint flush may land after the lock is lost"
        );
    }

    /// A drain under a held lock runs to completion and the writer flushes.
    #[tokio::test]
    async fn drain_completes_and_flushes_while_the_lock_is_held() {
        let (flushed, tx, handle) = checkpoint_writer_stub();
        let writer = handle.abort_handle();

        let result = drain_unless_lock_lost(
            &CancellationToken::new(),
            &CancellationToken::new(),
            &[writer],
            async move {
                drop(tx);
                let _ = handle.await;
            },
        )
        .await;

        assert!(result.is_ok(), "a held lock must let the drain finish");
        assert!(
            flushed.load(std::sync::atomic::Ordering::SeqCst),
            "a held lock must let the writer flush"
        );
    }

    /// A lock lost mid-drain stops both writers before the drain can cue a flush.
    /// Multi-threaded so the writer could run, and flush, while the dropped drain releases it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn drain_stops_writers_without_a_flush_when_the_lock_is_lost_mid_way() {
        let (flushed, tx, checkpoint) = checkpoint_writer_stub();
        let processor = tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        });
        let writers = [processor.abort_handle(), checkpoint.abort_handle()];
        let lost = CancellationToken::new();
        let shutdown = CancellationToken::new();
        let canceller = lost.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            canceller.cancel();
        });

        // Holds the checkpoint sender like the real drain. Releasing it on drop cues a flush,
        // and the pause gives the writer time to run it unless it was already aborted.
        struct SlowRelease(Option<mpsc::Sender<CheckpointMsg>>);
        impl Drop for SlowRelease {
            fn drop(&mut self) {
                self.0.take();
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        }
        let sender = SlowRelease(Some(tx));
        let result = drain_unless_lock_lost(&lost, &shutdown, &writers, async move {
            let _sender = sender;
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        })
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(
            matches!(result, Err(StorageError::LiveStateLockLost)),
            "a lock lost mid-drain must report the lost lock"
        );
        assert!(
            writers.iter().all(|w| w.is_finished()),
            "both writers must be stopped"
        );
        assert!(
            !flushed.load(std::sync::atomic::Ordering::SeqCst),
            "no checkpoint flush may land after the lock is lost"
        );
        assert!(
            shutdown.is_cancelled(),
            "the live source must be told to stop"
        );
    }

    /// One-shot backfill: every slot recorded, and the checkpoint only reaching the target
    /// once the whole range is durably stored.
    ///
    /// Each case scripts a mock RPC and a mock store, then drives the real pipeline, so
    /// what is under test is the wiring between the fill, the processor and the writer
    /// rather than any one of them in isolation.
    #[cfg(feature = "datasource-rpc")]
    mod backfill_only {
        use super::*;
        use crate::config::BackfillConfig;
        use crate::storage::common::storage::mock::MockStorage;
        use crate::test_utils::rpc_mocks::{
            chain, deposit_fixture_instance, mock_get_block_at, mock_get_block_error,
            mock_get_block_signatures, mock_get_block_with_deposit, mock_get_blocks,
            mock_get_blocks_with_limit, mock_get_slot,
        };
        use mockito::Server;
        use solana_commitment_config::CommitmentLevel;
        use solana_transaction_status::UiTransactionEncoding;
        use std::time::Duration;

        /// Store seeded with an escrow checkpoint, plus the handle tests assert against.
        fn seeded_storage(checkpoint: u64) -> (MockStorage, Arc<Storage>) {
            let mock = MockStorage::new();
            mock.set_checkpoint("escrow", checkpoint);
            (mock.clone(), Arc::new(Storage::Mock(mock)))
        }

        /// Escrow backfill service pointed at the mock RPC.
        fn service(
            server: &Server,
            storage: Arc<Storage>,
            batch_size: usize,
            max_gap_slots: u64,
            escrow_instance_id: Option<Pubkey>,
        ) -> BackfillService {
            let poller = Arc::new(RpcPoller::new(
                server.url(),
                UiTransactionEncoding::Json,
                CommitmentLevel::Finalized,
            ));
            BackfillService::new(
                storage,
                poller,
                ProgramType::Escrow,
                BackfillConfig {
                    enabled: true,
                    exit_after_backfill: true,
                    rpc_url: server.url(),
                    batch_size,
                    max_gap_slots,
                    start_slot: None,
                },
                escrow_instance_id,
            )
        }

        /// Escrow backfill service with a configured start slot, which is what pushes the
        /// resolved floor above the durable checkpoint.
        fn service_starting_at(
            server: &Server,
            storage: Arc<Storage>,
            start_slot: u64,
        ) -> BackfillService {
            let poller = Arc::new(RpcPoller::new(
                server.url(),
                UiTransactionEncoding::Json,
                CommitmentLevel::Finalized,
            ));
            BackfillService::new(
                storage,
                poller,
                ProgramType::Escrow,
                BackfillConfig {
                    enabled: true,
                    exit_after_backfill: true,
                    rpc_url: server.url(),
                    batch_size: 10,
                    max_gap_slots: u64::MAX,
                    start_slot: Some(start_slot),
                },
                None,
            )
        }

        /// Escrow checkpoint currently held by the mock store.
        fn checkpoint_of(mock: &MockStorage) -> Option<u64> {
            mock.committed_checkpoints
                .lock()
                .unwrap()
                .get("escrow")
                .copied()
        }

        /// A start slot above the durable checkpoint would leave the slots in between
        /// unfetched while the gated writer walked its frontier to the target, committing
        /// a checkpoint over them. The run must refuse instead.
        #[tokio::test]
        async fn backfill_only_refuses_start_slot_above_checkpoint() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 6000);
            let (mock, storage) = seeded_storage(100);

            let backfill = service_starting_at(&server, storage.clone(), 5000);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                Some(5000),
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            let err = result.expect_err("a start slot past the checkpoint must refuse");
            assert!(
                matches!(
                    err,
                    IndexerError::Checkpoint(CheckpointError::StartSlotAheadOfCheckpoint {
                        setting: "indexer.backfill.start_slot",
                        start_slot: 5000,
                        checkpoint: 100,
                        ..
                    })
                ),
                "expected a start-slot refusal naming the backfill key, got {err:?}"
            );
            assert_eq!(
                checkpoint_of(&mock),
                Some(100),
                "a refused run must leave the checkpoint exactly where it was"
            );
        }

        /// The one legitimate use of the knob: a ledger that has never been indexed has no
        /// checkpoint to skip past, so the configured slot sets the floor.
        #[tokio::test]
        async fn backfill_only_allows_start_slot_on_an_unindexed_ledger() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 5002);
            let _blocks = chain(
                &mut server,
                5000,
                5002,
                &[(5000, 4999), (5001, 5000), (5002, 5001)],
            );
            let mock = MockStorage::new();
            let storage: Arc<Storage> = Arc::new(Storage::Mock(mock.clone()));

            let backfill = service_starting_at(&server, storage.clone(), 5000);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                Some(5000),
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(
                result.is_ok(),
                "an unindexed ledger may be initialised from a configured start slot: {result:?}"
            );
        }

        /// The floor is exclusive and the configured slot inclusive, so an ordinary restart
        /// that passes the checkpoint back in lands exactly on it. That must not be refused.
        #[tokio::test]
        async fn backfill_only_allows_start_slot_resuming_at_the_checkpoint() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 102);
            let _blocks = chain(&mut server, 101, 102, &[(101, 100), (102, 101)]);
            let (mock, storage) = seeded_storage(100);

            let backfill = service_starting_at(&server, storage.clone(), 101);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                Some(101),
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(
                result.is_ok(),
                "a start slot resolving to the checkpoint itself must not refuse: {result:?}"
            );
            assert_eq!(checkpoint_of(&mock), Some(102));
        }

        /// Every slot in the range is consumed, so the checkpoint lands on the target.
        #[tokio::test]
        async fn backfill_only_records_slots_and_advances_checkpoint() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 103);
            let _blocks = chain(&mut server, 101, 103, &[(101, 100), (102, 101), (103, 102)]);
            let (mock, storage) = seeded_storage(100);

            let backfill = service(&server, storage.clone(), 10, 1000, None);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                None,
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(result.is_ok(), "clean backfill must succeed: {result:?}");
            assert_eq!(
                checkpoint_of(&mock),
                Some(103),
                "the checkpoint must reach the fill target, which only happens if a \
                 processor consumed every SlotComplete"
            );
        }

        /// A range larger than the channel buffer must still drain rather than deadlock.
        #[tokio::test]
        async fn backfill_only_drains_more_slots_than_channel_capacity() {
            let tip = 100 + PIPELINE_CHANNEL_CAPACITY as u64 + 500;
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, tip);
            // No producers plus a witness past the range proves every slot empty in one batch.
            let _anchor = mock_get_blocks(&mut server, 100, tip, &[]);
            let _blocks = mock_get_blocks(&mut server, 101, tip, &[]);
            let _witness = mock_get_blocks_with_limit(&mut server, tip + 1, &[tip + 1]);
            let _witness_block = mock_get_block_at(&mut server, tip + 1, 100);
            let (mock, storage) = seeded_storage(100);

            let backfill = service(&server, storage.clone(), 10_000, u64::MAX, None);
            let outcome = tokio::time::timeout(
                Duration::from_secs(60),
                run_backfill_only(
                    backfill,
                    storage,
                    ProgramType::Escrow,
                    None,
                    None,
                    CancellationToken::new(),
                    None,
                    BTreeSet::new(),
                ),
            )
            .await;

            let result = outcome.expect(
                "a backfill wider than the channel buffer must not park forever waiting \
                 for a consumer",
            );
            assert!(result.is_ok(), "wide backfill must succeed: {result:?}");
            assert_eq!(checkpoint_of(&mock), Some(tip));
        }

        /// Parsed instructions, not just slot markers, have to reach storage.
        #[tokio::test]
        async fn backfill_only_writes_deposit_rows_for_configured_instance() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 101);
            let _anchor = mock_get_blocks(&mut server, 100, 101, &[101]);
            let _blocks = mock_get_blocks(&mut server, 101, 101, &[101]);
            let _block = mock_get_block_with_deposit(&mut server, 101, 100, 4242);
            let (mock, storage) = seeded_storage(100);

            let instance = Some(deposit_fixture_instance());
            let backfill = service(&server, storage.clone(), 10, 1000, instance);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                instance,
                None,
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(result.is_ok(), "deposit backfill must succeed: {result:?}");
            let rows: Vec<_> = mock
                .inserted_transactions
                .lock()
                .unwrap()
                .iter()
                .flatten()
                .cloned()
                .collect();
            assert_eq!(
                rows.len(),
                1,
                "the backfilled deposit must be written; an unscoped processor drops it"
            );
            assert_eq!(rows[0].amount.value(), 4242);
            assert_eq!(checkpoint_of(&mock), Some(101));
        }

        /// A fill that dies part way still persists the contiguous prefix it completed.
        #[tokio::test]
        async fn backfill_only_persists_partial_frontier_when_fill_fails() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 103);
            // batch_size 2 splits the range so the first batch lands before the second fails.
            let _anchor = mock_get_blocks(&mut server, 100, 103, &[101, 102, 103]);
            let _first = mock_get_blocks(&mut server, 101, 102, &[101, 102]);
            let _b1 = mock_get_block_at(&mut server, 101, 100);
            let _b2 = mock_get_block_at(&mut server, 102, 101);
            // Escrow confirms each empty block through its signatures view.
            let _c1 = mock_get_block_signatures(&mut server, 101, "TestBlockHash101", vec![]);
            let _c2 = mock_get_block_signatures(&mut server, 102, "TestBlockHash102", vec![]);
            let _second = mock_get_blocks(&mut server, 103, 103, &[103]);
            let _b3 = mock_get_block_error(&mut server, 103, -32600, "Invalid request");
            let (mock, storage) = seeded_storage(100);

            let backfill = service(&server, storage.clone(), 2, 1000, None);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                None,
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(result.is_err(), "a failed fetch must fail the run");
            assert_eq!(
                checkpoint_of(&mock),
                Some(102),
                "the slots that were stored must still be checkpointed so a retry resumes"
            );
        }

        /// A checkpoint that never reaches the target must not report success.
        #[tokio::test]
        async fn backfill_only_reports_incomplete_when_checkpoint_flush_fails() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 103);
            let _blocks = chain(&mut server, 101, 103, &[(101, 100), (102, 101), (103, 102)]);
            let (mock, storage) = seeded_storage(100);
            // Every checkpoint write fails; the writer only warns, so the run must catch it.
            mock.set_should_fail("escrow", true);

            let backfill = service(&server, storage.clone(), 10, 1000, None);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                None,
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            match result {
                Err(IndexerError::BackfillIncomplete {
                    committed, target, ..
                }) => {
                    assert_eq!(committed, Some(100));
                    assert_eq!(target, 103);
                }
                other => panic!("a stalled checkpoint must fail the run, got: {other:?}"),
            }
        }

        /// A backfill-only run writes rows and then flushes a durable checkpoint, all
        /// through ordinary pooled connections. If the live-state lock is gone a resync
        /// may already be dropping those tables, so the run must stop rather than finish
        /// and commit a frontier over the rebuild.
        #[tokio::test]
        async fn backfill_only_stops_without_flushing_when_the_live_lock_is_lost() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 103);
            let _blocks = chain(&mut server, 101, 103, &[(101, 100), (102, 101), (103, 102)]);
            let (mock, storage) = seeded_storage(100);

            let lost = CancellationToken::new();
            lost.cancel();

            let backfill = service(&server, storage.clone(), 10, 1000, None);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                None,
                lost,
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(
                matches!(
                    result,
                    Err(IndexerError::Storage(StorageError::LiveStateLockLost))
                ),
                "a lost lock must stop a backfill-only run, got: {result:?}"
            );
            assert_eq!(
                checkpoint_of(&mock),
                Some(100),
                "the durable checkpoint must stand where it was; flushing it here would \
                 commit a frontier over a database a resync may be rebuilding"
            );
        }

        /// Nothing to fill is a clean exit that touches neither RPC blocks nor the checkpoint.
        #[tokio::test]
        async fn backfill_only_no_gap_is_a_clean_noop() {
            let mut server = Server::new_async().await;
            let _slot = mock_get_slot(&mut server, 100);
            let no_blocks = server
                .mock("POST", "/")
                .match_body(mockito::Matcher::PartialJson(
                    serde_json::json!({ "method": "getBlocks" }),
                ))
                .expect(0)
                .create();
            let (mock, storage) = seeded_storage(100);

            let backfill = service(&server, storage.clone(), 10, 1000, None);
            let result = run_backfill_only(
                backfill,
                storage,
                ProgramType::Escrow,
                None,
                None,
                CancellationToken::new(),
                None,
                BTreeSet::new(),
            )
            .await;

            assert!(result.is_ok(), "an empty range must succeed: {result:?}");
            no_blocks.assert();
            assert_eq!(
                checkpoint_of(&mock),
                Some(100),
                "no gap means no slot was processed, so the checkpoint stands still"
            );
        }
    }

    fn run_configs() -> (crate::PrivateChannelIndexerConfig, crate::IndexerConfig) {
        use crate::config::{
            BackfillConfig, DatasourceType, PostgresConfig, RpcPollingConfig, StorageType,
        };
        use solana_commitment_config::CommitmentLevel;
        use solana_transaction_status::UiTransactionEncoding;
        let common = crate::PrivateChannelIndexerConfig {
            program_type: ProgramType::Withdraw,
            storage_type: StorageType::Postgres,
            rpc_url: "http://localhost:8899".to_string(),
            fallback_rpc_url: None,
            source_rpc_url: None,
            // Nothing listens here, so a config that gets past validation fails at connect.
            postgres: PostgresConfig {
                database_url: "postgres://u:p@127.0.0.1:1/none".to_string(),
                max_connections: 5,
            },
            escrow_instance_id: None,
        };
        let indexer = crate::IndexerConfig {
            datasource_type: DatasourceType::RpcPolling,
            rpc_polling: Some(RpcPollingConfig {
                from_slot: Some(0),
                poll_interval_ms: 1000,
                error_retry_interval_ms: 1000,
                batch_size: 10,
                encoding: UiTransactionEncoding::Json,
                commitment: CommitmentLevel::Finalized,
            }),
            yellowstone: None,
            backfill: BackfillConfig {
                enabled: false,
                batch_size: 10,
                max_gap_slots: 1000,
                start_slot: None,
                exit_after_backfill: false,
                rpc_url: "http://localhost:8899".to_string(),
            },
            reconciliation: ReconciliationConfig::default(),
        };
        (common, indexer)
    }

    /// Library callers reach `run` without the binary, so it must refuse a zero pool
    /// itself, before sqlx panics on it.
    #[cfg(feature = "datasource-rpc")]
    #[tokio::test]
    async fn run_refuses_a_zero_pool_before_opening_storage() {
        let (mut common, indexer) = run_configs();
        common.postgres.max_connections = 0;

        let err = run(common, indexer, None).await.unwrap_err();

        assert!(err.to_string().contains("storage.max_connections"), "{err}");
    }

    /// A non-json encoding makes the poller retry one block forever, so `run` refuses it.
    #[cfg(feature = "datasource-rpc")]
    #[tokio::test]
    async fn run_refuses_a_non_json_encoding_before_opening_storage() {
        let (common, mut indexer) = run_configs();
        indexer.rpc_polling.as_mut().unwrap().encoding =
            solana_transaction_status::UiTransactionEncoding::JsonParsed;

        let err = run(common, indexer, None).await.unwrap_err();

        assert!(
            err.to_string().contains("indexer.rpc_polling.encoding"),
            "{err}"
        );
    }

    /// A zero backfill batch size loops forever in the range split, so `run` refuses it.
    #[cfg(feature = "datasource-rpc")]
    #[tokio::test]
    async fn run_refuses_a_zero_backfill_batch_before_opening_storage() {
        let (common, mut indexer) = run_configs();
        indexer.backfill.enabled = true;
        indexer.backfill.batch_size = 0;

        let err = run(common, indexer, None).await.unwrap_err();

        assert!(
            err.to_string().contains("indexer.backfill.batch_size"),
            "{err}"
        );
    }
}
