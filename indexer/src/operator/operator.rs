use crate::channel_fence::{verify_channel_fence, FenceVerdict, FenceWait};
use crate::config::OperatorConfig;
use crate::error::OperatorError;
use crate::indexer::checkpoint::program_key;
use crate::metrics;
use crate::operator::solvency_fence::SolvencyFence;
use crate::operator::{
    feepayer_monitor, fetcher, processor, reconciliation, recovery, release_promotion, sender,
    DbTransactionWriter, RetryConfig, RpcClientWithRetry,
};
use crate::shutdown_utils::{drain_unless_lock_lost, shutdown_operator, stop_signal, StopReason};
use crate::storage::common::storage::live_lock::{
    under_live_lock, LiveLockMode, LIVE_LOCK_HEARTBEAT_INTERVAL,
};
use crate::storage::Storage;
use crate::PrivateChannelIndexerConfig;
use private_channel_metrics::{HealthState, MetricLabel};
use solana_commitment_config::CommitmentConfig;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// Metric label for the live-state lock this role holds.
const OPERATOR_LOCK_ROLE: &str = "operator";

/// The escrow indexer's boot key check, for both operators: `keys` must match `pinned` when
/// set, and once any escrow account is configured, be set and match one of them.
pub(crate) async fn check_confidential_keys(
    storage: &Storage,
    keys: Option<&private_channel_confidential::Keys>,
    pinned: Option<[u8; 32]>,
    solana_rpc: &Arc<RpcClientWithRetry>,
    escrow_instance: &solana_sdk::pubkey::Pubkey,
) -> Result<(), OperatorError> {
    use crate::indexer::confidential::{check_keys_at_boot, RpcEscrowKeySource};
    let source = RpcEscrowKeySource {
        rpc: solana_rpc.clone(),
    };
    // The operator converts no events, so it has no use for the foreign-key mints.
    check_keys_at_boot(storage, keys, pinned, &source, escrow_instance)
        .await
        .map(|_| ())
        .map_err(|e| OperatorError::InvalidConfig(e.to_string()))
}

pub async fn run(
    storage: Arc<Storage>,
    common_config: PrivateChannelIndexerConfig,
    config: OperatorConfig,
    health: Option<Arc<HealthState>>,
) -> Result<(), OperatorError> {
    info!("Starting PrivateChannel Operator");
    info!("Program: {:?}", common_config.program_type);
    info!("Poll interval: {:?}", config.db_poll_interval);
    info!("Batch size: {}", config.batch_size);
    info!("Channel buffer size: {}", config.channel_buffer_size);
    info!(
        "Confirmation poll interval: {}ms",
        config.confirmation_poll_interval_ms
    );
    info!("Retry max attempts: {}", config.retry_max_attempts);

    // Config checks first: a misconfigured operator must not take the lock or migrate
    // the schema before refusing.

    // Pure config rules (zeros, source chain, instance, escrow alert sink). The withdraw
    // remint MintTo must broadcast on the source chain, so a blank source URL fails closed.
    crate::config::validate_operator_startup(&common_config, &config)
        .map_err(OperatorError::InvalidConfig)?;
    // Hand the trimmed value on, since the sender builds its client from the raw string.
    let mut common_config = common_config;
    common_config.source_rpc_url = crate::config::normalize_optional(common_config.source_rpc_url);
    let Some(escrow_instance) = common_config.escrow_instance_id else {
        return Err(OperatorError::InvalidConfig(
            "common.escrow_instance_id (COMMON_ESCROW_INSTANCE_ID) required for every operator"
                .to_string(),
        ));
    };

    // Library callers skip the binary, so load signers here too; a second call is a no-op.
    crate::operator::init_signers()
        .await
        .map_err(OperatorError::InvalidConfig)?;
    crate::operator::SignerUtil::require_operator_signer(common_config.program_type)
        .map_err(OperatorError::InvalidConfig)?;

    // Empty means unset (env renders "") and maps to None.
    let normalized_fallback_url = common_config
        .fallback_rpc_url
        .as_deref()
        .filter(|s| !s.is_empty());
    reject_escrow_fallback(common_config.program_type, normalized_fallback_url)?;

    let cancellation_token = CancellationToken::new();

    // Take the live-state lock before touching the schema or any row. A resync
    // rebuilding this database holds it exclusively, and starting underneath one would
    // mint and release against tables it is about to drop. Held for the whole run, so a
    // resync cannot start either. Refusing here is the point: orchestration retries
    // once the resync exits.
    //
    // It gets a token of its own rather than the operator's. The sender lock cancels
    // that one on its own loss, and that path is already correct: it keeps its session
    // open through the drain so no replacement can start. Only a lost live-state lock
    // needs the abrupt stop below, so the two reasons have to stay tellable apart.
    let live_lock_lost = CancellationToken::new();
    let _live_lock = storage
        .try_acquire_live_lock(
            LiveLockMode::Shared,
            OPERATOR_LOCK_ROLE,
            live_lock_lost.clone(),
            LIVE_LOCK_HEARTBEAT_INTERVAL,
        )
        .await
        .inspect_err(|e| error!("Operator refusing to start: {}", e))?;

    // Moved here from the binary so it runs under the lock, never against tables a
    // resync is dropping.
    under_live_lock(&live_lock_lost, storage.init_schema()).await?;
    // A resync that deleted rows and died no longer holds the lock; its marker is what stops us.
    under_live_lock(&live_lock_lost, storage.ensure_no_unfinished_resync())
        .await
        .inspect_err(|e| error!("Operator refusing to start: {}", e))?;

    // Taken before the boot pre-flight, not when the sender starts. The pre-flight
    // completes rows a running sender may be reminting, so a second operator has to
    // be refused before it gets that far. Held without a gap until the sender exits.
    let sender_lock = sender::acquire_sender_lock(
        &storage,
        common_config.program_type,
        cancellation_token.clone(),
        sender::SENDER_LOCK_HEARTBEAT_INTERVAL,
    )
    .await
    .inspect_err(|e| error!("Operator refusing to start: {}", e))?;

    // Initialize global RPC client with retry
    let rpc_client = Arc::new(RpcClientWithRetry::with_retry_config(
        common_config.rpc_url.clone(),
        RetryConfig::default(),
        CommitmentConfig {
            commitment: config.rpc_commitment,
        },
    ));

    // Optional destination fallback for recovery and the boot pre-flight to
    // re-check a Dead verdict.
    let fallback_rpc_client = normalized_fallback_url.map(|url| {
        Arc::new(RpcClientWithRetry::with_retry_config(
            url.to_string(),
            RetryConfig::default(),
            CommitmentConfig {
                commitment: config.rpc_commitment,
            },
        ))
    });

    // A lone prunable Solana RPC's absent status is not proof of non-inclusion, so require
    // an independent, same-cluster, reachable fallback before starting.
    // Also the last lock check before the storage writer starts, for every program type.
    under_live_lock(
        &live_lock_lost,
        validate_withdraw_fallback(
            common_config.program_type,
            &rpc_client,
            fallback_rpc_client.as_deref(),
            &common_config.rpc_url,
            normalized_fallback_url,
        ),
    )
    .await?;

    // Initialize source RPC client if configured
    let source_rpc_client = common_config.source_rpc_url.as_ref().map(|url| {
        Arc::new(RpcClientWithRetry::with_retry_config(
            url.clone(),
            RetryConfig::default(),
            CommitmentConfig {
                commitment: config.rpc_commitment,
            },
        ))
    });

    // The instance lives on Solana: the withdraw destination, the escrow operator's source.
    let solana_rpc = match common_config.program_type {
        crate::config::ProgramType::Withdraw => Some(&rpc_client),
        crate::config::ProgramType::Escrow => source_rpc_client.as_ref(),
    }
    .ok_or_else(|| OperatorError::InvalidConfig("source_rpc_url required".to_string()))?;
    under_live_lock(&live_lock_lost, async {
        use crate::operator::utils::InstanceCheckError;
        crate::operator::utils::verify_escrow_instance(solana_rpc, &escrow_instance)
            .await
            .map_err(|e| match e {
                InstanceCheckError::Unreadable(msg) => OperatorError::RpcError(msg),
                InstanceCheckError::Invalid(msg) => OperatorError::InvalidConfig(msg),
            })
    })
    .await?;

    // A missing or foreign key refuses here, not later as a reconciliation halt or parks.
    let confidential_keys = crate::indexer::confidential::load_keys()
        .map_err(|e| OperatorError::InvalidConfig(e.to_string()))?;
    let pinned = crate::indexer::confidential::load_pinned_pubkey()
        .map_err(|e| OperatorError::InvalidConfig(e.to_string()))?;
    under_live_lock(
        &live_lock_lost,
        check_confidential_keys(
            &storage,
            confidential_keys.as_deref(),
            pinned,
            solana_rpc,
            &escrow_instance,
        ),
    )
    .await
    .inspect_err(|e| error!("Operator refusing to start: {e}"))?;

    // The chain the receipt mints live on: the escrow role mints there, the withdraw role
    // burns there. The fence and the consumed set are both read from it.
    let channel_rpc = match program_type_channel_rpc(
        common_config.program_type,
        &rpc_client,
        source_rpc_client.as_ref(),
    ) {
        Some(rpc) => rpc,
        None => {
            return Err(OperatorError::InvalidConfig(
                "source_rpc_url required for Withdraw operator".to_string(),
            ))
        }
    };

    // Refuse a channel restored behind the indexer DB before any row is touched. Every
    // channel-behind skew is stopped here: stale pending rows, lost credits, re-withdrawals.
    under_live_lock(
        &live_lock_lost,
        verify_fence_for_operator(&storage, &channel_rpc, common_config.program_type),
    )
    .await?;

    // Rows an indexer restore re-created are checked against this before anything is sent.
    let consumed = under_live_lock(
        &live_lock_lost,
        build_consumed_claims(&storage, &channel_rpc, common_config.program_type),
    )
    .await
    .inspect_err(|e| error!("Operator refusing to start: {e}"))?;

    let (processor_tx, processor_rx) = mpsc::channel(config.channel_buffer_size);
    let (sender_tx, sender_rx) = mpsc::channel(config.channel_buffer_size);
    let (storage_tx, storage_rx) = mpsc::channel::<sender::TransactionStatusUpdate>(100);

    let program_type = common_config.program_type;
    let instance_pda = common_config.escrow_instance_id;

    // Started first so the boot pre-flight's reconcile can drain its quarantine sends.
    let writer_storage = storage.clone();
    let storage_writer = DbTransactionWriter::new(
        writer_storage,
        storage_rx,
        config.alert_webhook_url.clone(),
        common_config.program_type,
    );
    let storage_writer_handle = tokio::spawn(async move {
        if let Err(e) = storage_writer.start().await {
            tracing::error!("Storage writer error: {}", e);
        }
    });

    // Boot pre-flight for withdraw operators: reconcile in-flight releases, then
    // diff the on-chain bitmap against the database BEFORE any row is fetched,
    // locked, or processed.
    //
    // A database that claims a release the chain never made, or a check that could not
    // run, refuses to start. A release the database never recorded is repaired in place
    // when its row's journal proves it, and refuses to start otherwise.
    if program_type == crate::config::ProgramType::Withdraw {
        // The main rpc_client is the chain where the instance and releases live.
        let preflight = under_live_lock(
            &live_lock_lost,
            run_withdraw_preflight(
                &storage,
                &rpc_client,
                fallback_rpc_client.as_deref(),
                escrow_instance,
                &storage_tx,
                &cancellation_token,
            ),
        )
        .await
        // Only a lost sender lock cancels the token this early. Its fenced writes
        // already failed, but another operator may now own the rows, so stop.
        .and_then(|()| {
            if cancellation_token.is_cancelled() {
                Err(OperatorError::SenderLockLostAtBoot { program_type })
            } else {
                Ok(())
            }
        });

        if let Err(e) = preflight {
            // Log the error itself, so a real divergence is never hidden by a later lock loss.
            error!("Withdraw boot pre-flight failed, refusing to start: {}", e);
            stop_boot_writer(
                &live_lock_lost,
                &cancellation_token,
                storage_tx,
                storage_writer_handle,
            )
            .await;
            return Err(e);
        }
    }

    // In memory rather than a row: a process that skipped its first clean reconciliation tick,
    // or saw a confirmed breach whose halt write failed, must not move value either way.
    let solvency_fence = SolvencyFence::for_role(program_type);

    // Start fetcher task
    let fetcher_fence = solvency_fence.clone();
    let fetcher_storage = storage.clone();
    let fetcher_config = config.clone();
    let fetcher_token = cancellation_token.clone();
    let fetcher_health = health.clone();
    let fetcher_handle = tokio::spawn(async move {
        if let Err(e) = fetcher::run_fetcher(
            fetcher_storage,
            processor_tx,
            fetcher_config,
            common_config.program_type,
            fetcher_token,
            fetcher_health,
            fetcher_fence,
        )
        .await
        {
            tracing::error!("Fetcher error: {}", e);
        }
    });

    // Start processor task
    //
    // storage_tx is cloned into the processor so per-transaction quarantine
    // updates (ManualReview) flow through the same DbTransactionWriter path
    // the sender uses for status updates.
    let processor_storage = storage.clone();
    let processor_rpc = rpc_client.clone();
    let processor_fallback_rpc = fallback_rpc_client.clone();
    let processor_source_rpc = source_rpc_client.clone();
    let processor_storage_tx = storage_tx.clone();
    let processor_consumed = consumed.clone();
    let processor_handle = tokio::spawn(async move {
        processor::run_processor(
            processor_rx,
            sender_tx,
            processor_storage_tx,
            program_type,
            escrow_instance,
            processor_storage,
            processor_rpc,
            processor_fallback_rpc,
            processor_source_rpc,
            Some(processor_consumed),
        )
        .await;
    });

    // Start sender task
    let sender_fence = solvency_fence.clone();
    let sender_token = cancellation_token.clone();
    let sender_storage = storage.clone();
    let sender_commitment = config.rpc_commitment;
    let sender_source_rpc = source_rpc_client.clone();
    let sender_common_config = common_config.clone();
    let recovery_storage_tx = storage_tx.clone();
    let sender_handle = tokio::spawn(async move {
        if let Err(e) = sender::run_sender(
            &sender_common_config,
            sender_commitment,
            sender_rx,
            storage_tx,
            sender_token,
            sender_storage,
            config.retry_max_attempts,
            config.confirmation_poll_interval_ms,
            sender_source_rpc,
            sender_lock,
            sender_fence,
            Some(consumed),
        )
        .await
        {
            tracing::error!("Sender error: {}", e);
        }
    });

    // Start reconciliation task for escrow operators only.
    // Withdraw operators don't maintain escrow ATA balances, so reconciliation is skipped.
    let reconciliation_handle = if common_config.program_type == crate::config::ProgramType::Escrow
    {
        // Both are enforced above for every role. Fail loud rather than silently
        // skip reconciliation if that ever regresses.
        match (common_config.escrow_instance_id, source_rpc_client.clone()) {
            (Some(reconciliation_escrow), Some(reconciliation_rpc)) => {
                // Needed once an escrow account is configured; a malformed value refuses to start.
                let confidential_keys = private_channel_confidential::Keys::from_env()
                    .map_err(|e| OperatorError::InvalidConfig(e.to_string()))?
                    .map(Arc::new);
                let reconciliation_storage = storage.clone();
                let reconciliation_config = config.clone();
                // Custody (Solana escrow ATAs) is read from source_rpc_client;
                // channel-token supply lives on rpc_url (the PrivateChannel chain
                // the escrow operator mints to). Custody must never be read from
                // rpc_client: the escrow ATAs do not exist on the channel, so it
                // would read 0 and trip a false halt.
                let reconciliation_channel_rpc = rpc_client.clone();
                let reconciliation_health = health.clone();
                let reconciliation_token = cancellation_token.clone();
                let reconciliation_fence = solvency_fence.clone();
                tokio::spawn(async move {
                    if let Err(e) = reconciliation::run_reconciliation(
                        reconciliation_storage,
                        reconciliation_config,
                        reconciliation_rpc,
                        reconciliation_channel_rpc,
                        reconciliation_escrow,
                        confidential_keys,
                        reconciliation_health,
                        reconciliation_token,
                        reconciliation_fence,
                    )
                    .await
                    {
                        tracing::error!("Reconciliation error: {}", e);
                    }
                })
            }
            _ => {
                return Err(OperatorError::RpcError(
                    "escrow reconciliation requires both escrow_instance_id and \
                     source_rpc_url; one is missing after startup validation"
                        .to_string(),
                ));
            }
        }
    } else {
        tokio::spawn(async {})
    };

    // Recovery worker: resolves rows stuck in Processing after a crash.
    let recovery_handle = {
        let recovery_storage = storage.clone();
        let recovery_rpc = rpc_client.clone();
        let recovery_fallback = fallback_rpc_client.clone();
        let recovery_program_type = common_config.program_type;
        let recovery_instance = instance_pda;
        let recovery_token = cancellation_token.clone();
        tokio::spawn(async move {
            if let Err(e) = recovery::run_recovery_worker(
                recovery_storage,
                recovery_rpc,
                recovery_fallback,
                recovery_program_type,
                recovery_instance,
                recovery_storage_tx,
                recovery_token,
            )
            .await
            {
                tracing::error!("Recovery worker error: {}", e);
            }
        })
    };

    // Completes released withdrawals on finalized proof. Its own task, not a sender arm,
    // so a sender blocked in a send cannot hold the rotation gate behind it.
    let promotion_handle = if program_type == crate::config::ProgramType::Withdraw {
        let promotion_storage = storage.clone();
        let promotion_rpc = rpc_client.clone();
        let promotion_token = cancellation_token.clone();
        tokio::spawn(release_promotion::run_release_promotion(
            promotion_storage,
            promotion_rpc,
            promotion_token,
        ))
    } else {
        tokio::spawn(async {})
    };

    // Withdraw operators only: they broadcast ReleaseFunds to rpc_url, where the
    // first release signer pays.
    let feepayer_monitor_handle =
        if common_config.program_type == crate::config::ProgramType::Withdraw {
            let feepayer_config = config.clone();
            let feepayer_rpc = rpc_client.clone();
            let feepayer_program_type = common_config.program_type;
            let feepayer_token = cancellation_token.clone();
            tokio::spawn(async move {
                if let Err(e) = feepayer_monitor::run_feepayer_monitor(
                    feepayer_config,
                    feepayer_rpc,
                    feepayer_program_type,
                    feepayer_token,
                )
                .await
                {
                    tracing::error!("Feepayer monitor error: {}", e);
                }
            })
        } else {
            tokio::spawn(async {})
        };

    info!("Operator started, waiting for shutdown signal or task exit...");

    // Task supervision.
    //
    // We race ctrl-c against each critical task's JoinHandle; whichever
    // fires first wins, and every arm except a failed ctrl-c listener falls
    // through to the one stop path below.
    // A task exit increments the OPERATOR_TASK_EXIT metric with a task
    // label so dashboards can tell which one failed without tailing logs.
    //
    // The recovery worker is critical: if it dies, stuck-Processing rows stop
    // being recovered, so an unexpected exit must page and restart like the
    // pipeline stages. Release promotion is critical for the same reason on the
    // withdraw role, and reconciliation on the escrow role: a dead loop silently
    // stops every solvency check. The feepayer monitor is not watched.
    //
    // Handles are polled by mutable reference so ownership stays here and they
    // can still be moved into the stop path below.
    let mut workers = OperatorWorkers {
        fetcher: fetcher_handle,
        processor: processor_handle,
        sender: sender_handle,
        storage_writer: storage_writer_handle,
        recovery: recovery_handle,
        promotion: promotion_handle,
        reconciliation: reconciliation_handle,
        feepayer: feepayer_monitor_handle,
    };
    // The withdraw role's placeholder finishes at once, so only escrow watches it.
    let watch_reconciliation = program_type == crate::config::ProgramType::Escrow;
    let watch_promotion = program_type == crate::config::ProgramType::Withdraw;

    // Two orderings matter here. `biased;` keeps the stop signal ahead of every task
    // branch, so a task ending at the same instant cannot turn a deliberate stop into a
    // false-positive `critical_exit`. Within the stop signal itself a lost lock outranks
    // an interrupt, which is what stop_signal settles.
    let cause = tokio::select! {
        biased;
        reason = stop_signal(tokio::signal::ctrl_c(), live_lock_lost.clone()) => {
            // A lost lock needs nothing here: the stop path sees it before any drain starts.
            if reason.map_err(|_| OperatorError::ShutdownChannelSend)? == StopReason::Interrupted {
                info!("Shutdown signal received, initiating graceful shutdown...");
            }
            StopCause::Requested
        }
        // Only a lost sender lock cancels this token while running; every task then exits on it.
        _ = cancellation_token.cancelled() => StopCause::SenderLockLost(program_type),
        joined = &mut workers.fetcher => worker_exited(Worker::Fetcher, joined),
        joined = &mut workers.processor => worker_exited(Worker::Processor, joined),
        joined = &mut workers.sender => worker_exited(Worker::Sender, joined),
        joined = &mut workers.storage_writer => worker_exited(Worker::StorageWriter, joined),
        joined = &mut workers.recovery => worker_exited(Worker::Recovery, joined),
        joined = &mut workers.promotion, if watch_promotion => {
            worker_exited(Worker::Promotion, joined)
        }
        joined = &mut workers.reconciliation, if watch_reconciliation => {
            worker_exited(Worker::Reconciliation, joined)
        }
    };
    if let StopCause::Exited(task) = cause {
        critical_exit(program_type.as_label(), task.label());
    }

    shutdown_unless_lock_lost(
        &live_lock_lost,
        cancellation_token,
        storage,
        workers,
        cause,
        config.batch_size,
        config.db_poll_interval,
    )
    .await?;

    info!("Operator shutdown complete");
    Ok(())
}

/// Logs a worker's panic or cancellation here, since a lost lock or failed drain returns early.
fn worker_exited(task: Worker, joined: Result<(), tokio::task::JoinError>) -> StopCause {
    if let Err(join_error) = joined {
        error!(
            task = task.label(),
            "Critical operator task failed: {}", join_error
        );
    }
    StopCause::Exited(task)
}

/// The operator's long-running tasks, kept together so every stop path handles the same set.
struct OperatorWorkers {
    fetcher: JoinHandle<()>,
    processor: JoinHandle<()>,
    sender: JoinHandle<()>,
    storage_writer: JoinHandle<()>,
    recovery: JoinHandle<()>,
    promotion: JoinHandle<()>,
    reconciliation: JoinHandle<()>,
    feepayer: JoinHandle<()>,
}

/// Why the running operator is stopping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopCause {
    /// An interrupt, or a lost live-state lock that the stop path itself handles.
    Requested,
    SenderLockLost(crate::config::ProgramType),
    Exited(Worker),
}

/// A supervised operator task, named for the exit metric and error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Worker {
    Fetcher,
    Processor,
    Sender,
    StorageWriter,
    Recovery,
    Promotion,
    Reconciliation,
}

impl Worker {
    fn label(self) -> &'static str {
        match self {
            Worker::Fetcher => "fetcher",
            Worker::Processor => "processor",
            Worker::Sender => "sender",
            Worker::StorageWriter => "storage_writer",
            Worker::Recovery => "recovery",
            Worker::Promotion => "release_promotion",
            Worker::Reconciliation => "reconciliation",
        }
    }
}

impl OperatorWorkers {
    fn abort_handles(&self) -> [AbortHandle; 8] {
        [
            self.fetcher.abort_handle(),
            self.processor.abort_handle(),
            self.sender.abort_handle(),
            self.storage_writer.abort_handle(),
            self.recovery.abort_handle(),
            self.promotion.abort_handle(),
            self.reconciliation.abort_handle(),
            self.feepayer.abort_handle(),
        ]
    }

    fn handle_mut(&mut self, task: Worker) -> &mut JoinHandle<()> {
        match task {
            Worker::Fetcher => &mut self.fetcher,
            Worker::Processor => &mut self.processor,
            Worker::Sender => &mut self.sender,
            Worker::StorageWriter => &mut self.storage_writer,
            Worker::Recovery => &mut self.recovery,
            Worker::Promotion => &mut self.promotion,
            Worker::Reconciliation => &mut self.reconciliation,
        }
    }

    /// Polling a JoinHandle again after it completed panics, and the stop path awaits
    /// every handle, so the one select already joined is swapped for a finished stand-in.
    fn replace_joined(&mut self, joined: Worker) {
        *self.handle_mut(joined) = tokio::spawn(async {});
    }
}

/// The one stop path for the running operator, whatever ended the select. It drains only
/// while the lock is held; once lost, a resync may be dropping the tables the drain writes
/// to, so every worker is aborted and awaited instead.
async fn shutdown_unless_lock_lost(
    lock_lost: &CancellationToken,
    cancellation_token: CancellationToken,
    storage: Arc<Storage>,
    mut workers: OperatorWorkers,
    cause: StopCause,
    batch_size: u16,
    db_poll_interval: Duration,
) -> Result<(), OperatorError> {
    if let StopCause::Exited(task) = cause {
        workers.replace_joined(task);
    }
    let aborts = workers.abort_handles();
    let token = cancellation_token.clone();
    let OperatorWorkers {
        fetcher,
        processor,
        sender,
        storage_writer,
        recovery,
        promotion,
        reconciliation,
        feepayer,
    } = workers;

    let drained = drain_unless_lock_lost(lock_lost, &token, &aborts, async move {
        shutdown_operator(
            cancellation_token,
            storage,
            fetcher,
            processor,
            sender,
            storage_writer,
            reconciliation,
            feepayer,
            recovery,
            batch_size,
            db_poll_interval,
        )
        .await
        .map_err(|_| OperatorError::ShutdownChannelSend)?;
        // Already cancelled by shutdown_operator; this only waits out the pass in progress.
        if let Err(e) = promotion.await {
            error!("Release promotion join error during shutdown: {}", e);
        }
        Ok::<(), OperatorError>(())
    })
    .await;
    // A stage that timed out only detached its task, so stop it before the lock guard drops.
    crate::shutdown_utils::abort_and_await_writers(&aborts).await;
    drained??;

    // Still an error after a clean drain, so the supervisor restarts the operator.
    match cause {
        StopCause::Exited(task) => Err(OperatorError::CriticalTaskExited { task: task.label() }),
        StopCause::SenderLockLost(program_type) => {
            Err(OperatorError::SenderLockLost { program_type })
        }
        StopCause::Requested => Ok(()),
    }
}

/// The channel endpoint for `program_type`: `rpc_url` for escrow, `source_rpc_url` for withdraw.
fn program_type_channel_rpc(
    program_type: crate::config::ProgramType,
    rpc_client: &Arc<RpcClientWithRetry>,
    source_rpc_client: Option<&Arc<RpcClientWithRetry>>,
) -> Option<Arc<RpcClientWithRetry>> {
    match program_type {
        crate::config::ProgramType::Escrow => Some(rpc_client.clone()),
        crate::config::ProgramType::Withdraw => source_rpc_client.cloned(),
    }
}

/// Build the claim-time consumed set from each receipt mint's channel history. The index
/// must cover the newest block first, or a mint landed just before boot could be missing.
async fn build_consumed_claims(
    storage: &Arc<Storage>,
    channel_rpc: &Arc<RpcClientWithRetry>,
    program_type: crate::config::ProgramType,
) -> Result<sender::ConsumedClaims, OperatorError> {
    let role = match program_type {
        crate::config::ProgramType::Escrow => crate::storage::TransactionType::Deposit,
        crate::config::ProgramType::Withdraw => crate::storage::TransactionType::Withdrawal,
    };
    // The walk sees only the history the channel still serves. Truncate never cuts past the
    // withdraw checkpoint + 1, so a floor above that means the indexer DB was restored to
    // before a truncate and may have forgotten a mint the channel no longer shows.
    let withdraw_checkpoint = storage
        .get_committed_checkpoint(&program_key(crate::config::ProgramType::Withdraw))
        .await?;
    if let Some(checkpoint) = withdraw_checkpoint {
        let floor = channel_rpc.get_first_available_block().await.map_err(|e| {
            OperatorError::ConsumedSet {
                reason: format!("channel first available block unreadable: {e}"),
            }
        })?;
        if floor > checkpoint.saturating_add(1) {
            return Err(OperatorError::ConsumedSet {
                reason: format!(
                    "the withdraw indexer checkpoint {checkpoint} is below the channel's first \
                     available block {floor}: the indexer DB is older than the history the \
                     channel keeps, so a mint it forgot may be pruned. Restore it to a target \
                     well after the floor's block time"
                ),
            });
        }
    }
    // With no mints yet the address index wait moves to the first lazy walk.
    let index_ready = !storage.get_mint_addresses().await?.is_empty();
    if index_ready {
        sender::ensure_address_index(channel_rpc)
            .await
            .map_err(|reason| OperatorError::ConsumedSet { reason })?;
    }
    let cache = sender::ConsumedSetCache::build_at_boot(
        channel_rpc,
        storage,
        crate::operator::CONSUMED_SET_PAGE_SIZE,
        role,
    )
    .await
    .map_err(|reason| OperatorError::ConsumedSet { reason })?;
    Ok(sender::ConsumedClaims::new(
        cache,
        channel_rpc.clone(),
        index_ready,
    ))
}

/// How long boot waits for a lagging channel tip to reach the fence slot.
const FENCE_WAIT: FenceWait = FenceWait::UntilTip {
    poll: std::time::Duration::from_secs(1),
    budget: std::time::Duration::from_secs(600),
};

/// Both roles read the fence from the withdraw indexer's checkpoint row: only that
/// indexer sees channel blocks with their hashes.
async fn verify_fence_for_operator(
    storage: &Storage,
    channel_rpc: &RpcClientWithRetry,
    program_type: crate::config::ProgramType,
) -> Result<(), OperatorError> {
    let fence = storage.get_channel_fence().await?;
    match verify_channel_fence(channel_rpc, fence.as_ref(), FENCE_WAIT).await {
        FenceVerdict::Ok if fence.is_none() => {
            // Expected once after an upgrade or a withdraw resync; persistent means no withdraw indexer.
            warn!("No channel fence yet; a restored channel cannot be detected until the withdraw indexer writes one");
            Ok(())
        }
        FenceVerdict::Ok => {
            info!(?fence, "Channel fence verified");
            Ok(())
        }
        FenceVerdict::Mismatch(reason) => {
            metrics::CHANNEL_FENCE_MISMATCH
                .with_label_values(&[program_type.as_label()])
                .inc();
            error!("Operator refusing to start: {reason}");
            Err(OperatorError::ChannelFence { reason })
        }
        FenceVerdict::Unavailable(reason) => {
            error!("Operator refusing to start, channel fence unchecked: {reason}");
            Err(OperatorError::ChannelFenceUnchecked { reason })
        }
    }
}

/// Reconcile in-flight releases, then diff the on-chain bitmap against the
/// database. Returns `Ok` only when the check ran and found them consistent.
async fn run_withdraw_preflight(
    storage: &Arc<Storage>,
    rpc_client: &Arc<RpcClientWithRetry>,
    fallback_rpc_client: Option<&RpcClientWithRetry>,
    instance_pda: solana_sdk::pubkey::Pubkey,
    storage_tx: &mpsc::Sender<sender::TransactionStatusUpdate>,
    cancellation_token: &CancellationToken,
) -> Result<(), OperatorError> {
    // Idempotent passes absorb rows that flip Processing to terminal across iterations.
    const MAX_RECONCILE_PASSES: u32 = 8;

    // Best-effort: the bitmap check below is the gate, so a reconcile error only warns.
    if let Err(e) = recovery::boot_reconcile_processing(
        storage,
        rpc_client,
        fallback_rpc_client,
        crate::config::ProgramType::Withdraw,
        Some(instance_pda),
        storage_tx,
        cancellation_token,
        MAX_RECONCILE_PASSES,
    )
    .await
    {
        warn!(
            "Boot reconcile failed, proceeding to bitmap validation: {}",
            e
        );
    }

    // Boot is the only safe window for the pending_remint pass. Once run_sender
    // starts it owns every such row, loads them in pages into its queue and may put a
    // remint in flight; completing one from underneath it would pay the
    // withdrawal and remint the burn. This returns before our sender is spawned,
    // and the sender lock held since startup keeps any other operator's out. The
    // completion runs on that lock's session, so it cannot land once the lock is lost.
    // Best-effort for the same reason as the reconcile above.
    // Time-bounded because startup waits on it: an unbounded pass over a large
    // backlog on a degraded RPC would hold withdrawals down indefinitely.
    if let Err(e) = recovery::reconcile_landed_withdrawals(
        storage,
        &recovery::RecoveryFinality::new(rpc_client, fallback_rpc_client),
        crate::storage::common::models::TransactionStatus::PendingRemint,
        recovery::BOOT_RECONCILE_BUDGET,
        // Boot runs once, so the cursor has nowhere to resume to. If the budget
        // is spent the bitmap check below decides whether the operator may start.
        &mut 0,
        cancellation_token,
    )
    .await
    {
        warn!(
            "Pending-remint reconcile failed, proceeding to bitmap validation: {}",
            e
        );
    }

    // Any result short of a verdict refuses to start. Nothing re-runs this check later,
    // so starting without it could let a rotation erase the evidence of a divergence.
    let verdict = sender::validate_bitmap_consistency(
        storage,
        rpc_client,
        fallback_rpc_client,
        Some(instance_pda),
    )
    .await;
    match verdict {
        // Once the sender lock is lost, report that instead of a read error.
        // A divergence is still reported as itself.
        Err(e)
            if cancellation_token.is_cancelled()
                && !matches!(
                    e,
                    OperatorError::Program(crate::error::ProgramError::BitmapDivergence { .. })
                ) =>
        {
            warn!("Withdrawal bitmap check failed after the sender lock was lost: {e}");
            Err(OperatorError::SenderLockLostAtBoot {
                program_type: crate::config::ProgramType::Withdraw,
            })
        }
        other => other,
    }
}

/// Escrow mints land on the channel, and nothing proves a fallback serves the channel. A
/// wrong-chain fallback's honest absence would read as Dead and re-mint a landed deposit.
/// Without one, a pruned primary degrades to Uncertain instead.
fn reject_escrow_fallback(
    program_type: crate::config::ProgramType,
    fallback_url: Option<&str>,
) -> Result<(), OperatorError> {
    if program_type == crate::config::ProgramType::Escrow && fallback_url.is_some() {
        return Err(OperatorError::InvalidConfig(
            "fallback_rpc_url is not supported for the escrow operator: its finality checks \
             must come from the channel rpc_url alone"
                .to_string(),
        ));
    }
    Ok(())
}

/// Withdraw-only gate for the Solana fallback. A missing fallback only warns: the on-chain
/// bitmap is the release-side authority, so a second endpoint is defense-in-depth. A
/// configured one must be independent, same-cluster and reachable, else refuse to start.
/// Archival depth is left to the per-attempt ledger-floor check.
async fn validate_withdraw_fallback(
    program_type: crate::config::ProgramType,
    rpc_client: &RpcClientWithRetry,
    fallback: Option<&RpcClientWithRetry>,
    rpc_url: &str,
    fallback_url: Option<&str>,
) -> Result<(), OperatorError> {
    if program_type != crate::config::ProgramType::Withdraw {
        return Ok(());
    }

    let (Some(fallback), Some(fallback_url)) = (fallback, fallback_url) else {
        warn!(
            "withdraw operator started without a fallback_rpc_url: release-side Dead is gated by \
             the on-chain withdrawal bitmap; a second endpoint is recommended defense-in-depth"
        );
        return Ok(());
    };

    if fallback_url == rpc_url {
        return Err(OperatorError::RpcError(
            "fallback_rpc_url must differ from rpc_url: an independent endpoint, not the same node"
                .to_string(),
        ));
    }

    // getGenesisHash doubles as a reachability probe for each endpoint.
    let primary_genesis = rpc_client
        .get_genesis_hash()
        .await
        .map_err(|e| OperatorError::RpcError(format!("rpc_url unreachable at startup: {e}")))?;
    let fallback_genesis = fallback.get_genesis_hash().await.map_err(|e| {
        OperatorError::RpcError(format!("fallback_rpc_url unreachable at startup: {e}"))
    })?;

    if primary_genesis != fallback_genesis {
        return Err(OperatorError::RpcError(
            "fallback_rpc_url is on a different cluster than rpc_url (genesis hash mismatch)"
                .to_string(),
        ));
    }

    Ok(())
}

/// Stop every worker outright, for a lost live-state lock.
///
/// Nothing may drain: Postgres frees the lock the instant our session dies, so a resync may
/// already be dropping the tables these tasks broadcast and write into. Costs no more than
/// an abrupt kill, which the recovery worker already handles.
///
/// Waits for the workers to stop rather than only asking, since returning is what lets the
/// lock go and an aborted task can still have a write in flight.
async fn stop_without_draining(cancellation_token: &CancellationToken, workers: &[AbortHandle]) {
    error!("Live-state lock lost; stopping without draining");
    cancellation_token.cancel();
    crate::shutdown_utils::abort_and_await_writers(workers).await;
}

/// Stop the storage writer when boot refuses to start.
///
/// It normally drains so queued ManualReview updates land. If the live-state lock is lost
/// before or during the drain, a resync may own these rows, so it is aborted and awaited instead.
async fn stop_boot_writer(
    lock_lost: &CancellationToken,
    cancellation_token: &CancellationToken,
    storage_tx: mpsc::Sender<sender::TransactionStatusUpdate>,
    writer: tokio::task::JoinHandle<()>,
) {
    // The writer exits only when its channel closes, and this is the only sender so far.
    drop(storage_tx);
    cancellation_token.cancel();
    let abort = writer.abort_handle();
    // Biased, so a lock that is already lost never starts the drain.
    tokio::select! {
        biased;
        _ = lock_lost.cancelled() => {
            stop_without_draining(cancellation_token, &[abort]).await;
        }
        joined = writer => {
            if let Err(join_err) = joined {
                error!(
                    "Storage writer join error during refuse-to-start: {}",
                    join_err
                );
            }
        }
    }
}

/// Log + metric for a critical task that exited before cancellation. The caller still runs
/// the stop path for the others, then returns an error so the supervisor restarts it.
fn critical_exit(program_type_label: &str, task_name: &str) {
    error!(
        task = task_name,
        "Critical operator task exited unexpectedly — triggering shutdown",
    );
    metrics::OPERATOR_TASK_EXIT
        .with_label_values(&[program_type_label, task_name])
        .inc();
}

#[cfg(test)]
mod tests {
    use super::*;
    use mockito::{Matcher, Server};
    use serde_json::json;

    /// The escrow operator has no checkpoint of its own with block hashes, so it reads the
    /// withdraw row's fence: a mismatch there refuses its boot.
    #[tokio::test]
    async fn escrow_boot_reads_withdraw_fence_row() {
        use crate::operator::RetryConfig;
        use crate::storage::common::storage::mock::MockStorage;
        use mockito::{Matcher, Server};
        use serde_json::json;

        let mut server = Server::new_async().await;
        let _slot = server
            .mock("POST", "/")
            .match_body(Matcher::PartialJson(json!({ "method": "getSlot" })))
            .with_body(json!({ "jsonrpc": "2.0", "id": 1, "result": 500 }).to_string())
            .create();
        let _block = server
            .mock("POST", "/")
            .match_body(Matcher::PartialJson(
                json!({ "method": "getBlock", "params": [300] }),
            ))
            .with_body(
                json!({ "jsonrpc": "2.0", "id": 1, "result": {
                    "blockhash": "Reproduced300", "parentSlot": 299
                }})
                .to_string(),
            )
            .create();
        let rpc = RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: std::time::Duration::from_millis(1),
                max_delay: std::time::Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        );

        let mock = MockStorage::new();
        // An escrow checkpoint far ahead must not matter: only the withdraw fence does.
        mock.set_checkpoint("escrow", 900);
        mock.set_channel_fence(300, "Original300");
        let storage = Storage::Mock(mock.clone());
        let err = verify_fence_for_operator(&storage, &rpc, crate::config::ProgramType::Escrow)
            .await
            .expect_err("a re-produced fence block must refuse the escrow operator");
        assert!(matches!(err, OperatorError::ChannelFence { .. }), "{err}");

        // No fence yet (first boot after the upgrade) starts without a check.
        let fresh = Storage::Mock(MockStorage::new());
        verify_fence_for_operator(&fresh, &rpc, crate::config::ProgramType::Escrow)
            .await
            .expect("a null fence skips the check");
    }

    /// The consumed walk sees only the history the channel still serves, so an indexer DB
    /// whose withdraw checkpoint is below the channel's floor must not boot an operator.
    /// Truncate never cuts past checkpoint + 1, which pins the boundary on both sides. With
    /// no withdraw checkpoint there is nothing to compare, and the channel is not read.
    #[tokio::test]
    async fn boot_refuses_an_indexer_db_older_than_the_channel_floor() {
        let floor: u64 = 5_000;
        let mut server = Server::new_async().await;
        let floor_reads = server
            .mock("POST", "/")
            .match_body(Matcher::PartialJson(
                json!({ "method": "getFirstAvailableBlock" }),
            ))
            .with_body(json!({ "jsonrpc": "2.0", "id": 1, "result": floor }).to_string())
            .expect(3)
            .create();
        let rpc = Arc::new(RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: std::time::Duration::from_millis(1),
                max_delay: std::time::Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        ));
        // (case, withdraw checkpoint, refused)
        let cases = [
            ("no withdraw checkpoint", None, false),
            ("cut right after the checkpoint", Some(floor - 1), false),
            ("checkpoint past the floor", Some(floor + 1_000), false),
            ("a cut block above the checkpoint", Some(floor - 2), true),
        ];
        for (case, checkpoint, refused) in cases {
            let mock = MockStorage::new();
            if let Some(slot) = checkpoint {
                mock.set_checkpoint("withdraw", slot);
            }
            let storage = Arc::new(Storage::Mock(mock));
            let result =
                build_consumed_claims(&storage, &rpc, crate::config::ProgramType::Withdraw).await;
            if refused {
                assert!(
                    matches!(&result, Err(OperatorError::ConsumedSet { reason })
                        if reason.contains("is below the channel's first available block")),
                    "{case}: {:?}",
                    result.err()
                );
            } else {
                result.expect(case);
            }
        }
        floor_reads.assert();
    }

    /// Every worker must be stopped outright, not asked to finish, and be stopped by the
    /// time this returns: returning is what releases the lock, and a drain or a straggler
    /// would write into tables a resync may already be dropping.
    #[tokio::test]
    async fn stop_without_draining_aborts_every_worker() {
        let workers: Vec<_> = (0..3)
            .map(|_| tokio::spawn(async { std::future::pending::<()>().await }))
            .collect();
        let aborts: Vec<_> = workers.iter().map(|w| w.abort_handle()).collect();
        let cancellation_token = CancellationToken::new();

        stop_without_draining(&cancellation_token, &aborts).await;

        for abort in &aborts {
            assert!(
                abort.is_finished(),
                "a worker still running when this returned could write after the lock is freed"
            );
        }
        assert!(
            cancellation_token.is_cancelled(),
            "the shared token must be cancelled so cooperative tasks stop too"
        );
        for worker in workers {
            assert!(
                worker.await.unwrap_err().is_cancelled(),
                "a worker that was only signalled, not aborted, could still write"
            );
        }
    }

    /// How the sender stand-in behaves once cancelled.
    #[derive(Clone, Copy)]
    enum SenderStub {
        /// Submits `n` queued items, then exits.
        Drains(usize),
        /// Keeps submitting until it is aborted.
        DrainsForever,
    }

    /// Workers that exit on cancel, except the sender, which keeps "submitting" queued work.
    /// Returns the workers and the count of submissions the sender made after the cancel.
    fn operator_workers(
        token: &CancellationToken,
        sender: SenderStub,
    ) -> (OperatorWorkers, Arc<std::sync::atomic::AtomicUsize>) {
        let stub = || {
            let token = token.clone();
            tokio::spawn(async move { token.cancelled().await })
        };
        let submitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sender_token = token.clone();
        let sender_submitted = Arc::clone(&submitted);
        let sender = tokio::spawn(async move {
            sender_token.cancelled().await;
            let mut left = match sender {
                SenderStub::Drains(n) => n,
                SenderStub::DrainsForever => usize::MAX,
            };
            while left > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
                sender_submitted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                left -= 1;
            }
        });
        let workers = OperatorWorkers {
            fetcher: stub(),
            processor: stub(),
            sender,
            storage_writer: stub(),
            recovery: stub(),
            promotion: stub(),
            reconciliation: stub(),
            feepayer: stub(),
        };
        (workers, submitted)
    }

    /// Bounds a stop path well below shutdown_operator's own 90 s process exit.
    async fn stop_within_bound(
        lock_lost: &CancellationToken,
        token: CancellationToken,
        workers: OperatorWorkers,
        cause: StopCause,
    ) -> Result<(), OperatorError> {
        tokio::time::timeout(
            Duration::from_secs(60),
            shutdown_unless_lock_lost(
                lock_lost,
                token,
                Arc::new(Storage::Mock(MockStorage::new())),
                workers,
                cause,
                1,
                Duration::ZERO,
            ),
        )
        .await
        .expect("the stop path must finish")
    }

    /// With the lock held, an interrupt still gets the full drain.
    #[tokio::test(start_paused = true)]
    async fn stop_path_drains_while_the_lock_is_held() {
        let token = CancellationToken::new();
        let (workers, submitted) = operator_workers(&token, SenderStub::Drains(3));
        let aborts = workers.abort_handles();

        let result = stop_within_bound(
            &CancellationToken::new(),
            token,
            workers,
            StopCause::Requested,
        )
        .await;

        assert!(result.is_ok(), "a held lock must stop cleanly: {result:?}");
        assert_eq!(
            submitted.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "the sender must finish its drain"
        );
        assert!(aborts.iter().all(|a| a.is_finished()));
    }

    /// Once the lock is lost, before or during the stop, nothing may keep draining.
    #[tokio::test(start_paused = true)]
    async fn stop_path_does_not_drain_after_the_lock_is_lost() {
        for lost_before_the_call in [true, false] {
            let token = CancellationToken::new();
            let lock_lost = CancellationToken::new();
            let (workers, submitted) = operator_workers(&token, SenderStub::DrainsForever);
            let aborts = workers.abort_handles();
            if lost_before_the_call {
                lock_lost.cancel();
            } else {
                let canceller = lock_lost.clone();
                let seen = Arc::clone(&submitted);
                tokio::spawn(async move {
                    while seen.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    canceller.cancel();
                });
            }

            let result = stop_within_bound(&lock_lost, token, workers, StopCause::Requested).await;

            assert!(
                matches!(
                    result,
                    Err(OperatorError::Storage(
                        crate::error::StorageError::LiveStateLockLost
                    ))
                ),
                "lost before the call: {lost_before_the_call}: {result:?}"
            );
            assert!(
                aborts.iter().all(|a| a.is_finished()),
                "every worker must be stopped before the lock guard can drop"
            );
            let at_return = submitted.load(std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                submitted.load(std::sync::atomic::Ordering::SeqCst),
                at_return,
                "the sender kept submitting after the stop returned"
            );
            if lost_before_the_call {
                assert_eq!(at_return, 0, "a lock lost first must never start the drain");
            }
        }
    }

    /// A worker that select already joined must not be polled again, and the exit stays an error.
    #[tokio::test(start_paused = true)]
    async fn stop_path_survives_a_worker_that_already_exited() {
        for task in [
            Worker::Fetcher,
            Worker::Processor,
            Worker::Sender,
            Worker::StorageWriter,
            Worker::Recovery,
            Worker::Promotion,
            Worker::Reconciliation,
        ] {
            let token = CancellationToken::new();
            let (mut workers, _) = operator_workers(&token, SenderStub::Drains(1));
            let exited = workers.handle_mut(task);
            exited.abort();
            let _ = (&mut *exited).await;
            let aborts = workers.abort_handles();

            let result = stop_within_bound(
                &CancellationToken::new(),
                token,
                workers,
                StopCause::Exited(task),
            )
            .await;

            assert!(
                matches!(result, Err(OperatorError::CriticalTaskExited { task: t }) if t == task.label()),
                "{task:?}: {result:?}"
            );
            assert!(aborts.iter().all(|a| a.is_finished()), "{task:?}");
        }
    }

    /// A real storage writer on a mock, with one ManualReview update already queued.
    fn boot_writer() -> (
        MockStorage,
        mpsc::Sender<sender::TransactionStatusUpdate>,
        tokio::task::JoinHandle<()>,
    ) {
        let mock = MockStorage::new();
        let (storage_tx, storage_rx) = mpsc::channel(8);
        // No webhook, so a ManualReview update is only a status write.
        let writer = DbTransactionWriter::new(
            Arc::new(Storage::Mock(mock.clone())),
            storage_rx,
            None,
            crate::config::ProgramType::Withdraw,
        );
        storage_tx
            .try_send(sender::TransactionStatusUpdate {
                transaction_id: 1,
                trace_id: None,
                status: TransactionStatus::ManualReview,
                counterpart_signature: None,
                processed_at: None,
                error_message: Some("boot reconcile".to_string()),
                remint_signature: None,
                remint_attempted: false,
                alert_only: false,
            })
            .expect("queue the update");
        let handle = tokio::spawn(async move {
            let _ = writer.start().await;
        });
        (mock, storage_tx, handle)
    }

    /// A refused boot with the lock still held must flush what the preflight queued.
    #[tokio::test]
    async fn refused_boot_drains_the_writer_while_the_lock_is_held() {
        let (mock, storage_tx, handle) = boot_writer();
        let writer = handle.abort_handle();
        let cancellation_token = CancellationToken::new();

        stop_boot_writer(
            &CancellationToken::new(),
            &cancellation_token,
            storage_tx,
            handle,
        )
        .await;

        assert_eq!(mock.calls("update_transaction_status"), 1);
        assert!(writer.is_finished());
        assert!(cancellation_token.is_cancelled());
    }

    /// Once the lock is lost a resync may own these rows, so nothing queued may land, and
    /// the writer must be stopped before we return and free the lock.
    #[tokio::test]
    async fn refused_boot_aborts_the_writer_once_the_lock_is_lost() {
        let (mock, storage_tx, handle) = boot_writer();
        let writer = handle.abort_handle();
        let cancellation_token = CancellationToken::new();
        let lock_lost = CancellationToken::new();
        lock_lost.cancel();

        stop_boot_writer(&lock_lost, &cancellation_token, storage_tx, handle).await;

        assert_eq!(
            mock.calls("update_transaction_status"),
            0,
            "a queued update must not land after the lock is lost"
        );
        assert!(writer.is_finished());
        assert!(cancellation_token.is_cancelled());
    }

    /// A drain that is still waiting when the lock goes must stop, not keep writing.
    #[tokio::test]
    async fn refused_boot_stops_draining_when_the_lock_is_lost_midway() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let started = Arc::new(AtomicBool::new(false));
        let stopped = Arc::new(AtomicBool::new(false));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (writer_started, guard) = (started.clone(), SetOnDrop(stopped.clone()));
        // A writer stuck mid-drain, standing in for a slow write or webhook call.
        let handle = tokio::spawn(async move {
            let _guard = guard;
            writer_started.store(true, Ordering::SeqCst);
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        let (storage_tx, _storage_rx) = mpsc::channel(1);
        let cancellation_token = CancellationToken::new();
        let lock_lost = CancellationToken::new();
        let canceller = lock_lost.clone();
        // Lose the lock only once the writer is really draining.
        tokio::spawn(async move {
            let _ = started_rx.await;
            canceller.cancel();
        });

        tokio::time::timeout(
            Duration::from_secs(5),
            stop_boot_writer(&lock_lost, &cancellation_token, storage_tx, handle),
        )
        .await
        .expect("the drain must stop once the lock is lost");

        assert!(
            started.load(Ordering::SeqCst),
            "the writer must have been draining when the lock went"
        );
        assert!(
            stopped.load(Ordering::SeqCst),
            "the writer must be aborted and stopped"
        );
        assert!(cancellation_token.is_cancelled());
    }

    use crate::config::{PostgresConfig, ProgramType, StorageType};
    use crate::operator::utils::account_util::bitmap_account_bytes;
    use crate::operator::utils::rpc_util::RetryConfig;
    use crate::operator::TransactionBuilder;
    use crate::storage::common::amount::TokenAmount;
    use crate::storage::common::models::{DbTransaction, TransactionStatus, TransactionType};
    use crate::storage::common::storage::mock::MockStorage;
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;
    use private_channel_metrics::prometheus;
    use solana_keychain::SolanaSigner;
    use solana_sdk::hash::Hash;
    use solana_sdk::pubkey::Pubkey;
    use std::time::Duration;

    // Single attempt with negligible backoff so a failed read resolves fast.
    fn make_rpc_client(url: &str) -> RpcClientWithRetry {
        RpcClientWithRetry::with_retry_config(
            url.to_string(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        )
    }

    /// The finalized anchor the boot bitmap read is bound to. Without it the
    /// read is refused as unanchored and the pre-flight never runs its diff.
    fn mock_finalized_anchor(server: &mut mockito::ServerGuard) -> mockito::Mock {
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
                        "context": {"slot": 900},
                        "value": {
                            "blockhash": "11111111111111111111111111111111",
                            "lastValidBlockHeight": 1_000u64
                        }
                    }
                })
                .to_string(),
            )
            .expect_at_least(1)
            .create()
    }

    fn mock_bitmap_account(
        server: &mut mockito::ServerGuard,
        generation: u64,
        consumed: &[u64],
    ) -> mockito::Mock {
        let bytes = bitmap_account_bytes(generation, consumed, 255);
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_body(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "context": {"slot": 900},
                        "value": {
                            "owner": Pubkey::new_unique().to_string(),
                            "lamports": 1_000_000u64,
                            "data": [STANDARD.encode(&bytes), "base64"],
                            "executable": false,
                            "rentEpoch": 0
                        }
                    }
                })
                .to_string(),
            )
            .create()
    }

    // getAccountInfo with a null value: the bitmap does not exist on-chain yet.
    fn mock_bitmap_not_found(server: &mut mockito::ServerGuard) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":900},"value":null}}"#)
            .create()
    }

    async fn run_preflight_with(
        storage: Arc<Storage>,
        client: RpcClientWithRetry,
    ) -> Result<(), OperatorError> {
        run_preflight_capturing(storage, client, CancellationToken::new())
            .await
            .0
    }

    /// Same pre-flight, but hands back the status updates it emitted. The
    /// chain-ahead repair reports through the channel, not the storage mock,
    /// so an escalation is only visible here.
    async fn run_preflight_capturing(
        storage: Arc<Storage>,
        client: RpcClientWithRetry,
        token: CancellationToken,
    ) -> (
        Result<(), OperatorError>,
        Vec<sender::TransactionStatusUpdate>,
    ) {
        let client = Arc::new(client);
        let (storage_tx, mut rx) = mpsc::channel::<sender::TransactionStatusUpdate>(8);
        let result = run_withdraw_preflight(
            &storage,
            &client,
            None,
            Pubkey::new_unique(),
            &storage_tx,
            &token,
        )
        .await;
        drop(storage_tx);

        let mut updates = Vec::new();
        while let Ok(update) = rx.try_recv() {
            updates.push(update);
        }
        (result, updates)
    }

    async fn run_preflight(client: RpcClientWithRetry) -> Result<(), OperatorError> {
        run_preflight_with(Arc::new(Storage::Mock(MockStorage::new())), client).await
    }

    /// An empty database against an empty bitmap agrees, so the operator starts.
    #[tokio::test]
    async fn preflight_starts_when_bitmap_agrees_with_db() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_account(&mut server, 0, &[]);
        let result = run_preflight(make_rpc_client(&server.url())).await;
        assert!(result.is_ok(), "agreeing state must start: {result:?}");
    }

    /// A backend that ignores `minContextSlot` and answers from before the anchor is
    /// refused, so the boot check never diffs the database against an old bitmap.
    #[tokio::test]
    async fn bitmap_read_on_a_backend_ignoring_min_context_slot_is_refused() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let bytes = bitmap_account_bytes(0, &[], 255);
        let _stale = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(200)
            .with_body(
                serde_json::json!({"jsonrpc": "2.0", "id": 1, "result": {
                    "context": {"slot": 1},
                    "value": {"owner": Pubkey::new_unique().to_string(), "lamports": 1u64,
                        "data": [STANDARD.encode(&bytes), "base64"],
                        "executable": false, "rentEpoch": 0}}})
                .to_string(),
            )
            .create();

        let result = run_preflight(make_rpc_client(&server.url())).await;

        assert!(
            matches!(
                result,
                Err(OperatorError::Program(
                    crate::error::ProgramError::BitmapUnavailable { .. }
                ))
            ),
            "{result:?}"
        );
    }

    /// A bitmap not yet on-chain with an empty database must start, or a fresh deployment
    /// would never come up.
    #[tokio::test]
    async fn preflight_starts_when_bitmap_not_found() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_not_found(&mut server);
        let result = run_preflight(make_rpc_client(&server.url())).await;
        assert!(
            result.is_ok(),
            "an absent bitmap with no releases must start: {result:?}"
        );
    }

    /// Chain ahead of the database with no row to explain the bit: after an indexer
    /// restore the re-indexed burns are renumbered, so starting could pay one twice.
    #[tokio::test]
    async fn preflight_refuses_when_chain_is_ahead_unexplained() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_account(&mut server, 0, &[7]);
        let result = run_preflight(make_rpc_client(&server.url())).await;
        assert!(
            matches!(
                result,
                Err(OperatorError::Program(
                    crate::error::ProgramError::UnexplainedConsumedNonces { .. }
                ))
            ),
            "an unexplained consumed nonce must refuse boot: {result:?}"
        );
    }

    /// A database holding one Completed withdrawal at `nonce`.
    fn completed_withdrawal(nonce: i64) -> MockStorage {
        let mock = MockStorage::new();
        let now = chrono::Utc::now();
        mock.pending_transactions
            .lock()
            .unwrap()
            .push(DbTransaction {
                id: 1,
                signature: "sig".to_string(),
                trace_id: "trace".to_string(),
                slot: 1,
                initiator: Pubkey::new_unique().to_string(),
                recipient: Pubkey::new_unique().to_string(),
                mint: Pubkey::new_unique().to_string(),
                amount: TokenAmount(1_000),
                memo: None,
                transaction_type: TransactionType::Withdrawal,
                withdrawal_nonce: Some(nonce),
                status: TransactionStatus::Completed,
                created_at: now,
                updated_at: now,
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
            });
        mock
    }

    /// The database claims a release the chain never made, so every later decision
    /// would rest on a false history.
    #[tokio::test]
    async fn preflight_refuses_to_start_when_db_is_ahead() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_account(&mut server, 0, &[]);

        let result = run_preflight_with(
            Arc::new(Storage::Mock(completed_withdrawal(7))),
            make_rpc_client(&server.url()),
        )
        .await;

        assert!(
            matches!(
                result,
                Err(OperatorError::Program(
                    crate::error::ProgramError::BitmapDivergence { .. }
                ))
            ),
            "a real divergence must refuse to start: {result:?}"
        );
    }

    /// A check that could not run gives no verdict, so the operator must not start.
    #[tokio::test]
    async fn preflight_refuses_to_start_when_the_bitmap_read_fails() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getAccountInfo""#.into(),
            ))
            .with_status(500)
            .with_body("node down")
            .create();

        let result = run_preflight(make_rpc_client(&server.url())).await;

        assert!(
            matches!(
                result,
                Err(OperatorError::Program(
                    crate::error::ProgramError::BitmapUnavailable { .. }
                ))
            ),
            "an unreadable bitmap must refuse to start: {result:?}"
        );
    }

    /// No bitmap means no release ever happened, so a Completed row is a false claim.
    #[tokio::test]
    async fn preflight_refuses_when_the_bitmap_is_absent_but_the_db_has_releases() {
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_not_found(&mut server);

        let result = run_preflight_with(
            Arc::new(Storage::Mock(completed_withdrawal(7))),
            make_rpc_client(&server.url()),
        )
        .await;

        match result {
            Err(OperatorError::Program(crate::error::ProgramError::BitmapDivergence {
                db_only,
                ..
            })) => assert_eq!(db_only, vec![7]),
            other => panic!("a release on a missing bitmap must refuse: {other:?}"),
        }
    }

    /// A release in a generation the chain has not reached yet is a false claim too.
    #[tokio::test]
    async fn preflight_refuses_a_release_above_the_bitmap_generation() {
        let ahead = crate::operator::bitmap_constants::NONCES_PER_GENERATION;
        for bitmap_exists in [false, true] {
            let mut server = mockito::Server::new_async().await;
            let _anchor = mock_finalized_anchor(&mut server);
            let _account = if bitmap_exists {
                mock_bitmap_account(&mut server, 0, &[])
            } else {
                mock_bitmap_not_found(&mut server)
            };

            let result = run_preflight_with(
                Arc::new(Storage::Mock(completed_withdrawal(ahead as i64))),
                make_rpc_client(&server.url()),
            )
            .await;

            match result {
                Err(OperatorError::Program(crate::error::ProgramError::BitmapDivergence {
                    db_only,
                    ..
                })) => assert_eq!(db_only, vec![ahead], "bitmap_exists={bitmap_exists}"),
                other => panic!("bitmap_exists={bitmap_exists}: must refuse, got {other:?}"),
            }
        }
    }

    /// A lost sender lock explains a failed read, but must never hide a real divergence.
    #[tokio::test]
    async fn preflight_lock_loss_outranks_only_a_non_verdict() {
        let lost = CancellationToken::new();
        lost.cancel();

        // No anchor mock, so the check cannot run.
        let server = mockito::Server::new_async().await;
        let (result, _) = run_preflight_capturing(
            Arc::new(Storage::Mock(MockStorage::new())),
            make_rpc_client(&server.url()),
            lost.clone(),
        )
        .await;
        assert!(
            matches!(result, Err(OperatorError::SenderLockLostAtBoot { .. })),
            "a failed read after the lock is lost must report the lost lock: {result:?}"
        );

        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_account(&mut server, 0, &[]);
        let (result, _) = run_preflight_capturing(
            Arc::new(Storage::Mock(completed_withdrawal(7))),
            make_rpc_client(&server.url()),
            lost,
        )
        .await;
        assert!(
            matches!(
                result,
                Err(OperatorError::Program(
                    crate::error::ProgramError::BitmapDivergence { .. }
                ))
            ),
            "a divergence must be reported even after the lock is lost: {result:?}"
        );
    }

    /// A withdraw operator whose only unrecorded nonce sits in a `PendingRemint`
    /// row carrying its release signature. Paired with a bitmap that has the
    /// matching bit set, this is the shape that used to wedge the boot gate.
    fn preflight_fixture(nonce: i64, signature: &str) -> MockStorage {
        let now = chrono::Utc::now();
        let row = DbTransaction {
            id: 1,
            signature: "burn-sig".to_string(),
            trace_id: "trace-1".to_string(),
            slot: 100,
            initiator: Pubkey::new_unique().to_string(),
            recipient: Pubkey::new_unique().to_string(),
            mint: Pubkey::new_unique().to_string(),
            amount: TokenAmount(1_000),
            memo: None,
            transaction_type: TransactionType::Withdrawal,
            withdrawal_nonce: Some(nonce),
            status: TransactionStatus::PendingRemint,
            created_at: now,
            updated_at: now,
            processed_at: None,
            counterpart_signature: None,
            remint_signatures: Some(vec![signature.to_string()]),
            remint_last_valid_block_heights: Some(vec![100]),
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
        let mock = MockStorage::new();
        mock.pending_transactions.lock().unwrap().push(row);
        mock
    }

    fn mock_signature_statuses(
        server: &mut mockito::ServerGuard,
        status: usize,
        body: &str,
    ) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getSignatureStatuses""#.into(),
            ))
            .with_status(status)
            .with_body(body)
            .create()
    }

    const FINALIZED_SUCCESS: &str = r#"{"jsonrpc":"2.0","result":{"context":{"slot":200},"value":[{"slot":100,"confirmations":null,"err":null,"status":{"Ok":null},"confirmationStatus":"finalized"}]},"id":1}"#;

    /// The regression test for the whole issue: a landed-but-unrecorded release
    /// held in `pending_remint` is reconciled by the pre-flight, so the bitmap
    /// now agrees and the operator starts instead of crash-looping.
    #[tokio::test]
    async fn preflight_completes_landed_pending_remint_and_starts() {
        let landed_sig = solana_sdk::signature::Signature::new_unique().to_string();
        let mock = preflight_fixture(7, &landed_sig);
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_account(&mut server, 0, &[7]);
        let _status = mock_signature_statuses(&mut server, 200, FINALIZED_SUCCESS);

        let result = run_preflight_with(
            Arc::new(Storage::Mock(mock.clone())),
            make_rpc_client(&server.url()),
        )
        .await;

        assert!(
            result.is_ok(),
            "a reconcilable divergence must start: {result:?}"
        );
        let rows = mock.pending_transactions.lock().unwrap();
        assert_eq!(rows[0].status, TransactionStatus::Completed);
        assert_eq!(
            rows[0].counterpart_signature.as_deref(),
            Some(landed_sig.as_str())
        );
    }

    /// The unprovable case: a consumed nonce the reconcile cannot attribute. Boot
    /// refuses and leaves the row alone, so a later boot can still prove it once the
    /// status read works, instead of parking it in manual_review over an RPC blip.
    #[tokio::test]
    async fn preflight_refuses_when_chain_ahead_survives_reconcile() {
        let landed_sig = solana_sdk::signature::Signature::new_unique().to_string();
        let mock = preflight_fixture(7, &landed_sig);
        let mut server = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut server);
        let _account = mock_bitmap_account(&mut server, 0, &[7]);
        let _status = mock_signature_statuses(&mut server, 500, "internal server error");

        let (result, updates) = run_preflight_capturing(
            Arc::new(Storage::Mock(mock.clone())),
            make_rpc_client(&server.url()),
            CancellationToken::new(),
        )
        .await;

        assert!(
            matches!(
                result,
                Err(OperatorError::Program(
                    crate::error::ProgramError::UnexplainedConsumedNonces { .. }
                ))
            ),
            "an unattributable payout must refuse boot: {result:?}"
        );
        assert!(
            !updates
                .iter()
                .any(|u| u.status == TransactionStatus::ManualReview),
            "the gate itself writes no row status: {updates:?}"
        );
        assert_eq!(
            mock.pending_transactions.lock().unwrap()[0].status,
            TransactionStatus::PendingRemint,
            "an uncertain verdict must not complete the row"
        );
    }

    // ── withdraw fallback startup gate ───────────────────────────────

    /// Register a `getGenesisHash` reply of `hash` (base58) on `server`.
    fn mock_genesis(server: &mut mockito::ServerGuard, hash: &str) -> mockito::Mock {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getGenesisHash""#.into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(r#"{{"jsonrpc":"2.0","result":"{hash}","id":0}}"#))
            .create()
    }

    /// A withdraw operator with no fallback warns and starts: the on-chain bitmap
    /// is the release-side authority, so a second endpoint is defense-in-depth.
    #[tokio::test]
    async fn withdraw_missing_fallback_warns_and_starts() {
        let primary = make_rpc_client("http://localhost:8899");
        let result = validate_withdraw_fallback(
            crate::config::ProgramType::Withdraw,
            &primary,
            None,
            "http://localhost:8899",
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "missing fallback must warn and start: {result:?}"
        );
    }

    /// A fallback whose URL equals rpc_url is not independent; refuse to start.
    #[tokio::test]
    async fn withdraw_fallback_same_url_refuses_start() {
        let primary = make_rpc_client("http://localhost:8899");
        let fallback = make_rpc_client("http://localhost:8899");
        let result = validate_withdraw_fallback(
            crate::config::ProgramType::Withdraw,
            &primary,
            Some(&fallback),
            "http://localhost:8899",
            Some("http://localhost:8899"),
        )
        .await;
        assert!(matches!(result, Err(OperatorError::RpcError(_))));
    }

    /// Two reachable endpoints on different clusters (differing genesis) refuse.
    #[tokio::test]
    async fn withdraw_fallback_different_genesis_refuses_start() {
        let mut primary_server = mockito::Server::new_async().await;
        let mut fallback_server = mockito::Server::new_async().await;
        let _p = mock_genesis(&mut primary_server, &Hash::new_unique().to_string());
        let _f = mock_genesis(&mut fallback_server, &Hash::new_unique().to_string());

        let primary = make_rpc_client(&primary_server.url());
        let fallback = make_rpc_client(&fallback_server.url());
        let result = validate_withdraw_fallback(
            crate::config::ProgramType::Withdraw,
            &primary,
            Some(&fallback),
            &primary_server.url(),
            Some(&fallback_server.url()),
        )
        .await;
        assert!(matches!(result, Err(OperatorError::RpcError(_))));
    }

    /// An unreachable fallback (genesis RPC error) refuses to start.
    #[tokio::test]
    async fn withdraw_fallback_unreachable_refuses_start() {
        let mut primary_server = mockito::Server::new_async().await;
        let mut fallback_server = mockito::Server::new_async().await;
        let _p = mock_genesis(&mut primary_server, &Hash::new_unique().to_string());
        let _f = fallback_server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getGenesisHash""#.into(),
            ))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","error":{"code":-32000,"message":"down"},"id":0}"#)
            .create();

        let primary = make_rpc_client(&primary_server.url());
        let fallback = make_rpc_client(&fallback_server.url());
        let result = validate_withdraw_fallback(
            crate::config::ProgramType::Withdraw,
            &primary,
            Some(&fallback),
            &primary_server.url(),
            Some(&fallback_server.url()),
        )
        .await;
        assert!(matches!(result, Err(OperatorError::RpcError(_))));
    }

    /// Independent, same-cluster, reachable fallback: the gate passes.
    #[tokio::test]
    async fn withdraw_valid_fallback_passes() {
        let mut primary_server = mockito::Server::new_async().await;
        let mut fallback_server = mockito::Server::new_async().await;
        let genesis = Hash::new_unique().to_string();
        let _p = mock_genesis(&mut primary_server, &genesis);
        let _f = mock_genesis(&mut fallback_server, &genesis);

        let primary = make_rpc_client(&primary_server.url());
        let fallback = make_rpc_client(&fallback_server.url());
        let result = validate_withdraw_fallback(
            crate::config::ProgramType::Withdraw,
            &primary,
            Some(&fallback),
            &primary_server.url(),
            Some(&fallback_server.url()),
        )
        .await;
        assert!(
            result.is_ok(),
            "matching genesis + distinct URLs must pass: {result:?}"
        );
    }

    /// The fallback rule is withdraw-only: an escrow operator with no fallback
    /// passes the gate untouched.
    #[tokio::test]
    async fn escrow_no_fallback_passes() {
        let primary = make_rpc_client("http://localhost:8899");
        let result = validate_withdraw_fallback(
            crate::config::ProgramType::Escrow,
            &primary,
            None,
            "http://localhost:8899",
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "escrow must not require a fallback: {result:?}"
        );
    }

    /// Nothing proves an escrow fallback serves the channel, so configuring one refuses.
    #[test]
    fn escrow_fallback_refuses_start() {
        let result = reject_escrow_fallback(
            crate::config::ProgramType::Escrow,
            Some("https://archival.example"),
        );
        assert!(matches!(result, Err(OperatorError::InvalidConfig(_))));
    }

    /// The escrow refusal must not catch the withdraw operator, whose fallback is supported.
    #[test]
    fn withdraw_fallback_not_rejected_by_escrow_gate() {
        let result = reject_escrow_fallback(
            crate::config::ProgramType::Withdraw,
            Some("https://archival.example"),
        );
        assert!(
            result.is_ok(),
            "withdraw fallback must pass the escrow gate: {result:?}"
        );
    }

    /// The all-ones placeholder instance is refused like a missing one, before the schema.
    #[tokio::test]
    async fn operator_startup_refuses_the_placeholder_instance() {
        for program_type in [ProgramType::Escrow, ProgramType::Withdraw] {
            let mock = MockStorage::new();
            let common_config = PrivateChannelIndexerConfig {
                program_type,
                storage_type: StorageType::Postgres,
                rpc_url: "http://127.0.0.1:1".to_string(),
                fallback_rpc_url: None,
                source_rpc_url: Some("http://127.0.0.1:1".to_string()),
                postgres: PostgresConfig {
                    database_url: String::new(),
                    max_connections: 1,
                },
                escrow_instance_id: Some(Pubkey::default()),
            };
            let config = OperatorConfig {
                db_poll_interval: Duration::from_millis(50),
                batch_size: 10,
                retry_max_attempts: 3,
                retry_base_delay: Duration::from_millis(100),
                channel_buffer_size: 100,
                rpc_commitment: solana_commitment_config::CommitmentLevel::Confirmed,
                alert_webhook_url: None,
                reconciliation_interval: Duration::from_secs(300),
                reconciliation_tolerance_bps: 10,
                reconciliation_webhook_url: None,
                feepayer_monitor_interval: Duration::from_secs(60),
                confirmation_poll_interval_ms: 400,
            };
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                run(
                    Arc::new(Storage::Mock(mock.clone())),
                    common_config,
                    config,
                    None,
                ),
            )
            .await
            .expect("a placeholder instance must refuse, not start");
            assert!(
                matches!(&result, Err(OperatorError::InvalidConfig(msg)) if msg.contains("placeholder")),
                "{program_type:?}: {result:?}"
            );
            assert!(!mock
                .call_order
                .lock()
                .unwrap()
                .contains(&"init_schema".to_string()));
        }
    }

    /// Without the escrow instance no ReleaseFunds can be built, so the withdraw operator
    /// must refuse before it takes the lock, migrates the schema or claims a burned row.
    #[tokio::test]
    async fn withdraw_operator_without_instance_refuses_before_claiming() {
        let mock = MockStorage::new();
        let now = chrono::Utc::now();
        mock.pending_transactions
            .lock()
            .unwrap()
            .push(DbTransaction {
                id: 1,
                signature: "burn-sig".to_string(),
                trace_id: "trace-1".to_string(),
                slot: 100,
                initiator: Pubkey::new_unique().to_string(),
                recipient: Pubkey::new_unique().to_string(),
                mint: Pubkey::new_unique().to_string(),
                amount: TokenAmount(1_000),
                memo: None,
                transaction_type: TransactionType::Withdrawal,
                withdrawal_nonce: Some(7),
                status: TransactionStatus::Pending,
                created_at: now,
                updated_at: now,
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
            });
        let common_config = PrivateChannelIndexerConfig {
            program_type: ProgramType::Withdraw,
            storage_type: StorageType::Postgres,
            rpc_url: "http://127.0.0.1:1".to_string(),
            fallback_rpc_url: None,
            source_rpc_url: Some("http://127.0.0.1:1".to_string()),
            postgres: PostgresConfig {
                database_url: String::new(),
                max_connections: 1,
            },
            escrow_instance_id: None,
        };
        let config = OperatorConfig {
            db_poll_interval: Duration::from_millis(50),
            batch_size: 10,
            retry_max_attempts: 3,
            retry_base_delay: Duration::from_millis(100),
            channel_buffer_size: 100,
            rpc_commitment: solana_commitment_config::CommitmentLevel::Confirmed,
            alert_webhook_url: None,
            reconciliation_interval: Duration::from_secs(300),
            reconciliation_tolerance_bps: 10,
            reconciliation_webhook_url: None,
            feepayer_monitor_interval: Duration::from_secs(60),
            confirmation_poll_interval_ms: 400,
        };

        let result = tokio::time::timeout(
            Duration::from_secs(10),
            run(
                Arc::new(Storage::Mock(mock.clone())),
                common_config,
                config,
                None,
            ),
        )
        .await
        .expect("a withdraw operator without an instance must refuse, not start");

        assert!(
            matches!(&result, Err(OperatorError::InvalidConfig(msg))
                if msg.contains("escrow_instance_id") && msg.contains("COMMON_ESCROW_INSTANCE_ID")),
            "missing instance must refuse to start: {result:?}"
        );
        assert!(
            !mock
                .call_order
                .lock()
                .unwrap()
                .contains(&"init_schema".to_string()),
            "config must be checked before the schema is touched"
        );
        assert_eq!(
            mock.pending_transactions.lock().unwrap()[0].status,
            TransactionStatus::Pending,
            "no row may be claimed before the refusal"
        );
    }

    fn startup_fixture(program_type: ProgramType) -> (PrivateChannelIndexerConfig, OperatorConfig) {
        let common = PrivateChannelIndexerConfig {
            program_type,
            storage_type: StorageType::Postgres,
            rpc_url: "http://127.0.0.1:1".to_string(),
            fallback_rpc_url: None,
            source_rpc_url: Some("http://127.0.0.1:1".to_string()),
            postgres: PostgresConfig {
                database_url: String::new(),
                max_connections: 1,
            },
            escrow_instance_id: Some(Pubkey::new_unique()),
        };
        let config = OperatorConfig {
            db_poll_interval: Duration::from_millis(50),
            batch_size: 10,
            retry_max_attempts: 3,
            retry_base_delay: Duration::from_millis(100),
            channel_buffer_size: 100,
            rpc_commitment: solana_commitment_config::CommitmentLevel::Confirmed,
            alert_webhook_url: None,
            reconciliation_interval: Duration::from_secs(300),
            reconciliation_tolerance_bps: 10,
            reconciliation_webhook_url: Some("http://127.0.0.1:1/hook".to_string()),
            feepayer_monitor_interval: Duration::from_secs(60),
            confirmation_poll_interval_ms: 400,
        };
        (common, config)
    }

    /// Runs the operator against a mock and returns the verdict plus every storage call it made.
    async fn run_against_mock(
        common: PrivateChannelIndexerConfig,
        config: OperatorConfig,
    ) -> (Result<(), OperatorError>, Vec<String>) {
        let mock = MockStorage::new();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            run(Arc::new(Storage::Mock(mock.clone())), common, config, None),
        )
        .await
        .expect("a bad config must be refused at once, not start workers");
        let calls = mock.call_order.lock().unwrap().clone();
        (result, calls)
    }

    /// A zero here panics a channel, busy-loops, or quarantines rows. It must be refused
    /// before the lock, the schema or any storage call.
    #[tokio::test]
    async fn run_refuses_each_zero_value_before_touching_storage() {
        type Mutate = fn(&mut OperatorConfig);
        let cases: [(&str, Mutate); 8] = [
            ("poll_interval_secs", |c| {
                c.db_poll_interval = Duration::ZERO
            }),
            ("batch_size", |c| c.batch_size = 0),
            ("retry_max_attempts", |c| c.retry_max_attempts = 0),
            ("retry_base_delay_secs", |c| {
                c.retry_base_delay = Duration::ZERO
            }),
            ("channel_buffer_size", |c| c.channel_buffer_size = 0),
            ("reconciliation_interval_secs", |c| {
                c.reconciliation_interval = Duration::ZERO
            }),
            ("feepayer_monitor_interval_secs", |c| {
                c.feepayer_monitor_interval = Duration::ZERO
            }),
            ("confirmation_poll_interval_ms", |c| {
                c.confirmation_poll_interval_ms = 0
            }),
        ];
        for (name, mutate) in cases {
            for role in [ProgramType::Escrow, ProgramType::Withdraw] {
                let (common, mut config) = startup_fixture(role);
                mutate(&mut config);
                let (result, calls) = run_against_mock(common, config).await;
                assert!(
                    matches!(&result, Err(OperatorError::InvalidConfig(msg)) if msg.contains(name)),
                    "{name} = 0 must be refused for {role:?}: {result:?}"
                );
                assert!(calls.is_empty(), "{name}: storage was touched: {calls:?}");
            }
        }
    }

    #[tokio::test]
    async fn escrow_without_a_webhook_is_refused_before_touching_storage() {
        for webhook in [None, Some(" ".to_string())] {
            let (common, mut config) = startup_fixture(ProgramType::Escrow);
            config.reconciliation_webhook_url = webhook;
            let (result, calls) = run_against_mock(common, config).await;
            assert!(
                matches!(&result, Err(OperatorError::InvalidConfig(msg)) if msg.contains("reconciliation_webhook_url")),
                "escrow without an alert sink must be refused: {result:?}"
            );
            assert!(calls.is_empty(), "storage was touched: {calls:?}");
        }
    }

    /// The withdraw role never reads the webhook, so omitting it must pass the config
    /// gate. The run then proceeds to storage (and stalls on the unreachable RPC).
    #[tokio::test]
    async fn withdraw_without_a_webhook_passes_the_config_gate() {
        // Past the config gate `run` loads the signers, so give it one.
        crate::operator::sender::test_support::ensure_test_signer();
        let (common, mut config) = startup_fixture(ProgramType::Withdraw);
        config.reconciliation_webhook_url = None;
        let mock = MockStorage::new();
        let started = tokio::time::timeout(
            Duration::from_secs(2),
            run(Arc::new(Storage::Mock(mock.clone())), common, config, None),
        )
        .await;
        if let Ok(Err(OperatorError::InvalidConfig(msg))) = &started {
            panic!("withdraw must not be refused for a missing webhook: {msg}");
        }
        assert!(
            !mock.call_order.lock().unwrap().is_empty(),
            "the withdraw operator must reach storage"
        );
    }

    /// The withdraw role broadcasts releases to its rpc_url, so the monitor must watch
    /// their fee payer there, not on the source chain. Admin and operator share a key
    /// in this binary, so this pins the role and the RPC, not which signer pays.
    #[tokio::test]
    async fn withdraw_operator_watches_the_fee_payer_on_its_destination_rpc() {
        crate::operator::sender::test_support::ensure_test_signer();
        let fee_payer = TransactionBuilder::release_signers()[0].pubkey();

        let mut destination = mockito::Server::new_async().await;
        let _anchor = mock_finalized_anchor(&mut destination);
        // Startup refuses an instance that is not live on chain. Created before the bitmap
        // mock, so mockito answers the instance read with this one.
        let (instance, instance_data) = crate::operator::utils::account_util::live_instance();
        let _instance = destination
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getAccountInfo""#.into()),
                mockito::Matcher::Regex(instance.to_string()),
            ]))
            .with_status(200)
            .with_body(format!(
                r#"{{"jsonrpc":"2.0","id":1,"result":{{"context":{{"slot":900}},"value":{{"owner":"{}","lamports":1,"data":["{}","base64"],"executable":false,"rentEpoch":0}}}}}}"#,
                private_channel_escrow_program_client::programs::PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
                STANDARD.encode(&instance_data),
            ))
            .create_async()
            .await;
        let _bitmap = mock_bitmap_not_found(&mut destination);
        let fee_payer_balance = destination
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""method"\s*:\s*"getBalance""#.into()),
                mockito::Matcher::Regex(fee_payer.to_string()),
            ]))
            .with_status(200)
            .with_body(
                r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":1},"value":1000000000}}"#,
            )
            .create_async()
            .await;
        // The database knows no mint, so the boot key check reads nothing.
        let mut source = mockito::Server::new_async().await;
        let source_balance = source
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(
                r#""method"\s*:\s*"getBalance""#.into(),
            ))
            .expect(0)
            .create_async()
            .await;

        let (mut common, config) = startup_fixture(ProgramType::Withdraw);
        common.rpc_url = destination.url();
        common.source_rpc_url = Some(source.url());
        common.escrow_instance_id = Some(instance);
        let operator = tokio::spawn(run(
            Arc::new(Storage::Mock(MockStorage::new())),
            common,
            config,
            None,
        ));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !fee_payer_balance.matched_async().await && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        operator.abort();

        assert!(
            fee_payer_balance.matched_async().await,
            "the withdraw operator must read the fee payer balance on its rpc_url"
        );
        source_balance.assert_async().await;
    }

    /// The alerts treat a missing series as healthy, so the monitor seeds it before its
    /// first read: an RPC that fails every getBalance still pages on the zero. Escrow label
    /// because no other test writes it, so this cannot pass on test order.
    #[tokio::test]
    async fn feepayer_monitor_seeds_its_series_before_the_first_read() {
        crate::operator::sender::test_support::ensure_test_signer();
        let (_, config) = startup_fixture(ProgramType::Escrow);
        let cancelled = CancellationToken::new();
        cancelled.cancel();

        feepayer_monitor::run_feepayer_monitor(
            config,
            Arc::new(make_rpc_client("http://127.0.0.1:1")),
            ProgramType::Escrow,
            cancelled,
        )
        .await
        .expect("a cancelled monitor stops cleanly");

        let seeded = prometheus::gather().iter().any(|family| {
            family.name() == "private_channel_feepayer_balance_lamports"
                && family.get_metric().iter().any(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.name() == "program_type" && label.value() == "escrow")
                })
        });
        assert!(
            seeded,
            "the monitor must seed its series before any balance read"
        );
    }

    #[tokio::test]
    async fn blank_or_missing_source_rpc_is_refused_for_both_roles() {
        for role in [ProgramType::Escrow, ProgramType::Withdraw] {
            for source in [None, Some("".to_string()), Some("  ".to_string())] {
                let (mut common, config) = startup_fixture(role);
                common.source_rpc_url = source;
                let (result, calls) = run_against_mock(common, config).await;
                assert!(
                    matches!(&result, Err(OperatorError::InvalidConfig(msg)) if msg.contains("source_rpc_url")),
                    "{role:?} without a usable source rpc must be refused: {result:?}"
                );
                assert!(calls.is_empty(), "storage was touched: {calls:?}");
            }
        }
    }

    #[tokio::test]
    async fn missing_instance_is_refused_for_both_roles_before_touching_storage() {
        for role in [ProgramType::Escrow, ProgramType::Withdraw] {
            let (mut common, config) = startup_fixture(role);
            common.escrow_instance_id = None;
            let (result, calls) = run_against_mock(common, config).await;
            assert!(
                matches!(&result, Err(OperatorError::InvalidConfig(msg)) if msg.contains("escrow_instance_id")),
                "{role:?} without an instance must be refused: {result:?}"
            );
            assert!(calls.is_empty(), "storage was touched: {calls:?}");
        }
    }

    // ---- Confidential keys at boot: the same check as the escrow indexer ----

    /// A database knowing one Token-2022 mint the admin allowed with confidential transfers,
    /// and a Solana RPC serving its escrow account, configured under `configured` (no
    /// confidential extension when `None`).
    async fn configured_escrow(
        configured: Option<[u8; 32]>,
        instance: &solana_sdk::pubkey::Pubkey,
    ) -> (Storage, Arc<RpcClientWithRetry>, mockito::ServerGuard) {
        use crate::operator::utils::account_util::find_allowed_mint_pda;
        use crate::operator::utils::mint_util::confidential_fixtures::{
            account_with_confidential, AccountSpec,
        };
        use crate::storage::common::models::DbMint;
        use crate::storage::common::storage::mock::MockStorage;
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        use private_channel_confidential::test_support::{self as cts, SimAccount};
        use private_channel_escrow_program_client::{
            AllowedMint, PRIVATE_CHANNEL_ESCROW_PROGRAM_ID,
        };

        let keys = cts::keys();
        let mut spec = AccountSpec::healthy(&keys, &SimAccount::new(&keys), 0, 0);
        spec.owner = *instance;
        let escrow = match configured {
            Some(elgamal) => {
                spec.elgamal_pubkey = elgamal;
                serde_json::json!({
                    "data": [STANDARD.encode(account_with_confidential(&spec)), "base64"],
                    "owner": spl_token_2022::ID.to_string(),
                    "lamports": 1, "executable": false, "rentEpoch": 0, "space": 0
                })
            }
            None => serde_json::Value::Null,
        };
        let allowed = AllowedMint {
            discriminator: 2,
            bump: 255,
            deposits_blocked: false,
            withdrawals_blocked: false,
            decimals: 6,
            token_program: spl_token_2022::ID,
            extensions: 1
                << (spl_token_2022::extension::ExtensionType::ConfidentialTransferMint as u8),
            has_freeze_authority: false,
            min_deposit_amount: 0,
        };
        let allowed = serde_json::json!({
            "data": [STANDARD.encode(borsh::to_vec(&allowed).unwrap()), "base64"],
            "owner": PRIVATE_CHANNEL_ESCROW_PROGRAM_ID.to_string(),
            "lamports": 1, "executable": false, "rentEpoch": 0, "space": 0
        });
        let ata = spl_associated_token_account::get_associated_token_address_with_program_id(
            instance,
            &spec.mint,
            &spl_token_2022::ID,
        );
        let mut server = mockito::Server::new_async().await;
        for (key, value) in [
            (find_allowed_mint_pda(instance, &spec.mint), allowed),
            (ata, escrow),
        ] {
            server
                .mock("POST", "/")
                .match_body(mockito::Matcher::AllOf(vec![
                    mockito::Matcher::Regex(r#""getMultipleAccounts""#.into()),
                    mockito::Matcher::Regex(key.to_string()),
                ]))
                .with_body(
                    serde_json::json!({"jsonrpc": "2.0", "id": 0, "result": {
                        "context": {"slot": 10}, "value": [value]
                    }})
                    .to_string(),
                )
                .create_async()
                .await;
        }
        let mock = MockStorage::new();
        mock.mints.lock().unwrap().insert(
            spec.mint.to_string(),
            DbMint::new(
                spec.mint.to_string(),
                6,
                spl_token_2022::ID.to_string(),
                crate::storage::common::amount::TokenAmount(0),
            ),
        );
        let rpc = Arc::new(RpcClientWithRetry::with_retry_config(
            server.url(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::confirmed(),
        ));
        (Storage::Mock(mock), rpc, server)
    }

    #[tokio::test]
    async fn operators_refuse_to_boot_without_the_key_of_a_configured_escrow_account() {
        use private_channel_confidential::test_support as cts;
        let instance = solana_sdk::pubkey::Pubkey::new_unique();
        let (storage, rpc, _server) =
            configured_escrow(Some(cts::keys().pubkey()), &instance).await;

        for keys in [None, Some(cts::other_keys())] {
            let err = check_confidential_keys(&storage, keys.as_ref(), None, &rpc, &instance)
                .await
                .expect_err("a missing or foreign key refuses to boot");
            assert!(matches!(err, OperatorError::InvalidConfig(_)), "{err}");
            assert!(
                err.to_string()
                    .contains(private_channel_confidential::KEYS_ENV),
                "the error names the variable: {err}"
            );
        }
        check_confidential_keys(&storage, Some(&cts::keys()), None, &rpc, &instance)
            .await
            .expect("the instance key boots");
    }

    #[tokio::test]
    async fn operators_boot_without_a_key_until_an_escrow_account_is_configured() {
        let instance = solana_sdk::pubkey::Pubkey::new_unique();
        let (storage, rpc, _server) = configured_escrow(None, &instance).await;
        check_confidential_keys(&storage, None, None, &rpc, &instance)
            .await
            .expect("nothing configured, nothing required");
    }

    /// On a database that knows no mint, the pinned pubkey still requires its key.
    #[tokio::test]
    async fn operators_on_an_empty_database_require_the_pinned_key() {
        use private_channel_confidential::{test_support as cts, PUBKEY_ENV};
        let instance = solana_sdk::pubkey::Pubkey::new_unique();
        let storage = Storage::Mock(MockStorage::new());
        let rpc = Arc::new(RpcClientWithRetry::with_retry_config(
            "http://127.0.0.1:1".to_string(),
            RetryConfig::default(),
            CommitmentConfig::confirmed(),
        ));
        let pinned = Some(cts::keys().pubkey());
        for keys in [None, Some(cts::other_keys())] {
            let err = check_confidential_keys(&storage, keys.as_ref(), pinned, &rpc, &instance)
                .await
                .expect_err("a missing or foreign key refuses under a pin");
            assert!(err.to_string().contains(PUBKEY_ENV), "{err}");
        }
        check_confidential_keys(&storage, Some(&cts::keys()), pinned, &rpc, &instance)
            .await
            .expect("the pinned key boots");
    }
}
