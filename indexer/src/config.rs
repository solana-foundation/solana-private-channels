use std::str::FromStr;

use serde::{Deserialize, Serialize};
use solana_commitment_config::CommitmentLevel;
use solana_sdk::pubkey::Pubkey;
use solana_transaction_status::UiTransactionEncoding;

use crate::indexer::datasource::common::parser::{
    PRIVATE_CHANNEL_ESCROW_PROGRAM_ID, PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID,
};
use crate::storage::common::models::TransactionType;

/// Program type to index
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ProgramType {
    /// PrivateChannel Escrow Program
    Escrow,
    /// PrivateChannel Withdraw Program
    Withdraw,
}

impl private_channel_metrics::MetricLabel for ProgramType {
    fn as_label(&self) -> &'static str {
        match self {
            ProgramType::Escrow => "escrow",
            ProgramType::Withdraw => "withdraw",
        }
    }
}

impl ProgramType {
    pub fn to_pubkey(&self) -> Pubkey {
        match self {
            ProgramType::Escrow => {
                Pubkey::from_str(PRIVATE_CHANNEL_ESCROW_PROGRAM_ID).expect("Invalid program ID")
            }
            ProgramType::Withdraw => {
                Pubkey::from_str(PRIVATE_CHANNEL_WITHDRAW_PROGRAM_ID).expect("Invalid program ID")
            }
        }
    }

    /// The one transaction type this role owns and may act on.
    ///
    /// Both operators share a single transactions table but point their RPC
    /// clients at opposite chains: escrow mints deposits on PrivateChannel,
    /// withdraw releases withdrawals on Solana. Every read that selects rows to
    /// act on must be scoped through this mapping, or a role ends up checking
    /// another role's signatures against a chain they were never sent to.
    pub fn owned_transaction_type(&self) -> TransactionType {
        match self {
            ProgramType::Escrow => TransactionType::Deposit,
            ProgramType::Withdraw => TransactionType::Withdrawal,
        }
    }
}

/// Storage backend type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum StorageType {
    /// PostgreSQL database
    Postgres,
}

/// Postgres configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresConfig {
    /// Database connection URL (for Postgres)
    pub database_url: String,
    /// Maximum number of connections to the database
    pub max_connections: u32,
}

/// Datasource type for fetching blockchain data
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum DatasourceType {
    /// RPC polling (getBlock)
    RpcPolling,
    /// Yellowstone gRPC streaming
    Yellowstone,
}

/// RPC polling specific configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcPollingConfig {
    /// Starting slot
    pub from_slot: Option<u64>,
    /// Polling interval in milliseconds
    pub poll_interval_ms: u64,
    /// Error retry interval in milliseconds
    pub error_retry_interval_ms: u64,
    /// Batch size for processing blocks
    pub batch_size: usize,
    /// RPC encoding format for getBlock calls
    pub encoding: UiTransactionEncoding,
    /// RPC commitment for block ingestion. Fixed at `finalized`: indexing is
    /// the value-finalizing source of truth, so a forkable block must never be indexed.
    pub commitment: CommitmentLevel,
}

/// Yellowstone gRPC specific configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YellowstoneConfig {
    /// Yellowstone gRPC endpoint URL
    pub endpoint: String,
    /// Token to use for authentication
    pub x_token: Option<String>,
    /// Stream commitment. Fixed at "finalized": indexing is the
    /// value-finalizing source of truth, so a sub-finalized stream could index a forked block.
    pub commitment: String,
}

/// Floor the operator's operational RPC commitment. This knob only affects blockhash/preflight
/// lifetime, never a settlement decision, so `confirmed` and `finalized` are both accepted;
/// only `processed` is rejected as too weak for even operational use.
pub fn floor_operator_commitment(level: CommitmentLevel) -> Result<CommitmentLevel, String> {
    match level {
        CommitmentLevel::Processed => Err(
            "operator rpc_commitment=processed is too weak; use confirmed or finalized (this knob \
             sets only the operational blockhash/preflight commitment, not the finalized \
             settlement gate)"
                .to_string(),
        ),
        other => Ok(other),
    }
}

/// Largest `batch_size` for any batch of RPC block reads; the request deadline is sized for this.
pub const MAX_RPC_BATCH_SIZE: usize = 100;

/// Rejects a batch size that is zero (the backfill never advances) or larger than the
/// request deadline was sized for.
pub fn validate_rpc_batch_size(field: &str, batch_size: usize) -> Result<(), String> {
    if batch_size == 0 {
        return Err(format!(
            "{field} must be greater than 0: a zero batch reads no blocks and never advances"
        ));
    }
    if batch_size > MAX_RPC_BATCH_SIZE {
        return Err(format!(
            "{field} = {batch_size} exceeds {MAX_RPC_BATCH_SIZE}: every RPC request has a fixed \
             deadline sized for a batch of at most {MAX_RPC_BATCH_SIZE} blocks, so a larger batch \
             would time out on every retry"
        ));
    }
    Ok(())
}

/// Rejects an ingestion encoding the block decoder cannot read. The decoder only handles
/// `json`, so any other value makes every block fail and the poller retry one slot forever.
pub fn validate_rpc_encoding(field: &str, encoding: UiTransactionEncoding) -> Result<(), String> {
    if encoding != UiTransactionEncoding::Json {
        return Err(format!(
            "{field} = {encoding:?} is not supported: the block decoder only reads json"
        ));
    }
    Ok(())
}

/// Trim an optional owned config string, treating blank/whitespace as unset.
pub fn normalize_optional(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Names a config key by its TOML path and its env var, since either can set it.
fn zero_error(key: &str, env: &str) -> String {
    format!("{key} ({env}) must be greater than 0")
}

impl PostgresConfig {
    /// Rejects a zero pool size, which panics in sqlx pool creation.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_connections == 0 {
            return Err(zero_error(
                "storage.max_connections",
                "STORAGE_MAX_CONNECTIONS",
            ));
        }
        Ok(())
    }
}

/// Startup rules for an operator, shared by the binary (before storage opens) and
/// `operator::run` (for library callers). Pure: touches no storage and no network.
/// Floors on the intervals are a deployment choice and live in the binary only.
pub fn validate_operator_startup(
    common: &PrivateChannelIndexerConfig,
    config: &OperatorConfig,
) -> Result<(), String> {
    // Both roles use the source chain: withdraw remints there, escrow reads custody from it.
    // A blank value passes `is_some` but fails the RPC client at the first use.
    if normalized(&common.source_rpc_url).is_none() {
        return Err(
            "common.source_rpc_url (COMMON_SOURCE_RPC_URL) required for every operator: the \
             withdraw remint and the escrow custody read both target the source chain"
                .to_string(),
        );
    }
    // Both roles are bound to one instance: withdraw derives the bitmap and ReleaseFunds
    // accounts from it, escrow reconciles its custody.
    if common.escrow_instance_id.is_none() {
        return Err(
            "common.escrow_instance_id (COMMON_ESCROW_INSTANCE_ID) required for every operator: \
             withdraw releases and escrow reconciliation are bound to the instance"
                .to_string(),
        );
    }
    reject_placeholder_instance(common.escrow_instance_id)?;
    let zero_checks = [
        (
            config.db_poll_interval.is_zero(),
            "operator.poll_interval_secs",
            "OPERATOR_POLL_INTERVAL_SECS",
        ),
        (
            config.batch_size == 0,
            "operator.batch_size",
            "OPERATOR_BATCH_SIZE",
        ),
        (
            config.retry_max_attempts == 0,
            "operator.retry_max_attempts",
            "OPERATOR_RETRY_MAX_ATTEMPTS",
        ),
        (
            config.retry_base_delay.is_zero(),
            "operator.retry_base_delay_secs",
            "OPERATOR_RETRY_BASE_DELAY_SECS",
        ),
        (
            config.channel_buffer_size == 0,
            "operator.channel_buffer_size",
            "OPERATOR_CHANNEL_BUFFER_SIZE",
        ),
        (
            config.reconciliation_interval.is_zero(),
            "operator.reconciliation_interval_secs",
            "OPERATOR_RECONCILIATION_INTERVAL_SECS",
        ),
        (
            config.feepayer_monitor_interval.is_zero(),
            "operator.feepayer_monitor_interval_secs",
            "OPERATOR_FEEPAYER_MONITOR_INTERVAL_SECS",
        ),
        (
            config.confirmation_poll_interval_ms == 0,
            "operator.confirmation_poll_interval_ms",
            "OPERATOR_CONFIRMATION_POLL_INTERVAL_MS",
        ),
    ];
    for (is_zero, key, env) in zero_checks {
        if is_zero {
            return Err(zero_error(key, env));
        }
    }
    // Without a sink the insolvency halt still fires but its alert is silently dropped.
    // Presence only: a placeholder URL is the operator's choice.
    if common.program_type == ProgramType::Escrow
        && normalized(&config.reconciliation_webhook_url).is_none()
    {
        return Err(
            "operator.reconciliation_webhook_url (OPERATOR_RECONCILIATION_WEBHOOK_URL) required \
             for the escrow operator: a halt must have somewhere to alert"
                .to_string(),
        );
    }
    Ok(())
}

/// Backfill configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillConfig {
    /// Enable automatic backfill on startup
    pub enabled: bool,
    /// Enable backfill only, exits after backfill
    pub exit_after_backfill: bool,
    /// RPC endpoint URL for backfill
    pub rpc_url: String,
    /// Batch size for backfill operations
    pub batch_size: usize,
    /// Max gap in slots before requiring manual intervention
    pub max_gap_slots: u64,
    /// Optional starting slot for backfill (inclusive, first slot to process)
    pub start_slot: Option<u64>,
}

/// Common configuration shared by both indexer and operator modes
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrivateChannelIndexerConfig {
    /// Program to index
    pub program_type: ProgramType,
    /// Storage type
    pub storage_type: StorageType,
    /// RPC endpoint URL (destination chain for operators). For an operator it must be one
    /// node, not a load-balanced pool: finality proofs assume every answer comes from one
    /// state that only moves forward.
    pub rpc_url: String,
    /// Optional archival fallback RPC for `rpc_url`. The operator re-checks a `Dead` verdict
    /// on it; the indexer re-fetches a block the primary served but could not decode. It is
    /// never asked for a block the primary will not serve.
    #[serde(default)]
    pub fallback_rpc_url: Option<String>,
    /// Second-chain RPC, role-dependent. Required (fatal if unset) for the escrow operator
    /// (Solana custody), the escrow indexer (channel gateway supply check), and the withdraw
    /// operator (remint target); unused by the withdraw indexer.
    pub source_rpc_url: Option<String>,
    /// Postgres configuration
    pub postgres: PostgresConfig,
    /// Escrow instance. Required for the escrow indexer and every operator; the withdraw
    /// indexer must omit it.
    pub escrow_instance_id: Option<Pubkey>,
}

/// Parse `common.escrow_instance_id`. Blank is unset; the all-ones system program, the old
/// rendered placeholder, is refused because no worker can do anything useful against it.
pub fn parse_escrow_instance_id(raw: Option<String>) -> Result<Option<Pubkey>, String> {
    let Some(raw) = raw.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let id = Pubkey::from_str(raw).map_err(|e| format!("Invalid escrow instance ID: {}", e))?;
    reject_placeholder_instance(Some(id))?;
    Ok(Some(id))
}

/// The all-ones id is `Pubkey::default()`, the system program.
pub fn reject_placeholder_instance(id: Option<Pubkey>) -> Result<(), String> {
    if id == Some(Pubkey::default()) {
        return Err(
            "escrow instance ID is the all-ones placeholder; create the instance and set \
             COMMON_ESCROW_INSTANCE_ID"
                .to_string(),
        );
    }
    Ok(())
}

/// Trim an optional config string, treating blank/whitespace as unset.
fn normalized(v: &Option<String>) -> Option<&str> {
    v.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

impl PrivateChannelIndexerConfig {
    /// Indexer rules only. The operator needs `escrow_instance_id` for both program types
    /// and enforces that in `operator::run`, so it never calls this.
    pub fn validate(&self) -> Result<(), String> {
        self.postgres.validate()?;
        match (self.program_type, &self.escrow_instance_id) {
            (ProgramType::Escrow, None) => {
                return Err("--escrow-instance-id required when program_type is Escrow \
                            (env: COMMON_ESCROW_INSTANCE_ID)"
                    .to_string())
            }
            (ProgramType::Withdraw, Some(_)) => {
                return Err(
                    "--escrow-instance-id should not be set for Withdraw program".to_string(),
                )
            }
            _ => {}
        }
        reject_placeholder_instance(self.escrow_instance_id)?;
        // Escrow reconciliation always reads the second-chain RPC, so require it (blank counts as unset).
        if self.program_type == ProgramType::Escrow && normalized(&self.source_rpc_url).is_none() {
            return Err("source_rpc_url required when program_type is Escrow".to_string());
        }
        Ok(())
    }
}

/// The withdraw indexer must poll RPC: only that datasource writes the channel fence the
/// indexer and both operators check against a restored channel.
pub fn validate_withdraw_datasource(
    common: &PrivateChannelIndexerConfig,
    indexer: &IndexerConfig,
) -> Result<(), String> {
    if common.program_type == ProgramType::Withdraw
        && indexer.datasource_type != DatasourceType::RpcPolling
    {
        return Err(format!(
            "the withdraw indexer requires the rpc_polling datasource, got {:?}: only it records \
             the channel fence that detects a restored channel",
            indexer.datasource_type
        ));
    }
    Ok(())
}

/// Refuse a fallback that is spelled the same as the node serving blocks: failing over to it
/// re-fetches from the endpoint that just served the slot unusably, so it can never help
/// while still making the deploy look like it has a failover.
///
/// Catches an identical endpoint only, ignoring a trailing slash. It cannot prove two
/// endpoints are independent nodes: an alias, an IP for a hostname, or a load-balancer VIP
/// all read as different here. Treat it as a guard against the obvious copy-paste, not as
/// an independence check.
///
/// Which URLs serve blocks depends on the datasource. Live polling fetches from
/// `common.rpc_url`, plus `backfill.rpc_url` when startup backfill is enabled.
/// Yellowstone streams its blocks and reaches RPC only through `backfill.rpc_url`, which
/// serves both its reconnect gap-fill and its startup backfill.
pub fn validate_fallback_endpoint(
    common: &PrivateChannelIndexerConfig,
    indexer: &IndexerConfig,
) -> Result<(), String> {
    let Some(fallback) = normalized(&common.fallback_rpc_url) else {
        return Ok(());
    };
    let fallback = fallback.trim_end_matches('/');

    let mut sources = Vec::new();
    match indexer.datasource_type {
        DatasourceType::RpcPolling => {
            sources.push(common.rpc_url.trim());
            // Startup backfill is the only other block source here, and it is built
            // only under `backfill.enabled`, so a disabled one fetches nothing.
            if indexer.backfill.enabled {
                sources.push(indexer.backfill.rpc_url.trim());
            }
        }
        // The reconnect gap-fill is armed whatever `backfill.enabled` says, so this URL
        // always serves blocks on this datasource.
        DatasourceType::Yellowstone => sources.push(indexer.backfill.rpc_url.trim()),
    }

    if let Some(primary) = sources
        .iter()
        .find(|source| source.trim_end_matches('/') == fallback)
    {
        return Err(format!(
            "fallback_rpc_url must differ from the block source ({primary}): failing over to the \
             same node re-fetches from the endpoint that just failed"
        ));
    }

    Ok(())
}

/// Configuration for startup reconciliation against on-chain state.
///
/// Only applies when `program_type = escrow`. Skipped for `withdraw` indexers.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconciliationConfig {
    /// Maximum custody shortfall (in raw token units) tolerated before blocking startup.
    /// The shortfall is db_expected minus the on-chain balance: the escrow holding less
    /// than the DB expects is the only solvency-relevant direction. 0 (default) means any
    /// shortfall blocks startup; a shortfall at or below this value logs a warning and continues.
    ///
    /// A surplus (on-chain balance above db_expected) never blocks startup: anyone can send
    /// tokens to an escrow-owned account, and holding more than expected is not a solvency
    /// risk. This also removes the old race-window false positive where a deposit landed in
    /// the ATA before the DB query observed it.
    pub mismatch_threshold_raw: u64,
    /// Relative shortfall, or channel supply above custody, in basis points of on-chain
    /// custody; startup tolerates the larger of this and `mismatch_threshold_raw`. The
    /// runtime liability check applies the same formula, so set this to the operator's
    /// `reconciliation_tolerance_bps` to make the two agree. 0 (default) leaves
    /// `mismatch_threshold_raw` as the only bound.
    #[serde(default)]
    pub reconciliation_tolerance_bps: u16,
}

/// Indexer-specific configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexerConfig {
    /// Datasource type
    pub datasource_type: DatasourceType,
    /// RPC polling config (if datasource is RpcPolling)
    pub rpc_polling: Option<RpcPollingConfig>,
    /// Yellowstone config (if datasource is Yellowstone)
    pub yellowstone: Option<YellowstoneConfig>,
    /// Backfill configuration for crash recovery
    pub backfill: BackfillConfig,
    /// Startup reconciliation configuration
    #[serde(default)]
    pub reconciliation: ReconciliationConfig,
}

impl IndexerConfig {
    /// Validate indexer-specific configuration
    pub fn validate(&self) -> Result<(), String> {
        match self.datasource_type {
            DatasourceType::RpcPolling => {
                #[cfg(not(feature = "datasource-rpc"))]
                return Err(
                    "RPC datasource not compiled (enable with: --features datasource-rpc)"
                        .to_string(),
                );

                #[cfg(feature = "datasource-rpc")]
                if self.rpc_polling.is_none() {
                    return Err("RPC polling config required for RpcPolling datasource".to_string());
                }
            }
            DatasourceType::Yellowstone => {
                #[cfg(not(feature = "datasource-yellowstone"))]
                return Err(
                    "Yellowstone datasource not compiled (enable with: --features datasource-yellowstone)"
                        .to_string(),
                );

                #[cfg(feature = "datasource-yellowstone")]
                if self.yellowstone.is_none() {
                    return Err(
                        "Yellowstone config required for Yellowstone datasource".to_string()
                    );
                }
            }
        }

        // The one-shot repair only runs when backfill is also enabled. Without this the
        // pair reads as a typo that starts a normal live indexer, which for a job the
        // operator expects to exit means it silently never does.
        if self.backfill.exit_after_backfill && !self.backfill.enabled {
            return Err("backfill.backfill_only requires backfill.enabled to be true".to_string());
        }

        // Yellowstone builds a gap poller from the same section, so check it whenever present.
        if let Some(rpc_polling) = &self.rpc_polling {
            validate_rpc_encoding(
                "indexer.rpc_polling.encoding (INDEXER_RPC_POLLING_ENCODING)",
                rpc_polling.encoding,
            )?;
            if rpc_polling.poll_interval_ms == 0 {
                return Err(zero_error(
                    "indexer.rpc_polling.poll_interval_ms",
                    "INDEXER_RPC_POLLING_POLL_INTERVAL_MS",
                ));
            }
            if rpc_polling.error_retry_interval_ms == 0 {
                return Err(zero_error(
                    "indexer.rpc_polling.error_retry_interval_ms",
                    "INDEXER_RPC_POLLING_ERROR_RETRY_INTERVAL_MS",
                ));
            }
        }

        // Each batch size is checked only where it feeds RPC batches. Yellowstone gap repair
        // fills with the backfill batch size even when backfill itself is off.
        if self.datasource_type == DatasourceType::RpcPolling {
            if let Some(rpc_polling) = &self.rpc_polling {
                validate_rpc_batch_size(
                    "indexer.rpc_polling.batch_size (INDEXER_RPC_POLLING_BATCH_SIZE)",
                    rpc_polling.batch_size,
                )?;
            }
        }
        if self.backfill.enabled || self.datasource_type == DatasourceType::Yellowstone {
            validate_rpc_batch_size(
                "indexer.backfill.batch_size (INDEXER_BACKFILL_BATCH_SIZE)",
                self.backfill.batch_size,
            )?;
        }

        Ok(())
    }
}

/// Operator-specific configuration
///
/// # Signer Configuration (via Environment Variables)
///
/// Operators require signers configured via environment variables:
///
/// ## Required for all operators:
/// - `ADMIN_SIGNER`: Signer type (memory|vault|turnkey|privy)
/// - `ADMIN_PRIVATE_KEY`: Private key or key identifier
///
/// ## Operator role (`OPERATOR_SIGNER`):
/// - Unset or blank, with no other `OPERATOR_*` signer var: no operator signer. The escrow
///   operator and resync accept that; the withdraw operator refuses to start.
/// - Set: it must load, or the operator refuses to start. Never falls back to admin.
/// - `OPERATOR_*` key vars without `OPERATOR_SIGNER`: refused as a half-written config.
/// - `OPERATOR_PRIVATE_KEY`: Private key or key identifier for operator
///
/// ## Type-specific variables (required based on signer type):
///
/// ### Vault signers:
/// - `ADMIN_VAULT_ADDR`, `ADMIN_VAULT_TOKEN`, `ADMIN_PUBKEY`
/// - `OPERATOR_VAULT_ADDR`, `OPERATOR_VAULT_TOKEN`, `OPERATOR_PUBKEY`
///
/// ### Turnkey signers:
/// - `ADMIN_TURNKEY_API_PUBLIC_KEY`, `ADMIN_TURNKEY_API_PRIVATE_KEY`,
///   `ADMIN_TURNKEY_ORGANIZATION_ID`, `ADMIN_PUBKEY`
/// - `OPERATOR_TURNKEY_*` (same pattern)
///
/// ### Privy signers:
/// - `ADMIN_PRIVY_APP_ID`, `ADMIN_PRIVY_APP_SECRET`, `ADMIN_PRIVY_WALLET_ID`
/// - `OPERATOR_PRIVY_*` (same pattern)
///
/// Signers are loaded by `operator::init_signers`, which startup awaits before opening
/// the database.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperatorConfig {
    /// How often to poll the database for pending transactions
    pub db_poll_interval: std::time::Duration,
    /// Maximum number of transactions to fetch per batch
    pub batch_size: u16,
    /// Maximum number of retry attempts for failed transactions
    pub retry_max_attempts: u32,
    /// Base delay between retries (exponential backoff will apply)
    pub retry_base_delay: std::time::Duration,
    /// Size of channel buffers
    pub channel_buffer_size: usize,
    /// Operational RPC commitment for the operator's blockhash fetch and preflight only.
    /// It does NOT gate settlement: the terminal Completed/FailedReminted writes and the
    /// recovery reconcile always use a hardcoded `finalized` gate regardless of this value.
    /// `confirmed` is a reasonable default (a finalized blockhash is ~13s stale and shortens
    /// transaction lifetime for no safety gain); `processed` is rejected as too weak.
    pub rpc_commitment: CommitmentLevel,
    /// Webhook URL for alerting on failed transactions. Set via ALERT_WEBHOOK env var.
    pub alert_webhook_url: Option<String>,
    /// How often to run escrow balance reconciliation checks
    #[serde(default = "default_reconciliation_interval")]
    pub reconciliation_interval: std::time::Duration,
    /// Tolerance threshold in basis points (100 bps = 1%)
    #[serde(default = "default_reconciliation_tolerance")]
    pub reconciliation_tolerance_bps: u16,
    /// Webhook URL for reconciliation alerts. Required and non-blank for the escrow
    /// operator, ignored by withdraw. Carries both balance mismatch and orphan deposit alerts.
    pub reconciliation_webhook_url: Option<String>,
    /// How often to check the feepayer SOL balance (withdraw operators only)
    #[serde(default = "default_feepayer_monitor_interval")]
    pub feepayer_monitor_interval: std::time::Duration,
    /// Milliseconds between `getSignatureStatuses` polls when confirming a sent transaction.
    /// Lower values reduce per-tx latency on PrivateChannel (~100 ms); higher values suit Solana
    /// (~250 ms slot time). Defaults to `DEFAULT_CONFIRMATION_POLL_INTERVAL_MS`.
    #[serde(default = "default_confirmation_poll_interval_ms")]
    pub confirmation_poll_interval_ms: u64,
}

/// Default poll interval for `confirmation_poll_interval_ms`, tracking Solana's slot time,
/// which stepped down from 400 ms and is 250 ms today (200 ms target).
/// operator-solana overrides this to 100 ms since PrivateChannel confirms faster.
pub const DEFAULT_CONFIRMATION_POLL_INTERVAL_MS: u64 = 250;

fn default_reconciliation_interval() -> std::time::Duration {
    std::time::Duration::from_secs(5 * 60) // 5 minutes
}

fn default_reconciliation_tolerance() -> u16 {
    10 // 10 basis points = 0.1%
}

fn default_feepayer_monitor_interval() -> std::time::Duration {
    std::time::Duration::from_secs(60)
}

fn default_confirmation_poll_interval_ms() -> u64 {
    DEFAULT_CONFIRMATION_POLL_INTERVAL_MS
}

#[cfg(test)]
mod tests {
    use super::*;

    // ============================================================================
    // Test Helper Functions
    // ============================================================================

    fn create_common_config() -> PrivateChannelIndexerConfig {
        PrivateChannelIndexerConfig {
            program_type: ProgramType::Escrow,
            storage_type: StorageType::Postgres,
            rpc_url: "http://localhost:8899".to_string(),
            fallback_rpc_url: None,
            source_rpc_url: Some("http://localhost:8899".to_string()),
            postgres: PostgresConfig {
                database_url: "postgresql://localhost/test".to_string(),
                max_connections: 10,
            },
            escrow_instance_id: Some(Pubkey::new_unique()),
        }
    }

    fn create_indexer_config() -> IndexerConfig {
        IndexerConfig {
            datasource_type: DatasourceType::RpcPolling,
            rpc_polling: Some(RpcPollingConfig {
                from_slot: Some(0),
                poll_interval_ms: 1000,
                error_retry_interval_ms: 5000,
                batch_size: 10,
                encoding: UiTransactionEncoding::Json,
                commitment: CommitmentLevel::Finalized,
            }),
            yellowstone: None,
            backfill: BackfillConfig {
                enabled: true,
                batch_size: 100,
                max_gap_slots: 1000,
                start_slot: None,
                exit_after_backfill: false,
                rpc_url: "http://localhost:8899".to_string(),
            },
            reconciliation: ReconciliationConfig::default(),
        }
    }

    // ============================================================================
    // Fallback endpoint validation
    // ============================================================================

    /// A fallback pointed at the polling datasource's own block source cannot help, so the
    /// config is refused rather than starting with a failover that is a no-op.
    #[test]
    fn fallback_equal_to_the_polling_block_source_is_refused() {
        let mut common = create_common_config();
        common.fallback_rpc_url = Some(common.rpc_url.clone());
        let indexer = create_indexer_config();

        let err = validate_fallback_endpoint(&common, &indexer).unwrap_err();

        assert!(
            err.contains("must differ from the block source"),
            "unexpected error: {err}"
        );

        // The same endpoint with a trailing slash is the same endpoint.
        common.fallback_rpc_url = Some(format!("{}/", common.rpc_url));
        assert!(
            validate_fallback_endpoint(&common, &indexer).is_err(),
            "a trailing slash must not smuggle the block source past the check"
        );
    }

    /// Yellowstone streams its blocks and reaches RPC only through the gap-fill, so the
    /// URL its fallback must differ from is `backfill.rpc_url`, not `common.rpc_url`.
    /// Comparing against the wrong one would let this config through.
    #[test]
    fn fallback_equal_to_the_gap_fill_block_source_is_refused() {
        let mut common = create_common_config();
        common.rpc_url = "http://primary-is-unused-here:8899".to_string();
        let mut indexer = create_indexer_config();
        indexer.datasource_type = DatasourceType::Yellowstone;
        common.fallback_rpc_url = Some(indexer.backfill.rpc_url.clone());

        let err = validate_fallback_endpoint(&common, &indexer).unwrap_err();

        assert!(
            err.contains(&indexer.backfill.rpc_url),
            "the error must name the gap-fill block source: {err}"
        );

        // The gap-fill is armed regardless of `backfill.enabled`, so unlike the polling
        // path this URL still serves blocks with backfill switched off.
        indexer.backfill.enabled = false;
        assert!(
            validate_fallback_endpoint(&common, &indexer).is_err(),
            "the gap-fill fetches blocks whether or not startup backfill is enabled"
        );
    }

    /// An enabled startup backfill is a second block source under polling, so a fallback
    /// pointed at it re-fetches from the endpoint that just served the slot unusably, which
    /// is the boot loop this check exists to prevent, with a failover in the config making it
    /// look handled. Disabled, that URL fetches nothing (the service is only built under
    /// `backfill.enabled`), so the same config is a working failover and must be accepted.
    #[test]
    fn fallback_equal_to_the_startup_fill_source_is_refused_only_when_backfill_runs() {
        let startup_fill_url = "http://backfill-node:8899";
        let mut common = create_common_config();
        common.fallback_rpc_url = Some(startup_fill_url.to_string());
        let mut indexer = create_indexer_config();
        indexer.backfill.rpc_url = startup_fill_url.to_string();

        let err = validate_fallback_endpoint(&common, &indexer).unwrap_err();

        assert!(
            err.contains(startup_fill_url),
            "the error must name the startup fill's block source: {err}"
        );

        indexer.backfill.enabled = false;
        assert!(
            validate_fallback_endpoint(&common, &indexer).is_ok(),
            "a disabled backfill's rpc_url serves no blocks, so it must not block startup"
        );
    }

    /// An independent endpoint is the whole point, and an unset or blank fallback is a
    /// supported deploy, so neither may be refused.
    #[test]
    fn independent_or_absent_fallback_is_accepted() {
        let indexer = create_indexer_config();

        let mut independent = create_common_config();
        independent.fallback_rpc_url = Some("http://archival:8899".to_string());
        assert!(validate_fallback_endpoint(&independent, &indexer).is_ok());

        let absent = create_common_config();
        assert!(validate_fallback_endpoint(&absent, &indexer).is_ok());

        let mut blank = create_common_config();
        blank.fallback_rpc_url = Some("   ".to_string());
        assert!(validate_fallback_endpoint(&blank, &indexer).is_ok());
    }

    // ============================================================================
    // Common Config Validation Tests
    // ============================================================================

    /// Only the RPC poller writes the channel fence, so a withdraw indexer on any other
    /// datasource would run unprotected against a restored channel.
    #[test]
    fn withdraw_indexer_requires_rpc_polling() {
        let withdraw = PrivateChannelIndexerConfig {
            program_type: ProgramType::Withdraw,
            escrow_instance_id: None,
            ..create_common_config()
        };
        let yellowstone = IndexerConfig {
            datasource_type: DatasourceType::Yellowstone,
            ..create_indexer_config()
        };
        let err = validate_withdraw_datasource(&withdraw, &yellowstone).unwrap_err();
        assert!(err.contains("rpc_polling"), "{err}");

        assert!(validate_withdraw_datasource(&withdraw, &create_indexer_config()).is_ok());
        assert!(validate_withdraw_datasource(&create_common_config(), &yellowstone).is_ok());
    }

    #[test]
    fn test_validate_common_config_escrow_missing_instance_id() {
        let config = PrivateChannelIndexerConfig {
            program_type: ProgramType::Escrow,
            escrow_instance_id: None, // Missing required instance ID
            ..create_common_config()
        };

        let result = config.validate();

        assert!(result.is_err());
        let err_msg = result.unwrap_err();
        assert!(err_msg.contains("--escrow-instance-id required"));
        assert!(
            err_msg.contains("COMMON_ESCROW_INSTANCE_ID"),
            "got: {err_msg}"
        );
    }

    #[test]
    fn parse_escrow_instance_id_rules() {
        let valid = Pubkey::new_unique();
        assert_eq!(parse_escrow_instance_id(None), Ok(None));
        for blank in ["", "   "] {
            assert_eq!(parse_escrow_instance_id(Some(blank.to_string())), Ok(None));
        }
        let err = parse_escrow_instance_id(Some(Pubkey::default().to_string())).unwrap_err();
        assert!(
            err.contains("placeholder") && err.contains("COMMON_ESCROW_INSTANCE_ID"),
            "got: {err}"
        );
        let err = parse_escrow_instance_id(Some("not-a-pubkey".to_string())).unwrap_err();
        assert!(err.contains("Invalid escrow instance ID"), "got: {err}");
        assert_eq!(
            parse_escrow_instance_id(Some(format!(" {valid} "))),
            Ok(Some(valid))
        );
    }

    #[test]
    fn indexer_validate_refuses_the_placeholder_instance() {
        let config = PrivateChannelIndexerConfig {
            escrow_instance_id: Some(Pubkey::default()),
            ..create_common_config()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("placeholder"), "got: {err}");
    }

    #[test]
    fn test_validate_common_config_withdraw_with_instance_id() {
        let config = PrivateChannelIndexerConfig {
            program_type: ProgramType::Withdraw,
            escrow_instance_id: Some(Pubkey::new_unique()),
            ..create_common_config()
        };

        let result = config.validate();

        assert!(result.is_err());
        let err_msg = result.unwrap_err();
        assert!(err_msg.contains("should not be set for Withdraw program"));
    }

    #[test]
    fn test_validate_common_config_valid_escrow() {
        let config = create_common_config();
        let result = config.validate();
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_common_config_escrow_missing_source_rpc_url() {
        let config = PrivateChannelIndexerConfig {
            source_rpc_url: None,
            ..create_common_config()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("source_rpc_url required"));
    }

    #[test]
    fn test_validate_common_config_escrow_blank_source_rpc_url() {
        let config = PrivateChannelIndexerConfig {
            source_rpc_url: Some("   ".to_string()),
            ..create_common_config()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("source_rpc_url required"));
    }

    // ============================================================================
    // Role Ownership Tests
    // ============================================================================

    /// The single source of truth the fetcher and both recovery sweeps share.
    #[test]
    fn owned_transaction_type_maps_each_role() {
        assert_eq!(
            ProgramType::Escrow.owned_transaction_type(),
            TransactionType::Deposit
        );
        assert_eq!(
            ProgramType::Withdraw.owned_transaction_type(),
            TransactionType::Withdrawal
        );
    }

    // ============================================================================
    // Indexer Config Validation Tests
    // ============================================================================

    #[test]
    fn test_validate_indexer_rpc_polling_missing_config() {
        let config = IndexerConfig {
            datasource_type: DatasourceType::RpcPolling,
            rpc_polling: None, // Missing required config
            ..create_indexer_config()
        };

        let result = config.validate();

        #[cfg(feature = "datasource-rpc")]
        {
            assert!(result.is_err());
            let err_msg = result.unwrap_err();
            assert!(err_msg.contains("RPC polling config required"));
        }

        #[cfg(not(feature = "datasource-rpc"))]
        {
            assert!(result.is_err());
            let err_msg = result.unwrap_err();
            assert!(err_msg.contains("RPC datasource not compiled"));
        }
    }

    #[test]
    fn test_validate_indexer_yellowstone_missing_config() {
        let config = IndexerConfig {
            datasource_type: DatasourceType::Yellowstone,
            rpc_polling: None,
            yellowstone: None, // Missing required config
            ..create_indexer_config()
        };

        let result = config.validate();

        #[cfg(feature = "datasource-yellowstone")]
        {
            assert!(result.is_err());
            let err_msg = result.unwrap_err();
            assert!(err_msg.contains("Yellowstone config required"));
        }

        #[cfg(not(feature = "datasource-yellowstone"))]
        {
            assert!(result.is_err());
            let err_msg = result.unwrap_err();
            assert!(err_msg.contains("Yellowstone datasource not compiled"));
        }
    }

    #[test]
    fn test_validate_indexer_valid_config() {
        let config = create_indexer_config();

        #[cfg(feature = "datasource-rpc")]
        {
            let result = config.validate();
            assert!(result.is_ok());
        }
    }

    /// backfill_only on its own would start a live indexer that never exits, which is the
    /// opposite of the one-shot repair the flag names, so the pair is rejected up front.
    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn validate_rejects_backfill_only_without_backfill_enabled() {
        let mut config = create_indexer_config();
        config.backfill.enabled = false;
        config.backfill.exit_after_backfill = true;

        let err = config
            .validate()
            .expect_err("backfill_only without enabled must not validate");
        assert!(
            err.contains("backfill.enabled"),
            "error must name the missing flag, got: {err}"
        );

        config.backfill.enabled = true;
        assert!(config.validate().is_ok(), "the enabled pair must validate");
    }

    /// Every batch fed to the RPC poller is capped, and the error names the deadline as the reason.
    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn validate_rejects_rpc_batches_above_the_ceiling() {
        let mut live = create_indexer_config();
        live.rpc_polling.as_mut().unwrap().batch_size = MAX_RPC_BATCH_SIZE + 1;
        let mut backfill = create_indexer_config();
        backfill.backfill.batch_size = MAX_RPC_BATCH_SIZE + 1;

        for (field, config) in [
            ("indexer.rpc_polling.batch_size", live),
            ("indexer.backfill.batch_size", backfill),
        ] {
            let err = config
                .validate()
                .expect_err("a batch above the ceiling must not validate");
            assert!(err.contains(field), "error must name {field}, got: {err}");
            assert!(
                err.contains("deadline"),
                "error must give the reason, got: {err}"
            );
        }
    }

    /// A batch size no RPC batch can use does not block startup; the one gap repair uses still does.
    #[cfg(all(feature = "datasource-rpc", feature = "datasource-yellowstone"))]
    #[test]
    fn validate_checks_each_batch_size_only_where_it_is_used() {
        let mut polling = create_indexer_config();
        polling.backfill.enabled = false;
        polling.backfill.batch_size = MAX_RPC_BATCH_SIZE + 1;
        assert!(
            polling.validate().is_ok(),
            "backfill is off and the live poller ignores its batch size"
        );

        let mut streaming = create_indexer_config();
        streaming.datasource_type = DatasourceType::Yellowstone;
        streaming.yellowstone = Some(YellowstoneConfig {
            endpoint: "http://localhost:10000".to_string(),
            x_token: None,
            commitment: "finalized".to_string(),
        });
        streaming.rpc_polling.as_mut().unwrap().batch_size = MAX_RPC_BATCH_SIZE + 1;
        assert!(
            streaming.validate().is_ok(),
            "the Yellowstone datasource never runs the live poller"
        );

        streaming.backfill.enabled = false;
        streaming.backfill.batch_size = MAX_RPC_BATCH_SIZE + 1;
        let err = streaming
            .validate()
            .expect_err("gap repair reads the backfill batch size even with backfill off");
        assert!(err.contains("indexer.backfill.batch_size"), "got: {err}");
    }

    /// The defaults and the ceiling itself are accepted.
    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn validate_accepts_rpc_batches_up_to_the_ceiling() {
        let mut config = create_indexer_config();
        assert!(config.validate().is_ok(), "the defaults must validate");

        config.rpc_polling.as_mut().unwrap().batch_size = MAX_RPC_BATCH_SIZE;
        config.backfill.batch_size = MAX_RPC_BATCH_SIZE;
        assert!(
            config.validate().is_ok(),
            "the ceiling itself must validate"
        );
    }

    // ── zero and unsupported values refused at startup ───────────────────

    #[test]
    fn rpc_batch_size_zero_is_refused_with_its_own_message() {
        let err = validate_rpc_batch_size("indexer.backfill.batch_size", 0)
            .expect_err("a zero batch never advances");
        assert!(err.contains("indexer.backfill.batch_size"), "got: {err}");
        assert!(err.contains("greater than 0"), "got: {err}");
        assert!(validate_rpc_batch_size("x", 1).is_ok());
    }

    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn validate_rejects_zero_batch_sizes_where_they_are_used() {
        let mut live = create_indexer_config();
        live.rpc_polling.as_mut().unwrap().batch_size = 0;
        let mut backfill = create_indexer_config();
        backfill.backfill.batch_size = 0;
        for (field, config) in [
            ("indexer.rpc_polling.batch_size", live),
            ("indexer.backfill.batch_size", backfill),
        ] {
            let err = config
                .validate()
                .expect_err("a zero batch size must not validate");
            assert!(err.contains(field), "error must name {field}, got: {err}");
        }
    }

    #[test]
    fn only_json_encoding_is_accepted() {
        for encoding in [
            UiTransactionEncoding::JsonParsed,
            UiTransactionEncoding::Base64,
            UiTransactionEncoding::Base58,
            UiTransactionEncoding::Binary,
        ] {
            let err = validate_rpc_encoding("indexer.rpc_polling.encoding", encoding)
                .expect_err("the decoder only reads json");
            assert!(err.contains("indexer.rpc_polling.encoding"), "got: {err}");
        }
        assert!(
            validate_rpc_encoding("indexer.rpc_polling.encoding", UiTransactionEncoding::Json)
                .is_ok()
        );
    }

    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn validate_rejects_a_non_json_encoding_and_names_the_env_var() {
        let mut config = create_indexer_config();
        config.rpc_polling.as_mut().unwrap().encoding = UiTransactionEncoding::JsonParsed;
        let err = config.validate().expect_err("jsonParsed must not validate");
        assert!(err.contains("INDEXER_RPC_POLLING_ENCODING"), "got: {err}");
    }

    /// Yellowstone builds a gap poller from the same field, so the encoding is checked
    /// whenever the section is present, not only for the polling datasource.
    #[cfg(all(feature = "datasource-rpc", feature = "datasource-yellowstone"))]
    #[test]
    fn validate_rejects_a_non_json_encoding_under_yellowstone() {
        let mut config = create_indexer_config();
        config.datasource_type = DatasourceType::Yellowstone;
        config.yellowstone = Some(YellowstoneConfig {
            endpoint: "http://localhost:10000".to_string(),
            x_token: None,
            commitment: "finalized".to_string(),
        });
        config.rpc_polling.as_mut().unwrap().encoding = UiTransactionEncoding::Base64;
        let err = config
            .validate()
            .expect_err("the gap poller shares the encoding");
        assert!(err.contains("indexer.rpc_polling.encoding"), "got: {err}");
    }

    #[cfg(feature = "datasource-rpc")]
    #[test]
    fn validate_rejects_zero_poller_intervals() {
        let mut poll = create_indexer_config();
        poll.rpc_polling.as_mut().unwrap().poll_interval_ms = 0;
        let mut retry = create_indexer_config();
        retry.rpc_polling.as_mut().unwrap().error_retry_interval_ms = 0;
        for (field, config) in [
            ("indexer.rpc_polling.poll_interval_ms", poll),
            ("indexer.rpc_polling.error_retry_interval_ms", retry),
        ] {
            let err = config.validate().expect_err("a zero interval busy-loops");
            assert!(err.contains(field), "error must name {field}, got: {err}");
        }
    }

    #[test]
    fn postgres_pool_size_zero_is_refused() {
        let mut pg = create_common_config().postgres;
        pg.max_connections = 0;
        let err = pg.validate().expect_err("a zero pool panics in sqlx");
        assert!(err.contains("storage.max_connections"), "got: {err}");
        assert!(err.contains("STORAGE_MAX_CONNECTIONS"), "got: {err}");
        pg.max_connections = 1;
        assert!(pg.validate().is_ok());
    }

    #[test]
    fn indexer_common_validate_refuses_a_zero_pool() {
        let mut common = create_common_config();
        common.postgres.max_connections = 0;
        let err = common.validate().expect_err("a zero pool must be refused");
        assert!(err.contains("STORAGE_MAX_CONNECTIONS"), "got: {err}");
    }

    #[test]
    fn normalize_optional_drops_blanks_and_trims() {
        assert_eq!(normalize_optional(None), None);
        assert_eq!(normalize_optional(Some("  \t".to_string())), None);
        assert_eq!(
            normalize_optional(Some(" http://x \n".to_string())),
            Some("http://x".to_string())
        );
    }

    fn operator_fixture(
        program_type: ProgramType,
    ) -> (PrivateChannelIndexerConfig, OperatorConfig) {
        let mut common = create_common_config();
        common.program_type = program_type;
        let operator = OperatorConfig {
            db_poll_interval: std::time::Duration::from_secs(1),
            batch_size: 10,
            retry_max_attempts: 3,
            retry_base_delay: std::time::Duration::from_secs(1),
            channel_buffer_size: 100,
            rpc_commitment: CommitmentLevel::Confirmed,
            alert_webhook_url: None,
            reconciliation_interval: std::time::Duration::from_secs(300),
            reconciliation_tolerance_bps: 10,
            reconciliation_webhook_url: Some("http://alerts.local/hook".to_string()),
            feepayer_monitor_interval: std::time::Duration::from_secs(60),
            confirmation_poll_interval_ms: 250,
        };
        (common, operator)
    }

    #[test]
    fn operator_startup_accepts_a_valid_config_for_both_roles() {
        for role in [ProgramType::Escrow, ProgramType::Withdraw] {
            let (common, operator) = operator_fixture(role);
            validate_operator_startup(&common, &operator).expect("a valid config must pass");
        }
    }

    /// Each zero would panic, busy-loop or quarantine rows. The error names the TOML key
    /// and the env var because compose can set either.
    #[test]
    fn operator_startup_rejects_each_zero_value() {
        type Mutate = fn(&mut OperatorConfig);
        let cases: [(&str, &str, Mutate); 8] = [
            (
                "operator.poll_interval_secs",
                "OPERATOR_POLL_INTERVAL_SECS",
                |c| c.db_poll_interval = std::time::Duration::ZERO,
            ),
            ("operator.batch_size", "OPERATOR_BATCH_SIZE", |c| {
                c.batch_size = 0
            }),
            (
                "operator.retry_max_attempts",
                "OPERATOR_RETRY_MAX_ATTEMPTS",
                |c| c.retry_max_attempts = 0,
            ),
            (
                "operator.retry_base_delay_secs",
                "OPERATOR_RETRY_BASE_DELAY_SECS",
                |c| c.retry_base_delay = std::time::Duration::ZERO,
            ),
            (
                "operator.channel_buffer_size",
                "OPERATOR_CHANNEL_BUFFER_SIZE",
                |c| c.channel_buffer_size = 0,
            ),
            (
                "operator.reconciliation_interval_secs",
                "OPERATOR_RECONCILIATION_INTERVAL_SECS",
                |c| c.reconciliation_interval = std::time::Duration::ZERO,
            ),
            (
                "operator.feepayer_monitor_interval_secs",
                "OPERATOR_FEEPAYER_MONITOR_INTERVAL_SECS",
                |c| c.feepayer_monitor_interval = std::time::Duration::ZERO,
            ),
            (
                "operator.confirmation_poll_interval_ms",
                "OPERATOR_CONFIRMATION_POLL_INTERVAL_MS",
                |c| c.confirmation_poll_interval_ms = 0,
            ),
        ];
        for (key, env, mutate) in cases {
            for role in [ProgramType::Escrow, ProgramType::Withdraw] {
                let (common, mut operator) = operator_fixture(role);
                mutate(&mut operator);
                let err = validate_operator_startup(&common, &operator)
                    .expect_err("a zero value must be refused");
                assert!(err.contains(key), "must name {key}, got: {err}");
                assert!(err.contains(env), "must name {env}, got: {err}");
            }
        }
    }

    #[test]
    fn operator_startup_requires_a_webhook_for_escrow_only() {
        for webhook in [None, Some("".to_string()), Some("  ".to_string())] {
            let (common, mut operator) = operator_fixture(ProgramType::Escrow);
            operator.reconciliation_webhook_url = webhook;
            let err = validate_operator_startup(&common, &operator)
                .expect_err("an escrow operator without an alert sink must not start");
            assert!(
                err.contains("operator.reconciliation_webhook_url"),
                "got: {err}"
            );
            assert!(
                err.contains("OPERATOR_RECONCILIATION_WEBHOOK_URL"),
                "got: {err}"
            );
        }
        let (common, mut operator) = operator_fixture(ProgramType::Withdraw);
        operator.reconciliation_webhook_url = None;
        validate_operator_startup(&common, &operator)
            .expect("the withdraw role never reads the webhook");
    }

    #[test]
    fn operator_startup_requires_a_nonblank_source_rpc_for_both_roles() {
        for role in [ProgramType::Escrow, ProgramType::Withdraw] {
            for source in [None, Some("".to_string()), Some(" \t".to_string())] {
                let (mut common, operator) = operator_fixture(role);
                common.source_rpc_url = source;
                let err = validate_operator_startup(&common, &operator)
                    .expect_err("a blank source rpc cannot serve custody or remints");
                assert!(err.contains("source_rpc_url"), "got: {err}");
                assert!(err.contains("COMMON_SOURCE_RPC_URL"), "got: {err}");
            }
        }
    }

    #[test]
    fn operator_startup_requires_the_escrow_instance_for_both_roles() {
        for role in [ProgramType::Escrow, ProgramType::Withdraw] {
            let (mut common, operator) = operator_fixture(role);
            common.escrow_instance_id = None;
            let err = validate_operator_startup(&common, &operator)
                .expect_err("every operator is bound to an instance");
            assert!(err.contains("escrow_instance_id"), "got: {err}");

            common.escrow_instance_id = Some(Pubkey::default());
            let err = validate_operator_startup(&common, &operator)
                .expect_err("the all-ones placeholder is not an instance");
            assert!(err.contains("placeholder"), "got: {err}");
        }
    }

    // ── operator operational commitment floor ───────────────────────────

    /// Operator rpc_commitment rejects only `processed`; confirmed/finalized pass.
    /// (Indexing commitment is not configurable, so it has no validation test.)
    #[test]
    fn operator_commitment_rejects_only_processed() {
        assert!(floor_operator_commitment(CommitmentLevel::Processed).is_err());
        assert_eq!(
            floor_operator_commitment(CommitmentLevel::Confirmed).unwrap(),
            CommitmentLevel::Confirmed
        );
        assert_eq!(
            floor_operator_commitment(CommitmentLevel::Finalized).unwrap(),
            CommitmentLevel::Finalized
        );
    }
}
