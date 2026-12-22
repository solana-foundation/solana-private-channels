use crate::error::account::AccountError;

use super::DataSourceRpcError;
use super::StorageError;

/// Top-level errors from the indexer component
///
/// The indexer monitors blockchain events and stores them in the database.
/// This error type aggregates all possible failures during indexing operations.
#[derive(Debug, thiserror::Error)]
pub enum IndexerError {
    // Channel errors
    #[error("Channel send failed during shutdown")]
    ShutdownChannelSend,

    /// The confidential keys are malformed, missing while a mint is configured, or match
    /// none of the configured escrow accounts.
    #[error("confidential keys: {reason}")]
    ConfidentialKeys { reason: String },

    #[error("Checkpoint channel closed; cannot persist slot progress")]
    CheckpointChannelClosed,

    #[error("Transaction processor task panicked")]
    ProcessorPanicked,

    #[error("Startup backfill task panicked")]
    BackfillPanicked,
    /// The channel proved it no longer holds the block this indexer DB was built on.
    #[error(
        "channel fence mismatch: {reason}. The channel no longer has the history this indexer \
         database was built on; see docs/PITR.md"
    )]
    ChannelFence { reason: String },

    /// The fence check could not reach a verdict yet, so the indexer refuses rather than guess.
    #[error("channel fence not checked yet: {reason}")]
    ChannelFenceUnchecked { reason: String },

    #[error("Datasource error: {0}")]
    DataSource(#[from] DataSourceError),

    #[error("Storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("Parser error: {0}")]
    Parser(#[from] ParserError),

    #[error("Backfill error: {0}")]
    Backfill(#[from] BackfillError),

    #[error("Checkpoint error: {0}")]
    Checkpoint(#[from] CheckpointError),

    #[error("Reconciliation failed: {0}")]
    Reconciliation(#[from] ReconciliationError),

    /// A backfill-only run or resync rebuild finished without durably recording its whole range.
    /// `committed` is `None` when no checkpoint was ever written, which is not
    /// the same as a checkpoint that stalled part way and must stay
    /// distinguishable in the logs an operator reads after a failed repair.
    #[error(
        "backfill for {program_type} left the committed checkpoint at {committed:?}, short of \
         target slot {target}; the range was not fully recorded"
    )]
    BackfillIncomplete {
        program_type: String,
        committed: Option<u64>,
        target: u64,
    },

    /// The checkpoint writer had to be cancelled before it confirmed its final flush, so the
    /// run cannot prove it finished even though its slots may all be stored. Kept apart from
    /// `BackfillIncomplete` because the operator action differs: this one points at a slow or
    /// wedged database, not at a slot the pipeline failed to record.
    #[error(
        "backfill for {program_type} could not confirm its checkpoint: the writer was still \
         running after {waited_secs}s and was cancelled, leaving the durable checkpoint at \
         {committed:?} against target {target}. Re-run the repair once the database is healthy"
    )]
    BackfillCheckpointUnconfirmed {
        program_type: String,
        committed: Option<u64>,
        target: u64,
        waited_secs: u64,
    },
}

/// Errors from startup reconciliation against on-chain state
#[derive(Debug, thiserror::Error)]
pub enum ReconciliationError {
    #[error("Storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("RPC error for mint {mint}: {reason}")]
    Rpc { mint: String, reason: String },

    #[error("{count} mint(s) have a custody shortfall past their tolerance (the larger of {threshold} raw units and the bps cushion); see logs for per-mint details")]
    MismatchExceedsThreshold { count: usize, threshold: u64 },

    /// Withdrawals exceed deposits for a mint, so the ledger is missing deposits and what the
    /// escrow owes is unknown. Names every mint this refusal would otherwise hide.
    #[error(
        "the ledger shows more withdrawn than deposited for {overdrawn}, so deposits are missing \
         from it; not checked: {unchecked}; short of custody: {short}; see \
         docs/runbooks/reconciliation_halt_runbook.md"
    )]
    WithdrawalsExceedDeposits {
        overdrawn: String,
        unchecked: String,
        short: String,
    },

    /// Minted channel supply is above the custody backing it. Kept separate from a
    /// custody-versus-ledger mismatch because no amount of indexing changes either side
    /// of this comparison: it reads the chain twice and never touches the database.
    #[error("{count} mint(s) have channel supply above escrow custody by more than their tolerance (the larger of {threshold} raw units and the bps cushion); see logs for per-mint details")]
    SupplyExceedsCustody { count: usize, threshold: u64 },

    /// Channel supply could not be read at all, so the invariant never ran. Startup stops
    /// rather than proceed unchecked: an unreadable gateway hides an existing breach just
    /// as well as a healthy channel does, and the two are indistinguishable from here.
    #[error("channel supply for {count} mint(s) was unreadable across every attempt; the supply invariant did not run, so custody cannot be vouched for")]
    SupplyInvariantUnverified { count: usize },

    /// The two token-program sweeps never answered at the same slot, so the custody
    /// numbers describe no single point and cannot be compared against a ledger bounded at
    /// one. Usually a load-balanced endpoint answering from nodes at different heights,
    /// which is why another sweep is worth trying before giving up.
    #[error("custody sweeps never settled on one slot after {attempts} attempts (last spread {low}..{high}); custody cannot be pinned to a single point")]
    CustodySlotUnsettled { attempts: u32, low: u64, high: u64 },

    /// The custody reading came from a slot the ledger has already passed, so the two
    /// cannot be compared at a common point and any verdict would be guesswork. Usually a
    /// lagging RPC node, which is why a re-read is worth trying before giving up.
    #[error("custody was read at slot {snapshot_slot}, behind the committed checkpoint {committed}; the node is answering from behind the ledger")]
    CustodyBehindLedger { snapshot_slot: u64, committed: u64 },

    /// The Solana node could not answer custody at or past `floor` (its newest recent block,
    /// or the committed checkpoint), or its newest block is too old. A node catching up
    /// clears this, so startup re-reads a few times before giving up.
    #[error("custody could not be read fresh: {reason}; the Solana RPC is behind or not at a recent block")]
    CustodyStale { floor: u64, reason: String },

    /// The escrow indexer never indexed up to the custody slot, so the ledger is missing
    /// deposits or releases custody already reflects and cannot be compared there.
    #[error("the escrow indexer did not reach the custody slot {snapshot_slot}; the ledger cannot be compared there")]
    LedgerCoverageIncomplete { snapshot_slot: u64 },

    /// A configured mint's AES copy did not open its available balance with matching credit
    /// counters, or no key was loaded to check it, so its custody is unknown.
    #[error("confidential custody of mint {mint} is unreadable: {reason}")]
    ConfidentialCustodyUnreadable { mint: String, reason: String },

    /// Configured mints left out of the comparison (stale AES copy, pending too large, poisoned
    /// or foreign key); the run vouches for nothing about them.
    #[error("confidential mint(s) not reconciled: {mints}")]
    ConfidentialCustodyHeld { mints: String },

    #[error("Invalid pubkey '{pubkey}': {reason}")]
    InvalidPubkey { pubkey: String, reason: String },

    #[error(
        "source_rpc_url (channel RPC) required for the escrow indexer: the startup \
         supply invariant reads channel-token supply from it and must always run"
    )]
    MissingChannelRpc,

    #[error("DB net balance for mint {mint} exceeds u64::MAX ({net}); the escrow ATA cannot hold this, so the DB is corrupt")]
    DbBalanceOverflow { mint: String, net: String },

    /// The pre-drop consumed-set could not be built completely (channel unreachable,
    /// pagination failed, or a legacy-scheme memo could not be reconciled). Resync
    /// aborts before any destruction so the live DB is left intact.
    #[error("consumed-set unavailable, resync aborted before drop: {reason}")]
    ConsumedSetUnavailable { reason: String },

    /// An authority-signed channel mint names this source event but does not pay it: a
    /// different kind, mint, recipient or amount. Contradictory evidence, so resync
    /// aborts before any destruction rather than guess which side is right.
    #[error(
        "channel mint {channel_signature} names source event {source_event_id} (source tx \
         {source_signature}) but does not pay it ({reason}); resync aborted before drop, see \
         docs/runbooks/resync_consumed_mint_mismatch.md"
    )]
    ConsumedMintMismatch {
        source_event_id: String,
        source_signature: String,
        channel_signature: String,
        reason: String,
    },

    /// A halt means custody and the ledger disagree; rebuilding under it would bury the
    /// evidence of why. Resolve the halt and clear the flag first, then resync.
    #[error(
        "reconciliation halt is set ({reason}); a rebuild would hide the evidence behind it, \
         so resolve and clear the halt first (see the reconciliation halt runbook)"
    )]
    ReconciliationHalted { reason: String },

    /// The on-chain withdrawal bitmap has already issued nonces. A rebuild restarts the
    /// nonce sequence at 0, so every rebuilt withdrawal would be numbered against a
    /// window the chain has moved past. Resync aborts before any destruction.
    #[error(
        "withdrawal bitmap has advanced (generation {generation}, {set_bits} set bit(s)); a \
         resync would restart the nonce sequence at 0 against it. Aborted before drop, the \
         database is intact. See docs/runbooks/resync_bitmap_advanced.md"
    )]
    WithdrawalBitmapAdvanced { generation: u64, set_bits: usize },

    /// The local database already holds completed withdrawals, so their nonces are set on
    /// the chain's bitmap whatever an RPC reports. This is refused before any RPC is read.
    #[error(
        "the database records {completed} completed withdrawal(s), so the chain's bitmap has \
         issued their nonces; a resync would restart the nonce sequence at 0 under them. \
         Aborted before drop, the database is intact. See \
         docs/runbooks/resync_bitmap_advanced.md"
    )]
    WithdrawalNoncesReleased { completed: usize },

    /// The bitmap could not be read, so the advance check never ran. An unreadable
    /// bitmap is not evidence that the chain is fresh, so resync refuses rather than skips.
    #[error(
        "withdrawal bitmap could not be verified, resync aborted before drop: {reason}. An \
         unreadable bitmap is not evidence that resyncing is safe. See \
         docs/runbooks/resync_bitmap_advanced.md"
    )]
    WithdrawalBitmapUnverified { reason: String },

    /// A row this resync would delete may still have a send in flight, and deleting its
    /// journal would let the rebuilt row be sent again.
    #[error(
        "rows this resync would rebuild are still processing, pending remint, in manual \
         review, or have unsettled broadcast journals; run the operator until they settle, \
         stop it, then retry. See docs/runbooks/live_state_lock_runbook.md"
    )]
    UnsettledWork,

    /// A withdraw resync restarts the nonce sequence, which is unsafe once any release may
    /// have landed.
    #[error(
        "the database records {what}, so a release may already have spent a nonce; a \
         withdraw resync would restart the nonce sequence under it. Aborted before any \
         delete. See docs/runbooks/resync_bitmap_advanced.md"
    )]
    ReleaseEvidenceRecorded { what: &'static str },

    /// The wipe deletes every row of the program but the rebuild only replays from genesis,
    /// so rows below it would be lost, with their pending funds.
    #[error(
        "genesis slot {genesis_slot} is above this program's earliest row at slot \
         {earliest_slot}; the wipe would delete rows the rebuild never replays. Aborted \
         before any delete, the database is intact. Rerun with --genesis-slot \
         {earliest_slot} or lower"
    )]
    GenesisAboveExistingRows {
        genesis_slot: u64,
        earliest_slot: i64,
    },

    /// The wipe deletes every row of the program but the rebuild only replays up to its
    /// top slot, so rows above it would be lost and later caught up as new pending work.
    #[error(
        "the rebuild replays only up to slot {to_slot}, below this program's latest row at \
         slot {latest_slot}; the wipe would delete rows the rebuild never replays. Aborted \
         before any delete, the database is intact. Rerun once the source RPC's tip reaches \
         slot {latest_slot}"
    )]
    TipBelowExistingRows { to_slot: u64, latest_slot: i64 },

    /// A lagging source node ends the rebuild below events the channel may already have
    /// serviced, which catch-up would later insert as new pending work.
    #[error(
        "the source RPC's replay tip at slot {to_slot} cannot be shown to be current: \
         {reason}. Aborted before any delete, the database is intact. Point resync at a \
         caught-up node and rerun"
    )]
    ReplayTipUnverified { to_slot: u64, reason: String },

    /// Withdrawal rows cannot prove no burn exists below a later genesis, so an empty or
    /// restored table would let the rebuild drop an unreleased withdrawal for good.
    #[error(
        "a withdraw resync must replay from genesis slot 0, not {genesis_slot}: withdrawal \
         rows cannot prove no burn exists below a later genesis. Aborted before any delete, \
         the database is intact. Rerun with --genesis-slot 0"
    )]
    WithdrawGenesisNotZero { genesis_slot: u64 },
}

/// Errors from data sources (RPC polling, Yellowstone, backfill operations)
#[derive(Debug, thiserror::Error)]
pub enum DataSourceError {
    #[error("RPC error: {0}")]
    Rpc(#[from] DataSourceRpcError),

    #[error("Backfill error: {0}")]
    Backfill(#[from] BackfillError),

    #[error("Invalid configuration: {reason}")]
    InvalidConfig { reason: String },

    #[error("Commitment level parse error: {value}")]
    InvalidCommitment { value: String },
}

/// Errors specific to backfill operations
#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error("Gap too large: {gap} slots (max: {max_gap})")]
    GapTooLarge { gap: u64, max_gap: u64 },

    #[error("Failed to fetch slot {slot}: {source}")]
    SlotFetchFailed {
        slot: u64,
        #[source]
        source: DataSourceRpcError,
    },

    #[error("Slot {slot} transaction {signature} is missing metadata; block is incomplete")]
    MissingMeta { slot: u64, signature: String },

    #[error("Slot {slot} transaction {signature} meta is missing `{field}`; block is incomplete")]
    MissingMetaField {
        slot: u64,
        signature: String,
        field: &'static str,
    },

    #[error("Slot {slot} transaction {signature} instruction {instruction_index} (inner {inner_index:?}) will not decode, so the slot's contents are unknown: {reason}")]
    InstructionUndecodable {
        slot: u64,
        signature: String,
        instruction_index: u32,
        inner_index: Option<u32>,
        reason: String,
    },

    #[error("Slot {slot} transaction {signature} is malformed, so the slot's contents are unknown: {reason}")]
    Malformed {
        slot: u64,
        signature: String,
        reason: String,
    },

    #[error(
        "Slot {slot} came back with no transactions and could not be confirmed empty: {reason}"
    )]
    EmptyUnconfirmed { slot: u64, reason: String },

    #[error("Slot {slot} is unavailable: a block exists here that this endpoint will not serve, so its contents are unknown")]
    SlotUnavailable { slot: u64 },

    #[error("Could not list the blocks produced in slots {from}..={to}, so the backfill boundary cannot be anchored: {source}")]
    ProducerLookupFailed {
        from: u64,
        to: u64,
        #[source]
        source: DataSourceRpcError,
    },

    // Channel errors
    #[error("Channel send failed: {0}")]
    ChannelSend(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Errors from parsing blockchain data (instructions, accounts, etc.)
#[derive(Debug, thiserror::Error)]
pub enum ParserError {
    #[error("Invalid pubkey: {reason}")]
    InvalidPubkey { reason: String },

    #[error("Failed to parse instruction data: {reason}")]
    InstructionParseFailed { reason: String },

    #[error("Account error: {0}")]
    Account(#[from] AccountError),

    #[error("Missing field: {field}")]
    MissingField { field: String },

    #[error("Invalid base64 encoding: {0}")]
    Base64Error(#[from] base64::DecodeError),

    #[error("Base58 error: {0}")]
    Base58Error(#[from] bs58::decode::Error),

    #[error("Borsh deserialization failed: {0}")]
    BorshError(#[from] std::io::Error),
}

/// Errors related to checkpoint management
///
/// Checkpoints track indexing progress to enable resumption after restarts
#[derive(Debug, thiserror::Error)]
pub enum CheckpointError {
    #[error("Storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("Invalid checkpoint: slot {slot} is before last checkpoint {last}")]
    InvalidCheckpoint { slot: u64, last: u64 },

    /// `last` stays an Option so "stalled at slot N" and "no row was ever written" read
    /// differently in the log: the first points at an unprocessed slot in the range, the
    /// second at a checkpoint writer that never flushed. They need different responses.
    #[error(
        "Checkpoint for {program_type} reached {last:?}, never {target}, after {waited_secs}s"
    )]
    CommitTimeout {
        program_type: String,
        last: Option<u64>,
        target: u64,
        waited_secs: u64,
    },

    /// `setting` names the offending config key so the message points at the knob to
    /// change, since the two keys that can trigger this need different remedies.
    #[error(
        "Configured {setting} {start_slot} is ahead of the durable checkpoint {checkpoint} \
         for {program_type}: the slots after {checkpoint} and below {start_slot} have never \
         been indexed and would be skipped. Lower {setting} to {checkpoint} or below, unset \
         it, or run a destructive resync if the skip is intended."
    )]
    StartSlotAheadOfCheckpoint {
        setting: &'static str,
        program_type: &'static str,
        start_slot: u64,
        checkpoint: u64,
    },
}
