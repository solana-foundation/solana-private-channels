//! Startup reconciliation of DB state against on-chain escrow ATA balances.
//!
//! On startup, before processing any new data, the escrow indexer verifies that its
//! stored deposit/withdrawal totals match the actual token balances held in the escrow
//! instance's Associated Token Accounts (ATAs).
//!
//! The DB-side formula mirrors exactly what is on-chain:
//!   `db_expected = all_indexed_deposits - released_withdrawals`
//!
//! Deposits increase the ATA balance on-chain the moment they are observed, regardless of
//! the operator's private_channel minting status (`pending`/`processing`/`completed`/`failed`).
//! Only released withdrawals (a `release_funds` the indexer observed at or below the slot)
//! reduce the ATA balance.
//!
//! Flow:
//! 1. Sweep the escrow instance's on-chain ATA of each allowed mint, noting the slot the
//!    reading is valid as of. Every read must answer at or past the chain's newest recent
//!    block and the committed checkpoint, so a lagging node cannot pass off old custody.
//! 2. Query the DB for per-mint aggregate balances (all deposits - released
//!    withdrawals), bounded by that slot so both sides describe the same instant.
//! 3. Compare the union of both mint sets; a mint on only one side compares against 0.
//! 4. If any mint's channel supply exceeds its custody by more than its tolerance, log
//!    error, emit alert, abort startup. Checked first: it reads the chain on both sides,
//!    so it is unaffected by how far behind the DB is and can never be repaired by
//!    indexing more slots. A supply that cannot be read at all aborts too, since an
//!    unreadable channel and a solvent one look the same from here.
//! 5. A mint whose shortfall (db_expected minus on-chain) exceeds the threshold means the escrow may not cover its liabilities: log an error, emit an alert, and abort startup.
//!    An escrow checkpoint below the snapshot slot cannot account for recent releases, so the
//!    comparison is re-read with completed withdrawals counted as released before it is judged.
//!    A mint withdrawn past its deposits has no usable db_expected, because deposits are missing
//!    from the DB. That aborts startup and sets the halt, so a restart cannot hide it.
//! 6. A surplus (on-chain minus db_expected) is benign and attacker-inducible, so it only logs a warning and never blocks; a shortfall within the threshold also just warns.
//! 7. If all mints balance (or both sides are empty), log info and continue.

use crate::{
    config::{ProgramType, ReconciliationConfig},
    error::{IndexerError, ReconciliationError, StorageError},
    indexer::checkpoint::program_key,
    operator::{
        confidential_custody::{
            resolve_confidential_custody, resolve_custody, ConfidentialCustody, ConfidentialHold,
        },
        escrow_sweep::{
            channel_anchor, fetch_escrow_balances_by_mint, fetch_fresh_channel_supply,
            CustodySnapshot, SweepFailure, SUPPLY_REREAD_BUDGET,
        },
        reconciliation::{
            freeze_pipelines, insolvency_tolerance_raw, wait_for_ledger, HaltKind, LedgerWait,
        },
        rpc_util::RpcClientWithRetry,
        RetryConfig,
    },
    storage::common::amount::{net_to_u64, NetBalance},
    storage::common::models::MintDbBalance,
    storage::common::storage::live_lock::{
        under_live_lock, LiveLockMode, LIVE_LOCK_HEARTBEAT_INTERVAL,
    },
    storage::Storage,
};
use bigdecimal::BigDecimal;
use private_channel_confidential::Keys;
use solana_commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

/// What this boot tolerates for one mint: the absolute floor, or the same relative cushion
/// the runtime check applies to custody, whichever is larger.
fn startup_tolerance_raw(config: &ReconciliationConfig, custody: u64) -> u64 {
    config.mismatch_threshold_raw.max(insolvency_tolerance_raw(
        custody,
        config.reconciliation_tolerance_bps,
    ))
}

/// Per-mint result produced during reconciliation.
#[derive(Debug, Clone)]
pub struct MintReconciliation {
    pub mint: String,
    /// Expected balance according to DB: all indexed deposits - released withdrawals.
    /// Unsigned because it mirrors the escrow ATA balance, itself a u64; a mint with a
    /// negative net is never judged, so this value stays lossless across the full u64
    /// range instead of truncating at i64::MAX.
    pub db_expected: u64,
    /// Actual raw token balance in the escrow ATA on-chain.
    pub on_chain_actual: u64,
}

impl MintReconciliation {
    pub fn new(mint: String, db_expected: u64, on_chain_actual: u64) -> Self {
        Self {
            mint,
            db_expected,
            on_chain_actual,
        }
    }

    /// Custody shortfall below DB-expected liabilities. This is the only
    /// solvency-relevant direction: a shortfall past the threshold means the
    /// escrow may not cover withdrawals, so it blocks startup.
    pub fn shortfall(&self) -> u64 {
        self.db_expected.saturating_sub(self.on_chain_actual)
    }

    /// Custody surplus above DB-expected liabilities. Benign and attacker-inducible
    /// because anyone can send tokens to an escrow-owned account, so it only warns
    /// and never blocks startup.
    pub fn surplus(&self) -> u64 {
        self.on_chain_actual.saturating_sub(self.db_expected)
    }
}

/// Run startup reconciliation for the escrow indexer.
///
/// Returns `Ok(())` if all mints are within tolerance.
/// Returns `Err(IndexerError::Reconciliation(_))` if any mint exceeds the
/// mismatch threshold – callers should treat this as a fatal startup error.
///
/// Does nothing when `program_type` is not `Escrow` (only the escrow program
/// has ATAs to check).
///
/// The no-backfill path. A custody read from a node that is behind is retried a few
/// times, then stops the boot for the supervisor to restart.
pub async fn run_startup_reconciliation(
    config: &ReconciliationConfig,
    program_type: ProgramType,
    storage: &Storage,
    rpc_url: &str,
    channel_rpc_url: Option<&str>,
    instance_pda: &Pubkey,
    confidential_keys: Option<&Keys>,
) -> Result<(), IndexerError> {
    if program_type != ProgramType::Escrow {
        info!("Startup reconciliation skipped (program_type is not Escrow)");
        return Ok(());
    }

    let mut attempt = 1;
    loop {
        let result = reconcile_once(
            config,
            program_type,
            storage,
            rpc_url,
            channel_rpc_url,
            instance_pda,
            confidential_keys,
        )
        .await;
        match result {
            Err(e) if attempt < CUSTODY_READ_ATTEMPTS && custody_read_may_clear(&e) => {
                warn!(
                    "Startup reconciliation attempt {}/{}: {}, re-reading custody",
                    attempt, CUSTODY_READ_ATTEMPTS, e
                );
                tokio::time::sleep(std::time::Duration::from_millis(
                    CUSTODY_READ_RETRY_DELAY_MS,
                ))
                .await;
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// Custody reads per no-backfill boot before a lagging node stops it.
const CUSTODY_READ_ATTEMPTS: u32 = 3;

/// Pause between those reads, so a node a few seconds behind can catch up.
#[cfg(not(test))]
const CUSTODY_READ_RETRY_DELAY_MS: u64 = 2_000;
#[cfg(test)]
const CUSTODY_READ_RETRY_DELAY_MS: u64 = 10;

/// Whether a custody reading failed only because the node is behind, which it outgrows.
/// A mismatch is not retried here: with no backfill the ledger cannot change between reads.
pub(crate) fn custody_read_may_clear(error: &IndexerError) -> bool {
    matches!(
        error,
        IndexerError::Reconciliation(
            ReconciliationError::CustodyStale { .. }
                | ReconciliationError::CustodyBehindLedger { .. }
                | ReconciliationError::CustodySlotUnsettled { .. }
        )
    )
}

/// One no-backfill reconciliation: custody read at or past the committed checkpoint, the
/// ledger order checked again after the read, then the comparison.
async fn reconcile_once(
    config: &ReconciliationConfig,
    program_type: ProgramType,
    storage: &Storage,
    rpc_url: &str,
    channel_rpc_url: Option<&str>,
    instance_pda: &Pubkey,
    confidential_keys: Option<&Keys>,
) -> Result<(), IndexerError> {
    let key = program_key(program_type);
    let floor = storage
        .get_committed_checkpoint(&key)
        .await
        .map_err(ReconciliationError::Storage)?
        .unwrap_or(0);
    let snapshot = capture_custody_snapshot(rpc_url, instance_pda, floor).await?;

    // Nothing commits before the checkpoint writer starts, so this re-read is a safety net:
    // a ledger already past the reading holds liabilities the custody side never saw.
    let committed = storage
        .get_committed_checkpoint(&key)
        .await
        .map_err(ReconciliationError::Storage)?
        .unwrap_or(0);
    if committed > snapshot.slot {
        return Err(ReconciliationError::CustodyBehindLedger {
            snapshot_slot: snapshot.slot,
            committed,
        }
        .into());
    }

    reconcile_against_snapshot(
        config,
        program_type,
        storage,
        rpc_url,
        channel_rpc_url,
        instance_pda,
        &snapshot,
        confidential_keys,
    )
    .await
}

/// Read the escrow's on-chain custody, along with the slot the reading is valid as of.
///
/// Callers that can catch their ledger up take this first and compare against it after,
/// so the two sides of the comparison describe the same slot. Reading custody afterwards
/// instead would measure a chain that has moved on from the ledger it is judged against.
///
/// Every read must answer at or past the Solana chain's newest recent block and
/// `ledger_floor`, so a lagging node cannot hand back custody from before a drain.
pub async fn capture_custody_snapshot(
    rpc_url: &str,
    instance_pda: &Pubkey,
    ledger_floor: u64,
) -> Result<CustodySnapshot, IndexerError> {
    let rpc_client = RpcClientWithRetry::with_retry_config(
        rpc_url.to_string(),
        RetryConfig::default(),
        CommitmentConfig::finalized(),
    );

    let snapshot = fetch_escrow_balances_by_mint(&rpc_client, *instance_pda, ledger_floor)
        .await
        .map_err(|e| match e {
            // Kept distinct so the caller's retry can take another sweep: this one says the
            // node never held still, not that custody could not be read.
            SweepFailure::SlotUnsettled {
                attempts,
                low,
                high,
            } => ReconciliationError::CustodySlotUnsettled {
                attempts,
                low,
                high,
            },
            SweepFailure::Stale { floor, reason } => {
                ReconciliationError::CustodyStale { floor, reason }
            }
            SweepFailure::Read(e) => ReconciliationError::Rpc {
                mint: instance_pda.to_string(),
                reason: e.reason,
            },
        })?;

    info!(
        instance_pda = %instance_pda,
        snapshot_slot = snapshot.slot,
        mint_count = snapshot.balances.len(),
        "Captured on-chain escrow custody"
    );
    Ok(snapshot)
}

/// Compare a captured custody snapshot against the ledger as of the snapshot's slot.
/// Configured mints that cannot be judged are held, never compared as public-only custody.
/// A poisoned mint refuses the boot; a lagging one may need the live indexer to clear, so
/// it only warns here, unless its ledger total is negative, and keeps the operator's fence
/// closed at runtime.
/// Both startup paths end here, so an overdrawn ledger sets the halt whichever one ran, even
/// when another check is what stops the boot.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_against_snapshot(
    config: &ReconciliationConfig,
    program_type: ProgramType,
    storage: &Storage,
    rpc_url: &str,
    channel_rpc_url: Option<&str>,
    instance_pda: &Pubkey,
    snapshot: &CustodySnapshot,
    confidential_keys: Option<&Keys>,
) -> Result<(), IndexerError> {
    let halt_if_overdrawn = true;
    let held = reconcile_snapshot(
        config,
        program_type,
        storage,
        rpc_url,
        channel_rpc_url,
        instance_pda,
        snapshot,
        confidential_keys,
        halt_if_overdrawn,
    )
    .await?;
    let refused: Vec<String> = held
        .iter()
        .filter(|(_, hold)| !hold.is_transient())
        .map(|(mint, hold)| format!("{mint} ({})", hold.label()))
        .collect();
    if refused.is_empty() {
        return Ok(());
    }
    Err(ReconciliationError::ConfidentialCustodyHeld {
        mints: refused.join(", "),
    }
    .into())
}

/// The comparison itself; returns the configured mints it held out. With `halt_if_overdrawn`
/// a negative ledger total sets the halt; a manual run is read-only and only reports it.
#[allow(clippy::too_many_arguments)]
async fn reconcile_snapshot(
    config: &ReconciliationConfig,
    program_type: ProgramType,
    storage: &Storage,
    rpc_url: &str,
    channel_rpc_url: Option<&str>,
    instance_pda: &Pubkey,
    snapshot: &CustodySnapshot,
    confidential_keys: Option<&Keys>,
    halt_if_overdrawn: bool,
) -> Result<Vec<(Pubkey, ConfidentialHold)>, IndexerError> {
    if program_type != ProgramType::Escrow {
        info!("Reconciliation skipped (program_type is not Escrow)");
        return Ok(Vec::new());
    }

    info!(
        instance_pda = %instance_pda,
        snapshot_slot = snapshot.slot,
        "Running reconciliation"
    );

    // Snapshot of any deposit rows whose mint never had an `AllowMint` row.
    // The log here gives a complete boot-time snapshot before runtime
    // dedup hides anything they haven't already seen.
    log_orphan_deposit_rows_at_startup(storage).await;

    // Bounded by the snapshot's slot so the ledger side answers for the same instant the
    // custody side does. Without it, rows indexed after the reading would be counted
    // against custody that never reflected them.
    let check = judge_confidential_custody(storage, confidential_keys, snapshot).await?;
    let held = check.held.clone();
    let ledger = storage
        .get_mint_balances_for_reconciliation(snapshot.slot)
        .await
        .map_err(ReconciliationError::Storage)?;

    // Same mint universe as the ledger comparison, so a mint is never dropped from the supply
    // invariant just because it holds nothing on chain. Held mints are left out: their custody
    // is unknown and would read as 0.
    let held_mints: HashSet<String> = held.iter().map(|(mint, _)| mint.to_string()).collect();
    let mints: BTreeSet<String> = ledger
        .iter()
        .map(|row| row.mint_address.clone())
        .filter(|mint| !held_mints.contains(mint))
        .chain(check.balances.keys().map(Pubkey::to_string))
        .collect();

    // A ledger checkpointed below the snapshot is missing releases that already left custody,
    // and reading those as a shortfall would fail an otherwise healthy boot. Re-read it with
    // the operator's own completions standing in for the releases the indexer has yet to
    // record, so a drain nothing accounts for still stops the boot.
    //
    // A row reaches `completed` only once its release is finalized, so the only payout this
    // can subtract early is one finalized between the custody reading and this query. That
    // window is seconds wide and independent of how far the indexer trails.
    let committed = storage
        .get_committed_checkpoint(&program_key(program_type))
        .await
        .map_err(ReconciliationError::Storage)?;
    let ledger = match committed.filter(|&c| c < snapshot.slot) {
        Some(committed) => {
            warn!(
                committed,
                snapshot_slot = snapshot.slot,
                "Ledger is behind the custody snapshot; counting completed withdrawals as released \
                 for this comparison"
            );
            storage
                .get_mint_balances_for_unpinned_reconciliation(snapshot.slot)
                .await
                .map_err(ReconciliationError::Storage)?
        }
        None => ledger,
    };

    let rows = judgeable_rows(ledger, &held, &check.mismatched);
    let set = build_reconciliation_set(&rows, &check.balances);
    // The next start fills in new deposits and could pass without the missing rows, so the
    // finding must outlive this process. The halt is set before any other check can stop the
    // run or spend time retrying the channel. If the flag never lands, startup still refuses.
    let overdrawn = refuse_overdrawn_ledger(config, &set, &check);
    if let (true, Err(refusal)) = (halt_if_overdrawn, &overdrawn) {
        let reason = format!("reconciliation halt: {refusal}");
        freeze_pipelines(storage, &None, &reason, HaltKind::Outage).await;
    }

    // The supply invariant must always run for an escrow indexer, so the channel
    // RPC is a hard config gate: a missing or blank one fails the boot even in empty state.
    let channel_rpc_url = channel_rpc_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(IndexerError::Reconciliation(
            ReconciliationError::MissingChannelRpc,
        ))?;

    if let Some((mint, reason)) = check.mismatched.first() {
        return Err(ReconciliationError::ConfidentialCustodyUnreadable {
            mint: mint.to_string(),
            reason: reason.clone(),
        }
        .into());
    }

    if mints.is_empty() && held.is_empty() {
        // Reached only when both the escrow sweep and the DB are genuinely empty, i.e. a truly-first deploy.
        info!("Both on-chain escrow and DB are empty; reconciliation passed (empty state)");
        return Ok(held);
    }

    info!(
        mint_count = mints.len(),
        "Comparing DB totals against on-chain escrow balances"
    );

    // The supply invariant is reported ahead of the ledger because it reads the chain on both
    // sides and so means the same thing however far behind the ledger is. Reporting the ledger
    // mismatch ahead of it would hide the graver finding whenever both are true, and
    // would send startup back for another catch-up that cannot change this answer.
    if !mints.is_empty() {
        check_channel_supply_invariant(
            channel_rpc_url,
            rpc_url,
            instance_pda,
            config,
            &mints,
            snapshot.slot,
            &check,
        )
        .await?;
    }

    overdrawn?;
    if let Some((mint, net)) = set.over_limit.first() {
        return Err(ReconciliationError::DbBalanceOverflow {
            mint: mint.clone(),
            net: net.to_string(),
        }
        .into());
    }
    classify_and_report(config, &set.judged)?;

    Ok(held)
}

/// Configured mints judged from the snapshot's account reads: custody with each counted mint at
/// public + pending + verified available, the mints held out, and the mints whose custody did
/// not open, with the reason.
struct ConfidentialCheck<'a> {
    storage: &'a Storage,
    keys: Option<&'a Keys>,
    balances: HashMap<Pubkey, u64>,
    held: Vec<(Pubkey, ConfidentialHold)>,
    mismatched: Vec<(Pubkey, String)>,
}

/// Judge every configured mint in `snapshot` by the runtime's rules. A mismatch leaves that
/// mint's custody unknown, so the caller must stop the run once the ledger is judged; held
/// mints are left out with a warning, except a foreign-key mint, which is compared on its
/// public balance.
async fn judge_confidential_custody<'a>(
    storage: &'a Storage,
    keys: Option<&'a Keys>,
    snapshot: &CustodySnapshot,
) -> Result<ConfidentialCheck<'a>, IndexerError> {
    let resolved = resolve_custody(storage, keys, &snapshot.balances, &snapshot.confidential)
        .await
        .map_err(ReconciliationError::Storage)?;
    if let Some((mint, reason)) = resolved.mismatched.first() {
        error!(
            reconciliation_alert = true,
            mint = %mint,
            reason = %reason,
            "RECONCILIATION ALERT: confidential custody does not match its escrow account"
        );
    }
    for (mint, hold) in &resolved.held {
        if hold.reconciled_on_public() {
            warn!(mint = %mint, reason = hold.label(), "Confidential custody held; this mint is compared on its public balance");
        } else {
            warn!(mint = %mint, reason = hold.label(), "Confidential custody held; this mint is left out of the comparison");
        }
    }
    Ok(ConfidentialCheck {
        storage,
        keys,
        balances: resolved.balances,
        held: resolved
            .held
            .into_iter()
            .filter(|(_, hold)| !hold.reconciled_on_public())
            .collect(),
        mismatched: resolved.mismatched,
    })
}

/// Ledger rows without the held and mismatched mints, whose custody cannot be compared. A
/// lagging or mismatched mint with a negative total stays in, since the ledger alone proves it.
/// A poisoned one does not: its undecrypted deposits are stored as 0, so its total proves nothing.
fn judgeable_rows(
    rows: Vec<MintDbBalance>,
    held: &[(Pubkey, ConfidentialHold)],
    mismatched: &[(Pubkey, String)],
) -> Vec<MintDbBalance> {
    // For each mint with unknown custody, whether its ledger total can still be trusted.
    let uncounted: HashMap<String, bool> = held
        .iter()
        .map(|(mint, hold)| (mint.to_string(), hold.is_transient()))
        .chain(mismatched.iter().map(|(mint, _)| (mint.to_string(), true)))
        .collect();
    rows.into_iter()
        .filter(|row| {
            uncounted
                .get(&row.mint_address)
                .is_none_or(|&total_trusted| {
                    total_trusted && row.total_withdrawals > row.total_deposits
                })
        })
        .collect()
}

/// A custody re-read for `mint`, judged again from that read; `None` unless it counts.
async fn reread_custody(
    custody: &CustodySnapshot,
    mint: &Pubkey,
    check: &ConfidentialCheck<'_>,
) -> Result<Option<u64>, IndexerError> {
    let public = custody.balances.get(mint).copied().unwrap_or(0);
    let Some(part) = custody.confidential.get(mint) else {
        return Ok(Some(public));
    };
    let verdict = resolve_confidential_custody(check.storage, check.keys, mint, public, part)
        .await
        .map_err(ReconciliationError::Storage)?;
    Ok(match verdict {
        ConfidentialCustody::Counted(custody) => Some(custody),
        ConfidentialCustody::Held(hold) if hold.reconciled_on_public() => Some(public),
        _ => None,
    })
}

/// Metric label for the live-state lock a manual reconciliation holds.
const RECONCILE_LOCK_ROLE: &str = "reconcile";

/// One read-only reconciliation for an operator: capture custody, wait for the escrow
/// ledger to cover that slot, then compare. A ledger that never gets there is reported,
/// never compared, so status cannot stand in for a release the indexer has not recorded.
/// The live-state lock is held shared throughout, so a resync cannot delete the ledger
/// between the coverage wait and the comparison.
pub async fn run_manual_reconciliation(
    config: &ReconciliationConfig,
    storage: &Arc<Storage>,
    rpc_url: &str,
    channel_rpc_url: Option<&str>,
    instance_pda: &Pubkey,
    confidential_keys: Option<&Keys>,
) -> Result<(), IndexerError> {
    let live_lock_lost = CancellationToken::new();
    let live_lock = storage
        .try_acquire_live_lock(
            LiveLockMode::Shared,
            RECONCILE_LOCK_ROLE,
            live_lock_lost.clone(),
            LIVE_LOCK_HEARTBEAT_INTERVAL,
        )
        .await?;
    let verdict = under_live_lock(&live_lock_lost, async {
        // A resync that deleted rows and died no longer holds the lock; its marker is what
        // stops us.
        storage.ensure_no_unfinished_resync().await?;
        // Custody may not be older than what the ledger already holds.
        let floor = storage
            .get_committed_checkpoint(&program_key(ProgramType::Escrow))
            .await
            .map_err(ReconciliationError::Storage)?
            .unwrap_or(0);
        let snapshot = capture_custody_snapshot(rpc_url, instance_pda, floor).await?;
        match wait_for_ledger(storage, snapshot.slot, &CancellationToken::new()).await {
            LedgerWait::Covered => {}
            LedgerWait::Unknown => {
                return Err(ReconciliationError::LedgerCoverageIncomplete {
                    snapshot_slot: snapshot.slot,
                }
                .into())
            }
            // Nothing cancels this token, so only an unreadable checkpoint lands here.
            LedgerWait::Unreadable | LedgerWait::Cancelled => {
                return Err(ReconciliationError::Storage(StorageError::DatabaseError {
                    message: "the escrow checkpoint could not be read".to_string(),
                })
                .into())
            }
        }
        let halt_if_overdrawn = false;
        let held = reconcile_snapshot(
            config,
            ProgramType::Escrow,
            storage,
            rpc_url,
            channel_rpc_url,
            instance_pda,
            &snapshot,
            confidential_keys,
            halt_if_overdrawn,
        )
        .await?;
        // A manual run is asked for a verdict, so a mint it could not judge is reported.
        if held.is_empty() {
            return Ok(());
        }
        let mints = held
            .iter()
            .map(|(mint, hold)| format!("{mint} ({})", hold.label()))
            .collect::<Vec<_>>()
            .join(", ");
        Err(ReconciliationError::ConfidentialCustodyHeld { mints }.into())
    })
    .await;
    // The heartbeat notices a loss late, so prove the lock held through the comparison.
    live_lock.ensure_held().await?;
    verdict
}

/// Readings a supply breach must appear in, consecutively, before it is believed.
const SUPPLY_BREACH_CONFIRMATIONS: u32 = 3;

/// Ceiling on reading rounds. A round whose supply read fails proves nothing either way,
/// so it buys a replacement round instead of counting: a flaky RPC must not shorten the
/// rule to fewer than SUPPLY_BREACH_CONFIRMATIONS real comparisons.
const SUPPLY_BREACH_MAX_ROUNDS: u32 = SUPPLY_BREACH_CONFIRMATIONS * 2;

/// Pause between those readings, so each one sees a genuinely later state of both chains.
/// Sized for a withdrawal in flight: the burn and the release finalize on separate chains
/// moments apart, and the readings have to span that gap or all of them land inside it.
#[cfg(not(test))]
const SUPPLY_BREACH_RECHECK_DELAY_MS: u64 = 2_000;
#[cfg(test)]
const SUPPLY_BREACH_RECHECK_DELAY_MS: u64 = 10;

/// One mint whose channel supply was not covered by custody in a single reading.
struct SupplyBreach {
    mint: String,
    key: Pubkey,
    supply: u64,
    custody: u64,
    custody_slot: u64,
    gap: u64,
}

/// What a single reading round learned: the mints it found breaching, and the mints it
/// could not read at all. The two are kept apart because a read that failed is not
/// evidence that a mint recovered, and only evidence of recovery may clear a breach.
struct SupplyReading {
    breaches: Vec<SupplyBreach>,
    unread: HashSet<Pubkey>,
}

/// Take one reading of every mint's channel supply and compare it against escrow custody.
///
/// Supplies are read first and custody after, so the custody reading cannot be missing a
/// deposit any supply read already saw. Custody is judged on this round's reading alone.
/// The frozen snapshot is never mixed in: it only ages, so using it as a floor would let a
/// mint that lost its backing after the snapshot keep answering with custody it no longer
/// holds. A release landing between the two reads can still make one round look short, and
/// the repeated readings above are what settle that. `only` restricts the reading to mints
/// an earlier round already suspected.
///
/// Each supply must answer at or past the channel's newest recent block, taken once per
/// round, or it counts as unread: a lagging replica's old supply can look solvent.
/// The custody re-read must answer at or past `custody_floor`.
#[allow(clippy::too_many_arguments)]
async fn measure_supply_breaches(
    channel_rpc: &RpcClientWithRetry,
    escrow_rpc_url: &str,
    instance_pda: &Pubkey,
    config: &ReconciliationConfig,
    mints: &BTreeSet<String>,
    only: Option<&HashSet<Pubkey>>,
    custody_floor: u64,
    confidential: &ConfidentialCheck<'_>,
) -> Result<SupplyReading, IndexerError> {
    let anchor = match channel_anchor(channel_rpc).await {
        Ok(anchor) => Some(anchor),
        Err(e) => {
            warn!(
                reason = %e.reason,
                "Startup supply invariant: channel freshness unknown, counting every mint unread"
            );
            None
        }
    };
    let mut rereads = SUPPLY_REREAD_BUDGET;

    let mut supplies: Vec<(Pubkey, u64)> = Vec::new();
    let mut unread: HashSet<Pubkey> = HashSet::new();
    for mint_address in mints {
        let mint =
            mint_address
                .parse::<Pubkey>()
                .map_err(|e| ReconciliationError::InvalidPubkey {
                    pubkey: mint_address.clone(),
                    reason: e.to_string(),
                })?;
        if only.is_some_and(|s| !s.contains(&mint)) {
            continue;
        }
        let Some(anchor) = anchor else {
            unread.insert(mint);
            continue;
        };
        match fetch_fresh_channel_supply(channel_rpc, &mint, anchor, &mut rereads).await {
            Ok((supply, slot)) if slot >= anchor => supplies.push((mint, supply)),
            Ok((_, slot)) => {
                unread.insert(mint);
                warn!(
                    mint = %mint,
                    slot,
                    anchor,
                    "Startup supply invariant: channel supply still behind the channel's newest block"
                );
            }
            Err(e) => {
                unread.insert(mint);
                warn!(
                    mint = %mint,
                    reason = %e.reason,
                    "Supply invariant: channel supply read failed"
                );
            }
        }
    }

    if supplies.is_empty() {
        return Ok(SupplyReading {
            breaches: Vec::new(),
            unread,
        });
    }

    let custody = capture_custody_snapshot(escrow_rpc_url, instance_pda, custody_floor).await?;

    let mut breaches = Vec::new();
    for (mint, supply) in supplies {
        let Some(on_chain_custody) = reread_custody(&custody, &mint, confidential).await? else {
            warn!(mint = %mint, "Supply invariant: confidential custody not provable at the re-read");
            unread.insert(mint);
            continue;
        };
        let gap = supply.saturating_sub(on_chain_custody);
        if gap > startup_tolerance_raw(config, on_chain_custody) {
            breaches.push(SupplyBreach {
                mint: mint.to_string(),
                key: mint,
                supply,
                custody: on_chain_custody,
                custody_slot: custody.slot,
                gap,
            });
        }
    }
    Ok(SupplyReading { breaches, unread })
}

/// Fail startup if any mint's channel supply exceeds the custody backing it.
///
/// Supply and custody live on different chains and both keep moving, so no single pass can
/// read them at one instant: a deposit minted between the readings, or a burn whose release
/// has not landed yet, each make a healthy mint look short-changed for a moment. A breach
/// is therefore believed only if it survives several consecutive readings, which is the
/// same persistence rule the runtime invariant uses. A real insolvency does not heal
/// between reads, so this costs nothing on a healthy boot and nothing in detection.
///
/// A supply read that errors, or stays behind the channel's newest block, buys another round
/// rather than being written off. The rounds
/// give a gateway that is still coming up time to answer, but a mint that stays unreadable
/// to the end stops the boot: an unreadable channel hides an existing breach exactly as
/// well as a healthy one does, and nothing here can tell the two apart.
async fn check_channel_supply_invariant(
    channel_rpc_url: &str,
    escrow_rpc_url: &str,
    instance_pda: &Pubkey,
    config: &ReconciliationConfig,
    mints: &BTreeSet<String>,
    custody_floor: u64,
    confidential: &ConfidentialCheck<'_>,
) -> Result<(), IndexerError> {
    let channel_rpc = RpcClientWithRetry::with_retry_config(
        channel_rpc_url.to_string(),
        RetryConfig::default(),
        CommitmentConfig::finalized(),
    );

    // Each round re-reads only what the previous one suspected, so a mint has to breach in
    // every reading to survive to the end.
    let mut suspects: Option<HashSet<Pubkey>> = None;
    // Per mint: its latest breach numbers, and how many readings have shown that breach.
    // Counted per mint because the rule is about one mint's own history; a shared counter
    // would let a mint seen breaching once ride out on rounds other mints supplied.
    let mut standing: BTreeMap<Pubkey, (SupplyBreach, u32)> = BTreeMap::new();

    for round in 1..=SUPPLY_BREACH_MAX_ROUNDS {
        let reading = measure_supply_breaches(
            &channel_rpc,
            escrow_rpc_url,
            instance_pda,
            config,
            mints,
            suspects.as_ref(),
            custody_floor,
            confidential,
        )
        .await?;

        // A mint the node would not answer for proves nothing either way, so it stays a
        // suspect and buys another round. Later rounds only ask about suspects, so whatever
        // came back unread is already the set still owed an answer.
        let unresolved = &reading.unread;

        if reading.breaches.is_empty() && unresolved.is_empty() {
            return Ok(());
        }

        // Carry forward only what this round still holds against: a mint read cleanly here
        // is out, whatever an earlier round said about it.
        let mut still: HashSet<Pubkey> = reading.breaches.iter().map(|b| b.key).collect();
        still.extend(unresolved.iter().copied());
        let unresolved_count = unresolved.len();
        standing.retain(|mint, _| still.contains(mint));

        // A breach reading advances that mint's count; a round that could not read it
        // neither advances nor resets it, having shown nothing either way.
        for b in reading.breaches {
            match standing.get_mut(&b.key) {
                Some((detail, readings)) => {
                    *detail = b;
                    *readings += 1;
                }
                None => {
                    standing.insert(b.key, (b, 1));
                }
            }
        }
        suspects = Some(still);

        if standing
            .values()
            .any(|(_, readings)| *readings >= SUPPLY_BREACH_CONFIRMATIONS)
        {
            break;
        }

        if round < SUPPLY_BREACH_MAX_ROUNDS {
            warn!(
                mint_count = standing.len(),
                round,
                required = SUPPLY_BREACH_CONFIRMATIONS,
                unresolved = unresolved_count,
                "Supply invariant: possible breach, re-reading before acting on it"
            );
            tokio::time::sleep(std::time::Duration::from_millis(
                SUPPLY_BREACH_RECHECK_DELAY_MS,
            ))
            .await;
        }
    }

    // `readings` is per mint, so a mint that ran out of rounds while unreadable is visibly
    // weaker evidence than one that breached in every reading, though both stop the boot.
    for (b, readings) in standing.values() {
        error!(
            reconciliation_alert = true,
            mint = %b.mint,
            supply = b.supply,
            on_chain_custody = b.custody,
            custody_slot = b.custody_slot,
            gap = b.gap,
            threshold = config.mismatch_threshold_raw,
            tolerance = startup_tolerance_raw(config, b.custody),
            readings,
            required = SUPPLY_BREACH_CONFIRMATIONS,
            "RECONCILIATION ALERT: channel token supply exceeds escrow custody"
        );
    }

    if !standing.is_empty() {
        return Err(IndexerError::Reconciliation(
            ReconciliationError::SupplyExceedsCustody {
                count: standing.len(),
                threshold: config.mismatch_threshold_raw,
            },
        ));
    }

    // Left over: mints that never breached but were never readable either. The invariant
    // did not run for them, and an unreadable gateway looks exactly like a healthy one from
    // here, so the boot stops instead of vouching for custody it never measured.
    let unverified = suspects.map(|s| s.len()).unwrap_or(0);
    error!(
        reconciliation_alert = true,
        mint_count = unverified,
        rounds = SUPPLY_BREACH_MAX_ROUNDS,
        "RECONCILIATION ALERT: channel supply unreadable, the supply invariant did not run"
    );
    Err(IndexerError::Reconciliation(
        ReconciliationError::SupplyInvariantUnverified { count: unverified },
    ))
}

/// The union of (DB mints) and (on-chain escrow mints), split by whether the ledger total
/// can be compared with custody.
struct ReconciliationSet {
    judged: Vec<MintReconciliation>,
    /// Mints withdrawn past their deposits, with the negative net.
    overdrawn: Vec<(String, BigDecimal)>,
    /// Mints with a net above u64::MAX. An escrow balance is a u64, so the DB is corrupt and no
    /// custody can cover it.
    over_limit: Vec<(String, BigDecimal)>,
}

/// Build the per-mint reconciliation set. A mint present on only one side compares against 0
/// on the other.
fn build_reconciliation_set(
    db_balances: &[MintDbBalance],
    on_chain_balances: &HashMap<Pubkey, u64>,
) -> ReconciliationSet {
    // Keyed by mint string so the DB side (String addresses) and on-chain side
    // (Pubkey) merge into one universe; BTreeMap keeps the order deterministic.
    let mut by_mint: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut overdrawn = BTreeMap::new();
    let mut over_limit = BTreeMap::new();

    for balance in db_balances {
        let mint = balance.mint_address.clone();
        let net = &balance.total_deposits - &balance.total_withdrawals;
        match net_to_u64(&net) {
            NetBalance::Exact(expected) => by_mint.entry(mint).or_default().0 = expected,
            NetBalance::Negative(net) => {
                overdrawn.insert(mint, net);
            }
            NetBalance::Overflow(_) => {
                over_limit.insert(mint, net);
            }
        }
    }

    for (mint, on_chain) in on_chain_balances {
        let mint = mint.to_string();
        if !overdrawn.contains_key(&mint) && !over_limit.contains_key(&mint) {
            by_mint.entry(mint).or_default().1 = *on_chain;
        }
    }

    ReconciliationSet {
        judged: by_mint
            .into_iter()
            .map(|(mint, (db_expected, on_chain_actual))| {
                MintReconciliation::new(mint, db_expected, on_chain_actual)
            })
            .collect(),
        overdrawn: overdrawn.into_iter().collect(),
        over_limit: over_limit.into_iter().collect(),
    }
}

/// Refuse a ledger with a mint withdrawn past its deposits. This ends the run before the
/// shortfall and held-mint reports, so it names those mints too.
fn refuse_overdrawn_ledger(
    config: &ReconciliationConfig,
    set: &ReconciliationSet,
    check: &ConfidentialCheck<'_>,
) -> Result<(), ReconciliationError> {
    if set.overdrawn.is_empty() {
        return Ok(());
    }
    let list = |mints: Vec<String>| {
        if mints.is_empty() {
            "none".to_string()
        } else {
            mints.join(", ")
        }
    };
    let refusal = ReconciliationError::WithdrawalsExceedDeposits {
        overdrawn: list(
            set.overdrawn
                .iter()
                .map(|(mint, net)| format!("{mint} (net {net})"))
                .collect(),
        ),
        unchecked: list(
            check
                .held
                .iter()
                .map(|(mint, hold)| format!("{mint} ({})", hold.label()))
                .chain(
                    check
                        .mismatched
                        .iter()
                        .map(|(mint, _)| format!("{mint} (custody mismatch)")),
                )
                .collect(),
        ),
        short: list(
            set.judged
                .iter()
                .filter(|r| r.shortfall() > startup_tolerance_raw(config, r.on_chain_actual))
                .map(|r| format!("{} (short by {})", r.mint, r.shortfall()))
                .chain(
                    set.over_limit
                        .iter()
                        .map(|(mint, net)| format!("{mint} (net {net}, above the u64 limit)")),
                )
                .collect(),
        ),
    };
    error!(
        reconciliation_alert = true,
        "RECONCILIATION ALERT: {refusal}"
    );
    Err(refusal)
}

/// Log deposit rows whose mint was not allowed at the deposit's slot.
/// Diagnostic only, surfaced at boot, never fails startup, and a query
/// failure is logged at `warn` and swallowed rather than propagated.
async fn log_orphan_deposit_rows_at_startup(storage: &Storage) {
    match storage.get_orphan_deposit_ids().await {
        Ok(orphans) if !orphans.is_empty() => {
            error!(
                row_count = orphans.len(),
                orphan_ids = ?orphans,
                "Reconciliation: orphan deposit row(s) present (deposit rows with \
                 no allowed mint status at the deposit's slot); surfaced for visibility, does not fail reconciliation"
            );
        }
        Ok(_) => {
            info!("Reconciliation: no orphan deposit rows");
        }
        Err(e) => {
            warn!("Reconciliation: failed to query orphan deposit ids: {}", e);
        }
    }
}

/// Log results and decide whether to allow or block startup.
fn classify_and_report(
    config: &ReconciliationConfig,
    results: &[MintReconciliation],
) -> Result<(), IndexerError> {
    // Only a shortfall past the tolerance is fatal: custody below liabilities.
    let exceeding: Vec<&MintReconciliation> = results
        .iter()
        .filter(|r| r.shortfall() > startup_tolerance_raw(config, r.on_chain_actual))
        .collect();

    let within_tolerance: Vec<&MintReconciliation> = results
        .iter()
        .filter(|r| {
            r.shortfall() > 0 && r.shortfall() <= startup_tolerance_raw(config, r.on_chain_actual)
        })
        .collect();

    if !exceeding.is_empty() {
        for r in &exceeding {
            error!(
                reconciliation_alert = true,
                mint = %r.mint,
                db_expected = r.db_expected,
                on_chain_actual = r.on_chain_actual,
                shortfall = r.shortfall(),
                threshold = config.mismatch_threshold_raw,
                tolerance = startup_tolerance_raw(config, r.on_chain_actual),
                "RECONCILIATION ALERT: escrow custody shortfall below DB-expected liabilities exceeds threshold"
            );
        }

        return Err(IndexerError::Reconciliation(
            ReconciliationError::MismatchExceedsThreshold {
                count: exceeding.len(),
                threshold: config.mismatch_threshold_raw,
            },
        ));
    }

    // A surplus is benign and attacker-inducible, so it only warns and never blocks.
    for r in results.iter().filter(|r| r.surplus() > 0) {
        warn!(
            mint = %r.mint,
            db_expected = r.db_expected,
            on_chain_actual = r.on_chain_actual,
            surplus = r.surplus(),
            "Reconciliation: escrow holds more than DB expects (benign surplus, not a solvency issue), continuing"
        );
    }

    for r in &within_tolerance {
        warn!(
            mint = %r.mint,
            db_expected = r.db_expected,
            on_chain_actual = r.on_chain_actual,
            shortfall = r.shortfall(),
            threshold = config.mismatch_threshold_raw,
            tolerance = startup_tolerance_raw(config, r.on_chain_actual),
            "Reconciliation: custody shortfall within tolerance, continuing"
        );
    }

    // Every passing mint is exactly one of balanced, within-tolerance shortfall, or
    // surplus, so these three counts sum to total_mints.
    let surplus = results.iter().filter(|r| r.surplus() > 0).count();
    let balanced = results
        .iter()
        .filter(|r| r.shortfall() == 0 && r.surplus() == 0)
        .count();
    info!(
        total_mints = results.len(),
        balanced,
        within_tolerance = within_tolerance.len(),
        surplus,
        "Reconciliation passed"
    );

    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_no_backfill_boot_retries_every_custody_read_a_lagging_node_can_outgrow() {
        let unsettled = ReconciliationError::CustodySlotUnsettled {
            attempts: 3,
            low: 1,
            high: 2,
        };
        let stale = ReconciliationError::CustodyStale {
            floor: 5,
            reason: String::new(),
        };
        let mismatch = ReconciliationError::SupplyInvariantUnverified { count: 1 };
        assert!(custody_read_may_clear(&unsettled.into()));
        assert!(custody_read_may_clear(&stale.into()));
        assert!(!custody_read_may_clear(&mismatch.into()));
    }

    use super::*;
    use crate::operator::escrow_sweep::tests::{
        allowed_mint_account, mock_all_mints_allowed, mock_anchor, mock_multiple_accounts,
    };
    use crate::operator::utils::account_util::find_allowed_mint_pda;
    use spl_associated_token_account::get_associated_token_address_with_program_id;
    use std::sync::Arc;

    // =========================================================================
    // directional accessor tests
    // =========================================================================

    #[test]
    fn shortfall_when_db_exceeds_chain() {
        let r = make_result("mint", 1000, 900);
        assert_eq!(r.shortfall(), 100);
        assert_eq!(r.surplus(), 0);
    }

    #[test]
    fn surplus_when_chain_exceeds_db() {
        let r = make_result("mint", 900, 1000);
        assert_eq!(r.surplus(), 100);
        assert_eq!(r.shortfall(), 0);
    }

    #[test]
    fn balanced_is_zero_both_directions() {
        let r = make_result("mint", 1000, 1000);
        assert_eq!(r.shortfall(), 0);
        assert_eq!(r.surplus(), 0);
    }

    #[test]
    fn accessors_saturate_across_full_u64_range() {
        // Saturating subtraction keeps both directions lossless and panic-free at the extremes.
        let s = make_result("mint", 0, u64::MAX);
        assert_eq!(s.surplus(), u64::MAX);
        assert_eq!(s.shortfall(), 0);
        let d = make_result("mint", u64::MAX, 0);
        assert_eq!(d.shortfall(), u64::MAX);
        assert_eq!(d.surplus(), 0);
    }

    // =========================================================================
    // classify_and_report tests
    // =========================================================================

    fn make_result(mint: &str, db_expected: u64, on_chain_actual: u64) -> MintReconciliation {
        MintReconciliation::new(mint.to_string(), db_expected, on_chain_actual)
    }

    #[test]
    fn test_classify_all_balanced() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let results = vec![
            make_result("mint1", 1000, 1000),
            make_result("mint2", 500, 500),
        ];
        assert!(classify_and_report(&config, &results).is_ok());
    }

    #[test]
    fn the_default_config_compares_exactly_as_it_does_today() {
        // Custody 1000, one raw unit short. At the shipped defaults that still blocks.
        let results = vec![make_result("mint1", 1001, 1000)];
        assert!(classify_and_report(&ReconciliationConfig::default(), &results).is_err());
    }

    #[test]
    fn a_configured_bps_tolerance_is_a_floor_raised_not_lowered() {
        // 10 bps of 1000 custody is 1, so a 1-unit shortfall is within it and 2 is not.
        let bps_only = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            reconciliation_tolerance_bps: 10,
        };
        assert!(classify_and_report(&bps_only, &[make_result("mint1", 1001, 1000)]).is_ok());
        assert!(classify_and_report(&bps_only, &[make_result("mint1", 1002, 1000)]).is_err());

        // The larger of the two always wins, whichever one it is.
        let raw_wins = ReconciliationConfig {
            mismatch_threshold_raw: 50,
            reconciliation_tolerance_bps: 10,
        };
        assert!(classify_and_report(&raw_wins, &[make_result("mint1", 1050, 1000)]).is_ok());
        assert!(classify_and_report(&raw_wins, &[make_result("mint1", 1051, 1000)]).is_err());
    }

    #[test]
    fn zero_custody_still_blocks_at_the_strict_threshold() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            reconciliation_tolerance_bps: 10,
        };
        // No custody means no bps term, so the strict raw threshold is the whole bound.
        assert!(classify_and_report(&config, &[make_result("mint1", 1, 0)]).is_err());
    }

    #[test]
    fn reconciliation_config_defaults_are_zero_in_both_paths() {
        let from_serde: ReconciliationConfig =
            serde_json::from_str(r#"{"mismatch_threshold_raw": 0}"#).unwrap();
        assert_eq!(from_serde.reconciliation_tolerance_bps, 0);
        assert_eq!(
            ReconciliationConfig::default().reconciliation_tolerance_bps,
            0
        );
    }

    #[test]
    fn test_classify_shortfall_within_tolerance() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        // shortfall = 5, threshold = 10 => should pass with warning
        let results = vec![make_result("mint1", 1005, 1000)];
        assert!(classify_and_report(&config, &results).is_ok());
    }

    #[test]
    fn test_classify_shortfall_equals_threshold() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 5,
            ..Default::default()
        };
        // shortfall == threshold => within tolerance (not exceeding)
        let results = vec![make_result("mint1", 1005, 1000)];
        assert!(classify_and_report(&config, &results).is_ok());
    }

    #[test]
    fn test_classify_shortfall_exceeds_threshold_blocks() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 4,
            ..Default::default()
        };
        // shortfall = 5 > threshold = 4 => error
        let results = vec![make_result("mint1", 1005, 1000)];
        let err = classify_and_report(&config, &results).unwrap_err();
        match err {
            IndexerError::Reconciliation(ReconciliationError::MismatchExceedsThreshold {
                count,
                threshold,
            }) => {
                assert_eq!(count, 1);
                assert_eq!(threshold, 4);
            }
            other => panic!("Unexpected error: {:?}", other),
        }
    }

    #[test]
    fn test_classify_strict_zero_threshold_any_shortfall_blocks() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let results = vec![make_result("mint1", 1001, 1000)];
        assert!(classify_and_report(&config, &results).is_err());
    }

    #[test]
    fn test_classify_surplus_never_blocks() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        // A large surplus at the strictest threshold must still pass: surplus is benign.
        let results = vec![make_result("mint1", 1000, 1_000_000)];
        assert!(classify_and_report(&config, &results).is_ok());
    }

    #[test]
    fn test_classify_surplus_does_not_inflate_block_count() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let results = vec![
            make_result("mint1", 1000, 1000),      // balanced
            make_result("mint2", 1000, 1_000_000), // large surplus => warn only
            make_result("mint3", 1005, 1000),      // shortfall 5 <= 10 => warn
            make_result("mint4", 1020, 1000),      // shortfall 20 > 10 => the only blocker
        ];
        let err = classify_and_report(&config, &results).unwrap_err();
        match err {
            IndexerError::Reconciliation(ReconciliationError::MismatchExceedsThreshold {
                count,
                threshold,
            }) => {
                assert_eq!(count, 1);
                assert_eq!(threshold, 10);
            }
            other => panic!("Unexpected error: {:?}", other),
        }
    }

    #[test]
    fn test_classify_empty_results_passes() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        assert!(classify_and_report(&config, &[]).is_ok());
    }

    #[test]
    fn test_classify_pending_deposit_included_in_db_expected() {
        // Regression: total_deposits must include all statuses (pending/processing/failed),
        // not just completed. If the SQL is wrong, db_expected would be 0 (only completed=0),
        // and the on-chain balance of 500 would produce a false mismatch.
        // With the correct SQL, total_deposits = 500 (all indexed), so db_expected = 500
        // and there is no mismatch.
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        // Simulate: 500 tokens deposited (pending, not yet operator-completed),
        // db_expected = all_deposits(500) - completed_withdrawals(0) = 500
        // on_chain_actual = 500 → balanced
        let results = vec![make_result("mint1", 500, 500)];
        assert!(
            classify_and_report(&config, &results).is_ok(),
            "pending deposits should be included in db_expected; should not cause false mismatch"
        );
    }

    // =========================================================================
    // build_reconciliation_set (union) tests
    // =========================================================================

    fn db_balance(mint: &str, deposits: u64, withdrawals: u64) -> MintDbBalance {
        MintDbBalance {
            mint_address: mint.to_string(),
            token_program: spl_token::id().to_string(),
            total_deposits: bigdecimal::BigDecimal::from(deposits),
            total_withdrawals: bigdecimal::BigDecimal::from(withdrawals),
        }
    }

    #[test]
    fn union_empty_both_sides_is_empty() {
        let set = build_reconciliation_set(&[], &HashMap::new());
        assert!(set.judged.is_empty());
        assert!(set.overdrawn.is_empty());
        assert!(set.over_limit.is_empty());
    }

    /// A mint withdrawn past its deposits has no usable ledger total, so it is set aside
    /// even when it holds custody, never judged as owing 0.
    #[test]
    fn union_sets_aside_a_mint_withdrawn_past_its_deposits() {
        let mint = Pubkey::new_unique();
        let set = build_reconciliation_set(
            &[db_balance(&mint.to_string(), 100, 150)],
            &HashMap::from([(mint, 1234u64)]),
        );
        assert!(set.judged.is_empty());
        assert_eq!(
            set.overdrawn,
            vec![(mint.to_string(), bigdecimal::BigDecimal::from(-50))]
        );
    }

    #[test]
    fn union_keeps_a_ledger_total_at_the_top_of_the_u64_range() {
        let set = build_reconciliation_set(&[db_balance("MintAAAA", u64::MAX, 0)], &HashMap::new());
        assert_eq!(set.judged[0].db_expected, u64::MAX);
    }

    #[test]
    fn union_db_only_mint_compares_against_zero_on_chain() {
        let results =
            build_reconciliation_set(&[db_balance("MintAAAA", 1000, 200)], &HashMap::new()).judged;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].mint, "MintAAAA");
        assert_eq!(results[0].db_expected, 800);
        assert_eq!(results[0].on_chain_actual, 0);
        assert_eq!(results[0].shortfall(), 800);
        assert_eq!(results[0].surplus(), 0);
    }

    #[test]
    fn union_on_chain_only_mint_compares_against_zero_db() {
        let mint = Pubkey::new_unique();
        let on_chain = HashMap::from([(mint, 1234u64)]);
        let results = build_reconciliation_set(&[], &on_chain).judged;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].mint, mint.to_string());
        assert_eq!(results[0].db_expected, 0);
        assert_eq!(results[0].on_chain_actual, 1234);
        assert_eq!(results[0].surplus(), 1234);
        assert_eq!(results[0].shortfall(), 0);
    }

    #[test]
    fn union_merges_same_mint_on_both_sides() {
        let mint = Pubkey::new_unique();
        let on_chain = HashMap::from([(mint, 1000u64)]);
        let results =
            build_reconciliation_set(&[db_balance(&mint.to_string(), 1000, 0)], &on_chain).judged;
        assert_eq!(results.len(), 1, "same mint must merge to one entry");
        assert_eq!(results[0].shortfall(), 0);
        assert_eq!(results[0].surplus(), 0);
    }

    #[test]
    fn union_includes_disjoint_mints_from_both_sides() {
        let db_mint = Pubkey::new_unique();
        let chain_mint = Pubkey::new_unique();
        let on_chain = HashMap::from([(chain_mint, 700u64)]);
        let results =
            build_reconciliation_set(&[db_balance(&db_mint.to_string(), 500, 0)], &on_chain).judged;
        assert_eq!(results.len(), 2, "union must contain both mints");
    }

    /// A net above u64::MAX is corrupt accounting, so it is set aside with its real value,
    /// never judged on a capped one that could compare as balanced.
    #[test]
    fn union_sets_aside_a_mint_above_the_u64_limit() {
        let mint = Pubkey::new_unique();
        let net = BigDecimal::from(u64::MAX) + BigDecimal::from(1);
        let mut balance = db_balance(&mint.to_string(), 0, 0);
        balance.total_deposits = net.clone();
        let set = build_reconciliation_set(&[balance], &HashMap::from([(mint, u64::MAX)]));
        assert!(set.judged.is_empty());
        assert_eq!(set.over_limit, vec![(mint.to_string(), net)]);
    }

    // =========================================================================
    // run_startup_reconciliation contract tests (mockito escrow sweep)
    // =========================================================================

    use crate::storage::common::storage::mock::MockStorage;

    fn make_mint_balance(
        mint_address: &str,
        total_deposits: u64,
        total_withdrawals: u64,
    ) -> MintDbBalance {
        MintDbBalance {
            mint_address: mint_address.to_string(),
            token_program: spl_token::id().to_string(),
            total_deposits: bigdecimal::BigDecimal::from(total_deposits),
            total_withdrawals: bigdecimal::BigDecimal::from(total_withdrawals),
        }
    }

    /// `get_token_accounts_by_owner` returns jsonParsed token accounts. Build `instance`'s
    /// ATA for `mint` as one such entry for the mock RPC response.
    fn token_account_entry(instance: &Pubkey, mint: &str, amount: u64) -> String {
        let ata = get_associated_token_address_with_program_id(
            instance,
            &mint.parse::<Pubkey>().unwrap(),
            &spl_token::id(),
        );
        format!(
            r#"{{"pubkey":"{ata}","account":{{"lamports":2039280,"owner":"{owner}",
                "executable":false,"rentEpoch":0,"space":165,
                "data":{{"program":"spl-token","space":165,
                    "parsed":{{"type":"account","info":{{"mint":"{mint}","owner":"{owner}",
                        "tokenAmount":{{"amount":"{amount}","decimals":6,"uiAmount":null,
                            "uiAmountString":"{amount}"}}}}}}}}}}}}"#,
            owner = Pubkey::new_unique(),
            mint = mint,
            amount = amount,
        )
    }

    /// Mock both sweep calls (SPL Token and Token-2022). The SPL Token call (matched
    /// by its program id in the request body) returns `instance`'s ATAs for `entries`; the
    /// Token-2022 call returns an empty list so balances are not double-counted. Every mint
    /// is allowed.
    async fn mock_escrow_sweep(
        server: &mut mockito::Server,
        instance: &Pubkey,
        entries: &[(String, u64)],
    ) {
        let value: Vec<String> = entries
            .iter()
            .map(|(mint, amount)| token_account_entry(instance, mint, *amount))
            .collect();
        let token_body = format!(
            r#"{{"jsonrpc":"2.0","result":{{"context":{{"slot":100}},"value":[{}]}},"id":1}}"#,
            value.join(",")
        );
        let empty_body =
            r#"{"jsonrpc":"2.0","result":{"context":{"slot":100},"value":[]},"id":1}"#.to_string();

        // Both chains share this server, so one fresh clock anchors custody and supply alike.
        mock_anchor(server, 100).await;

        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(spl_token::id().to_string()))
            .with_status(200)
            .with_body(token_body)
            .create_async()
            .await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(spl_token_2022::id().to_string()))
            .with_status(200)
            .with_body(empty_body)
            .create_async()
            .await;
        mock_all_mints_allowed(server).await;
    }

    #[tokio::test]
    async fn test_reconciliation_skipped_for_withdraw_program() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let storage = Storage::Mock(MockStorage::new());
        let seed = Pubkey::new_unique();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Withdraw,
            &storage,
            "http://localhost:8899",
            None,
            &seed,
            None,
        )
        .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn escrow_without_channel_rpc_is_fatal() {
        // The supply invariant must always run, so a missing channel RPC fails the
        // escrow indexer boot rather than silently skipping the check.
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[]).await;
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let storage = Storage::Mock(MockStorage::new());
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            None,
            &seed,
            None,
        )
        .await;
        assert!(matches!(
            result,
            Err(IndexerError::Reconciliation(
                ReconciliationError::MissingChannelRpc
            ))
        ));
    }

    #[tokio::test]
    async fn test_reconciliation_empty_db_and_empty_escrow_passes() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[]).await;

        let storage = Storage::Mock(MockStorage::new());
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "truly-empty state (no DB mints, no escrow balance) must pass: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn test_reconciliation_empty_db_with_nonempty_escrow_passes_as_surplus() {
        // A fresh or partial DB against a live escrow is a pure surplus: the escrow
        // holds more than the DB expects. Custody above liabilities is not a solvency
        // risk and is attacker-inducible, so startup continues with a warning instead
        // of failing closed.
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        // Healthy supply, so the ledger comparison stays the thing under test.
        mock_channel_supply(&mut server, 0).await;

        let storage = Storage::Mock(MockStorage::new());
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;

        assert!(
            result.is_ok(),
            "live escrow with empty DB is a benign surplus and must not block startup: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn test_reconciliation_surplus_does_not_block() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // DB expects 1000, on-chain has 1_000_000 => pure surplus, strict threshold 0.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000_000)]).await;
        // A readable supply below custody, so the invariant holds and the surplus
        // rule is what the test actually exercises.
        mock_channel_supply(&mut server, 1_000).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "a surplus must never block startup: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn test_reconciliation_balanced_passes() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        // Healthy supply, so the ledger comparison stays the thing under test.
        mock_channel_supply(&mut server, 1_000).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;
        assert!(result.is_ok(), "balanced state should pass: {:?}", result);
    }

    /// An attacker opens an escrow token account for a mint nobody allowed and makes the same
    /// address a System account on the channel. Reading that mint's supply fails every round,
    /// so it must never be read, or it stops every boot.
    #[tokio::test]
    async fn an_unapproved_mint_in_custody_does_not_stop_startup() {
        let mut server = mockito::Server::new_async().await;
        let instance = Pubkey::new_unique();
        let allowed = Pubkey::new_unique();
        let unapproved = Pubkey::new_unique();

        // The escrow owns a token account for each mint. The attacker opened the unapproved one.
        // Mocked here, not via mock_escrow_sweep, which treats every mint as allowed.
        mock_anchor(&mut server, 100).await;
        let sweep_body = format!(
            r#"{{"jsonrpc":"2.0","result":{{"context":{{"slot":100}},"value":[{},{}]}},"id":1}}"#,
            token_account_entry(&instance, &allowed.to_string(), 1_000),
            token_account_entry(&instance, &unapproved.to_string(), 0),
        );
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(spl_token::id().to_string()))
            .with_status(200)
            .with_body(sweep_body)
            .create_async()
            .await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(spl_token_2022::id().to_string()))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","result":{"context":{"slot":100},"value":[]},"id":1}"#)
            .create_async()
            .await;
        // Only the allowed mint has an AllowedMint PDA.
        let pdas = HashMap::from([(
            find_allowed_mint_pda(&instance, &allowed),
            allowed_mint_account(),
        )]);
        mock_multiple_accounts(&mut server, pdas, vec![100], Arc::default()).await;

        // Channel side: the allowed mint is fully backed; the unapproved address is the poison.
        mock_supply_for_mint(&mut server, &allowed, 1_000, None).await;
        let unapproved_channel_read = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex("getAccountInfo".to_string()),
                mockito::Matcher::Regex(unapproved.to_string()),
            ]))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":100},"value":{"owner":"11111111111111111111111111111111","lamports":1000000,"data":["","base64"],"executable":false,"rentEpoch":0}}}"#)
            .expect(0)
            .create_async()
            .await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&allowed.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &instance,
            None,
        )
        .await;

        assert!(
            result.is_ok(),
            "an unapproved mint must not stop startup: {result:?}"
        );
        unapproved_channel_read.assert_async().await;
    }

    /// An allowed mint nobody has deposited yet has no channel mint. Anyone can send its
    /// channel address lamports, leaving a System account there. That has minted nothing, so
    /// it must not stop the boot.
    #[tokio::test]
    async fn an_approved_mint_squatted_on_the_channel_does_not_stop_startup() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // AllowMint opened the instance ATA, so the sweep sees the mint holding nothing.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 0)]).await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex("getAccountInfo".to_string()))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":100},"value":{"owner":"11111111111111111111111111111111","lamports":1,"data":["","base64"],"executable":false,"rentEpoch":0}}}"#)
            .create_async()
            .await;

        let storage = Storage::Mock(MockStorage::new());
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;

        assert!(
            result.is_ok(),
            "a System account at an allowed mint's channel address must not stop startup: {result:?}"
        );
    }

    #[tokio::test]
    async fn test_reconciliation_shortfall_within_threshold_passes() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // DB expects 1000, on-chain has 995 => shortfall 5 <= threshold 10 => ok
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 995)]).await;
        // Healthy supply, so the ledger comparison stays the thing under test.
        mock_channel_supply(&mut server, 1_000).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "shortfall within threshold should pass: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn test_reconciliation_shortfall_exceeds_threshold_blocks() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // DB expects 1000, on-chain has 980 => shortfall 20 > threshold 10 => err
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 980)]).await;
        // Supply matches custody, so the supply invariant passes and the ledger
        // comparison is the only thing left to fail.
        mock_channel_supply(&mut server, 980).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;
        match result {
            Err(IndexerError::Reconciliation(ReconciliationError::MismatchExceedsThreshold {
                count,
                threshold,
            })) => {
                assert_eq!(count, 1);
                assert_eq!(threshold, 10);
            }
            other => panic!("Expected MismatchExceedsThreshold, got: {:?}", other),
        }
    }

    /// Run startup reconciliation with custody 980 (slot 100), ledger 1000 and the escrow
    /// checkpoint at `checkpoint`; supply matches custody unless `supply` says otherwise.
    /// `released_by_status` is what the unpinned read subtracts, i.e. the rows the operator
    /// marked completed whose release the indexer has not recorded yet.
    async fn shortfall_with_checkpoint(
        checkpoint: u64,
        supply: u64,
        released_by_status: u64,
    ) -> Result<(), IndexerError> {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 980)]).await;
        mock_channel_supply(&mut server, supply).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        mock_storage.set_unpinned_mint_balances(vec![make_mint_balance(
            &mint.to_string(),
            1000,
            released_by_status,
        )]);
        mock_storage.set_checkpoint("escrow", checkpoint);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let url = server.url();
        run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await
    }

    /// A ledger behind the snapshot is missing the releases that already left custody, so
    /// the rows the operator marked completed stand in for them. A shortfall they explain
    /// is lag, not a drain, and must not stop startup.
    #[tokio::test]
    async fn shortfall_explained_by_completed_withdrawals_does_not_block() {
        let result = shortfall_with_checkpoint(99, 980, 20).await;
        assert!(
            result.is_ok(),
            "explained shortfall must not block: {result:?}"
        );
    }

    /// Nothing in the ledger accounts for the missing custody, by release or by status, so
    /// a lagging indexer must not turn a real drain into a clean boot.
    #[tokio::test]
    async fn unexplained_shortfall_from_a_ledger_behind_the_snapshot_still_blocks() {
        let result = shortfall_with_checkpoint(99, 980, 0).await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::MismatchExceedsThreshold { .. }
                ))
            ),
            "unexplained shortfall must block: {result:?}"
        );
    }

    /// The status fallback is only for a ledger that cannot be pinned. Once the checkpoint
    /// covers the snapshot, a completed row with no observed release stays owed.
    #[tokio::test]
    async fn a_covering_ledger_ignores_the_status_fallback() {
        let result = shortfall_with_checkpoint(100, 980, 20).await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::MismatchExceedsThreshold { .. }
                ))
            ),
            "a covering ledger must use observed releases only: {result:?}"
        );
    }

    #[tokio::test]
    async fn shortfall_from_a_ledger_covering_the_snapshot_still_blocks() {
        let result = shortfall_with_checkpoint(100, 980, 0).await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::MismatchExceedsThreshold { .. }
                ))
            ),
            "a covering ledger must still block: {result:?}"
        );
    }

    #[tokio::test]
    async fn ledger_behind_the_snapshot_still_enforces_the_supply_invariant() {
        let result = shortfall_with_checkpoint(99, 1_200, 0).await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { .. }
                ))
            ),
            "supply over custody must block whatever the ledger: {result:?}"
        );
    }

    /// The mints an overdrawn-ledger refusal names: (overdrawn, unchecked, short).
    fn overdrawn_refusal(result: Result<(), IndexerError>) -> (String, String, String) {
        match result {
            Err(IndexerError::Reconciliation(ReconciliationError::WithdrawalsExceedDeposits {
                overdrawn,
                unchecked,
                short,
            })) => (overdrawn, unchecked, short),
            other => panic!("expected WithdrawalsExceedDeposits, got: {other:?}"),
        }
    }

    /// Withdrawals above deposits mean deposits are missing, so what the escrow owes is
    /// unknown and the boot stops, with or without custody. Supply above custody is the
    /// graver finding and is reported first.
    #[tokio::test]
    async fn withdrawals_above_deposits_refuse_startup() {
        for custody in [0, 500] {
            let mut server = mockito::Server::new_async().await;
            let seed = Pubkey::new_unique();
            let mint = Pubkey::new_unique();
            mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), custody)]).await;
            mock_channel_supply(&mut server, custody).await;
            let mock_storage = MockStorage::new();
            mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 150)]);
            let storage = Storage::Mock(mock_storage);
            let url = server.url();

            let result = run_no_backfill(&url, &url, &storage, &seed).await;
            let (overdrawn, unchecked, short) = overdrawn_refusal(result);
            assert_eq!(overdrawn, format!("{mint} (net -50)"), "custody {custody}");
            assert_eq!((unchecked.as_str(), short.as_str()), ("none", "none"));

            server.reset();
            mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), custody)]).await;
            mock_channel_supply(&mut server, custody + 1).await;
            let result = run_no_backfill(&url, &url, &storage, &seed).await;
            assert!(
                matches!(
                    result,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::SupplyExceedsCustody { .. }
                    ))
                ),
                "custody {custody}: {result:?}"
            );
        }
    }

    /// A restart pulls in new deposits, which can cover the gap without restoring the missing
    /// rows. The refusal therefore sets the halt on both startup paths, riding out failed
    /// writes, and a later clean start leaves it set. An insolvency halt is never replaced.
    #[tokio::test]
    async fn a_refused_overdrawn_ledger_halts_past_a_later_clean_start() {
        let insolvency = "mint X insolvent";
        for (backfilled, prior_halt) in [(false, None), (true, None), (true, Some(insolvency))] {
            let mut server = mockito::Server::new_async().await;
            let seed = Pubkey::new_unique();
            let mint = Pubkey::new_unique();
            mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 500)]).await;
            mock_channel_supply(&mut server, 0).await;
            let mock_storage = MockStorage::new();
            if let Some(reason) = prior_halt {
                mock_storage.set_reconciliation_halt(reason).await.unwrap();
            }
            mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 150)]);
            mock_storage.set_fail_times("set_outage_halt", 2);
            let storage = Storage::Mock(mock_storage.clone());
            let url = server.url();
            let start = || async {
                if !backfilled {
                    return run_no_backfill(&url, &url, &storage, &seed).await;
                }
                let snapshot = capture_custody_snapshot(&url, &seed, 0).await.unwrap();
                reconcile_against_snapshot(
                    &ReconciliationConfig::default(),
                    ProgramType::Escrow,
                    &storage,
                    &url,
                    Some(&url),
                    &seed,
                    &snapshot,
                    None,
                )
                .await
            };

            overdrawn_refusal(start().await);
            mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 400, 150)]);
            let restarted = start().await;
            assert!(
                restarted.is_ok(),
                "new deposits hide the gap: {restarted:?}"
            );

            let halt = storage.is_reconciliation_halted().await.unwrap();
            let halt = halt.expect("the halt outlives the restart");
            match prior_halt {
                Some(reason) => assert_eq!(halt.reason, reason),
                None => {
                    assert!(!halt.insolvency);
                    assert!(
                        halt.reason.contains(&format!("{mint} (net -50)")),
                        "{}",
                        halt.reason
                    );
                }
            }
        }
    }

    /// A failed supply check is the error returned, but it must not hide a negative total: new
    /// deposits could cover the gap by the next start. Startup sets the halt; a manual run is
    /// read-only.
    #[tokio::test]
    async fn a_negative_total_sets_the_halt_when_the_supply_check_fails() {
        let custody = 500;
        for supply in [None, Some(custody * 10)] {
            for manual in [false, true] {
                let mut server = mockito::Server::new_async().await;
                let seed = Pubkey::new_unique();
                let mint = Pubkey::new_unique();
                mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), custody)]).await;
                match supply {
                    Some(supply) => mock_channel_supply(&mut server, supply).await,
                    None => mock_channel_supply_failure(&mut server).await,
                }
                let mock = MockStorage::new();
                mock.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 150)]);
                // mock_escrow_sweep answers at slot 100.
                mock.set_checkpoint(&program_key(ProgramType::Escrow), 100);
                let storage = Arc::new(Storage::Mock(mock.clone()));

                let result = confidential_run(manual, &storage, &server.url(), &seed).await;
                let reported = match &result {
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::SupplyInvariantUnverified { .. },
                    )) => supply.is_none(),
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::SupplyExceedsCustody { .. },
                    )) => supply.is_some(),
                    _ => false,
                };
                assert!(reported, "supply {supply:?} manual {manual}: {result:?}");
                if manual {
                    assert!(storage.is_reconciliation_halted().await.unwrap().is_none());
                    continue;
                }

                server.reset();
                mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), custody)]).await;
                mock_channel_supply(&mut server, 0).await;
                mock.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 180, 150)]);
                let restarted = confidential_run(manual, &storage, &server.url(), &seed).await;
                assert!(
                    restarted.is_ok(),
                    "new deposits hide the gap: {restarted:?}"
                );
                let halt = storage.is_reconciliation_halted().await.unwrap();
                let halt = halt.expect("the halt outlives the restart");
                assert!(!halt.insolvency);
                assert!(
                    halt.reason.contains(&format!("{mint} (net -50)")),
                    "{}",
                    halt.reason
                );
            }
        }
    }

    /// A missing channel RPC URL stops the boot before the supply check, and still must not
    /// hide a negative total.
    #[tokio::test]
    async fn a_negative_total_sets_the_halt_when_the_channel_rpc_is_missing() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 500)]).await;
        let mock = MockStorage::new();
        mock.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 150)]);
        let storage = Storage::Mock(mock);

        let result = run_startup_reconciliation(
            &ReconciliationConfig::default(),
            ProgramType::Escrow,
            &storage,
            &server.url(),
            None,
            &seed,
            None,
        )
        .await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::MissingChannelRpc
                ))
            ),
            "{result:?}"
        );
        let halt = storage.is_reconciliation_halted().await.unwrap();
        let reason = halt.expect("halt set").reason;
        assert!(reason.contains(&format!("{mint} (net -50)")), "{reason}");
    }

    /// Behind the snapshot, completed withdrawals stand in for releases not yet recorded. The
    /// refusal is judged on that same read, so a healthy mint is not listed as short.
    #[tokio::test]
    async fn an_overdrawn_refusal_lists_no_shortfall_the_lagging_ledger_explains() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let (overdrawn_mint, lagging_mint) = (Pubkey::new_unique(), Pubkey::new_unique());
        mock_escrow_sweep(&mut server, &seed, &[(lagging_mint.to_string(), 900)]).await;
        mock_channel_supply(&mut server, 0).await;
        let rows = |released| {
            vec![
                make_mint_balance(&overdrawn_mint.to_string(), 100, 150),
                make_mint_balance(&lagging_mint.to_string(), 1000, released),
            ]
        };
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(rows(0));
        mock_storage.set_unpinned_mint_balances(rows(100));
        // mock_escrow_sweep answers at slot 100.
        mock_storage.set_checkpoint(&program_key(ProgramType::Escrow), 99);
        let storage = Storage::Mock(mock_storage);
        let url = server.url();

        let result = run_no_backfill(&url, &url, &storage, &seed).await;
        let (overdrawn, _, short) = overdrawn_refusal(result);
        assert_eq!(overdrawn, format!("{overdrawn_mint} (net -50)"));
        assert_eq!(short, "none");
    }

    #[tokio::test]
    async fn test_reconciliation_with_nonzero_withdrawals_balanced() {
        // 1500 deposits, 500 withdrawals => db_expected 1000; on-chain 1000 => balanced.
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        // Healthy supply, so the ledger comparison stays the thing under test.
        mock_channel_supply(&mut server, 1_000).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1500, 500)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &server.url(),
            Some(&server.url()),
            &seed,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "net (deposits - withdrawals) must match on-chain: {:?}",
            result
        );
    }

    /// A deposit that lands after the snapshot can be minted before the supply is read, so
    /// judging supply against the frozen snapshot would call a fully backed mint a breach
    /// and abort the boot. The snapshot is deliberately old; the supply check must read
    /// custody for itself.
    #[tokio::test]
    async fn supply_invariant_is_not_fooled_by_custody_that_arrived_after_the_snapshot() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // Custody now holds the deposit backing the mint, and the channel has minted it.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        mock_channel_supply(&mut server, 1_000).await;

        // The snapshot predates the deposit: at that slot the escrow held nothing.
        let snapshot = CustodySnapshot {
            confidential: HashMap::new(),
            balances: HashMap::from([(mint, 0)]),
            slot: 50,
        };

        let storage = Storage::Mock(MockStorage::new());
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = reconcile_against_snapshot(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            &snapshot,
            None,
        )
        .await;

        assert!(
            result.is_ok(),
            "a mint backed by custody that arrived after the snapshot must not be a breach: {:?}",
            result
        );
    }

    /// The mirror case. A withdrawal burns on the channel and releases on Solana, and for
    /// a moment a reading can catch the release without the burn. Custody is short in that
    /// one reading only, so the re-read is what has to clear it.
    #[tokio::test]
    async fn custody_released_before_its_burn_is_visible_clears_on_a_re_read() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // The fresh sweep sees the escrow already emptied by the release.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 0)]).await;
        // First reading still predates the burn; the next one sees the supply gone too.
        mock_channel_supply_times(&mut server, 1_000, Some(1)).await;
        mock_channel_supply(&mut server, 0).await;

        // The snapshot predates the release: at that slot custody still backed the supply.
        let snapshot = CustodySnapshot {
            confidential: HashMap::new(),
            balances: HashMap::from([(mint, 1_000)]),
            slot: 50,
        };

        // The ledger matches the snapshot, so only the supply logic is under test here.
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = reconcile_against_snapshot(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            &snapshot,
            None,
        )
        .await;

        assert!(
            result.is_ok(),
            "a release read ahead of its burn must not abort the boot: {:?}",
            result
        );
    }

    /// Custody that is gone and stays gone is the insolvency this gate exists to catch,
    /// and a snapshot taken while the backing was still there must not answer for it. The
    /// snapshot only ages, so letting it stand in for custody would excuse the breach on
    /// every reading and pass the boot for good.
    #[tokio::test]
    async fn a_healthy_snapshot_cannot_excuse_custody_that_is_gone() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // Escrow is empty on every reading, and the supply was never burned against it.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 0)]).await;
        mock_channel_supply(&mut server, 1_000).await;

        // Taken while custody still backed the supply, so the ledger comparison passes.
        let snapshot = CustodySnapshot {
            confidential: HashMap::new(),
            balances: HashMap::from([(mint, 1_000)]),
            slot: 50,
        };

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = reconcile_against_snapshot(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            &snapshot,
            None,
        )
        .await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { .. }
                ))
            ),
            "supply standing over an empty escrow must stop the boot: {:?}",
            result
        );
    }

    /// getAccountInfo mock returning a channel mint blob with `supply`.
    async fn mock_channel_supply(server: &mut mockito::Server, supply: u64) {
        mock_channel_supply_times(server, supply, None).await;
    }

    /// `times` caps how many reads this supply is served for, so a test can script one
    /// reading followed by a different one.
    async fn mock_channel_supply_times(
        server: &mut mockito::Server,
        supply: u64,
        times: Option<usize>,
    ) {
        use base64::Engine as _;
        let buf = private_channel_core::t22_fixtures::t22_mint(
            6,
            &Pubkey::new_unique(),
            None,
            Some(&Pubkey::new_unique()),
            supply,
        );
        let b64 = base64::engine::general_purpose::STANDARD.encode(&buf);
        let mock = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex("getAccountInfo".to_string()))
            .with_status(200)
            .with_body(format!(
                r#"{{"jsonrpc":"2.0","id":1,"result":{{"context":{{"slot":100}},"value":{{"owner":"{prog}","lamports":1000000,"data":["{b64}","base64"],"executable":false,"rentEpoch":0}}}}}}"#,
                prog = spl_token_2022::id(),
            ));
        match times {
            Some(n) => mock.expect(n).create_async().await,
            None => mock.create_async().await,
        };
    }

    /// A channel-supply read the node refuses outright. Uses -32601 so the retry wrapper
    /// treats it as permanent and answers immediately instead of backing off five times.
    async fn mock_channel_supply_failure(server: &mut mockito::Server) {
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex("getAccountInfo".to_string()))
            .with_status(200)
            .with_body(
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}"#,
            )
            .create_async()
            .await;
    }

    /// Supply and custody sit on different chains, so one reading can catch a mint mid
    /// flight: minted here, not yet released there. Startup must re-read before acting,
    /// or an operator working alongside it turns an ordinary boot into a fatal alert.
    #[tokio::test]
    async fn supply_breach_that_clears_on_a_re_read_is_not_fatal() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        // First reading catches supply above custody; the next one no longer does.
        mock_channel_supply_times(&mut server, 1_200, Some(1)).await;
        mock_channel_supply(&mut server, 1_000).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;

        assert!(
            result.is_ok(),
            "a breach that does not survive a re-read must not abort startup: {:?}",
            result
        );
    }

    /// A channel-supply read scoped to one mint, so a test can script the two mints of a
    /// round independently. `times` caps how many reads this answer is served for.
    async fn mock_supply_for_mint(
        server: &mut mockito::Server,
        mint: &Pubkey,
        supply: u64,
        times: Option<usize>,
    ) -> mockito::Mock {
        use base64::Engine as _;
        let buf = private_channel_core::t22_fixtures::t22_mint(
            6,
            &Pubkey::new_unique(),
            None,
            Some(&Pubkey::new_unique()),
            supply,
        );
        let b64 = base64::engine::general_purpose::STANDARD.encode(&buf);
        let mock = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex("getAccountInfo".to_string()),
                mockito::Matcher::Regex(mint.to_string()),
            ]))
            .with_status(200)
            .with_body(format!(
                r#"{{"jsonrpc":"2.0","id":1,"result":{{"context":{{"slot":100}},"value":{{"owner":"{prog}","lamports":1000000,"data":["{b64}","base64"],"executable":false,"rentEpoch":0}}}}}}"#,
                prog = spl_token_2022::id(),
            ));
        match times {
            Some(n) => mock.expect(n).create_async().await,
            None => mock.create_async().await,
        }
    }

    /// Same scoping for a read the node refuses outright.
    async fn mock_supply_failure_for_mint(
        server: &mut mockito::Server,
        mint: &Pubkey,
        times: Option<usize>,
    ) -> mockito::Mock {
        let mock = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex("getAccountInfo".to_string()),
                mockito::Matcher::Regex(mint.to_string()),
            ]))
            .with_status(200)
            .with_body(
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}"#,
            );
        match times {
            Some(n) => mock.expect(n).create_async().await,
            None => mock.create_async().await,
        }
    }

    /// A confirmation round that cannot read the mint has learned nothing. Reading that
    /// silence as "the breach cleared" would let an insolvent channel boot whenever the
    /// channel RPC failed right after the first reading caught it.
    #[tokio::test]
    async fn supply_breach_is_not_cleared_by_a_failed_re_read() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        // First reading catches supply above custody; every re-read then fails outright.
        mock_channel_supply_times(&mut server, 1_200, Some(1)).await;
        mock_channel_supply_failure(&mut server).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { .. }
                ))
            ),
            "an unreadable suspect must not clear the breach: {:?}",
            result
        );
    }

    /// A gateway that answers nothing leaves the invariant unrun, and an unreadable channel
    /// looks exactly like a solvent one from here. Startup must stop rather than vouch for
    /// custody it never measured.
    #[tokio::test]
    async fn supply_that_is_never_readable_stops_startup() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // Custody and ledger agree, so only the unreadable supply can decide this.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        mock_channel_supply_failure(&mut server).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyInvariantUnverified { count: 1 }
                ))
            ),
            "an unreadable supply must stop the boot, not pass it: {:?}",
            result
        );
    }

    /// The rule is about one mint's own history. With a counter shared across mints, two
    /// suspects taking turns to breach reach three rounds between them, and a mint seen
    /// breaching once gets closed out as confirmed on readings that were never about it.
    #[tokio::test]
    async fn one_mint_cannot_confirm_a_breach_on_another_mints_readings() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let alpha = Pubkey::new_unique();
        let beta = Pubkey::new_unique();
        mock_escrow_sweep(
            &mut server,
            &seed,
            &[(alpha.to_string(), 1_000), (beta.to_string(), 1_000)],
        )
        .await;

        // Both breach on round 1, so both stay suspects. From there they take turns, and
        // three rounds pass with a breach in each while neither mint has three of its own.
        mock_supply_for_mint(&mut server, &alpha, 1_200, Some(2)).await;
        mock_supply_failure_for_mint(&mut server, &alpha, None).await;

        mock_supply_for_mint(&mut server, &beta, 1_200, Some(1)).await;
        mock_supply_failure_for_mint(&mut server, &beta, Some(1)).await;
        mock_supply_for_mint(&mut server, &beta, 1_200, Some(1)).await;
        // Only reached if the loop kept going past the third round.
        let beyond_round_three = mock_supply_for_mint(&mut server, &beta, 1_200, None).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![
            make_mint_balance(&alpha.to_string(), 1_000, 0),
            make_mint_balance(&beta.to_string(), 1_000, 0),
        ]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;

        beyond_round_three.assert_async().await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { .. }
                ))
            ),
            "a suspect that is never read clean still stops the boot: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn startup_reconciliation_supply_exceeds_custody_is_fatal() {
        // Custody sweep and channel supply share one server, routed by method.
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // custody 1000, ledger 1000 (balanced); but minted supply 1200 -> gap 200.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        mock_channel_supply(&mut server, 1_200).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;
        match result {
            Err(IndexerError::Reconciliation(ReconciliationError::SupplyExceedsCustody {
                count,
                ..
            })) => assert_eq!(count, 1),
            other => panic!("supply over custody must block startup, got: {:?}", other),
        }
    }

    /// A stale ledger must not hide a supply breach. The breach is the graver finding and
    /// the only one of the two that no amount of further indexing can clear, so startup
    /// has to report it rather than the mismatch that happens to sit alongside it.
    #[tokio::test]
    async fn startup_reconciliation_reports_the_supply_breach_over_a_stale_ledger() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // Custody 1000 against a ledger at 900 is a mismatch of 100, and minted supply
        // 1200 is 200 above custody. Both exceed the threshold on the same mint.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        mock_channel_supply(&mut server, 1_200).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 900, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;

        match result {
            Err(IndexerError::Reconciliation(ReconciliationError::SupplyExceedsCustody {
                count,
                ..
            })) => assert_eq!(count, 1),
            other => panic!(
                "the supply breach must surface ahead of the ledger mismatch, got: {:?}",
                other
            ),
        }
    }

    #[tokio::test]
    async fn startup_reconciliation_supply_within_custody_passes() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000)]).await;
        // Supply equals custody: the invariant holds.
        mock_channel_supply(&mut server, 1_000).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let storage = Storage::Mock(mock_storage);

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;
        assert!(result.is_ok(), "supply <= custody must pass: {:?}", result);
    }

    /// The two rules that survived the main merge point in opposite directions,
    /// and both directions have to hold in one place so neither is later
    /// "simplified" into the other. A custody surplus is benign and never
    /// blocks; a channel supply above custody is insolvency and always does.
    #[tokio::test]
    async fn startup_reconciliation_surplus_passes_but_supply_breach_halts() {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };

        // Direction 1: custody far above the ledger, supply within custody.
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 1_000_000)]).await;
        mock_channel_supply(&mut server, 1_000).await;
        let surplus_storage = MockStorage::new();
        surplus_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        let surplus_storage = Storage::Mock(surplus_storage);
        let url = server.url();
        let surplus = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &surplus_storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;
        assert!(
            surplus.is_ok(),
            "a custody surplus must never block startup: {:?}",
            surplus
        );

        // Direction 2: same balanced ledger, but the channel minted past custody.
        let mut breach_server = mockito::Server::new_async().await;
        let breach_mint = Pubkey::new_unique();
        mock_escrow_sweep(
            &mut breach_server,
            &seed,
            &[(breach_mint.to_string(), 1_000)],
        )
        .await;
        mock_channel_supply(&mut breach_server, 1_200).await;
        let breach_storage = MockStorage::new();
        breach_storage.set_mint_balances(vec![make_mint_balance(
            &breach_mint.to_string(),
            1000,
            0,
        )]);
        let breach_storage = Storage::Mock(breach_storage);
        let breach_url = breach_server.url();
        let breach = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &breach_storage,
            &breach_url,
            Some(&breach_url),
            &seed,
            None,
        )
        .await;
        assert!(
            matches!(
                breach,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { .. }
                ))
            ),
            "supply over custody must still halt: {:?}",
            breach
        );
    }

    // =========================================================================
    // startup freshness: custody (50, 292) and supply (25)
    // =========================================================================

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    /// Answer every owner-list call at `slot(call)`: `instance`'s ATAs for `entries` on SPL
    /// Token, nothing on Token-2022. Each call's config is recorded.
    async fn mock_scripted_sweep(
        server: &mut mockito::Server,
        instance: &Pubkey,
        entries: &[(String, u64)],
        configs: Arc<Mutex<Vec<serde_json::Value>>>,
        slot: impl Fn(usize) -> u64 + Send + Sync + 'static,
    ) {
        let accounts: Vec<serde_json::Value> = entries
            .iter()
            .map(|(mint, amount)| {
                serde_json::from_str(&token_account_entry(instance, mint, *amount)).unwrap()
            })
            .collect();
        let calls = AtomicUsize::new(0);
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getTokenAccountsByOwner"}),
            ))
            .with_status(200)
            .with_body_from_request(move |req| {
                let body: serde_json::Value = serde_json::from_slice(req.body().unwrap()).unwrap();
                configs.lock().unwrap().push(body["params"][2].clone());
                let spl = body["params"][1]["programId"] == spl_token::id().to_string();
                let value = if spl { accounts.clone() } else { vec![] };
                let slot = slot(calls.fetch_add(1, Ordering::SeqCst));
                serde_json::json!({"jsonrpc": "2.0", "id": 1,
                    "result": {"context": {"slot": slot}, "value": value}})
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
    }

    async fn run_no_backfill(
        server_url: &str,
        channel_url: &str,
        storage: &Storage,
        seed: &Pubkey,
    ) -> Result<(), IndexerError> {
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            storage,
            server_url,
            Some(channel_url),
            seed,
            None,
        )
        .await
    }

    /// A node that stays behind the anchor is re-read with a fresh anchor each time, then
    /// stops the boot. Three custody reads, never a fourth.
    #[tokio::test]
    async fn startup_custody_stale_retries_then_fails_closed() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        let anchor_reads = mock_anchor(&mut server, 100).await;
        let configs = Arc::new(Mutex::new(Vec::new()));
        mock_scripted_sweep(
            &mut server,
            &seed,
            &[(mint.to_string(), 1_000)],
            configs.clone(),
            |_| 90,
        )
        .await;
        mock_all_mints_allowed(&mut server).await;
        let supply = mock_supply_for_mint(&mut server, &mint, 1_000, Some(0)).await;
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);
        let url = server.url();

        let result = run_no_backfill(&url, &url, &storage, &seed).await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::CustodyStale { floor: 100, .. }
                ))
            ),
            "{result:?}"
        );
        assert_eq!(
            anchor_reads.load(Ordering::SeqCst),
            3,
            "one anchor per attempt"
        );
        assert_eq!(
            configs.lock().unwrap().len(),
            3 * 5,
            "five inner tries per attempt, no fourth attempt"
        );
        supply.assert_async().await;
    }

    /// One lagging answer costs one attempt; the next fresh read lets a healthy boot through.
    #[tokio::test]
    async fn startup_custody_fresh_after_one_stale_answer_passes() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_anchor(&mut server, 100).await;
        let configs = Arc::new(Mutex::new(Vec::new()));
        mock_scripted_sweep(
            &mut server,
            &seed,
            &[(mint.to_string(), 1_000)],
            configs.clone(),
            |call| if call < 5 { 90 } else { 100 },
        )
        .await;
        mock_all_mints_allowed(&mut server).await;
        mock_channel_supply(&mut server, 1_000).await;
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);
        let url = server.url();

        let result = run_no_backfill(&url, &url, &storage, &seed).await;

        assert!(result.is_ok(), "{result:?}");
        assert!(
            configs.lock().unwrap().len() > 5,
            "the boot re-read custody"
        );
    }

    /// Custody may answer no older than the newest recent block or the committed ledger,
    /// whichever is later.
    #[tokio::test]
    async fn startup_floor_is_the_larger_of_anchor_and_checkpoint() {
        for (checkpoint, expected) in [(150u64, 150u64), (50, 100)] {
            let mut server = mockito::Server::new_async().await;
            let seed = Pubkey::new_unique();
            mock_anchor(&mut server, 100).await;
            let configs = Arc::new(Mutex::new(Vec::new()));
            mock_scripted_sweep(&mut server, &seed, &[], configs.clone(), move |_| expected).await;
            let mock_storage = MockStorage::new();
            mock_storage.set_checkpoint("escrow", checkpoint);
            let storage = Storage::Mock(mock_storage);
            let url = server.url();

            let result = run_no_backfill(&url, &url, &storage, &seed).await;

            assert!(result.is_ok(), "checkpoint {checkpoint}: {result:?}");
            let configs = configs.lock().unwrap();
            assert!(
                configs.iter().all(|c| c["minContextSlot"] == expected),
                "checkpoint {checkpoint}: {configs:?}"
            );
        }
    }

    /// With no backfill the ledger cannot change between reads, so a mismatch stops the boot
    /// on the first reading.
    #[tokio::test]
    async fn no_backfill_does_not_retry_a_mismatch() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 980)]).await;
        let anchor_reads = mock_anchor(&mut server, 100).await;
        mock_channel_supply(&mut server, 0).await;
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        let storage = Storage::Mock(mock_storage);
        let url = server.url();

        let result = run_no_backfill(&url, &url, &storage, &seed).await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::MismatchExceedsThreshold { .. }
                ))
            ),
            "{result:?}"
        );
        let checkpoint_reads = match &storage {
            Storage::Mock(mock) => mock.call_counts.lock().unwrap()["get_committed_checkpoint"],
            _ => unreachable!(),
        };
        // Before and after the custody read, plus the comparison's own: one attempt only.
        assert_eq!(checkpoint_reads, 3);
        let _ = anchor_reads;
    }

    /// The ledger advanced while custody was read, so it already holds liabilities the
    /// reading never saw. Refused with `CustodyBehindLedger`, before any supply read.
    #[tokio::test]
    async fn no_backfill_refuses_a_checkpoint_that_advanced_past_the_snapshot() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_anchor(&mut server, 100).await;
        mock_scripted_sweep(
            &mut server,
            &seed,
            &[(mint.to_string(), 1_000)],
            Arc::default(),
            |_| 150,
        )
        .await;
        mock_all_mints_allowed(&mut server).await;
        let supply = mock_supply_for_mint(&mut server, &mint, 1_000, Some(0)).await;
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1_000, 0)]);
        // Each attempt reads 100 before custody and 200 after it.
        mock_storage.script_checkpoints([100, 200].repeat(3));
        let storage = Storage::Mock(mock_storage);
        let url = server.url();

        let result = run_no_backfill(&url, &url, &storage, &seed).await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::CustodyBehindLedger {
                        snapshot_slot: 150,
                        committed: 200
                    }
                ))
            ),
            "{result:?}"
        );
        supply.assert_async().await;
    }

    /// A channel-supply read for `mint` answered at `slot(call)` with `supply(call)`. Counts reads.
    async fn mock_supply_script(
        server: &mut mockito::Server,
        mint: &Pubkey,
        script: impl Fn(usize) -> (u64, u64) + Send + Sync + 'static,
    ) -> Arc<AtomicUsize> {
        use base64::Engine as _;

        let reads = Arc::new(AtomicUsize::new(0));
        let counter = reads.clone();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex("getAccountInfo".to_string()),
                mockito::Matcher::Regex(mint.to_string()),
            ]))
            .with_status(200)
            .with_body_from_request(move |_| {
                let (supply, slot) = script(counter.fetch_add(1, Ordering::SeqCst));
                let buf = private_channel_core::t22_fixtures::t22_mint(
                    6,
                    &Pubkey::default(),
                    None,
                    Some(&Pubkey::new_unique()),
                    supply,
                );
                let b64 = base64::engine::general_purpose::STANDARD.encode(&buf);
                format!(
                    r#"{{"jsonrpc":"2.0","id":1,"result":{{"context":{{"slot":{slot}}},"value":{{"owner":"{prog}","lamports":1000000,"data":["{b64}","base64"],"executable":false,"rentEpoch":0}}}}}}"#,
                    prog = spl_token_2022::id(),
                )
                .into_bytes()
            })
            .create_async()
            .await;
        reads
    }

    /// Custody 100, real channel supply 200, and a lagging replica still answering a clean
    /// 100. The stale answer can never pass: it stays unread, or the fresh one is a breach.
    #[tokio::test]
    async fn stale_clean_supply_read_cannot_pass_the_invariant() {
        for catches_up in [false, true] {
            let mut escrow = mockito::Server::new_async().await;
            let mut channel = mockito::Server::new_async().await;
            let seed = Pubkey::new_unique();
            let mint = Pubkey::new_unique();
            mock_escrow_sweep(&mut escrow, &seed, &[(mint.to_string(), 100)]).await;
            mock_anchor(&mut channel, 300).await;
            mock_supply_script(&mut channel, &mint, move |call| {
                if catches_up && call > 0 {
                    (200, 300)
                } else {
                    (100, 290)
                }
            })
            .await;
            let mock_storage = MockStorage::new();
            mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 0)]);
            let storage = Storage::Mock(mock_storage);

            let result = run_no_backfill(&escrow.url(), &channel.url(), &storage, &seed).await;

            let expected_breach = matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { count: 1, .. }
                ))
            );
            let expected_unverified = matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyInvariantUnverified { count: 1 }
                ))
            );
            if catches_up {
                assert!(expected_breach, "{result:?}");
            } else {
                assert!(expected_unverified, "{result:?}");
            }
        }
    }

    /// Without a fresh channel block nothing read from the channel proves anything.
    #[tokio::test]
    async fn channel_anchor_unavailable_counts_every_mint_unread() {
        let mut escrow = mockito::Server::new_async().await;
        let mut channel = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut escrow, &seed, &[(mint.to_string(), 100)]).await;
        crate::operator::escrow_sweep::tests::mock_channel_clock(
            &mut channel,
            300,
            vec![300],
            Some(crate::operator::escrow_sweep::CHANNEL_MAX_AGE_SECS + 1),
        )
        .await;
        let supply = mock_supply_for_mint(&mut channel, &mint, 100, Some(0)).await;
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 0)]);
        let storage = Storage::Mock(mock_storage);

        let result = run_no_backfill(&escrow.url(), &channel.url(), &storage, &seed).await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyInvariantUnverified { count: 1 }
                ))
            ),
            "{result:?}"
        );
        supply.assert_async().await;
    }

    /// Re-reads are budgeted per round, so a round late in the confirmation run still gets
    /// to wait out a lagging replica instead of writing every mint off as unread.
    #[tokio::test]
    async fn each_round_gets_a_fresh_reread_budget() {
        let mut escrow = mockito::Server::new_async().await;
        let mut channel = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mints: Vec<Pubkey> = (0..3).map(|_| Pubkey::new_unique()).collect();
        let entries: Vec<(String, u64)> = mints.iter().map(|m| (m.to_string(), 100)).collect();
        mock_escrow_sweep(&mut escrow, &seed, &entries).await;
        mock_anchor(&mut channel, 300).await;
        let mut reads = Vec::new();
        for mint in &mints {
            // Two stale answers, then a fresh breach, in every round.
            reads.push(
                mock_supply_script(&mut channel, mint, |call| {
                    if call % 3 == 2 {
                        (200, 300)
                    } else {
                        (200, 290)
                    }
                })
                .await,
            );
        }
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(
            mints
                .iter()
                .map(|m| make_mint_balance(&m.to_string(), 100, 0))
                .collect(),
        );
        let storage = Storage::Mock(mock_storage);

        let result = run_no_backfill(&escrow.url(), &channel.url(), &storage, &seed).await;

        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { count: 3, .. }
                ))
            ),
            "{result:?}"
        );
        // Three rounds of three reads per mint: the breach is confirmed with nothing written off.
        for r in reads {
            assert_eq!(r.load(Ordering::SeqCst), 9);
        }
    }

    /// The supply check allows the same cushion as the ledger check: the larger of the
    /// absolute threshold and the bps share of custody, and no more.
    #[tokio::test]
    async fn startup_supply_gap_within_bps_tolerance_passes_but_past_it_halts() {
        let custody = 1_000;
        // 100 bps of 1,000 custody allows 10 units: a 5-unit gap is within it, 11 is not.
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            reconciliation_tolerance_bps: 100,
        };
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), custody)]).await;
        mock_channel_supply(&mut server, custody + 5).await;

        // A balanced ledger, so the supply check is the only thing that can fail.
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), custody, 0)]);
        let storage = Storage::Mock(mock_storage);

        let url = server.url();
        let result = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "a supply gap within the bps tolerance must not stop startup: {result:?}"
        );

        // One unit past the allowance, so a tolerance computed too large shows here.
        let mut breach_server = mockito::Server::new_async().await;
        let breach_mint = Pubkey::new_unique();
        mock_escrow_sweep(
            &mut breach_server,
            &seed,
            &[(breach_mint.to_string(), custody)],
        )
        .await;
        mock_channel_supply(&mut breach_server, custody + 11).await;
        let breach_storage = MockStorage::new();
        breach_storage.set_mint_balances(vec![make_mint_balance(
            &breach_mint.to_string(),
            custody,
            0,
        )]);
        let breach_storage = Storage::Mock(breach_storage);
        let breach_url = breach_server.url();
        let breach = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &breach_storage,
            &breach_url,
            Some(&breach_url),
            &seed,
            None,
        )
        .await;
        assert!(
            matches!(
                breach,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::SupplyExceedsCustody { .. }
                ))
            ),
            "a supply gap past the bps tolerance must still halt: {breach:?}"
        );
    }

    /// A manual run compares nothing until the escrow ledger reaches the custody slot, so
    /// status never stands in for a release the indexer has not recorded.
    #[tokio::test]
    async fn manual_reconciliation_refuses_a_ledger_behind_custody() {
        // mock_escrow_sweep answers at this slot.
        let snapshot_slot = 100;
        for checkpoint in [None, Some(snapshot_slot - 10)] {
            let mut server = mockito::Server::new_async().await;
            let seed = Pubkey::new_unique();
            let mint = Pubkey::new_unique();
            mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 980)]).await;

            let mock_storage = MockStorage::new();
            mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
            if let Some(slot) = checkpoint {
                mock_storage.set_checkpoint(&program_key(ProgramType::Escrow), slot);
            }
            let storage = Arc::new(Storage::Mock(mock_storage.clone()));

            let url = server.url();
            let result = run_manual_reconciliation(
                &ReconciliationConfig::default(),
                &storage,
                &url,
                Some(&url),
                &seed,
                None,
            )
            .await;
            match result {
                Err(IndexerError::Reconciliation(
                    ReconciliationError::LedgerCoverageIncomplete {
                        snapshot_slot: reported,
                    },
                )) => assert_eq!(reported, snapshot_slot),
                other => panic!("checkpoint {checkpoint:?} must be incomplete coverage: {other:?}"),
            }
            assert_eq!(
                mock_storage.calls("get_mint_balances_for_reconciliation"),
                0
            );
            assert_eq!(
                mock_storage.calls("get_mint_balances_for_unpinned_reconciliation"),
                0
            );
        }
    }

    /// Once the ledger covers the custody slot, a manual run judges the pinned ledger.
    #[tokio::test]
    async fn manual_reconciliation_judges_the_pinned_ledger_once_covered() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        // Custody 980 against a ledger of 1000, past a threshold of 10.
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 980)]).await;
        mock_channel_supply(&mut server, 980).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        // mock_escrow_sweep answers at slot 100.
        mock_storage.set_checkpoint(&program_key(ProgramType::Escrow), 100);
        let storage = Arc::new(Storage::Mock(mock_storage.clone()));

        let config = ReconciliationConfig {
            mismatch_threshold_raw: 10,
            ..Default::default()
        };
        let url = server.url();
        let result =
            run_manual_reconciliation(&config, &storage, &url, Some(&url), &seed, None).await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(
                    ReconciliationError::MismatchExceedsThreshold { .. }
                ))
            ),
            "a covered ledger must be compared: {result:?}"
        );
        assert_eq!(
            mock_storage.calls("get_mint_balances_for_unpinned_reconciliation"),
            0
        );
    }

    /// A checkpoint that cannot be read proves nothing about coverage, so the run stops as
    /// an error before any ledger read.
    #[tokio::test]
    async fn manual_reconciliation_stops_on_an_unreadable_checkpoint() {
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), 980)]).await;

        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 1000, 0)]);
        mock_storage.set_should_fail("get_committed_checkpoint", true);
        let storage = Arc::new(Storage::Mock(mock_storage.clone()));

        let url = server.url();
        let result = run_manual_reconciliation(
            &ReconciliationConfig::default(),
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;
        assert!(
            matches!(
                result,
                Err(IndexerError::Reconciliation(ReconciliationError::Storage(
                    _
                )))
            ),
            "an unreadable checkpoint must stop the run: {result:?}"
        );
        assert_eq!(
            mock_storage.calls("get_mint_balances_for_reconciliation"),
            0
        );
        assert_eq!(
            mock_storage.calls("get_mint_balances_for_unpinned_reconciliation"),
            0
        );
    }

    /// A resync that deleted rows and died no longer holds the live-state lock, so its
    /// marker is what stops a manual run from judging the half-rebuilt ledger.
    #[tokio::test]
    async fn manual_reconciliation_stops_on_an_unfinished_resync() {
        let custody = 980;
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_escrow_sweep(&mut server, &seed, &[(mint.to_string(), custody)]).await;
        mock_channel_supply(&mut server, custody).await;

        // The ledger matches custody, so a run that ignored the marker would pass.
        let mock_storage = MockStorage::new();
        mock_storage.set_mint_balances(vec![make_mint_balance(&mint.to_string(), custody, 0)]);
        // mock_escrow_sweep answers at slot 100.
        mock_storage.set_checkpoint(&program_key(ProgramType::Escrow), 100);
        let resyncing = program_key(ProgramType::Withdraw);
        *mock_storage.unfinished_resync.lock().unwrap() = Some(resyncing.clone());
        let storage = Arc::new(Storage::Mock(mock_storage.clone()));

        let url = server.url();
        let result = run_manual_reconciliation(
            &ReconciliationConfig::default(),
            &storage,
            &url,
            Some(&url),
            &seed,
            None,
        )
        .await;
        match result {
            Err(IndexerError::Storage(StorageError::UnfinishedResync { program })) => {
                assert_eq!(program, resyncing)
            }
            other => panic!("an unfinished resync must stop the run: {other:?}"),
        }
        assert_eq!(
            mock_storage.calls("get_mint_balances_for_reconciliation"),
            0
        );
    }

    // =========================================================================
    // confidential custody at startup and in a manual run
    // =========================================================================

    /// Sweep with one configured Token-2022 escrow ATA holding `public` plus `balances`, and
    /// one SPL Token ATA per `spl_entries`.
    async fn mock_confidential_sweep(
        server: &mut mockito::Server,
        instance: &Pubkey,
        mint: &Pubkey,
        public: u64,
        balances: &crate::operator::escrow_sweep::ConfidentialBalances,
        spl_entries: &[(String, u64)],
    ) {
        use crate::operator::escrow_sweep::tests::{
            account_with_confidential, keyed_token2022_account,
        };
        let body = |value: String| {
            format!(
                r#"{{"jsonrpc":"2.0","result":{{"context":{{"slot":100}},"value":[{value}]}},"id":1}}"#
            )
        };
        let spl_accounts: Vec<String> = spl_entries
            .iter()
            .map(|(mint, amount)| token_account_entry(instance, mint, *amount))
            .collect();
        mock_anchor(server, 100).await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(spl_token::id().to_string()))
            .with_status(200)
            .with_body(body(spl_accounts.join(",")))
            .create_async()
            .await;
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::Regex(spl_token_2022::id().to_string()))
            .with_status(200)
            .with_body(body(keyed_token2022_account(
                *instance,
                *mint,
                &account_with_confidential(*mint, public, balances),
            )))
            .create_async()
            .await;
        mock_all_mints_allowed(server).await;
    }

    /// Storage whose ledger owes `liability` for `mint`, poisoned when asked.
    fn confidential_storage(mint: &Pubkey, liability: u64, poisoned: bool) -> MockStorage {
        use crate::storage::common::models::{DbTransactionBuilder, TransactionType};
        let mock = MockStorage::new();
        mock.set_mint_balances(vec![make_mint_balance(&mint.to_string(), liability, 0)]);
        mock.set_checkpoint(&program_key(ProgramType::Escrow), 100);
        if poisoned {
            mock.pending_transactions.lock().unwrap().push(
                DbTransactionBuilder::new("s".into(), 1, mint.to_string(), 0)
                    .initiator("user".into())
                    .recipient("user".into())
                    .transaction_type(TransactionType::Deposit)
                    .confidential(true)
                    .undecrypted(vec![1])
                    .build(),
            );
        }
        mock
    }

    /// Startup and manual verdicts for one configured mint, with supply equal to `liability`.
    async fn confidential_verdicts(
        balances: &crate::operator::escrow_sweep::ConfidentialBalances,
        liability: u64,
        poisoned: bool,
    ) -> (Result<(), IndexerError>, Result<(), IndexerError>) {
        let keys = private_channel_confidential::test_support::keys();
        let mut server = mockito::Server::new_async().await;
        let seed = Pubkey::new_unique();
        let mint = Pubkey::new_unique();
        mock_confidential_sweep(&mut server, &seed, &mint, 900, balances, &[]).await;
        mock_channel_supply(&mut server, liability).await;
        let config = ReconciliationConfig {
            mismatch_threshold_raw: 0,
            ..Default::default()
        };
        let url = server.url();
        let startup = run_startup_reconciliation(
            &config,
            ProgramType::Escrow,
            &Storage::Mock(confidential_storage(&mint, liability, poisoned)),
            &url,
            Some(&url),
            &seed,
            Some(&keys),
        )
        .await;
        let manual = run_manual_reconciliation(
            &config,
            &Arc::new(Storage::Mock(confidential_storage(
                &mint, liability, poisoned,
            ))),
            &url,
            Some(&url),
            &seed,
            Some(&keys),
        )
        .await;
        (startup, manual)
    }

    /// A verified account counts public + pending + available on both paths: exact custody
    /// passes, and a ledger one unit above it is a shortfall.
    #[tokio::test]
    async fn startup_and_manual_count_verified_confidential_custody() {
        use crate::operator::confidential_custody::tests::{healthy, HEALTHY_CONFIDENTIAL};
        let keys = private_channel_confidential::test_support::keys();
        let exact = 900 + HEALTHY_CONFIDENTIAL;
        let (startup, manual) = confidential_verdicts(&healthy(&keys), exact, false).await;
        assert!(startup.is_ok(), "{startup:?}");
        assert!(manual.is_ok(), "{manual:?}");

        let (startup, manual) = confidential_verdicts(&healthy(&keys), exact + 1, false).await;
        for result in [startup, manual] {
            assert!(
                matches!(
                    result,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::MismatchExceedsThreshold { .. }
                            | ReconciliationError::SupplyExceedsCustody { .. }
                    ))
                ),
                "{result:?}"
            );
        }
    }

    /// A stale AES copy and a poisoned mint are held on both paths. Startup passes without the
    /// lagging mint, which may need the live indexer to clear, and refuses the poisoned one; a
    /// manual run reports both by reason.
    #[tokio::test]
    async fn startup_and_manual_hold_a_lagging_or_poisoned_mint() {
        use crate::operator::confidential_custody::tests::{healthy, stale_aes_unreadable_gap};
        let keys = private_channel_confidential::test_support::keys();
        for (balances, poisoned, reason) in [
            (stale_aes_unreadable_gap(&keys), false, "stale_aes"),
            (healthy(&keys), true, "poisoned"),
        ] {
            // The ledger is far above custody: compared, it would block.
            let (startup, manual) = confidential_verdicts(&balances, 10_000_000, poisoned).await;
            if poisoned {
                assert!(
                    matches!(
                        &startup,
                        Err(IndexerError::Reconciliation(
                            ReconciliationError::ConfidentialCustodyHeld { mints }
                        )) if mints.contains(reason)
                    ),
                    "{reason}: {startup:?}"
                );
            } else {
                assert!(startup.is_ok(), "{reason}: {startup:?}");
            }
            assert!(
                matches!(
                    &manual,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::ConfidentialCustodyHeld { mints }
                    )) if mints.contains(reason)
                ),
                "{reason}: {manual:?}"
            );
        }
    }

    /// A manual run or a startup against one mocked server.
    async fn confidential_run(
        manual: bool,
        storage: &Arc<Storage>,
        url: &str,
        seed: &Pubkey,
    ) -> Result<(), IndexerError> {
        let keys = private_channel_confidential::test_support::keys();
        let config = ReconciliationConfig::default();
        if manual {
            run_manual_reconciliation(&config, storage, url, Some(url), seed, Some(&keys)).await
        } else {
            let escrow = ProgramType::Escrow;
            run_startup_reconciliation(&config, escrow, storage, url, Some(url), seed, Some(&keys))
                .await
        }
    }

    /// A negative total takes only the ledger to see, so a hold must not hide it, even when the
    /// held mint is the only one. The mint is also unchecked, since its custody is unknown.
    #[tokio::test]
    async fn a_lagging_held_mint_with_a_negative_total_is_refused() {
        use crate::operator::confidential_custody::tests::stale_aes_unreadable_gap;
        let keys = private_channel_confidential::test_support::keys();
        let balances = stale_aes_unreadable_gap(&keys);
        let (seed, held_mint) = (Pubkey::new_unique(), Pubkey::new_unique());
        let healthy_mint = (Pubkey::new_unique().to_string(), 900);
        for others in [vec![], vec![healthy_mint]] {
            let mut server = mockito::Server::new_async().await;
            mock_confidential_sweep(&mut server, &seed, &held_mint, 900, &balances, &others).await;
            mock_channel_supply(&mut server, 0).await;
            for manual in [false, true] {
                let mock = MockStorage::new();
                let mut ledger = vec![make_mint_balance(&held_mint.to_string(), 100, 150)];
                ledger.extend(
                    others
                        .iter()
                        .map(|(mint, amount)| make_mint_balance(mint, *amount, 0)),
                );
                mock.set_mint_balances(ledger);
                mock.set_checkpoint(&program_key(ProgramType::Escrow), 100);
                let storage = Arc::new(Storage::Mock(mock));

                let result = confidential_run(manual, &storage, &server.url(), &seed).await;
                let (overdrawn, unchecked, short) = overdrawn_refusal(result);
                assert_eq!(overdrawn, format!("{held_mint} (net -50)"));
                assert_eq!(unchecked, format!("{held_mint} (stale_aes)"));
                assert_eq!(short, "none");
                let halt = storage.is_reconciliation_halted().await.unwrap();
                assert_eq!(halt.is_none(), manual, "manual {manual}: {halt:?}");
            }
        }
    }

    /// Behind the snapshot, only the second ledger read counts completed withdrawals, so a lone
    /// held mint can turn negative there after a first read that looked fine.
    #[tokio::test]
    async fn a_held_mint_negative_only_on_the_second_ledger_read_is_refused() {
        use crate::operator::confidential_custody::tests::stale_aes_unreadable_gap;
        let keys = private_channel_confidential::test_support::keys();
        let balances = stale_aes_unreadable_gap(&keys);
        let (seed, held_mint) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut server = mockito::Server::new_async().await;
        mock_confidential_sweep(&mut server, &seed, &held_mint, 900, &balances, &[]).await;
        let mock = MockStorage::new();
        mock.set_mint_balances(vec![make_mint_balance(&held_mint.to_string(), 100, 0)]);
        mock.set_unpinned_mint_balances(vec![make_mint_balance(&held_mint.to_string(), 100, 150)]);
        // mock_confidential_sweep answers at slot 100.
        mock.set_checkpoint(&program_key(ProgramType::Escrow), 99);
        let storage = Arc::new(Storage::Mock(mock));

        let result = confidential_run(false, &storage, &server.url(), &seed).await;
        let (overdrawn, _, _) = overdrawn_refusal(result);
        assert_eq!(overdrawn, format!("{held_mint} (net -50)"));
    }

    /// Unreadable confidential custody is the error returned, but it must not hide a negative
    /// total, on that mint or another. The unreadable mint is named as unchecked, never short.
    #[tokio::test]
    async fn a_negative_total_sets_the_halt_when_confidential_custody_mismatches() {
        use crate::operator::confidential_custody::tests::mismatched;
        let keys = private_channel_confidential::test_support::keys();
        let (seed, mismatched_mint, other_mint) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let mut server = mockito::Server::new_async().await;
        mock_confidential_sweep(
            &mut server,
            &seed,
            &mismatched_mint,
            900,
            &mismatched(&keys),
            &[(other_mint.to_string(), 900)],
        )
        .await;
        mock_channel_supply(&mut server, 0).await;

        let far_above_custody = 10_000_000;
        for (negative_mint, solvent_mint, solvent_deposits) in [
            (mismatched_mint, other_mint, 900),
            (other_mint, mismatched_mint, far_above_custody),
        ] {
            for manual in [false, true] {
                let mock = MockStorage::new();
                mock.set_mint_balances(vec![
                    make_mint_balance(&negative_mint.to_string(), 100, 150),
                    make_mint_balance(&solvent_mint.to_string(), solvent_deposits, 0),
                ]);
                // mock_confidential_sweep answers at slot 100.
                mock.set_checkpoint(&program_key(ProgramType::Escrow), 100);
                let storage = Arc::new(Storage::Mock(mock));

                let result = confidential_run(manual, &storage, &server.url(), &seed).await;
                assert!(
                    matches!(
                        &result,
                        Err(IndexerError::Reconciliation(
                            ReconciliationError::ConfidentialCustodyUnreadable { mint, .. }
                        )) if *mint == mismatched_mint.to_string()
                    ),
                    "manual {manual}: {result:?}"
                );
                let halt = storage.is_reconciliation_halted().await.unwrap();
                if manual {
                    assert!(halt.is_none(), "{halt:?}");
                    continue;
                }
                let reason = halt.expect("halt set").reason;
                for named in [
                    format!("deposited for {negative_mint} (net -50),"),
                    format!("not checked: {mismatched_mint} (custody mismatch);"),
                    "short of custody: none;".to_string(),
                ] {
                    assert!(reason.contains(&named), "{named} not in {reason}");
                }
            }
        }
    }

    /// Of the held rows, only a lagging mint's negative total can be judged.
    #[test]
    fn only_a_lagging_held_mints_negative_total_is_judgeable() {
        let mint = Pubkey::new_unique();
        for (hold, withdrawn, kept) in [
            (ConfidentialHold::StaleAes, 150, true),
            (ConfidentialHold::PendingTooLarge, 150, true),
            (ConfidentialHold::Poisoned, 150, false),
            (ConfidentialHold::StaleAes, 100, false),
            (ConfidentialHold::PendingTooLarge, 50, false),
        ] {
            let row = make_mint_balance(&mint.to_string(), 100, withdrawn);
            let rows = judgeable_rows(vec![row], &[(mint, hold)], &[]);
            assert_eq!(rows.len() == 1, kept, "{hold:?} withdrawn {withdrawn}");
        }
    }

    /// An undecrypted deposit is stored as 0, so a poisoned mint can look overdrawn with no row
    /// missing. It keeps its own refusal, which names the right repair, and sets no halt.
    #[tokio::test]
    async fn a_poisoned_mint_is_not_judged_overdrawn() {
        use crate::operator::confidential_custody::tests::healthy;
        let keys = private_channel_confidential::test_support::keys();
        let (seed, mint) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut server = mockito::Server::new_async().await;
        mock_confidential_sweep(&mut server, &seed, &mint, 900, &healthy(&keys), &[]).await;
        for manual in [false, true] {
            let mock = confidential_storage(&mint, 0, true);
            mock.set_mint_balances(vec![make_mint_balance(&mint.to_string(), 100, 150)]);
            let storage = Arc::new(Storage::Mock(mock));

            let result = confidential_run(manual, &storage, &server.url(), &seed).await;
            assert!(
                matches!(
                    &result,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::ConfidentialCustodyHeld { mints }
                    )) if mints.contains("poisoned")
                ),
                "manual {manual}: {result:?}"
            );
            assert!(storage.is_reconciliation_halted().await.unwrap().is_none());
        }
    }

    /// No custody can cover a total above u64::MAX, so it always refuses. It must not hide a
    /// negative total on another mint, which is reported first and sets the halt at startup.
    #[tokio::test]
    async fn a_total_above_the_u64_limit_does_not_hide_a_negative_one() {
        let (seed, over_limit_mint, overdrawn_mint) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let over_limit_net = BigDecimal::from(u64::MAX) + BigDecimal::from(1);
        let mut over_limit = make_mint_balance(&over_limit_mint.to_string(), 0, 0);
        over_limit.total_deposits = over_limit_net.clone();
        let overdrawn = make_mint_balance(&overdrawn_mint.to_string(), 100, 150);
        let mut server = mockito::Server::new_async().await;
        mock_escrow_sweep(&mut server, &seed, &[(over_limit_mint.to_string(), 900)]).await;
        mock_channel_supply(&mut server, 0).await;

        for manual in [false, true] {
            let mock = MockStorage::new();
            mock.set_checkpoint(&program_key(ProgramType::Escrow), 100);
            let storage = Arc::new(Storage::Mock(mock.clone()));

            mock.set_mint_balances(vec![over_limit.clone()]);
            let alone = confidential_run(manual, &storage, &server.url(), &seed).await;
            assert!(
                matches!(
                    &alone,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::DbBalanceOverflow { mint, net }
                    )) if *mint == over_limit_mint.to_string() && *net == over_limit_net.to_string()
                ),
                "manual {manual}: {alone:?}"
            );
            assert!(storage.is_reconciliation_halted().await.unwrap().is_none());

            mock.set_mint_balances(vec![over_limit.clone(), overdrawn.clone()]);
            let both = confidential_run(manual, &storage, &server.url(), &seed).await;
            let (negative, unchecked, short) = overdrawn_refusal(both);
            assert_eq!(negative, format!("{overdrawn_mint} (net -50)"));
            assert_eq!(unchecked, "none");
            assert_eq!(
                short,
                format!("{over_limit_mint} (net {over_limit_net}, above the u64 limit)")
            );
            let halt = storage.is_reconciliation_halted().await.unwrap();
            assert_eq!(halt.is_none(), manual, "manual {manual}: {halt:?}");
        }
    }

    /// The refusal stops at the overdrawn ledger, so it names the mints it hides: one that was
    /// never checked and one short of custody. Only startup halts; a manual run is read-only.
    #[tokio::test]
    async fn an_overdrawn_refusal_names_the_held_and_short_mints_it_hides() {
        use crate::operator::confidential_custody::tests::stale_aes_unreadable_gap;
        let keys = private_channel_confidential::test_support::keys();
        let (overdrawn_mint, held_mint, short_mint) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let seed = Pubkey::new_unique();
        let mut server = mockito::Server::new_async().await;
        mock_confidential_sweep(
            &mut server,
            &seed,
            &held_mint,
            900,
            &stale_aes_unreadable_gap(&keys),
            &[(short_mint.to_string(), 900)],
        )
        .await;
        mock_channel_supply(&mut server, 0).await;
        let url = server.url();
        let config = ReconciliationConfig::default();

        for manual in [false, true] {
            let mock_storage = MockStorage::new();
            mock_storage.set_mint_balances(vec![
                make_mint_balance(&overdrawn_mint.to_string(), 100, 150),
                make_mint_balance(&held_mint.to_string(), 5000, 0),
                make_mint_balance(&short_mint.to_string(), 1000, 0),
            ]);
            mock_storage.set_checkpoint(&program_key(ProgramType::Escrow), 100);
            let storage = Arc::new(Storage::Mock(mock_storage));
            let result = if manual {
                run_manual_reconciliation(&config, &storage, &url, Some(&url), &seed, Some(&keys))
                    .await
            } else {
                run_startup_reconciliation(
                    &config,
                    ProgramType::Escrow,
                    &storage,
                    &url,
                    Some(&url),
                    &seed,
                    Some(&keys),
                )
                .await
            };

            let (overdrawn, unchecked, short) = overdrawn_refusal(result);
            assert_eq!(overdrawn, format!("{overdrawn_mint} (net -50)"));
            assert_eq!(unchecked, format!("{held_mint} (stale_aes)"));
            assert_eq!(short, format!("{short_mint} (short by 100)"));
            let halt = storage.is_reconciliation_halted().await.unwrap();
            assert_eq!(halt.is_none(), manual, "manual {manual}: {halt:?}");
        }
    }

    /// A mint under a foreign key is compared on its public balance on both paths: exact
    /// passes, a ledger above the public balance is a shortfall.
    #[tokio::test]
    async fn startup_and_manual_reconcile_a_foreign_key_mint_on_its_public_balance() {
        use crate::operator::confidential_custody::tests::healthy;
        let keys = private_channel_confidential::test_support::keys();
        let mut foreign = healthy(&keys);
        foreign.elgamal_pubkey = private_channel_confidential::test_support::other_keys().pubkey();
        let (startup, manual) = confidential_verdicts(&foreign, 900, false).await;
        assert!(startup.is_ok(), "{startup:?}");
        assert!(manual.is_ok(), "{manual:?}");

        let (startup, manual) = confidential_verdicts(&foreign, 901, false).await;
        for result in [startup, manual] {
            assert!(
                matches!(
                    result,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::MismatchExceedsThreshold { .. }
                            | ReconciliationError::SupplyExceedsCustody { .. }
                    ))
                ),
                "{result:?}"
            );
        }
    }

    /// An AES copy that does not open with matching counters stops both paths.
    #[tokio::test]
    async fn startup_and_manual_stop_on_a_confidential_mismatch() {
        use crate::operator::confidential_custody::tests::mismatched;
        let keys = private_channel_confidential::test_support::keys();
        let (startup, manual) = confidential_verdicts(&mismatched(&keys), 900, false).await;
        for result in [startup, manual] {
            assert!(
                matches!(
                    result,
                    Err(IndexerError::Reconciliation(
                        ReconciliationError::ConfidentialCustodyUnreadable { .. }
                    ))
                ),
                "{result:?}"
            );
        }
    }
}
