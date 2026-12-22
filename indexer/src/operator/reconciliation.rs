//! Escrow balance reconciliation module
//!
//! Per mint, freezes the pipelines after `HALT_CONFIRM_TICKS` finalized breaches of either invariant:
//! channel supply within custody plus the in-flight envelope (over-issuance), or ledger liabilities
//! at the custody slot within custody (a drain that unminted deposits hide from the supply check).

use crate::config::{OperatorConfig, ProgramType};
use crate::error::OperatorError;
use crate::indexer::checkpoint::program_key;
use crate::metrics::{
    OPERATOR_RECONCILIATION_ENVELOPE_ADJUSTMENT, OPERATOR_RECONCILIATION_INPUT_DARK_TICKS,
    OPERATOR_RECONCILIATION_LIABILITY_DARK_TICKS, OPERATOR_RECONCILIATION_LIABILITY_SHORTFALL,
    OPERATOR_RECONCILIATION_LIABILITY_UNKNOWN,
};
use crate::operator::confidential_custody::{
    publish_hold_age, resolve_custody, ConfidentialHold, ResolvedCustody,
};
use crate::operator::escrow_sweep::{
    allowed_mint_token_programs, channel_anchor, fetch_escrow_custody, fetch_fresh_channel_supply,
    EscrowCustody, SUPPLY_REREAD_BUDGET,
};
use crate::operator::solvency_fence::{FenceState, SolvencyFence};
use crate::operator::RpcClientWithRetry;
use crate::storage::common::amount::{net_to_u64, NetBalance};
use crate::storage::common::models::MintDbBalance;
use crate::storage::Storage;
use private_channel_confidential::Keys;
use private_channel_core::webhook::{WebhookClient, WebhookRetryConfig};
use private_channel_metrics::{HealthState, MetricLabel};
use solana_sdk::pubkey::Pubkey;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

const WEBHOOK_MAX_ATTEMPTS: u32 = 3;
const WEBHOOK_BASE_DELAY: Duration = Duration::from_millis(500);
const WEBHOOK_MAX_DELAY: Duration = Duration::from_secs(5);
const WEBHOOK_TIMEOUT: Duration = Duration::from_secs(10);

/// Masked-breach alerts waiting for the webhook; past this one is dropped, its log line already written.
const MASKED_ALERT_QUEUE_CAPACITY: usize = 64;

/// Consecutive beyond-envelope, insolvency-direction ticks required before the
/// pipelines are frozen. Each tick is a fresh finalized read, so a one-off
/// corrupt RPC read cannot halt while a persistent shortfall always will.
const HALT_CONFIRM_TICKS: u32 = 3;

/// Tries at writing the halt flag within one tick; the guard stays down until one lands.
const HALT_WRITE_ATTEMPTS: u32 = 3;

/// Consecutive ticks with a required input unreadable before the pipelines are frozen.
const INPUT_DARK_HALT_TICKS: u32 = 3;

/// Longest a tick waits for the escrow indexer's checkpoint to reach the custody slot.
#[cfg(not(test))]
const LEDGER_CATCHUP_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(test)]
const LEDGER_CATCHUP_TIMEOUT: Duration = Duration::from_millis(500);

/// Consecutive unpinnable ticks before the dark liability arm is alerted on, and the
/// cadence it re-alerts at afterwards. A frozen checkpoint keeps the arm off indefinitely,
/// so this has to keep firing rather than notify once.
const LIABILITY_DARK_ALERT_TICKS: u32 = 3;

/// Consecutive ticks the liability check may skip on a lagging escrow checkpoint before the
/// lag counts as a missing input, so a long stall ends in the inputs-dark halt.
const LIABILITY_LAG_GRACE_TICKS: u32 = 2 * LIABILITY_DARK_ALERT_TICKS;

/// How soon a closed fence is probed again. A probe re-runs the check without counting it,
/// so a blip on the first tick costs seconds, not a whole interval.
#[cfg(not(test))]
const FENCE_PROBE_INTERVAL: Duration = Duration::from_secs(15);
#[cfg(test)]
const FENCE_PROBE_INTERVAL: Duration = Duration::from_millis(200);

/// How soon an insolvency flag that missed its tick is written again. The withdraw operator
/// has no fence of its own and stops only on that row.
#[cfg(not(test))]
const HALT_RETRY_INTERVAL: Duration = Duration::from_secs(5);
#[cfg(test)]
const HALT_RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// Checkpoint poll interval while waiting for the ledger to cover the custody slot.
#[cfg(not(test))]
const LEDGER_CATCHUP_POLL_MS: u64 = 500;
#[cfg(test)]
const LEDGER_CATCHUP_POLL_MS: u64 = 5;

/// Per-mint consecutive breach counts, one map per invariant.
/// Two maps so an unknown or clean reading of one invariant never resets the other's evidence.
#[derive(Debug, Default, Clone)]
struct BreachCounters {
    supply: HashMap<Pubkey, u32>,
    liability: HashMap<Pubkey, u32>,
    /// The current incident paged its outage, so a failing write never re-pages it.
    announced_outage: bool,
    /// Mints the current incident paged an insolvency for; each distinct shortfall pages once.
    announced_mints: HashSet<Pubkey>,
    /// An insolvency halt is in force; only that suppresses a new breach trip.
    insolvency_halted: bool,
    /// Reason of a confirmed insolvency whose flag has not landed; retried between ticks.
    unwritten_halt: Option<String>,
    /// The mints the last check with a caught-up ledger found with more withdrawn than
    /// deposited, worded as a halt reason.
    overdrawn_ledger: Option<String>,
    /// When each configured mint's current alert-only hold began, and its reason, for the age alert.
    held_since: HashMap<Pubkey, (&'static str, tokio::time::Instant)>,
}

/// Why the pipelines are frozen. An insolvency outranks an outage and is never replaced by one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HaltKind {
    /// Reconciliation inputs were unreadable; nothing is proven wrong.
    Outage,
    /// A breach was confirmed; active withdrawals need a human.
    Insolvency,
}

impl BreachCounters {
    /// End the incident's paging, so the next one pages again.
    fn clear_announced(&mut self) {
        self.announced_outage = false;
        self.announced_mints.clear();
    }

    /// Whether any mint has reached the breach count that trips a halt.
    fn any_confirmed(&self) -> bool {
        self.supply
            .values()
            .chain(self.liability.values())
            .any(|&count| count >= HALT_CONFIRM_TICKS)
    }
}

/// Runs periodic escrow balance reconciliation checks
///
/// Each tick reads escrow custody, channel supply and the ledger per mint, then halts
/// (durable flag + quarantine + forced-unhealthy + webhook) when either invariant breaches
/// for `HALT_CONFIRM_TICKS` consecutive ticks. Reads never mutate state outside the halt path.
#[allow(clippy::too_many_arguments)]
pub async fn run_reconciliation(
    storage: Arc<Storage>,
    config: OperatorConfig,
    rpc_client: Arc<RpcClientWithRetry>,
    channel_rpc: Arc<RpcClientWithRetry>,
    escrow_instance_id: Pubkey,
    confidential_keys: Option<Arc<Keys>>,
    health: Option<Arc<HealthState>>,
    cancellation_token: CancellationToken,
    fence: SolvencyFence,
) -> Result<(), OperatorError> {
    info!("Starting reconciliation");
    info!(
        "Reconciliation interval: {:?}",
        config.reconciliation_interval
    );
    info!(
        "Tolerance threshold: {} basis points",
        config.reconciliation_tolerance_bps
    );

    let webhook_client = WebhookClient::new(
        WEBHOOK_TIMEOUT,
        WebhookRetryConfig::new(WEBHOOK_MAX_ATTEMPTS, WEBHOOK_BASE_DELAY, WEBHOOK_MAX_DELAY),
    )
    .map_err(|e| OperatorError::WebhookError(format!("Failed to create HTTP client: {}", e)))?;
    let masked_alerts = MaskedAlerts::spawn(
        config.reconciliation_webhook_url.clone(),
        webhook_client.clone(),
    );

    // Orphan-mint dedup state
    let mut previously_alerted_orphans: Option<HashSet<i64>> = None;

    // A read-erroring tick returns early and leaves these untouched, so they hold rather than reset.
    let mut breach_counters = BreachCounters::default();

    // Consecutive ticks the liability arm could not be pinned for. Held across ticks so a
    // silently dark arm is alertable rather than just repeatedly warned about.
    let mut liability_dark_ticks: u32 = 0;
    let mut input_dark_ticks: u32 = 0;

    // Seed the set-once guard from the durable flag so a restart into an active
    // halt does not re-quarantine or re-webhook; it stays frozen until cleared.
    // A failed read seeds "not halted"; the flag write itself never lets an outage replace an insolvency.
    let seeded = storage.is_reconciliation_halted().await.ok().flatten();
    let mut halted = seeded.is_some();
    breach_counters.insolvency_halted = seeded.is_some_and(|flag| flag.insolvency);

    // Counted ticks keep the configured cadence; a closed fence is probed in between. A probe
    // pages nothing and counts nothing, so it is held back whenever one more tick could
    // cross a threshold, leaving every halt and alert to a counted tick. An unwritten insolvency
    // flag is retried on every wake, and an early wake for it does nothing else.
    let quiet_alerts = MaskedAlerts::default();
    let mut next_counted = tokio::time::Instant::now();
    loop {
        // Check for cancellation
        if cancellation_token.is_cancelled() {
            info!("Reconciliation received cancellation signal, stopping...");
            break;
        }
        let probe = tokio::time::Instant::now() < next_counted;
        if !probe {
            next_counted = tokio::time::Instant::now() + config.reconciliation_interval;
        }

        // Retried before the check, since a tick that cannot read its inputs cannot re-trip.
        let retry_wake = probe && breach_counters.unwritten_halt.is_some();
        if breach_counters.unwritten_halt.is_some() {
            retry_unwritten_halt(&storage, &health, &mut breach_counters, &mut halted).await;
        }
        if !retry_wake {
            match perform_reconciliation_check(
                &storage,
                &config,
                &rpc_client,
                &channel_rpc,
                escrow_instance_id,
                confidential_keys.as_deref(),
                &webhook_client,
                if probe { &quiet_alerts } else { &masked_alerts },
                &health,
                &mut previously_alerted_orphans,
                &mut breach_counters,
                &mut halted,
                &mut liability_dark_ticks,
                &mut input_dark_ticks,
                &cancellation_token,
                &fence,
                probe,
            )
            .await
            {
                Ok(_) => {
                    // Reconciliation check completed successfully
                }
                Err(e) => {
                    warn!("Failed to perform reconciliation check: {}", e);
                }
            }
        }

        let can_probe = fence.state() == FenceState::Closed
            && one_more_tick_is_safe(&breach_counters, liability_dark_ticks, input_dark_ticks);
        let next_tick = if can_probe {
            next_counted.min(tokio::time::Instant::now() + FENCE_PROBE_INTERVAL)
        } else if breach_counters.unwritten_halt.is_some() {
            next_counted.min(tokio::time::Instant::now() + HALT_RETRY_INTERVAL)
        } else {
            next_counted
        };
        // Sleep between checks, but break immediately when cancellation is signaled.
        tokio::select! {
            _ = tokio::time::sleep_until(next_tick) => {},
            _ = cancellation_token.cancelled() => {
                info!("Reconciliation received cancellation signal during sleep, stopping...");
                break;
            }
        }
    }

    info!("Reconciliation stopped gracefully");
    Ok(())
}

/// Whether an extra tick can reach no halt, trip or alert threshold from these counters.
fn one_more_tick_is_safe(
    breach_counters: &BreachCounters,
    liability_dark_ticks: u32,
    input_dark_ticks: u32,
) -> bool {
    let streak = breach_counters
        .supply
        .values()
        .chain(breach_counters.liability.values())
        .copied()
        .max()
        .unwrap_or(0);
    streak + 1 < HALT_CONFIRM_TICKS
        && input_dark_ticks + 1 < INPUT_DARK_HALT_TICKS
        && liability_dark_ticks + 1 < LIABILITY_DARK_ALERT_TICKS
}

/// A per-mint proven insolvency: channel supply exceeds escrow custody by more
/// than the in-flight envelope plus tolerance. `supply_gap` feeds the halt
/// reason string and the webhook payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsolvencyBreach {
    pub supply_gap: u64,
    pub envelope: u64,
    pub tolerance: u64,
}

/// Decide whether one mint's supply exceeds custody beyond the in-flight
/// envelope plus tolerance. Only `supply > custody` (custody short) is
/// insolvency; the benign direction (custody richer, normal in-flight activity)
/// is dropped via `saturating_sub`.
fn evaluate_insolvency(
    custody: u64,
    supply: u64,
    envelope: u64,
    tolerance: u64,
) -> Option<InsolvencyBreach> {
    let supply_gap = supply.saturating_sub(custody);
    let allowance = envelope.saturating_add(tolerance);
    if supply_gap > allowance {
        Some(InsolvencyBreach {
            supply_gap,
            envelope,
            tolerance,
        })
    } else {
        None
    }
}

/// A per-mint custody shortfall: ledger liabilities exceed custody by more than tolerance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiabilityBreach {
    pub gap: u128,
    pub liabilities: u128,
    pub tolerance: u64,
}

/// Decide whether custody falls short of ledger liabilities beyond tolerance. Liabilities above
/// u64::MAX are more than any custody can hold, so no tolerance absorbs them.
/// No envelope: a pending deposit is already in custody, so nothing in flight explains a shortfall.
fn evaluate_liability_shortfall(
    custody: u64,
    liabilities: u128,
    tolerance: u64,
) -> Option<LiabilityBreach> {
    let gap = liabilities.saturating_sub(custody.into());
    let above_any_custody = liabilities > u64::MAX.into();
    (above_any_custody || gap > tolerance.into()).then_some(LiabilityBreach {
        gap,
        liabilities,
        tolerance,
    })
}

/// A ledger row's liabilities: deposits minus released withdrawals.
/// Negative means missing deposit history, so the debt is unknown; above u64::MAX is always short.
pub(crate) fn ledger_liability(row: &MintDbBalance) -> NetBalance {
    let net = &row.total_deposits - &row.total_withdrawals;
    let owed = net_to_u64(&net);
    match owed {
        NetBalance::Exact(_) => {}
        NetBalance::Negative(_) => {
            error!(mint = %row.mint_address, net = %net, "Ledger withdrawals exceed deposits; liabilities unknown");
        }
        NetBalance::Overflow(net) => {
            error!(mint = %row.mint_address, net, "Ledger net exceeds u64::MAX; no custody can cover it");
        }
    }
    owed
}

/// Convert an in-flight envelope BigDecimal into u64. The sum is non-negative by
/// construction; an over-u64 sum reports u64::MAX, which only ever enlarges the
/// envelope (delays a halt), never fabricates one.
fn envelope_to_u64(amount: &bigdecimal::BigDecimal) -> u64 {
    match net_to_u64(amount) {
        NetBalance::Exact(v) => v,
        NetBalance::Overflow(_) => u64::MAX,
        NetBalance::Negative(_) => 0,
    }
}

/// Raw insolvency tolerance derived from the bps knob, applied to custody so it
/// mirrors the alert layer's relative comparison. Envelope is the real bound;
/// this is only a small cushion, and a larger one just delays a real halt.
pub(crate) fn insolvency_tolerance_raw(custody: u64, tolerance_bps: u16) -> u64 {
    // Saturate rather than truncate: a >100% bps knob against a huge custody must
    // widen the cushion, never wrap it down to a tiny value that over-halts.
    ((custody as u128 * tolerance_bps as u128) / 10_000).min(u64::MAX as u128) as u64
}

/// Insolvency gap in basis points of custody for the alert payload. A tiny
/// custody against a huge gap can push the ratio past u64::MAX, so saturate
/// rather than let the u128->u64 cast wrap into a garbage value. Zero custody has
/// no ratio, so report the max, matching every other reconciliation alert.
fn insolvency_delta_bps(custody: u64, gap: u64) -> u64 {
    if custody == 0 {
        return u64::MAX;
    }
    u64::try_from((gap as u128 * 10_000) / custody as u128).unwrap_or(u64::MAX)
}

/// Whether a tick read every input the invariants need.
#[derive(Debug, PartialEq, Eq)]
enum TickInputs {
    /// Every input read; `ledger_covered` says the liability arm ran at the custody slot.
    Complete { ledger_covered: bool },
    /// Something required could not be read; carries the reason.
    Missing(String),
    /// The ledger lags, and the last check that could judge it found a negative total. That
    /// finding stands until a caught-up check clears it; carries the reason.
    Unjudged(String),
}

/// Performs a single reconciliation check, then counts a tick that could not read
/// every required input toward the input-dark halt. A `probe` may open the fence but
/// leaves every counter as it found it.
#[allow(clippy::too_many_arguments)]
async fn perform_reconciliation_check(
    storage: &Arc<Storage>,
    config: &OperatorConfig,
    rpc_client: &Arc<RpcClientWithRetry>,
    channel_rpc: &Arc<RpcClientWithRetry>,
    escrow_instance_id: Pubkey,
    confidential_keys: Option<&Keys>,
    webhook_client: &WebhookClient,
    masked_alerts: &MaskedAlerts,
    health: &Option<Arc<HealthState>>,
    previously_alerted_orphans: &mut Option<HashSet<i64>>,
    breach_counters: &mut BreachCounters,
    halted: &mut bool,
    liability_dark_ticks: &mut u32,
    input_dark_ticks: &mut u32,
    cancellation_token: &CancellationToken,
    fence: &SolvencyFence,
    probe: bool,
) -> Result<(), OperatorError> {
    let saved = probe.then(|| {
        (
            breach_counters.clone(),
            *liability_dark_ticks,
            *input_dark_ticks,
        )
    });
    let result = check_invariants(
        storage,
        config,
        rpc_client,
        channel_rpc,
        escrow_instance_id,
        confidential_keys,
        webhook_client,
        masked_alerts,
        health,
        previously_alerted_orphans,
        breach_counters,
        halted,
        liability_dark_ticks,
        cancellation_token,
        fence,
    )
    .await;
    // A tick cut short by shutdown is evidence of nothing.
    if cancellation_token.is_cancelled() {
        return result.map(|_| ());
    }
    let missing = match &result {
        Ok(TickInputs::Complete { .. }) => None,
        Ok(TickInputs::Missing(reason) | TickInputs::Unjudged(reason)) => Some(reason.clone()),
        Err(e) => Some(e.to_string()),
    };
    // An unjudged tick is neither a strike nor a reset, but it still lands a halt that is due.
    let streak_held =
        matches!(result, Ok(TickInputs::Unjudged(_))) && *input_dark_ticks < INPUT_DARK_HALT_TICKS;
    if !streak_held {
        track_input_state(
            storage,
            config,
            health,
            webhook_client,
            missing,
            input_dark_ticks,
            halted,
            breach_counters,
            fence,
        )
        .await;
    }
    // An incident whose flag never landed ends once nothing would trip it, so the next one pages.
    if !*halted && *input_dark_ticks < INPUT_DARK_HALT_TICKS && !breach_counters.any_confirmed() {
        breach_counters.clear_announced();
    }
    // Opens on a tick that read every input and ran both arms, under no halt, with no breach
    // even suspected. A supply-only tick is not proof: a drained pending deposit passes it.
    let clean = matches!(
        result,
        Ok(TickInputs::Complete {
            ledger_covered: true
        })
    ) && !*halted
        && breach_counters.supply.is_empty()
        && breach_counters.liability.is_empty();
    if clean && fence.open() {
        info!("Solvency fence open after a clean reconciliation tick");
    }
    if let Some((counters, liability, dark)) = saved {
        *breach_counters = counters;
        *liability_dark_ticks = liability;
        *input_dark_ticks = dark;
        OPERATOR_RECONCILIATION_INPUT_DARK_TICKS
            .with_label_values(&[ProgramType::Escrow.as_label()])
            .set(dark as f64);
        OPERATOR_RECONCILIATION_LIABILITY_DARK_TICKS
            .with_label_values(&[ProgramType::Escrow.as_label()])
            .set(liability as f64);
    } else if fence.state() == FenceState::Closed {
        fence.note_closed_tick();
    }
    result.map(|_| ())
}

/// Count a tick with a missing input and freeze once the streak reaches the limit. Unread
/// inputs mean the invariants are unchecked, so value stops rather than moves blind; `>=`
/// sets a flag cleared while the inputs are still dark again on the next dark tick.
#[allow(clippy::too_many_arguments)]
async fn track_input_state(
    storage: &Arc<Storage>,
    config: &OperatorConfig,
    health: &Option<Arc<HealthState>>,
    webhook_client: &WebhookClient,
    missing: Option<String>,
    input_dark_ticks: &mut u32,
    halted: &mut bool,
    breach_counters: &mut BreachCounters,
    fence: &SolvencyFence,
) {
    match missing {
        None => *input_dark_ticks = 0,
        Some(reason) => {
            *input_dark_ticks = input_dark_ticks.saturating_add(1);
            error!(
                dark_ticks = *input_dark_ticks,
                reason = %reason,
                "Reconciliation could not read a required input this tick"
            );
            if *input_dark_ticks >= INPUT_DARK_HALT_TICKS && !*halted {
                let halt_reason = format!(
                    "reconciliation halt: required inputs unavailable for {} consecutive ticks (last: {})",
                    input_dark_ticks, reason
                );
                error!(reason = %halt_reason, "RECONCILIATION HALT tripped; freezing both pipelines");
                // Closed before the write so a failing write cannot keep this process minting.
                fence.close();
                let in_force =
                    freeze_pipelines(storage, health, &halt_reason, HaltKind::Outage).await;
                *halted = in_force.is_some();
                // The write found an insolvency halt already set, which has paged on its own.
                if in_force == Some(HaltKind::Insolvency) {
                    breach_counters.insolvency_halted = true;
                } else if !breach_counters.announced_outage {
                    match send_inputs_dark_halt_alert(
                        &config.reconciliation_webhook_url,
                        *input_dark_ticks,
                        &halt_reason,
                        webhook_client,
                    )
                    .await
                    {
                        Ok(()) => breach_counters.announced_outage = true,
                        Err(e) => error!("Failed to send inputs-dark halt webhook: {}", e),
                    }
                }
            }
        }
    }
    OPERATOR_RECONCILIATION_INPUT_DARK_TICKS
        .with_label_values(&[ProgramType::Escrow.as_label()])
        .set(*input_dark_ticks as f64);
}

/// One pass per mint over finalized reads: supply against custody plus envelope, and ledger
/// liabilities at the custody slot against custody. A failed read holds the breach counters,
/// so a transient glitch keeps the evidence, and is reported as missing.
#[allow(clippy::too_many_arguments)]
async fn check_invariants(
    storage: &Arc<Storage>,
    config: &OperatorConfig,
    rpc_client: &Arc<RpcClientWithRetry>,
    channel_rpc: &Arc<RpcClientWithRetry>,
    escrow_instance_id: Pubkey,
    confidential_keys: Option<&Keys>,
    webhook_client: &WebhookClient,
    masked_alerts: &MaskedAlerts,
    health: &Option<Arc<HealthState>>,
    previously_alerted_orphans: &mut Option<HashSet<i64>>,
    breach_counters: &mut BreachCounters,
    halted: &mut bool,
    liability_dark_ticks: &mut u32,
    cancellation_token: &CancellationToken,
    fence: &SolvencyFence,
) -> Result<TickInputs, OperatorError> {
    check_orphan_deposit_rows(
        storage,
        previously_alerted_orphans,
        webhook_client,
        &config.reconciliation_webhook_url,
    )
    .await;

    // Re-sync the set-once guard with the durable flag each tick: a manual clear
    // (runbook) must let a fresh insolvency re-trip, while a still-set flag keeps
    // re-firing suppressed. On a read error leave the guard as-is.
    if let Ok(flag) = storage.is_reconciliation_halted().await {
        // A flag cleared after it landed ends the incident, so a re-trip pages again.
        if *halted && flag.is_none() {
            breach_counters.clear_announced();
        }
        breach_counters.insolvency_halted = flag.as_ref().is_some_and(|flag| flag.insolvency);
        *halted = flag.is_some();
    }

    // Custody is read at each known mint's ATA, so the mint set comes first.
    let universe = fetch_mint_universe(storage, rpc_client, escrow_instance_id).await?;
    let custody =
        fetch_on_chain_balances(rpc_client, escrow_instance_id, &universe.resolved).await?;

    // Channel supply (PrivateChannel RPC) and the envelope (DB) are read here, next to
    // custody, because the supply invariant compares all three as one instant. The ledger
    // wait below costs seconds and must never sit between two readings being compared.
    let mut mints: HashSet<Pubkey> = universe.resolved.iter().map(|(mint, _)| *mint).collect();
    let (supply, anchor, supply_missing) = load_halt_inputs(channel_rpc, &mints).await;
    // Read last, so every transfer custody or supply already shows has its row. An envelope
    // failure holds the breach counters and skips the tick, so a glitch cannot reset a breach.
    let (envelope, adjustment) =
        match fetch_in_flight_envelope(storage, &custody.slots, anchor).await {
            Ok(envelope) => envelope,
            Err(e) => {
                warn!("Skipping halt evaluation this tick (counters held): {}", e);
                return Ok(TickInputs::Missing(format!("halt inputs unavailable: {e}")));
            }
        };

    let mut ledger_missing = None;
    let covered = match wait_for_ledger(storage, custody.slot, cancellation_token).await {
        LedgerWait::Covered => {
            *liability_dark_ticks = 0;
            true
        }
        LedgerWait::Unknown => {
            *liability_dark_ticks += 1;
            // Past the grace window the drain check has been off too long to stay alert-only.
            if *liability_dark_ticks > LIABILITY_LAG_GRACE_TICKS {
                ledger_missing = Some(format!(
                    "escrow checkpoint has not reached the custody slot for {} ticks",
                    liability_dark_ticks
                ));
            }
            false
        }
        // Lag is alert-only within the grace window, but a checkpoint that cannot be read at
        // all is a missing input.
        LedgerWait::Unreadable => {
            *liability_dark_ticks += 1;
            ledger_missing = Some("escrow checkpoint unreadable".to_string());
            false
        }
        // Never counted: the caller skips input accounting once cancelled.
        LedgerWait::Cancelled => {
            return Ok(TickInputs::Complete {
                ledger_covered: false,
            })
        }
    };
    report_liability_arm_state(*liability_dark_ticks, config, webhook_client).await;

    // Rows are read whatever the wait outcome. A mint that appeared since the enumeration has
    // neither a custody nor a supply reading, so both arms skip it and the tick is incomplete.
    let (ledger_mints, liabilities) =
        fetch_ledger_at(storage, &custody.slots, custody.slot).await?;
    let mut added: Vec<Pubkey> = ledger_mints
        .into_iter()
        .filter(|mint| !mints.contains(mint) && !universe.unresolved.contains(mint))
        .collect();
    added.sort();
    // Configured mints count public + pending + verified available from the same account read.
    let resolved = resolve_custody(
        storage,
        confidential_keys,
        &custody.balances,
        &custody.confidential,
    )
    .await
    .map_err(OperatorError::Storage)?;
    report_confidential_holds(&resolved, breach_counters);
    // Withdrawals above deposits mean deposits are missing, so the drain check cannot run for
    // that mint. A ledger still catching up is not judged, whichever way its rows look, so the
    // last caught-up finding stands. A poisoned mint is left to its own reason below: its
    // undecrypted deposits are stored as 0, so its total proves nothing.
    let poisoned: HashSet<Pubkey> = resolved
        .held
        .iter()
        .filter(|(_, hold)| *hold == ConfidentialHold::Poisoned)
        .map(|(mint, _)| *mint)
        .collect();
    let mut overdrawn: Vec<String> = liabilities
        .iter()
        .filter(|(mint, _)| !poisoned.contains(mint))
        .filter_map(|(mint, owed)| match owed {
            NetBalance::Negative(net) => Some(format!("{mint} (net {net})")),
            _ => None,
        })
        .collect();
    overdrawn.sort();
    if covered {
        breach_counters.overdrawn_ledger = (!overdrawn.is_empty()).then(|| {
            format!(
                "ledger withdrawals exceed deposits for {}, so deposits are missing from it",
                overdrawn.join(", ")
            )
        });
    }
    // An unresolved or just added mint's custody was never read, and a held or mismatched
    // confidential mint's is not known (a foreign-key mint's is its public balance), so both
    // arms skip them rather than count 0. The counters are rebuilt from the set each tick, so
    // their streaks are carried over by hand: no verdict, no reset.
    let skipped: Vec<Pubkey> = universe
        .unresolved
        .iter()
        .chain(&added)
        .copied()
        .chain(
            resolved
                .held
                .iter()
                .filter(|(_, hold)| !hold.reconciled_on_public())
                .map(|(mint, _)| *mint),
        )
        .chain(resolved.mismatched.iter().map(|(mint, _)| *mint))
        .collect();
    let held: Vec<(Pubkey, Option<u32>, Option<u32>)> = skipped
        .iter()
        .map(|mint| {
            (
                *mint,
                breach_counters.supply.get(mint).copied(),
                breach_counters.liability.get(mint).copied(),
            )
        })
        .collect();
    for mint in &skipped {
        mints.remove(mint);
    }
    let unresolved_missing = (!universe.unresolved.is_empty()).then(|| {
        format!(
            "no AllowedMint read for unlisted mint(s) {:?}",
            universe.unresolved
        )
    });
    let added_missing = (!added.is_empty())
        .then(|| format!("mint(s) {added:?} appeared during the check and were not read"));
    // A non-public hold is custody we cannot read, so it is a missing input like a mismatch.
    let unproven: Vec<String> = resolved
        .mismatched
        .iter()
        .map(|(mint, why)| format!("{mint}: {why}"))
        .chain(
            resolved
                .held
                .iter()
                .filter(|(_, hold)| !hold.reconciled_on_public())
                .map(|(mint, hold)| format!("{mint}: {}", hold.label())),
        )
        .collect();
    let confidential_missing =
        (!unproven.is_empty()).then(|| format!("confidential custody not proven for {unproven:?}"));

    let masked = evaluate_and_maybe_halt(
        storage,
        config,
        health,
        webhook_client,
        &resolved.balances,
        custody.slot,
        &custody.slots,
        &mints,
        &supply,
        &envelope,
        &adjustment,
        covered.then_some(&liabilities),
        breach_counters,
        halted,
        fence,
    )
    .await;
    for (mint, supply_streak, liability_streak) in held {
        if let Some(n) = supply_streak {
            breach_counters.supply.insert(mint, n);
        }
        if let Some(n) = liability_streak {
            breach_counters.liability.insert(mint, n);
        }
    }
    for masked_breach in masked {
        masked_alerts.send(masked_breach);
    }

    // Missing rows need a repair, unlike a failed read, so they are the reason named first.
    let overdrawn_ledger = breach_counters.overdrawn_ledger.clone();
    let missing = overdrawn_ledger
        .clone()
        .filter(|_| covered)
        .or(supply_missing)
        .or(ledger_missing)
        .or(unresolved_missing)
        .or(added_missing)
        .or(confidential_missing);
    Ok(match (missing, overdrawn_ledger) {
        (Some(reason), _) => TickInputs::Missing(reason),
        (None, Some(finding)) => {
            TickInputs::Unjudged(format!("{finding}; the ledger has fallen behind since"))
        }
        (None, None) => TickInputs::Complete {
            ledger_covered: covered,
        },
    })
}

/// Log each configured mint left out this tick and export how long it has been held.
fn report_confidential_holds(resolved: &ResolvedCustody, counters: &mut BreachCounters) {
    let now = tokio::time::Instant::now();
    let mut aging = HashSet::new();
    for (mint, hold) in &resolved.held {
        // A new reason starts a new hold, so its age is not inherited.
        let entry = counters
            .held_since
            .entry(*mint)
            .or_insert((hold.label(), now));
        if entry.0 != hold.label() {
            *entry = (hold.label(), now);
        }
        let since = entry.1;
        let age = now.duration_since(since).as_secs_f64();
        if hold.is_transient() {
            warn!(mint = %mint, reason = hold.label(), held_secs = age, "Confidential custody lagging; this mint is not reconciled until the sender catches up");
        } else if hold.reconciled_on_public() {
            error!(
                reconciliation_alert = true,
                mint = %mint,
                reason = hold.label(),
                held_secs = age,
                "Confidential custody held; this mint is reconciled on its public balance only"
            );
        } else {
            error!(
                reconciliation_alert = true,
                mint = %mint,
                reason = hold.label(),
                held_secs = age,
                "Confidential custody held; this mint is not reconciled until it clears"
            );
        }
        publish_hold_age(mint, Some(hold.label()), age);
        aging.insert(*mint);
    }
    for (mint, reason) in &resolved.mismatched {
        error!(mint = %mint, reason = %reason, "Confidential custody does not match its escrow account");
    }
    counters.held_since.retain(|mint, _| {
        let keep = aging.contains(mint);
        if !keep {
            publish_hold_age(mint, None, 0.0);
        }
        keep
    });
}

/// The mints a tick checks. Unlisted mints (status history or deposits, no `mints` row) take
/// their token program from their `AllowedMint`; one that cannot be resolved is `unresolved`.
#[derive(Debug, Default)]
struct MintUniverse {
    resolved: Vec<(Pubkey, Pubkey)>,
    unresolved: Vec<Pubkey>,
}

/// Every mint the DB knows with its token program, parsed. Read before the ledger wait so
/// enumeration never depends on whether the ledger can be pinned this tick.
async fn fetch_mint_universe(
    storage: &Arc<Storage>,
    rpc_client: &Arc<RpcClientWithRetry>,
    escrow_instance_id: Pubkey,
) -> Result<MintUniverse, OperatorError> {
    let mut resolved = storage
        .get_mint_addresses()
        .await
        .map_err(OperatorError::Storage)?
        .iter()
        .map(|(address, token_program)| Ok((parse_mint(address)?, parse_mint(token_program)?)))
        .collect::<Result<Vec<_>, OperatorError>>()?;
    let unlisted = storage
        .get_unlisted_mints()
        .await
        .map_err(OperatorError::Storage)?
        .iter()
        .map(|address| parse_mint(address))
        .collect::<Result<Vec<_>, OperatorError>>()?;
    if unlisted.is_empty() {
        return Ok(MintUniverse {
            resolved,
            unresolved: Vec::new(),
        });
    }
    let programs = allowed_mint_token_programs(rpc_client, escrow_instance_id, &unlisted)
        .await
        .map_err(|e| OperatorError::RpcError(e.to_string()))?;
    let mut unresolved = Vec::new();
    for mint in unlisted {
        match programs.get(&mint) {
            Some(program) => resolved.push((mint, *program)),
            None => unresolved.push(mint),
        }
    }
    warn!(
        unlisted = programs.len() + unresolved.len(),
        unresolved = ?unresolved,
        "Mints with history or deposits but no mints row; checking them from their AllowedMint"
    );
    Ok(MintUniverse {
        resolved,
        unresolved,
    })
}

/// Whether the ledger can be compared at the custody slot this tick.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LedgerWait {
    Covered,
    Unknown,
    /// Every checkpoint read failed, so the ledger is unknown and the input is missing.
    Unreadable,
    Cancelled,
}

/// Wait, bounded, for the escrow indexer's checkpoint to reach `slot`.
///
/// A checkpoint at or past `slot` means every deposit and release up to it is in the DB,
/// so the ledger is exact there. Giving up returns Unknown, which holds the liability counter.
pub(crate) async fn wait_for_ledger(
    storage: &Arc<Storage>,
    slot: u64,
    cancellation_token: &CancellationToken,
) -> LedgerWait {
    let key = program_key(ProgramType::Escrow);
    let started = tokio::time::Instant::now();
    let mut last: Option<u64> = None;
    let mut read_once = false;
    loop {
        match storage.get_committed_checkpoint(&key).await {
            Ok(Some(committed)) if committed >= slot => return LedgerWait::Covered,
            Ok(Some(committed)) => {
                read_once = true;
                last = Some(committed);
            }
            // No escrow indexer has ever committed, so waiting cannot help.
            Ok(None) => {
                warn!(
                    slot,
                    "No escrow indexer checkpoint; ledger liabilities unknown this tick"
                );
                count_unknown_ledger("no_checkpoint");
                return LedgerWait::Unknown;
            }
            Err(e) => warn!("Checkpoint read failed while waiting for the ledger: {}", e),
        }
        if started.elapsed() >= LEDGER_CATCHUP_TIMEOUT {
            if !read_once {
                warn!(
                    slot,
                    "Checkpoint never read within the wait; ledger input unreadable this tick"
                );
                count_unknown_ledger("checkpoint_unreadable");
                return LedgerWait::Unreadable;
            }
            warn!(
                checkpoint = ?last,
                slot,
                "Escrow indexer checkpoint did not reach the custody slot in time; ledger liabilities unknown this tick"
            );
            count_unknown_ledger("catchup_timeout");
            return LedgerWait::Unknown;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(LEDGER_CATCHUP_POLL_MS)) => {}
            _ = cancellation_token.cancelled() => return LedgerWait::Cancelled,
        }
    }
}

fn count_unknown_ledger(reason: &str) {
    OPERATOR_RECONCILIATION_LIABILITY_UNKNOWN
        .with_label_values(&[ProgramType::Escrow.as_label(), reason])
        .inc();
}

/// Export how long the liability arm has been unable to pin the ledger, and alert once it
/// has been dark for `LIABILITY_DARK_ALERT_TICKS` and on every multiple after that.
async fn report_liability_arm_state(
    dark_ticks: u32,
    config: &OperatorConfig,
    webhook_client: &WebhookClient,
) {
    OPERATOR_RECONCILIATION_LIABILITY_DARK_TICKS
        .with_label_values(&[ProgramType::Escrow.as_label()])
        .set(dark_ticks as f64);

    if dark_ticks == 0 || !dark_ticks.is_multiple_of(LIABILITY_DARK_ALERT_TICKS) {
        return;
    }
    error!(
        reconciliation_alert = true,
        dark_ticks,
        "RECONCILIATION ALERT: the liability invariant has been unchecked for {} consecutive ticks; \
         the escrow indexer's checkpoint is not reaching the custody slot",
        dark_ticks
    );
    if let Err(e) = send_liability_dark_alert(
        &config.reconciliation_webhook_url,
        dark_ticks,
        webhook_client,
    )
    .await
    {
        error!("Failed to send dark liability arm webhook: {}", e);
    }
}

/// Read the ledger at `slot`: every DB mint, plus its liabilities.
async fn fetch_ledger(
    storage: &Arc<Storage>,
    slot: u64,
) -> Result<(HashSet<Pubkey>, HashMap<Pubkey, NetBalance>), OperatorError> {
    let rows = storage
        .get_mint_balances_for_reconciliation(slot)
        .await
        .map_err(OperatorError::Storage)?;
    let mut mints = HashSet::new();
    let mut liabilities = HashMap::new();
    for row in rows {
        let mint = parse_mint(&row.mint_address)?;
        mints.insert(mint);
        liabilities.insert(mint, ledger_liability(&row));
    }
    Ok((mints, liabilities))
}

/// The ledger for each mint at the slot its custody was read at; a mint with no custody
/// slot uses `highest`.
async fn fetch_ledger_at(
    storage: &Arc<Storage>,
    slots: &HashMap<Pubkey, u64>,
    highest: u64,
) -> Result<(HashSet<Pubkey>, HashMap<Pubkey, NetBalance>), OperatorError> {
    let mut by_slot = HashMap::new();
    for slot in slots.values().copied().chain([highest]) {
        if let std::collections::hash_map::Entry::Vacant(entry) = by_slot.entry(slot) {
            entry.insert(fetch_ledger(storage, slot).await?);
        }
    }
    let (mints, at_highest) = &by_slot[&highest];
    let mut all_mints = mints.clone();
    let mut liabilities = at_highest.clone();
    for (mint, slot) in slots {
        let (slot_mints, at_slot) = &by_slot[slot];
        all_mints.extend(slot_mints);
        if let Some(owed) = at_slot.get(mint) {
            liabilities.insert(*mint, owed.clone());
        }
    }
    Ok((all_mints, liabilities))
}

/// Query the per-mint in-flight envelope (unsettled deposits) and the adjustment for rows newer
/// than the readings, both as u64.
///
/// A deposit above its mint's custody slot may be missing from custody. A withdrawal above the
/// anchor may be missing from supply, which the replica serves at or past it, and counts only
/// if its release landed by its mint's custody slot. Large mint sets are read in batches that
/// can answer at different slots, so a shared slot would misjudge every other batch.
async fn fetch_in_flight_envelope(
    storage: &Arc<Storage>,
    custody_slots: &HashMap<Pubkey, u64>,
    supply_anchor: Option<u64>,
) -> Result<(HashMap<Pubkey, u64>, HashMap<Pubkey, u64>), OperatorError> {
    let custody_slots = custody_slots
        .iter()
        .map(|(mint, slot)| (mint.to_string(), *slot))
        .collect();
    let rows = storage
        .get_in_flight_amounts_by_mint(&custody_slots, supply_anchor)
        .await
        .map_err(OperatorError::Storage)?;
    let mut envelope = HashMap::new();
    let mut adjustment = HashMap::new();
    for row in rows {
        let mint = parse_mint(&row.mint_address)?;
        envelope.insert(mint, envelope_to_u64(&row.in_flight_amount));
        adjustment.insert(mint, envelope_to_u64(&row.adjustment_amount));
    }
    Ok((envelope, adjustment))
}

/// Per-mint channel supply, the channel anchor it was read against, and why any supply is missing.
type HaltInputs = (HashMap<Pubkey, u64>, Option<u64>, Option<String>);

/// Per-mint channel supply (PrivateChannel RPC). A mint whose read fails, or answers behind the
/// channel's newest recent block, is omitted and held in `evaluate_and_maybe_halt` so it cannot
/// blind the others; the tick is still reported missing.
async fn load_halt_inputs(
    channel_rpc: &Arc<RpcClientWithRetry>,
    mints: &HashSet<Pubkey>,
) -> HaltInputs {
    // No mints means no supply to read, so the channel's freshness does not matter.
    if mints.is_empty() {
        return (HashMap::new(), None, None);
    }
    let anchor = match channel_anchor(channel_rpc).await {
        Ok(anchor) => anchor,
        Err(e) => {
            warn!(
                "Channel freshness unknown; holding every supply counter this tick: {}",
                e.reason
            );
            return (HashMap::new(), None, Some(e.reason));
        }
    };
    let mut supply = HashMap::new();
    let mut missing = None;
    let mut rereads = SUPPLY_REREAD_BUDGET;
    for mint in mints {
        let reason = match fetch_fresh_channel_supply(channel_rpc, mint, anchor, &mut rereads).await
        {
            Ok((s, slot)) if slot >= anchor => {
                supply.insert(*mint, s);
                continue;
            }
            Ok((_, slot)) => {
                format!("answered at slot {slot}, behind the channel's block {anchor}")
            }
            Err(e) => e.reason,
        };
        warn!(
            mint = %mint,
            "Channel supply read unusable; skipping this mint this tick: {}", reason
        );
        missing = Some(format!("channel supply for mint {mint}: {reason}"));
    }
    (supply, Some(anchor), missing)
}

fn parse_mint(mint_address: &str) -> Result<Pubkey, OperatorError> {
    mint_address
        .parse::<Pubkey>()
        .map_err(|e| OperatorError::InvalidPubkey {
            pubkey: mint_address.to_string(),
            reason: e.to_string(),
        })
}

/// Halt path: per mint, advance each invariant's own counter and freeze the pipelines once
/// (durable flag + quarantine + forced-unhealthy + webhook) on the `HALT_CONFIRM_TICKS`-th breach of either.
/// `liabilities` is `None` when the ledger could not be pinned to `slot`; that arm then holds,
/// as it does for a mint whose withdrawals exceed its deposits.
/// `slots` holds each mint's custody slot; a mint without one was read at `slot`.
#[allow(clippy::too_many_arguments)]
async fn evaluate_and_maybe_halt(
    storage: &Arc<Storage>,
    config: &OperatorConfig,
    health: &Option<Arc<HealthState>>,
    webhook_client: &WebhookClient,
    custody: &HashMap<Pubkey, u64>,
    slot: u64,
    slots: &HashMap<Pubkey, u64>,
    mints: &HashSet<Pubkey>,
    supply: &HashMap<Pubkey, u64>,
    envelope: &HashMap<Pubkey, u64>,
    adjustment: &HashMap<Pubkey, u64>,
    liabilities: Option<&HashMap<Pubkey, NetBalance>>,
    breach_counters: &mut BreachCounters,
    halted: &mut bool,
    fence: &SolvencyFence,
) -> Vec<MaskedBreach> {
    // Paged by the caller off this path, so a slow webhook never holds back a later halt.
    let mut masked = Vec::new();
    // Rebuild counters from scratch each tick so a mint that stops breaching (or
    // disappears) resets to zero rather than lingering.
    let mut next_counters = BreachCounters {
        announced_outage: breach_counters.announced_outage,
        announced_mints: std::mem::take(&mut breach_counters.announced_mints),
        insolvency_halted: breach_counters.insolvency_halted,
        unwritten_halt: breach_counters.unwritten_halt.take(),
        overdrawn_ledger: breach_counters.overdrawn_ledger.take(),
        held_since: std::mem::take(&mut breach_counters.held_since),
        ..Default::default()
    };
    for &mint in mints {
        // A mint absent from `supply` had its read fail this tick (an absent
        // account reads as Ok(0), not a miss). Hold its counter rather than
        // resetting, so a transient per-mint glitch neither halts it nor erases
        // its evidence, and never blocks the other mints.
        let Some(&s) = supply.get(&mint) else {
            if let Some(&held) = breach_counters.supply.get(&mint) {
                next_counters.supply.insert(mint, held);
            }
            OPERATOR_RECONCILIATION_ENVELOPE_ADJUSTMENT
                .with_label_values(&[&mint.to_string()])
                .set(0.0);
            continue;
        };
        let c = *custody.get(&mint).unwrap_or(&0);
        let env = *envelope.get(&mint).unwrap_or(&0);
        let adj = *adjustment.get(&mint).unwrap_or(&0);
        let tolerance = insolvency_tolerance_raw(c, config.reconciliation_tolerance_bps);
        OPERATOR_RECONCILIATION_ENVELOPE_ADJUSTMENT
            .with_label_values(&[&mint.to_string()])
            .set(adj as f64);

        let Some(breach) = evaluate_insolvency(c, s, env.saturating_add(adj), tolerance) else {
            // Only a flipped verdict pages: a few seconds of settled rows are normal.
            if let Some(breach) = evaluate_insolvency(c, s, env, tolerance) {
                let masked_breach = MaskedBreach {
                    mint,
                    breach,
                    adjustment: adj,
                };
                log_masked_breach(&masked_breach);
                masked.push(masked_breach);
                // The adjustment can over-count, so a masked tick holds the streak, never resets it.
                if let Some(&held) = breach_counters.supply.get(&mint) {
                    next_counters.supply.insert(mint, held);
                }
            }
            continue;
        };

        let count = breach_counters.supply.get(&mint).copied().unwrap_or(0) + 1;
        next_counters.supply.insert(mint, count);

        // An outage halt does not suppress this: a proven breach must still quarantine and page.
        if count < HALT_CONFIRM_TICKS || next_counters.insolvency_halted {
            warn!(
                mint = %mint,
                supply_gap = breach.supply_gap,
                envelope = env,
                adjustment = adj,
                tolerance = breach.tolerance,
                consecutive_ticks = count,
                "Supply beyond custody past envelope; halt pending confirmation"
            );
            continue;
        }

        // Confirmed insolvency: the fence trips at once, the guard waits for the flag, and a
        // failed write retries between ticks.
        let reason = format!(
            "reconciliation halt: mint {} custody {} short of supply by {}, \
             envelope {} (adjustment {}) tolerance {} over {} consecutive finalized ticks",
            mint, c, breach.supply_gap, env, adj, breach.tolerance, count
        );
        error!(reason = %reason, adjustment = adj, "RECONCILIATION HALT tripped; freezing both pipelines");
        if trip_halt(
            storage,
            health,
            webhook_client,
            config,
            &mint,
            c,
            breach.supply_gap,
            c.saturating_add(breach.supply_gap),
            &reason,
            &mut next_counters.announced_mints,
            fence,
        )
        .await
        {
            *halted = true;
            next_counters.insolvency_halted = true;
            next_counters.unwritten_halt = None;
        } else {
            next_counters.unwritten_halt = Some(reason);
        }
    }

    for &mint in mints {
        // Unknown liabilities hold the counter: this tick is no evidence either way.
        let known = liabilities.and_then(|liabilities| match liabilities.get(&mint) {
            None => Some(0),
            Some(NetBalance::Exact(owed)) => Some(u128::from(*owed)),
            Some(NetBalance::Overflow(owed)) => Some(*owed),
            Some(NetBalance::Negative(_)) => None,
        });
        let Some(owed) = known else {
            if let Some(&held) = breach_counters.liability.get(&mint) {
                next_counters.liability.insert(mint, held);
            }
            continue;
        };
        let c = *custody.get(&mint).unwrap_or(&0);
        let tolerance = insolvency_tolerance_raw(c, config.reconciliation_tolerance_bps);
        let shortfall = owed.saturating_sub(c.into());
        OPERATOR_RECONCILIATION_LIABILITY_SHORTFALL
            .with_label_values(&[&mint.to_string()])
            .set(shortfall as f64);

        let Some(breach) = evaluate_liability_shortfall(c, owed, tolerance) else {
            // A shortfall the tolerance absorbs never halts, yet it is exactly what refuses
            // the next boot. Report it now rather than leaving it to surface at a restart.
            if shortfall > 0 {
                warn!(
                    mint = %mint,
                    shortfall,
                    tolerance,
                    "Custody short of ledger liabilities but within tolerance"
                );
            }
            continue;
        };

        let count = breach_counters.liability.get(&mint).copied().unwrap_or(0) + 1;
        next_counters.liability.insert(mint, count);
        let mint_slot = slots.get(&mint).copied().unwrap_or(slot);

        // An outage halt does not suppress this: a proven breach must still quarantine and page.
        if count < HALT_CONFIRM_TICKS || next_counters.insolvency_halted {
            warn!(
                mint = %mint,
                gap = breach.gap,
                liabilities = breach.liabilities,
                tolerance = breach.tolerance,
                slot = mint_slot,
                consecutive_ticks = count,
                "Custody short of ledger liabilities; halt pending confirmation"
            );
            continue;
        }

        let reason = format!(
            "reconciliation halt: mint {} custody {} short of ledger liabilities {} by {}, \
             tolerance {} at slot {} over {} consecutive finalized ticks",
            mint, c, breach.liabilities, breach.gap, breach.tolerance, mint_slot, count
        );
        error!(reason = %reason, "RECONCILIATION HALT tripped; freezing both pipelines");
        // The webhook's amounts are u64; the reason above has the real ones.
        if trip_halt(
            storage,
            health,
            webhook_client,
            config,
            &mint,
            c,
            u64::try_from(breach.gap).unwrap_or(u64::MAX),
            u64::try_from(breach.liabilities).unwrap_or(u64::MAX),
            &reason,
            &mut next_counters.announced_mints,
            fence,
        )
        .await
        {
            *halted = true;
            next_counters.insolvency_halted = true;
            next_counters.unwritten_halt = None;
        } else {
            next_counters.unwritten_halt = Some(reason);
        }
    }

    *breach_counters = next_counters;
    masked
}

/// Fire every fail-closed lever for a confirmed insolvency. The in-process fence trips first and
/// cannot fail; the flag, quarantine, forced-unhealthy and webhook are each best-effort and
/// independently logged, and none of them gate the others.
#[allow(clippy::too_many_arguments)]
async fn trip_halt(
    storage: &Arc<Storage>,
    health: &Option<Arc<HealthState>>,
    webhook_client: &WebhookClient,
    config: &OperatorConfig,
    mint: &Pubkey,
    custody: u64,
    gap: u64,
    db_balance: u64,
    reason: &str,
    announced: &mut HashSet<Pubkey>,
    fence: &SolvencyFence,
) -> bool {
    // Before the write: the in-process stop must not wait on, or depend on, the row landing.
    fence.trip();
    let persisted = freeze_pipelines(storage, health, reason, HaltKind::Insolvency)
        .await
        .is_some();
    // An outage page does not cover this: an upgrade to insolvency pages again.
    if announced.contains(mint) {
        return persisted;
    }
    // Payload carries real custody and the amount the escrow should hold (supply it
    // could not honor, or ledger liabilities); delta_bps is u64::MAX when custody is 0.
    let alert = BalanceMismatch {
        mint: *mint,
        on_chain_balance: custody,
        db_balance,
        delta_bps: insolvency_delta_bps(custody, gap),
    };
    match send_webhook_alert(&config.reconciliation_webhook_url, &[alert], webhook_client).await {
        Ok(()) => {
            announced.insert(*mint);
        }
        Err(e) => error!("Failed to send reconciliation halt webhook: {}", e),
    }
    persisted
}

/// The levers every halt pulls: the durable flag, quarantine for an insolvency, forced-unhealthy.
/// Returns the kind of halt now in force, or `None` when the flag never landed. An outage skips
/// quarantine because nothing is proven wrong and the flag already blocks every send.
pub(crate) async fn freeze_pipelines(
    storage: &Storage,
    health: &Option<Arc<HealthState>>,
    reason: &str,
    kind: HaltKind,
) -> Option<HaltKind> {
    // A proven breach latches before any write: a halt write stuck behind a lock must not
    // keep /health green. An outage latches below, once its flag is known to be set.
    if let (HaltKind::Insolvency, Some(h)) = (kind, health) {
        h.force_unhealthy(reason.to_string());
    }
    let mut in_force = None;
    for attempt in 1..=HALT_WRITE_ATTEMPTS {
        let written = match kind {
            HaltKind::Insolvency => storage
                .set_reconciliation_halt(reason)
                .await
                .map(|()| HaltKind::Insolvency),
            // The outage write leaves an insolvency halt in place and says so.
            HaltKind::Outage => storage.set_outage_halt(reason).await.map(|written| {
                if written {
                    HaltKind::Outage
                } else {
                    HaltKind::Insolvency
                }
            }),
        };
        match written {
            Ok(held) => {
                in_force = Some(held);
                break;
            }
            Err(e) => error!(
                attempt,
                "Failed to set durable reconciliation halt flag: {}", e
            ),
        }
    }
    if kind == HaltKind::Insolvency {
        // Unbounded on purpose: an insolvency halt is not nonce-scoped.
        match storage.quarantine_active_withdrawals(None, None).await {
            Ok(n) => info!(rows = n, "Quarantined active withdrawals on halt"),
            Err(e) => error!("Failed to quarantine active withdrawals on halt: {}", e),
        }
    }
    // An outage latch waits for a flag that is really set, since nothing is proven.
    if let (HaltKind::Outage, Some(HaltKind::Outage), Some(h)) = (kind, in_force, health) {
        h.force_unhealthy_provisional(reason.to_string());
    }
    in_force
}

/// Between ticks, write an insolvency flag that missed its tick. Pages nothing: the tick
/// that confirmed the breach already did.
async fn retry_unwritten_halt(
    storage: &Arc<Storage>,
    health: &Option<Arc<HealthState>>,
    breach_counters: &mut BreachCounters,
    halted: &mut bool,
) {
    let Some(reason) = breach_counters.unwritten_halt.clone() else {
        return;
    };
    if freeze_pipelines(storage, health, &reason, HaltKind::Insolvency)
        .await
        .is_some()
    {
        info!("Insolvency halt flag landed on retry");
        *halted = true;
        breach_counters.insolvency_halted = true;
        breach_counters.unwritten_halt = None;
    }
}

/// A supply breach that only the envelope adjustment explained.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MaskedBreach {
    mint: Pubkey,
    breach: InsolvencyBreach,
    adjustment: u64,
}

/// With a lagging backend a masked breach is expected, but the same allowance would also hide
/// a real shortfall of that size, so it is logged at once and paged.
fn log_masked_breach(masked: &MaskedBreach) {
    error!(
        reconciliation_alert = true,
        mint = %masked.mint,
        supply_gap = masked.breach.supply_gap,
        envelope = masked.breach.envelope,
        adjustment = masked.adjustment,
        tolerance = masked.breach.tolerance,
        "RECONCILIATION ALERT: supply beyond custody is explained only by settled transfers \
         newer than a snapshot; a lagging RPC backend may be hiding a real shortfall"
    );
}

/// Pages masked breaches from its own task, so a slow webhook never delays a halt decision.
#[derive(Clone, Default)]
struct MaskedAlerts(Option<mpsc::Sender<MaskedBreach>>);

impl MaskedAlerts {
    /// Starts the delivery task, which ends once every sender is dropped. No URL, no task.
    fn spawn(webhook_url: Option<String>, webhook_client: WebhookClient) -> Self {
        let Some(url) = webhook_url else {
            return Self(None);
        };
        let (tx, mut rx) = mpsc::channel(MASKED_ALERT_QUEUE_CAPACITY);
        tokio::spawn(async move {
            while let Some(masked) = rx.recv().await {
                post_masked_breach(&webhook_client, &url, &masked).await;
            }
        });
        Self(Some(tx))
    }

    /// Never waits: a full queue drops the page and keeps the tick moving.
    fn send(&self, masked: MaskedBreach) {
        let Some(tx) = &self.0 else {
            return;
        };
        let mint = masked.mint;
        if tx.try_send(masked).is_err() {
            warn!(mint = %mint, "Masked-breach alert queue full; webhook page dropped");
        }
    }
}

async fn post_masked_breach(webhook_client: &WebhookClient, url: &str, masked: &MaskedBreach) {
    let payload = serde_json::json!({
        "alert": "envelope_adjustment_changed_verdict",
        "mint": masked.mint.to_string(),
        "supply_gap": masked.breach.supply_gap,
        "envelope": masked.breach.envelope,
        "adjustment": masked.adjustment,
        "tolerance": masked.breach.tolerance,
        "timestamp": chrono::Utc::now().to_rfc3339(),
    });
    let context = format!("envelope adjustment for mint {}", masked.mint);
    if let Err(e) = webhook_client.post_json(url, &payload, &context).await {
        error!(
            "Failed to send envelope adjustment webhook after {} attempts: {}",
            e.attempts(),
            e.message()
        );
    }
}

/// Posts the inputs-dark halt as `{ halt_reason, dark_ticks, timestamp }`, retrying
/// transient HTTP errors. With no webhook URL configured it only logs.
pub async fn send_inputs_dark_halt_alert(
    webhook_url: &Option<String>,
    dark_ticks: u32,
    reason: &str,
    webhook_client: &WebhookClient,
) -> Result<(), OperatorError> {
    let Some(url) = webhook_url else {
        warn!(dark_ticks, "Inputs-dark halt but no webhook URL configured");
        return Ok(());
    };
    let payload = serde_json::json!({
        "halt_reason": reason,
        "dark_ticks": dark_ticks,
        "timestamp": chrono::Utc::now().to_rfc3339(),
    });
    webhook_client
        .post_json(
            url,
            &payload,
            &format!("inputs dark for {dark_ticks} tick(s)"),
        )
        .await
        .map_err(|error| {
            OperatorError::WebhookError(format!(
                "Failed to send inputs-dark halt webhook after {} attempts: {}",
                error.attempts(),
                error.message()
            ))
        })?;
    Ok(())
}

/// Surface orphan deposit rows (deposits whose mint was not `allowed` at the
/// deposit's slot) via `error!` log and a webhook alert. Dedup is per
/// `transactions.id` (in `previously_alerted_orphans`): each id alerts once
/// then stays silent.
///
/// - `None` (baseline tick): empty set logs `info!`; non-empty logs `error!`
///   and posts the full set.
/// - `Some(seen)`: only ids not in `seen` are new, they log `error!` and post.
/// - Storage-query failure logs `warn!` and leaves dedup state untouched.
async fn check_orphan_deposit_rows(
    storage: &Arc<Storage>,
    previously_alerted_orphans: &mut Option<HashSet<i64>>,
    webhook_client: &WebhookClient,
    webhook_url: &Option<String>,
) {
    let orphans = match storage.get_orphan_deposit_ids().await {
        Ok(orphans) => orphans,
        Err(e) => {
            warn!("Failed to query orphan deposit ids: {}", e);
            return;
        }
    };

    match previously_alerted_orphans {
        None => {
            // Baseline pass
            if orphans.is_empty() {
                info!("Reconciliation baseline: no orphan deposit rows detected");
                // No alert needed; establish an empty baseline.
                *previously_alerted_orphans = Some(HashSet::new());
                return;
            }

            error!(
                row_count = orphans.len(),
                orphan_ids = ?orphans,
                "Reconciliation baseline: {} orphan deposit row(s) currently present \
                 (no allowed mint status at the deposit's slot); subsequent ticks will only log on new entries",
                orphans.len()
            );

            // Advance dedup state only after the alert is delivered; on failure
            // leave it `None` so the next tick re-runs the baseline and retries.
            match send_orphan_deposit_alert(webhook_url, &orphans, webhook_client).await {
                Ok(()) => {
                    *previously_alerted_orphans = Some(orphans.into_iter().collect());
                }
                Err(e) => {
                    error!("Failed to send orphan deposit webhook alert: {}", e);
                }
            }
        }
        Some(seen) => {
            // Delta pass, only NEW orphan rows (not in `seen`) get logged.
            let new_orphans: Vec<i64> = orphans
                .into_iter()
                .filter(|id| !seen.contains(id))
                .collect();

            if new_orphans.is_empty() {
                // Steady state, silent to avoid log spam on every tick.
                return;
            }

            error!(
                new_row_count = new_orphans.len(),
                new_orphan_ids = ?new_orphans,
                "Reconciliation found {} new orphan deposit row(s) (no allowed mint status at the deposit's slot)",
                new_orphans.len()
            );

            // Mark seen only after a successful alert; a failed send leaves
            // them unseen so the next tick re-alerts.
            match send_orphan_deposit_alert(webhook_url, &new_orphans, webhook_client).await {
                Ok(()) => {
                    seen.extend(new_orphans);
                }
                Err(e) => {
                    error!("Failed to send orphan deposit webhook alert: {}", e);
                }
            }
        }
    }
}

/// Represents a balance mismatch between on-chain and database balances for a specific mint
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalanceMismatch {
    pub mint: Pubkey,
    pub on_chain_balance: u64,
    pub db_balance: u64,
    pub delta_bps: u64,
}

/// Escrow custody for each known `(mint, token_program)`, read from the instance ATAs.
async fn fetch_on_chain_balances(
    rpc_client: &Arc<RpcClientWithRetry>,
    escrow_instance_id: Pubkey,
    mints: &[(Pubkey, Pubkey)],
) -> Result<EscrowCustody, OperatorError> {
    fetch_escrow_custody(rpc_client, escrow_instance_id, mints)
        .await
        .map_err(|e| OperatorError::RpcError(e.to_string()))
}

/// Sends webhook alerts for balance mismatches with retry logic
///
/// Posts each mismatch to the configured webhook URL as a JSON payload with the format:
/// ```json
/// {
///   "mint": "<mint_pubkey>",
///   "on_chain_balance": 123,
///   "db_balance": 456,
///   "delta_bps": 789,
///   "timestamp": "2024-01-01T12:00:00Z"
/// }
/// ```
///
/// Implements exponential backoff retry logic (up to 3 attempts) for transient HTTP errors.
/// If the webhook URL is not configured (None), logs a warning and returns Ok without sending.
///
/// # Arguments
/// * `webhook_url` - Optional webhook URL to POST alerts to
/// * `mismatches` - Slice of balance mismatches to alert on
/// * `webhook_client` - Shared webhook client for HTTP delivery
///
/// # Returns
/// * `Ok(())` if all webhooks sent successfully (or no URL configured)
/// * `Err(OperatorError::WebhookError)` if webhook delivery fails after retries
pub async fn send_webhook_alert(
    webhook_url: &Option<String>,
    mismatches: &[BalanceMismatch],
    webhook_client: &WebhookClient,
) -> Result<(), OperatorError> {
    // If no webhook URL configured, log and return early
    let url = match webhook_url {
        Some(url) => url,
        None => {
            if !mismatches.is_empty() {
                warn!(
                    "Balance mismatch detected but no webhook URL configured (found {} mismatches)",
                    mismatches.len()
                );
            }
            return Ok(());
        }
    };

    // Send alert for each mismatch
    for mismatch in mismatches {
        let payload = serde_json::json!({
            "mint": mismatch.mint.to_string(),
            "on_chain_balance": mismatch.on_chain_balance,
            "db_balance": mismatch.db_balance,
            "delta_bps": mismatch.delta_bps,
            "timestamp": chrono::Utc::now().to_rfc3339(),
        });

        let context = format!("mint {} (delta {} bps)", mismatch.mint, mismatch.delta_bps);

        webhook_client
            .post_json(url, &payload, &context)
            .await
            .map_err(|error| {
                error!(
                    "Failed to send webhook alert after {} attempts for mint {}: {}",
                    error.attempts(),
                    mismatch.mint,
                    error.message()
                );
                OperatorError::WebhookError(format!(
                    "Failed to send webhook alert after {} attempts: {}",
                    error.attempts(),
                    error.message()
                ))
            })?;

        info!(
            "Webhook alert sent for mint {} (delta: {} bps)",
            mismatch.mint, mismatch.delta_bps
        );
    }

    Ok(())
}

/// Posts `{ dark_ticks, timestamp }` when the liability invariant has gone unchecked for
/// `dark_ticks` consecutive ticks. `None` URL logs a `warn!` and returns `Ok`.
pub async fn send_liability_dark_alert(
    webhook_url: &Option<String>,
    dark_ticks: u32,
    webhook_client: &WebhookClient,
) -> Result<(), OperatorError> {
    let url = match webhook_url {
        Some(url) => url,
        None => {
            warn!(
                dark_ticks,
                "Liability invariant unchecked but no webhook URL configured"
            );
            return Ok(());
        }
    };

    let payload = serde_json::json!({
        "dark_ticks": dark_ticks,
        "timestamp": chrono::Utc::now().to_rfc3339(),
    });
    let context = format!("liability arm dark for {dark_ticks} tick(s)");

    webhook_client
        .post_json(url, &payload, &context)
        .await
        .map_err(|error| {
            OperatorError::WebhookError(format!(
                "Failed to send dark liability arm webhook alert after {} attempts: {}",
                error.attempts(),
                error.message()
            ))
        })?;

    Ok(())
}

/// Posts orphan deposit transaction ids to `webhook_url` as a single JSON
/// payload `{ orphan_ids, row_count, timestamp }` (ids only — operators resolve
/// mint/amount/signature via `docs/runbooks/deposit_manual_review.md`).
///
/// Retries up to 3 times with exponential backoff on transient HTTP errors.
/// `None` URL with ids present logs a `warn!` and returns `Ok`. Returns
/// `Err(OperatorError::WebhookError)` if delivery fails after retries.
pub async fn send_orphan_deposit_alert(
    webhook_url: &Option<String>,
    orphan_ids: &[i64],
    webhook_client: &WebhookClient,
) -> Result<(), OperatorError> {
    // If no webhook URL configured, log and return early
    let url = match webhook_url {
        Some(url) => url,
        None => {
            if !orphan_ids.is_empty() {
                warn!(
                    "Orphan deposit rows detected but no webhook URL configured (found {} row(s))",
                    orphan_ids.len()
                );
            }
            return Ok(());
        }
    };

    let payload = serde_json::json!({
        "row_count": orphan_ids.len(),
        "orphan_ids": orphan_ids,
        "timestamp": chrono::Utc::now().to_rfc3339(),
    });

    let context = format!("orphan deposits: {} row(s)", orphan_ids.len());

    webhook_client
        .post_json(url, &payload, &context)
        .await
        .map_err(|error| {
            error!(
                "Failed to send orphan deposit webhook alert after {} attempts: {}",
                error.attempts(),
                error.message()
            );
            OperatorError::WebhookError(format!(
                "Failed to send orphan deposit webhook alert after {} attempts: {}",
                error.attempts(),
                error.message()
            ))
        })?;

    info!(
        "Orphan deposit webhook alert sent for {} row(s)",
        orphan_ids.len()
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::common::amount::TokenAmount;
    use crate::storage::common::models::{
        DbObservedRelease, MintDbBalance, TransactionStatus, TransactionType,
    };
    use crate::storage::common::storage::{mock::MockStorage, Storage};
    use solana_sdk::pubkey::Pubkey;

    // The sweep that `fetch_on_chain_balances` delegates to is tested directly in
    // `operator::escrow_sweep` (both encodings, multi-account summing, skip/error arms).

    fn make_operator_config() -> OperatorConfig {
        use solana_commitment_config::CommitmentLevel;
        OperatorConfig {
            db_poll_interval: std::time::Duration::from_secs(1),
            batch_size: 10,
            retry_max_attempts: 3,
            retry_base_delay: std::time::Duration::from_millis(100),
            channel_buffer_size: 100,
            rpc_commitment: CommitmentLevel::Confirmed,
            alert_webhook_url: None,
            reconciliation_interval: std::time::Duration::from_secs(60),
            reconciliation_tolerance_bps: 10,
            reconciliation_webhook_url: None,
            feepayer_monitor_interval: std::time::Duration::from_secs(60),
            confirmation_poll_interval_ms: 400,
        }
    }

    #[tokio::test]
    async fn run_reconciliation_returns_ok_when_precancelled() {
        use crate::operator::utils::rpc_util::{RetryConfig, RpcClientWithRetry};
        use crate::storage::common::storage::{mock::MockStorage, Storage};
        use solana_commitment_config::CommitmentConfig;
        use std::sync::Arc;

        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let rpc_client = Arc::new(RpcClientWithRetry::with_retry_config(
            "http://localhost:8899".to_string(),
            RetryConfig::default(),
            CommitmentConfig::confirmed(),
        ));
        let channel_rpc = rpc_client.clone();
        let config = make_operator_config();
        let ct = CancellationToken::new();
        ct.cancel(); // pre-cancel so the loop exits immediately

        let result = run_reconciliation(
            storage,
            config,
            rpc_client,
            channel_rpc,
            solana_sdk::pubkey::Pubkey::new_unique(),
            None,
            None,
            ct,
            SolvencyFence::closed(),
        )
        .await;
        assert!(
            result.is_ok(),
            "pre-cancelled reconciliation should return Ok"
        );
    }

    // ── evaluate_insolvency (pure) ────────────────────────────────────

    #[test]
    fn balanced_is_none() {
        assert!(evaluate_insolvency(1000, 1000, 0, 0).is_none());
    }

    #[test]
    fn over_custody_is_none() {
        // Custody richer than supply is the benign direction.
        assert!(evaluate_insolvency(2000, 1000, 0, 0).is_none());
    }

    #[test]
    fn supply_excess_within_envelope_is_none() {
        // supply - custody = 100, envelope 100 -> within.
        assert!(evaluate_insolvency(900, 1000, 100, 0).is_none());
    }

    #[test]
    fn supply_excess_beyond_envelope_breaches() {
        // The over-issuance case: supply exceeds custody beyond the envelope.
        let b = evaluate_insolvency(900, 1001, 100, 0).expect("must breach");
        assert_eq!(b.supply_gap, 101);
    }

    #[test]
    fn boundary_equal_to_envelope_plus_tolerance_is_none() {
        // gap exactly envelope+tolerance is within (strict greater-than).
        assert!(evaluate_insolvency(900, 1000, 90, 10).is_none());
        assert!(evaluate_insolvency(900, 1001, 90, 10).is_some());
    }

    #[test]
    fn zero_envelope_zero_tolerance_flags_one_unit() {
        assert!(evaluate_insolvency(1000, 1001, 0, 0).is_some());
    }

    #[test]
    fn envelope_plus_tolerance_saturates_no_wrap() {
        // A huge envelope plus tolerance must saturate to u64::MAX, never wrap to
        // a tiny allowance that would over-halt on a 1-unit gap.
        assert!(evaluate_insolvency(0, 1, u64::MAX, 1).is_none());
    }

    #[test]
    fn insolvency_tolerance_raw_scales_and_saturates() {
        assert_eq!(insolvency_tolerance_raw(10_000, 10), 10);
        assert_eq!(insolvency_tolerance_raw(1_000_000, 1), 100);
        assert_eq!(insolvency_tolerance_raw(0, 100), 0);
        // A large bps against max custody must saturate, not wrap down.
        assert_eq!(insolvency_tolerance_raw(u64::MAX, u16::MAX), u64::MAX);
    }

    #[test]
    fn insolvency_delta_bps_saturates_on_small_custody() {
        assert_eq!(insolvency_delta_bps(10_000, 100), 100);
        assert_eq!(insolvency_delta_bps(0, 5), u64::MAX);
        // A huge gap over a tiny custody overflows u64 in bps; saturate, don't wrap.
        assert_eq!(insolvency_delta_bps(1, u64::MAX), u64::MAX);
    }

    #[test]
    fn envelope_to_u64_maps_exact_negative_overflow() {
        use bigdecimal::BigDecimal;
        assert_eq!(envelope_to_u64(&BigDecimal::from(1500u64)), 1500);
        // A negative can't arise from a sum, but must clamp to 0 defensively.
        assert_eq!(envelope_to_u64(&BigDecimal::from(-5i64)), 0);
        // An over-u64 sum reports u64::MAX, which only ever enlarges the envelope.
        let over = BigDecimal::from(u64::MAX) + BigDecimal::from(1u64);
        assert_eq!(envelope_to_u64(&over), u64::MAX);
    }

    // -- evaluate_liability_shortfall and ledger mapping (pure) --

    #[test]
    fn evaluate_liability_shortfall_table() {
        let gap = |c, l, t| evaluate_liability_shortfall(c, l, t).map(|b| b.gap);
        assert_eq!(gap(100, 100, 0), None);
        assert_eq!(gap(200, 100, 0), None, "custody richer is benign");
        assert_eq!(gap(100, 110, 10), None, "gap equal to tolerance is within");
        assert_eq!(gap(100, 111, 10), Some(11));
        assert_eq!(gap(0, 1, 0), Some(1), "zero custody with liabilities flags");
        assert_eq!(gap(0, u64::MAX.into(), u64::MAX), None);
        let b = evaluate_liability_shortfall(100, 111, 10).unwrap();
        assert_eq!((b.liabilities, b.tolerance), (111, 10));
    }

    #[test]
    fn ledger_net_keeps_the_real_amount_outside_the_u64_range() {
        use bigdecimal::BigDecimal;
        assert_eq!(
            ledger_liability(&ledger_row("m", 500, 200)),
            NetBalance::Exact(300)
        );
        assert_eq!(
            ledger_liability(&ledger_row("m", 100, 200)),
            NetBalance::Negative(BigDecimal::from(-100))
        );
        let over = MintDbBalance {
            total_deposits: BigDecimal::from(u64::MAX) + BigDecimal::from(1u64),
            ..ledger_row("m", 0, 0)
        };
        assert_eq!(
            ledger_liability(&over),
            NetBalance::Overflow(u128::from(u64::MAX) + 1)
        );
    }

    /// Withdrawals above deposits leave the debt unknown: no strike and no reset, while the
    /// supply arm still judges the mint.
    #[tokio::test]
    async fn an_overdrawn_ledger_holds_the_liability_streak_and_keeps_the_supply_check() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 150).await;
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 200)]);
        let config = recon_config_zero_tolerance();
        let mut counters = BreachCounters {
            liability: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let (mut halted, mut input_dark) = (false, 0);

        // Behind the custody slot nothing is counted against the ledger yet.
        seed_checkpoint(&env.mock, 0);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(input_dark, 0, "a ledger still catching up is not judged");

        seed_checkpoint(&env.mock, 1);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(input_dark, 1, "a covered negative total is a missing input");
        assert_eq!(counters.liability, HashMap::from([(mint, 2)]), "held");
        assert_eq!(counters.supply, HashMap::from([(mint, 2)]), "still judged");
        assert_eq!(env.fence.state(), FenceState::Closed);
    }

    /// A lagging check cannot judge the ledger, so it neither adds to a negative total's streak
    /// nor clears it, even when the rows indexed so far look positive.
    #[tokio::test]
    async fn a_lagging_check_keeps_an_overdrawn_ledgers_streak() {
        let mint = Pubkey::new_unique();
        let overdrawn = ledger_row(&mint.to_string(), 100, 200);
        let looks_positive = ledger_row(&mint.to_string(), 300, 200);
        let config = recon_config_zero_tolerance();
        let (caught_up, lagging) = (1, 0);
        for lagging_row in [overdrawn.clone(), looks_positive] {
            let env = tick_env(mint, 100, 100).await;
            let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
            for (checkpoint, row, streak) in [
                (caught_up, &overdrawn, 1),
                (lagging, &lagging_row, 1),
                (caught_up, &overdrawn, 2),
                (lagging, &lagging_row, 2),
                (caught_up, &overdrawn, 3),
            ] {
                assert!(!halted);
                seed_checkpoint(&env.mock, checkpoint);
                env.mock.set_mint_balances(vec![row.clone()]);
                one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
                assert_eq!(input_dark, streak);
            }
            assert!(halted);
        }
    }

    /// A caught-up check with no negative total ends the streak, and lagging checks after it
    /// clear other failures again.
    #[tokio::test]
    async fn a_caught_up_check_ends_an_overdrawn_ledgers_streak() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);

        seed_checkpoint(&env.mock, 1);
        for (deposited, streak) in [(100, 1), (300, 0)] {
            env.mock
                .set_mint_balances(vec![ledger_row(&mint.to_string(), deposited, 200)]);
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
            assert_eq!(input_dark, streak);
        }

        let envelope_read = "get_in_flight_amounts_by_mint";
        env.mock.set_should_fail(envelope_read, true);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(input_dark, 1);
        env.mock.set_should_fail(envelope_read, false);
        seed_checkpoint(&env.mock, 0);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(input_dark, 0, "no negative total is outstanding");
    }

    /// Lag alone holds the streak, but a read that fails on a lagging check is still a strike.
    #[tokio::test]
    async fn a_failed_read_on_a_lagging_check_still_counts() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 100, 100).await;
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 200)]);
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);

        seed_checkpoint(&env.mock, 1);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(input_dark, 1);

        // Unlike a failed envelope read, a failed supply read does not end the check early.
        set_input_failing(&mut env, Input::ChannelSupply, true).await;
        seed_checkpoint(&env.mock, 0);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(input_dark, 2);
    }

    /// A lagging check adds no strike, but a halt whose write failed must not wait for the
    /// ledger to catch up, and it still names the mint to repair.
    #[tokio::test]
    async fn a_lagging_check_still_lands_a_due_halt() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 200)]);
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);

        seed_checkpoint(&env.mock, 1);
        env.mock.set_should_fail("set_outage_halt", true);
        for _ in 0..INPUT_DARK_HALT_TICKS {
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        }
        assert!(!halted, "the write failed");

        env.mock.set_should_fail("set_outage_halt", false);
        seed_checkpoint(&env.mock, 0);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert!(halted);
        let halt = env.storage.is_reconciliation_halted().await.unwrap();
        let reason = halt.expect("halt set").reason;
        let finding = format!("ledger withdrawals exceed deposits for {mint} (net -100)");
        assert!(reason.contains(&finding), "{reason}");
    }

    /// A mint whose row lands between the custody read and the ledger read was never read on
    /// chain, so the check says nothing about it: no strike and no reset, and the fence stays
    /// closed until a check that covers it.
    #[tokio::test]
    async fn a_mint_added_during_the_check_waits_for_the_next_one() {
        use crate::operator::escrow_sweep::tests::{mock_channel_clock, mock_multiple_accounts};
        let (known, late) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut env = tick_env(known, 100, 100).await;
        env.custody.reset();
        mock_channel_clock(&mut env.custody, 1, vec![1], Some(1)).await;
        mock_multiple_accounts(
            &mut env.custody,
            HashMap::from([known, late].map(|m| (escrow_ata(m), escrow_ata_account(m, 100)))),
            vec![1],
            Arc::new(std::sync::Mutex::new(Vec::new())),
        )
        .await;
        seed_checkpoint(&env.mock, 1);
        // The ledger lists the mint, the enumeration before it did not.
        env.mock.set_mint_balances(vec![
            ledger_row(&known.to_string(), 100, 0),
            ledger_row(&late.to_string(), 100, 0),
        ]);
        let config = recon_config_zero_tolerance();
        let streak = HashMap::from([(late, 1)]);
        let mut counters = BreachCounters {
            supply: streak.clone(),
            liability: streak.clone(),
            ..Default::default()
        };
        let (mut halted, mut input_dark) = (false, 0);

        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert_eq!(counters.supply, streak);
        assert_eq!(counters.liability, streak);
        assert_eq!(input_dark, 1, "a check that skipped a mint is incomplete");
        assert_eq!(env.fence.state(), FenceState::Closed);

        seed_mints(&env.mock, &[late]).await;
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert!(counters.supply.is_empty() && counters.liability.is_empty());
        assert_eq!(input_dark, 0);
        assert_eq!(env.fence.state(), FenceState::Open);
    }

    /// Three checks in a row halt as an outage that names the mint and the amount.
    #[tokio::test]
    async fn an_overdrawn_ledger_halts_as_an_outage_on_the_third_check() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 200)]);
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);

        for _ in 0..INPUT_DARK_HALT_TICKS {
            assert!(!halted);
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
            assert_eq!(env.fence.state(), FenceState::Closed);
        }

        let halt = env.storage.is_reconciliation_halted().await.unwrap();
        let halt = halt.expect("halt set");
        assert!(!halt.insolvency, "nothing is proven stolen");
        assert!(
            halt.reason.contains(&format!("{mint} (net -100)")),
            "{}",
            halt.reason
        );
    }

    /// One overdrawn mint must not blind the drain check on the others: the short mint still
    /// halts as an insolvency on the tick the outage would have halted.
    #[tokio::test]
    async fn an_overdrawn_mint_does_not_hide_a_drain_of_another() {
        let (overdrawn, drained) = (Pubkey::new_unique(), Pubkey::new_unique());
        let env = tick_env(drained, 100, 0).await;
        seed_checkpoint(&env.mock, 1);
        seed_mints(&env.mock, &[overdrawn]).await;
        env.mock.set_mint_balances(vec![
            ledger_row(&overdrawn.to_string(), 100, 200),
            ledger_row(&drained.to_string(), 200, 0),
        ]);
        let config = recon_config_zero_tolerance();
        let mut counters = BreachCounters {
            liability: HashMap::from([(overdrawn, 1)]),
            ..Default::default()
        };
        let (mut halted, mut input_dark) = (false, 0);

        for _ in 0..HALT_CONFIRM_TICKS {
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        }

        let halt = env.storage.is_reconciliation_halted().await.unwrap();
        let halt = halt.expect("halt set");
        assert!(halt.insolvency);
        assert!(
            halt.reason.contains(&drained.to_string()),
            "{}",
            halt.reason
        );
        assert_eq!(
            counters.liability,
            HashMap::from([(overdrawn, 1), (drained, HALT_CONFIRM_TICKS)])
        );
    }

    // ── halt layer (persistence + actions), driven directly ───────────

    fn recon_config_zero_tolerance() -> OperatorConfig {
        OperatorConfig {
            reconciliation_tolerance_bps: 0,
            ..make_operator_config()
        }
    }

    fn seed_pending_withdrawal(mock: &MockStorage, id: i64, nonce: i64) {
        use crate::storage::common::models::{DbTransaction, TransactionStatus, TransactionType};
        use chrono::Utc;
        let now = Utc::now();
        mock.pending_transactions
            .lock()
            .unwrap()
            .push(DbTransaction {
                id,
                signature: format!("wd_{id}"),
                trace_id: format!("trace_{id}"),
                slot: 1,
                initiator: "init".to_string(),
                recipient: "recip".to_string(),
                mint: "mint".to_string(),
                amount: TokenAmount(1),
                memo: None,
                transaction_type: TransactionType::Withdrawal,
                withdrawal_nonce: Some(nonce),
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
    }

    // (custody, db_mints, supply, envelope, mint) for the halt-path tests.
    type BreachMaps = (
        HashMap<Pubkey, u64>,
        HashSet<Pubkey>,
        HashMap<Pubkey, u64>,
        HashMap<Pubkey, u64>,
        Pubkey,
    );

    /// custody 900, supply 1200, envelope 100 -> supply-driven breach.
    fn breach_maps() -> BreachMaps {
        let mint = Pubkey::new_unique();
        let custody = HashMap::from([(mint, 900u64)]);
        let db_mints = HashSet::from([mint]);
        let supply = HashMap::from([(mint, 1200u64)]);
        let envelope = HashMap::from([(mint, 100u64)]);
        (custody, db_mints, supply, envelope, mint)
    }

    #[tokio::test]
    async fn single_beyond_envelope_tick_does_not_halt() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let (custody, db_mints, supply, envelope, _mint) = breach_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        evaluate_and_maybe_halt(
            &storage,
            &recon_config_zero_tolerance(),
            &None,
            &test_webhook_client(),
            &custody,
            1,
            &HashMap::new(),
            &db_mints,
            &supply,
            &envelope,
            &HashMap::new(),
            None,
            &mut counters,
            &mut halted,
            &SolvencyFence::closed(),
        )
        .await;

        assert!(!halted, "one breach must not halt");
        assert!(storage.is_reconciliation_halted().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn three_consecutive_breaches_halt() {
        use private_channel_metrics::{HealthConfig, HealthState};
        let mock = MockStorage::new();
        seed_pending_withdrawal(&mock, 1, 1);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let health_state = HealthState::new(HealthConfig::operator());
        let health = Some(health_state.clone());
        let (custody, db_mints, supply, envelope, _mint) = breach_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let config = recon_config_zero_tolerance();

        for _ in 0..3 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &health,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert!(halted, "the 3rd consecutive breach must halt");
        assert!(storage.is_reconciliation_halted().await.unwrap().is_some());
        // Quarantine flipped the active withdrawal.
        let rows = mock.pending_transactions.lock().unwrap();
        assert_eq!(
            rows[0].status,
            crate::storage::common::models::TransactionStatus::ManualReview
        );
        // Forced unhealthy fired.
        assert!(!health_state.is_healthy());
    }

    #[tokio::test]
    async fn within_envelope_tick_resets_counter() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let config = recon_config_zero_tolerance();
        let (custody, db_mints, supply, envelope, mint) = breach_maps();
        // A clean map: supply matches custody, no gap.
        let clean_supply = HashMap::from([(mint, 900u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let webhook = test_webhook_client();

        // breach, breach, clean (reset), breach => no halt.
        for supply in [&supply, &supply, &clean_supply, &supply] {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &webhook,
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert!(
            !halted,
            "a clean tick between breaches must reset the counter"
        );
    }

    #[tokio::test]
    async fn errored_read_tick_holds_counter() {
        // Model the loop's behavior: on a read error, perform_reconciliation_check
        // returns before evaluate runs, so the counters are simply not touched.
        // breach, [error tick: skip], breach, breach => halts on the 3rd breach.
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let config = recon_config_zero_tolerance();
        let (custody, db_mints, supply, envelope, _mint) = breach_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for _ in 0..2 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }
        // "error tick" -> evaluate is not called; counters hold at 2.
        assert!(!halted);
        evaluate_and_maybe_halt(
            &storage,
            &config,
            &None,
            &test_webhook_client(),
            &custody,
            1,
            &HashMap::new(),
            &db_mints,
            &supply,
            &envelope,
            &HashMap::new(),
            None,
            &mut counters,
            &mut halted,
            &SolvencyFence::closed(),
        )
        .await;
        assert!(halted, "held counter reaches 3 and halts");
    }

    #[tokio::test]
    async fn halt_is_idempotent() {
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let config = recon_config_zero_tolerance();
        let (custody, db_mints, supply, envelope, _mint) = breach_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for _ in 0..3 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }
        assert!(halted);

        // A new active withdrawal arrives after the halt; a 4th breach tick must
        // NOT re-quarantine it (set-once guard).
        seed_pending_withdrawal(&mock, 99, 5);
        evaluate_and_maybe_halt(
            &storage,
            &config,
            &None,
            &test_webhook_client(),
            &custody,
            1,
            &HashMap::new(),
            &db_mints,
            &supply,
            &envelope,
            &HashMap::new(),
            None,
            &mut counters,
            &mut halted,
            &SolvencyFence::closed(),
        )
        .await;

        let rows = mock.pending_transactions.lock().unwrap();
        let fresh = rows.iter().find(|t| t.id == 99).unwrap();
        assert_eq!(
            fresh.status,
            crate::storage::common::models::TransactionStatus::Pending,
            "a post-halt row must not be re-quarantined"
        );
    }

    #[tokio::test]
    async fn zero_custody_mint_enumerated_via_db_set_halts() {
        // A mint with outstanding supply but no custody entry (blocked, or the
        // escrow holds none of it) is enumerated from the DB mint set, evaluated
        // with custody defaulting to 0, and still trips the halt.
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let mint = Pubkey::new_unique();
        let custody: HashMap<Pubkey, u64> = HashMap::new();
        let db_mints = HashSet::from([mint]);
        let supply = HashMap::from([(mint, 500u64)]);
        let envelope = HashMap::from([(mint, 100u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let config = recon_config_zero_tolerance();

        for _ in 0..3 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert!(
            halted,
            "a zero-custody mint from the DB set must still halt"
        );
        assert!(storage.is_reconciliation_halted().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn breaches_are_counted_per_mint_not_globally() {
        // Three breach ticks spread across two mints must NOT halt: a global
        // counter would reach 3, but per-mint counters peak at 2 (mint A) and 1
        // (mint B), with A reset on its clean third tick.
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let config = recon_config_zero_tolerance();
        let a = Pubkey::new_unique();
        let b = Pubkey::new_unique();
        let custody = HashMap::from([(a, 900u64), (b, 900u64)]);
        let db_mints = HashSet::from([a, b]);
        let envelope = HashMap::from([(a, 100u64), (b, 100u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let webhook = test_webhook_client();

        let t1 = HashMap::from([(a, 1200u64), (b, 900u64)]); // A breaches, B clean
        let t2 = HashMap::from([(a, 1200u64), (b, 900u64)]); // A breaches, B clean
        let t3 = HashMap::from([(a, 900u64), (b, 1200u64)]); // A clean (reset), B breaches
        for supply in [&t1, &t2, &t3] {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &webhook,
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert!(!halted, "per-mint counters must not aggregate across mints");
        assert_eq!(counters.supply.get(&b).copied(), Some(1));
        assert_eq!(
            counters.supply.get(&a).copied(),
            None,
            "A reset on its clean tick"
        );
    }

    #[tokio::test]
    async fn one_mint_supply_read_failure_does_not_block_another_mints_halt() {
        // Mint A is omitted from the supply map (its read failed this tick); mint
        // B is over-issued. A's failure must not suppress B's halt.
        let mock = MockStorage::new();
        let storage = Arc::new(Storage::Mock(mock));
        let config = recon_config_zero_tolerance();
        let a = Pubkey::new_unique();
        let b = Pubkey::new_unique();
        let custody = HashMap::from([(a, 900u64), (b, 900u64)]);
        let db_mints = HashSet::from([a, b]);
        let envelope = HashMap::from([(a, 100u64), (b, 100u64)]);
        let supply = HashMap::from([(b, 1200u64)]); // A absent: read failed
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let webhook = test_webhook_client();

        for _ in 0..3 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &webhook,
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert!(
            halted,
            "a failed supply read on one mint must not block another"
        );
        assert_eq!(counters.supply.get(&b).copied(), Some(3));
    }

    // -- liability arm at the halt layer --

    // (custody, mints, supply, envelope, liabilities, mint) for the liability tests.
    type LiabilityMaps = (
        HashMap<Pubkey, u64>,
        HashSet<Pubkey>,
        HashMap<Pubkey, u64>,
        HashMap<Pubkey, u64>,
        HashMap<Pubkey, u64>,
        Pubkey,
    );

    /// custody 100, supply 100, envelope 100, liabilities 200: supply clean, custody short.
    fn liability_maps() -> LiabilityMaps {
        let mint = Pubkey::new_unique();
        (
            HashMap::from([(mint, 100u64)]),
            HashSet::from([mint]),
            HashMap::from([(mint, 100u64)]),
            HashMap::from([(mint, 100u64)]),
            HashMap::from([(mint, 200u64)]),
            mint,
        )
    }

    /// Ledger totals that all fit in a u64.
    fn exact(liabilities: &HashMap<Pubkey, u64>) -> HashMap<Pubkey, NetBalance> {
        liabilities
            .iter()
            .map(|(mint, owed)| (*mint, NetBalance::Exact(*owed)))
            .collect()
    }

    /// One halt-layer tick at custody slot 1 with no health state.
    #[allow(clippy::too_many_arguments)]
    async fn halt_tick(
        storage: &Arc<Storage>,
        config: &OperatorConfig,
        custody: &HashMap<Pubkey, u64>,
        mints: &HashSet<Pubkey>,
        supply: &HashMap<Pubkey, u64>,
        envelope: &HashMap<Pubkey, u64>,
        liabilities: Option<&HashMap<Pubkey, u64>>,
        counters: &mut BreachCounters,
        halted: &mut bool,
    ) {
        let liabilities = liabilities.map(exact);
        evaluate_and_maybe_halt(
            storage,
            config,
            &None,
            &test_webhook_client(),
            custody,
            1,
            &HashMap::new(),
            mints,
            supply,
            envelope,
            &HashMap::new(),
            liabilities.as_ref(),
            counters,
            halted,
            &SolvencyFence::closed(),
        )
        .await;
    }

    async fn halt_reason(storage: &Arc<Storage>) -> String {
        storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("halt set")
            .reason
    }

    #[tokio::test]
    async fn pending_deposit_masked_drain_halts_on_liability_arm() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = recon_config_zero_tolerance();
        let (custody, mints, supply, envelope, liabilities, mint) = liability_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for _ in 0..3 {
            assert!(!halted);
            halt_tick(
                &storage,
                &config,
                &custody,
                &mints,
                &supply,
                &envelope,
                Some(&liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
            assert!(counters.supply.is_empty(), "supply arm stays clean");
        }

        assert!(halted);
        let reason = halt_reason(&storage).await;
        assert!(reason.contains("short of ledger liabilities"), "{reason}");
        assert!(!reason.contains("supply by"), "{reason}");
        assert!(reason.contains(&mint.to_string()), "{reason}");
        assert_eq!(counters.liability.get(&mint).copied(), Some(3));
    }

    /// A liability halt names the slot the breaching mint's custody was read at, not the highest.
    #[tokio::test]
    async fn liability_halt_reason_names_the_mints_own_slot() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let (custody, mints, supply, envelope, liabilities, mint) = liability_maps();
        let mut counters = BreachCounters {
            liability: HashMap::from([(mint, HALT_CONFIRM_TICKS - 1)]),
            ..Default::default()
        };
        let mut halted = false;

        evaluate_and_maybe_halt(
            &storage,
            &recon_config_zero_tolerance(),
            &None,
            &test_webhook_client(),
            &custody,
            11,
            &HashMap::from([(mint, 10)]),
            &mints,
            &supply,
            &envelope,
            &HashMap::new(),
            Some(&exact(&liabilities)),
            &mut counters,
            &mut halted,
            &SolvencyFence::closed(),
        )
        .await;

        assert!(halted);
        let reason = halt_reason(&storage).await;
        assert!(reason.contains("at slot 10 "), "{reason}");
    }

    #[tokio::test]
    async fn unknown_liabilities_hold_liability_counter() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = recon_config_zero_tolerance();
        let (custody, mints, supply, envelope, liabilities, mint) = liability_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for known in [Some(&liabilities), Some(&liabilities), None] {
            halt_tick(
                &storage,
                &config,
                &custody,
                &mints,
                &supply,
                &envelope,
                known,
                &mut counters,
                &mut halted,
            )
            .await;
        }
        assert!(!halted);
        assert_eq!(
            counters.liability.get(&mint).copied(),
            Some(2),
            "held, not reset"
        );

        halt_tick(
            &storage,
            &config,
            &custody,
            &mints,
            &supply,
            &envelope,
            Some(&liabilities),
            &mut counters,
            &mut halted,
        )
        .await;
        assert!(halted, "the held count reaches 3 on the next breach");
        assert!(counters.supply.is_empty());
    }

    #[tokio::test]
    async fn clean_liability_tick_resets_only_its_counter() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = recon_config_zero_tolerance();
        let (custody, db_mints, supply, envelope, mint) = breach_maps();
        let short = HashMap::from([(mint, 2000u64)]);
        let covered = HashMap::from([(mint, 900u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for liabilities in [&short, &short, &covered] {
            halt_tick(
                &storage,
                &config,
                &custody,
                &db_mints,
                &supply,
                &envelope,
                Some(liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
        }

        assert!(halted, "the supply arm reaches 3 on its own");
        assert!(halt_reason(&storage).await.contains("supply by"));
        assert_eq!(counters.supply.get(&mint).copied(), Some(3));
        assert_eq!(
            counters.liability.get(&mint).copied(),
            None,
            "reset by the clean tick"
        );
    }

    #[tokio::test]
    async fn liability_halt_webhook_reports_liabilities() {
        let mut server = mockito::Server::new_async().await;
        let hook = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(serde_json::json!({
                "on_chain_balance": 100,
                "db_balance": 200,
                "delta_bps": 10_000,
            })))
            .with_status(200)
            .expect(1)
            .create_async()
            .await;
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(server.url()),
            ..recon_config_zero_tolerance()
        };
        let (custody, mints, supply, envelope, liabilities, _mint) = liability_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for _ in 0..3 {
            halt_tick(
                &storage,
                &config,
                &custody,
                &mints,
                &supply,
                &envelope,
                Some(&liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
        }

        assert!(halted);
        hook.assert_async().await;
    }

    #[tokio::test]
    async fn liability_tolerance_boundary_with_nonzero_bps() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = OperatorConfig {
            reconciliation_tolerance_bps: 100,
            ..make_operator_config()
        };
        let mint = Pubkey::new_unique();
        let custody = HashMap::from([(mint, 10_000u64)]);
        let mints = HashSet::from([mint]);
        let supply = HashMap::from([(mint, 10_000u64)]);
        let envelope = HashMap::new();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        let at_tolerance = HashMap::from([(mint, 10_100u64)]);
        halt_tick(
            &storage,
            &config,
            &custody,
            &mints,
            &supply,
            &envelope,
            Some(&at_tolerance),
            &mut counters,
            &mut halted,
        )
        .await;
        assert!(
            counters.liability.is_empty(),
            "gap equal to tolerance never counts"
        );

        let past_tolerance = HashMap::from([(mint, 10_101u64)]);
        halt_tick(
            &storage,
            &config,
            &custody,
            &mints,
            &supply,
            &envelope,
            Some(&past_tolerance),
            &mut counters,
            &mut halted,
        )
        .await;
        assert_eq!(counters.liability.get(&mint).copied(), Some(1));
    }

    #[tokio::test]
    async fn liability_breach_on_one_mint_never_touches_another() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = recon_config_zero_tolerance();
        let (a, b) = (Pubkey::new_unique(), Pubkey::new_unique());
        let custody = HashMap::from([(a, 100u64), (b, 100u64)]);
        let mints = HashSet::from([a, b]);
        let supply = HashMap::from([(a, 100u64)]); // B's supply read failed
        let envelope = HashMap::new();
        let liabilities = HashMap::from([(a, 200u64), (b, 100u64)]);
        let mut counters = BreachCounters {
            supply: HashMap::from([(b, 2)]),
            ..Default::default()
        };
        let mut halted = false;

        for _ in 0..3 {
            halt_tick(
                &storage,
                &config,
                &custody,
                &mints,
                &supply,
                &envelope,
                Some(&liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
        }

        assert!(halted);
        let reason = halt_reason(&storage).await;
        assert!(
            reason.contains(&a.to_string()) && !reason.contains(&b.to_string()),
            "{reason}"
        );
        assert_eq!(counters.liability, HashMap::from([(a, 3)]));
        assert_eq!(
            counters.supply,
            HashMap::from([(b, 2)]),
            "B's held supply count is untouched"
        );
    }

    #[tokio::test]
    async fn both_arms_breaching_one_mint_halt_once_with_supply_reason() {
        let mut server = mockito::Server::new_async().await;
        let hook = server
            .mock("POST", "/")
            .with_status(200)
            .expect(1)
            .create_async()
            .await;
        let mock = MockStorage::new();
        seed_pending_withdrawal(&mock, 1, 1);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(server.url()),
            ..recon_config_zero_tolerance()
        };
        let (custody, db_mints, supply, envelope, mint) = breach_maps();
        let liabilities = HashMap::from([(mint, 2000u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for _ in 0..4 {
            halt_tick(
                &storage,
                &config,
                &custody,
                &db_mints,
                &supply,
                &envelope,
                Some(&liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
        }

        assert!(halted);
        assert_eq!(mock.calls("set_reconciliation_halt"), 1, "one flag write");
        assert_eq!(
            mock.calls("quarantine_active_withdrawals"),
            1,
            "one quarantine"
        );
        assert!(
            halt_reason(&storage).await.contains("supply by"),
            "supply arm is checked first"
        );
        assert_eq!(counters.supply.get(&mint).copied(), Some(4));
        assert_eq!(counters.liability.get(&mint).copied(), Some(4));
        hook.assert_async().await;
    }

    #[tokio::test]
    async fn durable_halt_suppresses_liability_trip() {
        let mut server = mockito::Server::new_async().await;
        let hook = server
            .mock("POST", "/")
            .with_status(200)
            .expect(0)
            .create_async()
            .await;
        let mock = MockStorage::new();
        seed_pending_withdrawal(&mock, 1, 1);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        storage.set_reconciliation_halt("prior halt").await.unwrap();
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(server.url()),
            ..recon_config_zero_tolerance()
        };
        let (custody, mints, supply, envelope, liabilities, mint) = liability_maps();
        // The insolvency halt is in force, as the tick's resync would have found it.
        let mut counters = BreachCounters {
            insolvency_halted: true,
            ..Default::default()
        };
        let mut halted = true;

        for _ in 0..3 {
            halt_tick(
                &storage,
                &config,
                &custody,
                &mints,
                &supply,
                &envelope,
                Some(&liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
        }

        assert_eq!(halt_reason(&storage).await, "prior halt");
        assert_eq!(
            mock.calls("set_reconciliation_halt"),
            1,
            "only the seed wrote the flag"
        );
        assert_eq!(
            mock.pending_transactions.lock().unwrap()[0].status,
            crate::storage::common::models::TransactionStatus::Pending
        );
        assert_eq!(
            counters.liability.get(&mint).copied(),
            Some(3),
            "evidence still counted"
        );
        hook.assert_async().await;
    }

    #[tokio::test]
    async fn custody_only_mint_has_zero_liabilities() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mint = Pubkey::new_unique();
        let custody = HashMap::from([(mint, 500u64)]);
        let mints = HashSet::from([mint]);
        let supply = HashMap::from([(mint, 500u64)]);
        let known = HashMap::new();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        halt_tick(
            &storage,
            &recon_config_zero_tolerance(),
            &custody,
            &mints,
            &supply,
            &HashMap::new(),
            Some(&known),
            &mut counters,
            &mut halted,
        )
        .await;

        assert!(counters.liability.is_empty());
        assert!(counters.supply.is_empty());
    }

    #[tokio::test]
    async fn ledger_only_mint_with_zero_custody_breaches() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = recon_config_zero_tolerance();
        let mint = Pubkey::new_unique();
        let custody = HashMap::new();
        let mints = HashSet::from([mint]);
        let supply = HashMap::from([(mint, 0u64)]);
        let liabilities = HashMap::from([(mint, 1u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for tick in 1..=3 {
            halt_tick(
                &storage,
                &config,
                &custody,
                &mints,
                &supply,
                &HashMap::new(),
                Some(&liabilities),
                &mut counters,
                &mut halted,
            )
            .await;
            assert_eq!(counters.liability.get(&mint).copied(), Some(tick));
        }

        assert!(halted);
        assert!(halt_reason(&storage)
            .await
            .contains("short of ledger liabilities"));
    }

    #[tokio::test]
    async fn liability_tolerance_is_taken_from_custody() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = OperatorConfig {
            reconciliation_tolerance_bps: 10_000,
            ..make_operator_config()
        };
        let mint = Pubkey::new_unique();
        let custody = HashMap::from([(mint, 1000u64)]);
        let mints = HashSet::from([mint]);
        let supply = HashMap::from([(mint, 1000u64)]);
        // Tolerance from custody is 1000 (gap 2000 breaches); from liabilities it would be 3000.
        let liabilities = HashMap::from([(mint, 3000u64)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        halt_tick(
            &storage,
            &config,
            &custody,
            &mints,
            &supply,
            &HashMap::new(),
            Some(&liabilities),
            &mut counters,
            &mut halted,
        )
        .await;

        assert_eq!(counters.liability.get(&mint).copied(), Some(1));
    }

    /// Escrow instance every tick in these tests reads custody for.
    fn test_instance() -> Pubkey {
        Pubkey::new_from_array([7; 32])
    }

    /// Mock escrow custody: `getMultipleAccounts` answers the test instance's SPL ATA for
    /// `mint` with `amount` at slot 1, and any other requested key as absent.
    async fn mock_custody_sweep(server: &mut mockito::Server, mint: Pubkey, amount: u64) {
        crate::operator::escrow_sweep::tests::mock_channel_clock(server, 1, vec![1], Some(1)).await;
        let held = escrow_ata_account(mint, amount);
        let ata = escrow_ata(mint).to_string();
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getMultipleAccounts"}),
            ))
            .with_status(200)
            .with_body_from_request(move |req| {
                let body: serde_json::Value = serde_json::from_slice(req.body().unwrap()).unwrap();
                let value: Vec<serde_json::Value> = body["params"][0]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|k| {
                        if k.as_str() == Some(ata.as_str()) {
                            held.clone()
                        } else {
                            serde_json::Value::Null
                        }
                    })
                    .collect();
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {"context": {"slot": 1}, "value": value}
                })
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
    }

    /// The test instance's SPL ATA for `mint`.
    fn escrow_ata(mint: Pubkey) -> Pubkey {
        spl_associated_token_account::get_associated_token_address_with_program_id(
            &test_instance(),
            &mint,
            &spl_token::id(),
        )
    }

    /// The `getMultipleAccounts` entry for the test instance's SPL ATA holding `amount` of `mint`.
    fn escrow_ata_account(mint: Pubkey, amount: u64) -> serde_json::Value {
        use base64::Engine as _;
        use spl_token::solana_program::program_option::COption;
        use spl_token::solana_program::program_pack::Pack;
        let account = spl_token::state::Account {
            mint,
            owner: test_instance(),
            amount,
            delegate: COption::None,
            state: spl_token::state::AccountState::Initialized,
            is_native: COption::None,
            delegated_amount: 0,
            close_authority: COption::None,
        };
        let mut buf = vec![0u8; spl_token::state::Account::LEN];
        account.pack_into_slice(&mut buf);
        serde_json::json!({
            "lamports": 2_039_280u64,
            "owner": spl_token::id().to_string(),
            "executable": false,
            "rentEpoch": 0,
            "space": buf.len(),
            "data": [base64::engine::general_purpose::STANDARD.encode(&buf), "base64"],
        })
    }

    /// Register mints in the `mints` table, the universe every ledger read groups over.
    async fn seed_mints(mock: &MockStorage, mints: &[Pubkey]) {
        let rows: Vec<_> = mints
            .iter()
            .map(|m| {
                crate::storage::common::storage::DbMint::new(
                    m.to_string(),
                    6,
                    spl_token::id().to_string(),
                    TokenAmount(1),
                )
            })
            .collect();
        mock.upsert_mints_batch(&rows).await.unwrap();
    }

    /// One ledger aggregate row as the balance query returns it.
    fn ledger_row(mint: &str, deposits: u64, withdrawals: u64) -> MintDbBalance {
        MintDbBalance {
            mint_address: mint.to_string(),
            token_program: spl_token::id().to_string(),
            total_deposits: bigdecimal::BigDecimal::from(deposits),
            total_withdrawals: bigdecimal::BigDecimal::from(withdrawals),
        }
    }

    /// Commit the escrow indexer's checkpoint under the key it really writes.
    fn seed_checkpoint(mock: &MockStorage, slot: u64) {
        mock.set_checkpoint(&program_key(ProgramType::Escrow), slot);
    }

    /// Channel slot the test clock's newest block sits at, and supply reads answer at.
    const CHANNEL_TIP: u64 = 100;

    /// Answer every channel `getAccountInfo` with an SPL mint at `supply`, at `CHANNEL_TIP`.
    async fn mock_channel_supply(server: &mut mockito::Server, supply: u64) {
        mock_channel_supply_at(server, supply, CHANNEL_TIP).await;
    }

    /// Answer every channel `getAccountInfo` with a channel mint at `supply`, read at `slot`.
    async fn mock_channel_supply_at(server: &mut mockito::Server, supply: u64, slot: u64) {
        use base64::Engine as _;
        let buf = private_channel_core::t22_fixtures::t22_mint(
            6,
            &Pubkey::new_unique(),
            None,
            Some(&Pubkey::new_unique()),
            supply,
        );
        let b64 = base64::engine::general_purpose::STANDARD.encode(&buf);
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getAccountInfo"}),
            ))
            .with_status(200)
            .with_body(format!(
                r#"{{"jsonrpc":"2.0","id":1,"result":{{"context":{{"slot":{slot}}},"value":{{"owner":"{prog}","lamports":1000000,"data":["{b64}","base64"],"executable":false,"rentEpoch":0}}}}}}"#,
                prog = spl_token_2022::id(),
            ))
            .create_async()
            .await;
    }

    /// A live channel clock: its newest block is `CHANNEL_TIP`, produced a second ago.
    async fn mock_fresh_channel_clock(server: &mut mockito::Server) {
        crate::operator::escrow_sweep::tests::mock_channel_clock(
            server,
            CHANNEL_TIP,
            vec![CHANNEL_TIP],
            Some(1),
        )
        .await;
    }

    /// One-attempt RPC client so a failing read ends the tick quickly.
    fn fast_rpc(url: String) -> Arc<RpcClientWithRetry> {
        use crate::operator::utils::rpc_util::RetryConfig;
        use solana_commitment_config::CommitmentConfig;
        Arc::new(RpcClientWithRetry::with_retry_config(
            url,
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::finalized(),
        ))
    }

    /// Mocked custody (one mint at slot 1), channel supply and storage for one tick.
    struct TickEnv {
        custody: mockito::ServerGuard,
        channel: mockito::ServerGuard,
        mock: MockStorage,
        storage: Arc<Storage>,
        fence: SolvencyFence,
        keys: Option<Arc<private_channel_confidential::Keys>>,
    }

    async fn tick_env(mint: Pubkey, custody: u64, supply: u64) -> TickEnv {
        let mut custody_server = mockito::Server::new_async().await;
        mock_custody_sweep(&mut custody_server, mint, custody).await;
        let mut channel = mockito::Server::new_async().await;
        mock_channel_supply(&mut channel, supply).await;
        mock_fresh_channel_clock(&mut channel).await;
        let mock = MockStorage::new();
        seed_mints(&mock, &[mint]).await;
        let storage = Arc::new(Storage::Mock(mock.clone()));
        TickEnv {
            custody: custody_server,
            channel,
            mock,
            storage,
            fence: SolvencyFence::closed(),
            keys: None,
        }
    }

    async fn run_tick(
        env: &TickEnv,
        config: &OperatorConfig,
        counters: &mut BreachCounters,
        halted: &mut bool,
        token: &CancellationToken,
    ) -> Result<(), OperatorError> {
        run_tick_tracking_dark(env, config, counters, halted, token, &mut 0).await
    }

    async fn run_tick_tracking_dark(
        env: &TickEnv,
        config: &OperatorConfig,
        counters: &mut BreachCounters,
        halted: &mut bool,
        token: &CancellationToken,
        dark_ticks: &mut u32,
    ) -> Result<(), OperatorError> {
        run_tick_full(env, config, counters, halted, token, dark_ticks, &mut 0).await
    }

    /// One tick with both the liability-dark and the input-dark counters supplied.
    async fn run_tick_full(
        env: &TickEnv,
        config: &OperatorConfig,
        counters: &mut BreachCounters,
        halted: &mut bool,
        token: &CancellationToken,
        dark_ticks: &mut u32,
        input_dark_ticks: &mut u32,
    ) -> Result<(), OperatorError> {
        perform_reconciliation_check(
            &env.storage,
            config,
            &fast_rpc(env.custody.url()),
            &fast_rpc(env.channel.url()),
            test_instance(),
            env.keys.as_deref(),
            &test_webhook_client(),
            &MaskedAlerts::default(),
            &None,
            &mut None,
            counters,
            halted,
            dark_ticks,
            input_dark_ticks,
            token,
            &env.fence,
            false,
        )
        .await
    }

    #[tokio::test]
    async fn ledger_rejects_unparseable_address() {
        let mock = MockStorage::new();
        mock.set_mint_balances(vec![ledger_row("not-a-pubkey", 0, 0)]);
        let storage = Arc::new(Storage::Mock(mock));

        let err = fetch_ledger(&storage, 1).await.unwrap_err();

        match err {
            OperatorError::InvalidPubkey { pubkey, .. } => assert_eq!(pubkey, "not-a-pubkey"),
            other => panic!("expected InvalidPubkey, got {other:?}"),
        }
    }

    /// A failed ledger read must skip the tick without halting or erasing either
    /// building breach counter, the same way a failed supply read does.
    #[tokio::test]
    async fn ledger_read_failure_returns_err_and_holds_counters() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 900, 1200).await;
        seed_checkpoint(&env.mock, 1);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 2000, 0)]);
        env.mock
            .set_should_fail("get_mint_balances_for_reconciliation", true);
        let mut counters = BreachCounters {
            supply: HashMap::from([(mint, 2)]),
            liability: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut halted = false;

        let res = run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await;

        assert!(res.is_err(), "a ledger read failure must fail the tick");
        assert_eq!(counters.supply, HashMap::from([(mint, 2)]));
        assert_eq!(counters.liability, HashMap::from([(mint, 2)]));
        assert!(!halted, "a failed ledger read must not halt");
        assert!(env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn ledger_is_read_at_the_custody_slot_when_checkpoint_covers_it() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(env.mock.last_reconciliation_slot(), Some(1));
        assert_eq!(counters.liability.get(&mint).copied(), Some(1));
        assert!(counters.supply.is_empty());
    }

    #[tokio::test]
    async fn absent_checkpoint_skips_wait_and_leaves_liabilities_unknown() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 1000).await;
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        // The wait alone, timed without the mocked RPC round trips around it.
        let started = std::time::Instant::now();
        let outcome = wait_for_ledger(&env.storage, 1, &CancellationToken::new()).await;
        assert_eq!(outcome, LedgerWait::Unknown);
        assert!(started.elapsed() < LEDGER_CATCHUP_TIMEOUT / 2, "no wait");
        env.mock.call_counts.lock().unwrap().clear();

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            env.mock.calls("get_committed_checkpoint"),
            1,
            "one read, no poll"
        );
        assert!(counters.liability.is_empty());
        assert_eq!(env.mock.last_reconciliation_slot(), Some(1));
        assert_eq!(counters.supply.get(&mint).copied(), Some(1));
    }

    #[tokio::test]
    async fn lagging_checkpoint_times_out_to_unknown() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 1000).await;
        seed_checkpoint(&env.mock, 0);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters {
            liability: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut halted = false;

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(counters.liability.get(&mint).copied(), Some(2), "held");
        assert!(!halted);
        assert_eq!(counters.supply.get(&mint).copied(), Some(1));
        assert!(env.mock.calls("get_committed_checkpoint") > 1, "it polled");
    }

    /// Answer channel `getAccountInfo` with a mint at `supply`, recording how many
    /// checkpoint reads the storage had served by the time the request arrived.
    async fn mock_channel_supply_recording(
        server: &mut mockito::Server,
        supply: u64,
        mock: MockStorage,
        seen: Arc<std::sync::Mutex<Vec<usize>>>,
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
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getAccountInfo"}),
            ))
            .with_status(200)
            .with_body_from_request(move |_| {
                seen.lock()
                    .unwrap()
                    .push(mock.calls("get_committed_checkpoint"));
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": {
                        "context": {"slot": CHANNEL_TIP},
                        "value": {
                            "owner": spl_token_2022::id().to_string(),
                            "lamports": 1_000_000u64,
                            "data": [b64, "base64"],
                            "executable": false,
                            "rentEpoch": 0,
                        }
                    }
                })
                .to_string()
                .into_bytes()
            })
            .create_async()
            .await;
    }

    #[tokio::test]
    async fn a_sub_tolerance_shortfall_is_reported_without_halting() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1000, 0).await;
        seed_checkpoint(&env.mock, 1);
        // Liabilities one unit over custody, against a tolerance of 10 bps of 1000.
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 1001, 0)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        run_tick(
            &env,
            &make_operator_config(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert!(!halted);
        assert!(counters.liability.is_empty(), "within tolerance, no breach");
        assert_eq!(
            OPERATOR_RECONCILIATION_LIABILITY_SHORTFALL
                .with_label_values(&[&mint.to_string()])
                .get(),
            1.0,
            "a shortfall the tolerance absorbs still has to be visible"
        );
    }

    /// No escrow balance can hold a total above u64::MAX, so it is a shortfall whatever the
    /// tolerance. The halt names the real figures; the webhook's u64 fields are capped.
    #[tokio::test]
    async fn a_ledger_total_above_the_u64_range_halts_whatever_the_tolerance() {
        use bigdecimal::BigDecimal;
        let custody = u64::MAX;
        let shortfall = 700u64;
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, custody, custody).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_mint_balances(vec![MintDbBalance {
            total_deposits: BigDecimal::from(custody) + BigDecimal::from(shortfall),
            ..ledger_row(&mint.to_string(), 0, 0)
        }]);
        let mut server = mockito::Server::new_async().await;
        let hook = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(serde_json::json!({
                "on_chain_balance": custody,
                "db_balance": u64::MAX,
            })))
            .with_status(200)
            .expect(1)
            .create_async()
            .await;
        let config = OperatorConfig {
            reconciliation_tolerance_bps: 10_000,
            reconciliation_webhook_url: Some(server.url()),
            ..make_operator_config()
        };
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);

        for tick in 1..=HALT_CONFIRM_TICKS {
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
            assert_eq!(counters.liability, HashMap::from([(mint, tick)]));
        }

        let halt = env.storage.is_reconciliation_halted().await.unwrap();
        let halt = halt.expect("halt set");
        assert!(halt.insolvency);
        let owed = u128::from(custody) + u128::from(shortfall);
        let figures = format!("short of ledger liabilities {owed} by {shortfall}");
        assert!(halt.reason.contains(&figures), "{}", halt.reason);
        assert_eq!(
            OPERATOR_RECONCILIATION_LIABILITY_SHORTFALL
                .with_label_values(&[&mint.to_string()])
                .get(),
            700.0
        );
        hook.assert_async().await;
    }

    #[tokio::test]
    async fn dark_ticks_advance_on_unknown_and_reset_on_covered() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_mints(&env.mock, &[mint]).await;
        let config = recon_config_zero_tolerance();
        let mut dark = 0;

        // No checkpoint at all: the arm cannot be pinned, twice.
        for _ in 0..2 {
            run_tick_tracking_dark(
                &env,
                &config,
                &mut BreachCounters::default(),
                &mut false,
                &CancellationToken::new(),
                &mut dark,
            )
            .await
            .unwrap();
        }
        assert_eq!(dark, 2, "each unpinnable tick is one dark tick");

        seed_checkpoint(&env.mock, 1);
        run_tick_tracking_dark(
            &env,
            &config,
            &mut BreachCounters::default(),
            &mut false,
            &CancellationToken::new(),
            &mut dark,
        )
        .await
        .unwrap();
        assert_eq!(dark, 0, "a covered tick rearms the arm");
    }

    #[tokio::test]
    async fn a_persistently_dark_arm_alerts_on_every_third_tick() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_mints(&env.mock, &[mint]).await;
        let mut webhook = mockito::Server::new_async().await;
        let posted = webhook
            .mock("POST", "/")
            .with_status(200)
            .expect(2)
            .create_async()
            .await;
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(webhook.url()),
            ..recon_config_zero_tolerance()
        };
        let mut dark = 0;

        // Six dark ticks: one alert at the third, one at the sixth, silence between.
        for _ in 0..6 {
            run_tick_tracking_dark(
                &env,
                &config,
                &mut BreachCounters::default(),
                &mut false,
                &CancellationToken::new(),
                &mut dark,
            )
            .await
            .unwrap();
        }

        assert_eq!(dark, 6);
        posted.assert_async().await;
    }

    #[tokio::test]
    async fn supply_is_read_before_the_ledger_wait() {
        let mint = Pubkey::new_unique();
        let mut custody_server = mockito::Server::new_async().await;
        mock_custody_sweep(&mut custody_server, mint, 100).await;
        let mock = MockStorage::new();
        seed_mints(&mock, &[mint]).await;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut channel = mockito::Server::new_async().await;
        mock_channel_supply_recording(&mut channel, 100, mock.clone(), seen.clone()).await;
        mock_fresh_channel_clock(&mut channel).await;
        let storage = Arc::new(Storage::Mock(mock.clone()));
        // A checkpoint stuck below the custody slot makes the wait spend its whole budget.
        seed_checkpoint(&mock, 0);
        mock.set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 0)]);
        let env = TickEnv {
            custody: custody_server,
            channel,
            mock,
            storage,
            fence: SolvencyFence::closed(),
            keys: None,
        };

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut BreachCounters::default(),
            &mut false,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        let seen = seen.lock().unwrap().clone();
        assert!(!seen.is_empty(), "the supply read must have happened");
        assert!(
            seen.iter().all(|&reads| reads == 0),
            "custody and supply must be read with no ledger wait between them, saw {seen:?}"
        );
        assert!(
            env.mock.calls("get_committed_checkpoint") > 1,
            "the wait must still have run, after the supply read"
        );
    }

    #[tokio::test]
    async fn mint_enumeration_survives_an_unknown_ledger() {
        let custody_mint = Pubkey::new_unique();
        let listed_only = Pubkey::new_unique();
        let env = tick_env(custody_mint, 100, 1000).await;
        // Known to the mints table only: no custody, no ledger row, no checkpoint.
        seed_mints(&env.mock, &[listed_only]).await;
        let mut counters = BreachCounters::default();

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut false,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(
            counters.supply.get(&listed_only).copied(),
            Some(1),
            "a mint the ledger read cannot enumerate must still be checked"
        );
    }

    #[tokio::test]
    async fn enumeration_read_failure_holds_counters_and_halt_flag() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 1000).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_should_fail("get_mint_addresses", true);
        let mut counters = BreachCounters {
            supply: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut halted = false;

        let result = run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await;

        assert!(result.is_err(), "the tick must surface the read failure");
        assert_eq!(counters.supply.get(&mint).copied(), Some(2), "held");
        assert!(!halted);
    }

    #[tokio::test]
    async fn cancelled_token_ends_wait_immediately() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 1000).await;
        seed_checkpoint(&env.mock, 0);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters {
            liability: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut halted = false;
        let token = CancellationToken::new();
        token.cancel();

        // The wait alone, timed without the mocked RPC round trips around it.
        let started = std::time::Instant::now();
        let outcome = wait_for_ledger(&env.storage, 1, &token).await;
        assert_eq!(outcome, LedgerWait::Cancelled);
        assert!(started.elapsed() < LEDGER_CATCHUP_TIMEOUT / 2);
        env.mock.call_counts.lock().unwrap().clear();

        let res = run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &token,
        )
        .await;

        assert!(
            res.is_ok(),
            "a cancelled wait ends the tick cleanly: {res:?}"
        );
        assert_eq!(
            env.mock.calls("get_committed_checkpoint"),
            1,
            "one poll, no wait"
        );
        assert_eq!(counters.liability, HashMap::from([(mint, 2)]));
        assert!(counters.supply.is_empty(), "nothing evaluated");
        assert_eq!(env.mock.last_reconciliation_slot(), None, "ledger not read");
        assert!(!halted);
    }

    #[tokio::test]
    async fn checkpoint_advanced_during_wait_is_covered() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 0);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        // The indexer commits the custody slot only after the tick's first poll.
        let writer = env.mock.clone();
        tokio::spawn(async move {
            while writer.calls("get_committed_checkpoint") == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            seed_checkpoint(&writer, 1);
        });
        let mut counters = BreachCounters::default();
        let mut halted = false;

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(counters.liability.get(&mint).copied(), Some(1));
        assert!(env.mock.calls("get_committed_checkpoint") >= 2);
    }

    #[tokio::test]
    async fn checkpoint_read_failing_every_poll_leaves_liabilities_unknown() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 1000).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_should_fail("get_committed_checkpoint", true);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters {
            liability: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut halted = false;
        let mut input_dark = 0;

        let res = run_tick_full(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
            &mut 0,
            &mut input_dark,
        )
        .await;

        assert!(res.is_ok(), "{res:?}");
        assert_eq!(counters.liability.get(&mint).copied(), Some(2), "held");
        assert_eq!(counters.supply.get(&mint).copied(), Some(1));
        assert!(!halted);
        assert_eq!(input_dark, 1, "an unreadable checkpoint is a missing input");
    }

    #[tokio::test]
    async fn transient_checkpoint_read_failure_then_covered() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_fail_times("get_committed_checkpoint", 2);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let mut input_dark = 0;

        run_tick_full(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
            &mut 0,
            &mut input_dark,
        )
        .await
        .unwrap();

        assert_eq!(counters.liability.get(&mint).copied(), Some(1));
        assert_eq!(
            input_dark, 0,
            "a read that recovers within the wait is not missing"
        );
    }

    #[tokio::test]
    async fn withdraw_checkpoint_does_not_cover_the_escrow_ledger() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        env.mock
            .set_checkpoint(&program_key(ProgramType::Withdraw), 1);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert!(counters.liability.is_empty());
        assert_eq!(env.mock.calls("get_committed_checkpoint"), 1);
    }

    /// Supply matches custody while a pending deposit pads the envelope, yet the
    /// escrow holds half of what it owes: three ticks halt on the liability arm.
    #[tokio::test]
    async fn reviewer_scenario_halts_over_three_ticks() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        let id = seed_orphan_deposit(&env.mock, &mint.to_string());
        env.mock
            .pending_transactions
            .lock()
            .unwrap()
            .iter_mut()
            .find(|t| t.id == id)
            .unwrap()
            .amount = TokenAmount(100);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 200, 0)]);
        let mut counters = BreachCounters::default();
        let mut halted = false;
        let config = recon_config_zero_tolerance();

        for _ in 0..3 {
            assert!(!halted);
            run_tick(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        }

        assert!(halted);
        let reason = env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("halt set")
            .reason;
        assert!(reason.contains("short of ledger liabilities"), "{reason}");
        assert!(counters.supply.is_empty(), "supply arm stayed clean");
    }

    #[tokio::test]
    async fn ledger_rows_enumerate_zero_and_withdrawal_rows() {
        let (a, b, c) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let env = tick_env(c, 100, 50).await;
        seed_checkpoint(&env.mock, 1);
        // The aggregate's universe includes the `mints` table, so a row there implies a row here.
        seed_mints(&env.mock, &[a, b]).await;
        env.mock.set_mint_balances(vec![
            ledger_row(&a.to_string(), 0, 0),
            ledger_row(&b.to_string(), 300, 300),
        ]);
        let mut counters = BreachCounters::default();
        let mut halted = false;

        run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

        assert_eq!(counters.supply, HashMap::from([(a, 1), (b, 1)]));
        assert!(counters.liability.is_empty());
    }

    /// A tick whose halt-input load fails (channel supply RPC down) must not
    /// halt, must not reset an existing breach counter, and must not set the
    /// flag: the evidence is held for the next finalized read rather than
    /// thrown away by a transient glitch.
    #[tokio::test]
    async fn supply_read_failure_holds_counters_and_does_not_halt() {
        use crate::operator::utils::rpc_util::{RetryConfig, RpcClientWithRetry};
        use solana_commitment_config::CommitmentConfig;

        let fast = || RetryConfig {
            max_attempts: 1,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(1),
        };

        let mint = Pubkey::new_unique();
        // Custody holds 900 on-chain; the ledger row only enumerates the mint.
        let mut custody_server = mockito::Server::new_async().await;
        mock_custody_sweep(&mut custody_server, mint, 900).await;

        let mock = MockStorage::new();
        seed_mints(&mock, &[mint]).await;
        mock.set_mint_balances(vec![ledger_row(&mint.to_string(), 0, 0)]);
        let storage = Arc::new(Storage::Mock(mock));

        let custody_rpc = Arc::new(RpcClientWithRetry::with_retry_config(
            custody_server.url(),
            fast(),
            CommitmentConfig::finalized(),
        ));
        // Channel RPC returns 503 for the supply getAccountInfo, so the halt-input
        // read fails deterministically (a transient error, not AccountNotFound).
        let mut channel_server = mockito::Server::new_async().await;
        channel_server
            .mock("POST", "/")
            .with_status(503)
            .create_async()
            .await;
        let channel_rpc = Arc::new(RpcClientWithRetry::with_retry_config(
            channel_server.url(),
            fast(),
            CommitmentConfig::finalized(),
        ));

        let config = OperatorConfig {
            reconciliation_tolerance_bps: 0,
            ..make_operator_config()
        };
        let webhook_client = test_webhook_client();
        let mut orphans = None;
        // A breach counter already building; a failed load must hold it intact.
        let mut counters = BreachCounters {
            supply: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut halted = false;

        let res = perform_reconciliation_check(
            &storage,
            &config,
            &custody_rpc,
            &channel_rpc,
            test_instance(),
            None,
            &webhook_client,
            &MaskedAlerts::default(),
            &None,
            &mut orphans,
            &mut counters,
            &mut halted,
            &mut 0,
            &mut 0,
            &CancellationToken::new(),
            &SolvencyFence::closed(),
            false,
        )
        .await;
        assert!(res.is_ok(), "tick should complete: {res:?}");

        // Load failed: no halt, flag unset, and the counter is HELD (not reset).
        assert!(!halted);
        assert_eq!(
            counters.supply.get(&mint).copied(),
            Some(2),
            "a read failure must hold the breach counter, not reset it"
        );
    }

    #[tokio::test]
    async fn halted_guard_is_resynced_from_durable_flag_each_tick() {
        // The in-memory guard is refreshed from the durable flag every tick, not
        // latched for the process lifetime: a manual clear (runbook) must let a
        // fresh insolvency re-trip, and a still-set flag keeps re-firing suppressed.
        use crate::operator::utils::rpc_util::{RetryConfig, RpcClientWithRetry};
        use solana_commitment_config::CommitmentConfig;

        // Unreachable RPC: the custody fetch fails fast, but only after the guard
        // has already been resynced from the flag at the top of the check.
        let rpc = Arc::new(RpcClientWithRetry::with_retry_config(
            "http://127.0.0.1:1".to_string(),
            RetryConfig {
                max_attempts: 1,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(1),
            },
            CommitmentConfig::finalized(),
        ));
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let config = recon_config_zero_tolerance();
        let webhook = test_webhook_client();
        let mut orphans = None;
        let mut counters = BreachCounters::default();

        // Flag set: the guard is raised even though it started false.
        storage.set_reconciliation_halt("prior halt").await.unwrap();
        let mut halted = false;
        let _ = perform_reconciliation_check(
            &storage,
            &config,
            &rpc,
            &rpc,
            test_instance(),
            None,
            &webhook,
            &MaskedAlerts::default(),
            &None,
            &mut orphans,
            &mut counters,
            &mut halted,
            &mut 0,
            &mut 0,
            &CancellationToken::new(),
            &SolvencyFence::closed(),
            false,
        )
        .await;
        assert!(halted, "a set durable flag must raise the in-memory guard");

        // Flag cleared: the guard drops so a fresh insolvency can re-trip.
        storage.clear_reconciliation_halt().await.unwrap();
        let mut halted = true;
        let _ = perform_reconciliation_check(
            &storage,
            &config,
            &rpc,
            &rpc,
            test_instance(),
            None,
            &webhook,
            &MaskedAlerts::default(),
            &None,
            &mut orphans,
            &mut counters,
            &mut halted,
            &mut 0,
            &mut 0,
            &CancellationToken::new(),
            &SolvencyFence::closed(),
            false,
        )
        .await;
        assert!(
            !halted,
            "a cleared durable flag must drop the in-memory guard"
        );
    }

    // ── channel supply freshness ──────────────────────────────────────

    /// Point the env's channel at a clock whose newest block is `block`, `age_secs` old,
    /// answering supply reads with `supply` at `read_slot`.
    async fn set_channel(
        env: &mut TickEnv,
        supply: u64,
        read_slot: u64,
        block: u64,
        age_secs: i64,
    ) {
        env.channel.reset();
        mock_channel_supply_at(&mut env.channel, supply, read_slot).await;
        crate::operator::escrow_sweep::tests::mock_channel_clock(
            &mut env.channel,
            block,
            vec![block],
            Some(age_secs),
        )
        .await;
    }

    /// Runs one tick with a supply counter already at 2 and returns (counter, input-dark).
    async fn supply_tick(env: &TickEnv, mint: Pubkey) -> (Option<u32>, u32) {
        let mut counters = BreachCounters {
            supply: HashMap::from([(mint, 2)]),
            ..Default::default()
        };
        let mut input_dark = 0;
        run_tick_full(
            env,
            &recon_config_zero_tolerance(),
            &mut counters,
            &mut false,
            &CancellationToken::new(),
            &mut 0,
            &mut input_dark,
        )
        .await
        .unwrap();
        (counters.supply.get(&mint).copied(), input_dark)
    }

    /// A supply read answered below the channel's newest block is stale: it may not clear
    /// a building breach, and the tick counts as missing an input.
    #[tokio::test]
    async fn a_supply_read_behind_the_anchor_is_held() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        set_channel(&mut env, 100, 5, 10, 1).await;

        assert_eq!(supply_tick(&env, mint).await, (Some(2), 1));
        assert!(env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .is_none());
    }

    /// A read at or past the anchor is fresh and counts as a clean reading.
    #[tokio::test]
    async fn a_supply_read_at_the_anchor_is_accepted() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        set_channel(&mut env, 100, 10, 10, 1).await;

        assert_eq!(
            supply_tick(&env, mint).await,
            (None, 0),
            "a clean fresh read resets"
        );
    }

    /// A channel whose newest block is old cannot build or clear evidence either way.
    #[tokio::test]
    async fn a_stale_channel_holds_every_supply_counter() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        // Breaching supply, but the node's newest block is ten minutes old.
        set_channel(&mut env, 5_000, 10, 10, 600).await;

        assert_eq!(supply_tick(&env, mint).await, (Some(2), 1));
    }

    // ── settled transfers newer than a snapshot ───────────────────────

    /// Add a `kind` row for `mint` at `slot` with `status`.
    fn seed_row(
        mock: &MockStorage,
        mint: Pubkey,
        kind: crate::storage::common::models::TransactionType,
        status: crate::storage::common::models::TransactionStatus,
        slot: i64,
        amount: u64,
    ) {
        let id = seed_orphan_deposit(mock, &format!("{mint}_{slot}_{amount}"));
        let mut txs = mock.pending_transactions.lock().unwrap();
        let row = txs.iter_mut().find(|t| t.id == id).unwrap();
        row.mint = mint.to_string();
        row.transaction_type = kind;
        row.status = status;
        row.slot = slot;
        row.amount = TokenAmount(amount);
    }

    /// Give `mint`'s withdrawal row a nonce and record its release as seen landing at `slot`.
    fn release_withdrawal(mock: &MockStorage, mint: Pubkey, slot: i64) {
        let nonce = 7;
        {
            let mut txs = mock.pending_transactions.lock().unwrap();
            let row = txs
                .iter_mut()
                .find(|t| {
                    t.mint == mint.to_string() && t.transaction_type == TransactionType::Withdrawal
                })
                .unwrap();
            row.withdrawal_nonce = Some(nonce);
        }
        mock.observed_releases.lock().unwrap().insert(
            nonce,
            DbObservedRelease {
                withdrawal_nonce: nonce,
                signature: format!("release_{nonce}"),
                slot,
                amount: None,
            },
        );
    }

    /// Runs `ticks` ticks at zero tolerance and returns whether the halt flag is set.
    async fn halts_within(env: &TickEnv, ticks: usize) -> bool {
        let mut counters = BreachCounters::default();
        let mut halted = false;
        for _ in 0..ticks {
            run_tick(
                env,
                &recon_config_zero_tolerance(),
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        }
        env.storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .is_some()
    }

    /// Custody at slot 1 already paid a release whose burn (slot 101) the supply read, anchored
    /// at the channel's block 100, does not show yet. Fully backed, so it must never halt.
    #[tokio::test]
    async fn a_withdrawal_released_above_the_anchor_does_not_breach() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 900, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        seed_row(
            &env.mock,
            mint,
            TransactionType::Withdrawal,
            TransactionStatus::Completed,
            CHANNEL_TIP as i64 + 1,
            100,
        );
        release_withdrawal(&env.mock, mint, 1);
        assert!(!halts_within(&env, 3).await);
        assert_eq!(
            *env.mock.last_envelope_bounds.lock().unwrap(),
            Some((HashMap::from([(mint.to_string(), 1)]), Some(CHANNEL_TIP)))
        );
    }

    /// Supply already holds a mint for a deposit at Solana slot 2 that custody, read at slot 1,
    /// does not show yet.
    #[tokio::test]
    async fn a_deposit_minted_above_the_custody_slot_does_not_breach() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 900, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        seed_row(
            &env.mock,
            mint,
            TransactionType::Deposit,
            TransactionStatus::Completed,
            2,
            100,
        );
        assert!(!halts_within(&env, 3).await);
    }

    /// Past 100 mints, custody is read in batches that can answer at different slots. A deposit
    /// or release at slot 101 is in custody read at 101 but not in custody read at 100, so each
    /// mint's rows are judged at its own batch's slot.
    #[tokio::test]
    async fn settled_rows_are_judged_at_each_mints_own_custody_slot() {
        use crate::operator::escrow_sweep::tests::{mock_channel_clock, mock_multiple_accounts};
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let (first_slot, second_slot) = (100, 101);
        // Every mint has supply 50 above custody and one settled row of 50. A deposit explains
        // it only where custody misses the row, a release only where custody has it.
        for (kind, row_slot, explains_the_second_batch) in [
            (TransactionType::Withdrawal, CHANNEL_TIP + 1, true),
            (TransactionType::Deposit, second_slot, false),
        ] {
            let mints: Vec<Pubkey> = (0..101).map(|_| Pubkey::new_unique()).collect();
            let mut env = tick_env(mints[0], 100, 150).await;
            seed_mints(&env.mock, &mints).await;
            seed_checkpoint(&env.mock, second_slot);
            for &mint in &mints {
                let status = TransactionStatus::Completed;
                seed_row(&env.mock, mint, kind, status, row_slot as i64, 50);
                if kind == TransactionType::Withdrawal {
                    release_withdrawal(&env.mock, mint, second_slot as i64);
                }
            }
            env.custody.reset();
            mock_channel_clock(&mut env.custody, first_slot, vec![first_slot], Some(1)).await;
            let requested = Arc::new(std::sync::Mutex::new(Vec::new()));
            mock_multiple_accounts(
                &mut env.custody,
                mints
                    .iter()
                    .map(|mint| (escrow_ata(*mint), escrow_ata_account(*mint, 100)))
                    .collect(),
                vec![first_slot, second_slot],
                requested.clone(),
            )
            .await;

            let mut counters = BreachCounters::default();
            one_tick(
                &env,
                &recon_config_zero_tolerance(),
                &mut counters,
                &mut false,
                &mut 0,
            )
            .await;

            let second_batch = requested.lock().unwrap()[1].clone();
            assert_eq!(second_batch.len(), 1, "the second batch reads one mint");
            let breached: HashSet<Pubkey> = mints
                .into_iter()
                .filter(|mint| {
                    let in_second = second_batch.contains(&escrow_ata(*mint).to_string());
                    in_second != explains_the_second_batch
                })
                .collect();
            let struck: HashSet<Pubkey> = counters.supply.into_keys().collect();
            assert_eq!(struck.len(), breached.len(), "{kind:?}");
            assert_eq!(struck, breached, "{kind:?}");
        }
    }

    /// A failed deposit whose mint may have landed is counted like a completed one.
    #[tokio::test]
    async fn a_failed_deposit_above_the_custody_slot_is_counted() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 900, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        seed_row(
            &env.mock,
            mint,
            TransactionType::Deposit,
            TransactionStatus::Failed,
            2,
            100,
        );
        assert!(!halts_within(&env, 3).await);
    }

    /// Rows the snapshots already cover explain nothing, so the same gap still halts.
    #[tokio::test]
    async fn settled_rows_at_the_bound_still_breach() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        for (kind, slot) in [
            (TransactionType::Deposit, 1),
            (TransactionType::Withdrawal, CHANNEL_TIP as i64),
        ] {
            let mint = Pubkey::new_unique();
            let env = tick_env(mint, 900, 1_000).await;
            seed_checkpoint(&env.mock, 1);
            seed_row(
                &env.mock,
                mint,
                kind,
                TransactionStatus::Completed,
                slot,
                100,
            );
            assert!(halts_within(&env, 3).await, "{kind:?} at its bound");
        }
    }

    /// A shortfall bigger than the newer transfers still halts.
    #[tokio::test]
    async fn a_shortfall_beyond_the_adjustment_still_halts() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 800, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        seed_row(
            &env.mock,
            mint,
            TransactionType::Deposit,
            TransactionStatus::Completed,
            2,
            100,
        );
        assert!(halts_within(&env, 3).await);
    }

    /// Answer channel supply reads with `supply` at `CHANNEL_TIP`, running `on_read` first.
    async fn mock_channel_supply_hooked(
        server: &mut mockito::Server,
        supply: u64,
        on_read: impl Fn() + Send + Sync + 'static,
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
        let body = format!(
            r#"{{"jsonrpc":"2.0","id":1,"result":{{"context":{{"slot":{CHANNEL_TIP}}},"value":{{"owner":"{prog}","lamports":1000000,"data":["{b64}","base64"],"executable":false,"rentEpoch":0}}}}}}"#,
            prog = spl_token_2022::id(),
        );
        server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getAccountInfo"}),
            ))
            .with_status(200)
            .with_body_from_request(move |_| {
                on_read();
                body.clone().into_bytes()
            })
            .create_async()
            .await;
    }

    /// A deposit indexed and minted after custody was read but before supply, still
    /// `processing`: the envelope is read after supply, so it is counted, and only once.
    #[tokio::test]
    async fn a_deposit_minted_between_the_custody_and_supply_reads_is_counted_once() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        // Gap 100 is explained by the row; gap 150 is not, unless the row were counted twice.
        for (custody, should_halt) in [(900, false), (850, true)] {
            let mint = Pubkey::new_unique();
            let mut env = tick_env(mint, custody, 1_000).await;
            seed_checkpoint(&env.mock, 1);
            // Each tick reads supply once; the envelope must not have been read yet that tick.
            let early = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (mock, seen, n) = (env.mock.clone(), early.clone(), reads.clone());
            env.channel.reset();
            mock_fresh_channel_clock(&mut env.channel).await;
            mock_channel_supply_hooked(&mut env.channel, 1_000, move || {
                let tick = n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if mock.calls("get_in_flight_amounts_by_mint") != tick {
                    seen.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                let raced = mock
                    .pending_transactions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|t| t.mint == mint.to_string());
                if !raced {
                    seed_row(
                        &mock,
                        mint,
                        TransactionType::Deposit,
                        TransactionStatus::Processing,
                        2,
                        100,
                    );
                }
            })
            .await;
            assert_eq!(
                halts_within(&env, 3).await,
                should_halt,
                "custody {custody}"
            );
            assert!(
                !early.load(std::sync::atomic::Ordering::SeqCst),
                "the envelope is read after supply"
            );
            assert_eq!(env.mock.calls("get_in_flight_amounts_by_mint"), 3);
        }
    }

    /// A tick whose channel has no fresh anchor still reads the envelope without the withdrawal
    /// arm and holds the supply counter.
    #[tokio::test]
    async fn a_tick_without_an_anchor_skips_the_withdrawal_arm() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 900, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        set_channel(&mut env, 1_000, 10, 10, 600).await;
        seed_row(
            &env.mock,
            mint,
            TransactionType::Withdrawal,
            TransactionStatus::Completed,
            1,
            100,
        );
        assert_eq!(supply_tick(&env, mint).await, (Some(2), 1));
        assert_eq!(
            *env.mock.last_envelope_bounds.lock().unwrap(),
            Some((HashMap::from([(mint.to_string(), 1)]), None)),
            "deposit arm at the custody slot, no withdrawal arm"
        );
    }

    /// Webhook server expecting `hits` masked-breach alerts.
    async fn masked_hook(hits: usize) -> (mockito::ServerGuard, mockito::Mock) {
        let mut hook = mockito::Server::new_async().await;
        let alert = hook
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"alert": "envelope_adjustment_changed_verdict"}),
            ))
            .with_status(200)
            .expect(hits)
            .create_async()
            .await;
        (hook, alert)
    }

    /// The alert is raised only when the adjustment turned a breach into no breach, not whenever
    /// it is non-zero, and the gauge reports it every tick.
    #[tokio::test]
    async fn the_adjustment_alerts_only_when_it_changes_the_verdict() {
        // (custody, adjustment, alerts): supply 1200, envelope 100, zero tolerance.
        for (custody, adj, alerts) in [(1_000u64, 150u64, 1usize), (1_100, 150, 0), (800, 150, 0)] {
            let storage = Arc::new(Storage::Mock(MockStorage::new()));
            let mint = Pubkey::new_unique();
            let mut counters = BreachCounters::default();
            let masked = evaluate_and_maybe_halt(
                &storage,
                &recon_config_zero_tolerance(),
                &None,
                &test_webhook_client(),
                &HashMap::from([(mint, custody)]),
                1,
                &HashMap::new(),
                &HashSet::from([mint]),
                &HashMap::from([(mint, 1_200u64)]),
                &HashMap::from([(mint, 100u64)]),
                &HashMap::from([(mint, adj)]),
                None,
                &mut counters,
                &mut false,
                &SolvencyFence::closed(),
            )
            .await;
            assert_eq!(masked.len(), alerts, "custody {custody}");
            assert!(masked.iter().all(|m| m.mint == mint && m.adjustment == adj));
            assert_eq!(
                crate::metrics::OPERATOR_RECONCILIATION_ENVELOPE_ADJUSTMENT
                    .with_label_values(&[&mint.to_string()])
                    .get(),
                adj as f64
            );
        }
    }

    /// A masked tick is no evidence either way, so it holds a breach streak instead of resetting
    /// it, and a real shortfall masked every third tick still halts.
    #[tokio::test]
    async fn a_masked_tick_holds_the_breach_streak() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mint = Pubkey::new_unique();
        let mut counters = BreachCounters::default();
        let mut halted = false;
        // Supply 1500 over custody 1000 with envelope 0: a real shortfall of 500. An adjustment
        // of 600 masks it.
        for (adj, expected) in [(0u64, 1u32), (0, 2), (600, 2), (0, 3)] {
            evaluate_and_maybe_halt(
                &storage,
                &recon_config_zero_tolerance(),
                &None,
                &test_webhook_client(),
                &HashMap::from([(mint, 1_000u64)]),
                1,
                &HashMap::new(),
                &HashSet::from([mint]),
                &HashMap::from([(mint, 1_500u64)]),
                &HashMap::new(),
                &HashMap::from([(mint, adj)]),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
            assert_eq!(
                counters.supply.get(&mint).copied(),
                Some(expected),
                "adj {adj}"
            );
        }
        assert!(
            halted,
            "the masked tick must not break the streak to a halt"
        );
    }

    fn masked_breach() -> MaskedBreach {
        MaskedBreach {
            mint: Pubkey::new_unique(),
            breach: InsolvencyBreach {
                supply_gap: 200,
                envelope: 100,
                tolerance: 0,
            },
            adjustment: 150,
        }
    }

    /// A queued masked breach reaches the webhook from the delivery task.
    #[tokio::test]
    async fn a_queued_masked_breach_is_paged() {
        let (hook, alert) = masked_hook(1).await;
        let alerts = MaskedAlerts::spawn(Some(hook.url()), test_webhook_client());
        alerts.send(masked_breach());
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !alert.matched_async().await && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        alert.assert_async().await;
    }

    /// A full queue drops the page instead of waiting, and no URL means no queue at all.
    #[tokio::test]
    async fn a_full_masked_alert_queue_never_waits() {
        let (tx, _rx) = mpsc::channel(1);
        let alerts = MaskedAlerts(Some(tx));
        let sends = async {
            for _ in 0..=MASKED_ALERT_QUEUE_CAPACITY {
                alerts.send(masked_breach());
            }
        };
        tokio::time::timeout(Duration::from_secs(1), sends)
            .await
            .expect("send must never wait on a full queue");
        assert!(MaskedAlerts::spawn(None, test_webhook_client()).0.is_none());
    }

    /// A webhook that never answers must not hold back a halt decided later in the same pass.
    #[tokio::test]
    async fn a_hanging_alert_webhook_does_not_delay_a_halt() {
        // Accepts connections and never replies, so every post waits out its timeout.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((conn, _)) = listener.accept().await {
                held.push(conn);
            }
        });
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(url),
            ..recon_config_zero_tolerance()
        };
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mint = Pubkey::new_unique();
        // Supply 1200 over custody 1000 with envelope 100 is a breach only the adjustment
        // of 150 explains, while liabilities of 2000 are a real shortfall on its third tick.
        let mut counters = BreachCounters {
            liability: HashMap::from([(mint, HALT_CONFIRM_TICKS - 1)]),
            ..Default::default()
        };
        let pass = {
            let storage = storage.clone();
            async move {
                evaluate_and_maybe_halt(
                    &storage,
                    &config,
                    &None,
                    &test_webhook_client(),
                    &HashMap::from([(mint, 1_000u64)]),
                    1,
                    &HashMap::new(),
                    &HashSet::from([mint]),
                    &HashMap::from([(mint, 1_200u64)]),
                    &HashMap::from([(mint, 100u64)]),
                    &HashMap::from([(mint, 150u64)]),
                    Some(&HashMap::from([(mint, NetBalance::Exact(2_000))])),
                    &mut counters,
                    &mut false,
                    &SolvencyFence::closed(),
                )
                .await
            }
        };
        let pass = tokio::spawn(pass);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut flag = None;
        while tokio::time::Instant::now() < deadline {
            flag = storage.is_reconciliation_halted().await.unwrap();
            if flag.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        pass.abort();
        assert!(
            flag.is_some_and(|flag| flag.insolvency),
            "the liability halt must land while the alert webhook hangs"
        );
    }

    // ── missing inputs (input-dark ticks) ─────────────────────────────

    /// A required reconciliation input that a tick can fail to read.
    #[derive(Clone, Copy, Debug)]
    enum Input {
        MintSet,
        Custody,
        Envelope,
        ChannelSupply,
        Ledger,
        /// A configured mint whose AES copy does not open available with matching counters.
        ConfidentialCustody,
        /// A configured mint held on a stale AES copy whose gap does not decrypt.
        ConfidentialHold,
    }

    const ALL_INPUTS: [Input; 7] = [
        Input::MintSet,
        Input::Custody,
        Input::Envelope,
        Input::ChannelSupply,
        Input::Ledger,
        Input::ConfidentialCustody,
        Input::ConfidentialHold,
    ];

    /// Make `input` unreadable (or readable again) for the ticks that follow.
    async fn set_input_failing(env: &mut TickEnv, input: Input, failing: bool) {
        match input {
            Input::MintSet => env.mock.set_should_fail("get_mint_addresses", failing),
            Input::Envelope => env
                .mock
                .set_should_fail("get_in_flight_amounts_by_mint", failing),
            Input::Ledger => env
                .mock
                .set_should_fail("get_mint_balances_for_reconciliation", failing),
            Input::ConfidentialCustody | Input::ConfidentialHold => {
                assert!(failing, "an unreadable account is only ever injected here");
                let mint: Pubkey = env.mock.pending_transactions.lock().unwrap()[0]
                    .mint
                    .parse()
                    .unwrap();
                let keys = private_channel_confidential::test_support::keys();
                let balances = match input {
                    Input::ConfidentialCustody => {
                        crate::operator::confidential_custody::tests::mismatched(&keys)
                    }
                    _ => crate::operator::confidential_custody::tests::stale_aes_unreadable_gap(
                        &keys,
                    ),
                };
                configure_confidential(env, mint, 100, &balances).await;
            }
            Input::Custody | Input::ChannelSupply => {
                assert!(failing, "RPC inputs are only ever broken in these tests");
                let server = match input {
                    Input::Custody => &mut env.custody,
                    _ => &mut env.channel,
                };
                server.reset();
                server
                    .mock("POST", "/")
                    .with_status(503)
                    .create_async()
                    .await;
            }
        }
    }

    /// A tick env whose one mint also has an active withdrawal, so a quarantine would show.
    async fn dark_env() -> (TickEnv, Pubkey) {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 1);
        seed_pending_withdrawal(&env.mock, 1, 1);
        env.mock.pending_transactions.lock().unwrap()[0].mint = mint.to_string();
        (env, mint)
    }

    fn withdrawal_status(env: &TickEnv) -> crate::storage::common::models::TransactionStatus {
        env.mock.pending_transactions.lock().unwrap()[0].status
    }

    /// Every required input counts: three unreadable ticks in a row set the durable halt,
    /// page with the inputs-dark webhook, and leave active withdrawals untouched.
    #[tokio::test]
    async fn each_missing_input_halts_after_three_ticks_without_quarantine() {
        use crate::storage::common::models::TransactionStatus;
        for input in ALL_INPUTS {
            let (mut env, _) = dark_env().await;
            set_input_failing(&mut env, input, true).await;
            let mut hook = mockito::Server::new_async().await;
            let alert = hook
                .mock("POST", "/")
                .match_body(mockito::Matcher::PartialJson(
                    serde_json::json!({"dark_ticks": INPUT_DARK_HALT_TICKS}),
                ))
                .with_status(200)
                .expect(1)
                .create_async()
                .await;
            let config = OperatorConfig {
                reconciliation_webhook_url: Some(hook.url()),
                ..recon_config_zero_tolerance()
            };
            let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);

            for tick in 1..=INPUT_DARK_HALT_TICKS {
                let _ = run_tick_full(
                    &env,
                    &config,
                    &mut counters,
                    &mut halted,
                    &CancellationToken::new(),
                    &mut 0,
                    &mut input_dark,
                )
                .await;
                assert_eq!(
                    input_dark, tick,
                    "{input:?}: one dark tick per unreadable tick"
                );
                assert_eq!(
                    halted,
                    tick == INPUT_DARK_HALT_TICKS,
                    "{input:?} tick {tick}"
                );
            }

            let reason = env
                .storage
                .is_reconciliation_halted()
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{input:?}: halt must be durable"))
                .reason;
            assert!(
                reason.contains("required inputs unavailable"),
                "{input:?}: {reason}"
            );
            assert_eq!(
                withdrawal_status(&env),
                TransactionStatus::Pending,
                "{input:?}: an outage halt must not quarantine"
            );
            alert.assert_async().await;
        }
    }

    // ── confidential custody ──────────────────────────────────────────

    /// Make `mint` a Token-2022 mint whose escrow ATA holds `public` plus `balances`, and load
    /// the instance keys, so the next ticks judge its confidential custody.
    async fn configure_confidential(
        env: &mut TickEnv,
        mint: Pubkey,
        public: u64,
        balances: &crate::operator::escrow_sweep::ConfidentialBalances,
    ) {
        use crate::operator::escrow_sweep::tests::{
            account_with_confidential, ata, mock_channel_clock, mock_multiple_accounts, ui_account,
        };
        env.mock
            .upsert_mints_batch(&[crate::storage::common::storage::DbMint::new(
                mint.to_string(),
                6,
                spl_token_2022::id().to_string(),
                TokenAmount(1),
            )])
            .await
            .unwrap();
        env.custody.reset();
        mock_channel_clock(&mut env.custody, 1, vec![1], Some(1)).await;
        mock_multiple_accounts(
            &mut env.custody,
            HashMap::from([(
                ata(&test_instance(), &mint, &spl_token_2022::id()),
                ui_account(
                    spl_token_2022::id(),
                    &account_with_confidential(mint, public, balances),
                ),
            )]),
            vec![1],
            Arc::new(std::sync::Mutex::new(Vec::new())),
        )
        .await;
        env.keys = Some(Arc::new(private_channel_confidential::test_support::keys()));
    }

    /// A tick env for one configured mint with `public` plus `balances` in custody.
    async fn confidential_env(
        public: u64,
        balances: &crate::operator::escrow_sweep::ConfidentialBalances,
        supply: u64,
    ) -> (TickEnv, Pubkey) {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 0, supply).await;
        seed_checkpoint(&env.mock, 1);
        configure_confidential(&mut env, mint, public, balances).await;
        (env, mint)
    }

    /// Run `ticks` ticks and return the input-dark streak and whether the run halted.
    async fn run_confidential_ticks(
        env: &TickEnv,
        counters: &mut BreachCounters,
        ticks: u32,
    ) -> (u32, bool) {
        let (mut halted, mut input_dark) = (false, 0);
        for _ in 0..ticks {
            let _ = run_tick_full(
                env,
                &recon_config_zero_tolerance(),
                counters,
                &mut halted,
                &CancellationToken::new(),
                &mut 0,
                &mut input_dark,
            )
            .await;
        }
        (input_dark, halted)
    }

    /// A verified account counts public + pending + available against supply: exact supply
    /// passes, one unit more is a supply breach on that mint.
    #[tokio::test]
    async fn a_verified_confidential_mint_counts_its_full_custody() {
        use crate::operator::confidential_custody::tests::{healthy, HEALTHY_CONFIDENTIAL};
        let keys = private_channel_confidential::test_support::keys();
        let exact = 900 + HEALTHY_CONFIDENTIAL;

        let (env, mint) = confidential_env(900, &healthy(&keys), exact).await;
        let mut counters = BreachCounters::default();
        assert_eq!(
            run_confidential_ticks(&env, &mut counters, 1).await,
            (0, false)
        );
        assert_eq!(counters.supply.get(&mint).copied().unwrap_or(0), 0);

        let (env, mint) = confidential_env(900, &healthy(&keys), exact + 1).await;
        let mut counters = BreachCounters::default();
        assert_eq!(
            run_confidential_ticks(&env, &mut counters, 1).await,
            (0, false)
        );
        assert_eq!(counters.supply.get(&mint).copied(), Some(1));
    }

    /// A raced AES copy counts exactly from its gap: exact supply passes, one unit more
    /// breaches, and the mint is never held.
    #[tokio::test]
    async fn a_raced_aes_copy_counts_its_exact_custody() {
        use crate::operator::confidential_custody::tests::stale_aes;
        let keys = private_channel_confidential::test_support::keys();
        for (supply, streak) in [(900 + 5_000, 0), (900 + 5_001, 1)] {
            let (env, mint) = confidential_env(900, &stale_aes(&keys), supply).await;
            let mut counters = BreachCounters::default();
            assert_eq!(
                run_confidential_ticks(&env, &mut counters, 1).await,
                (0, false)
            );
            assert_eq!(counters.supply.get(&mint).copied().unwrap_or(0), streak);
            assert!(!counters.held_since.contains_key(&mint));
        }
    }

    /// A hold that is not judged on the public balance leaves the mint's custody unproven, so
    /// every tick under it is dark and the third writes the outage halt naming the mint.
    #[tokio::test]
    async fn a_non_public_hold_is_a_dark_tick() {
        use crate::operator::confidential_custody::tests::{healthy, stale_aes_unreadable_gap};
        use crate::operator::escrow_sweep::tests::confidential_balances;
        use crate::storage::common::models::{DbTransactionBuilder, TransactionType};
        let keys = private_channel_confidential::test_support::keys();
        // With no streak the fence could open on a complete tick, so only that arm proves it shut.
        let cases = ["stale_aes", "pending_too_large", "poisoned"]
            .into_iter()
            .flat_map(|label| [(label, 0), (label, 1)]);
        for (label, streak) in cases {
            let balances = match label {
                "stale_aes" => stale_aes_unreadable_gap(&keys),
                "pending_too_large" => confidential_balances(&keys, &[(1 << 57, 0)], 0, 0, (0, 0)),
                _ => healthy(&keys),
            };
            // Supply far above custody: if the mint were compared it would breach.
            let (env, mint) = confidential_env(900, &balances, 1_000_000).await;
            if label == "poisoned" {
                env.mock.pending_transactions.lock().unwrap().push(
                    DbTransactionBuilder::new("s".into(), 1, mint.to_string(), 0)
                        .initiator("user".into())
                        .recipient("user".into())
                        .transaction_type(TransactionType::Deposit)
                        .confidential(true)
                        .undecrypted(vec![1])
                        .build(),
                );
            }
            let mut counters = BreachCounters {
                supply: HashMap::from([(mint, streak)]),
                ..Default::default()
            };
            counters.supply.retain(|_, n| *n > 0);
            let (mut halted, mut input_dark) = (false, 0);
            for tick in 1..=INPUT_DARK_HALT_TICKS {
                let _ = run_tick_full(
                    &env,
                    &recon_config_zero_tolerance(),
                    &mut counters,
                    &mut halted,
                    &CancellationToken::new(),
                    &mut 0,
                    &mut input_dark,
                )
                .await;
                assert_eq!(input_dark, tick, "{label}: the hold is a dark tick");
                assert!(
                    !env.fence.is_open(),
                    "{label} tick {tick}: the fence stays closed"
                );
            }
            assert!(halted, "{label}");
            let reason = env
                .storage
                .is_reconciliation_halted()
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{label}: the third dark tick halts"))
                .reason;
            assert!(reason.contains("required inputs unavailable"), "{reason}");
            assert!(reason.contains(&mint.to_string()), "{label}: {reason}");
            assert!(reason.contains(label), "{label}: {reason}");
            assert_eq!(
                counters.supply.get(&mint).copied().unwrap_or(0),
                streak,
                "{label}: streak carried over"
            );
            assert_eq!(counters.held_since[&mint].0, label);
        }
    }

    /// An undecrypted deposit is stored as 0, so a poisoned mint can look overdrawn with no row
    /// missing. The halt must name the hold, whose repair is not a resync.
    #[tokio::test]
    async fn a_poisoned_mints_halt_does_not_blame_missing_deposits() {
        use crate::operator::confidential_custody::tests::healthy;
        use crate::storage::common::models::{DbTransactionBuilder, TransactionType};
        let keys = private_channel_confidential::test_support::keys();
        let (env, mint) = confidential_env(900, &healthy(&keys), 0).await;
        env.mock.pending_transactions.lock().unwrap().push(
            DbTransactionBuilder::new("s".into(), 1, mint.to_string(), 0)
                .initiator("user".into())
                .recipient("user".into())
                .transaction_type(TransactionType::Deposit)
                .confidential(true)
                .undecrypted(vec![1])
                .build(),
        );
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 200)]);

        let mut counters = BreachCounters::default();
        let ticks = run_confidential_ticks(&env, &mut counters, INPUT_DARK_HALT_TICKS).await;
        assert_eq!(ticks, (INPUT_DARK_HALT_TICKS, true));
        let halt = env.storage.is_reconciliation_halted().await.unwrap();
        let reason = halt.expect("halt set").reason;
        assert!(reason.contains(&format!("{mint}: poisoned")), "{reason}");
        assert!(!reason.contains("exceed deposits"), "{reason}");
    }

    /// A mint under a foreign key is still compared on its public balance: exact supply
    /// passes with the hold reported, and a drained public balance halts like any mint.
    #[tokio::test]
    async fn a_foreign_key_mint_is_reconciled_on_its_public_balance() {
        use crate::operator::confidential_custody::tests::healthy;
        let keys = private_channel_confidential::test_support::keys();
        let mut foreign = healthy(&keys);
        foreign.elgamal_pubkey = private_channel_confidential::test_support::other_keys().pubkey();

        let (env, mint) = confidential_env(900, &foreign, 900).await;
        let mut counters = BreachCounters::default();
        assert_eq!(
            run_confidential_ticks(&env, &mut counters, 1).await,
            (0, false)
        );
        assert_eq!(counters.held_since[&mint].0, "key_mismatch");
        assert_eq!(counters.supply.get(&mint).copied().unwrap_or(0), 0);

        // The delegate drained 100 from the public balance the channel still owes.
        let (env, mint) = confidential_env(800, &foreign, 900).await;
        let mut counters = BreachCounters::default();
        let (_, halted) = run_confidential_ticks(&env, &mut counters, HALT_CONFIRM_TICKS + 1).await;
        assert!(halted, "{counters:?}");
        assert!(counters.supply.get(&mint).copied().unwrap_or(0) >= HALT_CONFIRM_TICKS);
    }

    /// The age gauge reports how long the current hold has lasted, restarts when the reason
    /// changes, and drops to 0 once the mint counts again.
    #[tokio::test]
    async fn the_hold_age_gauge_tracks_the_current_hold() {
        use crate::metrics::RECONCILIATION_CONFIDENTIAL_HOLD_AGE;
        use crate::operator::confidential_custody::{
            tests::healthy, tests::stale_aes_unreadable_gap, ConfidentialHold,
        };
        let keys = private_channel_confidential::test_support::keys();
        let (mut env, mint) =
            confidential_env(900, &stale_aes_unreadable_gap(&keys), 1_000_000).await;
        let age = |reason: &str| {
            RECONCILIATION_CONFIDENTIAL_HOLD_AGE
                .with_label_values(&[&mint.to_string(), reason])
                .get()
        };
        let earlier = tokio::time::Instant::now()
            .checked_sub(Duration::from_secs(120))
            .unwrap();
        let mut counters = BreachCounters {
            held_since: HashMap::from([(mint, (ConfidentialHold::StaleAes.label(), earlier))]),
            ..Default::default()
        };
        run_confidential_ticks(&env, &mut counters, 1).await;
        assert!(age("stale_aes") >= 120.0, "{}", age("stale_aes"));

        counters.held_since.insert(mint, ("poisoned", earlier));
        run_confidential_ticks(&env, &mut counters, 1).await;
        assert!(age("stale_aes") < 120.0, "a new reason restarts the clock");

        configure_confidential(&mut env, mint, 900, &healthy(&keys)).await;
        run_confidential_ticks(&env, &mut counters, 1).await;
        assert_eq!(age("stale_aes"), 0.0);
        assert!(counters.held_since.is_empty());
    }

    /// One tick that reads everything clears the streak, so scattered failures never halt.
    #[tokio::test]
    async fn a_complete_tick_resets_the_input_dark_streak() {
        let (mut env, _) = dark_env().await;
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for failing in [true, true, false, true, true] {
            set_input_failing(&mut env, Input::Envelope, failing).await;
            let _ = run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut 0,
                &mut input_dark,
            )
            .await;
            if !failing {
                assert_eq!(input_dark, 0, "a complete tick resets the streak");
            }
        }
        assert_eq!(input_dark, 2);
        assert!(!halted);
        assert!(env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .is_none());
    }

    /// Clearing the flag while the inputs are still down re-trips on the next dark tick.
    #[tokio::test]
    async fn clearing_while_still_dark_trips_again() {
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Ledger, true).await;
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..INPUT_DARK_HALT_TICKS {
            let _ = run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut 0,
                &mut input_dark,
            )
            .await;
        }
        assert!(halted);

        env.storage.clear_reconciliation_halt().await.unwrap();
        let _ = run_tick_full(
            &env,
            &config,
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
            &mut 0,
            &mut input_dark,
        )
        .await;

        assert!(halted);
        assert!(
            env.storage
                .is_reconciliation_halted()
                .await
                .unwrap()
                .is_some(),
            "the halt is set again while the inputs stay dark"
        );
    }

    /// A halt whose flag write failed is not treated as set, so a later tick writes it,
    /// even while the flag cannot be read back to resync the guard.
    #[tokio::test]
    async fn a_failed_halt_write_is_retried_on_the_next_tick() {
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Ledger, true).await;
        env.mock.set_should_fail("is_reconciliation_halted", true);
        env.mock.set_should_fail("set_outage_halt", true);
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..INPUT_DARK_HALT_TICKS {
            let _ = run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut 0,
                &mut input_dark,
            )
            .await;
        }
        assert!(!halted, "an unwritten flag must not latch the guard");
        assert!(env.mock.reconciliation_halt.lock().unwrap().is_none());

        env.mock.set_should_fail("set_outage_halt", false);
        let _ = run_tick_full(
            &env,
            &config,
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
            &mut 0,
            &mut input_dark,
        )
        .await;

        assert!(halted);
        assert!(
            env.mock.reconciliation_halt.lock().unwrap().is_some(),
            "the next dark tick writes the flag"
        );
    }

    /// The third dark tick closes an open fence before the outage write, so a write that keeps
    /// failing cannot leave the escrow process minting. A clean tick reopens it.
    #[tokio::test]
    async fn a_dark_streak_closes_the_fence_before_the_outage_write() {
        let (mut env, _) = dark_env().await;
        env.fence.open();
        set_input_failing(&mut env, Input::Ledger, true).await;
        env.mock.set_should_fail("set_outage_halt", true);
        env.mock
            .set_delay("set_outage_halt", Duration::from_millis(100));
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        let token = CancellationToken::new();

        for _ in 1..INPUT_DARK_HALT_TICKS {
            let _ = run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &token,
                &mut 0,
                &mut input_dark,
            )
            .await;
            assert!(
                env.fence.is_open(),
                "below the threshold the fence stays open"
            );
        }
        // Read the fence once the first write attempt has failed and the retries are pending.
        let in_flight = async {
            let started = std::time::Instant::now();
            while env
                .mock
                .call_counts
                .lock()
                .unwrap()
                .get("set_outage_halt")
                .is_none()
                && started.elapsed() < Duration::from_secs(10)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            env.fence.state()
        };
        let mut liability_dark = 0;
        let (_, state_during_write) = tokio::join!(
            run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &token,
                &mut liability_dark,
                &mut input_dark,
            ),
            in_flight
        );
        assert_eq!(
            state_during_write,
            FenceState::Closed,
            "closed while the write is in flight"
        );
        assert!(!halted, "the write failed");
        assert!(env.mock.reconciliation_halt.lock().unwrap().is_none());

        let _ = run_tick_full(
            &env,
            &config,
            &mut counters,
            &mut halted,
            &token,
            &mut 0,
            &mut input_dark,
        )
        .await;
        assert_eq!(
            env.fence.state(),
            FenceState::Closed,
            "still dark, still closed"
        );
        assert!(!halted);
        assert_eq!(
            env.fence.closed_ticks(),
            2,
            "a repeated close does not restart the /health grace"
        );

        env.mock
            .set_should_fail("get_mint_balances_for_reconciliation", false);
        let _ = run_tick_full(
            &env,
            &config,
            &mut counters,
            &mut halted,
            &token,
            &mut 0,
            &mut input_dark,
        )
        .await;
        assert_eq!(input_dark, 0);
        assert!(env.fence.is_open(), "one clean tick reopens it");
    }

    /// A webhook that counts every halt alert it receives.
    async fn counting_halt_hook() -> (mockito::ServerGuard, Arc<std::sync::atomic::AtomicUsize>) {
        let mut hook = mockito::Server::new_async().await;
        let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = seen.clone();
        hook.mock("POST", "/")
            .with_status(200)
            .with_body_from_request(move |_| {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Vec::new()
            })
            .create_async()
            .await;
        (hook, seen)
    }

    /// One tick whose result is ignored, for tests that only watch state across ticks.
    async fn one_tick(
        env: &TickEnv,
        config: &OperatorConfig,
        counters: &mut BreachCounters,
        halted: &mut bool,
        input_dark: &mut u32,
    ) {
        let _ = run_tick_full(
            env,
            config,
            counters,
            halted,
            &CancellationToken::new(),
            &mut 0,
            input_dark,
        )
        .await;
    }

    /// While the flag write keeps failing, every dark tick retries it but the incident pages
    /// once; a manual clear starts a new incident that pages again.
    #[tokio::test]
    async fn a_failing_halt_write_alerts_once_per_incident() {
        use std::sync::atomic::Ordering;
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Ledger, true).await;
        env.mock.set_should_fail("set_outage_halt", true);
        let (hook, alerts) = counting_halt_hook().await;
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..INPUT_DARK_HALT_TICKS + 2 {
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        }
        assert!(!halted, "an unwritten flag must not latch the guard");
        assert_eq!(
            env.mock.calls("set_outage_halt"),
            3 * HALT_WRITE_ATTEMPTS as usize,
            "the write is retried on every dark tick past the limit"
        );
        assert_eq!(alerts.load(Ordering::SeqCst), 1, "one page per incident");

        env.mock.set_should_fail("set_outage_halt", false);
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert!(halted, "the guard latches once the write lands");
        assert_eq!(
            alerts.load(Ordering::SeqCst),
            1,
            "landing the flag does not page again"
        );

        env.storage.clear_reconciliation_halt().await.unwrap();
        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        assert!(halted);
        assert_eq!(
            alerts.load(Ordering::SeqCst),
            2,
            "a cleared halt that re-trips is a new incident"
        );
    }

    /// An incident whose flag never landed ends when its inputs come back, so the next one pages.
    #[tokio::test]
    async fn an_unwritten_halt_rearms_its_alert_once_the_inputs_recover() {
        use std::sync::atomic::Ordering;
        let (mut env, _) = dark_env().await;
        env.mock.set_should_fail("set_outage_halt", true);
        let (hook, alerts) = counting_halt_hook().await;
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        let dark = INPUT_DARK_HALT_TICKS as usize;
        let pattern = std::iter::repeat_n(true, dark)
            .chain([false])
            .chain(std::iter::repeat_n(true, dark));
        for failing in pattern {
            set_input_failing(&mut env, Input::Envelope, failing).await;
            let _ = run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut 0,
                &mut input_dark,
            )
            .await;
        }
        assert_eq!(
            alerts.load(Ordering::SeqCst),
            2,
            "two separate incidents page twice"
        );
    }

    /// A confirmed breach whose flag write keeps failing retries the write each tick and pages once.
    /// The in-process fence and /health still stop value without the row.
    #[tokio::test]
    async fn a_breach_with_a_failing_halt_write_alerts_once() {
        use private_channel_metrics::{HealthConfig, HealthOutcome, HealthState};
        use std::sync::atomic::Ordering;
        let health = HealthState::new(HealthConfig::operator());
        let label = "failing_halt_write_test";
        let fence = SolvencyFence::closed().reporting_as(label);
        let (hook, alerts) = counting_halt_hook().await;
        let mock = MockStorage::new();
        mock.set_should_fail("set_reconciliation_halt", true);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (custody, db_mints, supply, envelope, _) = breach_maps();
        let mut counters = BreachCounters::default();
        let mut halted = false;

        for _ in 0..HALT_CONFIRM_TICKS + 2 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &Some(health.clone()),
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &fence,
            )
            .await;
        }

        assert!(!halted, "the guard still waits for the row");
        assert!(
            counters.unwritten_halt.is_some(),
            "the reason is kept for the retry between ticks"
        );
        assert!(storage.is_reconciliation_halted().await.unwrap().is_none());
        assert_eq!(
            mock.calls("set_reconciliation_halt"),
            3 * HALT_WRITE_ATTEMPTS as usize,
            "the write is retried on every confirmed tick"
        );
        assert_eq!(alerts.load(Ordering::SeqCst), 1, "one page per incident");
        assert_eq!(
            fence.state(),
            FenceState::Tripped,
            "value stops without the row"
        );
        assert_eq!(
            crate::metrics::OPERATOR_SOLVENCY_FENCE_STATE
                .with_label_values(&[label])
                .get(),
            2.0
        );
        assert!(
            matches!(health.check(), HealthOutcome::ForcedUnhealthy { .. }),
            "a proven breach forces /health without the row: {:?}",
            health.check()
        );
    }

    /// Two mints confirming while the flag write fails each page once, not only the first.
    #[tokio::test]
    async fn each_mint_confirming_under_a_failing_write_pages_once() {
        use std::sync::atomic::Ordering;
        let (hook, alerts) = counting_halt_hook().await;
        let mock = MockStorage::new();
        mock.set_should_fail("set_reconciliation_halt", true);
        let storage = Arc::new(Storage::Mock(mock));
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (mut custody, mut mints, mut supply, mut envelope, _) = breach_maps();
        let (custody_b, mints_b, supply_b, envelope_b, _) = breach_maps();
        custody.extend(custody_b);
        mints.extend(mints_b);
        supply.extend(supply_b);
        envelope.extend(envelope_b);
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        for _ in 0..HALT_CONFIRM_TICKS + 2 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert_eq!(alerts.load(Ordering::SeqCst), 2, "one page per mint");
    }

    /// An insolvency page for an unwritten flag does not silence a later inputs-dark page.
    #[tokio::test]
    async fn an_insolvency_page_does_not_silence_an_inputs_dark_page() {
        use std::sync::atomic::Ordering;
        let (hook, alerts) = counting_halt_hook().await;
        let mock = MockStorage::new();
        mock.set_should_fail("set_reconciliation_halt", true);
        mock.set_should_fail("set_outage_halt", true);
        let storage = Arc::new(Storage::Mock(mock));
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (custody, mints, supply, envelope, _) = breach_maps();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..HALT_CONFIRM_TICKS {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }
        assert_eq!(alerts.load(Ordering::SeqCst), 1);

        for _ in 0..INPUT_DARK_HALT_TICKS {
            track_input_state(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                Some("custody unreadable".to_string()),
                &mut input_dark,
                &mut halted,
                &mut counters,
                &SolvencyFence::closed(),
            )
            .await;
        }

        assert_eq!(alerts.load(Ordering::SeqCst), 2, "the outage pages too");
    }

    /// An existing halt is never overwritten or re-announced by a dark streak.
    #[tokio::test]
    async fn a_dark_streak_under_an_existing_halt_trips_nothing() {
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Envelope, true).await;
        env.storage
            .set_reconciliation_halt("prior halt")
            .await
            .unwrap();
        let mut hook = mockito::Server::new_async().await;
        let alert = hook.mock("POST", "/").expect(0).create_async().await;
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..INPUT_DARK_HALT_TICKS {
            let _ = run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut 0,
                &mut input_dark,
            )
            .await;
        }

        let reason = env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("still halted")
            .reason;
        assert_eq!(reason, "prior halt");
        assert_eq!(env.mock.calls("quarantine_active_withdrawals"), 0);
        alert.assert_async().await;
    }

    /// Each mint's liabilities come from the ledger at its own custody slot, one read per slot.
    #[tokio::test]
    async fn ledger_is_read_at_each_mints_custody_slot() {
        let (a, b, late) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        let mock = MockStorage::new();
        let rows = |deposits: u64| {
            vec![
                ledger_row(&a.to_string(), deposits, 0),
                ledger_row(&b.to_string(), deposits, 0),
                ledger_row(&late.to_string(), deposits, 0),
            ]
        };
        mock.mint_balances_at
            .lock()
            .unwrap()
            .extend([(7, rows(100)), (9, rows(900))]);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let slots = HashMap::from([(a, 7), (b, 9)]);

        let (mints, liabilities) = fetch_ledger_at(&storage, &slots, 9).await.unwrap();

        assert_eq!(
            liabilities[&a],
            NetBalance::Exact(100),
            "a is compared at its slot 7"
        );
        assert_eq!(
            liabilities[&b],
            NetBalance::Exact(900),
            "b is compared at its slot 9"
        );
        assert_eq!(
            liabilities[&late],
            NetBalance::Exact(900),
            "a mint with no custody slot uses the highest"
        );
        assert_eq!(mints, HashSet::from([a, b, late]));
        assert_eq!(
            mock.calls("get_mint_balances_for_reconciliation"),
            2,
            "one read per distinct slot"
        );
    }

    /// One tick like `run_tick_full`, but with a health handle so the forced-unhealthy latch shows.
    async fn tick_with_health(
        env: &TickEnv,
        config: &OperatorConfig,
        health: &Arc<HealthState>,
        counters: &mut BreachCounters,
        halted: &mut bool,
        input_dark: &mut u32,
    ) {
        let _ = perform_reconciliation_check(
            &env.storage,
            config,
            &fast_rpc(env.custody.url()),
            &fast_rpc(env.channel.url()),
            test_instance(),
            None,
            &test_webhook_client(),
            &MaskedAlerts::default(),
            &Some(health.clone()),
            &mut None,
            counters,
            halted,
            &mut 0,
            input_dark,
            &CancellationToken::new(),
            &env.fence,
            false,
        )
        .await;
    }

    /// A breach confirmed while an outage halt holds still quarantines, pages as an insolvency,
    /// and replaces the stored reason, so clearing the outage cannot release a drained mint.
    #[tokio::test]
    async fn a_breach_during_an_outage_halt_still_trips_as_insolvency() {
        use std::sync::atomic::Ordering;
        let (hook, alerts) = counting_halt_hook().await;
        let mock = MockStorage::new();
        seed_pending_withdrawal(&mock, 1, 1);
        let storage = Arc::new(Storage::Mock(mock.clone()));
        storage
            .set_outage_halt("reconciliation halt: required inputs unavailable")
            .await
            .unwrap();
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (custody, db_mints, supply, envelope, mint) = breach_maps();
        let mut counters = BreachCounters::default();
        // The outage halt is in force, as the tick's resync would have found it.
        let mut halted = true;

        for _ in 0..HALT_CONFIRM_TICKS + 2 {
            evaluate_and_maybe_halt(
                &storage,
                &config,
                &None,
                &test_webhook_client(),
                &custody,
                1,
                &HashMap::new(),
                &db_mints,
                &supply,
                &envelope,
                &HashMap::new(),
                None,
                &mut counters,
                &mut halted,
                &SolvencyFence::closed(),
            )
            .await;
        }

        let halt = storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("halted");
        assert!(halt.insolvency, "the breach upgrades the halt");
        assert!(halt.reason.contains(&mint.to_string()), "{}", halt.reason);
        assert_eq!(
            mock.pending_transactions.lock().unwrap()[0].status,
            crate::storage::common::models::TransactionStatus::ManualReview,
            "an insolvency quarantines active withdrawals"
        );
        assert_eq!(alerts.load(Ordering::SeqCst), 1, "the upgrade pages once");
    }

    /// A dark streak never replaces an insolvency halt, even when the guard could not read the
    /// flag and so believes nothing is halted.
    #[tokio::test]
    async fn a_dark_streak_never_replaces_an_insolvency_halt() {
        use std::sync::atomic::Ordering;
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Envelope, true).await;
        env.storage
            .set_reconciliation_halt("mint X insolvent")
            .await
            .unwrap();
        env.mock.set_should_fail("is_reconciliation_halted", true);
        let (hook, alerts) = counting_halt_hook().await;
        let config = OperatorConfig {
            reconciliation_webhook_url: Some(hook.url()),
            ..recon_config_zero_tolerance()
        };
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..INPUT_DARK_HALT_TICKS + 1 {
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        }

        let halt = env
            .mock
            .reconciliation_halt
            .lock()
            .unwrap()
            .clone()
            .expect("halted");
        assert_eq!(halt.reason, "mint X insolvent");
        assert!(halt.insolvency);
        assert!(halted, "the guard learns a halt is in force");
        assert_eq!(
            alerts.load(Ordering::SeqCst),
            0,
            "no outage page over an insolvency"
        );
    }

    /// An outage forces health unhealthy only once its flag has landed, since that latch never
    /// clears and nothing is proven. A proven breach latches without the flag.
    #[tokio::test]
    async fn outage_health_is_forced_only_once_the_halt_flag_lands() {
        use private_channel_metrics::{HealthConfig, HealthOutcome};
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Envelope, true).await;
        env.mock.set_should_fail("set_outage_halt", true);
        env.mock.set_should_fail("set_reconciliation_halt", true);
        let health = HealthState::new(HealthConfig::operator());
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        for _ in 0..INPUT_DARK_HALT_TICKS + 1 {
            tick_with_health(
                &env,
                &config,
                &health,
                &mut counters,
                &mut halted,
                &mut input_dark,
            )
            .await;
        }
        assert!(
            !matches!(health.check(), HealthOutcome::ForcedUnhealthy { .. }),
            "an unwritten halt must not latch health"
        );

        env.mock.set_should_fail("set_outage_halt", false);
        env.mock.set_should_fail("set_reconciliation_halt", false);
        tick_with_health(
            &env,
            &config,
            &health,
            &mut counters,
            &mut halted,
            &mut input_dark,
        )
        .await;
        assert!(matches!(
            health.check(),
            HealthOutcome::ForcedUnhealthy { .. }
        ));
    }

    /// With no mints there is no supply to read, so an unreachable channel is not a dark tick.
    #[tokio::test]
    async fn no_mints_needs_no_channel() {
        let mut custody = mockito::Server::new_async().await;
        custody
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(
                serde_json::json!({"method": "getSlot"}),
            ))
            .with_status(200)
            .with_body(r#"{"jsonrpc":"2.0","id":1,"result":1}"#)
            .create_async()
            .await;
        let mut channel = mockito::Server::new_async().await;
        channel
            .mock("POST", "/")
            .with_status(503)
            .create_async()
            .await;
        let mock = MockStorage::new();
        seed_checkpoint(&mock, 1);
        let env = TickEnv {
            custody,
            channel,
            storage: Arc::new(Storage::Mock(mock.clone())),
            mock,
            fence: SolvencyFence::closed(),
            keys: None,
        };
        let mut input_dark = 0;
        run_tick_full(
            &env,
            &recon_config_zero_tolerance(),
            &mut BreachCounters::default(),
            &mut false,
            &CancellationToken::new(),
            &mut 0,
            &mut input_dark,
        )
        .await
        .unwrap();
        assert_eq!(input_dark, 0);
    }

    /// A tick cut short by shutdown is not evidence of anything.
    #[tokio::test]
    async fn a_cancelled_tick_is_not_counted() {
        let (mut env, _) = dark_env().await;
        set_input_failing(&mut env, Input::Envelope, true).await;
        let token = CancellationToken::new();
        token.cancel();
        let mut input_dark = 0;
        let _ = run_tick_full(
            &env,
            &recon_config_zero_tolerance(),
            &mut BreachCounters::default(),
            &mut false,
            &token,
            &mut 0,
            &mut input_dark,
        )
        .await;
        assert_eq!(input_dark, 0);
    }

    // ── solvency fence ────────────────────────────────────────────────

    /// One zero-tolerance tick on `env` with fresh counters held by the caller.
    async fn fence_tick(env: &TickEnv, counters: &mut BreachCounters, halted: &mut bool) {
        let _ = run_tick(
            env,
            &recon_config_zero_tolerance(),
            counters,
            halted,
            &CancellationToken::new(),
        )
        .await;
    }

    #[tokio::test]
    async fn fence_opens_after_the_first_clean_complete_tick() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 1_000, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        let label = "fence_opens_test";
        env.fence = SolvencyFence::closed().reporting_as(label);
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        fence_tick(&env, &mut counters, &mut halted).await;

        assert!(env.fence.is_open());
        assert_eq!(env.fence.closed_ticks(), 0);
        assert_eq!(
            crate::metrics::OPERATOR_SOLVENCY_FENCE_STATE
                .with_label_values(&[label])
                .get(),
            1.0
        );
    }

    /// The fence opens only once the liability arm has run. No checkpoint and a checkpoint
    /// behind the custody slot both leave it closed; a covering checkpoint opens it.
    #[tokio::test]
    async fn fence_waits_for_a_covered_ledger() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1_000, 1_000).await;
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        fence_tick(&env, &mut counters, &mut halted).await;
        assert_eq!(env.fence.state(), FenceState::Closed, "no checkpoint");

        seed_checkpoint(&env.mock, 0);
        fence_tick(&env, &mut counters, &mut halted).await;
        assert_eq!(
            env.fence.state(),
            FenceState::Closed,
            "checkpoint behind the custody slot"
        );

        seed_checkpoint(&env.mock, 1);
        fence_tick(&env, &mut counters, &mut halted).await;
        assert!(env.fence.is_open(), "a covered ledger opens the fence");
    }

    /// A first tick that fails leaves the fence closed, but the loop probes again well inside
    /// the interval, so one blip at boot costs seconds rather than a full interval. The probe
    /// is not a counted tick.
    #[tokio::test]
    async fn a_closed_fence_is_probed_before_the_next_interval() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1_000, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_fail_times("get_mint_addresses", 1);
        let config = OperatorConfig {
            reconciliation_interval: Duration::from_secs(3600),
            ..recon_config_zero_tolerance()
        };
        let token = CancellationToken::new();
        let fence = env.fence.clone();
        let task = tokio::spawn(run_reconciliation(
            env.storage.clone(),
            config,
            fast_rpc(env.custody.url()),
            fast_rpc(env.channel.url()),
            test_instance(),
            None,
            None,
            token.clone(),
            fence.clone(),
        ));
        let started = std::time::Instant::now();
        while !fence.is_open() && started.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        token.cancel();
        task.await.unwrap().unwrap();

        assert!(
            fence.is_open(),
            "a probe opened the fence inside the interval"
        );
        assert_eq!(fence.closed_ticks(), 1, "only the counted tick closed");
    }

    /// The withdraw operator stops only on the row, so a flag write that failed in its tick
    /// lands as soon as the database recovers, not at the next tick, and is not written again.
    #[tokio::test]
    async fn an_unwritten_insolvency_halt_lands_before_the_next_interval() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 900, 1_200).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_should_fail("set_reconciliation_halt", true);
        let interval = Duration::from_secs(1);
        let config = OperatorConfig {
            reconciliation_interval: interval,
            ..recon_config_zero_tolerance()
        };
        let token = CancellationToken::new();
        let task = tokio::spawn(run_reconciliation(
            env.storage.clone(),
            config,
            fast_rpc(env.custody.url()),
            fast_rpc(env.channel.url()),
            test_instance(),
            None,
            None,
            token.clone(),
            env.fence.clone(),
        ));

        // The fence trips before the write, so wait for every attempt of the confirming tick.
        let started = std::time::Instant::now();
        while env.mock.calls("set_reconciliation_halt") < HALT_WRITE_ATTEMPTS as usize
            && started.elapsed() < Duration::from_secs(10)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(env.fence.state(), FenceState::Tripped);

        env.mock.set_should_fail("set_reconciliation_halt", false);
        let recovered = std::time::Instant::now();
        while env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .is_none()
            && recovered.elapsed() < Duration::from_secs(5)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let landed_after = recovered.elapsed();
        // A write after landing would reset halted_at, re-quarantine and undo a manual clear.
        let writes_at_landing = env.mock.calls("set_reconciliation_halt");
        tokio::time::sleep(4 * HALT_RETRY_INTERVAL).await;
        let writes_after_wait = env.mock.calls("set_reconciliation_halt");
        token.cancel();
        task.await.unwrap().unwrap();

        let halt = env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("the flag landed");
        assert!(halt.insolvency);
        assert!(
            landed_after < interval / 2,
            "landed {landed_after:?} after the database recovered, not before the next tick"
        );
        assert_eq!(
            writes_after_wait, writes_at_landing,
            "the retry stops once the flag lands"
        );
    }

    /// Ticks slower than the interval leave no early wake, and a tick that cannot read supply
    /// cannot re-trip, so a counted wake must retry the flag too.
    #[tokio::test]
    async fn an_unwritten_insolvency_halt_is_retried_when_every_wake_is_a_counted_tick() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 900, 1_200).await;
        seed_checkpoint(&env.mock, 1);
        env.mock.set_should_fail("set_reconciliation_halt", true);
        env.mock.set_should_fail("set_outage_halt", true);
        let interval = HALT_RETRY_INTERVAL / 10;
        let config = OperatorConfig {
            reconciliation_interval: interval,
            ..recon_config_zero_tolerance()
        };
        let token = CancellationToken::new();
        let task = tokio::spawn(run_reconciliation(
            env.storage.clone(),
            config,
            fast_rpc(env.custody.url()),
            fast_rpc(env.channel.url()),
            test_instance(),
            None,
            None,
            token.clone(),
            env.fence.clone(),
        ));

        let started = std::time::Instant::now();
        while env.mock.calls("set_reconciliation_halt") < HALT_WRITE_ATTEMPTS as usize
            && started.elapsed() < Duration::from_secs(10)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(env.fence.state(), FenceState::Tripped);

        // Let any tick that still read supply finish before the database recovers.
        set_input_failing(&mut env, Input::ChannelSupply, true).await;
        tokio::time::sleep(20 * interval).await;
        env.mock.set_should_fail("set_reconciliation_halt", false);
        let recovered = std::time::Instant::now();
        while env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .is_none()
            && recovered.elapsed() < Duration::from_secs(2)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        token.cancel();
        task.await.unwrap().unwrap();

        let halt = env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("the flag landed without a tick re-confirming the breach");
        assert!(halt.insolvency);
    }

    #[tokio::test]
    async fn fence_stays_closed_while_a_breach_is_suspected() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 900, 1_200).await;
        seed_checkpoint(&env.mock, 1);
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        fence_tick(&env, &mut counters, &mut halted).await;
        assert_eq!(env.fence.state(), FenceState::Closed);
        assert_eq!(counters.supply.get(&mint).copied(), Some(1));
        assert_eq!(env.fence.closed_ticks(), 1);

        env.channel.reset();
        mock_channel_supply(&mut env.channel, 900).await;
        mock_fresh_channel_clock(&mut env.channel).await;
        fence_tick(&env, &mut counters, &mut halted).await;
        assert!(env.fence.is_open(), "the next clean tick opens it");
    }

    #[tokio::test]
    async fn fence_stays_closed_on_a_dark_tick() {
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 1_000, 1_000).await;
        set_input_failing(&mut env, Input::ChannelSupply, true).await;
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        fence_tick(&env, &mut counters, &mut halted).await;

        assert_eq!(env.fence.state(), FenceState::Closed);
        assert_eq!(env.fence.closed_ticks(), 1);
    }

    #[tokio::test]
    async fn fence_stays_closed_while_the_halt_row_is_set() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1_000, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        env.storage
            .set_reconciliation_halt("prior halt")
            .await
            .unwrap();
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        fence_tick(&env, &mut counters, &mut halted).await;
        assert_eq!(env.fence.state(), FenceState::Closed);

        env.storage.clear_reconciliation_halt().await.unwrap();
        fence_tick(&env, &mut counters, &mut halted).await;
        assert!(env.fence.is_open(), "a clean tick after the clear opens it");
    }

    /// A tick cut short in the ledger wait reports Complete as a sentinel; that must not open it.
    #[tokio::test]
    async fn a_cancelled_tick_never_opens_the_fence() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1_000, 1_000).await;
        // Behind the custody slot, so the tick waits on the ledger and sees the cancel there.
        seed_checkpoint(&env.mock, 0);
        let token = CancellationToken::new();
        token.cancel();

        let _ = run_tick(
            &env,
            &recon_config_zero_tolerance(),
            &mut BreachCounters::default(),
            &mut false,
            &token,
        )
        .await;

        assert_eq!(env.fence.state(), FenceState::Closed);
        assert_eq!(
            env.fence.closed_ticks(),
            0,
            "a cancelled tick is not counted"
        );
    }

    /// The fence is down while the first halt write is still in flight, so no value moves in
    /// process for however long the write and its retries take.
    #[tokio::test]
    async fn a_confirmed_breach_trips_the_fence_before_the_halt_write() {
        let mock = MockStorage::new();
        mock.set_delay("set_reconciliation_halt", Duration::from_millis(300));
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let (custody, mints, supply, envelope, _) = breach_maps();
        let fence = SolvencyFence::closed();
        let mut counters = BreachCounters {
            supply: HashMap::from([(*mints.iter().next().unwrap(), HALT_CONFIRM_TICKS - 1)]),
            ..Default::default()
        };

        let tick = {
            let (storage, fence) = (storage.clone(), fence.clone());
            tokio::spawn(async move {
                let mut halted = false;
                evaluate_and_maybe_halt(
                    &storage,
                    &recon_config_zero_tolerance(),
                    &None,
                    &test_webhook_client(),
                    &custody,
                    1,
                    &HashMap::new(),
                    &mints,
                    &supply,
                    &envelope,
                    &HashMap::new(),
                    None,
                    &mut counters,
                    &mut halted,
                    &fence,
                )
                .await;
                halted
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            fence.state(),
            FenceState::Tripped,
            "tripped before the write"
        );
        assert!(storage.is_reconciliation_halted().await.unwrap().is_none());
        assert!(tick.await.unwrap(), "the write still lands");
    }

    /// The auditor's case on real ticks: a pending withdrawal whose burn the supply read already
    /// shows cannot explain supply above custody, so it must not mask the breach.
    #[tokio::test]
    async fn a_pending_withdrawal_does_not_mask_a_supply_breach() {
        use crate::storage::common::models::{TransactionStatus, TransactionType};
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1_000, 1_200).await;
        seed_row(
            &env.mock,
            mint,
            TransactionType::Withdrawal,
            TransactionStatus::Pending,
            CHANNEL_TIP as i64,
            200,
        );
        assert!(halts_within(&env, HALT_CONFIRM_TICKS as usize).await);
        assert_eq!(env.fence.state(), FenceState::Tripped);

        // Control: a deposit settled after the custody read still explains the gap.
        let control = tick_env(mint, 1_000, 1_200).await;
        seed_row(
            &control.mock,
            mint,
            TransactionType::Deposit,
            TransactionStatus::Completed,
            2,
            200,
        );
        assert!(!halts_within(&control, HALT_CONFIRM_TICKS as usize).await);
    }

    /// A withdrawal burned after the supply anchor explains supply above custody only when its
    /// release left custody by the custody read. A fresh row, or one released after that read,
    /// is still in custody, so it must not mask the breach.
    #[tokio::test]
    async fn an_unreleased_withdrawal_above_the_anchor_does_not_mask_a_breach() {
        let custody_slot = 1;
        // (case, status, slot its release was seen at)
        let cases = [
            ("pending, no release", TransactionStatus::Pending, None),
            (
                "released after the custody read",
                TransactionStatus::Completed,
                Some(custody_slot + 1),
            ),
        ];
        for (case, status, release_slot) in cases {
            let mint = Pubkey::new_unique();
            let env = tick_env(mint, 1_000, 1_200).await;
            seed_checkpoint(&env.mock, custody_slot as u64);
            seed_row(
                &env.mock,
                mint,
                TransactionType::Withdrawal,
                status,
                CHANNEL_TIP as i64 + 1,
                200,
            );
            if let Some(release_slot) = release_slot {
                release_withdrawal(&env.mock, mint, release_slot);
            }
            assert!(
                halts_within(&env, HALT_CONFIRM_TICKS as usize).await,
                "{case}"
            );
            assert_eq!(
                *env.mock.last_envelope_bounds.lock().unwrap(),
                Some((
                    HashMap::from([(mint.to_string(), custody_slot as u64)]),
                    Some(CHANNEL_TIP)
                )),
                "{case}: the custody sweep answers at slot 1"
            );
        }
    }

    // ── unlisted mints ────────────────────────────────────────────────

    /// A `BlockMint` status row and nothing else for `mint`: the shape of an indexer that
    /// started after the `AllowMint`.
    fn seed_history_only(mock: &MockStorage, mint: Pubkey) {
        mock.mint_status_history.lock().unwrap().push(
            crate::storage::common::models::DbMintStatus {
                withdrawals_blocked: true,
                mint_address: mint.to_string(),
                status: "allowed".to_string(),
                effective_slot: 1,
                transaction_index: 0,
                instruction_index: 0,
                inner_index: None,
                signature: format!("history-{mint}"),
                created_at: chrono::Utc::now(),
            },
        );
    }

    /// Listed mint `listed` and unlisted mint `unlisted`. Custody answers both ATAs and, when
    /// `pda`, the unlisted mint's `AllowedMint`; every supply read answers `supply`.
    /// Returns the env and the keys each `getMultipleAccounts` call asked for.
    async fn unlisted_env(
        (listed, listed_custody): (Pubkey, u64),
        (unlisted, unlisted_custody): (Pubkey, u64),
        pda: bool,
        supply: u64,
    ) -> (TickEnv, Arc<std::sync::Mutex<Vec<Vec<String>>>>) {
        use crate::operator::escrow_sweep::tests::{
            allowed_mint_account, mock_channel_clock, mock_multiple_accounts,
        };
        let mut custody = mockito::Server::new_async().await;
        mock_channel_clock(&mut custody, 1, vec![1], Some(1)).await;
        let mut accounts = HashMap::from([
            (
                escrow_ata(listed),
                escrow_ata_account(listed, listed_custody),
            ),
            (
                escrow_ata(unlisted),
                escrow_ata_account(unlisted, unlisted_custody),
            ),
        ]);
        if pda {
            accounts.insert(
                crate::operator::utils::account_util::find_allowed_mint_pda(
                    &test_instance(),
                    &unlisted,
                ),
                allowed_mint_account(),
            );
        }
        let requested = Arc::default();
        mock_multiple_accounts(&mut custody, accounts, vec![1], Arc::clone(&requested)).await;
        let mut channel = mockito::Server::new_async().await;
        mock_channel_supply(&mut channel, supply).await;
        mock_fresh_channel_clock(&mut channel).await;
        let mock = MockStorage::new();
        seed_mints(&mock, &[listed]).await;
        seed_history_only(&mock, unlisted);
        let env = TickEnv {
            custody,
            channel,
            storage: Arc::new(Storage::Mock(mock.clone())),
            mock,
            fence: SolvencyFence::closed(),
            keys: None,
        };
        (env, requested)
    }

    /// The mock mirrors Postgres: a withdrawal whose release the escrow indexer observed puts
    /// its mint in the universe; a withdrawal row alone does not.
    #[tokio::test]
    async fn mock_unlisted_mints_include_released_withdrawals() {
        use crate::storage::common::models::DbObservedRelease;
        let mock = MockStorage::new();
        seed_pending_withdrawal(&mock, 1, 1);
        seed_pending_withdrawal(&mock, 2, 2);
        {
            let mut rows = mock.pending_transactions.lock().unwrap();
            rows[0].mint = "released".to_string();
            rows[1].mint = "unreleased".to_string();
        }
        mock.insert_observed_releases_batch(&[DbObservedRelease {
            withdrawal_nonce: 1,
            signature: "release_1".to_string(),
            slot: 5,
            amount: None,
        }])
        .await
        .unwrap();

        let unlisted = mock.get_unlisted_mints().await.unwrap();

        assert_eq!(unlisted, vec!["released".to_string()]);
    }

    /// A probe restores the liability-dark count it found. The gauge set beside it is not read
    /// here: it is process-wide, so tests running in parallel overwrite it.
    #[tokio::test]
    async fn a_probe_restores_the_liability_dark_count() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 1_000, 1_000).await;
        let (mut counters, mut halted) = (BreachCounters::default(), false);
        let (mut liability_dark, mut input_dark) = (1u32, 0u32);

        let _ = perform_reconciliation_check(
            &env.storage,
            &recon_config_zero_tolerance(),
            &fast_rpc(env.custody.url()),
            &fast_rpc(env.channel.url()),
            test_instance(),
            None,
            &test_webhook_client(),
            &MaskedAlerts::default(),
            &None,
            &mut None,
            &mut counters,
            &mut halted,
            &mut liability_dark,
            &mut input_dark,
            &CancellationToken::new(),
            &env.fence,
            true,
        )
        .await;

        assert_eq!(
            liability_dark, 1,
            "the probe's unknown ledger is not counted"
        );
    }

    #[tokio::test]
    async fn an_unlisted_mint_is_checked_for_supply_and_custody() {
        let (listed, unlisted) = (Pubkey::new_unique(), Pubkey::new_unique());
        let (env, requested) = unlisted_env((listed, 1_200), (unlisted, 1_000), true, 1_200).await;
        let (mut counters, mut halted) = (BreachCounters::default(), false);

        fence_tick(&env, &mut counters, &mut halted).await;

        assert_eq!(counters.supply.get(&unlisted).copied(), Some(1), "checked");
        assert_eq!(
            counters.supply.get(&listed),
            None,
            "the listed mint is unaffected"
        );
        assert_eq!(
            requested.lock().unwrap().len(),
            2,
            "one PDA read, one custody read"
        );
    }

    /// No unlisted mint, no PDA read: the extra call is paid only by partial-range databases.
    #[tokio::test]
    async fn no_unlisted_mint_means_no_pda_read() {
        use crate::operator::escrow_sweep::tests::{mock_channel_clock, mock_multiple_accounts};
        let mint = Pubkey::new_unique();
        let mut env = tick_env(mint, 1_000, 1_000).await;
        seed_checkpoint(&env.mock, 1);
        env.custody.reset();
        mock_channel_clock(&mut env.custody, 1, vec![1], Some(1)).await;
        let requested = Arc::default();
        let accounts = HashMap::from([(escrow_ata(mint), escrow_ata_account(mint, 1_000))]);
        mock_multiple_accounts(&mut env.custody, accounts, vec![1], Arc::clone(&requested)).await;

        fence_tick(&env, &mut BreachCounters::default(), &mut false).await;

        assert!(env.fence.is_open());
        assert_eq!(requested.lock().unwrap().len(), 1, "custody only");
    }

    /// An unlisted mint whose `AllowedMint` cannot be read has no custody reading, so both arms
    /// hold its streak (its custody would otherwise read as 0) and the tick counts as dark.
    #[tokio::test]
    async fn an_unlisted_mint_without_a_pda_marks_the_tick_missing() {
        let (listed, unlisted) = (Pubkey::new_unique(), Pubkey::new_unique());
        let (env, _) = unlisted_env((listed, 1_200), (unlisted, 0), false, 1_200).await;
        seed_checkpoint(&env.mock, 1);
        // The unlisted mint owes deposits; the listed one is 50 short, so it shows as evaluated.
        env.mock.set_mint_balances(vec![
            ledger_row(&listed.to_string(), 1_250, 0),
            ledger_row(&unlisted.to_string(), 500, 0),
        ]);
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted, mut input_dark) = (BreachCounters::default(), false, 0);
        // Streaks from earlier readable ticks: an unreadable tick is no evidence either way.
        counters.supply.insert(unlisted, 2);
        counters.liability.insert(unlisted, 2);

        one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;

        assert_eq!(input_dark, 1, "the tick is missing an input");
        assert_eq!(
            counters.supply.get(&unlisted).copied(),
            Some(2),
            "no supply verdict: streak held"
        );
        assert_eq!(
            counters.liability.get(&unlisted).copied(),
            Some(2),
            "no custody, no liability verdict: streak held"
        );
        assert_eq!(
            counters.liability.get(&listed).copied(),
            Some(1),
            "listed still evaluated"
        );
        assert_eq!(env.fence.state(), FenceState::Closed);

        // Fail closed: with the listed mint clean, three such ticks raise only the outage halt.
        env.mock.set_mint_balances(vec![
            ledger_row(&listed.to_string(), 1_200, 0),
            ledger_row(&unlisted.to_string(), 500, 0),
        ]);
        let mut counters = BreachCounters::default();
        for _ in 0..INPUT_DARK_HALT_TICKS {
            one_tick(&env, &config, &mut counters, &mut halted, &mut input_dark).await;
        }
        let halt = env.storage.is_reconciliation_halted().await.unwrap();
        assert!(
            halt.is_some_and(|h| !h.insolvency),
            "an outage halt, not an insolvency"
        );
        assert_eq!(env.fence.state(), FenceState::Closed);
    }

    /// Within the grace window a lagging escrow checkpoint is not a failed read: it stays on
    /// the liability-dark alert path and does not feed the input-dark halt.
    #[tokio::test]
    async fn checkpoint_lag_is_not_an_input_failure() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        seed_checkpoint(&env.mock, 0);
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 0)]);
        let (mut liability_dark, mut input_dark) = (0, 0);
        run_tick_full(
            &env,
            &recon_config_zero_tolerance(),
            &mut BreachCounters::default(),
            &mut false,
            &CancellationToken::new(),
            &mut liability_dark,
            &mut input_dark,
        )
        .await
        .unwrap();
        assert_eq!((liability_dark, input_dark), (1, 0));
    }

    /// Past the grace window a lagging checkpoint is a missing input, so a long stall halts
    /// through the inputs-dark path instead of leaving the drain check off for good.
    #[tokio::test]
    async fn a_long_checkpoint_lag_halts_through_the_inputs_dark_path() {
        let mint = Pubkey::new_unique();
        let env = tick_env(mint, 100, 100).await;
        env.mock
            .set_mint_balances(vec![ledger_row(&mint.to_string(), 100, 0)]);
        let config = recon_config_zero_tolerance();
        let (mut counters, mut halted) = (BreachCounters::default(), false);
        let (mut liability_dark, mut input_dark) = (0, 0);

        // The report's starting point: a covered clean tick has opened the fence.
        seed_checkpoint(&env.mock, 1);
        run_tick_full(
            &env,
            &config,
            &mut counters,
            &mut halted,
            &CancellationToken::new(),
            &mut liability_dark,
            &mut input_dark,
        )
        .await
        .unwrap();
        assert!(env.fence.is_open());

        seed_checkpoint(&env.mock, 0);
        for _ in 0..LIABILITY_LAG_GRACE_TICKS {
            run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut liability_dark,
                &mut input_dark,
            )
            .await
            .unwrap();
        }
        assert_eq!(
            input_dark, 0,
            "lag stays alert-only inside the grace window"
        );
        assert!(!halted);

        for _ in 0..INPUT_DARK_HALT_TICKS {
            run_tick_full(
                &env,
                &config,
                &mut counters,
                &mut halted,
                &CancellationToken::new(),
                &mut liability_dark,
                &mut input_dark,
            )
            .await
            .unwrap();
        }
        assert!(halted, "the inputs-dark halt follows the grace window");
        let halt = env
            .storage
            .is_reconciliation_halted()
            .await
            .unwrap()
            .expect("the flag is set");
        assert!(!halt.insolvency, "an outage halt: nothing is proven wrong");
        assert!(
            halt.reason
                .contains("escrow checkpoint has not reached the custody slot"),
            "{}",
            halt.reason
        );
    }

    /// Both halt kinds pull the same levers, but only a proven insolvency quarantines.
    #[tokio::test]
    async fn freeze_pipelines_quarantines_only_when_asked() {
        use crate::storage::common::models::TransactionStatus;
        use private_channel_metrics::{HealthConfig, HealthOutcome, HealthState};
        for (kind, expected) in [
            (HaltKind::Insolvency, TransactionStatus::ManualReview),
            (HaltKind::Outage, TransactionStatus::Pending),
        ] {
            let mock = MockStorage::new();
            seed_pending_withdrawal(&mock, 1, 1);
            let storage = Arc::new(Storage::Mock(mock.clone()));
            let health = HealthState::new(HealthConfig::operator());

            let in_force =
                freeze_pipelines(&storage, &Some(health.clone()), "test freeze", kind).await;

            assert_eq!(in_force, Some(kind));
            assert!(storage.is_reconciliation_halted().await.unwrap().is_some());
            assert_eq!(
                mock.pending_transactions.lock().unwrap()[0].status,
                expected,
                "{kind:?}"
            );
            assert!(matches!(
                health.check(),
                HealthOutcome::ForcedUnhealthy { .. }
            ));
        }
    }

    /// An outage write that finds an insolvency in force leaves the outage text off /health,
    /// and a later insolvency replaces an outage latch.
    #[tokio::test]
    async fn freeze_pipelines_latches_only_the_kind_in_force() {
        use private_channel_metrics::{HealthConfig, HealthOutcome, HealthState};
        let reason = |h: &HealthState| match h.check() {
            HealthOutcome::ForcedUnhealthy { reason } => Some(reason),
            _ => None,
        };

        let mock = MockStorage::new();
        mock.set_reconciliation_halt("mint X insolvent")
            .await
            .unwrap();
        let storage = Arc::new(Storage::Mock(mock));
        let health = HealthState::new(HealthConfig::operator());
        let in_force =
            freeze_pipelines(&storage, &Some(health.clone()), "outage", HaltKind::Outage).await;
        assert_eq!(in_force, Some(HaltKind::Insolvency));
        assert_eq!(reason(&health), None, "the outage text must not be latched");

        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let health = HealthState::new(HealthConfig::operator());
        freeze_pipelines(&storage, &Some(health.clone()), "outage", HaltKind::Outage).await;
        freeze_pipelines(
            &storage,
            &Some(health.clone()),
            "insolvent",
            HaltKind::Insolvency,
        )
        .await;
        assert_eq!(reason(&health).as_deref(), Some("insolvent"));
    }

    /// A confirmed insolvency latches /health before any storage write is awaited, so a halt
    /// write stuck behind a lock cannot keep the service green.
    #[tokio::test(start_paused = true)]
    async fn insolvency_forces_unhealthy_before_the_halt_write() {
        use private_channel_metrics::{HealthConfig, HealthOutcome, HealthState};
        let mock = MockStorage::new();
        mock.set_delay(
            "set_reconciliation_halt",
            std::time::Duration::from_secs(60),
        );
        let storage = Arc::new(Storage::Mock(mock.clone()));
        let health = HealthState::new(HealthConfig::operator());

        let freeze = {
            let (storage, health) = (storage.clone(), health.clone());
            tokio::spawn(async move {
                freeze_pipelines(&storage, &Some(health), "insolvent", HaltKind::Insolvency).await
            })
        };
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            mock.reconciliation_halt.lock().unwrap().is_none(),
            "the halt write is still in flight"
        );
        assert!(
            matches!(health.check(), HealthOutcome::ForcedUnhealthy { .. }),
            "/health must be red before the write lands"
        );
        assert_eq!(freeze.await.unwrap(), Some(HaltKind::Insolvency));
    }

    /// The flag write is retried within the tick, and a write that never lands is reported.
    #[tokio::test]
    async fn freeze_pipelines_reports_whether_the_flag_landed() {
        for (failures, expected) in [(1, true), (HALT_WRITE_ATTEMPTS as usize, false)] {
            let mock = MockStorage::new();
            mock.set_fail_times("set_reconciliation_halt", failures);
            let storage = Arc::new(Storage::Mock(mock.clone()));

            let in_force =
                freeze_pipelines(&storage, &None, "test freeze", HaltKind::Insolvency).await;

            assert_eq!(in_force.is_some(), expected, "{failures} failed writes");
            assert_eq!(mock.reconciliation_halt.lock().unwrap().is_some(), expected);
        }
    }

    #[tokio::test]
    async fn inputs_dark_alert_without_url_is_ok() {
        let result = send_inputs_dark_halt_alert(&None, 3, "reason", &test_webhook_client()).await;
        assert!(result.is_ok());
    }

    fn test_webhook_client() -> WebhookClient {
        WebhookClient::new(
            Duration::from_secs(10),
            WebhookRetryConfig::new(3, Duration::from_millis(500), Duration::from_secs(5)),
        )
        .expect("test webhook client")
    }

    #[tokio::test]
    async fn test_send_webhook_alert_no_url() {
        // Test with no webhook URL configured - should not fail
        let mint = Pubkey::new_unique();
        let mismatches = vec![BalanceMismatch {
            mint,
            on_chain_balance: 1000,
            db_balance: 900,
            delta_bps: 1000,
        }];

        let client = test_webhook_client();
        let result = send_webhook_alert(&None, &mismatches, &client).await;
        assert!(
            result.is_ok(),
            "Should succeed when no webhook URL configured"
        );
    }

    #[tokio::test]
    async fn test_send_webhook_alert_empty_mismatches() {
        // Test with empty mismatches - should succeed immediately
        let webhook_url = Some("http://example.com/webhook".to_string());
        let mismatches: Vec<BalanceMismatch> = vec![];

        let client = test_webhook_client();
        let result = send_webhook_alert(&webhook_url, &mismatches, &client).await;
        assert!(result.is_ok(), "Should succeed with empty mismatches");
    }

    #[tokio::test]
    async fn test_send_webhook_alert_success() {
        // Test successful webhook delivery with mockito
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .with_status(200)
            .with_header("content-type", "application/json")
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let mint = Pubkey::new_unique();
        let mismatches = vec![BalanceMismatch {
            mint,
            on_chain_balance: 1000,
            db_balance: 900,
            delta_bps: 1000,
        }];

        let client = test_webhook_client();
        let result = send_webhook_alert(&webhook_url, &mismatches, &client).await;
        assert!(result.is_ok(), "Should successfully send webhook");

        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_send_webhook_alert_retry_then_success() {
        // Test webhook retry logic - fail once, then succeed
        let mut server = mockito::Server::new_async().await;

        // First request fails with 500
        let mock_fail = server
            .mock("POST", "/")
            .with_status(500)
            .expect(1)
            .create_async()
            .await;

        // Second request succeeds
        let mock_success = server
            .mock("POST", "/")
            .with_status(200)
            .expect(1)
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let mint = Pubkey::new_unique();
        let mismatches = vec![BalanceMismatch {
            mint,
            on_chain_balance: 1000,
            db_balance: 900,
            delta_bps: 1000,
        }];

        let client = test_webhook_client();
        let result = send_webhook_alert(&webhook_url, &mismatches, &client).await;
        assert!(result.is_ok(), "Should succeed after retry");

        mock_fail.assert_async().await;
        mock_success.assert_async().await;
    }

    #[tokio::test]
    async fn test_send_webhook_alert_max_retries_exceeded() {
        // Test webhook fails after max retries
        let mut server = mockito::Server::new_async().await;

        // All requests fail with 500
        let mock = server
            .mock("POST", "/")
            .with_status(500)
            .expect(3) // Should retry 3 times
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let mint = Pubkey::new_unique();
        let mismatches = vec![BalanceMismatch {
            mint,
            on_chain_balance: 1000,
            db_balance: 900,
            delta_bps: 1000,
        }];

        let client = test_webhook_client();
        let result = send_webhook_alert(&webhook_url, &mismatches, &client).await;
        assert!(result.is_err(), "Should fail after max retries");
        assert!(
            matches!(result.unwrap_err(), OperatorError::WebhookError(_)),
            "Should return WebhookError"
        );

        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_send_webhook_alert_multiple_mismatches() {
        // Test sending multiple webhook alerts
        let mut server = mockito::Server::new_async().await;

        let mock = server
            .mock("POST", "/")
            .with_status(200)
            .expect(2) // Should send 2 webhooks
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let mint1 = Pubkey::new_unique();
        let mint2 = Pubkey::new_unique();
        let mismatches = vec![
            BalanceMismatch {
                mint: mint1,
                on_chain_balance: 1000,
                db_balance: 900,
                delta_bps: 1000,
            },
            BalanceMismatch {
                mint: mint2,
                on_chain_balance: 2000,
                db_balance: 1800,
                delta_bps: 1000,
            },
        ];

        let client = test_webhook_client();
        let result = send_webhook_alert(&webhook_url, &mismatches, &client).await;
        assert!(result.is_ok(), "Should successfully send all webhooks");

        mock.assert_async().await;
    }

    // ── orphan-deposit webhook alert tests ────────────────────────────────

    #[tokio::test]
    async fn test_send_orphan_deposit_alert_no_url() {
        // No webhook URL configured with orphan ids present -> no-op Ok(())
        let orphan_ids = vec![123_i64, 456];

        let client = test_webhook_client();
        let result = send_orphan_deposit_alert(&None, &orphan_ids, &client).await;
        assert!(
            result.is_ok(),
            "Should succeed when no webhook URL configured"
        );
    }

    #[tokio::test]
    async fn test_send_orphan_deposit_alert_success() {
        // Successful single POST of the orphan id payload
        let mut server = mockito::Server::new_async().await;
        // Assert the received alert carries the expected payload. The
        // timestamp is dynamic, so match only the stable fields via partial
        // JSON.
        let mock = server
            .mock("POST", "/")
            .match_body(mockito::Matcher::PartialJson(serde_json::json!({
                "row_count": 2,
                "orphan_ids": [123, 456],
            })))
            .with_status(200)
            .with_header("content-type", "application/json")
            .expect(1)
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let orphan_ids = vec![123_i64, 456];

        let client = test_webhook_client();
        let result = send_orphan_deposit_alert(&webhook_url, &orphan_ids, &client).await;
        assert!(result.is_ok(), "Should successfully send orphan webhook");

        // Verifies the request was received AND its body matched the payload.
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_send_orphan_deposit_alert_max_retries_exceeded() {
        // All requests fail -> returns WebhookError after exhausting retries
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .with_status(500)
            .expect(3) // Should retry 3 times
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let orphan_ids = vec![123_i64];

        let client = test_webhook_client();
        let result = send_orphan_deposit_alert(&webhook_url, &orphan_ids, &client).await;
        assert!(result.is_err(), "Should fail after max retries");
        assert!(
            matches!(result.unwrap_err(), OperatorError::WebhookError(_)),
            "Should return WebhookError"
        );

        mock.assert_async().await;
    }

    /// Baseline tick posts the full orphan set once; a steady-state tick with the same orphans posts nothing more.
    #[tokio::test]
    async fn check_orphan_deposit_rows_webhook_posts_baseline_once_then_silent() {
        let mut server = mockito::Server::new_async().await;
        // Exactly one POST is expected across both ticks: the baseline.
        let mock = server
            .mock("POST", "/")
            .with_status(200)
            .expect(1)
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let client = test_webhook_client();

        let mock_storage = MockStorage::new();
        seed_orphan_deposit(&mock_storage, "mint_a");
        seed_orphan_deposit(&mock_storage, "mint_b");
        let storage = Arc::new(Storage::Mock(mock_storage));

        let mut state: Option<HashSet<i64>> = None;

        // Baseline tick: posts the full current orphan set.
        check_orphan_deposit_rows(&storage, &mut state, &client, &webhook_url).await;
        assert_eq!(
            state.as_ref().map(|s| s.len()),
            Some(2),
            "baseline should capture every current orphan"
        );

        // Steady-state tick: same orphans, no new ids -> no additional POST.
        check_orphan_deposit_rows(&storage, &mut state, &client, &webhook_url).await;
        assert_eq!(
            state.as_ref().map(|s| s.len()),
            Some(2),
            "steady-state tick must leave the dedup set unchanged"
        );

        mock.assert_async().await;
    }

    /// A newly-arrived orphan in a delta tick posts exactly once for the new
    /// id (not the already-seen ones).
    #[tokio::test]
    async fn check_orphan_deposit_rows_webhook_posts_new_orphan_once() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .with_status(200)
            .expect(1)
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let client = test_webhook_client();

        let mock_storage = MockStorage::new();
        let id_a = seed_orphan_deposit(&mock_storage, "mint_a");
        let id_b = seed_orphan_deposit(&mock_storage, "mint_b");
        let storage = Arc::new(Storage::Mock(mock_storage));

        // Pre-seed dedup state as if `id_a` had already been alerted; only
        // `id_b` is new and should drive a single webhook POST.
        let mut state: Option<HashSet<i64>> = Some([id_a].into_iter().collect());

        check_orphan_deposit_rows(&storage, &mut state, &client, &webhook_url).await;

        let seen = state.expect("state should remain Some after delta tick");
        assert_eq!(
            seen.len(),
            2,
            "dedup set should now hold both the pre-seen and the new orphan"
        );
        assert!(
            seen.contains(&id_a),
            "already-seen orphan must stay in the dedup set"
        );
        assert!(
            seen.contains(&id_b),
            "newly-arrived orphan must be added to the dedup set"
        );

        // Exactly one POST: only the new id (`id_b`) is alerted; the
        // already-seen `id_a` does not re-post.
        mock.assert_async().await;
    }

    /// A failed baseline alert must leave state `None` so the next tick retries
    /// instead of suppressing the orphan forever.
    #[tokio::test]
    async fn check_orphan_deposit_rows_failed_webhook_does_not_seed_baseline_state() {
        let mut server = mockito::Server::new_async().await;
        // Endpoint is down: every attempt 500s, so the alert exhausts retries.
        let mock = server
            .mock("POST", "/")
            .with_status(500)
            .expect(3) // alert exhausts its 3 retries
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let client = test_webhook_client();

        let mock_storage = MockStorage::new();
        seed_orphan_deposit(&mock_storage, "mint_a");
        let storage = Arc::new(Storage::Mock(mock_storage));

        let mut state: Option<HashSet<i64>> = None;
        check_orphan_deposit_rows(&storage, &mut state, &client, &webhook_url).await;

        assert!(
            state.is_none(),
            "failed baseline alert must leave dedup state unset so the next tick retries"
        );
        mock.assert_async().await;
    }

    /// A failed delta alert must not mark the new orphan seen, so a later tick
    /// re-alerts.
    #[tokio::test]
    async fn check_orphan_deposit_rows_failed_webhook_does_not_mark_new_orphan_seen() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/")
            .with_status(500)
            .expect(3) // alert exhausts its 3 retries
            .create_async()
            .await;

        let webhook_url = Some(server.url());
        let client = test_webhook_client();

        let mock_storage = MockStorage::new();
        let id_a = seed_orphan_deposit(&mock_storage, "mint_a");
        let storage = Arc::new(Storage::Mock(mock_storage));

        // Already in delta mode (baseline established as empty); id_a is new.
        let mut state: Option<HashSet<i64>> = Some(HashSet::new());
        check_orphan_deposit_rows(&storage, &mut state, &client, &webhook_url).await;

        let seen = state.expect("state must remain Some after a delta tick");
        assert!(
            !seen.contains(&id_a),
            "a new orphan whose alert failed must not be marked seen (so it re-alerts)"
        );
        mock.assert_async().await;
    }

    // The dedup tests below cover the orphan-detection wiring at the
    // boundary we *can* exercise without a test validator: the
    // `check_orphan_deposit_rows` helper, driven through its three state
    // transitions (baseline / stable / new-orphan) plus the
    // storage-error path.

    /// Insert a deposit row whose mint has no `mints` entry. Used by the
    /// dedup tests below, the actual orphan-detection SQL is exercised by
    /// the storage-layer tests; here we only need MockStorage to return the
    /// mint as orphaned so `check_orphan_deposit_rows` is driven through
    /// its state transitions.
    fn seed_orphan_deposit(
        mock: &crate::storage::common::storage::mock::MockStorage,
        mint: &str,
    ) -> i64 {
        use crate::storage::common::models::{DbTransaction, TransactionStatus, TransactionType};
        use chrono::Utc;
        // The orphan query only judges deposits the escrow checkpoint covers.
        seed_checkpoint(mock, 1);
        let mut txs = mock.pending_transactions.lock().unwrap();
        let id = txs.len() as i64 + 1;
        txs.push(DbTransaction {
            id,
            signature: format!("sig_orphan_{}", mint),
            trace_id: format!("trace_orphan_{}", mint),
            slot: 1,
            initiator: "init".to_string(),
            recipient: "recip".to_string(),
            mint: mint.to_string(),
            amount: TokenAmount(1),
            memo: None,
            transaction_type: TransactionType::Deposit,
            withdrawal_nonce: None,
            status: TransactionStatus::Pending,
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
        });
        id
    }

    /// Baseline tick (`None` in → `Some` out): full current orphan set is
    /// captured into the dedup cache, info-log only.
    #[tokio::test]
    async fn check_orphan_deposit_rows_baseline_seeds_state() {
        let mock = MockStorage::new();
        let id_a = seed_orphan_deposit(&mock, "mint_a");
        let id_b = seed_orphan_deposit(&mock, "mint_b");

        let storage = Arc::new(Storage::Mock(mock));
        let mut state: Option<HashSet<i64>> = None;

        check_orphan_deposit_rows(&storage, &mut state, &test_webhook_client(), &None).await;

        let seen = state.expect("baseline tick must populate dedup cache");
        assert_eq!(
            seen.len(),
            2,
            "baseline should capture every current orphan"
        );
        assert!(seen.contains(&id_a));
        assert!(seen.contains(&id_b));
    }

    /// Baseline with no orphans still flips state to `Some(empty)` so the
    /// next tick is in delta mode.
    #[tokio::test]
    async fn check_orphan_deposit_rows_baseline_with_no_orphans_still_flips_state() {
        let storage = Arc::new(Storage::Mock(MockStorage::new()));
        let mut state: Option<HashSet<i64>> = None;

        check_orphan_deposit_rows(&storage, &mut state, &test_webhook_client(), &None).await;

        let seen = state.expect("baseline must seed state even when empty");
        assert!(seen.is_empty());
    }

    /// Delta tick where the orphan set hasn't changed: dedup cache must not
    /// grow and nothing should be logged (cache contents unchanged).
    #[tokio::test]
    async fn check_orphan_deposit_rows_stable_orphans_dont_realert() {
        let mock = MockStorage::new();
        let id_a = seed_orphan_deposit(&mock, "mint_a");

        let storage = Arc::new(Storage::Mock(mock));
        // Pre-seed dedup state as if a prior baseline tick had already
        // captured `id_a`. A second tick with the same row must be a no-op
        // as far as state is concerned.
        let mut state: Option<HashSet<i64>> = Some([id_a].into_iter().collect());

        check_orphan_deposit_rows(&storage, &mut state, &test_webhook_client(), &None).await;

        let seen = state.expect("state should remain Some after delta tick");
        assert_eq!(seen.len(), 1, "stable orphan must not grow the cache");
        assert!(seen.contains(&id_a));
    }

    /// Delta tick where a NEW orphan row has appeared, even sharing the same
    /// mint as a previously-seen orphan: the new id must extend the cache.
    /// This is the regression guard for the old mint-level dedup, which
    /// would have silently suppressed subsequent deposits on a known mint.
    #[tokio::test]
    async fn check_orphan_deposit_rows_new_orphan_extends_cache() {
        let mock = MockStorage::new();
        let id_a = seed_orphan_deposit(&mock, "shared_mint");
        let id_b = seed_orphan_deposit(&mock, "shared_mint");

        let storage = Arc::new(Storage::Mock(mock));
        // Cache already contains `id_a` from a prior tick. `id_b` is a
        // brand-new orphan row (same mint, different deposit) that must
        // trigger the error log even though the mint is already "known".
        let mut state: Option<HashSet<i64>> = Some([id_a].into_iter().collect());

        check_orphan_deposit_rows(&storage, &mut state, &test_webhook_client(), &None).await;

        let seen = state.expect("state should remain Some after delta tick");
        assert_eq!(seen.len(), 2, "cache should grow by exactly the new row");
        assert!(seen.contains(&id_a));
        assert!(seen.contains(&id_b));
    }

    /// Storage failure must leave the dedup state untouched so the next
    /// tick can retry the baseline (or delta) cleanly.
    #[tokio::test]
    async fn check_orphan_deposit_rows_storage_error_preserves_state() {
        let mock = MockStorage::new();
        mock.set_should_fail("get_orphan_deposit_ids", true);
        let storage = Arc::new(Storage::Mock(mock));
        let mut state: Option<HashSet<i64>> = None;

        check_orphan_deposit_rows(&storage, &mut state, &test_webhook_client(), &None).await;

        assert!(
            state.is_none(),
            "baseline must not be marked done if the storage query failed"
        );
    }
}
