# Runbooks - Operator

Operator runbooks for the Solana Private Channels payment-channel system. Covers both the
withdrawal operator (private channel → Solana releases) and the deposit / escrow
operator (Solana → private channel mints). Start here when an alert fires.

The two operators have different failure shapes: withdrawals can halt
the pipeline (a nonce gap the chain will reject), deposits cannot. The
dispatch table below routes by webhook + `transaction_type`.

> **Seven conditions are not webhook-routed.** Two indexer wedges page through
> Grafana instead, because they change no transaction row: **`block_unavailable`**,
> see [`indexer_block_unavailable.md`](indexer_block_unavailable.md), and
> **`parse_failed`**, an instruction the indexer supports but cannot decode, see
> [`indexer_parse_failed.md`](indexer_parse_failed.md).
>
> **A third condition pages through Grafana, not the webhook.** The
> **`sender-lock-lost`** alert fires when a sender cannot prove it still owns
> its Postgres advisory lock and shuts the whole operator down to stop two
> senders running at once. It changes no transaction row, so it is not in the
> dispatch table; see
> [`sender_lock_lost_runbook.md`](sender_lock_lost_runbook.md).
>
> **A fourth condition pages through Grafana, not the webhook.** The
> **`live-state-lock-lost`** alert fires when an indexer, operator or resync
> cannot prove it still owns the live-state lock, which is what keeps live
> workers and a destructive resync off the same database. The same runbook
> covers the refusals that lock produces at startup, a worker refusing because a
> resync did not finish, and a resync refusing while work is still in flight; see
> [`live_state_lock_runbook.md`](live_state_lock_runbook.md).
>
> **Three halts have no dedicated alert.** The **withdrawal bitmap boot
> pre-flight** fires no "pipeline halted" event and marks no row `failed`.
> A chain-ahead nonce with a landed journaled release is repaired at boot and
> the operator starts; any other chain-ahead nonce, a database-ahead
> divergence, or a check that cannot run at all, makes it
> **refuse to start**, surfacing as a boot-time crash-loop with
> `Withdraw boot pre-flight failed, refusing to start` in the operator logs.
> Recognize it by that pattern, not a single alert, and not via this
> dispatch table. See
> [`withdrawal_pipeline_halt_runbook.md`](withdrawal_pipeline_halt_runbook.md).
> The **`StartSlotAheadOfCheckpoint`** startup refusal is the other: a
> configured start slot sits above the durable checkpoint, so booting would
> skip slots nothing would ever go back for. It also shows as a boot-time
> crash-loop, recognized by that marker in the indexer logs; see
> [`indexer_start_slot_ahead_of_checkpoint.md`](indexer_start_slot_ahead_of_checkpoint.md).
> The **channel fence** refusal is the third: the channel primary was restored
> behind the indexer DB, so the withdraw indexer and both operators exit at
> boot with an error naming `ChannelFence`; see
> [`withdrawal_pipeline_halt_runbook.md`](withdrawal_pipeline_halt_runbook.md#channel-fence-refused).
> A **negative checkpoint or fence slot** is the fourth: the service exits at boot
> with `indexer_state.<column> for <program> is negative`; see
> [`reconciliation_halt_runbook.md`](reconciliation_halt_runbook.md#repair-a-negative-checkpoint-or-fence-slot).
>
> A **startup backfill** that cannot fetch or decode a slot also exits and is
> restarted in a loop, usually too fast for `indexer-block-unavailable` to fire.
> Recognize it by `Startup backfill failed` in the indexer logs; see
> [`indexer_block_unavailable.md`](indexer_block_unavailable.md).
>
> **One node condition crash-loops instead of alerting.** A row in the node's
> `accounts` table that will not deserialize makes the executor refuse to run any
> batch touching it, so the node exits and is restarted in a loop. It marks no
> transaction row, and is detected from
> `private_channel_executor_corrupt_account_total` plus the pubkey in the
> executor log; see [`corrupt_account_row.md`](corrupt_account_row.md).
>
> **One node condition refuses to start and takes writes down with it.** A write
> or aio node that cannot take the Postgres writer lease exits at startup, and
> the gateway has only one write URL, so no transaction is accepted while it is
> down. The lock is normally freed the instant the old node's socket closes; a
> host that vanishes without closing it is the case that sticks. Recognize it
> from the boot loop plus `already holds the writer lease` in the node log; see
> [`writer_lease_unavailable.md`](writer_lease_unavailable.md).

## Alert dispatch

The **alert webhook** in `db_transaction_writer.rs` is the only
configured paging mechanism today. It fires on `Failed`,
`FailedReminted`, and `ManualReview` status transitions (single attempt,
no retries). Alerts are queued off the status-write path (up to 1024) and
posted one at a time; when the queue is full an alert is dropped and counted
as `error_reason="alert_queue_full"`, which pages through the Grafana
`alerts-dropped` rule, and its ERROR log line still fires. On shutdown the
remaining alerts, the post in flight included, get 5s; what is not posted is
logged at ERROR as `Alert drain timed out` with its `transaction_ids`. The
process exits right after, so its `alert_drain_dropped` count may never be
scraped: after a restart, that log line is the record of who was not paged. A
post the endpoint fails or does not answer within 10s is lost too; it is counted
as `alert_post_failed`, pages through the same rule, and its id is in the WARN
line. An `error_message` ending in `(status write unverified; check the row)`
means the operator could not confirm its status write: a row still `processing`
is redone by recovery, which pages again; otherwise handle it as the payload's
status. A row can also be paged twice with different reasons: a late outcome
from an earlier attempt still pages when the row is already in that status.
Neither reason is stored on the row, so check both against the row's current
state before following a path below. Dispatch below is keyed on the webhook
payload plus the row's `transaction_type`, which the payload does not carry:
look it up with `SELECT transaction_type FROM transactions WHERE id = <transaction_id>`.

| Alert (webhook payload) | `transaction_type` (from the row) | Symptom | Runbook |
|---|---|---|---|
| `status=manual_review` | `withdrawal` | Single row stopped; pipeline may also be halted. | [`withdrawal_manual_review.md`](withdrawal_manual_review.md) |
| `status=manual_review` | `deposit` | Single row stopped — deterministic build error (processor), sender-side post-JIT mint failure (mint authority mismatch / corrupt state), recovery-worker idempotency lookup failure, or mint not in the `AllowMint` allowlist (processor-side gate). No halt, no collateral. | [`deposit_manual_review.md`](deposit_manual_review.md) |
| `status=failed` | `withdrawal` | Single row terminated without on-chain proof. Rare for withdrawals. | [`withdrawal_failed.md`](withdrawal_failed.md) |
| `status=failed` | `deposit` | **Primary deposit alert.** Sender-side terminal failure (RPC, build, confirmation, on-chain rejection). | [`deposit_failed.md`](deposit_failed.md) |
| `status=failed_reminted` | `withdrawal` | Withdrawal failed; remint succeeded. Reconcile only. | [`withdrawal_failed_reminted.md`](withdrawal_failed_reminted.md) |
| `status=manual_review` with a confidential park label (`confidential_*`, `destination_not_ready`, `public_balance_low`) | `withdrawal` | A confidential withdrawal, or a public one on a confidential mint, parked before or after a journal-gated send. | [`confidential_transfers.md`](confidential_transfers.md#park-labels) |

## First action regardless of alert

1. Capture the alert payload (transaction_id, error_message, processed_at) and
   the row's `transaction_type` (not in the payload; read it from `transactions`).
2. Run the on-chain verification procedure that matches the
   `transaction_type`:
   - Withdrawals → [`_verify_onchain_release.md`](_verify_onchain_release.md)
   - Deposits → [`_verify_onchain_mint.md`](_verify_onchain_mint.md)
3. Do not take recovery action until you have a verdict.

## Recovery SQL is bookkeeping; fund restoration is human-in-the-loop

A core design property of these runbooks: the recovery `UPDATE`
statements only change the operator's view of a row. They do not move
on-chain funds, mint, burn, or refund anything. That separation is
intentional - it lets a single human-readable command resolve the
operator's state without coupling it to any chain action that might
itself fail.

The system has exactly one **automatic** restoration path: a
withdrawal that fails sender-side on Solana auto-remints the user's
burned private channel tokens. That outcome ends with `status=failed_reminted`
and no human action.

Every other terminal outcome - withdrawal `failed` after a build error,
withdrawal where both the on-chain release and the auto-remint failed,
deposit `manual_review` with bad row data, deposit `failed` whose
underlying condition can't be remedied -
**routes to a human via Tier 1 escalation**. The recovery SQL marks
the operator's bookkeeping done; the actual fund restoration (manual
remint, compensating release, off-chain refund) is a separate step
the on-call operator coordinates with treasury and tracks in the
incident record.

When you run a recovery `UPDATE`, you are not "fixing the user." You
are making the operator's state consistent so the pipeline can
resume. The user-side fix lives in the Tier 1 escalation channel.
The runbooks call this out at every relevant site.

## Reference

- [`_glossary.md`](_glossary.md) - status state machine, webhook schema,
  metrics, withdrawal/deposit asymmetries.
- [`_verify_onchain_release.md`](_verify_onchain_release.md) - withdrawal
  on-chain check (Solana mainnet).
- [`_verify_onchain_mint.md`](_verify_onchain_mint.md) - deposit
  on-chain check (private channel chain).
- [`_escalation.md`](_escalation.md) - escalation tiers and contacts.
  Every "escalate" call-site in the recovery runbooks links here.
- [`withdrawal_pipeline_halt_runbook.md`](withdrawal_pipeline_halt_runbook.md) -
  the withdrawal-bitmap startup halt (log-discovered, not paged).
- [`reconciliation_halt_runbook.md`](reconciliation_halt_runbook.md) - the runtime
  reconciliation halt: a proven per-mint insolvency freezes both operators'
  fetchers, quarantines active withdrawals and forces both operators'
  `/health` to 503. Inputs that stay unreadable for three ticks halt the same
  way, without the quarantine. So does an escrow indexer that refuses to start over a mint
  with more withdrawn than deposited; the runbook has that repair. The halt webhook (configure `reconciliation_webhook_url`) and
  the Grafana fence-tripped and inputs-dark alerts page; the 503 also trips the service-down probes.
  Recovery is manual.
- [`indexer_block_unavailable.md`](indexer_block_unavailable.md) - the indexer
  refusing to checkpoint past a slot whose block the RPC endpoint will not serve.
  Paged by the `indexer-block-unavailable` Grafana alert, not by the webhook
  dispatch table above (no transaction row changes status).
- [`indexer_parse_failed.md`](indexer_parse_failed.md) - the indexer refusing to
  checkpoint past a slot holding an instruction it supports but cannot decode.
  Paged by the `indexer-parse-failed` Grafana alert. Retrying the same endpoint
  re-parses the same bytes, so only a fuller data source or a code fix clears it.
  Also covers `malformed_tx`, `empty_block_unconfirmed`, `malformed_tx_stream` and
  `chain_break_stream`: provider data a real validator cannot produce.
- [`mint_memo_cutover.md`](mint_memo_cutover.md) - a resync aborting because a
  channel mint carries a legacy-scheme idempotency memo. Log-discovered, not
  paged; the resync fails closed before deleting anything, so the database is
  intact.
- [`resync_consumed_mint_mismatch.md`](resync_consumed_mint_mismatch.md) - a
  resync aborting because a channel mint names a source event
  but does not pay it, or one event was minted twice. Log-discovered, not paged;
  fails closed before deleting anything, but keep the operators stopped until
  the affected rows are quarantined.
- [`resync_bitmap_advanced.md`](resync_bitmap_advanced.md) - a withdraw resync
  refusing because the escrow's withdrawal bitmap has already issued nonces, or the
  database records a completed or failed withdrawal or an observed release.
  Log-discovered, not paged; fails closed before deleting anything, so the
  database is intact. The supported path is a fresh instance, not a resync.
- [`confidential_transfers.md`](confidential_transfers.md) - not for production right now; the escrow instance's
  confidential keys and setup ceremony, one entry per confidential park label
  (re-arm, release publicly, or remint) and per confidential alert: poisoned mint,
  custody mismatch and lagging, hold age, AES repair deferred, pending credit counter,
  park age, bitmap generation near full and long waits.
- [`t22_channel_reset.md`](t22_channel_reset.md) - the one-time cutover to the
  Token-2022 channel: drain, sign off that every channel mint's supply is 0 and
  nothing is pending, wipe the channel account state, and start the new release.
  Planned work, not paged.
- [`secret_rotation.md`](secret_rotation.md) - rotating every deploy secret
  (Postgres passwords including superuser and replicator, JWT with its previous-key
  window, Grafana admin, GHCR PAT, webhooks, provider URLs, signer secrets) with
  `scripts/rotate-secret.sh` and a redeploy. Planned work, not paged.
- [`key_rotation.md`](key_rotation.md) - rotating the withdraw operator key, the
  channel admin key (fee sweep, mint authority move with `rotate_channel_admin`) and
  `Instance.admin`, plus the Vault signer caveats. Planned work, not paged.

## Drills

[`indexer/tests/runbook_drills.rs`](../../indexer/tests/runbook_drills.rs)
contains twenty-three `#[ignore]`-flagged drills that verify these runbooks'
commands actually do what the prose claims. Drills are **manually
triggered, not in CI** - they exist so a human about to use a runbook
(or about to publish an edit) can confirm the diagnostic and recovery
flows still work. Each drill prints the runbook section it verifies and
pins the relevant contract.

| Drill | Side | Verifies |
|---|---|---|
| `drill_1_error_message_contracts_present_in_source` | both | Production source (test modules excluded) contains every `error_message` substring the dispatch tables match on. |
| `drill_2_path_a_data_error_recovery` | withdrawal | Triage SQL orders the trigger row first; recovery SQL reaches the documented end-state, and `id <> ALL(:excluded_ids)` leaves held rows quarantined. |
| `drill_3_path_b_landed_marks_completed_with_signature` | withdrawal | On `LANDED`, mark `completed` with the observed signature (prevents double-credit). |
| `drill_4_path_c_not_landed_recovery_flows` | withdrawal | `withdrawal_manual_review.md` § Path C Step 3: burned branch re-arms preserving `withdrawal_nonce` (nonce-uniqueness index still enforces); not-burned branch terminalizes the row and never returns it to the fetcher's pending queue. |
| `drill_5_halt_sweep_excludes_poison_only` | withdrawal | Bulk-quarantine flips every active withdrawal at or above the nonce floor except the excluded poison id. |
| `drill_6_recovery_query_skips_terminal_statuses` | withdrawal | Recovery query skips rows already resolved to a terminal status. |
| `drill_7_halt_sweep_does_not_touch_terminals` | withdrawal | Bulk-quarantine leaves terminal-status rows alone. |
| `drill_8_alertable_set_matches_runbook_dispatch` | both | Webhook fires on exactly `Failed`, `FailedReminted`, `ManualReview`. |
| `drill_9_path_b_signature_uniqueness_fence` | withdrawal | Mark-completed-with-sig is idempotent; unique index rejects cross-row collision. |
| `drill_10_deposit_failed_recovery_flows` | deposit | `LANDED` → completed-with-sig; `NOT_LANDED` → re-arm; bad data → failed. |
| `drill_11_program_type_labels_match_runbooks` | both | Pins `ProgramType::as_label` to `withdraw` / `escrow`. |
| `drill_12_withdrawal_failed_recovery_flows` | withdrawal | `withdrawal_failed.md` LANDED → completed-with-sig; cross-row signature fence still applies on `failed`; NOT_LANDED is terminal (markdown + operator code grep); AMBIGUOUS escalates without SQL. |
| `drill_13_withdrawal_failed_reminted_reconcile` | withdrawal | `failed_reminted` transition writes `remint_signatures`; runbook contains zero mutating SQL; LANDED verdict cannot be silently absorbed via `SET status='completed'`; webhook `remint_signature` (singular) ↔ DB `remint_signatures` (plural) asymmetry pinned. |
| `drill_14_deposit_manual_review_post_jit_recovery_flows` | deposit | `deposit_manual_review.md` § Path D: post-JIT trigger strings present in `mint.rs`; re-arm SQL flips `manual_review` → `pending` and is targeted by id (not error_message); idempotency memo prefix anchored. |
| `drill_15_deposit_manual_review_recovery_idempotency_failure_flow` | deposit | `deposit_manual_review.md` § Path E: recovery-worker `could not verify mint landed` triage substring present in `recovery.rs`; re-arm SQL flips `manual_review` → `pending` and is row-scoped by id. |
| `drill_16_withdrawal_manual_review_recovery_missing_nonce_flow` | withdrawal | `withdrawal_manual_review.md` § Path F: recovery-worker `withdrawal row missing nonce` triage substring present in `recovery.rs`; recovery branch SQL is row-scoped; no re-arm SQL exists for this path. |
| `drill_17_deposit_manual_review_allowlist_gate_recovery_flows` | deposit | Allowlist-gate recovery flow in `deposit_manual_review.md` is in sync with source: triage strings still exist and recovery SQL is row-scoped. |
| `drill_18_halt_sweep_respects_nonce_floor` | withdrawal | Halt sweep is bounded below by the poison nonce: sub-poison `pending`/`processing`/`parked` rows survive; the poison and everything above it are quarantined. |
| `drill_19_freshness_cap_message_dispatches_to_path_j` | withdrawal | `withdrawal_manual_review.md` triage: the freshness row outranks Path I, since the processor's requeue-cap message also matches the Path I row. |
| `drill_20_confidential_custody_diagnostics` | both | `reconciliation_halt_runbook.md` § Confidential custody: the `poisoned_rows` SQL runs as written, and every hold label has a state row and an end. |
| `drill_21_withdrawal_manual_review_missing_nonce_burn_landed_resolution` | withdrawal | `withdrawal_manual_review.md` § Path F Step 3 burn landed: the manual-remint SQL ends the row `failed_reminted` with its `landed_remint_signature`; the manual-release SQL assigns a nonce via `nextval` then marks `completed` with the release signature; sibling rows untouched. |
| `drill_22_overdrawn_ledger_repair` | both | `reconciliation_halt_runbook.md` § Repair: the halt SQL works with no halt row and leaves an insolvency halt alone; the "do not mint" SQL matches a NULL `inner_index` and changes only `pending` rows. The `UPGRADING.md` query finds the same mints as the startup check. |
| `drill_23_negative_slot_repair` | both | `reconciliation_halt_runbook.md` § Repair a negative checkpoint or fence slot: both statements fix a negative value and leave a valid one alone. |

Trigger (`make` shorthand, runs from repo root):

```bash
make drills                  # all drills
make drill NAME=drill_2      # single drill (substring match)
```

Or directly via cargo:

```bash
cargo test -p private-channel-indexer --test runbook_drills -- --ignored --nocapture

# Single drill, with trace logs for debugging:
RUST_LOG=trace cargo test -p private-channel-indexer --test runbook_drills -- \
    --ignored --nocapture drill_2
```

### When to run drills

- Before merging a runbook edit.
- After changes to: `processor.rs`, `sender/transaction.rs` (and in
  particular `send_fatal_error` — drill_12; or the
  `JitOutcome::ManualReview` caller arm, which parks the row through
  `send_fenced_outcome` — drill_14), `sender/mint.rs`
  (the `JitOutcome::ManualReview` reason strings live here — drill_14
  specifically), `sender/remint.rs`, `db_transaction_writer.rs`
  (including its webhook-payload serializer — drill_13 anchors on the
  `"remint_signature"` JSON key string literal), or the indexer
  schema.
