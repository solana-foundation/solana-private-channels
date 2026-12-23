# Runbook - Withdrawal `ManualReview`

Triggered by webhook payload `status=manual_review` for a withdrawal row.

## Symptom

- Webhook with `status=manual_review` for one or more transaction IDs.
- ERROR-level log line: `Transaction <id> ManualReview`.
- May or may not be paired with a pipeline halt: if the trigger error
  was a build-side deterministic failure (Path A.halting below), the
  operator's `halt_withdrawal_pipeline` ran and bulk-flipped every
  active withdrawal at or above the poison row's nonce to
  `manual_review`. Several `withdrawal pipeline halted after poison-pill`
  webhooks in one burst confirm a halt; rows flipped by the DB sweep send
  no webhook, so a single alert does not rule one out.

## Triage - dispatch by `error_message`

`error_message` is on the **alert webhook payload**, not in the
`transactions` table. Read it from the alert that paged you, the operator
ERROR log line `Transaction <id> error: <message>`, or the upstream alert
store.

Pull the row's DB-side state:

```sql
SELECT id, signature, slot, withdrawal_nonce, status, counterpart_signature,
       remint_signatures, landed_remint_signature, updated_at
  FROM transactions
 WHERE id = :transaction_id;
```

If `landed_remint_signature` is set, the row was already refunded: handle it as
the **Landed** case of the remint check below, and never re-arm or refund it.

**Check the remint journal before any path.** A row keeps every remint it
broadcast until it goes terminal:

```sql
SELECT signature, last_valid_block_height, blockhash_slot
  FROM pending_remint_signatures
 WHERE transaction_id = :transaction_id
 ORDER BY id;
```

Classify them with one snapshot from the private channel, at the withdraw
operator's `COMMON_SOURCE_RPC_URL` (the gateway's internal listener, which serves
it from the read node). The public gateway refuses this method without an
operator JWT, and the internal listener is not published to the host, so run it
from inside the withdraw operator's container. It returns the statuses, block
height and ledger floor from a single read, so a `null` is never older than the
height it is judged against. Separate `solana` calls can mix states; do not use
them here.

```bash
docker exec private-channel-operator-private-channel sh -c 'curl -s "$COMMON_SOURCE_RPC_URL" -H "content-type: application/json" -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getSignatureStatusSnapshot\",\"params\":[[\"<sig1>\",\"<sig2>\"]]}"'
```

`value` is in signature order. Judge each entry against the `blockHeight`
and `firstAvailableBlock` of that same response:

- **Landed:** an entry with `err: null`. The user was refunded. If the
  release also landed (Path B Step 1, or the nonce's bitmap bit is set), the
  user was credited twice: [escalate](_escalation.md) (Tier 1) and leave the
  row as is. Otherwise mark it reminted, and never re-arm or restore it:
  ```sql
  UPDATE transactions
     SET status = 'failed_reminted',
         landed_remint_signature = :signature,
         processed_at = NOW(),
         updated_at = NOW()
   WHERE id = :transaction_id
     AND status = 'manual_review';
  ```
- **Dead:** an entry with a non-null `err`, or `null` with `blockHeight`
  above its `last_valid_block_height` and `firstAvailableBlock` at or below
  its `blockhash_slot`. A NULL `blockhash_slot` cannot meet the last bound.
- **Anything else:** the remint may still land. Do not re-arm, restore or
  mark the row terminal. Re-run the snapshot once `blockHeight` passes
  `last_valid_block_height`, and [escalate](_escalation.md) (Tier 2) if it is
  still unproven.

Continue only if the journal is empty or every signature is dead. If they
are all dead, record them in the incident record, then clear the journal so
a re-arm starts clean:

```sql
DELETE FROM pending_remint_signatures
 WHERE transaction_id IN (SELECT id FROM transactions
                           WHERE id = :transaction_id
                             AND status = 'manual_review');
```

Match the webhook's `error_message` against the table below to pick the
recovery path. Substring match - the messages are concatenations and may
have prefixes.

| `error_message` contains | Path | Halts pipeline? | Source |
|---|---|---|---|
| `Invalid pubkey '`, `Invalid instruction builder:`, `Program error:` (labels `invalid_pubkey`, `invalid_builder`, `program_error` appear only in the WARN log and the quarantine metric) | A.halting | yes | `processor.rs` quarantine |
| `withdrawal pipeline halted after poison-pill` | A.halting (collateral row) | yes | halt sweep, channel drain |
| (no webhook: row found only by the Path A.halting Step 2 query) | A.halting (collateral row) | yes | `quarantine_active_withdrawals` |
| `mint paused:` | A.non-halting | no | pre-flight |
| `insufficient escrow balance:` | A.non-halting | no | pre-flight |
| `unsupported withdrawal mint:` | A.non-halting | no | allowlist gate |
| `withdrawal mint absent on target chain:` | A.non-halting | no | pre-flight |
| `no longer matches its reviewed profile:` | A.non-halting | no | pre-flight |
| `(freshness)` or `freshness unproven` | J - RPC behind the slot the gate proved (use this, not I) | no | processor requeue cap |
| `transfer-hook validation account invalid for mint` | A.non-halting | no | hook resolution |
| `transfer-hook accounts exceed the per-transfer cap` | A.non-halting | no | hook resolution |
| `does not compile with its transfer-hook accounts` | A.non-halting | no | hook resolution |
| `escrow ATA frozen for mint:` | A.non-halting | no | pre-flight |
| `refuses non-confidential credits` | A.non-halting | no | pre-flight |
| `withdrawals blocked for mint:` | A.non-halting | no | allowlist gate |
| `burn_not_on_channel:` | L - burn not on the channel | no | burn check before the send |
| `remint failed:` | B - stranded after remint failure | no | `sender/remint.rs` |
| `remint idempotency classification unavailable` | C - ambiguous (RPC unreachable) | no | `sender/remint.rs` |
| `but the bitmap is on generation` together with `no signatures to verify` | H - rotated past generation (use this, not C) | no | `sender/transaction.rs` |
| `Max retries exceeded` together with `no signatures to verify` | I - retry budget spent with nothing broadcast (use this, not C) | no | `sender/transaction.rs` |
| `requeue cap reached before this attempt broadcast` together with `no signatures to verify` or `never handed to the sender` | I - retry budget spent with nothing broadcast (use this, not C) | no | `sender/transaction.rs`, `processor.rs` |
| `was recorded before the refund could be claimed` | K - release observed at the refund claim | no | `sender/remint.rs` |
| `no release is on record for nonce` | C - ambiguous (escrow checkpoint unreadable, missing or behind). If the message starts with a confidential park label, follow that label instead | no | `sender/remint.rs` |
| `no signatures to verify` | C - ambiguous (RPC may have broadcast) | no | `sender/transaction.rs` |
| `withdrawal row missing nonce` | F - corrupt withdrawal row | no | recovery worker quarantine |
| `with no recorded broadcast signature` | C - proven landed, journal empty (Step 2 resolves it) | no | recovery worker quarantine |
| `the release landed under an unrecorded one` | C - proven landed, every recorded signature dead (Step 2 resolves it; never re-arm) | no | recovery worker quarantine |
| `release still unproven after` | C - ambiguous (proof unavailable past the escalation window) | no | recovery worker quarantine |
| `release still unproven after` together with `release signature lookup failed:` | C - ambiguous (database unreadable past the escalation window; check Postgres first) | no | recovery worker quarantine |
| `malformed stored release signature` | C - ambiguous (journal corrupt, so a signature was recorded) | no | recovery worker quarantine, sender boot |
| `no withdrawal signatures stored` | C - ambiguous (empty journal on a PendingRemint row) | no | sender boot |
| `no escrow instance configured to verify the release against` | C - ambiguous (operator has no escrow instance configured) | no | recovery worker quarantine |
| `could not verify release landed (` | C - ambiguous (RPC unreachable during recovery) | no | recovery worker quarantine |
| `recovery requeues without progress` | G - requeue cap exhausted (release never landed) | no | recovery worker quarantine |
| `confidential_mint_not_configured`, `confidential_mint_poisoned`, `destination_not_ready`, `confidential_balance_low`, `public_balance_low`, `confidential_stale_proof`, `confidential_transient_failure`, `confidential_tx_too_large`, `confidential_escrow_account_not_ready`, `confidential_compute_exceeded`, or `hook_unresolvable` on a row with `confidential = true`, or `public_balance_low` (`escrow public balance ... below release`) on a public row of a confidential-configured mint (also in the row's `confidential_park_label`) | [Confidential park labels](confidential_transfers.md#park-labels) | no | confidential pre-flights, sender (journal-gated) |

## An unresolved row holds the bitmap rotation

Before triaging, understand the clock you are on. The withdrawal bitmap covers
one generation of nonces at a time, and the operator will not rotate it past a
withdrawal that is not yet terminal. `manual_review` counts as not terminal,
because a human can still resolve one of these rows into a release.

So a row left in `manual_review` inside the generation the chain is currently on
blocks the rotation into the next one, and every withdrawal with a higher nonce
parks and waits. Those withdrawals are not lost and nothing is at risk, but they
do not settle until this row reaches `completed`, `failed`, or `failed_reminted`.

Confirm that is what is happening:

```
private_channel_operator_transaction_errors_total{error_reason="rotation_blocked_by_lower_nonce"}
```

A rising count means the operator wants to rotate and has been held back for
more than five minutes. It stays flat while a boundary is merely being crossed,
so a count that moves is a row someone has to resolve, not ordinary traffic. The
accompanying WARN log names the blocking nonce, which is the row to resolve
first. Resolving it is what releases the block. The operator does not expose a
manual rotation, and hand-sending `RotateBitmap` is unsafe: it makes every
unreleased withdrawal in the current generation unreleasable, see the
[trust model](../ESCROW_PROGRAM.md#trust-model).

## Path A.halting - build error that halted the pipeline

The trigger row's data is bad in a way that makes it unreleasable (NULL
nonce, malformed pubkey, builder rejection). The processor quarantined the
trigger and ran `halt_withdrawal_pipeline`, which drained the fetcher
channel and bulk-flipped every active withdrawal **at or above the trigger
row's `withdrawal_nonce`** to `manual_review`. Recovery has to handle both
the trigger and the collateral.

Withdrawals *below* the trigger's nonce are deliberately left in
`processing` or `parked`. Those rows were already signed or handed to the
sender, and terminalizing one discards the `completed` write that lands
when its release confirms, which leaves the next boot's bitmap diff seeing
a set bit with no `completed` row. The stuck-row recovery worker and
the stale-parked sweep own those rows; do not bulk-flip them by hand. If
the trigger row has no `withdrawal_nonce` at all the sweep is unbounded and
every active withdrawal is collateral.

Before re-arming or refunding out of band, check the burn as in [Path L](#path-l---burn-not-on-the-channel).

1. **Verify on-chain.** Run [`_verify_onchain_release.md`](_verify_onchain_release.md)
   for the trigger row. Expected verdict: `NOT_LANDED` (build failed before
   any RPC call). If `LANDED` → switch to Path C reconciliation. If
   `AMBIGUOUS` → [escalate](_escalation.md) (Tier 2).
2. **Identify the trigger row** (oldest `manual_review` by `updated_at`):
   ```sql
   SELECT id, withdrawal_nonce, updated_at
     FROM transactions
    WHERE transaction_type = 'withdrawal'
      AND status = 'manual_review'
    ORDER BY updated_at ASC
    LIMIT 20;
   ```
   The first row is the poison-pill (paired with the original webhook).
   Subsequent rows are collateral. Rows drained from the fetcher channel
   arrive as webhooks with `withdrawal pipeline halted after poison-pill`.
   Rows flipped by the DB sweep (`quarantine_active_withdrawals`) send no
   webhook and appear only in this query.
3. **Decide the trigger row's fate.**
   - Bad data, unrecoverable (e.g. malformed mint pubkey, NULL nonce):
     ```sql
     UPDATE transactions SET status = 'failed', updated_at = NOW()
      WHERE id = :poison_id;
     ```
     `failed` is terminal; webhook already fired. The user must be refunded
     out-of-band - capture in the incident record.
   - Transient error conservatively quarantined as deterministic
     (rare; see "Conservative classification" below): fix the row data
     and re-arm to `pending`.
4. **Re-arm sweep rows:**
   ```sql
   UPDATE transactions
      SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
    WHERE transaction_type = 'withdrawal'
      AND status = 'manual_review'
      AND id <> ALL(:excluded_ids)
      AND landed_remint_signature IS NULL
      AND NOT EXISTS (SELECT 1 FROM pending_remint_signatures r
                       WHERE r.transaction_id = transactions.id);
   ```
   `:excluded_ids` is `:poison_id` plus every row a prior escalation left
   held in `manual_review` (each recorded in its own incident record).
   Re-arming a held row releases escrowed funds against a burn nobody
   proved happened. A row with a remint journal is skipped: its remint may
   still land, so take it through the Triage remint check on its own. A row
   with a landed remint was already refunded, so no re-arm in this runbook
   matches it.
   The `transactions` table does not store `error_message` - it lives in the
   alert payload only. Distinguishing trigger from collateral happens in
   triage (Step 2: oldest `updated_at` is the trigger), not in the re-arm
   query.
5. **Restart the withdraw operator** (Docker, from the repo root: `docker compose
   restart operator-private-channel`; or by container: `docker restart
   private-channel-operator-private-channel`). The fetcher picks up `pending` rows and
   processing resumes.
6. **Confirm recovery** by watching for new `Completed` webhooks for
   the re-armed rows.

## Path A.non-halting - row-specific bail (allowlist gate, paused mint, escrow drain)

One of two checks bailed on this row. `processor.rs::read_withdrawal_allowed_mint`
runs first and emits `unsupported withdrawal mint:` or `withdrawals blocked for mint:`;
`processor.rs::check_withdrawal_preflights` runs after it and emits
`mint paused:`, `insufficient escrow balance:`, and
`withdrawal mint absent on target chain:`. Either way the processor parked
**only this row** and **continued the loop** - there is no halt and no
collateral. Other withdrawals are unaffected.

Note that parking is not a refund. `WithdrawFunds` burns the user's channel
tokens before the row exists, and a row parked here never reaches the
sender, so the compensating remint that normally restores those tokens
after a permanent release failure never runs. Every disposition below has
to say explicitly what the user is owed. That is always the row's `amount`,
never the withdraw fee: the fee was paid to the treasury, and refunding it
would reopen the free retry loop it exists to close.

Before re-arming or refunding out of band, check the burn as in [Path L](#path-l---burn-not-on-the-channel).

1. **Verify on-chain.** Run [`_verify_onchain_release.md`](_verify_onchain_release.md)
   for this row. Expected: `NOT_LANDED` (pre-flight aborted before send).
   If `LANDED` → switch to Path C reconciliation. If `AMBIGUOUS` →
   [escalate](_escalation.md) (Tier 2).
2. **Confirm the pre-flight condition still holds.**
   - `mint paused:` - check the mint's PausableConfig extension on Solana
     (`solana account <mint>` and decode the Token-2022 extension). If
     still paused, the row cannot be retried until the mint is unpaused;
     hold or refund.
   - `insufficient escrow balance:` - check the escrow ATA balance vs.
     the row's amount. A permanent delegate may have drained the ATA. If
     the deficit is permanent, refund out-of-band; do not re-arm. On a
     confidential-configured mint the message also says the custody is below the
     liabilities; do not rebalance to public, since the delegate could drain that
     too. Held or unproven custody parks as `public_balance_low` instead (see
     [public_balance_low](confidential_transfers.md#public_balance_low)).
   - `unsupported withdrawal mint:` - the escrow has no `AllowedMint` account for
     this mint, which is the same account `release_funds` requires, so the release
     could not have landed. Two causes, and they need opposite responses. Confirm
     which with `solana account <allowed-mint-pda> --url <target-rpc>`, where
     `<allowed-mint-pda>` is the escrow program PDA of seeds `allowed_mint`,
     `<instance>`, `<mint>`, then:
     - **Never allowlisted.** No escrowed funds back the row. Do not re-arm; mark
       `failed`. The user's channel tokens were burned to create the row, so decide
       and record whether to restore them by an admin mint on the channel.
       [Escalate](_escalation.md) (Tier 3): a burn of an unsupported mint means one
       was created or distributed on the channel without a matching `AllowMint`.
     - **Present but undecodable** (message says `allowlist account failed to decode`).
       The account exists and is escrow-owned but its layout is not one this operator
       build knows, so the deployed program and the operator are out of step. Do not
       re-arm until they match. [Escalate](_escalation.md) (Tier 2).

     Either way, marking the row `failed` needs no manual rotation, even on a
     generation boundary. A terminal row no longer holds the rotation, and the
     operator arms it on its own.
   - `escrow ATA frozen for mint:` - the mint's `freeze_authority` holder froze the
     pooled escrow ATA, so no release for that mint can settle. The escrow still
     holds the funds and the row is intact. Nothing on our side can thaw it: contact
     the authority holder, and re-arm the row once
     `solana account <escrow-ata> --url <target-rpc>` shows the account no longer
     frozen. Get `<escrow-ata>` from `spl-token address --owner <instance> --token
     <mint> --verbose` (add `--program-2022` for a Token-2022 mint). Because the ATA is pooled per mint, expect every
     withdrawal for that mint to park here, not just this one. Only the pooled
     ATA is checked: a freeze on one user's own ATA fails on-chain instead and
     reminds their channel balance, so it lands in
     [withdrawal_failed_reminted.md](withdrawal_failed_reminted.md), not here.
     [Escalate](_escalation.md) (Tier 2).
   - `refuses non-confidential credits` - the withdrawal's Solana destination is a
     confidential-transfer account whose owner ran `DisableNonConfidentialCredits`, so
     the release's transfer would fail on-chain after the operator paid for it. The
     escrow still holds the funds. If the owner re-enables credits
     (`EnableNonConfidentialCredits`), re-arm the row; the pre-flight reads the account
     again. Otherwise refund the row's `amount` out-of-band. Several of these from the
     same initiator is the retry loop the withdraw fee exists to price, so
     [escalate](_escalation.md) (Tier 2) rather than refunding each one.
   - `withdrawals blocked for mint:` - an admin set the mint's withdrawal gate, which
     `release_funds` rejects on-chain. The escrow still holds the funds and the row is
     intact, so nothing is lost. Re-open the gate (`BlockMint` with
     `block_withdrawals: false`, or `AllowMint`, which re-opens both), then re-arm the
     row. Blocking withdrawals is deliberate, so confirm with whoever set it before
     re-opening. No operator restart is needed either way: the gate is read from the
     on-chain `AllowedMint` account on every withdrawal (at or past the escrow indexer's
     checkpoint), so a block and a re-open both take effect on the next attempt. [Escalate](_escalation.md) (Tier 2).
   - `transfer-hook validation account invalid for mint` - the mint's
     `ExtraAccountMetaList` does not parse or cannot resolve. The escrow still
     holds the funds and the row is intact. Two causes:
     - The list itself is broken (for example, a seed reading past the
       instruction data). Every withdrawal of that mint parks here, and only the
       hook program can rewrite it, so contact the mint issuer.
     - An account the hook seeds from is absent or too short right now (for
       example, the recipient's token account does not exist yet, or the node
       is behind). Only this row is affected.

     Re-arm the row once. If it parks here again, or other rows of the mint do
     too, treat it as the first case. [Escalate](_escalation.md) (Tier 2).
   - `transfer-hook accounts exceed the per-transfer cap` - the mint's
     `ExtraAccountMetaList` resolves to more accounts than a release can carry.
     The message gives the count and the program's cap of 32, or why the release
     does not fit one v1 transaction. The escrow still holds the funds and the row
     is intact, but the release cannot be sent until the hook authority shortens
     the list, so contact the mint issuer. Its deposits fail client-side too.
     [Escalate](_escalation.md) (Tier 2).
     Rows parked before releases moved to v1 say `the release is N bytes > 1232`.
     Those fit now (up to the 32 cap): re-arm them.
   - `does not compile with its transfer-hook accounts` - the release could not be
     built as a v1 transaction with the mint's hook accounts. No mint within the
     program's 32-account cap causes this, so it is an operator bug: leave the row
     parked and [escalate](_escalation.md) (Tier 2).
   - `no longer matches its reviewed profile:` - the mint is missing an extension
     the `AllowedMint` account pinned at allow time, which is what a close and
     recreate at the same address looks like. The escrow still holds the funds and
     the row is intact, but nothing on the operator side reconciles the two: only
     a fresh `AllowMint` re-pins the profile. Confirm the recreate against the
     mint on chain, review it as a new asset, then `AllowMint` and re-arm the row.
     Deposits of the mint are already failing on-chain with `MintProfileChanged`
     for the same reason. Expect every withdrawal of that mint to park here.
     [Escalate](_escalation.md) (Tier 3): a mint changing underneath a live
     allowlist entry means the original review no longer describes the asset.
   - `withdrawal mint absent on target chain:` - the mint was allowlisted, so its
     account existed then, and the node answered from a slot at or past that allow
     before reporting nothing. A lagging node cannot produce this message; it
     errors and the operator retries instead. So the account was closed, or
     `rpc_url` points at a different cluster from the one the escrow is deployed
     on. Check `solana account <mint> --url <target-rpc>` and confirm the cluster.
     If the cluster is wrong, correct `rpc_url`, restart the operator, and re-arm
     the parked rows. If it is right and the account is gone, do not re-arm;
     refund out-of-band, and note that the channel tokens were burned too.
     [Escalate](_escalation.md) (Tier 2).
3. **If the condition has cleared, re-arm just this row:**
   ```sql
   UPDATE transactions
      SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
    WHERE id = :transaction_id
      AND landed_remint_signature IS NULL;
   ```
   On `UPDATE 0`, check `landed_remint_signature`: if set, the row was already
   refunded. Do not re-arm it; handle it as the **Landed** case of the Triage
   remint check.
4. **No operator restart is needed.** The processor did not halt; the
   fetcher will pick up the re-armed row on its next tick.
5. **If the condition is permanent**, mark `failed` and capture the
   refund obligation in the incident record:
   ```sql
   UPDATE transactions SET status = 'failed', updated_at = NOW()
    WHERE id = :transaction_id;
   ```

### Conservative classification - trigger is safe to re-arm

Cross-cuts both A.halting and A.non-halting.

If `error_message` describes a transient condition (RPC error, DB error
surfaced as an `OperatorError::Program`), the classifier in
`indexer/src/operator/processor.rs::classify_processor_error` quarantined
on the side of caution rather than retrying. This is the intended
behavior: misclassifying a deterministic error as transient could put
the operator into a tight retry loop that consumes nonces against a
broken row and burns its nonce. The asymmetric cost favors a noisy
quarantine over a silent retry.

What this means for recovery: the trigger row is safe to retry, not
just the collateral. Re-arm the affected row(s) including the trigger;
for the halting variant, re-arm via Step 4.
[Escalate](_escalation.md) (Tier 3) so the taxonomy can be extended to
classify this error variant explicitly. Do not patch in-place during
incident response.

## Path B - stranded after remint failure

The original withdrawal failed AND the remint also failed. Both the on-chain
release and the channel-side remint may have left partial state.
`error_message` looks like: `<original_error> | remint failed: <remint_error>`.

Before re-arming or refunding out of band, check the burn as in [Path L](#path-l---burn-not-on-the-channel).

1. **Verify on-chain release.** Run
   [`_verify_onchain_release.md`](_verify_onchain_release.md).
   - If `LANDED <sig>` → user already received funds on Solana. The remint
     would have been a duplicate; its failure was the right outcome. Mark
     completed:
     ```sql
     UPDATE transactions
        SET status = 'completed',
            counterpart_signature = :sig,
            updated_at = NOW()
      WHERE id = :transaction_id;
     ```
     Done. No further action.
   - If `NOT_LANDED` → continue.
   - If `AMBIGUOUS` → [escalate](_escalation.md) (Tier 2).
2. **Verify the remint on the channel side.** The remint journal check in
   Triage decides this. Do not infer it from the user's balance: a remint
   still in flight has not moved it yet and can land later.
3. **If both confirmed not-landed,** the user's funds are stuck:
   - Their private channel side tokens were burned for the withdrawal.
   - Solana-side release did not happen.
   - Remint to restore burned tokens did not happen.
   - **[Escalate](_escalation.md) (Tier 1).** Out-of-band restoration
     (manual mint or manual release) is the only path. Do not flip the
     row's status until restoration is reconciled - the alert state
     preserves the trail.

**`remint failed: remint attempt cap reached`.** The channel rejected at
least 3 remint attempts on chain (each finalized with an error), and every
listed `MintTo` is proven dead. A send the RPC refused only expires and does
not count, so an RPC outage keeps retrying instead of reaching this. For this
message, replace the balance check in step 2 with:

- Use the remint journal check at the top of this page, which classifies
  every listed signature from one snapshot. Do not rely on the ATA balance
  here, because an unrelated transfer to the user would mislead it.
- Before restoring, also scan the user ATA's history from the row's `slot`
  (the burn) for a `MintTo` carrying this withdrawal's `private_channel:remint:`
  memo. A second sender could have sent one that is not in the list. Do not
  start at `processed_at`: it is the escalation time, after every attempt. If
  the read node's history does not reach back to that slot, or a matching
  `MintTo` succeeded, do not restore; [escalate](_escalation.md) (Tier 2).
- Find why the channel rejected the mint (operator logs for the transaction,
  or the `err` of each signature in that snapshot) and fix it before any
  restoration. A frozen ATA, a rotated mint authority or a supply limit
  rejects every retry the same way.
- If the rejection is `InvalidOwner` on the idempotent ATA create, the user
  moved their token account to another owner, so minting there would credit
  that owner. As part of the step 3 escalation, restore only to a token account
  whose current owner is the row's `initiator`, or reconcile an agreed manual
  release instead.

## Path C - ambiguous on-chain state

The withdrawal *may* have landed; the operator could not verify before
committing the row to manual review. Sub-triggers below; same recovery.

> **Recovery now verifies on-chain before demoting.** The crash-recovery
> worker persists every broadcast release signature to
> `pending_release_signatures` at send time and, for a stale `Processing`
> withdrawal, classifies those signatures on-chain (the same finality check
> the remint flow uses) *before* deciding. A finalized-success signature is
> promoted to `Completed` (never re-sent); a dead/expired signature is
> demoted to `Pending`; a still-live signature is left in `Processing` for
> the next sweep.
>
> **A released withdrawal becomes `Completed` only on finalized proof.** The
> sender no longer marks it `Completed` at `confirmed`, since a fork can still
> drop a confirmed release. The row stays `Processing` with its journal, and a
> promotion pass that runs every second completes it once one of its journaled
> signatures is finalized. That is usually seconds after the release; if the
> pass cannot reach the RPC, the recovery sweep above does it within about 6
> minutes. A recently released row sitting in `Processing` is expected.
>
> **A row with no recorded signature is no longer quarantined on sight.**
> The signature is written in the same transaction that claims the row, so
> an empty journal means the release never broadcast. Recovery corroborates
> that against the on-chain withdrawal bitmap - a fresh read of the
> generation and the consumed-nonce bits - and re-arms the row to `pending`
> automatically when the nonce's bit is provably unset; this is the manual
> `NOT_LANDED` decision in Step 3 below, now automated with the same proof.
> Such rows never reach manual review, so a signatureless row that does
> arrive here means a read it depends on stayed broken for 10 minutes of
> sweeps: either the on-chain proof (`release still unproven after ...`) or
> the signature journal itself (`release still unproven after ... (release
> signature lookup failed: ...)`). The second points at the database
> rather than the chain, so check Postgres health before triaging the row.
> Verify on-chain and act on the verdict; never blindly re-arm a row whose
> release may already be on-chain.
>
> A journal that reads back *corrupt* is different and arrives immediately
> (`malformed stored release signature ...`): a signature was recorded, so
> the release may have broadcast, and re-reading only returns the same bytes.
>
> The RPC-could-not-classify case for a row that *does* have recorded
> signatures (`could not verify release landed (...)`, with the signature
> list appended) still lands here unchanged.
>
> A sender that could not establish the `PendingRemint` handoff leaves the row
> `Processing` (metric `pending_remint_state_unknown`) rather than quarantining
> it, so it reaches this path through the recovery sweep above.

> **Some Path C rows resolve themselves; check before you act.** The
> quarantine now copies the broadcast signatures onto the row
> (`remint_signatures`), and every recovery tick plus each operator boot
> re-classifies them. A row quarantined with `could not verify release
> landed (...)` was quarantined because the RPC was unreachable, not because
> the release failed, so once the RPC catches up that row promotes itself to
> `completed` with the landed signature. A row quarantined with `no broadcast
> signatures recorded ...` has nothing to re-check and will never self-clear.
> Neither will a row with a remint journal: the sweep skips it until Triage
> clears the journal.
> Re-read the row's status before starting the steps below: if it is already
> `completed`, the sweep resolved the bookkeeping and the alert can be closed
> against that signature. The promotion is bookkeeping only and needs no
> operator restart to take effect: the sender holds no local copy of the
> released-nonce set, and every release is authorized against the on-chain
> bitmap itself.

1. **Verify on-chain.** Run
   [`_verify_onchain_release.md`](_verify_onchain_release.md). This is
   the entire decision.
2. **If `LANDED <sig>`:** withdrawal succeeded; do NOT remint. Mark completed
   with the observed signature:
   ```sql
   UPDATE transactions
      SET status = 'completed',
          counterpart_signature = :sig,
          updated_at = NOW()
    WHERE id = :transaction_id;
   ```
3. **If `NOT_LANDED`:** withdrawal did not happen. The user's private channel tokens
   may or may not be burned (depends on the trigger sub-site). Confirm burn
   state before deciding - `signature` is the originating PrivateChannel
   burn:
   ```bash
   solana confirm -v <signature> --url <private-channel-rpc>
   ```
   `Finalized` with no error means burned. A `not found` is **not** proof of
   non-inclusion. It counts only if the endpoint observed the row's `slot`,
   which takes both bounds against `<private-channel-rpc>`:
   `solana first-available-block` at or below the row's `slot`, else the slot
   was pruned away, **and** `solana slot --commitment finalized` at or above
   it, else the node never reached it. Either bound alone is worthless: a
   pruned node and a lagging node return the same `not found` for a burn that
   did land. The operator enforces both before calling a signature dead by
   absence, the top via the blockhash-expiry check that produces
   `DeadByAbsence` and the bottom via the ledger floor in
   `sender/remint.rs::ledger_coverage_verdict`. Honor both here.
   - Burned, no release → re-arm to `pending` and restart operator. The
     withdrawal will be re-attempted; the channel-side burn is idempotent.
   - Not burned, proven absent → **do not re-arm.** Nothing backs the
     row: a re-arm releases escrowed target-chain funds against a burn
     that never happened, and neither the builder nor the escrow program
     can detect it. Capture the row, its `signature` and the
     `solana confirm` output in the incident record, then mark the row
     terminal:
     ```sql
     UPDATE transactions SET status = 'failed', updated_at = NOW()
      WHERE id = :transaction_id;
     ```
     No refund is owed - the user still holds their channel tokens.
     [Escalate](_escalation.md) (Tier 3): a row with no finalized burn
     means the ingestion or write path has a defect.
   - Burn state unproven (RPC error, or `not found` with either bound
     unmet: floor above the row's `slot`, or finalized tip below it) →
     stop. [Escalate](_escalation.md) (Tier 2).
     Do not terminalize: marking a genuinely burned row `failed` strands
     the user's tokens with no restoration path. Re-run once the endpoint
     covers the slot, or from an archival node. Record the id as held in
     the incident record - it stays in `manual_review`, so a later halt's
     Path A Step 4 must exclude it.
4. **If `AMBIGUOUS`:** stop. [Escalate](_escalation.md) (Tier 2). Wait
   for RPC visibility to recover. Do not act.

> **If the quarantined release actually landed** (verdict `LANDED`, but
> the row was quarantined with `with no recorded broadcast signature`
> and never written `Completed`), the consumed
> nonce is missing from the DB. The boot pre-flight normally reconciles
> this from the durable release signature; only if it cannot will the
> operator refuse to start. See
> [`withdrawal_pipeline_halt_runbook.md`](withdrawal_pipeline_halt_runbook.md).
> Marking the row `Completed` per Step 2 above re-records the nonce and
> resolves any such refuse-to-start.

## Path F - corrupt withdrawal row (missing nonce)

`error_message`: `withdrawal row missing nonce`. The recovery worker
found a stale `Processing` withdrawal whose `withdrawal_nonce` is
`NULL`. The indexer always populates this column for withdrawal rows,
so a NULL on this row indicates either a manual DB edit, a partial
schema migration, or a defect in the indexer write path. **Do not
re-arm.** The processor would reject the row identically on every tick.

### Step 1 - confirm the corruption

```sql
SELECT id, signature, slot, withdrawal_nonce, mint, amount, recipient,
       created_at, updated_at
  FROM transactions
 WHERE id = :transaction_id;
```

If `withdrawal_nonce IS NOT NULL`, the row was repaired between
quarantine and triage. Check first that the bitmap still covers it. A row with a
NULL nonce contributes no bound to the rotation gate, so the window can close
while the row is corrupt, and a re-arm would then send the release into a
generation the program refuses.

```bash
solana account <BITMAP_PDA> --output json --url <rpc-url>
```

The generation is the u64 at offset 2. If it is above
`withdrawal_nonce / 65536`, do not re-arm: the row belongs to
[Path H](#path-h---rotated-past-generation). If it matches, re-arm to `pending`:

```sql
UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id
   AND landed_remint_signature IS NULL;
```

On `UPDATE 0`, check `landed_remint_signature`: if set, the row was already
refunded. Do not re-arm it; handle it as the **Landed** case of the Triage
remint check.

Otherwise proceed.

### Step 2 - check whether the burn landed on the PrivateChannel side

`signature` is the originating PrivateChannel burn signature.

```bash
solana confirm -v <signature> --url <private-channel-rpc>
```

`not found` proves non-inclusion only if the endpoint observed the row's
`slot`: first-available-block at or below it **and** finalized tip at or
above it. A pruned node and a lagging node both return the same `not found`
for a burn that did land. Same two bounds as Path C Step 3.

### Step 3 - branch on burn verdict

#### Burn landed

The user already burned. Escalate (Tier 1) for refund coordination, either a
manual `release_funds` or a manual remint of the burned tokens. Either one must
leave the row provable from the chain, because after any later indexer restore
the operators trust only what they can tie back to a row: a release recorded
under a different nonce, or a remint without its memo, would be paid again or
refuse boot.

- **Manual release.** A release needs a nonce and this row has none, so prefer
  the remint below. If a release is required, first give the row a nonce from
  the sequence (`UPDATE transactions SET withdrawal_nonce =
  nextval('withdrawal_nonce_seq') WHERE id = :transaction_id`), then release with
  that `withdrawal_nonce` and the row's `amount` and `recipient`. Once it is
  finalized, mark the row `completed` with it:

  ```sql
  UPDATE transactions
     SET status = 'completed', counterpart_signature = :release_signature,
         processed_at = NOW(), updated_at = NOW()
   WHERE id = :transaction_id;
  ```

- **Manual remint.** Send the `MintTo` to the burner's token account, signed by
  the mint authority, in one transaction with exactly one memo instruction
  carrying the standard remint memo `private_channel:remint:<source_event_id>`.
  `<source_event_id>` is base58 of SHA256 over the UTF-8 text of the row's `signature`
  column as stored (the base58 string, not its decoded 64 bytes), then `instruction_index`
  and `inner_index` (or -1 when null) as 4-byte little-endian signed integers. Have Tier 2
  check the memo against the operator's own encoding before sending: a memo built any other
  way still parses, but names a different event, and a later restore would remint the row.
  Once it lands, mark the row `failed_reminted` with it:

  ```sql
  UPDATE transactions
     SET status = 'failed_reminted', landed_remint_signature = :remint_signature,
         processed_at = NOW(), updated_at = NOW()
   WHERE id = :transaction_id;
  ```

Do not mark the row `failed` after either one: the withdraw operator refuses to
start on a released nonce that no completed row explains.

#### Burn did not land

The indexer wrote a withdrawal row for an instruction that did not
finalize. [Escalate](_escalation.md) (Tier 3) — the indexer
write-or-classify path has a defect. Capture the row, then delete:

```sql
DELETE FROM transactions WHERE id = :transaction_id;
```

#### Burn state unproven

The RPC failed, or `not found` came back without ledger coverage of the
row's `slot`. Stop. [Escalate](_escalation.md) (Tier 2). **Do not delete
the row** - the burn may have landed, and this row is the only record of
it. Re-run Step 2 once the endpoint covers the slot, or against an
archival node. Record the id as held in the incident record, as in Path C
Step 3: the row stays in `manual_review`, so a later halt's Path A Step 4
must exclude it.

## Path G - requeue cap exhausted (release never landed)

`error_message` contains `recovery requeues without progress`. Each
recovery pass that finds the row's release signatures all
finalized-failed or expired (`SigFinality::Dead`) demotes the stuck
`processing` row back to `pending` for a fresh send. After
`MAX_RECOVERY_REQUEUE_ATTEMPTS` (3) such requeues with no release ever
landing, recovery quarantines instead of looping forever. So the
release-funds transaction was retried 3 times and every attempt that was
broadcast died on-chain or expired - none finalized. The row data is valid (distinct
from Path A/F) and the signatures are conclusively Dead each cycle
(distinct from Path C's ambiguity).

If `pending_release_signatures` has no row for the transaction, step 2 has
nothing to read: either every attempt failed before sending, or the sender
deleted signatures the chain rejected. The operator logs hold the cause.

### Step 1 - verify on-chain

Run [`_verify_onchain_release.md`](_verify_onchain_release.md). Expected
verdict: `NOT_LANDED` (every attempt died). If `LANDED` -> a landed
signature was misclassified as Dead; switch to Path C reconciliation and
[escalate](_escalation.md) (Tier 2) - the classifier has a defect.

### Step 2 - find why every release died

Pull the recorded release signatures (keyed by `transaction_id`) and read
each on-chain failure:

```sql
SELECT signature, last_valid_block_height, created_at
  FROM pending_release_signatures
 WHERE transaction_id = :transaction_id
 ORDER BY created_at;
```

For each, `solana confirm -v <signature> --url <solana-rpc-url>` to read
the `InstructionError`. A repeating deterministic error (escrow
underfunded, nonce already consumed, account state) means re-sending will not
help - [escalate](_escalation.md) (Tier 2/3) to engineering. A transient
cause (blockhash expiry under load, RPC outage during the send window)
may already have cleared.

### Step 3 - resolve, then re-arm

Fix the root cause first. Then re-arm to `pending` **and reset the requeue
counter** - re-arming without the reset re-quarantines the row on its next
stall, since the counter is already at the cap:

```sql
UPDATE transactions
   SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id
   AND landed_remint_signature IS NULL;
```

On `UPDATE 0`, check `landed_remint_signature`: if set, the row was already
refunded. Do not re-arm it; handle it as the **Landed** case of the Triage
remint check.

If the release can never land (unrecoverable on-chain rejection), mark the
row terminal and [escalate](_escalation.md) (Tier 1) for refund
coordination:

```sql
UPDATE transactions SET status = 'failed', updated_at = NOW()
 WHERE id = :transaction_id;
```

## Path I - retry budget spent with nothing broadcast

`error_message` contains `Max retries exceeded` and `no signatures to verify`,
or `requeue cap reached before this attempt broadcast` together with
`no signatures to verify` or `never handed to the sender`. There are three
causes:

- A zero budget. The sender's per-nonce attempt counter reached
  `operator.retry_max_attempts` (`OPERATOR_RETRY_MAX_ATTEMPTS`) at once. The
  operator now refuses to start with `retry_max_attempts = 0`, but rows
  quarantined before that check existed are not repaired by a restart: with no
  recorded signature the stalled-release reconciliation never picks them up.
- Repeated build or sign failures, for example the blockhash RPC being down.
  The attempt counter survives a pre-broadcast requeue, so a small budget runs out.
- The pre-broadcast requeue cap. The row was requeued
  `MAX_RECOVERY_REQUEUE_ATTEMPTS` (3) times after failures before any send
  (build or sign failed, chain state or the database unreadable), and the next
  failure escalated it. `build/sign failed` and `chain state unreadable` come
  from the sender; `never handed to the sender` comes from the processor.

The failing attempt broadcast nothing. With `no signatures to verify`,
`pending_release_signatures` has no row for the transaction. With
`never handed to the sender`, it may still hold signatures from earlier
attempts that recovery proved dead; step 2 settles them either way.

1. Find out why the attempts failed. Read the operator logs for the nonce
   (`Transaction attempt n/m` and the build or sign error before each; for
   `never handed to the sender`, the processor error before
   `Withdrawal failed after max pre-broadcast requeues`) and fix that cause
   first. For a zero budget, confirm the running operator has
   `retry_max_attempts` of at least 1.
2. Run [`_verify_onchain_release.md`](_verify_onchain_release.md). Expected
   verdict: `NOT_LANDED`. If `LANDED`, switch to Path C. If `AMBIGUOUS`,
   [escalate](_escalation.md) (Tier 2).
3. Re-arm the row so the operator sends it again:

```sql
UPDATE transactions
   SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id
   AND status = 'manual_review'
   AND landed_remint_signature IS NULL;
```

On `UPDATE 0`, check `landed_remint_signature`: if set, the row was already
refunded. Do not re-arm it; handle it as the **Landed** case of the Triage
remint check.

## Path H - rotated past generation

`error_message` contains `but the bitmap is on generation` and `no signatures to
verify`. The row's nonce belongs to a generation the bitmap has already rotated
past, so the escrow program will never release it. The operator never sent a
release for it, or kept no signature from one, so it cannot prove nothing landed
and will not remint on its own. The row does not hold the rotation: its window
is already closed.

This means a rotation landed while the withdrawal still owed a release. The
sender withholds that rotation, so the cause is one of:

- the row owed a release with no nonce, so the sender could not count it before
  the bitmap moved, and Path F Step 1 re-armed it afterwards.
- a `RotateBitmap` sent outside the sender, by hand or from another operator key.

**Do not re-arm.** The operator will not release a nonce from a closed
generation, so a re-armed row comes straight back here.

Every step below must reach a clear answer before the next. Any query that
fails, or any evidence that does not fully cover the window it has to cover, is
`AMBIGUOUS`: stop and [escalate](_escalation.md) (Tier 2). Do not use the
operator-key scan in [`_verify_onchain_release.md`](_verify_onchain_release.md)
here. It stops at a fixed window and misses releases signed by other operator
keys.

1. **Find the rotation.** Page back through the bitmap PDA's history until you
   reach the `RotateBitmap` that moved the bitmap to generation
   `withdrawal_nonce / 65536 + 1`:
   ```bash
   solana transaction-history <BITMAP_PDA> --limit 1000 --url <rpc-url>
   solana transaction-history <BITMAP_PDA> --limit 1000 --before <oldest-sig-so-far> --url <rpc-url>
   ```
   Record its signature, slot and signing operator. If the RPC's history ends
   before you reach it, stop: `AMBIGUOUS`.
2. **Rule out a release.** A release for this nonce could only land before that
   rotation. The escrow indexer records every release of this instance, from
   any operator key, before its checkpoint moves past the release's slot. This
   is the same record the sender's own refund gate reads. Run the queries in
   this order. A release recorded between them would otherwise pair a stale
   empty lookup with a checkpoint that has already moved past it.
   ```sql
   SELECT last_committed_slot FROM indexer_state WHERE program_type = 'escrow';
   SELECT signature, slot FROM observed_releases WHERE withdrawal_nonce = :withdrawal_nonce;
   ```
   - A row is returned: confirm it with `solana confirm -v <signature>`, then
     mark the row completed as in Path C Step 2. Done.
   - No row, and the `last_committed_slot` read first is at or past the
     rotation's slot: no release landed. Continue.
   - No row, and the checkpoint is behind the rotation's slot: `AMBIGUOUS`.
3. **Rule out an earlier refund.** A row re-armed from `failed_reminted` was
   already compensated, and "burned, no release" is still true for it.
   ```sql
   SELECT landed_remint_signature FROM transactions WHERE id = :transaction_id;
   ```
   Triage has already cleared the remint journal, so also take the remint
   signatures it recorded in the incident record. Classify each signature with
   the snapshot from the Triage remint check, not `solana confirm`. Also search
   the alert history for an earlier `failed_reminted` webhook for this
   `transaction_id`, and the user's channel token account history for a remint
   after the burn.
   - Any remint landed: mark the row reminted with that signature using the
     Triage SQL, record it in the incident record, and skip to Step 6. Do not
     remint again.
   - None landed, and every signature is dead by the Triage rule: continue.
   - A signature cannot be confirmed either way: `AMBIGUOUS`.
4. **Confirm the burn** with both coverage bounds, as in Path C Step 3. If the
   burn is unproven, stop and [escalate](_escalation.md) (Tier 2). If it is
   proven absent, follow Path C Step 3's `Not burned` branch.
5. **Burned, no release, no earlier refund.** The release can never happen, so
   the user is owed their channel tokens. [Escalate](_escalation.md) (Tier 1)
   for an out-of-band remint of the burned tokens, as in Path B Step 3. Include
   the evidence from Steps 1 to 3 in the escalation. The remint must carry the
   standard remint memo, as in Path F Step 3 `Burn landed`. Once the remint is
   confirmed, mark the row reminted with its signature using the Triage SQL,
   and record it in the incident record.
6. **Attribute the rotation.** If the signer from Step 1 is this operator's key
   and the row was re-armed from a terminal status around then, it is the first
   cause above. Otherwise [escalate](_escalation.md) (Tier 2): the admin can
   revoke an unaccounted operator key with `RemoveOperator`.

## Path J - RPC behind the gate's slot (hook resolution)

`error_message` names `(freshness)` or `freshness unproven`. The hook validation
account, or an account its list resolves to, could not be read at or past the slot
the allowlist gate proved, or it read as absent from a node whose newest block is
older than 120 s. The row was requeued without a verdict up to the requeue cap
(each try restarts the processor task), then parked. Nothing was broadcast.

1. Check the operator's Solana RPC: its finalized slot against a reference node,
   and whether it is load balanced across lagging backends.
2. Once the RPC is current, re-arm the row to `pending` (Path A.non-halting re-arm).

## Path K - release observed at the refund claim

`error_message` contains `was recorded before the refund could be claimed`. Every
signature of ours looked dead and the refund was about to be claimed, but the indexer
had recorded a release for this nonce, so the claim refused. Nothing was reminted.

1. Look up the release: `SELECT * FROM observed_releases WHERE withdrawal_nonce = :nonce;`
   and verify it on-chain ([_verify_onchain_release.md](_verify_onchain_release.md)).
2. If it landed for this withdrawal, the user was paid: mark the row `completed` with that
   signature. Do not remint.
3. If the record does not match this withdrawal, [escalate](_escalation.md) (Tier 2).

## Path L - burn not on the channel

`error_message` starts with `burn_not_on_channel:`. Right before the release, the channel
already served blocks past the row's `slot` but had no successful transaction for its burn
`signature`. Nothing was broadcast. The usual cause is a channel restored without the
indexer DB, and the user's channel balance then still holds the amount. **Do not re-arm**
while the burn is missing: paying it would pay twice.
The burn check runs last, so a row parked by any earlier gate was never checked. Before
re-arming or refunding out of band any withdrawal row (Paths A, A.halting, B), run Step 1
below. If the burn is missing, handle the row here instead: a refund would pay twice too.

1. Check the burn as in [Path F Step 2](#step-2---check-whether-the-burn-landed-on-the-privatechannel-side).
2. If it landed after all, re-arm the row to `pending` (Path A.non-halting re-arm).
3. If it did not, find the restore and fix the skew as for a
   [channel fence refusal](../PITR.md#what-a-refusal-after-a-restore-means): restore the
   indexer DB to a target at least 60 seconds before the channel's, which drops this row.
   If no restore explains it, [escalate](_escalation.md) (Tier 2).

A burn the channel cannot answer for yet (its node is behind the burn's `slot`, or a read
fails) parks nothing: the row goes back to `pending` with the wait backoff, logs
`not checked on the channel yet`, and counts on
`private_channel_operator_burn_check_waits_total{mint}`. The `burn-check-waiting` alert
fires once a mint has kept waiting for 30 minutes; check the channel read node.

## Post-incident artifacts (required)

Capture in the incident record:
- Transaction id, withdrawal nonce, `processed_at`.
- Full `error_message` content.
- Trigger site (which row of the dispatch table).
- On-chain verdict (`LANDED <sig>` / `NOT_LANDED` / `AMBIGUOUS`).
- Burn verdict on the source side (`signature` + `solana confirm` output),
  when the path branched on it.
- Recovery action taken (SQL run, sig used, escalation path).
- RPC endpoint used for verification.

These feed the audit trail for any user-facing reconciliation.
