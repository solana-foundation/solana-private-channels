# Runbook - Deposit `ManualReview`

Triggered by webhook payload `status=manual_review` for a row with
`transaction_type='deposit'`.

## Scope and key differences vs. withdrawals

Deposits never halt the pipeline. The processor's classifier
(`processor.rs::classify_processor_error`) is shared with the withdrawal
side, but the deposit loop continues after each quarantine
(`process_deposit_funds` - note the absence of
`halt_withdrawal_pipeline` and the loop `continue` semantics). There is
no nonce, no remint.

Practically: a single deposit `manual_review` is a single row in trouble.
Other deposits keep flowing. There is no collateral, no sweep, no halt to
recover from.

There are **four trigger surfaces** that can land a deposit in
`manual_review`:

1. **Processor-side row-data validation** — deterministic per-row error
   raised before any RPC call (Paths A / B / C below).
2. **Sender-side post-JIT mint failure** — the operator's just-in-time
   mint-init helper found the on-chain mint in a state it cannot fix by
   re-issuing `mint_to` (wrong authority on the private channel mint, or
   corrupt mint data). See **Path D** for recovery.
3. **Recovery-worker could not classify the persisted signature** - the
   periodic stuck-row recovery worker found a stale `Processing` deposit
   but could not determine whether its mint landed: either the
   PrivateChannel RPC was unreachable, or a stored signature could not be
   read or parsed (so it never reached the RPC check). Recovery quarantines
   on uncertainty rather than risk a double-mint. The `transactions` row
   itself is fine. See **Path E**.
4. **Processor-side allowlist gate** — the deposit's `mint` was not
   `allowed` in `mint_status_history` at the deposit's slot
   (`MintCache::assert_mint_allowed_at_slot`). Row
   data is fine; no `MintTo` was attempted. See **Path F**.

## Symptom

- Webhook with `status=manual_review`. The payload has no `transaction_type`;
  confirm the row is a deposit with
  `SELECT transaction_type FROM transactions WHERE id = :transaction_id`.
- ERROR-level log line `Transaction <id> ManualReview`.

## Triage

`error_message` distinguishes the four trigger surfaces and dispatches
to the right Path below.

For the processor-side rows, the short labels `invalid_pubkey`,
`invalid_builder` and `program_error` appear only in the WARN log `reason`
field and in `private_channel_operator_transaction_quarantined_total`, not in
`error_message`.

### Processor-side surface (`processor.rs::process_deposit_funds`)

| `error_message` contains | Cause |
|---|---|
| `Invalid pubkey '` | `mint` or `recipient` field is not a valid base58 pubkey. |
| `Program error: Invalid instruction builder:` | Builder rejected the row's data (e.g. negative amount). |
| `Program error:` (any other) | Generic builder error not covered by the specific variants. |
| `could not verify mint landed` | The recovery worker could not determine whether the deposit's mint landed: the PrivateChannel RPC was uncertain, or a stored signature could not be read or parsed. Quarantined on uncertainty rather than risk a double-mint. See **Path E**. |
| (no webhook: an id returned by the one-time upgrade query) | A one-time upgrade quarantine: this deposit was already `processing` when the pre-broadcast-persist code was deployed, so it has no persisted signature and recovery cannot prove it never minted. The query writes no message and sends no webhook. Verify on-chain before re-arming. See **Path E** (treat as `AMBIGUOUS` until the on-chain check resolves). |
| `recovery requeues without progress` | The deposit was re-armed 3 times without the mint landing, and recovery quarantined rather than loop forever. Two things spend that counter: the recovery worker demoting a stale `processing` row, and the sender re-arming a deposit whose just-in-time `InitializeMint` could not be completed. Row data is fine; the mint keeps failing to land. See **Path G**. |

### Sender-side post-JIT surface (`sender/mint.rs`)

| `error_message` contains | Cause |
|---|---|
| `Mint instruction failed after JIT: mint_authority mismatch` | The on-chain mint's `mint_authority` is not the operator's admin pubkey. Two known triggers: (a) an existing mint on the private channel is owned by a different authority and `mint_to` produced one of the three classified `InstructionError` variants (rare — the most common rotated-admin case produces `OwnerMismatch` → `Custom(4)`, which routes to `Failed` instead of here); (b) post-`InitializeMint` race where another party initialized the same mint with a different authority during our send window. |
| `Mint instruction failed after JIT: corrupt mint state` | The mint's account data does not decode as a valid Token-2022 mint (`COption` discriminant invalid, length mismatched). Defensive, should not occur in normal operation; investigate before any recovery. |
| `Mint instruction failed after JIT: permanent delegate mismatch` | The mint's authority is the operator's admin, but its `PermanentDelegate` extension is missing, revoked, or names a key other than `OPERATOR_PERMANENT_DELEGATE`. The operator never mints into such a mint because the channel could not seize from it. This check runs only on a mint the operator creates or finds uninitialized; a config mismatch on a new mint usually ends in `recovery requeues without progress` instead (see **Path G**). Usual cause: the operator and the node (`PRIVATE_CHANNEL_PERMANENT_DELEGATE`) disagree after a delegate rotation, or the mint was rotated on chain before the operator was restarted. |

### Processor-side allowlist surface (`processor.rs::process_deposit_funds`)

| `error_message` contains | Cause |
|---|---|
| `has no allowed status in mint_status_history` | The deposit's `mint` was not `allowed` in `mint_status_history` coming into the deposit's slot or by a change inside it. The `mints` row may exist — the gate reads `mint_status_history`, not `mints`. The operator refused to issue private channel tokens because no indexed `AllowMint`, or `BlockMint` that left deposits open, authorizes it. Row data is fine; no on-chain mint attempted. See **Path F**. |
| `withdraw config unknown` | The mint is allowed in `mint_status_history` but has no `mints` row, so the withdraw fee and minimum the deposit must write to the channel are unknown (metric label `withdraw_config_unknown`). This happens when the mint's `AllowMint` was never indexed (the indexer started after it) but a later `BlockMint` that re-opened deposits was, since that writes an `allowed` status without a `mints` row; a missed `AllowMint` alone trips the allowlist gate (Path F) first. No on-chain mint attempted. Recover with **Path F, Step 3a**: it inserts the `mints` row with the `AllowMint`'s fee and minimum, and its history insert adds the `AllowMint`'s own row, which is harmless because the later `BlockMint` still decides the status. Then re-arm. |

Pull the row:

```sql
SELECT id, signature, recipient, mint, amount, slot, updated_at
  FROM transactions
 WHERE id = :transaction_id;
```

`signature` is the originating Solana deposit signature (immutable
reference). Use it to inspect the on-chain deposit if you need to confirm
what was actually deposited:

```bash
curl -s <solana-rpc-url> -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"getTransaction","params":["<signature>",{"encoding":"jsonParsed","commitment":"finalized","maxSupportedTransactionVersion":1}]}' | jq '.result'
```

## Recovery

Processor-side and allowlist quarantines (Paths A/B/C/F, and
`withdraw config unknown`) trigger before any mint is attempted, so they do not need on-chain mint
verification before recovery. The signature-driven recovery worker (Path E)
is the gate against a double-mint: it re-arms (`pending`) only a deposit it
has proven did not mint - either no signature was ever persisted (so it was
never broadcast) or the persisted signature is provably dead. An on-chain
mint memo (`private_channel:mint-idempotency:<source_event_id>`) is still
emitted as a forensic marker for manual review, but recovery no longer
depends on scanning for it.

That said: **if `error_message` is any other `Program error:`** the trigger is less
specific and may indicate a real on-chain rejection. In that case run
[`_verify_onchain_mint.md`](_verify_onchain_mint.md) before deciding.

### Path A - bad data, unrecoverable

The row's `mint` or `recipient` is malformed beyond fixing (e.g. the
indexer captured corrupt input). Mark `failed`; refund out-of-band.

```sql
UPDATE transactions SET status = 'failed', updated_at = NOW()
 WHERE id = :transaction_id;
```

The user's tokens are locked in escrow on Solana but no private channel side
mint will be issued. [Escalate](_escalation.md) (Tier 1) for refund
coordination -
typically a manual `release_funds` back to the depositor.

### Path B - data correctable

Rare; happens when `mint` or `recipient` was canonically wrong but the
underlying intent is recoverable from the originating Solana transaction.
Correct the columns and re-arm:

```sql
UPDATE transactions
   SET status = 'pending',
       recovery_requeue_attempts = 0,
       mint = :corrected_mint,
       recipient = :corrected_recipient,
       updated_at = NOW()
 WHERE id = :transaction_id;
```

No operator restart required. The fetcher will pick the row up on its
next tick.

### Path C - conservative classification

If `error_message` describes a transient condition (RPC error, DB error
surfaced as `OperatorError::Program`), the classifier in
`classify_processor_error` quarantined on the side of caution rather
than retrying. This is the intended behavior: misclassifying a
deterministic error as transient could put the operator into a tight
retry loop. The asymmetric cost favors a noisy quarantine over a silent
retry.

This quarantine fires on a transient error raised before the mint is
broadcast, so no `MintTo` reached the chain and re-arming cannot
double-mint. Re-arm to `pending`, then [escalate](_escalation.md) (Tier 3)
so the taxonomy can be extended to classify this error variant explicitly.
Do not patch in-place.

```sql
UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id;
```

### Path D - sender-side post-JIT failure

Triggered by the sender-side surface above (`error_message` starting
with `Mint instruction failed after JIT:`). The operator's JIT helper
examined on-chain reality and found the mint structurally unusable.
Treat as a **configuration alarm**, not a transient.

**Why this differs from `deposit_failed`.** The post-JIT path landed
in `manual_review` (not `failed`) specifically because JIT's structural
check distinguished it from generic program errors — the on-chain mint
state needs human investigation before any retry can succeed.

Note: the JIT retry's journal is ownership-checked; a retry that loses
its lease surfaces as `deposit_ownership_lost` (see
[`deposit_failed.md`](deposit_failed.md)), not as manual review. A retry refused by
an active reconciliation halt surfaces as `halted_before_broadcast` instead.

#### Step 1 - verify on-chain

Run [`_verify_onchain_mint.md`](_verify_onchain_mint.md). Like Paths
A / B / C but mandatory here: structural mint problems can mask a
prior `mint_to` that landed.

#### Step 2 - branch on verdict

##### `LANDED <signature>` — mint already succeeded

Mark `completed` with the observed signature (same SQL as
[`deposit_failed.md`](deposit_failed.md) Path B). The unique partial
index on `counterpart_signature` still applies; if it rejects the
update, escalate before retrying.

##### `NOT_LANDED` — inspect mint authority on the private channel

```bash
spl-token display <mint> --program-2022 --url <private-channel-rpc>
```

Compare the displayed `Mint authority` to the operator's current
admin pubkey.

- **Authority mismatch — current authority still accessible.**
  Treasury / admin signs, with the current operator admin as fee payer
  since the node requires a configured admin signer,

  ```bash
  spl-token authorize <mint> mint-authority <new-authority> --fee-payer <current-admin-keypair> --program-2022 --url <private-channel-rpc>
  ```

  to point the mint at the current operator admin. Then re-arm to
  `pending` (SQL below). Safe because Step 1 already verified `NOT_LANDED`
  on-chain - no mint exists to duplicate.
- **Authority mismatch — current authority lost** (e.g. old admin key
  destroyed during rotation). The mint is permanently unusable.
  **Escalate (Tier 1).** Recovery is a manual coordinated mint
  replacement: deploy a fresh mint, migrate any existing balances
  out-of-band, mark the deposit `failed`, and refund the depositor
  through the same Tier 1 channel `deposit_failed` Path A uses.
  **Do not re-arm to `pending`** — the next mint attempt will fail
  the same way.
- **`error_message` contains `corrupt mint state`.** Escalate (Tier
  2). Corrupt mint data on a deployed chain is a structural anomaly
  engineering must investigate before any recovery. Do not re-arm.
- **`error_message` contains `permanent delegate mismatch`.** Compare
  the mint's `Permanent delegate` (`spl-token display <mint>
  --program-2022 --url <private-channel-rpc>`) with the operator's
  `OPERATOR_PERMANENT_DELEGATE` and the node's
  `PRIVATE_CHANNEL_PERMANENT_DELEGATE`. If the config is stale, fix it,
  restart, and re-arm to `pending` (SQL below). If the mint itself carries
  a wrong or no delegate, escalate (Tier 1): the delegate can only be
  moved by its current holder, and a mint with none can never get one.

##### `AMBIGUOUS`

Stop. Escalate (Tier 2). Do not act.

#### Re-arm SQL

Only for the recoverable authority case after the underlying authority
correction has been performed:

```sql
UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id;
```

### Path E - recovery-worker could not classify the persisted signature

`error_message` contains `could not verify mint landed` (or the row is one of
the ids returned by the one-time upgrade query below).

Deposit recovery is signature-driven: on every sweep the worker reads the
deposit's persisted broadcast signature and asks the PrivateChannel RPC
whether it landed. The decision is:

| Persisted signature state | Recovery action |
|---|---|
| none recorded | demote to `pending` (provably never broadcast - the signature is persisted write-ahead, before the send) |
| finalized success | mark `completed` |
| dead (finalized-failed or blockhash-expired) | demote to `pending` |
| still in flight | leave `processing`, re-check next sweep |
| RPC uncertain / malformed signature | quarantine to `manual_review` (this Path) |

The worker quarantines on uncertainty rather than demote, because demoting
would re-pick the row and risk a double-mint. It never demotes a deposit it
cannot prove did not mint.

#### Step 1 - check RPC health

Inspect the suffix of `error_message`. If it names an RPC transport
failure (timeout, connection refused, HTTP 5xx, etc.), confirm against
the operator's current PrivateChannel RPC endpoint:

```bash
curl -s -X POST -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"getSlot"}' \
  <private-channel-rpc-url>
```

A healthy endpoint returns a `result` slot that advances between calls.
The channel RPC has no `getHealth` method.

If RPC is unhealthy, address that first. If the suffix instead names an
unparseable stored signature, RPC health is not the cause; proceed
straight to Step 2 and treat it as an engineering escalation afterward.

#### Step 2 - verify on-chain

Run [`_verify_onchain_mint.md`](_verify_onchain_mint.md). The row was
quarantined because the recovery worker could not answer this question
itself; resolving the runbook requires the same answer.

#### Step 3 - branch on verdict

##### `LANDED <signature>` — mint already succeeded

Mark `completed` with the observed signature (same SQL as
[`deposit_failed.md`](deposit_failed.md) Path B).

##### `NOT_LANDED` — re-arm

Step 2 verified `NOT_LANDED` on-chain, so no mint exists to duplicate.
Re-arm to `pending` for a fresh mint attempt.

```sql
UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id;
```

##### `AMBIGUOUS`

Stop. [Escalate](_escalation.md) (Tier 2). Do not act.

### Path F - mint not in `AllowMint` allowlist

`error_message`: `has no allowed status in mint_status_history`. The deposit's
mint was not `allowed` in `mint_status_history` coming into the deposit's slot or
by a change inside it (the `mints` row may exist); the operator refused to mint on the private channel. **No `MintTo` was built** therefore `_verify_onchain_mint.md` does not
apply. Steps 1–2 diagnose *why* the allowlist row is missing; Steps 3a–3c
are the recovery branches.

#### Step 1 - check whether the gap closed on its own

The operator claims a deposit only once the escrow checkpoint
(`indexer_state.last_committed_slot` for `escrow`) covers its slot, so a
reconnect repair can no longer cause this refusal. A row quarantined by an
older operator may still be that race: the mint's history was incomplete at
process time, but the indexer may have caught up since. Confirm the current state:

```sql
SELECT id, signature, mint, slot FROM transactions WHERE id = :transaction_id;

-- The gate's own check: the status coming into the slot, plus every change inside it.
(SELECT status, effective_slot FROM mint_status_history
  WHERE mint_address = :mint AND effective_slot < :slot
  ORDER BY effective_slot DESC, transaction_index DESC,
           instruction_index DESC, COALESCE(inner_index, -1) DESC
  LIMIT 1)
UNION ALL
SELECT status, effective_slot FROM mint_status_history
 WHERE mint_address = :mint AND effective_slot = :slot;

SELECT mint_address FROM mints WHERE mint_address = :mint;
```

If the second query now returns an `allowed` row and the third returns a row,
the gap closed on its own. Run only the final `UPDATE` (re-arm) of
**Step 3a**; no backfill needed. A `mints` row alone is not enough: the gate
reads `mint_status_history`. If the history passes but `mints` has no row, run
only the `INSERT INTO mints` and the re-arm of Step 3a.

#### Step 2 - was this mint ever authorized on-chain?

If the gap is real, find out whether an `AllowMint` instruction was ever
emitted. `mints` is populated by the indexer from `AllowMint` on the
escrow program, scoped to the configured `escrow_instance_id`. Search
the signature history of the escrow instance admin (`Instance.admin`, the key that
signs `allow_mint`), and of every earlier instance admin if `SetNewAdmin` ran. Not the
channel admin in `ADMIN_PRIVATE_KEY`: it never signs an `AllowMint`, so its history
would wrongly send you to 3b:

```bash
solana transaction-history <escrow-instance-admin-pubkey> \
  --url <solana-mainnet-rpc-url> --limit 1000
```

Decode candidates against the escrow program IDL. The verdict tells you
which recovery branch to take:

| Finding | Branch |
|---|---|
| Found, slot ≤ deposit slot. | **3a — indexer gap.** Same slot is fine: the deposit succeeded, so the mint was allowed when it ran. |
| Found, slot > deposit slot. | **Escalate (Tier 1).** Retroactive allowlist; treasury policy call. |
| Not found after a full pass. | **3b — terminal.** |
| Found but bound to a different `instance`. | **3c — Tier 3 defect.** |

#### Step 3a - backfill the missing `mints` row, then re-arm

The mint *is* authorized on-chain; the indexer simply missed the event.
Replay the indexer over the `AllowMint`'s slot (preferred — same code path
as production), or insert directly. The gate (`assert_mint_allowed_at_slot`)
reads **`mint_status_history`**, so backfilling only `mints` loops
`pending` → `manual_review` forever — both rows are required. Values must
match the on-chain mint. `withdraw_fee` and `min_withdraw_amount` are that
`AllowMint`'s arguments (bytes 2..10 and 10..18 of its instruction data, u64 LE),
recorded with the same `:allow_mint_slot` so a replayed older AllowMint cannot
restore older values. Set `min_withdraw_amount` explicitly: its column defaults
to 0, which would leave the mint with no minimum. Set `confidential_only`
explicitly too: true when byte 98 of the AllowMint's `AllowMintEvent` is 1 (the
mint has `ConfidentialMintBurn`). It defaults to false, which lets the channel
burn public withdrawals the escrow can never release. `status` and
`withdrawals_blocked` are left to their defaults (`allowed`, open), which is
what an `AllowMint` sets:

```sql
INSERT INTO mints
  (mint_address, decimals, token_program, withdraw_fee, min_withdraw_amount,
   confidential_only, allow_mint_slot, created_at)
VALUES
  (:mint, :decimals, :token_program, :withdraw_fee, :min_withdraw_amount,
   :confidential_only, :allow_mint_slot, NOW());

-- Clears the slot-aware gate. Every value comes from the AllowMint:
--   :allow_mint_tx_index    its transaction's position in getBlock(slot).transactions,
--                           counting failed transactions too
--   :allow_mint_ix_index    its instruction's position in that transaction
--   :allow_mint_inner_index its position in that instruction's inner instructions,
--                           or NULL when it is a top-level instruction
INSERT INTO mint_status_history
  (mint_address, status, effective_slot, transaction_index, instruction_index,
   inner_index, signature, created_at)
VALUES
  (:mint, 'allowed', :allow_mint_slot, :allow_mint_tx_index, :allow_mint_ix_index,
   :allow_mint_inner_index, :allow_mint_signature, NOW())
ON CONFLICT (signature, instruction_index, COALESCE(inner_index, -1)) DO NOTHING;

UPDATE transactions SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id;
```

#### Step 3b - investigate why this happened, refund if needed, then delete

The indexer wrote a deposit row for a mint that has no `AllowMint` —
**this should not happen**. The deposit-side gate caught the symptom, but
something upstream wrote the row in the first place. Identify the cause
before clearing it:

```bash
curl -s <solana-mainnet-rpc-url> -H 'content-type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"getTransaction","params":["<signature>",{"encoding":"jsonParsed","commitment":"finalized","maxSupportedTransactionVersion":1}]}' | jq '.result'
```

Decode the instruction against the escrow program IDL. Classify:

- **Indexer / instance-filtering defect** (row written from a
  foreign-instance instruction or a non-`Deposit` instruction).
  [Escalate](_escalation.md) (Tier 3) **first**; do not delete until
  engineering confirms root cause and can reproduce against the live row.
- **Manual DB insert.** [Escalate](_escalation.md) (Tier 3), capture
  the offender, then delete.

Once root cause is known, capture the row's full content in the
incident record and delete it. The
reconciliation orphan check has no status filter and runs with in-memory
per-id dedup, so a `failed` row stays silent in steady state but
re-appears in the orphan log — and re-posts a webhook alert via
`reconciliation_webhook_url` (payload: `orphan_ids`, `row_count`,
`timestamp`) — on every operator restart. Deleting the row is the only
way to remove that recurring boot-time noise:

```sql
DELETE FROM transactions WHERE id = :transaction_id;
```

**Do not re-arm** — the next tick fails the gate identically.

#### Step 3c - foreign-instance `AllowMint`, stop and escalate

The `AllowMint` exists but binds to a different escrow instance than
ours. The operator should never see foreign-instance rows — this is the
SOLA2-27 attack surface, not an operations recovery.
[Escalate](_escalation.md) (Tier 3). No SQL.

### Path G - requeue cap exhausted (mint never landed)

`error_message` contains `recovery requeues without progress`. Each
recovery pass that classifies the deposit's signatures as absent or dead
(`NotLanded`) demotes the stuck `processing` deposit back to `pending` for
a fresh mint. After `MAX_RECOVERY_REQUEUE_ATTEMPTS` (3) such requeues with
the mint still never landing, recovery quarantines instead of looping. So
the mint was retried 3 times and never landed. The classification
*succeeded* each time and said not-landed (distinct from Path E, where the
RPC was uncertain); the row data is valid (distinct from Path A).

#### Step 1 - verify on-chain

Run [`_verify_onchain_mint.md`](_verify_onchain_mint.md). Expected
verdict: `NOT_LANDED`. If `LANDED` -> a broadcast signature landed after
the last classification said dead; mark `completed` per **Path E**
(`LANDED` branch) and [escalate](_escalation.md) (Tier 2) so engineering
can review the finality timing.

#### Step 2 - find why the mint never lands

There are two shapes to separate first. Check
`private_channel_operator_transaction_errors_total{error_reason="mint_jit_transient"}` and the
operator logs for this `transaction_id`:

- **Mint never initialized.** The logs carry `JIT` lines for this row, ending in
  `still failing at the requeue cap`. The `mint_to` reached the chain and came
  back saying the mint account is not a usable mint, and the just-in-time
  `InitializeMint` that would fix it could not be completed either. Check
  channel RPC health and that the mint account exists on the private channel
  with the operator's admin as `mint_authority`. This is environmental, not row
  data.
  If the write node logs `InitializePermanentDelegate: delegate is not the
  configured key` for this mint, the operator's `OPERATOR_PERMANENT_DELEGATE`
  differs from the node's `PRIVATE_CHANNEL_PERMANENT_DELEGATE`, so the node refuses
  every mint creation. Nothing was minted. Fix the operator's config, recreate
  `operator-solana`, and re-arm to `pending`.
- **Mint rejected.** No JIT lines in the logs. The deposit mint is
  fire-and-forget (`spawn_fire_and_store`), so a repeating failure points at a
  deterministic mint rejection (paused/frozen mint, `mint_authority` mismatch,
  compute) or the sender never broadcasting. Read this `transaction_id`'s mint
  send error.

Either way a deterministic cause means re-arming will loop again, so
[escalate](_escalation.md) (Tier 2) to engineering rather than re-arming
against an unfixed condition.

#### Step 3 - resolve, then re-arm

Fix the root cause first. Then re-arm to `pending` **and reset the requeue
counter** - re-arming without the reset re-quarantines on the next stall,
since the counter is already at the cap. Safe because Step 1 verified
`NOT_LANDED` on-chain - no mint exists to duplicate:

```sql
UPDATE transactions
   SET status = 'pending', recovery_requeue_attempts = 0, updated_at = NOW()
 WHERE id = :transaction_id;
```

If the mint can never land (unrecoverable), mark `failed` and
[escalate](_escalation.md) (Tier 1) for refund coordination.

## One-time upgrade step (pre-broadcast signature persistence)

Deposit recovery's `none recorded -> demote` rule (Path E table) is only
sound for rows created under the pre-broadcast-persist code. A deposit that
was already `processing` at the moment of the upgrade may have been
broadcast under the old combined-send path with **no persisted signature** -
demoting it blindly would re-pick and double-mint.

**Fresh deployment: N/A.** A clean install has no legacy in-flight rows.

**Upgrading an environment with in-flight deposits:** the recommended cutover
is to drain the operator (let it settle all in-flight deposits, or stop it
with no deposits mid-`processing`) before deploying. If a drain is not
possible, run this one-time query **once, immediately after the upgrade and
before the recovery worker first sweeps**, to quarantine any legacy
`processing` deposit that has no persisted signature so an operator verifies
it on-chain (Path E) instead of risking a blind re-mint. The table has no
message column and a direct update sends no webhook, so record the returned
ids and run Path E for each:

```sql
UPDATE transactions
   SET status = 'manual_review',
       updated_at = NOW()
 WHERE transaction_type = 'deposit'
   AND status = 'processing'
   AND id NOT IN (SELECT transaction_id FROM pending_release_signatures)
RETURNING id;
```

It is bounded by the in-flight-at-deploy count and never needs to run again:
after cutover, every new deposit persists its signature before broadcast, so
a missing signature reliably means "never sent".

## Post-incident artifacts

- Transaction id, originating Solana `signature`, `recipient`, `mint`.
- Full webhook `error_message`.
- Recovery action taken.
- For Path A: refund tracking ticket.
- For Path D: on-chain `mint_authority` before/after, the
  `spl-token authorize` signature (if applicable), and the engineering
  ticket for any mint-replacement coordination.
- For Path E: RPC endpoint health snapshot and the
  `getSlot` / verification responses captured at triage time.
- For Path F: which branch (3a/3b/3c), the `AllowMint` signature if
  found, any backfill SQL, refund ticket, and — for 3b — the full
  deleted row contents and the classified root cause (user error /
  indexer defect / manual insert).
