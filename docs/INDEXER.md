
# Indexer Architecture

## Indexer Components

Monitors Solana Mainnet and the Solana Private Channels payment channel for deposits/withdrawals and writes to database.

### Datasource Strategies

**1. Yellowstone gRPC**

Real-time block streaming via gRPC (requires a gRPC endpoint). Handles both Escrow and Withdraw program types.

**Location**: [`indexer/src/indexer/datasource/yellowstone/`](../indexer/src/indexer/datasource/yellowstone/)


**2. RPC Polling (Mainnet or Solana Private Channels)**

Enumerates the producing slots in each batch with `getBlocks`, then fetches only those blocks in parallel with `getBlock`. Higher latency (~1-5 seconds) but no special infrastructure required.

Polling and RPC backfill request transaction versions through v2. Legacy, v0 and v1 rows keep their first signature.
For v2 the existing `signature` column holds the base58 lookup key used by `getBlock` in signatures mode.
It encodes the 32-byte transaction ID followed by 32 bytes of `0xff`, even for an Ed25519-only v2 transaction.
See the [prototype SDK](https://github.com/blueshift-gg/solana-sdk/blob/68650ae75301f169e060698457594c9339b1bb4f/transaction/src/txid.rs#L21-L38).

The [Agave prototype](https://github.com/apfitzge/agave/blob/6f54b247b0a5ebcf26bf4ed6cc4bca1f69ffb5d7/rpc/src/rpc.rs#L7281-L7357)
includes `transactionId` with typed signers. Edgenet 5.0.0-alpha.2 returns base58 signers without that field.
For this older format the indexer requests one signatures view per affected block. It checks the blockhash,
transaction count and available keys, then pairs the remaining keys by position. An incomplete view triggers
the usual fallback and blocks checkpoint advancement if the fallback cannot recover the slot.
These RPC formats are experimental. Live Yellowstone ingestion and channel signature verification are separate.

Slots and blocks are decoupled on a Solana Private Channels node: slots tick every `blocktime_ms` whether or not a block is produced, and an idle node produces one block per second. A batch window can therefore contain no block at all. When that happens the poller looks past the window with `getBlocksWithLimit` for the next producing slot and claims the range up to it, so `batch_size` caps how much work one batch does and never determines whether the indexer can advance. It is not coupled to the node's `blocktime_ms` or its idle block cadence. That search is bounded: a node heartbeats one block a second, so the widest idle gap is `1000 / blocktime_ms` slots and never more than 1 000, and the poller searches ten times that before treating the distance as a hole in the ledger rather than an idle stretch. The same bound is how far backfill looks below the chain tip for the last produced block, since the tip itself is usually a slot with no block and cannot anchor the range. Both `indexer.rpc_polling.batch_size` and `indexer.backfill.batch_size` are capped at 100, and startup rejects a larger value wherever it would drive RPC batches (the live poller, backfill, and Yellowstone gap repair, which uses the backfill value even with backfill off): every RPC request has a fixed 60 s deadline sized for a 100-block batch, so a larger batch would time out on every retry.

**Location**: [`indexer/src/indexer/datasource/rpc_polling/`](../indexer/src/indexer/datasource/rpc_polling/)


### Backfill Strategy

Recovers missed slots on indexer restart or network issues:
1. Read last processed slot from database (`indexer_state` table). That checkpoint is the
   lower bound. A configured `start_slot` only applies to a ledger that has never been
   indexed; one set above an existing checkpoint would skip the slots in between, so the
   indexer refuses to start instead. The same rule covers
   `indexer.rpc_polling.start_slot` when backfill is disabled, where no fill exists to
   recover those slots at all. See
   [`indexer_start_slot_ahead_of_checkpoint.md`](runbooks/indexer_start_slot_ahead_of_checkpoint.md)
2. Query RPC for current slot
3. If gap > threshold, for each batch of slots:
   - Enumerate which slots in the batch produced a block (`getBlocks`)
   - Fetch only those blocks in parallel (configurable batch size)
   - Walk their `parentSlot` links to prove the remaining slots empty; a slot that
     cannot be proven empty aborts the batch rather than being checkpointed past
   - Process blocks in order
   - Update checkpoint per slot via `CheckpointWriter` (driven by `SlotComplete` events)
   - If the fill fails (retries exhausted, or a slot it cannot fetch or decode), the indexer
     stops the live source and exits non-zero, so the supervisor restarts it and the gap is
     refilled from the durable checkpoint
4. For the Yellowstone datasource, persist a startup anchor before the live stream runs, so a
   durable checkpoint always exists: every connection, the first one included, replays from it up
   to the slot the stream opened at, and withholds live slots rather than advancing the checkpoint
   without one. The anchor is the resolved backfill range's floor, or the current chain tip when
   backfill is disabled. RPC polling has no reconnect repair and writes no anchor; it resumes from
   its configured start slot
5. Switch to real-time mode (Yellowstone or polling)

**Location**: [`indexer/src/indexer/backfill.rs`](../indexer/src/indexer/backfill.rs)

#### Backfill-only mode

Setting `indexer.backfill.backfill_only = true` (alongside `backfill.enabled`) turns the
indexer into a one-shot repair: it fills the resolved slot range and exits instead of
starting a live datasource. This is the tool to run when finalized deposits or withdrawals
are known to be missing from the database.

The mode runs the same pipeline as normal indexing (backfill producer, transaction
processor, checkpoint writer), so the rows it recovers land exactly as a live run would
have written them: deposits enter as `pending` for the operator to service. Startup
reconciliation is deliberately skipped, because the database is known-incomplete and
reconciling it would block the very repair that fixes it. An escrow instance id is still
required: without it every escrow instruction is filtered out as out of scope.

The exit code is the contract:

- **Exit 0** means every slot in the resolved range is durably recorded *and* the committed
  checkpoint reached the top of that range. The checkpoint is re-read from the database
  after the pipeline drains, so a stalled or failed checkpoint write cannot be reported as
  success.
- **Non-zero** means the range was not fully recorded. The checkpoint is left at the last
  slot that was completely stored, so re-running the repair resumes from there rather than
  redoing work that already committed.

Re-running a completed repair is safe: the range is resolved from the committed checkpoint,
and every write is idempotent, so no rows are duplicated.

**The range never reaches below the committed checkpoint.** It is resolved as
`(max(start_slot - 1, last_committed_slot), tip]`, so `backfill.start_slot` can only move
the floor *up*. If the hole sits below the checkpoint (the indexer has since streamed past
it), setting `start_slot` to the hole does nothing: the repair refills slots that were never
missing and exits 0 with the hole intact. Lower the checkpoint first, then run the repair:

```sql
UPDATE indexer_state SET last_committed_slot = <slot before the hole>
WHERE program_type = 'escrow';
```

Everything between that slot and the tip is then re-indexed. That is safe but not free, so
pick the highest slot that still sits below the hole.

**Raising `start_slot` above the checkpoint is refused.** The floor would land above slots
that were never indexed, and because the checkpoint writer is gated from that floor it would
walk to the top of the range and commit a checkpoint over them. Nothing would go back for
them afterwards: the next run resolves its floor from that higher checkpoint. The run stops
with `StartSlotAheadOfCheckpoint` instead. A configured `start_slot` may set the floor only
on a database that has never been indexed, where there is no checkpoint to skip past. If a
skip is genuinely intended, drop the checkpoint with a destructive resync rather than
raising the start slot. That resync still refuses a genesis above the program's earliest
row, so it can skip only slots that hold none of its rows. A withdraw resync cannot skip any,
since it must replay from slot 0.

### Resync and the live-state lock

`resync` deletes the rows of one program (escrow: deposits and its checkpoint; withdraw:
withdrawals, the nonce sequence and its checkpoint) and rebuilds them from chain. It never
touches the other program's rows, journals, nonces or checkpoint, because it cannot rebuild
them. It also keeps `mints` and `mint_status_history`: withdrawals survive an escrow resync
and reconciliation checks the mints in `mints` (plus any with history or deposits but no
`mints` row), and the rebuild upserts both. The
nonce reset is an `ALTER SEQUENCE ... RESTART`, which rolls back with the rest of the delete
if anything fails. It is guarded these ways.

1. **`--destroy-existing-data` is required.** No environment variable binding, so it
   cannot be left switched on in a deployment's env file.
2. **The live-state lock.** Every indexer and operator takes one Postgres advisory key
   in shared mode for its whole life; resync takes the same key exclusively and holds
   it for the entire rebuild. Postgres enforces the separation: workers coexist freely,
   resync refuses to start while any worker is up, and a worker refuses to start while
   a resync runs. After taking the lock, resync waits about 52s before it reads or deletes
   anything, so a worker whose session had just died has noticed and stopped by then.
   Ownership is re-proved on a heartbeat, and once more synchronously
   immediately before the rows are deleted. A role that cannot prove it still owns
   the lock stops itself. A probe that goes unanswered is not treated as proof: the
   server may simply be slow, and the session still holds the lock while we retry, so
   the timeout is tolerated for 30s. An answer of "not held", or a dead session, is
   proof and stops the role at once. The indexer and operator also increment
   `private_channel_live_state_lock_lost_total{role,reason}`, but exit before a scrape
   usually sees it; the `worker-restarted` alert on
   `private_channel_process_start_time_seconds` is what catches the exit. Resync, being a
   one-shot command with no metrics server, reports it as a failed command instead.
3. **The reconciliation halt flag.** A halt means custody and the ledger disagree, so
   resync refuses while one is set rather than rebuilding over the evidence behind it.
4. **Nothing it deletes may be in flight.** A row of its own program that is
   `processing`, `pending_remint` or `manual_review`, or a non-terminal row with a
   broadcast journal, refuses the resync: deleting the journal would let the rebuilt row
   be sent again. Run the operator until the rows settle, stop it, then retry.
5. **A withdraw resync needs proof no nonce was spent.** It restarts the nonce sequence, so
   it refuses on any `completed` or `failed` withdrawal, any `observed_releases` row, or a
   bitmap that has advanced or cannot be read.
6. **An unfinished resync blocks every worker.** The delete writes a `resync_state` row and
   sets the reconciliation halt with a resync reason, in the same transaction; only a
   rebuild that completes clears both (on the lock's own session, and the halt only if its
   reason is still the resync's). A resync that dies after the delete leaves both, so
   indexers and operators refuse to start, and operators built before the marker stop
   fetching because of the halt, until the same program's resync is rerun to completion.
   A resync refuses under any halt except its own next to its own marker.
7. **The genesis slot may not drop indexed rows.** The delete takes every row of the
   program but the rebuild replays only from the genesis slot, so a genesis above the
   program's earliest row refuses before anything is deleted. Likewise a replay tip below
   the program's latest row refuses, and so does one whose block time is over 120s behind
   wall clock, since an empty or restored table has no row to catch a lagging node. The
   marker keeps the lowest and highest slot its wipe deleted, so a rerun after an
   interrupted resync is held to the same bounds. A withdraw resync must replay from slot
   0, since an empty or restored table cannot prove that no burn exists below a later
   genesis.
8. **The channel history must be complete.** The channel writes its address index after
   each block commits, so its history can briefly miss a mint that is already final.
   Before it reads that history, resync polls `getAddressIndexSlot` for up to 30s until
   the index covers the block that was newest at its first read, and refuses before anything is deleted
   if it never does or the method is unavailable. Deploy core and the gateway before
   the indexer.

The delete runs in one transaction on the lock session and is capped at 300s. Measured at
roughly 30k deposit rows a second with one journal each (6s for 200k rows, 30s for 1M), so
the cap covers about 5M rows with room to spare. A delete past the cap is abandoned and
reports `fenced work did not finish`; waits on another session's row locks are cut sooner,
at the lock session's 10s `lock_timeout`. Failures there keep their own cause, and only
`live-state lock ownership could not be proven` means the lock was lost.

The lock session sets its own TCP keepalives, so a holder whose host vanishes is reaped
by Postgres in under two minutes instead of the OS default of roughly two hours. Without
that, one dead worker host would refuse every resync for that long with nothing running.

Only workers running a build that takes the lock are visible to the refusal, so during
a rolling upgrade confirm they are stopped by process, not by the refusal alone.
Operators from a build older than the `resync_state` marker still stop on its halt. An
older indexer can still start, but it moves no value, and the resync rerun (which needs it
stopped) rebuilds its rows. Only builds older than the live-state lock are fully
unprotected, and those are already excluded above. Stop the streamer during a
resync and restart it after: rebuilt rows get new ids, so a running streamer would re-emit them.
Session-level advisory locks also do not survive a pooler in transaction-pooling mode,
the same constraint the sender's singleton lock already carries.

**Locations**: lock [`live_lock.rs`](../indexer/src/storage/common/storage/live_lock.rs);
rebuild [`resync.rs`](../indexer/src/indexer/resync.rs); runbook
[`live_state_lock_runbook.md`](runbooks/live_state_lock_runbook.md).

### Channel fence and database restores

The channel primary and the indexer DB are restored separately, so the indexer DB must
never describe channel history the channel no longer has. The withdraw indexer stores the
newest channel block at or below its checkpoint, slot and hash, on its `indexer_state` row
(`fence_slot`, `fence_blockhash`), in the same statement as the checkpoint. A block hash
is used, not a counter, because the channel produces it and a restored channel re-produces
the same slots with new hashes. At boot the withdraw indexer and both operators wait for
the channel tip to reach the fence slot and refuse to start only on proof: the slot holds
a block with another hash, or the node serves a later block whose parent is below the
fence slot. A block the node does not serve yet only makes boot wait, since a read node's
cached tip can be ahead of its replica. The check runs at boot only, and a withdraw indexer
left running moves its fence onto a restored chain, so every service must be stopped before
a restore. Because only the RPC poller sees block hashes, the withdraw
indexer requires the `rpc_polling` datasource.

An indexer DB restored to an earlier point is allowed. At boot each operator walks every
receipt mint's channel history, newest first, down to the newest mint of its own kind the
DB already knows (a completed deposit for the escrow operator, a landed remint for the
withdraw operator, since the other operator may already be running), and keeps every operator mint it finds by source event. A claimed deposit or
withdrawal whose mint is already there is closed with that signature and nothing is sent.
The walk refuses boot if it never reaches the known mint while the channel still serves its
whole history (a rewound channel). History pruned by `truncate` is accepted, so indexer
restore targets must stay inside the retained history. The
withdraw operator's bitmap check refuses on any released nonce that no row's landed,
journaled release explains, because re-indexed burns are renumbered and a release names no
burn. The restore procedure and what each refusal means are in [PITR.md](PITR.md).

### Transaction Identity & CPI Indexing

Each indexed instruction is keyed on the triple **`(signature, instruction_index, inner_index)`**:

- `instruction_index` — absolute position of the top-level instruction (or, for a CPI, of its top-level ancestor) in the transaction.
- `inner_index` — `NULL` for a top-level instruction; otherwise the instruction's position in the **flattened inner-instruction list** of that top-level ancestor.

**This works at any CPI depth, not just one level.** The validator flattens *every* CPI depth under a top-level instruction into a single inner-instruction list (`meta.innerInstructions[i].instructions`), each entry carrying a `stackHeight`. So a deposit invoked two or more hops deep (`A → B → escrow.Deposit`) is still one entry in that flat list with a unique `inner_index` — `inner_index` is a flat position, **not** a nesting level. Deposit-event scoping likewise keys on `stackHeight` (it walks the contiguous run of deeper entries after the deposit), so it resolves the correct `DepositEvent` regardless of nesting depth. When a source omits the CPI deposit's own `stackHeight`, the parser takes the first escrow entry after the deposit instead. The list is in call order and nothing inside a Deposit can call the escrow except its own event self-CPI, so that entry must be this deposit's `DepositEvent`. It must also name the deposit's instance, user, recipient and mint, or the slot fails to decode.

**Locations**: identity column [`indexer/src/storage/common/models.rs`](../indexer/src/storage/common/models.rs); position capture [`InstructionLocation`/`InnerLocation`](../indexer/src/indexer/datasource/common/types.rs); event scoping `parse_deposit` in [`escrow.rs`](../indexer/src/indexer/datasource/common/parser/escrow.rs).

### Mint status history

Each AllowMint and BlockMint writes one `mint_status_history` row, keyed on its source
instruction and ordered by block position (slot, transaction, instruction, inner
instruction). A BlockMint that leaves deposits open writes `allowed`. Status is read three ways:

- **Deposit in a slot with changes**: allowed if the status coming into the slot is
  `allowed` or any change inside it is. Order inside the slot is ignored: the program
  refuses blocked deposits and only successful transactions are indexed, so a deposit
  row proves the gate was open when it ran.
- **Deposit in a later slot**: the last change by block position decides.
- **`mints` mirror** (`status`, `withdrawals_blocked`): the last change by block position.

The operator gate and the reconciliation orphan query use the same rule.

**Locations**: `get_mint_status_at_slot_internal`, `get_orphan_deposit_ids_internal` and
`sync_mint_status_internal` in [`db.rs`](../indexer/src/storage/postgres/db.rs).

### Confidential transfers

Dormant until an escrow account is configured with `ConfigureConfidentialAccount`. The escrow indexer, both operators and the `resync`, `reconcile`, `confidential-recover` and `rebalance` commands load the instance's keys from `ESCROW_CONFIDENTIAL_KEYS` (one ElGamal and one AES key per instance, JSON with base64 `elgamal_secret` and `aes_key`; never logged). A malformed value refuses start. At boot the escrow indexer reads every Token-2022 escrow account of a known mint and refuses to start when any is configured and the key is missing or matches none; an account configured under another key poisons its mint, as does a `ConfigureConfidentialAccount` under another key seen while indexing; that mint is recorded, and every later boot keeps it parked until the chain shows the instance key on it, even before it has any other row.

- **Deposits.** A `ConfidentialDeposit` event carries the escrow's pending balance before and after the transfer. The indexer decrypts the difference with the key (low part signed on fee mints, high part unsigned, each within a 32-bit search) and writes a normal deposit row with `confidential = true`. A zero amount is dropped like a public one. `ConfidentialDeposit` is indexed at top level and as an inner CPI, as is `ConfigureConfidentialAccount`.
- **Poison.** A deposit the key cannot decrypt (only possible with a wrong or missing key, since Token-2022 checked the proofs against the escrow's key) is still written, flagged `confidential_undecrypted` with amount 0 and its raw event bytes in `confidential_raw`. So is every deposit on a mint whose escrow account is under another key, even one that decrypts: a deposit built with a zero opening decrypts under any key, and the tokens it sent sit in a balance no instance key can move. The fetcher never mints such a row, and while one exists the mint is poisoned: `private_channel_confidential_mint_poisoned{mint}` is 1, its custody is held, and its confidential withdrawals park. Public deposits and other mints keep flowing. `private_channel_confidential_decrypt_failures_total{kind}` counts the events.
- **Recovery.** `indexer -c <escrow indexer config> confidential-recover --mint <mint>`, with the right key loaded and every indexer and operator on the database stopped (each holds the live-state lock shared, so recovery cannot take it exclusively while any runs): it takes the exclusive live-state lock, refuses during an unfinished resync, re-decrypts each flagged row from its raw bytes and, in one database transaction, sets the amounts and clears the flags. It exits non-zero while any row still does not decrypt; a rerun is a no-op.
- **Releases.** `ConfidentialReleaseFunds` writes `observed_releases` with the nonce from its instruction data, even when the mint is poisoned or the amount does not decrypt (amount NULL then), so the remint double-pay guard covers confidential releases. It is not indexed as an inner CPI, like `ReleaseFunds`. Applies and moves between balances write nothing.
- **Resync** runs the same boot key check first and refuses without the key the escrow accounts hold; the check reads, for each mint the database knows, the admin's `AllowedMint` and then the escrow account of each confidential-capable one by address (never a listing anyone could inflate), so it runs on the database before the rebuild wipes it; a database that knows no mint makes no call. That case is covered by `ESCROW_CONFIDENTIAL_PUBKEY`, the instance's pinned ElGamal pubkey: when set, boot and resync refuse unless `ESCROW_CONFIDENTIAL_KEYS` is set and matches it, whatever the database holds. Without the pin, a foreign or missing key on an empty database only shows when indexing reaches the configure event, which poisons the mint. It then rebuilds confidential deposit rows and observed releases with the key, exactly as live indexing writes them. It decrypts every confidential deposit in history twice under the exclusive lock, so its run time grows with their number.
- **Decrypt cost.** Each confidential deposit costs two or three 32-bit discrete-log searches, and a slot checkpoints only once all of its deposits are decrypted. There is no confidential minimum deposit, so a flood of dust deposits faster than the indexer decrypts them (about 20 a second) delays every deposit behind them, public ones included. No funds are at risk; the "Indexer lag exceeds 10 seconds" alert (`indexer-lag-10s`) fires on the lag, and a flood that keeps the escrow checkpoint behind for nine reconciliation ticks (about 45 minutes at the default 5 minute interval) halts both operators until the flag is cleared.
- **Withdrawals.** The withdraw indexer accepts `WithdrawFunds` (0), `SetWithdrawConfig` (1) and `ConfidentialWithdrawFunds` (2), and fails the slot on any other instruction of the withdraw program, so an unknown burn is never skipped. The 0.1.0 indexer had no such list and skips discriminator 2, which is why it must be upgraded before the program. A `ConfidentialWithdrawFunds` row has `confidential = true`.
- **Custody.** Reconciliation counts a configured mint as public amount + decrypted pending + the available balance read from the escrow's AES copy and confirmed against the on-chain ciphertext. A copy that does not open while the credit counters show a deposit raced an apply is lagging, not a mismatch. A held mint (lagging, poisoned) is a dark tick like a mismatch, so three ticks in a row halt as an outage; a foreign-key mint is compared on its public balance instead. Startup refuses a poisoned mint. See [reconciliation_halt_runbook.md](runbooks/reconciliation_halt_runbook.md#confidential-custody).

Runbook: [confidential_transfers.md](runbooks/confidential_transfers.md).

## Operator Components

Processes pending deposits/withdrawals and executes transactions between Solana Mainnet and the Solana Private Channels payment channel.

### Three-Stage Pipeline

**Location**: [`indexer/src/operator/`](../indexer/src/operator/)

#### 1. Fetcher

Polls database for pending transactions with row-level locking to prevent duplicate processing. Uses PostgreSQL `SELECT FOR UPDATE SKIP LOCKED` to prevent duplicate processing.

**Location**: [`indexer/src/operator/fetcher.rs`](../indexer/src/operator/fetcher.rs)


#### 2. Processor

Validates transactions and builds Solana instructions that are managed by the Solana Private Channels instance's authorized operators/admins. The processor is responsible for two main tasks:
- Processing deposits (Mainnet → Solana Private Channels) - handles building a `MintTo` instruction for the user on the Solana Private Channels payment channel.
- Processing withdrawals (Solana Private Channels to Mainnet) - handles building a `ReleaseFunds` instruction for the user on Mainnet, which consumes that withdrawal's nonce in the escrow instance's withdrawal bitmap. Right before the send it checks the channel still holds the burn; a missing or failed burn parks the row (`burn_not_on_channel`).

**Location**: [`indexer/src/operator/processor.rs`](../indexer/src/operator/processor.rs)


#### 3. Sender

Submits transactions to the respective cluster with:
- Every transaction as v1 (up to 4,096 bytes and 64 accounts), signed per signer with `sign_message` and sent base64, with its compute-unit limit and a loaded-data limit stated in the message (64 MiB, the legacy default; 4 MB for confidential sends)
- Exponential backoff retry (configurable max attempts)
- Transaction confirmation polling
- Status updates to database (processing → completed/failed)
- Just-in-time mint initialization (if mint is not yet initialized on the Solana Private Channels payment channel, the Sender will include an `InitializeMint` instruction in the transaction prior to the `MintTo` instruction)
- Rotating the withdrawal bitmap on the Mainnet escrow instance. On a timer the sender compares the bitmap's generation against the lowest withdrawal nonce that still owes a release, and arms a `RotateBitmap` when that nonce belongs to a later generation. Driving it from state rather than from a particular withdrawal means the rotation still happens when the row on the boundary was quarantined or never written. The rotation carries the generation the arming read saw and is never re-bound at send time; one the chain has already moved past is disarmed and re-armed. Every generation read answers at or past the sender's floor (the endpoint's finalized tip, never below an earlier anchor, the slot an earlier read answered at, or the slot of a generation refusal it saw), so the sender's view of the generation never goes backwards. The tip comes from the same endpoint, so a node lagging evenly can still answer at its own old tip; that costs at most one refused send, and the refusal is then re-read at its own slot, where the answer is exact. Exactly one withdraw sender may run per escrow instance (the sender lock enforces this on one database); two senders on separate databases can still each rotate, which is unsupported.

Confidential releases, applies, AES repairs and rebalance requests all run in the withdraw sender, one at a time, so nothing else changes the escrow's available balance. The sender proves a release from an available balance it verified against an account read at confirmed commitment and at or past its own last landed transaction; it applies pending first when that balance is short, and every 60 s it only reads each configured escrow account, applying when the pending credit counter reaches half its cap or pending reaches 2^47 base units. After its own apply it repairs a stale AES copy when a deposit raced it. Releases go out as v1 transactions with the proofs inline. A release that cannot be sent parks with a label (`destination_not_ready`, `confidential_balance_low`, `public_balance_low`, `confidential_mint_not_configured`, `confidential_mint_poisoned`, `confidential_stale_proof`, `confidential_transient_failure`, `confidential_tx_too_large`, `confidential_escrow_account_not_ready`, `confidential_compute_exceeded`), kept in the row's `confidential_park_label`; every park after a send goes through the journal and finality gate. Each release is simulated at 1,400,000 compute units and no older than the sender's last landing slot, then sent with the units it used plus a fifth, with the same slot floor; one that runs out of compute on chain is resent once at the maximum. A refusal in the simulation on a row that never broadcast is refunded at once, and a simulation that cannot answer sends the row back to `Pending`. After a journaled attempt, an error before the next one goes out (a failed read, no verified balance, a blockhash, signing or simulation failure) keeps the row `processing` in the sender, retried with backoff and spending no budget, its lease refreshed at least once a minute and right before each retry so recovery leaves it alone; after 30 minutes it parks `confidential_transient_failure` through the gate. A public release whose public balance is short parks `escrow_drained` only when public plus verified confidential custody (public alone under a foreign key) is below the mint's liabilities, and `public_balance_low` otherwise, a custody that cannot be counted included; while another release of the mint was sent but is not yet recorded, or the confidential balance lags (`stale_aes`, `pending_too_large`), it waits in `Pending` with the backoff instead, for at most 30 minutes before it parks `public_balance_low`, counted on `private_channel_operator_public_withdrawals_waiting` with the oldest wait's age. A row with its own journal takes that wait only once every journaled signature has expired at confirmed commitment and none landed. A park label belongs to its park: leaving `manual_review` clears it and the row's wait. Background applies and repairs wait while the escrow account is frozen. The sender keeps the available balance each landed transaction left in `confidential_mint_state` and seeds its count from it at boot, together with its last landed apply from the apply journal; recovery and resync keep that table. See [confidential_transfers.md](runbooks/confidential_transfers.md).

**Location**: [`indexer/src/operator/sender/`](../indexer/src/operator/sender/)

### Additional Components

#### Reconciliation

Runs alongside the three-stage pipeline to detect and resolve discrepancies between on-chain state and the indexer database. Runtime reconciliation checks two per-mint invariants over finalized reads and fails closed on a proven insolvency: `channel_supply <= custody` beyond the in-flight envelope (over-issuance; the envelope is unsettled deposits only, and a withdrawal counts only when its channel slot is above the supply anchor and the escrow indexer saw its release land by the custody read, because its burn precedes its release), and ledger liabilities `<= custody` (a drain), where liabilities are all deposits minus the releases the escrow indexer observed, both at the custody slot once the indexer's checkpoint covers it. Either breach for three consecutive finalized ticks trips a durable DB halt flag that freezes both operators' fetchers (plus quarantine + forced-unhealthy + mandatory webhook); recovery is manual per [`docs/runbooks/reconciliation_halt_runbook.md`](runbooks/reconciliation_halt_runbook.md). A release discharges what the chain says it moved, capped at what its withdrawal row owed. A tick that cannot pin the ledger leaves the liability arm unarmed, which is counted, exported and alerted on rather than passing silently, and after six such ticks each further one counts as a missing input, so a lag of nine ticks (about 45 minutes at the default 5 minute interval) halts. Custody is read from the escrow instance's ATA for each known mint, so the read cannot be inflated by accounts others create for the escrow. The known mints are every `mints` row plus every mint with status history, deposit rows or a withdrawal whose release the escrow indexer observed, but no `mints` row (an indexer that started after the `AllowMint`; a withdrawal row alone is channel-side and anyone can burn a mint of their own, while `ReleaseFunds` checks the `AllowedMint`); such a mint takes its token program from its on-chain `AllowedMint`, and one whose `AllowedMint` cannot be read has no custody reading, so both invariants hold its breach streak for that tick rather than reset it, and the tick is dark. Channel supply only counts when the node's newest block is under 120 s old (and not stamped more than 120 s ahead) and the read answered at or after it; a read behind it is re-read up to three times (at most six per tick across all mints) before it counts as stale. Each mint's custody is compared with the ledger at the slot its custody read answered at, so custody read in batches need not share one slot, but every batch must answer at or after Solana's newest finalized block, which must itself be under 120 s old; batches send that block as `minContextSlot`, so a lagging backend's refusal is retried. A tick that cannot read a required input (mint set, custody, envelope, fresh supply, the escrow checkpoint, ledger rows, an unlisted mint's `AllowedMint`) is a dark tick; three in a row halt without quarantining withdrawals. That outage halt never replaces an insolvency halt, while a breach confirmed during it still quarantines and replaces it, and for an outage `/health` is only forced to 503 once the halt flag has been written, while a confirmed insolvency forces it whether or not the flag landed; an outage reason is replaced by the insolvency reason on an upgrade. The escrow operator also holds an in-memory solvency fence on its fetcher and pre-broadcast claim: it moves no value before the first clean reconciliation tick in the process that ran both invariants with the ledger pinned at the custody slot (while closed, the check is probed again every 15 s between configured ticks; a probe can open the fence but advances no streak, halts nothing and pages nothing), and a confirmed breach trips it before the flag write, so a failed write cannot leave that process minting, and a failed insolvency flag write is retried every 5 s between ticks, since the withdraw operator stops only on the flag; a tripped fence reopens only on restart. The third dark tick closes it before the outage flag write, so a failing outage write cannot leave that process minting either; the next clean tick reopens it. The withdraw operator reads only the flag and keeps releasing while that write fails. The halt is also enforced in the claim that precedes every mint and release broadcast (a refused row that never broadcast goes back to `pending` without spending a requeue attempt, as does one the solvency fence refuses before the claim; the fence is checked again after the claim write, and a row refused there keeps its persisted signature in `processing` for recovery), and a fetcher that cannot read the flag skips its poll. Reconciliation is a supervised task on the escrow operator, so if it dies the operator restarts. Startup runs the same supply invariant and the same custody-vs-ledger comparison before the pipeline boots; when its ledger checkpoint sits below the custody snapshot it re-reads the ledger with completed withdrawals counted as released, so indexer lag cannot fail a healthy boot and an unexplained shortfall still stops it. Startup holds both reads to the same freshness as runtime: custody must answer at or past the larger of Solana's newest recent finalized block and the committed escrow checkpoint (sent as `minContextSlot` and checked on the answer), and each supply read at or past the channel's newest recent block, anchored once per round with its own re-read budget. A stale custody read (`CustodyStale`), a sweep whose two calls never agreed on a slot (`CustodySlotUnsettled`), or a checkpoint that moved past the reading (`CustodyBehindLedger`), is read up to three times in all, 2 s apart, then the boot exits; a supply that stays stale counts as unread and ends in `SupplyInvariantUnverified`. `indexer -c <escrow indexer config> reconcile` runs that comparison once, read-only and under the shared live-state lock so a resync cannot delete the ledger mid-run, after waiting for the escrow checkpoint to cover the custody slot, so status never stands in for an observed release; it exits 0 on a pass, 1 on a shortfall or supply breach, 2 on an error or a confidential mint it could not judge (stale AES copy or poisoned) and 3 when the ledger never reaches the custody slot or a resync is rebuilding it.

**Location**: [`indexer/src/operator/reconciliation.rs`](../indexer/src/operator/reconciliation.rs), [`indexer/src/indexer/reconciliation.rs`](../indexer/src/indexer/reconciliation.rs)

#### DB Transaction Writer

Writes operator status updates one at a time and posts their alert webhooks from a separate bounded queue, so a slow endpoint never delays a write. Once the pipeline is running, `Failed` and `ManualReview` outcomes for a `processing` row are written by their producer as a CAS on that incarnation's `updated_at` and reach the writer as alert-only updates, so a late outcome cannot terminalize a row recovery has requeued. The writer still writes deposit `Completed`, `pending_remint` outcomes and boot repair itself, none of which can meet a second incarnation.

**Location**: [`indexer/src/operator/db_transaction_writer.rs`](../indexer/src/operator/db_transaction_writer.rs)

#### Program Type

The indexer uses a `ProgramType` enum (`Escrow` | `Withdraw`) to determine which pipeline branch runs. This is why two parallel instances are deployed: one watching the Escrow program on Mainnet, and one watching the Withdraw program on the Solana Private Channels payment channel.
