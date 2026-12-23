# Runbook - Reconciliation Halt

This runbook covers the **runtime reconciliation halt** in the escrow operator, and
the halt the escrow indexer sets when it refuses to start because a mint shows
[more withdrawn than deposited](#repair-a-ledger-with-more-withdrawn-than-deposited).
Unlike the alert-only behavior of the past, a **proven** insolvency now fails
closed: it sets a durable DB flag that freezes **both** operators' fetchers
(deposits and withdrawals), quarantines active withdrawals, forces both
operators' `/health` to 503, and posts a webhook.

A halt is deliberate: it trades liveness for integrity. It only fires when one of
two per-mint invariants (below) breaches for three consecutive finalized-read
ticks, so a transient (in-flight activity, a one-off bad RPC read) cannot trip it. Recovery
is **manual** - a human must confirm real backing before clearing the flag.

As with every runbook here, the recovery `UPDATE` statements are
**bookkeeping, not fund movement** - see
[`README.md`](README.md) § "Recovery SQL is bookkeeping; fund restoration is
human-in-the-loop".

---

## What the operator does automatically

Runtime reconciliation checks two invariants against **finalized** reads, per
mint, each with its own consecutive-tick counter:

> **Supply: channel `Mint.supply` (PrivateChannel) must not exceed escrow custody
> (Solana) beyond the in-flight envelope.**
>
> **Liability: escrow custody must cover the DB ledger's liabilities at the custody
> slot.**

On-chain supply is already net of burns (the program burns channel tokens at
withdrawal initiation, not at release), so the supply check does **not** trust
the DB ledger; it catches over-issuance. The in-flight envelope is the sum of
unsettled deposits (`pending`, `processing`, `parked`, `pending_remint`). Withdrawals
are not in it in any status: their burn is already in the supply reading, so an
unsettled one can never explain supply above custody, and counting it would hide a
real shortfall of that size. Its halt reason reads
`... custody <C> short of supply by <GAP>, envelope <E> (adjustment <A>) tolerance <T> ...`.

A snapshot can be older than a transfer that already settled: custody read below a
completed deposit's Solana slot, or supply read below a released withdrawal's burn.
So the allowance also counts settled deposits above the slot that mint's custody was read
at, and withdrawals whose release the escrow indexer saw land at or before that slot,
when their burn is above the channel block the supply reads were checked against,
whatever the row's status (a release can land before its row is `completed`); that
part is the adjustment `<A>`, exported per mint as
`private_channel_operator_reconciliation_envelope_adjustment_raw`. When the adjustment is
the only thing keeping a mint from breaching, the operator logs
`RECONCILIATION ALERT` and posts `{"alert": "envelope_adjustment_changed_verdict", ...}`
to the reconciliation webhook. Such a masked tick holds the mint's breach count rather
than resetting it, so a shortfall masked on some ticks still halts once it breaches on
three ticks that are not clean. One such page is expected under RPC lag; pages that keep
coming mean a lagging backend could be hiding a real shortfall of that size, so check
the custody RPC and the channel read node for lag.

The liability check catches a custody drain that the supply check cannot see
while unminted (`pending`, `failed`, `manual_review`) deposits pad the gap.
Liabilities are every deposit indexed at or below the custody slot, in any
status, minus every withdrawal whose `release_funds` the escrow indexer recorded
in `observed_releases` at or below that slot. A release discharges what it
actually moved, capped at what its row owed, so a payout smaller than its row
leaves the rest owed and one larger leaves the excess standing as a shortfall.
Before comparing, the operator waits (up to 30 s) for the escrow indexer's
committed checkpoint to reach the custody slot; if it does not, liabilities are
unknown for that tick and the counter holds. Its halt reason reads
`... custody <C> short of ledger liabilities <L> by <GAP>, tolerance <T> at slot <S> ...`.
Liabilities above the largest balance an account can hold (2^64 - 1 base units) are always a
shortfall, whatever the tolerance. The reason then has the real figures, while `db_balance`
in the webhook stops at that limit.

A tick that cannot pin the ledger leaves the liability check unarmed, so
`private_channel_operator_reconciliation_liability_dark_ticks` counts how many
consecutive ticks it has been off (0 when armed) and every third dark tick logs
`reconciliation_alert` and posts a webhook. An indefinitely frozen escrow
checkpoint keeps that firing rather than going quiet. After six such ticks, each
further lagging tick counts as a dark tick, so a lag of nine ticks (about 45
minutes at the default 5 minute interval) ends in the inputs-dark halt below. A shortfall too small to
halt is still exported per mint as
`private_channel_operator_reconciliation_liability_shortfall_raw`, because that
is the state that refuses the next boot.

The DB also supplies the mint universe and the in-flight envelope. The universe is
every `mints` row (so a blocked or not-held mint is still checked) plus every mint
that has `mint_status_history` or deposit rows but no `mints` row. That happens when
the indexer started after the mint's `AllowMint`: a later `BlockMint` writes only
history. Such an unlisted mint takes its token program from its on-chain
`AllowedMint` account, read by address. Withdrawal rows join this set only once the
escrow indexer has observed their release, because `ReleaseFunds` checks the
`AllowedMint` while a burn on the channel can name any mint. If that account is
absent or unreadable the
mint gets no verdict from either check for the tick (its custody was never read),
both checks hold its breach streak rather than reset it, and the tick counts as dark. The tick logs `Mints with history or deposits but no mints row`
with their count, naming any it could not resolve; resyncing the escrow indexer from the `AllowMint` slot restores the
rows. Custody is read from
the escrow instance's associated token account (ATA) for each of those mints,
using the mint's recorded token program. The escrow program only deposits into
and releases from that ATA, so it is the whole backing; tokens sent to any other
account the escrow happens to own are not custody. Custody, channel
supply and the envelope are all read before the checkpoint wait, so the supply
invariant compares one instant.

Channel supply is only used when it is fresh. Each tick first finds the channel's
newest block and requires its block time to be under 120 s old, then accepts a
supply read only if it was answered at or after that block. A read that answers
behind is re-read up to three times with a short backoff, so a backend a few
slots behind the others does not darken the tick. One tick spends at most six
re-reads across all mints, so many stale mints still go dark within seconds. A channel node that is frozen
or a read replica that stays behind therefore gives no supply reading for that
tick instead of an old one. Custody reads send Solana's newest block as
`minContextSlot`, so a lagging Solana backend refuses and the read is retried
rather than failed. This needs the
channel write node's clock and the operator's clock to agree to well within
120 s (run NTP on both). Both checks use the same small bps cushion of
custody; startup uses the larger of `mismatch_threshold_raw` and the same bps
cushion, defaulting to 0 so a boot tolerates nothing it is not configured to.

When either check breaches for three consecutive ticks, the operator **halts**:

1. Trips its in-process solvency fence (below), so this process moves nothing
   more even if the next step fails.
2. Forces its `/health` to 503 (pages orchestration) before any database write,
   so a flag write stuck behind a lock cannot keep the service green: the breach
   is proven either way.
3. Sets the durable `reconciliation_halt` flag (reason recorded). A failed write
   is retried every 5 s while this process runs. A restart drops the retry: the
   restarted escrow operator boots with its fence closed, re-confirms the breach
   over three new ticks and writes the flag again. A restarted escrow indexer
   refuses to boot on the shortfall. While the flag is unset the withdraw operator
   keeps releasing: stop it by hand.
4. Quarantines every active (`pending`/`processing`/`parked`) withdrawal to
   `manual_review`.
5. Posts the halt webhook. The Grafana `solvency fence tripped` alert also fires
   on the confirmed breach, together with the halt.

### Solvency fence (escrow operator)

Besides the durable flag, the escrow operator holds an in-memory solvency fence
that its fetcher and its pre-broadcast claim both check. It starts **closed** at
every boot and opens only after a reconciliation tick that read every required
input, ran both checks with the ledger pinned at the custody slot, found no breach
even suspected, and saw no halt flag. A tick whose liability check could not run
(no escrow indexer checkpoint, or one behind the custody slot) is not proof and
leaves the fence closed: a drained pending deposit passes the supply check alone.
Until it opens no deposit is fetched or minted. The first tick runs at startup, and
while the fence is closed the check is probed again every 15 s between the
configured ticks, so a healthy boot waits seconds (up to about 30 s per tick while
the escrow indexer's checkpoint lags the custody slot) and one failed first tick
costs a probe, not a whole interval. A probe can open the fence but counts for
nothing else: it never advances a breach or dark streak, never halts and pages no
reconciliation alert (an orphan-deposit webhook can still post), and it is skipped
whenever one more tick could cross a threshold, so every halt and reconciliation
alert still comes from a tick on the configured cadence.
A confirmed breach **trips** the fence before the flag write is attempted,
so a failing write cannot leave this process minting; a tripped fence never
reopens until the process restarts. The third dark tick in a row (see
Inputs-dark halt) **closes** an open fence before the outage flag write is
attempted; a closed fence is the boot state again, so the next clean tick reopens
it. While inputs are dark for three ticks no probe runs, so after the inputs
return the fence waits for the next configured tick, at most one interval. A builder refused by the fence is counted as
`private_channel_operator_transaction_errors_total{error_reason="solvency_fence_closed"}`
and its row goes back to `pending` without using a requeue attempt. The fence is
checked once more after the claim write, so a trip that lands mid-claim still
stops the send; that row keeps its persisted, never-broadcast signature in
`processing` and recovery settles it. The state is
exported as `private_channel_operator_solvency_fence_state` (0 closed, 1 open,
2 tripped). A closed fence counts as progress for `/health` for the first three
ticks only; after that, with deposits waiting, `/health` reports the stall. While an
outage flag write keeps failing `/health` stays green until the closed fence has
outlived those three ticks with a backlog. The
withdraw operator runs no reconciliation, so its fence is always open and the
durable flag stays its only gate; while an insolvency write keeps failing it keeps
releasing, so treat a confirmed-breach page with the flag still unset as urgent and
stop the withdraw process by hand; a withdraw-side fence fed by the escrow operator's
health is a tracked follow-up.

### Inputs-dark halt

The checks are only as good as their inputs. A tick that cannot read a required
input (the DB mint set, custody, the in-flight envelope, a fresh channel supply
for any mint, the escrow checkpoint, the ledger rows, or the `AllowedMint` of a mint
with no `mints` row), that finds a mint with more withdrawn than deposited in a ledger
that covers the custody slot, or that finds a mint added since it read custody (the next
tick covers it), counts as a dark tick, exported as
`private_channel_operator_reconciliation_input_dark_ticks`. Three dark ticks in
a row (about 10 minutes at the default 5 minute interval) halt with the reason
`reconciliation halt: required inputs unavailable for <N> consecutive ticks (last: <reason>)`.
Any tick that reads everything resets the count, with one exception: once a tick finds
more withdrawn than deposited, lagging ticks leave the count as it is until a tick with a
caught-up ledger finds no such mint. A lagging escrow checkpoint
stays on the liability-dark alert described above for its first six ticks;
every lagging tick after that is a dark tick. A checkpoint that cannot be read
at all during the wait is a dark tick.

This halt sets the flag, forces `/health` to 503 once the flag has been written, and
posts a webhook with `halt_reason` and `dark_ticks`, but it does **not** quarantine
withdrawals: nothing is proven wrong, and the flag alone already blocks every send. Typical causes are
a Solana RPC or DB outage, a channel node that is down, frozen or more than 120 s
behind, more than 120 s of clock skew either way between the channel write node
and the operator, an unreadable `mints` row, or an escrow indexer stalled or
still backfilling for nine ticks (about 45 minutes at the default 5 minute
interval). Restore the input first. If the halt reason or the operator log names a
negative total (`ledger withdrawals exceed deposits`), use the
[repair steps](#repair-a-ledger-with-more-withdrawn-than-deposited) instead, unless the
mint is `poisoned`: its undecrypted deposits are stored as 0, so follow its entry in
[Confidential custody](#confidential-custody) first. Clearing
the flag while the input is still unreadable halts again on the next tick. If the
flag write itself fails, the operator retries it within the tick and again on
later ticks until it lands. The escrow operator closes its solvency fence before
the first write attempt, so a failing write cannot leave it minting; the withdraw
operator reads only the flag, so it keeps releasing until the write lands. `/health` is only forced to 503 once the flag has
landed, because that latch lasts until a restart; until then the webhook, the
`input_dark_ticks` gauge and its alert are what page. An outage reason on
`/health` is replaced by the insolvency reason if a breach later upgrades the
halt, so `/health` never shows an outage while an insolvency is in force. The halt webhook fires once
per incident, not on every retry: once for the outage, and once for each mint
whose breach confirms while the flag write is still failing.

An inputs-dark halt never replaces an insolvency halt: if the flag already holds
an insolvency, it is left as it is, reason included. The other way round, a
breach that confirms while an inputs-dark halt holds still trips as an
insolvency: it replaces the reason, quarantines active withdrawals and posts the
insolvency webhook. Before clearing an inputs-dark halt, check that no breach is
building: look for `halt pending confirmation` warnings and a nonzero
`private_channel_operator_reconciliation_liability_shortfall_raw`. A breach still
counting toward its third tick has not quarantined anything yet, so clearing the
flag then would let withdrawals of that mint go out.

When there are more than 100 mints, custody is read in batches of 100 that can
answer at different slots. Each mint is compared with the ledger at the slot its
own batch answered at, and a liability halt reason names that slot. Custody is
held to the same freshness rule as channel supply: each tick finds Solana's
newest finalized block, requires it to be under 120 s old, and a custody batch
answered below it is a failed custody read, so a lagging RPC backend makes the
tick dark instead of checking an old balance.

### Confidential custody

An escrow ATA configured for confidential transfers holds part of its custody
encrypted. Reconciliation reads it from one raw (base64) account read, the same
bytes on every path (startup sweep, runtime read, manual `reconcile`), using
`ESCROW_CONFIDENTIAL_KEYS`:

- **pending**: `pending_balance_lo` and `pending_balance_hi` are decrypted directly
  (hi with a 32-bit search, then a bounded 40-bit one).
- **available**: the AES copy (`decryptable_available_balance`) is decrypted to x,
  and x is accepted only if the ElGamal `available_balance` opens to it.
- **custody** = public `amount` + pending + x. No event history is involved.

When x does not open, the credit counters decide. Token-2022 records the counter
the last apply expected and the one it actually applied. If they differ, a deposit
raced that apply and the AES copy is known stale: the gap between the ciphertext and
x (either sign) is decrypted with the bounded search and available is x + gap, so
custody is still exact; the sender repairs the copy within seconds. Only a gap that
does not decrypt holds the mint as `stale_aes`. If the counters match, the account
and the copy really disagree.

Each tick ends every configured mint in one of these states. A mint that is not
counted is left out of both invariants and keeps its breach streaks; it is never
read as zero custody.

| State | Metric | Counted as dark | What it means |
|---|---|---|---|
| counted | none | no | custody = public + pending + verified available |
| stale_aes | `private_channel_reconciliation_confidential_lagging{reason="stale_aes"}` = 1 | yes | AES copy stale after a deposit raced an apply and its gap to the ciphertext does not decrypt; the sender repairs it |
| pending_too_large | `..._lagging{reason="pending_too_large"}` = 1 | yes | unapplied pending is past the bounded search; the sender's next apply clears it |
| poisoned | `..._lagging{reason="poisoned"}` = 1 | yes | a confidential deposit could not be decrypted |
| key_mismatch | `..._lagging{reason="key_mismatch"}` = 1 | no | the account's ElGamal key is not ours; still compared on its public balance |
| mismatch | `private_channel_reconciliation_confidential_mismatch{mint}` = 1 | yes | AES copy does not open with matching counters, pending lo does not decrypt, the total overflows, or no key is loaded |

Every held state also exports
`private_channel_reconciliation_confidential_hold_age_seconds{mint,reason}`.

A mismatch, `stale_aes`, `pending_too_large` and `poisoned` are each an
[inputs-dark](#inputs-dark-halt) tick with the reason
`confidential custody not proven for ...` naming the mint and its state; three in a
row halt as an outage, and on the third the escrow operator's solvency fence closes.
The mint's custody is unknown while it is held, so the fence cannot open on it. A
racing deposit clears in seconds, well inside one tick, so ordinary lag never halts.
A `key_mismatch` mint is the exception: no confidential deposit is ever credited under
a foreign key, so its custody is its public balance and it is compared, and can halt,
like any mint. Startup and manual runs leave a held mint out of the comparison (a
`key_mismatch` mint is compared on its public balance and not reported as held) and
stop on a mismatch. Startup also refuses to boot on a `poisoned` mint, after the
comparison, with `ConfidentialCustodyHeld`; a `stale_aes` or `pending_too_large` mint
only warns there, because clearing it can need the deposits the live indexer has yet
to index, unless the ledger shows it with
[more withdrawn than deposited](#repair-a-ledger-with-more-withdrawn-than-deposited),
which needs no custody to prove: startup and manual runs then refuse. A manual
`indexer reconcile` exits non-zero naming every held mint and its reason.

Deposits that could not be decrypted (each poisons its mint):

```sql
-- drill: poisoned_rows
SELECT mint, signature, slot FROM transactions
WHERE confidential_undecrypted
ORDER BY mint, slot, signature;
```

How each state ends. None of them is resolved by reconciliation itself.

- **stale_aes**: should clear within seconds once the sender's repair lands. If it
  lasts, check `operator-private-channel` (the withdraw operator, whose sender runs every
  apply and repair) is running and not insolvency-halted, and look for
  `private_channel_operator_confidential_aes_repair_deferred{mint}`; any later apply, release or
  `MoveToPublic` also rewrites the copy. The sender keeps applying and repairing under
  an outage halt, so a hold that raised one clears itself; then clear the flag as for
  any outage. A hold that lasts three ticks means the sender cannot touch the mint:
  its withdrawals are blocked (unblock it), or its escrow account is frozen (thaw it).
- **pending_too_large**: the sender applies pending once it reaches 2^47 base
  units, also under an outage halt. If it lasts, check `operator-private-channel` is
  running and not insolvency-halted. A hold that lasts three ticks means the mint's
  withdrawals are blocked (unblock it), its escrow account is frozen (thaw it), or the
  escrow indexer has not yet indexed the deposits the sender needs to open the pending
  balance (let it catch up). Once the hold clears, clear the outage flag.
- **poisoned**: the key that encrypted these rows is not the loaded one. The mint
  halts as an outage on the third tick, and the escrow indexer refuses to boot on it.
  Set `ESCROW_CONFIDENTIAL_KEYS` to the instance's keys, stop every indexer and operator
  on the database and run `indexer confidential-recover --mint <mint>`. Before restarting,
  run the `overdrawn_mints` query in
  [UPGRADING.md](../../UPGRADING.md#mints-with-more-withdrawn-than-deposited). If it still
  lists the mint, deposit rows are missing too: use the
  [repair steps](#repair-a-ledger-with-more-withdrawn-than-deposited), and start the escrow
  indexer and escrow operator again once step 1 there has set the halt. The indexer will
  likely refuse to start over the negative total; step 1 says how to read its message.
  If the query does not list the mint, restart and clear the halt flag. The mint is counted
  again once no deposit is flagged `confidential_undecrypted`.
- **key_mismatch**: the escrow account was configured with another key. Load the
  right key; if it is lost the confidential custody of this mint is stuck for good,
  so escalate. Its public side stays reconciled meanwhile. If confidential deposits of
  this mint were ever credited under an earlier key, its liabilities exceed the public
  balance and the mint halts: that needs the earlier key back.
- **mismatch**: read the reason the operator logged. If no key was loaded, load it
  and restart the escrow operator. Otherwise the account disagrees with its own AES
  copy while no race is recorded: do not clear the resulting halt until it is
  explained.

### Where the halt is enforced

The halt flag is read at the top of the shared fetcher loop, so it freezes
**both** the escrow and withdraw operators, and it **survives restarts** - both
re-read it at first poll and stay frozen until it is cleared. The escrow
operator's fetcher also waits on its solvency fence (above). A fetcher that
cannot read the flag skips the poll too, counted as
`private_channel_operator_transaction_errors_total{error_reason="halt_read_error"}`.

The flag is also checked in the same database statement that claims a row right
before its mint or release is broadcast, so work already in the pipeline when the
halt lands is not sent either. Such a claim is counted as
`error_reason="halted_before_broadcast"`. A deposit or withdrawal stopped this way
that never broadcast is put back to `pending` right away, without using a requeue
attempt, and goes out once the flag is cleared. One with an earlier broadcast
attempt stays `processing` for the recovery worker to check on chain. A claim whose
statement ran before the halt committed is still sent; each later attempt is refused.

Remints are not gated by the halt. A remint only returns tokens that were burned
for a withdrawal whose release is proven not to have happened, so it cannot push
supply above custody.

## Symptom

- Deposits stop minting and withdrawals stop releasing across both operators.
  Remints of failed withdrawals continue.
- Both operators' `/health` return 503 with `"reason":"forced"` (the withdraw
  operator's fetcher latches it on reading the flag).
- Logs carry `RECONCILIATION HALT tripped; freezing both pipelines` with the
  reason: `short of supply by` (supply check) or `short of ledger liabilities`
  (liability check), plus the mint, gap, tolerance and tick count.
- Active withdrawals are in `manual_review`.

## Detection

Inspect the flag directly:

```sql
SELECT halted, reason, halted_at FROM reconciliation_halt WHERE id = TRUE;
```

A `halted = TRUE` row is an active halt. `reason` carries the offending mint,
which check tripped, and the exact custody / gap / envelope or liabilities /
tolerance numbers.

### A halt set by an unfinished resync

If `reason` reads `unfinished <program> resync: rerun resync for <program>; do not
clear this halt by hand`, this is **not** an insolvency halt. A resync deleted that
program's rows and died before rebuilding them; it sets this halt in the same
transaction as its `resync_state` marker so that operators built before the marker
also stop value work against the half-built rows. No webhook fires and no rows are
quarantined.

**Do not clear it by hand.** Re-run `resync` for the named program until it
completes: the rerun recognises its own halt next to its own marker, rebuilds, and
clears both in one transaction on the lock session. Clearing it early lets an
operator mint or release against rows that are not rebuilt yet. See Symptom 4 of
[`live_state_lock_runbook.md`](live_state_lock_runbook.md). If the reason has since
been replaced by an insolvency reason, work that halt as below first; the resync
refuses under any halt that is not its own.

## Investigate before clearing

Do **not** clear the flag until you have confirmed real backing. For the mint in
the halt reason:

1. **On-chain Solana custody.** Read the balance of the escrow instance's ATA
   for the mint (derived from the escrow PDA, the mint and its token program), at
   `finalized`. This is authoritative custody. Other token accounts the escrow PDA
   owns (`getTokenAccountsByOwner`) are not custody: the program never moves them. See [`_verify_onchain_release.md`](_verify_onchain_release.md).
2. **On-chain PrivateChannel supply.** Read the channel mint's `Mint.supply`
   (`getAccountInfo` on the mint, decode the Token-2022 Mint; an account there owned by
   no token program means nothing was minted, supply 0). This is the total minted,
   already net of burns. `supply - custody` is the halt gap.
3. **In-flight envelope.** Confirm the gap is not merely un-settled work:

   ```sql
   SELECT mint, COALESCE(SUM(amount),0) AS in_flight
   FROM transactions
   WHERE mint = '<MINT>'
     AND transaction_type = 'deposit'
     AND status IN ('pending','processing','parked','pending_remint')
   GROUP BY mint;
   ```

   Unsettled withdrawals do not belong here: their burn is already in the supply.

4. **DB ledger liabilities.** The basis of a liability halt, and context for a
   supply halt (e.g. no deposits justify the minted amount). Use the slot from
   the halt reason for `<SLOT>`:

   ```sql
   SELECT
     SUM(CASE WHEN t.transaction_type='deposit' AND t.slot <= <SLOT>
              THEN t.amount ELSE 0 END) AS deposits,
     SUM(CASE WHEN t.transaction_type='withdrawal' AND r.withdrawal_nonce IS NOT NULL
              THEN LEAST(COALESCE(r.amount, t.amount), t.amount) ELSE 0 END) AS released
   FROM transactions t
   LEFT JOIN observed_releases r
     ON r.withdrawal_nonce = t.withdrawal_nonce AND r.slot <= <SLOT>
   WHERE t.mint = '<MINT>';
   ```

   A boot refuses on the same comparison. When the escrow indexer's checkpoint is
   below the custody snapshot, that boot-time read also counts a `completed`
   withdrawal as released, since the operator writes that status only after the
   release confirms. A refusal there is a shortfall neither the chain nor the
   operator's own records explain.

   A boot also refuses when it cannot read custody fresh, before any comparison:

   - `CustodyStale` (`custody could not be read fresh: <cause>`): every custody
     read must answer at or past the larger of Solana's newest finalized block and the
     committed escrow checkpoint, and that block must be under 120 s old. A refusal
     (-32016), an older answer or an old newest block is read up to three times in
     all, 2 s apart, about 10 s in all, then the indexer exits for the supervisor to restart.
     Fix the Solana RPC (lag, a backend replaying a snapshot, host clock). A
     checkpoint above the node's tip (a DB restored from another cluster, or a
     cluster reset) fails every restart by design: confirm the database belongs to
     this cluster before anything else.
   - `CustodyBehindLedger` with backfill off: the checkpoint is read again right
     after custody, and a ledger that moved past the reading is refused and retried
     the same way.
   - `SupplyInvariantUnverified` also covers a channel whose newest block is over
     120 s old, or whose supply stays behind that block after re-reads: check the
     channel RPC as well as the gateway.

   For a liability halt, custody below `deposits - released` means tokens left
   escrow without a recorded release. Only `ReleaseFunds` is indexed as an
   outflow, so check the escrow token accounts' history for other movements: a
   permanent-delegate transfer (the mint's `AllowedMint` extensions name a permanent delegate) or a Token-2022
   fee effect is a real custody loss to the escrow even if the issuer calls it
   legitimate, and must be resolved before clearing. A liability gap that
   disappears once the escrow indexer catches up was lag, not a drain.

If `supply > custody` persists beyond the in-flight envelope once the in-flight
work settles, this is a **real** solvency incident (operator-key over-issuance or
a custody shortfall). Escalate per [`_escalation.md`](_escalation.md); rotate the
operator/admin key if over-issuance is suspected, and do **not** resume the
pipelines.

Rotating the channel admin means replacing the old key with the new one in
`PRIVATE_CHANNEL_ADMIN_KEYS` first, then migrating every receipt mint's mint and
freeze authority to the new key with SPL `SetAuthority`, co-signed by the new
admin as fee payer. Never migrate while the old key is still listed: until it is
removed, it can mint and withdraw alone. The old key stays the on-chain
`mint_authority` until you migrate, so deposits fail with `OwnerMismatch` (see
[`deposit_failed.md`](deposit_failed.md)). This is separate
from the escrow `Instance.admin`, which `SetNewAdmin` rotates on its own. Resync
reads each receipt mint's own history as well as the new admin's, so deposits
the old key minted before the rotation stay terminal.

The old key also stays each mint's withdraw-fee treasury, exempt from the fee
and minimum, until a deposit of that mint rewrites it. Sweep its collected fees
before rotating: once the treasury switches they are an ordinary balance, and
anything below the minimum plus the fee is stuck. The sweep and `SetAuthority` can
run under the halt, but the deposit that rewrites the treasury cannot mint until the
flag is cleared. After [Recover](#recover-only-after-backing-is-confirmed), make a
small deposit per allowed mint, and check that each mint's
[`WithdrawConfig.treasury`](../WITHDRAW_PROGRAM.md#withdrawconfig) names the new
key before treating the rotation as complete. If the old key was compromised,
block withdrawals per mint until then.

## Recover (only after backing is confirmed)

If the halt reason or the operator log names a negative total, use the
[repair steps](#repair-a-ledger-with-more-withdrawn-than-deposited) instead, unless the
mint is `poisoned`: then follow its entry in [Confidential custody](#confidential-custody)
first.

Once you have verified that custody genuinely backs the minted supply (e.g. the
gap was a transient the reads have since settled, or the discrepancy has been
reconciled on-chain), clear the flag. Never do this for a halt whose reason names an
unfinished resync (see above):

```sql
UPDATE reconciliation_halt SET halted = FALSE, halted_at = NOW() WHERE id = TRUE;
```

The withdraw operator's fetcher resumes on its next poll, but its `/health`
latch stays 503 until it restarts: restart it (or let the supervisor cycle it).
The escrow operator resumes on its next poll if its fence is open, and on its
next clean reconciliation tick if its fence is still closed (it booted under the
halt, or saw dark inputs). If its fence tripped in process (it confirmed the breach
itself) it must be restarted.
Its forced-unhealthy latch is in-memory too, so restart it (or let the
supervisor cycle it) to clear the 503 once the flag is down; a restart also
starts a closed fence, which opens after one clean tick. Re-queue any rows
left in `manual_review` per the relevant per-row runbook
([`withdrawal_manual_review.md`](withdrawal_manual_review.md)) after confirming
each is safe.

## Repair a ledger with more withdrawn than deposited

A mint whose released withdrawals exceed its deposits (a **negative total**) is missing
deposit rows, so what the escrow owes is unknown and a drain of that mint would go
unseen. It shows up in three places:

- **The escrow operator** counts each check as a dark tick and halts on the third. The
  reason reads `ledger withdrawals exceed deposits for <mint> (net <amount>)`.
- **The escrow indexer** refuses to start and sets the halt itself, so a later start that
  passes does not hide it. The operator finds that halt already set and does not send its
  usual halt webhook. Both operators' `/health` turn 503 instead, which fires the
  `service down (health probe failed)` alert.
- **`indexer reconcile`** exits 1 and sets no halt.

The refusal reads `the ledger shows more withdrawn than deposited for <mints>`, then
`not checked:` with the confidential mints it could not judge and `short of custody:` with
the mints whose custody is below what the ledger owes. The repair rebuilds the escrow rows
from the chain. Follow every step in order.

**Exception: a restored database with backfill off.** The escrow indexer can refuse with no
rows missing: it counts withdrawals completed since the restore, but not yet the deposits
above its checkpoint. Its log then also says `Ledger is behind the custody snapshot`. Start it
once with `indexer.backfill.enabled = true`. If it logs `Reconciliation passed` and no warning
names a negative mint, custody matches the ledger exactly, so no deposits are missing: clear
the halt with the SQL in [Recover](#recover-only-after-backing-is-confirmed) and restart both
operators. Otherwise follow the steps below. Backfill cannot restore rows missing below the
checkpoint, and a start that passes without them warns that the escrow holds more than the
database expects.

### 1. Set a halt, then rule out a drain

If no halt is set, set one now, with the mint and amount in the reason. It leaves an
insolvency halt in place:

```sql
-- drill: set_outage_halt
INSERT INTO reconciliation_halt (id, halted, reason, halted_at, insolvency)
VALUES (TRUE, TRUE, :reason, NOW(), FALSE)
ON CONFLICT (id) DO UPDATE
   SET halted = TRUE, reason = EXCLUDED.reason, halted_at = NOW(), insolvency = FALSE
 WHERE NOT (reconciliation_halt.halted AND reconciliation_halt.insolvency);
```

Apart from that exception, do the full repair even if a later start or `reconcile` passes:
new deposits can hide the negative total without restoring the missing rows.

This check is approximate, since services are still running. Compare custody with supply
for each negative mint, as in
[Investigate before clearing](#investigate-before-clearing). If supply is clearly higher,
stop both operators, leave the halt set and [escalate](_escalation.md).

For confidential mints, run `indexer -c <escrow indexer config> reconcile` while the escrow
indexer is running and caught up. Read the message, not just the exit code:

| Result | What to do |
|---|---|
| Pass (0) | The supply check passed: continue. A version before this check ignores negative totals, so this is its normal result. |
| Negative total (1) | The supply check passed for every mint not listed as not checked. If it lists a shortfall, stop both operators, leave the halt set and escalate. If it lists a mint not checked, escalate. Otherwise continue. |
| Supply breach, shortfall or a total above the u64 limit (1) | Stop both operators, leave the halt set and escalate. |
| Mint reported as held (2) | It was not checked: escalate. |
| Any other error (2) | It could not finish: fix the cause and rerun, or escalate. |
| No answer (3) | If it names a resync, follow [`live_state_lock_runbook.md`](live_state_lock_runbook.md). Otherwise let the indexer catch up and rerun. |

If the escrow indexer refused to start over a negative total, read its message the same way,
but act on a shortfall only if it is listed on two starts in a row: one start can list a
shortfall that clears once the indexer catches up. Read the error it exited with, not the
halt reason: the halt is set before the supply check runs, so it does not show that the
check passed.

Last, check that the resync in step 7 can run. It needs the channel's whole history:

```bash
docker exec private-channel-gateway sh -c 'curl -s "http://localhost:${GATEWAY_INTERNAL_PORT:-8904}" -H "content-type: application/json" -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getFirstAvailableBlock\"}"'
```

If the result is not `0`, the channel was truncated and the resync will refuse: keep the halt
set and [escalate](_escalation.md).

### 2. Settle deposits

Leave the halt set. Let the escrow operator finish in-flight deposits, then resolve
`manual_review` and `failed` deposits by hand with
[`deposit_manual_review.md`](deposit_manual_review.md) and
[`deposit_failed.md`](deposit_failed.md).

### 3. Stop the workers

Stop all indexers, operators and the streamer. Keep the write node, read node and gateway
running.

### 4. Save what the resync deletes

Save the escrow checkpoint:

```sql
SELECT last_committed_slot FROM indexer_state WHERE program_type = 'escrow';
```

Save two lists, keyed by `signature`, `instruction_index` and `inner_index`, because the
resync gives rows new ids:

- **Do not mint**, from the database and the incident tickets: every deposit that was
  refunded, is due a refund, was deleted on purpose or must never be minted.
- **Pending**: every deposit that is `pending` now.

```sql
SELECT signature, instruction_index, inner_index, mint, amount, slot
  FROM transactions
 WHERE transaction_type = 'deposit' AND status = 'pending'
 ORDER BY slot;
```

### 5. Clear saved signatures

The resync refuses while a `pending` deposit still has a saved mint signature:

```sql
SELECT t.id, p.signature, p.last_valid_block_height, p.blockhash_slot
  FROM transactions t
  JOIN pending_release_signatures p ON p.transaction_id = t.id
 WHERE t.transaction_type = 'deposit' AND t.status = 'pending'
 ORDER BY t.id;
```

For each deposit, run [`_verify_onchain_mint.md`](_verify_onchain_mint.md), then ask the
channel about its signatures from the gateway container, since the operators are stopped:

```bash
docker exec private-channel-gateway sh -c 'curl -s "http://localhost:${GATEWAY_INTERNAL_PORT:-8904}" -H "content-type: application/json" -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getSignatureStatusSnapshot\",\"params\":[[\"<sig1>\",\"<sig2>\"]]}"'
```

- **Landed:** mark the deposit `completed` with the SQL in
  [`deposit_failed.md`](deposit_failed.md).
- **Not landed and every signature dead**, as defined under **Dead** in
  [`withdrawal_manual_review.md`](withdrawal_manual_review.md): delete its
  `pending_release_signatures` rows, never the deposit.
- **Anything else:** [escalate](_escalation.md). That includes a channel whose history is
  pruned below the signature.

### 6. Check for a drain again, then clear the halt

With everything stopped, each non-confidential negative mint must satisfy:

`custody >= supply + deposits not yet minted + withdrawals burned but not released or reminted`

"Deposits not yet minted" includes `failed` deposits still waiting for a refund. Leave out
only those already refunded from escrow.

Confidential mints cannot be checked while everything is stopped, and lost rows can hide a
small drain. The escrow indexer's startup check in step 9 covers both before the operators
start.

If it fails, keep the halt and [escalate](_escalation.md). If it holds, clear the halt with
the SQL in [Recover](#recover-only-after-backing-is-confirmed), but only if
`insolvency = FALSE` and the negative total explains it. The reason may name a lagging
checkpoint instead.

### 7. Resync the escrow

Resync from the slot where the instance was created, with a Solana RPC that serves blocks
that old and the gateway's internal port as the channel RPC:

```bash
private-channel-indexer -c <escrow indexer config> resync \
  --genesis-slot <instance creation slot> \
  --channel-rpc-url http://gateway:8904 \
  --destroy-existing-data
```

It reads every slot at least twice, so plan long downtime, and make sure `max_gap_slots`
covers it on both indexers.

### 8. Block deposits that must not mint

For each deposit on the **do not mint** list:

```sql
-- drill: block_deposit
UPDATE transactions
   SET status = 'failed', updated_at = NOW()
 WHERE transaction_type = 'deposit'
   AND status = 'pending'
   AND signature = :signature
   AND instruction_index = :instruction_index
   AND inner_index IS NOT DISTINCT FROM :inner_index;
```

- One row changed: done.
- No row changed: look the deposit up by the same three values.
  - No row, and it was deleted on purpose: record it.
  - No row for any other deposit: stop, and check the key and the resync start slot.
  - `completed`: it was already minted. Stop any unpaid refund and
    [escalate](_escalation.md).
  - Any other status: escalate.

Then check every `pending` deposit at or below the saved checkpoint that is not on the
**pending** list. If it was refunded or is due a refund, mark it `failed` the same way.

### 9. Restart in order

If any start refuses over a negative total, go to step 10, even if a later start passes.

1. The escrow indexer, until its startup check passes.
2. The withdraw operator, until it logs `Withdrawal bitmap verification passed`.
3. The withdraw indexer, the escrow operator, then the streamer.

### 10. If something fails

- **Resync refuses over unsettled deposits:** set the halt again, start only the escrow
  operator and return to step 2.
- **Resync dies partway:** rerun it with the same arguments until it completes. Never clear
  the halt it set.
- **Any other refusal, a negative total or a shortfall:** set the halt again, keep the
  operators stopped and [escalate](_escalation.md). For a shortfall, say whether it equals
  the refunds paid from escrow, since the ledger still counts those as owed. It can also
  mean withdrawal rows were lost, which an escrow resync cannot restore.

## Repair a negative checkpoint or fence slot

No service writes a negative slot to `indexer_state`, so one means the row was edited by
hand or damaged. The read fails, because taken as a slot it would count every block as
already indexed:

`indexer_state.<column> for <program> is negative (<value>)`

- **On the `withdraw` row:** the withdraw indexer and both operators refuse to start.
- **On the `escrow` row:** the escrow indexer refuses to start, deposits wait, withdrawals
  and refunds fail until they park in `manual_review`, and the escrow operator sets an
  [inputs-dark halt](#inputs-dark-halt).

### 1. Stop both indexers and find the cause

If the negative slot is on the `escrow` row, stop the withdraw operator too, so no more
withdrawals or refunds park.

If the database was restored, or rows were deleted or edited, transaction rows may be
missing and the steps below are not enough:

- **Escrow:** use the [repair above](#repair-a-ledger-with-more-withdrawn-than-deposited).
  In its step 4, save the slot from the log line in step 2 below, not the negative one,
  because its step 8 checks deposits up to that slot.
- **Withdraw:** [escalate](_escalation.md).

### 2. Negative checkpoint

Find the last slot the indexer saved:

```bash
docker logs private-channel-indexer-solana 2>&1 | grep 'Checkpoint updated: Escrow' | tail -1
docker logs private-channel-indexer-private-channel 2>&1 | grep 'Checkpoint updated: Withdraw' | tail -1
```

Use that slot or a lower one, never a higher one: the blocks in between would never be
indexed. With no such line, [escalate](_escalation.md).

A withdraw checkpoint must also not be below the channel's first available block. If the
slot from the log is below it, escalate:

```bash
docker exec private-channel-gateway sh -c 'curl -s "http://localhost:${GATEWAY_INTERNAL_PORT:-8904}" -H "content-type: application/json" -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getFirstAvailableBlock\"}"'
```

Set it, with `escrow` or `withdraw` as the program. Exactly one row must change:

```sql
-- drill: set_checkpoint
UPDATE indexer_state
   SET last_committed_slot = :slot, updated_at = NOW()
 WHERE program_type = :program AND last_committed_slot < 0;
```

### 3. Negative fence slot

The fence is what detects a restored channel, so first confirm that the channel primary was
not restored since the last `Channel fence verified` log line. If it was, or you cannot
tell, keep the fence and [escalate](_escalation.md).

Otherwise clear both fence columns. This is the only case where they are cleared by hand.
The withdraw indexer writes a new fence as it saves its checkpoint:

```sql
-- drill: clear_negative_fence
UPDATE indexer_state
   SET fence_slot = NULL, fence_blockhash = NULL, updated_at = NOW()
 WHERE program_type = 'withdraw' AND fence_slot < 0;
```

### 4. Restart

Start the indexers. If you stopped the withdraw operator, let the escrow indexer catch up
before starting it: read the finalized slot once, then wait for a `Checkpoint updated: Escrow`
log line at that slot or later. A refund check fails while the checkpoint is behind and not
moving, and the third failure parks the row.

```bash
solana slot --commitment finalized --url <solana-rpc-url>
```

Then start any operator that refused to start. If the escrow operator set an
inputs-dark halt, wait for the escrow indexer to log `Checkpoint updated`, then clear the
halt as in [Recover](#recover-only-after-backing-is-confirmed).

### 5. Resolve parked withdrawals (`escrow` row only)

Do this after the withdraw operator has started: withdrawals queued behind a failing one
only park on the next start, with the second message below. List the withdrawals and refunds
that parked, or take them from the alerts if the container was recreated:

```bash
docker logs private-channel-operator-private-channel 2>&1 | grep -E 'Transaction [0-9]+ error: .*(is negative|recovery requeues without progress)'
```

For each one, start at
[Triage](withdrawal_manual_review.md#triage---dispatch-by-error_message), including its
remint check: a refund that already landed must not also be released.
