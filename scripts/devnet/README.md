# Devnet Setup Commands

## Prerequisites
```bash
cp .env.example .env
# Edit .env with your keys
# Required (no defaults shipped): set POSTGRES_PASSWORD and POSTGRES_REPLICATION_PASSWORD
# (and JWT_SIGNING_KEY, JWT_PUBLIC_KEY from scripts/jwt-keypair.sh if enabling auth,
# ADMIN_PRIVATE_KEY, and OPERATOR_PRIVATE_KEY for the withdraw operator) or services fail to start
# Generate strong values with: openssl rand -hex 32
```

## Two admin keys

Steps 1-3 below are escrow governance and are signed by `keypairs/escrow-admin.json`,
the `Instance.admin` key. The services run as a *different* key, the channel admin in
`ADMIN_PRIVATE_KEY`, which holds receipt-mint authority. Step 2 registers the withdraw
operator, never the channel admin. Keep them separate: `SetNewAdmin` only rewrites `Instance.admin`, so a key
that is also the channel admin keeps its receipt-mint authority and its Operator PDA
after a handover and can still drain escrow custody.

The commands below read their signers from keypair files. Create them first:
```bash
mkdir -p keypairs
solana-keygen new -o ./keypairs/escrow-admin.json -s --no-bip39-passphrase  # signs create_instance / add_operator / allow_mint
solana-keygen new -o ./keypairs/user.json -s --no-bip39-passphrase          # signs deposit / withdraw
```

Run all commands from project root:

## 1. Create Instance

Also allocates the instance's withdrawal bitmap (8 KB, about 0.058 SOL of rent),
so fund the admin keypair accordingly before running this.

```bash
cargo run --bin create_instance -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json
```

## 2. Add Operator
`<OPERATOR_PUBKEY>` is the withdraw operator's key (`solana-keygen pubkey keypairs/withdraw-operator.json` after `make build-devnet`), not the channel admin key. An instance set up before this registered the channel admin; remove that Operator PDA as [UPGRADING.md](../../UPGRADING.md#secrets-management-upgrade) describes.
```bash
cargo run --bin add_operator -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <OPERATOR_PUBKEY>
```

## 3. Allow Mint
```bash
cargo run --bin allow_mint -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <WITHDRAW_FEE> \
  <MIN_WITHDRAW_AMOUNT> \
  <MIN_DEPOSIT_AMOUNT>
```
`<WITHDRAW_FEE>` is in the mint's base units, charged on top of every Solana Private Channels withdrawal and paid to the operator admin; size it to cover one release's SOL cost. `<MIN_WITHDRAW_AMOUNT>` is the smallest amount one withdrawal may move, also in base units, which limits how many releases a balance can queue at once. `0` is allowed for either, but a fee of `0` leaves the operator paying every release, so use it only where every participant is known; see the [zero-fee warning](../../docs/ESCROW_INTERACTION_GUIDE.md#allowmint). Run again with new values, to or from `0`, to reprice; they apply from the mint's next deposit. Re-running also re-opens both gates and re-pins the mint profile (accepting any change since the last allow), so follow the [reprice procedure](../../docs/ESCROW_INTERACTION_GUIDE.md#allowmint). `<MIN_DEPOSIT_AMOUNT>` is the smallest amount a deposit must land in the escrow, in base units, `0` for none; the escrow enforces it from the moment `allow_mint` lands.

Run `allow_mint` only once the stack is up and `indexer-solana` is healthy. With no backfill `start_slot` set, as in the shipped devnet config, a fresh escrow indexer starts at the chain tip and never indexes an earlier `AllowMint`, so the mint's first deposit is quarantined (`docs/runbooks/deposit_manual_review.md` Path F).

## 4. Deposit (Solana → Solana Private Channels)
```bash
cargo run --bin deposit -- \
  https://api.devnet.solana.com \
  ./keypairs/user.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <AMOUNT>
```

## 5. Withdraw (Solana Private Channels → Solana)
```bash
cargo run --bin withdraw -- \
  http://localhost:8899 \
  ./keypairs/user.json \
  <MINT_ADDRESS> \
  <AMOUNT>
```
Prints the mint's withdraw fee and minimum before sending, and stops if `<AMOUNT>` is below the minimum. The balance must cover `<AMOUNT>` plus the fee, and only `<AMOUNT>` is released on Solana. The operator admin withdraws without either.

The tool reads the mint's withdraw config before sending. With JWT on (`JWT_PUBLIC_KEY` set) the public gateway refuses that read without a token, so point it at the read node: `PRIVATE_CHANNEL_READ_RPC_URL=http://localhost:8901`. Sending still goes through the gateway URL.

## Seize (permanent delegate, channel only)

Moves a user's channel balance into the compliance ATA, `ATA(<COMPLIANCE_OWNER>, <MINT>)`
under Token-2022, signed by the permanent delegate key. It is the only move the node admits
from that key; anything else is refused at ingress.

```bash
cargo run --bin seize -- \
  http://localhost:8899 \
  ./keypairs/delegate.json \
  <MINT> \
  <SOURCE_OWNER> \
  <COMPLIANCE_OWNER> \
  [--amount <BASE_UNITS>] [--freeze-authority ./keypairs/admin.json]
```

One transaction creates the compliance ATA if needed, thaws a frozen source, moves the whole
balance (or `--amount`) with `TransferChecked`, and freezes the source again. The freeze
authority defaults to the delegate key. It simulates with `sigVerify` first, because the node
drops a refused delegate move without an RPC error.

With JWT on (`JWT_PUBLIC_KEY` set) the public gateway refuses the account reads and the simulation
without a token, so point them at the read node: `PRIVATE_CHANNEL_READ_RPC_URL=http://localhost:8901`.
Sending still goes through the gateway URL.

## Block Mint (set the deposit / withdrawal gates)
Both flags are absolute, so passing `false` for one re-opens that gate. The script
prints the current gates before sending and warns when a flag re-opens one.
Blocking deposits leaves already-escrowed balances withdrawable.
```bash
cargo run --bin block_mint -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <BLOCK_DEPOSITS> \
  <BLOCK_WITHDRAWALS>
```

## Whitelist (optional)
Set which directions require an allowed wallet. Both flags are absolute, and the
script warns when a flag turns a direction off.
```bash
cargo run --bin set_whitelist_enabled -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <WHITELIST_DEPOSITS> \
  <WHITELIST_WITHDRAWALS>
```
Add a wallet, or rewrite its flags. Blocking both directions is rejected.
```bash
cargo run --bin add_or_update_allowed_wallet -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <WALLET_PUBKEY> \
  <BLOCK_DEPOSITS> \
  <BLOCK_WITHDRAWALS>
```
Remove a wallet; its rent goes back to the admin.
```bash
cargo run --bin remove_allowed_wallet -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <WALLET_PUBKEY>
```
See the [whitelist notes](../../docs/ESCROW_INTERACTION_GUIDE.md#whitelist) before turning on withdrawals or removing a wallet.

## Confidential transfers (Token-2022 mints with confidential transfers)

> **Not for production right now.** See [why](../../docs/runbooks/confidential_transfers.md) before using confidential transfers.

Setup, once per instance, then once per mint (see
[confidential_transfers.md](../../docs/runbooks/confidential_transfers.md#setup-ceremony)):
```bash
# Instance keys: a new owner-only file; back it up like keypairs/escrow-admin.json,
# then check each copy against the ESCROW_CONFIDENTIAL_PUBKEY=... line it prints.
cargo run --bin confidential_keygen -- ./keypairs/escrow-confidential.json
cargo run --bin confidential_verify -- <COPY> '<ESCROW_CONFIDENTIAL_PUBKEY=... line>'
# Put a restored copy's content, single-quoted, in .env as ESCROW_CONFIDENTIAL_KEYS, and the
# ESCROW_CONFIDENTIAL_PUBKEY=... line it prints as is, then restart indexer-solana
# and both operators. Then, with the mint allowed (allow_mint) and its deposits blocked:
cargo run --bin configure_confidential -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <COPY>
# Check indexer-solana logged at INFO the line it prints:
#   escrow account configured under the instance key mint=<MINT_ADDRESS> elgamal_pubkey=<pubkey>
# On the first mint, check private_channel_reconciliation_confidential_mismatch{mint} is 0,
# write the escrow account's public bytes online, check each copy against them offline,
# then allow_mint again:
cargo run --bin escrow_account_data -- https://api.devnet.solana.com <INSTANCE_ID> <MINT_ADDRESS> ./escrow-account.bin
cargo run --bin confidential_verify -- <COPY> <INSTANCE_ID> <MINT_ADDRESS> ./escrow-account.bin
```

Deposit a hidden amount. The user keys file is the user's own (`confidential_keygen`
again), never the escrow's. On its first run the tool configures the user's account;
when the available balance is short it moves public tokens in and applies. It sends a
v1 transaction with the proofs inline. Transfer-hook mints are not supported.
```bash
cargo run --bin confidential_deposit -- \
  https://api.devnet.solana.com \
  ./keypairs/user.json \
  ./keypairs/user-confidential.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <AMOUNT> \
  [RECIPIENT]
```

Withdraw into the destination's confidential balance (`ConfidentialWithdrawFunds`,
at most 2^48 - 1). Same arguments as `withdraw`. With `SOLANA_RPC_URL` set it first
checks the destination's Token-2022 account on Solana can take the release, which
otherwise parks as `destination_not_ready`.
```bash
SOLANA_RPC_URL=https://api.devnet.solana.com cargo run --bin confidential_withdraw -- \
  http://localhost:8899 \
  ./keypairs/user.json \
  <MINT_ADDRESS> \
  <AMOUNT>
```
The release lands in the pending balance; apply it with Token-2022 `ApplyPendingBalance`.

## Monitor
```bash
# Watch deposit processing
docker logs -f private-channel-operator-solana

# Watch withdrawal processing
docker logs -f private-channel-operator-private-channel
```
