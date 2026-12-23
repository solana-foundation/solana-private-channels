# Devnet Quick Start Guide

This guide walks you through deploying and running Solana Private Channels on Solana Devnet. By the end, you'll have a fully operational Solana Private Channels payment channel with real-time monitoring and deposit/withdrawal access to Solana Devnet.

## What is Solana Private Channels?

Solana Private Channels is a private payment channel with direct access to Solana liquidity. Users deposit tokens into an escrow on Solana Mainnet (or Devnet), which mints equivalent tokens on the Solana Private Channels payment channel. When withdrawing, tokens are burned on Solana Private Channels and released from escrow on Solana.

**Architecture Overview:**

- **Escrow Program**: On-chain Solana program that holds deposited tokens (Devnet Program ID: `9tgHa1DcnaSSUtmMsst8ovKTe1Gfxzezn27KnH9xXYeU`)
- **Solana Private Channels Payment Channel**: Private execution environment (write node, read node, gateway)
- **Indexer** (2 instances): `indexer-solana` watches the Escrow program on Solana for deposits; `indexer-private-channel` watches the Withdraw program on the Solana Private Channels payment channel for withdrawals
- **Operator** (2 instances): `operator-solana` processes deposits (mints on the Solana Private Channels payment channel); `operator-private-channel` processes withdrawals (releases from escrow on Solana)

## Prerequisites

Before starting, ensure you have:

- **Docker Engine ≥ 26** (Engine or Desktop) — required for the BuildKit cache mounts the Dockerfiles use  
  - macOS Apple Silicon: Enable "Docker VMM" in Docker settings (configurable in "Settings" \-\> "Virtual Machine Options")  
- **Node.js 24.x** and **pnpm 10.15.1**  
- **Solana CLI 4.2.2** (Agave)  
- **Rust 1.96.1** (Agave v4.2.2 and the geyser plugin require ≥ 1.96)  
- **Solana Wallet** that supports localhost or custom RPC (e.g., Backpack, Phantom, Solflare)  
- **Solana Devnet RPC** endpoint  
- **Yellowstone gRPC (Devnet)** endpoint (for real-time Solana event streaming)  
  - **Note**: You can use public Devnet RPC but need a Devnet Yellowstone gRPC node from a service provider for real-time indexing (e.g., Helius LazerStream, Triton, QuickNode).

> **Pinned versions.** Match these on the host to avoid drift from the images:
>
> - Solana and pnpm are the values in [`versions.env`](../versions.env), used as Docker build args — the images build with exactly these. Node is not pinned there; the images install the current 24.x from NodeSource.
> - Rust is pinned in [`rust-toolchain.toml`](../rust-toolchain.toml).
> - Docker's `≥ 26` floor is enforced by `scripts/check-docker.sh` and the deploy preflight.

> **One-time setup for the `make` targets.** The `make docker-devnet-*` commands below enforce a BuildKit cache cap; install it once per host with `sudo make install-buildkit-cache` (writes `/etc/docker/daemon.json`, caps build cache at ~50 GB). Skip only if you run the raw `docker compose` commands instead.

## Step 0: Check the on-chain programs are current (upgrade if stale)

The escrow/withdraw programs are already deployed on Devnet at their canonical IDs. The indexer, operator, and clients you're about to run are built from the *current* source and expect the *current* program behavior, so if the on-chain programs are older than your source, deposits/withdrawals can silently break.

**Check staleness** — compare the on-chain deploy point to your source:

```shell
solana program show 9tgHa1DcnaSSUtmMsst8ovKTe1Gfxzezn27KnH9xXYeU --url devnet   # note "Last Deployed In Slot"
solana block-time <that-slot> --url devnet                                       # -> deploy date
git log -1 --format="%ci %s" -- private-channel-escrow-program/program           # source last-changed date
```

If the source date is newer than the deploy date, the on-chain program is stale.

**Upgrade in place**: You redeploy new bytecode at the same address (requires the upgrade-authority keypair):

```shell
make build-devnet          # rebuild both program .so files from current source, as SBPF v3 (devnet refuses v0 to v2)
solana program deploy target/deploy/private_channel_escrow_program.so \
  --program-id 9tgHa1DcnaSSUtmMsst8ovKTe1Gfxzezn27KnH9xXYeU \
  --upgrade-authority <authority.json> --url devnet
solana program deploy target/deploy/private_channel_withdraw_program.so \
  --program-id J231K9UEpS4y4KAPwGc4gsMNCjKFRMYcQBcjVW7vBhVi \
  --upgrade-authority <authority.json> --url devnet
```

`declare_id!`, the indexer constants, and `.env` all keep pointing at the same IDs. If an upgrade changed an instruction layout or tightened validation, reset any existing on-chain instance afterward — `make docker-devnet-clean`, then re-create the instance in Step 3. If the programs are already current, skip this; the canonical defaults work out of the box.

> **When you must change the program ID (uncommon).** Upgrading reuses the same ID. You only mint a *new* program ID when you can't upgrade in place e.g if you don't hold the upgrade authority (`8Qhpz…` on devnet). Then change the ID everywhere it's compiled in — `declare_id!` in `private-channel-{escrow,withdraw}-program/program/src/lib.rs`, the constants in `indexer/src/indexer/datasource/common/parser/{escrow,withdraw}.rs`, and `core/src/bin/streamer.rs` — then `make build-devnet && make docker-devnet-build`, and deploy the fresh program. All of these must move together, or the indexer will watch an address nothing is deployed at.

## Step 1: Build Docker Images

From the project root:

```shell
make docker-devnet-build
```

> Wraps `docker compose -f docker-compose.devnet.yml --env-file versions.env --env-file .env.devnet build` with preflight guards (Docker ≥ 26, BuildKit cache, env checks). Run the raw command directly if you prefer.

This builds all Solana Private Channels services (gateway, nodes, indexer, operator). This will take a long time (30min to an hour or so depending on your system), so it's recommended to run this in the background while you configure the rest of the stack.

> ### Deploying to a remote host?
>
> **This guide builds and runs the stack *locally* with Docker Compose.** For an **automated single-host remote deployment** follow the **[Operator Runbook](../private-channel-deploy/README.md)** instead.
> The remaining private-channel related steps below are for local setup only.

## Step 2: Set Up Instance Management Tooling

You configure and drive your escrow instance from the CLI tools in [`scripts/devnet/`](../scripts/devnet/README.md). Each program action (create instance, add operator, allow mint, deposit, withdraw) has its own `cargo run --bin ...` command. You can also use the [Escrow](../private-channel-escrow-program/clients/typescript) and [Withdrawal](../private-channel-withdraw-program/clients/typescript) TypeScript clients directly.

See [`scripts/devnet/README.md`](../scripts/devnet/README.md) for the full command reference; the steps below call out the relevant one at each point.

The CLI tools read their signers from keypair files, so create them before running any command:

```shell
mkdir -p keypairs

# Escrow admin keypair: the Instance.admin, signs create_instance / allow_mint / add_operator.
# Keep it separate from the channel admin in ADMIN_PRIVATE_KEY (see Step 4)
solana-keygen new -o ./keypairs/escrow-admin.json -s --no-bip39-passphrase

# User keypair: holds the whitelisted token, signs deposit / withdraw
solana-keygen new -o ./keypairs/user.json -s --no-bip39-passphrase
```

## Step 3: Create an Escrow Instance

1. **Fund your admin keypair**  

   - Ensure your admin keypair (`./keypairs/escrow-admin.json`) has Devnet SOL for transaction fees (use the [Solana Faucet](https://faucet.solana.com/) if needed)

2. **Create Instance**  

   Run `create_instance` (see [`scripts/devnet/README.md`](../scripts/devnet/README.md)):

   ```shell
   cargo run --bin create_instance -- \
     https://api.devnet.solana.com \
     ./keypairs/escrow-admin.json
   ```

   **Copy the printed Instance Address** — you'll need it for configuration.

## Step 4: Generate Operator Keypair

The operator keypair signs transactions for minting on the Solana Private Channels payment channel. `make build-devnet` loads it from `keypairs/operator-keypair.json`, keeping an existing file and creating one only if it is missing.

Generate a **new** keypair here. It must not be the wallet that created the instance in Step 3, which is the escrow `Instance.admin`. `SetNewAdmin` only rewrites `Instance.admin`, so a key that is also the operator keeps its receipt-mint authority and its Operator PDA after a handover and can still drain escrow custody.

```shell
# Generate a new keypair
solana-keygen new -o ./keypairs/operator-keypair.json -s --no-bip39-passphrase

# Get the public key
solana-keygen pubkey ./keypairs/operator-keypair.json
```

This is the channel admin key. The withdraw operator signs releases with its own key, which `make build-devnet` creates at `keypairs/withdraw-operator.json` and writes to `.env` as `OPERATOR_PRIVATE_KEY`. Step 7 registers that one.

## Step 5: Configure Environment Variables

Update `.env.devnet` (tracked template) for non-secret values, and put all secrets in the gitignored `.env` in the project root — it is loaded last and overrides the templates. `make build-devnet` writes `ADMIN_PRIVATE_KEY` to `.env` for you.

> **Required secrets — no defaults are shipped.** Every value below MUST be set, and the nine `POSTGRES_*` passwords MUST each be different from one another. `make docker-devnet-up` refuses to start otherwise, naming what is missing or shared. Generate each with `openssl rand -hex 32`.
>
> The database passwords are distinct because each names a login with different rights. Reusing one hands a compromised service the others' access — in particular, `POSTGRES_INDEXER_PASSWORD` matching `POSTGRES_PASSWORD` would let the indexer processes authenticate on the primary as superuser.

```shell
# Required secrets: put these in the gitignored `.env`, NOT in .env.devnet
# Each a fresh `openssl rand -hex 32`, all nine different from each other.
POSTGRES_PASSWORD=<primary cluster superuser>
POSTGRES_REPLICATION_PASSWORD=<streaming replication>
POSTGRES_RUNTIME_PASSWORD=<write-node, read-node, streamer>
POSTGRES_AUTH_RUNTIME_PASSWORD=<auth service>
POSTGRES_AUTH_OWNER_PASSWORD=<auth schema owner; migrations + admin CLI>
POSTGRES_GATEWAY_PASSWORD=<gateway; SELECT only>
POSTGRES_MONITORING_PASSWORD=<postgres_exporter; pg_monitor only>
POSTGRES_GRAFANA_PASSWORD=<grafana datasource; one view only>
POSTGRES_INDEXER_PASSWORD=<indexer cluster superuser>

# Grafana's admin login. The literal `admin` is rejected.
GF_ADMIN_PASSWORD=<openssl rand -hex 32>

# Only when enabling auth (gateway RBAC): the two lines scripts/jwt-keypair.sh prints
JWT_SIGNING_KEY=<base58 keypair>
JWT_PUBLIC_KEY=<base58 public key>

# Operator keypair (written to `.env` automatically by `make build-devnet`)
ADMIN_PRIVATE_KEY=<your_operator_private_key_u8array_or_b58>

# Non-secret values below go in .env.devnet
# Escrow instance (from Step 3). The indexer and operators refuse a blank or all-ones value.
COMMON_ESCROW_INSTANCE_ID=<your_instance_address>

# Keys allowed to mint on the Solana Private Channels payment channel (comma-separated public keys)
# For testing, use your operator's public key
PRIVATE_CHANNEL_ADMIN_KEYS=<operator_pubkey>

# Solana Devnet RPC
DEVNET_RPC_URL=https://api.devnet.solana.com

# Yellowstone gRPC (required for real-time indexing)
DEVNET_YELLOWSTONE_ENDPOINT=<your_yellowstone_grpc_endpoint>
INDEXER_YELLOWSTONE_TOKEN=<your_yellowstone_auth_token>

# Optional: Grafana alert webhook (defaults to empty if not set)
# ALERT_WEBHOOK_URL=<your_webhook_url>
```

**Make sure** to update each of these environment variables and ensure there are no duplicate keys before proceeding.

## Step 6: Start All Services

Once your docker build (Step 1) is complete, run:

```shell
make docker-devnet-up
```

> **Why services start before you configure the instance.** The indexer only sees on-chain events that land after it's streaming (backfill is off by default), so bring the stack up first — then the Step 7 `AllowMint` and your deposits are indexed in order.

You should see all services in a healthy/running state:

```shell
[+] Running 21/21a The requested image's platform (linux/amd64) does not match the detected host platfo
 ✔ Network private-channel_private-channel-network Created0.0s 
 ✔ Container private-channel-cadvisor Started2.4s 
 ✔ Container private-channel-postgres-primary Healthy13.1s                                
 ✔ Container private-channel-postgres-indexer Healthy14.1s                                
 ✔ Container private-channel-grafana Started2.5s  ✔ Container private-channel-prometheus Started2.5s  ✔ Container private-channel-indexer-solana Started12.2s
 ✔ Container private-channel-operator-solana Started12.2s
 ✔ Container private-channel-postgres-replica Started12.7s
 ✔ Container private-channel-write-node Started2.2s   ✔ Container private-channel-read-node Started12.4s 
 ✔ Container private-channel-operator-private-channel Started11.9s 
 ✔ Container private-channel-indexer-private-channel Started12.8s 
 ✔ Container private-channel-gateway Started12.3s 
```

Check logs if needed:

```shell
# All services
make docker-devnet-logs

# Specific service (no make target — use raw compose)
docker compose -f docker-compose.devnet.yml --env-file versions.env --env-file .env.devnet logs -f indexer-solana
```

For reference, here are the ports and endpoints that are now running:

| Service | Port | Description |
| :---- | :---- | :---- |
| Gateway | `8899` | Main RPC endpoint (routes to read/write nodes) |
| Write Node | `8900` | Handles transaction submissions |
| Read Node | `8901` | Handles read requests (getAccountInfo, etc.) |
| PostgreSQL Primary | `5432` | State database (write) — bound to `127.0.0.1` (loopback-only), not externally reachable |
| PostgreSQL Replica | `5433` | State database (read) — bound to `127.0.0.1` (loopback-only), not externally reachable |
| PostgreSQL Indexer | `5434` | Indexer/operator database — bound to `127.0.0.1` (loopback-only), not externally reachable |
| Operator (Solana) | `9102` | Deposit operator metrics, bound to `127.0.0.1` (loopback-only), unauthenticated |
| Operator (channel) | `9103` | Withdrawal operator metrics, bound to `127.0.0.1` (loopback-only), unauthenticated |
| Grafana | `37429` | Metrics dashboard — bound to `127.0.0.1` (loopback-only); set `GF_ADMIN_PASSWORD` before startup |
| Prometheus | `9090` | Metrics collection — bound to `127.0.0.1` (loopback-only) |
| cAdvisor | `8080` | Container metrics — bound to `127.0.0.1` (loopback-only) |

### Node RPC ports and the RBAC boundary

The gateway (`8899`) is the only port that enforces RBAC (account-gating and operator-only methods). The
write-node (`8900`) and read-node (`8901`) RPC ports have **no node-side authentication**. Because of that, the
reference compose binds these node ports to loopback (`127.0.0.1`), so they are reachable from the host
but not from other machines. RBAC is an application-layer control on the gateway, not a network boundary.

The gateway also runs a second listener (`8904`) for the operator's own services, which carry no JWT. It
has no RBAC and does not collapse transaction errors, and compose gives it no `ports:` entry at all, so it
exists on the Docker network and nowhere else. Do not publish it: that absence is what keeps the errors
the public port hides out of reach.

## Step 7: Configure the Instance (Whitelist Mint + Add Operator)

With the services running, configure the instance using the CLI tools in [`scripts/devnet/`](../scripts/devnet/README.md). Because the indexer is already streaming, the `AllowMint` and `AddOperator` events are indexed live — no backfill needed, and your first deposit won't be quarantined.

### Whitelist a Token Mint

Pick the mint you want to support (e.g., Devnet USDC: `4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU` – you can get some at the [USDC Faucet](https://faucet.circle.com/) or use your own devnet token mint), then run `allow_mint`:

```shell
cargo run --bin allow_mint -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <WITHDRAW_FEE> \
  <MIN_WITHDRAW_AMOUNT> \
  <MIN_DEPOSIT_AMOUNT>
```

`<WITHDRAW_FEE>` is required, in the mint's base units (e.g. `10000` is 0.01 USDC). It is charged on top of every withdrawal from the payment channel and paid to the operator admin, so size it to cover one release's SOL cost. `<MIN_WITHDRAW_AMOUNT>` is also required, in base units (e.g. `1000000` is 1 USDC): the smallest amount one withdrawal may move, which limits how many releases a balance can queue at once. `0` is allowed for either, but a fee of `0` leaves the operator paying every release, so only use it where every participant is known; see the [zero-fee warning](./ESCROW_INTERACTION_GUIDE.md#allowmint). To reprice, including to or from `0`, run `allow_mint` again with the new values; they take effect from the mint's next deposit. Re-running it also re-opens both gates and re-pins the mint profile, so follow the [reprice procedure](./ESCROW_INTERACTION_GUIDE.md#allowmint). `<MIN_DEPOSIT_AMOUNT>` is required too, in base units: the escrow rejects any deposit that lands less, which limits how much operator work one balance can trigger at once (the depositor keeps the tokens, so it does not pay for that work). `0` means no minimum. Unlike the other two it applies as soon as `allow_mint` lands.

### Add Operator

Run `add_operator` with the withdraw operator's public key, not the Step 4 key. Without it every `ReleaseFunds` fails on chain:

```shell
cargo run --bin add_operator -- \
  https://api.devnet.solana.com \
  ./keypairs/escrow-admin.json \
  <INSTANCE_ID> \
  $(solana-keygen pubkey keypairs/withdraw-operator.json)
```

`make build-devnet` keeps that key across reruns, so this is needed once per instance. If you delete the file, the next build makes a new key and you must register it again.

## Step 8: Test Deposits and Withdrawals

### Deposit (Solana → Solana Private Channels)

Run `deposit` from a keypair holding the whitelisted token on Devnet (amounts are in base units, e.g. 1 USDC is `1000000`). Make sure `./keypairs/user.json` has Devnet SOL for fees and holds the whitelisted token before depositing:

```shell
cargo run --bin deposit -- \
  https://api.devnet.solana.com \
  ./keypairs/user.json \
  <INSTANCE_ID> \
  <MINT_ADDRESS> \
  <AMOUNT>
```

The indexer will detect the deposit and the operator will mint equivalent tokens on the Solana Private Channels payment channel.

### Transfer (Within the Solana Private Channels Payment Channel)

Transfers happen *inside* the payment channel, so they go through the local gateway RPC (`http://localhost:8899`) rather than Devnet. To demonstrate a transfer with a browser wallet, point the wallet's RPC at **Localnet** or **Custom** `http://localhost:8899`, then send the whitelisted token to another user's address. Check the recipient's channel balance to confirm the funds moved.

For a client integration, use the same mint address as the deposit and the
participants' **Token-2022 associated token accounts on the channel**. Once
the sender's deposit has been credited and the recipient's token account
exists:

1. Fetch a recent blockhash from the channel gateway with `getLatestBlockhash`.
2. Build a Token-2022 transfer between the two token accounts and sign it with
   the sender's key. Submit the signed transaction to the same gateway with
   `sendTransaction`. This changes the channel balances; the tokens backing
   them stay in escrow on Devnet.
3. After confirmation, each participant can check their own token account
   with `getTokenAccountBalance` on the gateway. The sender's balance should
   decrease and the recipient's increase by the transferred amount.

The [deposit, transfer, and withdrawal integration test](../integration/tests/private-channel/rpc/test_spl_token.rs)
shows the full sequence. In `setup_private_channel_accounts`, the test waits
for the operator to credit the deposits, transfers 100,000 base units from
Alice to Charlie, and checks both resulting balances. The
[`transfer_tokens_transaction` helper](../integration/tests/setup.rs) shows how
to derive the channel token accounts and sign the instruction in Rust.

### Withdraw (Solana Private Channels → Solana)

Run `withdraw` against the local gateway (`http://localhost:8899`):

```shell
cargo run --bin withdraw -- \
  http://localhost:8899 \
  ./keypairs/user.json \
  <MINT_ADDRESS> \
  <AMOUNT>
```

`withdraw` prints the mint's withdraw fee and minimum first; `<AMOUNT>` must be at least that minimum, your channel balance must cover `<AMOUNT>` plus the fee, and a mint can only be withdrawn once at least one of its deposits has been processed.

The indexer detects the burn on Solana Private Channels, and the operator releases funds from the Solana escrow, consuming that withdrawal's nonce in the escrow instance's withdrawal bitmap. You should be able to check your balance in your wallet or on Solana explorer to see the withdrawal.

## Stopping Services

```shell
make docker-devnet-down
```

You should see something like this:

```shell
[+] Running 14/14
 ✔ Container private-channel-indexer-private-channel    Removed         10.7s 
 ✔ Container private-channel-gateway           Removed          0.7s 
 ✔ Container private-channel-operator-private-channel   Removed         10.7s 
 ✔ Container private-channel-grafana           Removed          0.5s 
 ✔ Container private-channel-operator-solana   Removed         10.5s 
 ✔ Container private-channel-cadvisor          Removed          0.7s 
 ✔ Container private-channel-indexer-solana    Removed         10.7s 
 ✔ Container private-channel-prometheus        Removed          0.6s 
 ✔ Container private-channel-read-node         Removed          0.6s 
 ✔ Container private-channel-postgres-indexer  Removed          0.8s 
 ✔ Container private-channel-postgres-replica  Removed          0.9s 
 ✔ Container private-channel-write-node        Removed          0.6s 
 ✔ Container private-channel-postgres-primary  Removed          0.5s 
 ✔ Network private-channel_private-channel-network      Removed          0.2s
```

To also remove volumes (reset all state):

```shell
make docker-devnet-clean
```

## Troubleshooting

### Services won't start

- Ensure Docker has enough resources allocated (4GB+ RAM recommended)  
- Check that all required environment variables are set  
- Verify your Yellowstone endpoint is accessible and enabled for Devnet

### Transactions failing

- Ensure operator has Devnet SOL for fees  
- Verify the mint is whitelisted on the instance  
- Check operator logs: `docker compose -f docker-compose.devnet.yml --env-file versions.env --env-file .env.devnet logs operator-solana`  
  - *Transaction failed: InstructionError(1, Custom(4))* error suggests that the admin environment variable is misconfigured. Check your ENV vars and restart your services. You may need to initialize a new instance/mint afterwards. Or, remove the volumes and start fresh with `make docker-devnet-clean`.
- Point each command at the correct RPC for the task: instance management and deposits go against Devnet (`https://api.devnet.solana.com`), while transfers and withdrawals go against your Solana Private Channels gateway RPC (`http://localhost:8899` in our example)

### Indexer not detecting events

- Confirm Yellowstone endpoint and token are correct  
- Ensure environment variables are properly configured  
- For debugging, check if backfill is needed (see config files in `scripts/devnet/config/`)

## Get Help

Solana Private Channels is still in the early stages of development. If you run into issues or bugs, please [create an issue](https://github.com/solana-foundation/solana-private-channels/issues) and outline your steps to reproduce it.

## Configuration Reference

The TOML config files in `scripts/devnet/config/` allow fine-tuning:

| File | Purpose |
| :---- | :---- |
| `indexer-solana.toml` | Solana chain indexer (Yellowstone) |
| `indexer-private-channel.toml` | Solana Private Channels payment channel indexer (RPC polling) |
| `operator-solana.toml` | Processes deposits → mints on Solana Private Channels |
| `operator-private-channel.toml` | Processes withdrawals → releases on Solana |

**Note:** The TOML files contain placeholder values. When running via Docker Compose, the environment variables from `.env.devnet` override these values at runtime. You do not need to edit the TOML files directly — configure everything through `.env.devnet`.

*Note: for the demo, we have disabled backfills — if your use case requires it, we recommend the `start_slot` be just before the slot you created your instance to avoid unnecessary polling.*

## Learn More

- [Escrow Interaction Guide](./ESCROW_INTERACTION_GUIDE.md) — Programmatic escrow interactions  
- [Withdrawing Guide](./WITHDRAWING_GUIDE.md) — Deep dive on the withdrawal flow
