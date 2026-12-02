<div align="center">
  <br />
  <img src="./solana-private-channels.svg" alt="Solana Private Channels" width="140" />
  <br />
  <br />

  <h3>Solana Private Channels: Enterprise Infrastructure for Internet Capital Markets</h3>

  <br />

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
</div>

Solana Private Channels is a payment channel with direct access to Solana Mainnet liquidity. Solana Private Channels provides a complete infrastructure solution to execute thousands of transactions instantly with privacy, control and permissioning, while assets are readily accessible to and from Solana Mainnet.

> ## ⚠️ SECURITY NOTICE
>
> **Under active development. Use at your own risk.**
>
> Three independent security assessments by OtterSec (Otter Audits, LLC), dated September 2, 2026, cover the on-chain programs, the off-chain components and the service layer separately. The reports, the components in scope and the audited commits are listed in [`audits/`](audits/). **Changes merged after the audited commits have not been reviewed.**
>
> Not recommended for production use with real funds without a thorough security review. The authors and contributors are not responsible for any loss of funds or damages resulting from the use of this library.

---

## Documentation

- **[All Documentation](docs/README.md)** — Architecture, program references, guides, and operational requirements

## How Solana Private Channels Works

Solana Private Channels operates as a payment channel with direct access to Solana Mainnet liquidity:

- **Solana Private Channels Channel**: Your private transaction batching system with direct Solana Mainnet access. Execute transactions with instant finality and full control over who participates and what rules apply.
- **Solana Private Channels Escrow Program**: Makes assets readily accessible to the payment channel. Users deposit SPL tokens. The program locks funds in escrow for use within the channel.
- **Solana Private Channels Withdrawal Program**: Withdrawals are initiated by sending tokens to the withdraw program inside the payment channel. The withdraw program burns the tokens and SPL tokens are released from the escrow program.
- **Solana Private Channels Indexer/Operator**: Monitors deposits and withdrawals, orchestrates state synchronization, and maintains an auditable record of all activity.
- **Solana Private Channels Auth**: Optional authentication service. Issues signed JWTs for registered users and verified Solana wallets. When enabled, the gateway enforces RBAC — restricting account queries to wallets the caller owns and reserving operator-only methods (block/transaction fetching, transaction simulation) for elevated accounts.

### Case Study - Payments

#### 1. Tokenized Deposit Issuance Flow

This flow shows how a bank creates a token mint and issues tokenized deposits on Solana mainnet, initializes a Solana Private Channels payment channel for transactions between bank customers [Alice and Bob].

```mermaid
sequenceDiagram
    participant Bank
    participant Mainnet as Solana Mainnet
    participant Channel as Solana Private Channels Payment Channel
    
    %% Setup Phase
    Note over Bank,Mainnet: SETUP
    Bank->>Mainnet: Create Token Mint (SPL/Token-2022)
    Mainnet-->>Bank: Mint Authority Created
    
    Bank->>Mainnet: Initialize Escrow for Payment Channel
    Mainnet-->>Bank: Escrow Instance Active
    
    Bank->>Channel: Initialize Solana Private Channels Payment Channel
    Channel-->>Bank: Channel Ready
    
    Bank->>Mainnet: Link Payment Channel to Escrow
    Note over Bank,Channel: Bank retains full control<br/>as channel operator
    
    %% Issuance Phase
    Note over Bank,Mainnet: TOKENIZED DEPOSIT ISSUANCE
    Bank->>Bank: Receive $10M USD from customers
    Note right of Bank: Traditional banking<br/>deposit collection
    
    Bank->>Mainnet: Mint 10M Tokenized Deposits
    Note over Mainnet: Bank mints tokens 1:1<br/>backed by real deposits
    Mainnet-->>Bank: 10M TD Tokens Created
    
    %% Channel Funding
    Note over Bank,Channel: CHANNEL FUNDING
    Bank->>Mainnet: Lock 10M TD in Escrow
    Note over Mainnet: Tokens locked for<br/>channel operations
    
    Channel-->>Bank: 10M TD Available in Channel
    Note over Channel: Funds automatically<br/>available after lock
    
    Note over Channel: Channel participants can:<br/>• Transfer privately<br/>• View own balance<br/>• Request withdrawals
```

#### 2. Payment Transfer Flow (Within Channel)

This flow demonstrates a simple $1,000 transfer between bank customers Alice and Bob within the payment channel, showing how privacy is maintained while the bank retains control.

```mermaid
sequenceDiagram
    participant Alice
    participant Bob
    participant Channel as Solana Private Channels Payment Channel
    participant Bank
    
    %% Initial State
    Note over Alice,Bob: INITIAL STATE (Bank Payment Channel)
    Note left of Alice: Balance: $50,000 TD
    Note right of Bob: Balance: $30,000 TD
    
    %% Transfer
    Alice->>Channel: Transfer $1,000 TD to Bob
    
    Channel->>Channel: Validate Transaction
    Note over Channel: Check balance,<br/>AML limits
    
    Channel->>Bank: Transaction Notification
    Bank->>Bank: Apply Business Rules
    Bank-->>Channel: Approved
    
    Channel->>Channel: Execute Transfer
    Note over Channel: Atomic Operation:<br/>Alice: -$1,000<br/>Bob: +$1,000
    
    Channel-->>Alice: New Balance: $49,000 TD
    Channel-->>Bob: New Balance: $31,000 TD
    
    Channel->>Bank: Update Audit Log
    
    Note over Channel: Transaction complete:<br/>✅ Instant<br/>✅ Private<br/>✅ Compliant
```

#### 3. Withdrawal Flow - Privacy Preserving Options

This flow shows how Bob withdraws $1,000 from the payment channel, subject to the bank's compliance policies and approval.

The flow shows two withdrawal methods that allow Bob to withdraw while preserving privacy.

```mermaid
sequenceDiagram
    participant Bob
    participant Channel as Solana Private Channels Payment Channel
    participant Bank
    participant Mainnet as Solana Mainnet
    participant BobWallet as Bob's Wallet

    %% Initial State
    Note over Bob: Channel Balance: $31,000 TD

    %% Withdrawal Request
    Bob->>Channel: 1. Request $1,000 Withdrawal
    Channel->>Bank: 2. Process Withdrawal
    Bank->>Bank: 3. Compliance Check
    Bank-->>Channel: 4. Approved

    %% Privacy Options
    Note over Bank,Mainnet: PRIVACY OPTIONS

    alt Batched Settlement
        Bank->>Bank: 5a. Queue with other withdrawals
        Note over Bank: Aggregate:<br/>Bob: $1,000<br/>Alice: $500<br/>Carol: $2,000
        Bank->>Mainnet: 5b. Batch Settlement ($3,500)
        Mainnet->>Bank: 5c. Tokens Released
        Bank->>BobWallet: 5d. Distribute $1,000 TD
        Note right of BobWallet: No direct link<br/>to channel account

    else Confidential Transfer (Token-2022)
        Bank->>Mainnet: 5a. Initiate Confidential Transfer
        Note over Mainnet: Amount encrypted<br/>with ZK proof
        Mainnet->>BobWallet: 5b. Encrypted $1,000 TD
        BobWallet->>BobWallet: 5c. Decrypt with key
        Note right of BobWallet: Balance visible only<br/>to Bob and Bank
    end

    Channel-->>Bob: 6. New Balance: $30,000 TD
    Channel->>Bank: 7. Log Withdrawal
```

### Transaction Processing Pipeline

Within the payment channel, transactions are processed through a **five-stage pipeline** for near-instant finality:

1. **Dedup**: Filters duplicate transactions using a blockhash-keyed signature cache
2. **SigVerify**: Parallelizes Ed25519 signature verification across configurable workers
3. **Sequencer**: Builds a DAG of account dependencies to produce conflict-free batches
4. **Executor**: Runs batches with custom execution callbacks:
   - **AdminVM**: Bypasses bytecode execution for privileged mint operations
   - **GaslessCallback**: Synthesizes fee payer accounts on-demand (zero operational overhead)
5. **Settler**: Batches results every 100ms and commits to PostgreSQL/Redis with atomic writes

### Solana Private Channels Escrow/Withdrawal Programs

- **Solana Private Channels Escrow Program**: Mainnet token custody with on-chain nonce replay protection (Program ID: `9tgHa1DcnaSSUtmMsst8ovKTe1Gfxzezn27KnH9xXYeU`)
- **Solana Private Channels Withdrawal Program**: Channel withdrawal processing (token burning) (Program ID: `J231K9UEpS4y4KAPwGc4gsMNCjKFRMYcQBcjVW7vBhVi`)

### Indexer

The indexer monitors Solana Mainnet and your payment channel for deposits and withdrawals. It supports **two datasource strategies**:

1. **RPC Polling**: Enumerates producing slots with `getBlocks`, then fetches those blocks in parallel via `getBlock`
2. **Yellowstone gRPC**: Real-time block streaming via gRPC (Yellowstone protocol)

Both strategies parse Escrow/Withdraw Program instructions and write to PostgreSQL. The indexer automatically **backfills missing slots** on restart using parallel RPC batch fetching. An Operator service monitors new transactions in the database to trigger new mints in the channel or withdrawals back to Mainnet, ensuring synchronization.

## Quick Start

Get Solana Private Channels running locally in under 5 minutes:

```bash
# Clone repository
git clone https://github.com/solana-foundation/solana-private-channels.git
cd private_channel

# Install dependencies
make install

# Build all components
make build

# Test all components
make all-test
```

## Local Development

### Prerequisites

- [**Rust**](https://rust-lang.org/tools/install/): 1.96.1 (pinned via `rust-toolchain.toml`; install [rustup](https://rustup.rs) and it will fetch the right channel automatically)
- [**Solana CLI**](https://solana.com/docs/intro/installation): version pinned in [`versions.env`](versions.env). Run `make install-toolchain` to install/verify. Do not install a specific version by hand — `versions.env` is the source of truth for every Dockerfile, the Yellowstone Geyser plugin build, and CI.
- [**Docker**](https://docs.docker.com/get-docker/): 26.0+ with Docker Compose
- [**pnpm**](https://pnpm.io/installation): 10.0+ (for TypeScript clients)

### Repository Structure

| Component | Path | Description |
|-----------|------|-------------|
| **Solana Private Channels Core** | [core/](core/) | Payment channel transaction pipeline |
| **Solana Private Channels DB** | [core/src/accounts/](core/src/accounts/) | Accounts database with multi-backend support |
| **Gateway** | [gateway/](gateway/) | Read/write node routing service with optional RBAC enforcement |
| **Auth** | [auth/](auth/) | Authentication service — user registration, login, wallet verification, JWT issuance |
| **Metrics** | [metrics/](metrics/) | Shared Prometheus registry and metric-declaration macros |
| **Escrow Program** | [private-channel-escrow-program/](private-channel-escrow-program/) | Mainnet token deposit via escrow |
| **Withdrawal Program** | [private-channel-withdraw-program/](private-channel-withdraw-program/) | Channel token withdrawal via burning |
| **DvP Swap Program** | [dvp-swap-program/](dvp-swap-program/) | Vendored Rust client for the swap program; the compiled `.so` it pairs with lives in `core/precompiles/` |
| **Indexer + Operator** | [indexer/](indexer/) | Mainnet & channel transaction monitoring & automation |
| **Devnet Scripts** | [scripts/devnet/](scripts/devnet/) | CLI tools for instance management, deposits, and withdrawals |
| **Integration Tests** | [integration/](integration/) | Cross-workspace integration tests |
| **Test Utilities** | [test_utils/](test_utils/) | Shared test harness — validator, indexer/operator helpers, RPC and Yellowstone mocks |
| **Load Testing** | [bench-tps/](bench-tps/) | Transfer, deposit, and withdraw load generators |
| **Deployment** | [docker-compose.yml](docker-compose.yml) | Full stack deployment configuration |

### Install Dependencies

```bash
make install
```

### Build All Programs

```bash
make build
```

### Docker build cache

Docker builds use BuildKit cache mounts for cargo and apt, so rebuilds after the first cold build are fast. One-time setup on a fresh host: `sudo make install-buildkit-cache` merges a BuildKit GC fragment into `/etc/docker/daemon.json` so the cache stays capped (~50 GB) instead of growing unbounded. The `make docker-build`, `make docker-up`, and `make docker-rebuild` targets (and devnet variants) check for this and fail with an actionable message if it's missing.

Useful commands:

```bash
# Force a fresh build (ignore all caches)
docker compose build --no-cache <service>

# Reclaim disk by clearing the build cache
docker builder prune -af
```

### Building on Apple Silicon (M-series Macs)

The Dockerfile pins the build platform to `linux/amd64`, so Apple Silicon hosts build through x86_64 emulation. By default this uses QEMU, which can be unstable for heavy Rust compilation, `rustc` may crash with `SIGSEGV` during `cargo build --release` under memory pressure.

To build successfully on Apple Silicon:

1. **Enable Rosetta emulation** (recommended): Docker Desktop → Settings → General → check **"Use Rosetta for x86/amd64 emulation on Apple Silicon"**. Rosetta tends to be more stable than QEMU for Rust builds.

2. **Increase Docker memory**: Docker Desktop → Settings → Resources → Memory to at least **8 GB** (12 GB recommended). Rust compilation under emulation is memory-hungry, and the default 2-4 GB allocation can cause `SIGSEGV` or OOM during the build.

3. **If builds still fail**, try sequential builds to further reduce memory pressure:

```bash
    docker compose -f docker-compose.devnet.yml --env-file versions.env --env-file .env.devnet build --parallel=false
```

These settings are not required on Intel Macs or x86_64 Linux hosts, where the build runs natively without emulation. The same memory guidance also applies to any low-memory host (e.g. CI runners with <8 GB RAM) that hits `SIGSEGV` or OOM during `cargo build --release`.


### Building a single Dockerfile standalone

Compose loads [`versions.env`](versions.env) automatically; standalone `docker build` doesn't. Source the file first so the build args are available, then pass only the args that the Dockerfile declares:

```bash
set -a; . versions.env; set +a

docker build --build-arg SOLANA_VERSION --build-arg PNPM_VERSION -f Dockerfile .
docker build --build-arg SOLANA_VERSION --build-arg YELLOWSTONE_TAG -f validator.Dockerfile .
docker build --build-arg GRAFANA_VERSION    -f Dockerfile.grafana    .
docker build --build-arg PROMETHEUS_VERSION -f Dockerfile.prometheus .
```

`versions.env` is the single source of truth for every pinned version.

### Run Tests

```bash
# Run all tests (unit + integration)
make all-test

# Run unit tests only
make unit-test

# Run integration tests only
make integration-test
```

### Docker stack

The Makefile wraps the full compose stack so you don't have to remember the `--env-file` chain. Precondition: put the required secrets in the gitignored `.env` in the repo root; `.env.local` is the tracked localnet template, so do not replace it or write secrets into it. No defaults are shipped: the nine `POSTGRES_*` passwords and `GF_ADMIN_PASSWORD` MUST all be set, and the nine database passwords MUST each differ from one another (`JWT_SIGNING_KEY` and `JWT_PUBLIC_KEY` too if you enable auth), or the stack refuses to start and names what is missing or shared. See [`docs/ENV_CONTRACT.md`](docs/ENV_CONTRACT.md#required-secrets-fail-closed) for the list. Generate each with `openssl rand -hex 32`. `.env` is loaded last and overrides the templates. `.env.local` does not set `COMMON_ESCROW_INSTANCE_ID`, so the indexer and operators read the placeholder instance in `indexer/config/local/*.toml` and refuse it (`escrow instance ... does not exist; check COMMON_ESCROW_INSTANCE_ID`). Until you create the instance and set it (steps below), `indexer-solana` and both operators keep restarting; the rest of the stack runs.

**Run `make build-localnet` once before the first `make docker-up`.** It builds both programs, generates the channel admin keypair (`keypairs/operator-keypair.json`), writes its pubkey to `PRIVATE_CHANNEL_ADMIN_KEYS` (and to a blank `PRIVATE_CHANNEL_PERMANENT_DELEGATE`) in `.env.local`, and its private key to `ADMIN_PRIVATE_KEY` in `.env`. The pubkey edits are to a tracked file: move them to `.env` and `git checkout .env.local` if you do not want them committed. Program IDs are fixed in the template and are not touched. Skipping it leaves `PRIVATE_CHANNEL_ADMIN_KEYS=your_admin_public_key`, which the write-node rejects at startup (`Invalid admin key … Invalid Base58 string`).

```bash
# First run only: build programs, create the channel admin key
make build-localnet

# Build all images
make docker-build

# Start the full stack in the background
make docker-up

# Rebuild changed services and restart
make docker-rebuild

# Tail logs / inspect / stop
make docker-logs
make docker-ps
make docker-down

# Reset: wipe data volumes, then start clean
make docker-clean && make docker-up
```

**Localnet instance setup**, once per fresh validator (it resets its ledger on every container start). After the first `make docker-up`, with the validator on `http://localhost:18899`:

```bash
mkdir -p keypairs
solana-keygen new -o keypairs/escrow-admin.json -s --no-bip39-passphrase   # escrow Instance.admin
make generate-withdraw-operator-keypair                                     # release key, keypairs/withdraw-operator.json
for k in escrow-admin operator-keypair withdraw-operator; do
  solana airdrop 100 "$(solana-keygen pubkey keypairs/$k.json)" --url http://localhost:18899
done
cargo run --bin create_instance -- http://localhost:18899 ./keypairs/escrow-admin.json   # prints the instance address
cargo run --bin add_operator -- http://localhost:18899 ./keypairs/escrow-admin.json <INSTANCE_ID> \
  "$(solana-keygen pubkey keypairs/withdraw-operator.json)"
# In .env: COMMON_ESCROW_INSTANCE_ID=<INSTANCE_ID> and OPERATOR_PRIVATE_KEY=<contents of keypairs/withdraw-operator.json>
make docker-up            # recreates the indexer and operators with the instance
```

Without `OPERATOR_PRIVATE_KEY` the withdraw operator releases with `ADMIN_PRIVATE_KEY`, and then the Operator PDA must be the channel admin's; keep the keys separate as in production. Run `allow_mint` (see [`scripts/devnet/README.md`](scripts/devnet/README.md), with the localhost URL) only once `indexer-solana` is healthy.

**Resetting after a credential change.** Postgres applies `POSTGRES_PASSWORD` / `POSTGRES_REPLICATION_PASSWORD` only when it *first* initializes its data volume. If you change those values — or reuse volumes another run initialized with different credentials (e.g. `bench-tps/scripts/run.sh`, which generates its own passwords) — the server keeps the old password while the clients send the new one. Symptoms: `password authentication failed for user "private_channel"` on the nodes, and `postgres-replica` stuck at *Waiting for primary to be ready*. Fix: `make docker-clean` (drops the volumes) then `make docker-up`, so Postgres re-initializes with the current credentials.

Devnet variants exist for every target (`make docker-devnet-up`, `make docker-devnet-down`, etc.) and read `.env.devnet` instead. Run `make help` for the full list.

### Running with Auth (RBAC)

Auth is opt-in. The gateway runs without it by default, and even when enabled the gateway's RBAC
(account-gating and operator-only methods) protects **only the public gateway port**. The read/write node RPC
ports have **no node-side authentication** of their own, so the reference compose binds them to loopback
(`127.0.0.1`): reachable from the host for local development, but not from other machines. The gateway's
internal listener (`GATEWAY_INTERNAL_PORT`) carries no RBAC either and is never published, so it is
reachable only from the Docker network, where the operator's own services run.

To enable auth, set `JWT_SIGNING_KEY` and `JWT_PUBLIC_KEY` in the gitignored `.env` and start with the `auth` profile. Also set `GATEWAY_REQUIRE_JWT=1` there, so a gateway that loses its public key refuses to start instead of running with RBAC off:

```bash
# Required secrets (no defaults shipped) go in .env, as listed above
# To enable auth, append the two lines scripts/jwt-keypair.sh prints
./scripts/jwt-keypair.sh >> .env
echo GATEWAY_REQUIRE_JWT=1 >> .env

# Start full stack including the auth service (PROFILE=auth adds the auth profile;
# omit it for the non-auth stack). Tear down with the same profile: make docker-down PROFILE=auth
make docker-up PROFILE=auth
```

Once running, the auth service is available at `http://localhost:${AUTH_PORT}` (default `8903`). See [auth/README.md](auth/README.md) for the full API reference, role definitions, and wallet verification flow.

## Pinned tooling versions

CI pins the following tool versions. Local development environments should
match these to keep coverage reports and test behavior reproducible between
CI and local runs.

| Tool             | Version    | Install command                                        |
|------------------|------------|--------------------------------------------------------|
| Rust toolchain   | `1.96.1`   | Pinned in `rust-toolchain.toml` — `rustup` picks it up automatically (host *and* Docker builder) |
| cargo-llvm-cov   | `0.8.4`    | `cargo install cargo-llvm-cov@0.8.4`                   |
| cargo-nextest    | `0.9.130`  | `cargo install cargo-nextest@0.9.130 --locked`         |
| Solana CLI       | `4.2.2`    | Pinned in [`versions.env`](versions.env); run `make install-toolchain` to install/verify |
| Node.js          | `24.x`     | Installed from NodeSource (`setup_24.x`) in the main [`Dockerfile`](Dockerfile) for the pnpm-based build steps |
| pnpm             | `10.15.1`  | Pinned in [`versions.env`](versions.env) (`PNPM_VERSION`); also via `packageManager` in each `package.json` |
| Grafana          | `11.4.0`   | Pinned in [`versions.env`](versions.env) (`GRAFANA_VERSION`) |
| Prometheus       | `v3.0.1`   | Pinned in [`versions.env`](versions.env) (`PROMETHEUS_VERSION`) |
| Blackbox exporter| `v0.25.0`  | Pinned in [`versions.env`](versions.env) (`BLACKBOX_VERSION`) |

Container images used by integration tests (pulled automatically by
`testcontainers` at test time):

| Image                | Notes                                          |
|----------------------|------------------------------------------------|
| `postgres:11-alpine` | Default of `testcontainers-modules 0.13`.      |
| `redis:7`            | Warmed in CI before each integration run.      |

Source of truth for tool versions:

- **[`versions.env`](versions.env)** (consumed by Dockerfiles, `docker compose`, and `make install-toolchain` / `check-toolchain`): `SOLANA_VERSION`, `YELLOWSTONE_TAG`, `PNPM_VERSION`, `GRAFANA_VERSION`, `PROMETHEUS_VERSION`, `BLACKBOX_VERSION`
- Rust toolchain: [`rust-toolchain.toml`](rust-toolchain.toml)
- Rust + `cargo-llvm-cov`: [`.github/actions/setup-environment/action.yml`](.github/actions/setup-environment/action.yml)
- `cargo-nextest`: [`.github/workflows/rust.yml`](.github/workflows/rust.yml) (`Install cargo-nextest` step)
- Solana CLI (CI mirror of `versions.env`): [`.github/actions/setup-solana/action.yml`](.github/actions/setup-solana/action.yml)
- pnpm (also): `packageManager` field in each `package.json`

When bumping any version, update the CI config **and** this section in the
same PR so the two stay in sync.

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

## Acknowledgments

Built with:

- [Agave](https://github.com/anza-xyz/agave) - Solana Validator Client
- [Yellowstone gRPC](https://github.com/rpcpool/yellowstone-grpc) - Real-time Geyser streaming
- [Pinocchio](https://github.com/anza-xyz/pinocchio) - Efficient Solana program SDK
