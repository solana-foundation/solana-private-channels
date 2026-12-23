# Changelog

## [Unreleased]

### Breaking
- The Privy signer backend is removed. Signers are `memory`, `vault` or `turnkey`; `ADMIN_SIGNER`/`OPERATOR_SIGNER=privy` (or `admin_signer`/`operator_signer: privy` in Ansible and Helm) is refused at startup and in preflight. Move a Privy role to another backend first: a new key is a key rotation, see [docs/runbooks/key_rotation.md](docs/runbooks/key_rotation.md)

### Core node and RPC
- `getSignaturesForAddress` refuses a `before` or `until` signature that is not in the queried address's history, or that falls outside the slots a User owned the address for, with the same error as an unknown one. It used to accept any stored signature, which told a caller that another address's transaction existed, or that a previous owner's touched the account. `getSignatureStatuses` still answers for any signature the caller holds, by design

### Gateway and auth
- The gateway refuses a JWT whose `iss` or `aud` is missing or not a string. Only a wrong value was refused before. Tokens from the auth service always carry both
- Optional TLS on the gateway's public port and on auth, from the files named by `TLS_CERT_FILE` (PEM chain) and `TLS_KEY_FILE` (PEM key), offering the post-quantum hybrid key exchange (`X25519MLKEM768`). Both blank keeps plain HTTP with a startup warning; one without the other, a bad PEM or a mismatched key refuses to start. The files are re-read every 30 s, so a renewed pair needs no restart; one that does not load is refused with a warning and the current one kept. The shared code is the new `private-channel-tls` crate. The per-IP connection slot is still taken at accept, and the handshake runs under the header timeout. Failed handshakes log at debug and count as `tls_handshake` (gateway `private_channel_gateway_rejected_total`, auth's shed report). Completed ones are counted by key exchange group: gateway `private_channel_gateway_tls_handshakes_total{group}`, auth an info line every 10 minutes. The gateway's internal port stays plain
- Post-quantum key exchange only, by default: the public ports of gateway and auth accept only X25519MLKEM768 over TLS 1.3, and outgoing rustls connections (gateway whitelist RPC, Yellowstone) offer only it. `TLS_ACCEPT_CLASSIC=1` (gateway, auth) and `TLS_OUTGOING_ACCEPT_CLASSIC=1` accept classic key exchange again. The image sets `OPENSSL_CONF=/etc/ssl/pc-hybrid-only.cnf`, which does the same for OpenSSL clients; `OPENSSL_CONF=/etc/ssl/openssl.cnf` accepts classic again

### Indexer and operators
- Withdrawal park messages, rebalance refusals and the release and apply logs no longer carry the escrow's confidential balances, or the custody and liability totals that reveal them. Reconciliation logs and alerts still report custody
- A mint with more withdrawn than deposited is missing deposit rows, and no longer reads as nothing owed. The escrow indexer refuses to start and sets the reconciliation halt, the escrow operator halts after three checks, `indexer reconcile` exits 1, and a public release that finds the balance short parks for a drain check. The [runbook](docs/runbooks/reconciliation_halt_runbook.md#repair-a-ledger-with-more-withdrawn-than-deposited) has the repair
- Ledger liabilities above the u64 limit always count as a shortfall. The operator capped them at that limit, so a large tolerance or a custody near it could hide one. The halt reason, logs and shortfall metric show the real total, and `indexer reconcile` exits 1 for one instead of 2
- A mint added while a reconciliation check runs waits for the next check. Its custody was never read, but the check counted it as zero, which raised a false shortfall or opened the solvency fence without checking the mint
- With more than 100 mints, each mint's recent deposits and releases are judged at the slot its own custody was read at. The check used the lowest slot of all the batches, which could hide a real shortfall or raise a false one
- A negative checkpoint or channel fence slot in the database is an error. It was read as a huge slot, so every block counted as already indexed. The [runbook](docs/runbooks/reconciliation_halt_runbook.md#repair-a-negative-checkpoint-or-fence-slot) has the repair
- Every transaction the operator builds is v1, on Solana and on the channel: releases, rotations, applies, AES repairs, both rebalances, mints, mint initializations and remints. The message states its compute-unit limit and a loaded-data limit (64 MiB, the legacy default; 4 MB for confidential sends), each key signs with `sign_message`, and sends go out base64. A v1 transaction holds 4,096 bytes and 64 accounts, room for larger post-quantum signatures later
- A transfer-hook release carries up to the program's 32 hook accounts. The legacy packet held 12 to 16, and the rest parked `hook_unresolvable`

### Deploy, compose and scripts
- Programs build as SBPF v3 (`cargo-build-sbf --arch v3`): the escrow, withdraw and test fixture Makefiles (`SBF_ARCH`, default `v3`) and the localnet auto-build in both deploys. Solana refuses new deploys and upgrades of v0 to v2 programs since SIMD-0500 (devnet 2 December, mainnet 10 December 2026). The channel runtime runs v3 too, so the embedded withdraw program works unchanged
- The devnet tools, bench-tps, the `core::client` builders and `generate_transactions` sign v1; the e2e scripts read releases at version ceiling 1
- Post-quantum SSH: every deploy, compose and k3s, limits the host's sshd to hybrid key exchanges (`mlkem768x25519-sha256`, `sntrup761x25519-sha512`) in `/etc/ssh/sshd_config.d/01-pc-kex.conf`, after checking that the control node shares one. `scripts/k3s-migrate-from-compose.sh` asks for the same. The host and the compose host of a migration need OpenSSH 8.5 or later; the control node and SSH clients 8.9 or later, or 8.5 to 8.8 with `KexAlgorithms +sntrup761x25519-sha512@openssh.com`
- Outgoing TLS offers only the post-quantum hybrid key exchange (`X25519MLKEM768`): the app image moves to Debian 13 (`rust:trixie`, `debian:trixie-slim`, OpenSSL 3.5), and the gateway and the Yellowstone client use rustls's aws-lc-rs provider instead of ring. `scripts/k3s-truncate.sh` defaults `PG_IMAGE` to `postgres:16-trixie`. The validator image stays on bookworm (localnet only)
- TLS for gateway and auth in both deploys, one of two ways: `tls_acme_name` (the host's public IP or a domain), where lego on the host gets and renews the certificate from Let's Encrypt over HTTP-01 on port 80 (6-day IP certificates, renewed at half life; lego pinned and checksum-verified in `versions.env`, run as the unprivileged `pc-acme` user in a sandboxed unit, with a separate root unit installing each pair), or the secrets `tls_cert` and `tls_key` (Doppler `TLS_CERT`, `TLS_KEY`). The pair lives in `{{ host_data_dir }}/tls/live` (compose) or the `pc-tls` Secret (k3s), mounted at `/run/tls`, so a renewal restarts nothing. Probes, health, sanity and the blackbox switch to https, the deploy's gateway checks run inside its container, and the report shows it. Preflight refuses one without the other, a non-PEM value, an encrypted key, `tls_acme_name` with `tls_cert`, or a name that is neither IP nor domain, and warns off localnet without TLS. Grafana rules `tls-cert-expiring` (under 14 days) and `tls-cert-renewal-failing` (ACME 6-day certificates, under 2 days). New k3s e2e steps `16b-tls.sh` and `16c-acme.sh` (Pebble)
- Accept-classic switches, off by default, for a peer without the hybrid: `tls_inbound_accept_classic`, `tls_outgoing_rustls_accept_classic`, `tls_outgoing_openssl_accept_classic`. New [docs/PQC_TRACKER.md](docs/PQC_TRACKER.md) lists what is still classic and when to look again. `scripts/e2e/deploy-secrets-e2e.sh` runs Vault 1.21 (1.17 is classic-only)
- Blackbox exporter v0.29.1 (from v0.25.0): its Go 1.26 TLS client offers X25519MLKEM768, so it can probe the hybrid-only gateway

### Docs
- Confidential transfers are marked not for production right now: amounts may become readable after a quantum break, and a configured mint cannot be turned back. See [confidential_transfers.md](docs/runbooks/confidential_transfers.md)

### Upgrade notes
- Program upgrades and rollbacks need an SBPF v3 build: an older release's `.so` cannot be redeployed on devnet or mainnet. See [UPGRADING.md](UPGRADING.md#sbpf-v3-programs)
- Operator transactions are v1: the Solana cluster must accept v1, and anything outside the stack that reads them must ask for `maxSupportedTransactionVersion: 1`. Hook withdrawals parked for size can be re-armed. See [UPGRADING.md](UPGRADING.md#v1-transactions)
- Check for mints with more withdrawn than deposited before upgrading: the new escrow indexer refuses to start over one. See [UPGRADING.md](UPGRADING.md#mints-with-more-withdrawn-than-deposited)
- Post-quantum SSH: clients without a hybrid key exchange lose SSH access to deployed hosts. See [UPGRADING.md](UPGRADING.md#post-quantum-ssh)
- A custom `PG_IMAGE` for `scripts/k3s-truncate.sh` must be Debian 13 based: the `admin` CLI it runs is now built against Debian 13's glibc and OpenSSL
- TLS is opt-in, and setting the certificate switches 8899 and 8903 to https in one deploy. `tls_acme_name` needs port 80 reachable from the internet. See [UPGRADING.md](UPGRADING.md#tls-on-gateway-and-auth)
- Every TLS link refuses classic key exchange by default, outgoing included: check the RPC, Yellowstone, signer and `notify_webhook` peers before upgrading (PagerDuty and Vault before 1.19 fail), and set the matching accept-classic switch for one that fails. See [UPGRADING.md](UPGRADING.md#tls-on-gateway-and-auth)

## [1.0.0] - 2026-12-02

Devnet release: neither program is deployed on mainnet yet, so a mainnet deploy waits until both are.

### Breaking
- The channel's only token program is Token-2022 (`TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`), the Mainnet `program@v11.1.0` build, embedded and hash-pinned. The legacy SPL Token program is removed from the channel. Mainnet is unchanged: the escrow still takes SPL Token and Token-2022 mints
- Channel mints are 202-byte Token-2022 mints whose only extension is `PermanentDelegate`, and channel token accounts are 170-byte Token-2022 ATAs with `ImmutableOwner`
- Channel ATA addresses change, since the token program is an ATA seed. Clients and wallets must derive channel ATAs with the Token-2022 program id
- Ownership handoffs (`SetAuthority(AccountOwner)`) of channel token accounts now fail on chain (`ImmutableOwner`)
- The upgrade is a channel reset, not a migration: every channel mint's supply must be 0 and nothing pending. See [docs/runbooks/t22_channel_reset.md](docs/runbooks/t22_channel_reset.md)
- Write and aio nodes and both operators refuse to start without a permanent delegate (`PRIVATE_CHANNEL_PERMANENT_DELEGATE`, `OPERATOR_PERMANENT_DELEGATE`) or with the zero key; it is never derived from the admin keys
- Login tokens are signed with an Ed25519 key only auth holds (`JWT_SIGNING_KEY`); auth and the gateway verify with its public key (`JWT_PUBLIC_KEY`, `JWT_PUBLIC_KEY_PREVIOUS`) and accept EdDSA tokens only. `JWT_SECRET` and `JWT_SECRET_PREVIOUS` are gone, and every user logs in again. See [UPGRADING.md](UPGRADING.md#jwt-keypair)

### Core node and RPC
- Float-funded account creation is capped node wide per block (`PRIVATE_CHANNEL_MAX_FLOAT_FUNDED_CREATIONS_PER_BLOCK`, default 8, at least 4). A gasless transaction that would go over lands as failed with `UnbalancedTransaction` and must be re-signed; transactions signed by an admin key (deposits) or a policed delegate key (seizes) are exempt. New counters `private_channel_executor_float_funded_creations_total`, `private_channel_executor_float_budget_refused_total`, `private_channel_executor_float_budget_exhausted_blocks_total`, `private_channel_executor_float_budget_blocks_total` and `private_channel_settler_blocks_announced_total`, gauge `private_channel_executor_float_budget_per_block`, Grafana rules `float-budget-exhausted` and `float-creations-sustained`, and a warn summary at most once a minute
- An allowed blockhash window increase (`--allow-max-blockhashes-increase`) now retires every hash handed out before that boot instead of extending or reviving them. Transactions signed before the increase and not yet landed are refused as an unknown blockhash and must be re-signed once
- Delegate rotation keeps the old key policed: every node reads the permanent delegate of each channel mint at boot and holds every key a mint names to the same compliance-ATA rule as the configured one, until that mint is rotated. The write node builds a partial index on mint-sized account rows on its first boot of this version, which scans the `accounts` table once
- A plain Token-2022 `Transfer` signed by a policed delegate key is refused at ingress (`seize_target`), so a balance a user `Approve`d to that key can no longer leave outside the compliance ATA
- The permanent delegate can seize a holder's balance, but only with a `TransferChecked` into the compliance ATA of `PRIVATE_CHANNEL_COMPLIANCE_OWNER`. Delegate burns and moves anywhere else are refused (`seize_target`), and all of them are refused when no compliance owner is set (the node logs `seize disabled: no compliance owner configured` at startup)
- Every admitted delegate move logs `permanent delegate move admitted` and bumps `private_channel_delegate_moves_admitted_total` (with stage metrics on), counted at ingress, so resends and moves that later fail count too; a refused one logs `permanent delegate move refused`
- Ingress allowlist narrowed to classic Token-2022 instructions: first byte `0..=24`, or `35` (`InitializePermanentDelegate`, admin only). `Batch`, the other extension instructions, the token-metadata and group interfaces and empty data are refused, and the rejection reads "Only Token-2022 (classic token instructions), ATA, Memo, Withdraw, and Swap program transactions are accepted"
- Admin signer required for Token-2022 `MintTo`, `MintToChecked`, `FreezeAccount`, `ThawAccount` and every `SetAuthority` except `AccountOwner` and `CloseAccount`. A `SetAuthority(PermanentDelegate)` to anything but the configured delegate, `None` included, is refused even when admin-signed (`delegate_rotation`)
- The AdminVM creates a mint only from `InitializePermanentDelegate` with the configured delegate immediately followed by `InitializeMint` or `InitializeMint2` on the same mint, and refuses both native mints
- `getTokenAccountBalance` reads Token-2022 accounts only
- `getAccountInfo` of the Token-2022 program account (1.38 MB) is above the 1 MiB account reply budget and needs a `dataSlice`

### Gateway and auth
- Tells a channel mint from a token account by the account type byte at offset 165 (`2` for an account), not by size
- Optional withdraw whitelist check: with `GATEWAY_WHITELIST_RPC_URL` and `GATEWAY_WHITELIST_INSTANCE` set, a public withdrawal the escrow whitelist would refuse gets a 403 before anything is burned. It reads Mainnet at most `GATEWAY_WHITELIST_READS_PER_SECOND` (default 20) times a second, and one client IP gets a tenth of that (at least 1), so one client cannot spend the budget for everyone; past either, withdrawals are forwarded unchecked
- JWT rotation without logging everyone out: optional `JWT_PUBLIC_KEY_PREVIOUS`, read by the gateway and auth, verified after `JWT_PUBLIC_KEY`. Refused at startup when equal to `JWT_PUBLIC_KEY` or set without it, without echoing the value
- The gateway's database login reads only `id, role` of `users` and `user_id, pubkey` of `verified_wallets`, never password hashes. Ansible and k3s narrow it on the next deploy; a plain compose stack narrows when `scripts/migrate-stack.sh` or `auth-admin migrate` runs
- `GATEWAY_REQUIRE_JWT=1` makes the gateway refuse to start on a blank `JWT_PUBLIC_KEY` instead of running with RBAC off. Unset keeps the old behaviour

### Programs
- The withdraw program runs on Token-2022: `token_program` must be the Token-2022 id, with the same account order, and the treasury ATA derives under Token-2022. The generated clients default `token_program` to Token-2022
- Optional per-instance whitelist with independent deposit and withdrawal flags: `Deposit` requires the depositor and channel recipient to be allowed to deposit, `ReleaseFunds` the channel withdrawer and the destination to be allowed to withdraw
- Confidential transfers on the escrow, additive: `ConfigureConfidentialAccount` (12), `ConfidentialDeposit` (13), `ConfidentialReleaseFunds` (14), `ApplyPendingBalance` (15), `MoveToConfidential` (16) and `MoveToPublic` (17), errors 22 (`ConfidentialAccountNotConfigured`) and 23 (`UnsupportedConfidentialMint`). A configured escrow account takes confidential credits only inside the escrow's own instructions. Public deposits and releases share the account
- `ReleaseFunds` and `ConfidentialReleaseFunds` refuse the instance itself as `user` (`InvalidRecipient`, 24). A public release there used to spend the nonce and move nothing; now it fails and the operator refunds the channel burn
- `ConfidentialReleaseFunds` names why Token-2022 would refuse it, with errors 25 to 33: the destination isn't configured, approved, taking credits, under its pending limit or unfrozen; the proofs name another destination or auditor key, or were built against another available balance (`expected_available_balance` argument); or the mint is paused. A misplaced validity proof is refused before it is read
- Withdraw program `ConfidentialWithdrawFunds` (2): same accounts, data, fee and checks as `WithdrawFunds`, `amount` at most 2^48 - 1 (`AmountAboveConfidentialMaximum`, 8). The escrow releases it into the destination's confidential balance. The gateway withdraw whitelist checks it like `WithdrawFunds`
- Confidential-only mints: `ConfigureConfidentialAccount` accepts a `ConfidentialMintBurn` mint, and `AllowMintEvent` gains a trailing `confidential_only` byte (99 bytes) read from the mint. The withdraw program's `SetWithdrawConfig` and `WithdrawConfig` (90 bytes) carry it, and `WithdrawFunds` refuses such a mint with `ConfidentialOnlyMint` (9), the treasury included, so only `ConfidentialWithdrawFunds` burns it

### Confidential transfers: deployment, tools and docs
- New optional secret `ESCROW_CONFIDENTIAL_KEYS` (the escrow instance's ElGamal and AES keys, JSON with base64 `elgamal_secret` and `aes_key`), passed to `indexer-solana`, `operator-solana` and `operator-private-channel` in both compose files and the Ansible deploy (`escrow_confidential_keys` in `secrets.yml`, or Doppler). Blank until an escrow account is configured; `check-required-env.sh` and the deploy refuse a malformed value
- New optional `ESCROW_CONFIDENTIAL_PUBKEY` (the instance's ElGamal pubkey, base64, as `confidential_keygen` prints it; not secret), wired like `ESCROW_CONFIDENTIAL_KEYS` (`escrow_confidential_pubkey` in the deploy). When set, `indexer-solana`, both operators and `resync` refuse to start unless the keys are set and match it, even on an empty database
- Devnet tools `confidential_keygen`, `confidential_verify` (checks a backup copy of the instance keys against the pinned pubkey or, offline, a configured escrow account's data), `escrow_account_data` (writes that data to a file; reads no key), `configure_confidential`, `confidential_deposit` and `confidential_withdraw`
- A confidential deposit on a mint whose escrow account is under another key is stored undecrypted and never minted, even when it decrypts (a zero-opening deposit decrypts under any key). The foreign mints come from the boot key check and from foreign `ConfigureConfidentialAccount` events
- Runbook `docs/runbooks/confidential_transfers.md` (setup ceremony with backup verification and a quarterly backup drill, one entry per confidential park label and alert) and `docs/CONFIDENTIAL_SCOPE_CORRECTIONS.md`

### Indexer and operators
- Supply reconciliation counts a withdrawal burned after the supply read toward the allowance only when the escrow indexer saw its release land by the custody read. A fresh or in-flight withdrawal is still in custody, and counting it let a stream of withdrawals keep a real supply shortfall from halting
- Both operators refuse to start when the withdraw indexer's checkpoint is more than one slot below the channel's first available block (`consumed set unavailable`). An indexer DB restored to before a `truncate` could otherwise mint or remint again for a mint whose history was pruned. Choose an indexer restore target well after the floor's block time ([docs/PITR.md](docs/PITR.md))
- The withdraw operator checks that the channel still holds a withdrawal's burn right before releasing it. A burn the channel no longer has, or holds as failed, parks the row in manual review (`burn_not_on_channel`); a channel that cannot answer yet makes the row wait. This catches a channel restored without the indexer DB, for withdrawals not yet released ([docs/PITR.md](docs/PITR.md))
- The escrow operator creates channel mints with `InitializePermanentDelegate(OPERATOR_PERMANENT_DELEGATE)` and `InitializeMint2`, and parks a deposit in manual review (`permanent delegate mismatch`) when the mint it would create already exists with a missing or different delegate
- Solvency reconciliation reads channel supply from Token-2022 mints
- A confirmed insolvency whose halt flag write fails is retried every 5 s instead of at the next tick, so the withdraw operator stops within seconds of the database recovering
- An escrow indexer checkpoint that stays behind the custody slot for more than six reconciliation ticks now counts as a missing input, so a stall or backfill of nine ticks (about 45 minutes at the default 5 minute interval) halts both operators instead of only alerting; a confidential dust-deposit flood that long halts them too
- The escrow operator closes its solvency fence on the third dark reconciliation tick, before the outage halt write, so a failing write cannot leave it minting; the next clean tick reopens it
- A confidential mint held as `stale_aes`, `pending_too_large` or `poisoned` is a dark reconciliation tick, so three in a row halt as an outage. The escrow indexer refuses to boot on a `poisoned` mint. The withdraw sender's background apply and AES repair keep running under an outage halt; rebalances do not
- The indexer logs its RPC URL as scheme, host and port only, and RPC transport errors (indexer, both operators) and webhook delivery errors (node) no longer include the URL, so a provider API key or webhook token never reaches a log

### Deploy, compose and scripts
- New deploy target: single-host k3s (`ansible-playbook k3s.yml -l <env>`), from the same inventory, vars and secrets as the compose deploy, which is unchanged. Helm charts `charts/private-channel` (the app) and `charts/pc-db` (CloudNativePG ledger and indexer databases), plus `k3s-connect.yml`, `down-k3s.yml` and `teardown-k3s.yml`. The control node needs `helm`, `kubectl` and `crane` at exactly the versions pinned in `versions.env` (`private-channel-deploy/scripts/install-prereqs.sh --k3s` installs them). See [private-channel-deploy/K3S.md](private-channel-deploy/K3S.md) (#418)
- New env vars: `PRIVATE_CHANNEL_PERMANENT_DELEGATE` (node, required), `PRIVATE_CHANNEL_COMPLIANCE_OWNER` (node, optional, must differ from the delegate) and `OPERATOR_PERMANENT_DELEGATE` (operators, required). Flags `--permanent-delegate` and `--compliance-owner`. Ansible vars `permanent_delegate` and `compliance_owner`
- New `seize` command in `scripts/devnet`: moves a holder's channel balance into the compliance ATA in one transaction, thawing and re-freezing a frozen source
- bench-tps creates its channel mints with `PRIVATE_CHANNEL_PERMANENT_DELEGATE`, which `run.sh` sets to its admin key
- Separate channel admin and withdraw operator keys. `operator-solana` gets the admin signer only; `operator-private-channel` gets the admin (fee payer, remint, fee treasury) plus its own `OPERATOR_*` release key. The localnet `docker-compose.yml` falls back to the admin key when `OPERATOR_PRIVATE_KEY` is blank, so single-key local dev is unchanged (unless `.env` still holds the `OPERATOR_PRIVATE_KEY` that `make build-devnet` wrote); `docker-compose.devnet.yml` has no fallback, and the withdraw operator refuses to start without its own signer. `make build-devnet` writes a separate `OPERATOR_PRIVATE_KEY` from `keypairs/withdraw-operator.json`
- Ansible signer backends per role: `admin_signer` and `operator_signer` (`memory`, `vault`, `turnkey` or `privy`), `admin_pubkey`, `operator_pubkey` and `extra_admin_keys`, with ready files in `private-channel-deploy/examples/signers/`. Mainnet refuses `memory` and a Doppler `ADMIN_KEYPAIR`/`OPERATOR_KEYPAIR`. Off localnet the two pubkeys must differ. Whenever an escrow instance is set (localnet included), preflight (tag `remote_checks`) refuses an operator whose Operator PDA does not exist
- Ansible secrets are files, not env: each container reads only its own from `{{ host_data_dir }}/secrets/<service>/` (root-owned 0700, 0755, 0444), mounted at `/run/secrets`. The app image's new `with-secrets` entrypoint turns `X_FILE` into `X`; Postgres, Grafana and the exporters read files natively. The rendered `.env`, `docker inspect`, argv and `monitoring.compose.yml` (now 0600) hold no secret. A `secrets-rev` label per service recreates exactly the services whose secrets changed. New tag `secrets_render`
- Webhooks (`notify_webhook`, `alert_webhook_url`), provider RPC URLs (`rpc_url`, `fallback_rpc_url`, `gateway_whitelist_rpc_url`) and `yellowstone_token` are secrets, delivered only to the containers that use them. Doppler keys `GRAFANA_ALERT_WEBHOOK_URL`, `FALLBACK_RPC_URL`, `GATEWAY_WHITELIST_RPC_URL`, `JWT_PUBLIC_KEY_PREVIOUS` and the signer secrets
- GHCR: preflight refuses a deploy token that is not a classic PAT with exactly `read:packages`. Pulls log in through a throwaway `DOCKER_CONFIG` that is deleted afterwards, so a rotated PAT takes effect on the next deploy. Only when the `image_registry` host is `ghcr.io`
- Every deploy re-applies the Postgres superuser and replicator passwords and rewrites the replica's `primary_conninfo`, so rotating them no longer breaks the replica or backups. Failing role statements no longer echo a password into the Postgres log
- New scripts: `scripts/rotate-secret.sh` (file or Doppler, generated or `--value-stdin`, JWT stage and `--finish`), `scripts/doppler-import.sh`, and in `scripts/devnet` the `remove_operator` and `rotate_channel_admin` commands. Runbooks [docs/runbooks/secret_rotation.md](docs/runbooks/secret_rotation.md) and [docs/runbooks/key_rotation.md](docs/runbooks/key_rotation.md)
- `private-channel-deploy/inventory.example.ini`, `vars/devnet.example.yml`, `vars/mainnet.example.yml`, `examples/doppler/secrets.template.json` and a "Choose your setup" matrix in its README
- Ansible deploys render `PRIVATE_CHANNEL_METRICS=true`, so the node scrape targets and the float-funded creation alerts work; the read node now honours `PRIVATE_CHANNEL_METRICS` like the write node
- `k3s.yml`, `k3s-connect.yml` and `down-k3s.yml` refuse a `k3s_token_duration` above `k3s_token_duration_max_hours`
- `install-prereqs.sh` fails when the running Docker daemon is older than the minimum (26)
- `--transaction-expiration-ms` (`PRIVATE_CHANNEL_TRANSACTION_EXPIRATION_MS`) is still accepted, despite the 0.1.0 notes: when set it still overrides `--max-blockhashes` and logs a warning. Its removal moves to the next release; unset it and use `--max-blockhashes` now

### Docs and CI
- ctutils bumped past RUSTSEC-2026-0385; it ships in core, indexer and auth (#406)
- `cargo audit` also covers the trident fuzz lockfile, and `pnpm audit` fails both program lockfiles on high and critical advisories; testcontainers, handlebars, brace-expansion and trident's rustls bumped past their advisories (#406)

### Upgrade notes
- Secrets management (Ansible deploy): see the matching section of [UPGRADING.md](UPGRADING.md). Before the first deploy, run `add_operator` for the new withdraw operator key. The app image must include the `with-secrets` entrypoint, so this playbook refuses `v0.1.0` and older tags. Replace the GHCR deploy PAT with a classic `read:packages`-only one. The separate operator key lowers the transfer-hook accounts a release fits from 15 to 12 (see the last note below)
- Token-2022 channel: follow [docs/runbooks/t22_channel_reset.md](docs/runbooks/t22_channel_reset.md) and the matching section of [UPGRADING.md](UPGRADING.md). Set `PRIVATE_CHANNEL_PERMANENT_DELEGATE` and `OPERATOR_PERMANENT_DELEGATE` to the same key before starting. Rollback after the reset is a restore, not an image swap
- Escrow clients: `Deposit` takes `user_allowed_wallet_pda` and `recipient_allowed_wallet_pda`, and `ReleaseFunds` takes `user_allowed_wallet_pda` and `withdrawer_allowed_wallet_pda`, after the existing accounts. `ReleaseFunds` also takes a trailing `withdrawer` argument, and `SetWhitelistEnabled` takes `system_program`.
- `Instance` is now 133 bytes, version 2: the whitelist flags plus 64 reserved bytes. A 0.1.0 instance (67 bytes) keeps working with the whitelist off; `SetWhitelistEnabled` grows it, with the payer topping up its rent. After the program upgrade, call `SetWhitelistEnabled` once on each 0.1.0 instance with both flags off, so every client can decode it. Rust callers decode either layout with `decode_instance`; the generated decoders, TypeScript's included, read only the new one.
- Confidential transfers: configure an escrow account only through the setup ceremony in [docs/runbooks/confidential_transfers.md](docs/runbooks/confidential_transfers.md), with `ESCROW_CONFIDENTIAL_KEYS` set on the indexer and both operators first. Every confidential instruction needs a configured escrow account, so leaving them all unconfigured keeps the feature off. The escrow program is larger, so the program account may need `solana program extend` before the upgrade.
- Schema (forward-only, applied at boot): new `transactions` columns `confidential`, `not_before`, `wait_started_at`, `confidential_undecrypted`, `confidential_raw` and `confidential_park_label`; new `mints` column `confidential_only`; new tables `rebalance_requests` (with a unique `request_id`), `confidential_sender_state`, `confidential_operator_attempts`, `confidential_mint_state` and `confidential_foreign_mints`; new indexes `idx_confidential_operator_attempts_mint_status` and the partial `idx_transactions_confidential_undecrypted_mint`; new trigger `clear_transactions_park_on_rearm` on `transactions`, which clears the park columns when a row leaves `manual_review`. 0.1.0 ignores them (the trigger keeps firing but touches only the new columns), so an image rollback starts, but see the next note.
- Rollback to 0.1.0 is unsafe once any escrow account is configured for confidential transfers: 0.1.0 reconciliation reads only public custody, so confidential deposits look like a shortfall and halt the channel; the 0.1.0 withdraw operator ignores `confidential` and pays pending confidential withdrawals with a public `ReleaseFunds`; and the 0.1.0 escrow indexer skips discriminators 12 to 17, so new confidential deposits lock funds with nothing minted. Before any escrow account is configured, the image swap in [UPGRADING.md](UPGRADING.md#rollback) still applies.
- A `ConfidentialMintBurn` mint allowed before this release is not confidential-only until its next `allow_mint` with the same arguments, which ends the per-mint ceremony in [docs/runbooks/confidential_transfers.md](docs/runbooks/confidential_transfers.md).
- Ship the confidential-only change in the same release as the Token-2022 channel reset. `WithdrawConfig` grows to 90 bytes with no reader for the 89-byte layout, so only the configs the reset recreates can be read. Applied after a release that already ran the reset, every mint's deposits and withdrawals fail with `InvalidWithdrawConfig`.
- Roll out the withdraw indexer before the withdraw program: the 0.1.0 withdraw indexer silently skips discriminator 2, so a `ConfidentialWithdrawFunds` burn it sees is dropped and never released.
- A 0.1.0 client's `Deposit` fails. Without hook extras it gets `NotEnoughAccountKeys`. With them, its first two extras fill the whitelist slots, so it gets `InvalidAllowedWalletPda` (`0x15`) while deposits are whitelisted, and a Token-2022 error otherwise.
- Upgrade: stop `operator-private-channel` and wait two minutes (so its last release's blockhash expires) before upgrading the escrow program, and start it on the new images. This program refuses the 0.1.0 operator's `ReleaseFunds`, so a release sent in between is reminted without its fee.
- Rollback: 0.1.0 reads a grown instance but ignores the whitelist, so first close each whitelisted direction for everyone. Deposits: note each mint's gates, then block its deposits with `BlockMint`, passing its current withdrawal gate unchanged (`BlockMint` sets both). Withdrawals: stop `operator-private-channel` until the re-upgrade, so they wait as pending rather than park in `ManualReview`. Then redeploy the 0.1.0 escrow program before the 0.1.0 images, since this program refuses the 0.1.0 operator's `ReleaseFunds` and each refused release is reminted without its fee. The Ansible deploy starts every worker, so pass it `-e 'compose_services_workers="indexer-solana operator-solana"'` (its sanity phase then fails on the stopped operator, as expected), or bring the services up by hand without the operator. The flags and entries survive and apply again after the re-upgrade; then restore each mint's previous gates and start the operator.
- With an operator key separate from the fee payer's, a release now fits 12 transfer-hook accounts, down from 15 (13 to the withdrawer's own wallet), whether or not the whitelist is on. When the operator key is the fee payer's (`OPERATOR_PRIVATE_KEY=${ADMIN_PRIVATE_KEY}`, as the localnet compose file defaults), it still fits 15 (16). Before upgrading a separate-key deployment, count each allowed hook mint's accounts: the hook program, its validation account and its `ExtraAccountMetaList` entries. If one needs 13 to 15, block its deposits and let its holders withdraw first, or hold the upgrade. Afterwards, each withdrawal of it that does not fit parks in `ManualReview` (`hook_unresolvable`) after the burn.

## [0.1.0] - 2026-10-20

Apex SOLA13, Cantina reaudit and OtterSec remediation on top of `main` `acdbb4bf`.

### Core node and RPC
- Refuse System at ingress and burn new System accounts (Cantina 15; #361)
- Reject the native mint (#344)
- Index `address_signatures` by signature (#346)
- Make `lastValidBlockHeight` a hard landing deadline (Cantina 27; #359)
- Spare the preloaded batch from the BOB entry cap (Cantina 64; #362)
- Cap concurrent block listings at the gateway and read node (Cantina 26; #364)
- Sigverify requires an admin signature for mint and freeze authority instructions and `SetWithdrawConfig` (Cantina 69; #367)
- Bind read deadlines and truncation to the writer's published blockhash window (Apex SOLA13-31, 65, 329, 275, 254; #386)
- Truncation prunes the address index and Redis `tx:` keys expire (Apex SOLA13-208; #395)
- Reject unused writable keys and writable program ids (Cantina 40, 41, 59, 66, 80; #388)

### Indexer and operators
- Scope `AllowMintEvent` to its own instruction (Cantina 7; #341)
- Accept pre-memo `ReleaseFunds` (Cantina 18; #347)
- Resync reads receipt mint histories (Cantina 24; #345)
- Per-mint withdraw fee and minimum withdrawal amount (Cantina 34, 11; #340)
- Refresh the mint profile after a mint is recreated (Cantina 20, 29; #348)
- Only allowed mints enter startup reconciliation (Cantina 39; #343)
- Time the Yellowstone stall watchdog on chain progress (Cantina 47; #351)
- Exit when the startup backfill fails (Cantina 43; #352)
- Bound every RpcPoller request with a 60 s deadline (Cantina 49; #354)
- Same-slot BlockMint no longer blocks earlier deposits (Cantina 21; #356)
- Webhook alerts off the status write path, terminal writes fenced to their incarnation (Cantina 36; #358)
- Count hook extras before resolving them (Cantina 17; #349)
- Resync refuses until the address index covers its newest block (Cantina 25; #360)
- Refuse the withdraw operator when the boot bitmap check cannot run (Cantina 73; #363)
- Prove channel absences from one database snapshot (Cantina 33; #365)
- Withdrawal gate reads bound to the current tip (Cantina 37; #366)
- Settled transfers after a stale snapshot no longer fake an insolvency halt (Cantina 38; #368)
- Normal indexer lag no longer escalates refunds (Cantina 48; #369)
- Claim a deposit only once the escrow checkpoint covers its slot (Cantina 30; #370)
- Decode CPI deposits without stack heights (Cantina 76; #371)
- Fee payer monitor, operator signer fallback and four more low findings (Cantina 12, 62, 65, 74, 77, 82; #382)
- Fail closed on storage read errors, bound backfill and remint work (Cantina 14, 44, 50, 75; #384)
- Await the Privy signer at startup (Cantina 13; #385)
- Load pending remints in bounded pages (Cantina 75; #389)
- Anchor startup, generation, coverage and hook reads to proven-fresh slots (Apex SOLA13-50, 292, 25, 109, 276, 127, 165; #379)
- Keep the remint journal until recovery and require a landed signature on `failed_reminted` (Apex SOLA13-35, 52, 189, 210; #380)
- Refuse a restored channel and prove channel mints before paying (Apex SOLA13-33, 68, 99, 164, 186, 212, 269; #381)
- Gate escrow value movement on a solvency fence (Apex SOLA13-12, 32, 44, 213; #387)
- Cap remint retries at 3 (Apex SOLA13-294, 373; #390)
- Watch the live-state lock through shutdown and report a silent live source as stalled (Apex SOLA13-290, 341, 374, 170, 380; #391)
- Release base-only transfer-hook mints (Apex SOLA13-82; #393)
- Resync fence and replay bounds (Apex SOLA13-28, 100, 182; #392)

### Gateway and auth
- Bound forwarded requests (Cantina 3; #353)
- Bind account-gated reads to the snapshot they were authorized on (Cantina 35; #373)
- Delegate access needs a nonzero allowance (Cantina 41; #388)
- Unlinking a wallet revokes its outstanding challenge (Apex SOLA13-39; #394)

### Programs
- Reject zero-value deposits on chain (Cantina 56; #342)

### Deploy, compose and scripts
- Env files written 0600, symlinks and foreign owners refused (Cantina 58; #350)
- Scripts no longer pass secrets in process arguments (Cantina 57; #355)
- Refuse zero, weak or unsafe operator, node and gateway settings (Cantina 45, 46, 51 to 55, 60, 61, 63, 67, 68, 71, 72, 78, 79; #375)
- Validate signer, instance, program id and metrics config at startup (Apex SOLA13-75, 17, 67, 101, 327; #376)
- `pg-backup` logs completion only after the retention check (Cantina 78; #383)
- Backup sidecars can authenticate for replication, so base backups complete
- Ansible starts the backup sidecars, and auth when the gateway enforces JWT
- Alert when the escrow solvency fence trips
- The withdraw operator sends remints through the gateway's internal listener; the read node refused them, so a failed release was never refunded
- Postgres chowns its WAL archive mount at start, so archiving works on compose boots, not only after the Ansible chown
- The replica recreates `replica_slot` on the primary when it is missing, as it is after a PITR restore
- Alert when an indexer or operator restarts: a lock-loss exit beats the scrape of its counter
- `sanity.sh` check 7 reads the solvency fence gauge; the log lines it looked for were never emitted
- The devnet withdraw tool can read through the read node (`PRIVATE_CHANNEL_READ_RPC_URL`) when the gateway enforces JWT
- The runtime image applies Debian security updates, so the publish scan passes (#403)
- The Ansible deploy completes: preflight, the secrets check and sanity no longer fail every run, and `RECONCILIATION_WEBHOOK_URL` follows `notify_webhook` (#404)

### Docs and CI
- Published images carry SBOM and provenance attestations
- `cargo audit` runs on dependency changes and weekly; rustls, quinn-proto and crossbeam-epoch bumped past their advisories; reqwest 0.12 drops h2 0.3
- RELEASING.md and UPGRADING.md

### Upgrade notes
- `COMMON_ESCROW_INSTANCE_ID` replaces `ESCROW_INSTANCE_ID`; blank or all-ones is refused.
- `ADMIN_SIGNER` and `OPERATOR_SIGNER` must be set in compose; a set `OPERATOR_SIGNER` that fails to load stops the operator.
- Off localnet the Ansible preflight requires `fallback_rpc_url`.
- `indexer.rpc_polling.batch_size` and `indexer.backfill.batch_size` above 100 are refused.
- Operator metrics ports 9102 and 9103 bind to `127.0.0.1` on the host.
- The withdraw indexer must use the `rpc_polling` datasource.
- Start write-node before read-node; a read node returns `-32000` on `getLatestBlockhash` until a writer publishes its window.
- Booting a writer with a larger window than the ledger recorded needs `--allow-max-blockhashes-increase`.
- `private-channel-admin truncate` needs `--withdraw-indexer-db-url` (or `--skip-withdraw-indexer-check`) and refuses a cut keeping fewer than two windows.
- `scripts/reconcile-escrow-balance.sh` is removed; use `indexer -c <escrow config> reconcile`.
- Hand edits to `failed_reminted` rows must set `landed_remint_signature`.
- Clients: unused writable keys and writable program ids are rejected with `-32602`; a `null` status past the deadline proves nothing unless `getFirstAvailableBlock` is at or below the signing `context.slot`.
- `pg-backup-primary` logs in as `POSTGRES_REPLICATION_USER`, and `postgres-indexer` runs `init-indexer-hba.sh`. Both take effect on fresh volumes only.
- Ansible always starts `pg-backup-primary` and `pg-backup-indexer`, and starts `auth-migrate` and `auth` when `gateway_enforce_jwt` is true.
- `postgres-primary` and `postgres-indexer` have a new entrypoint, so the upgrade recreates both containers (a short database restart).
- `operator-private-channel` now reaches the channel through `GATEWAY_INTERNAL_URL`, so it needs the gateway up as well as the read node.
- After a PITR restore, reset the recovery settings before starting the replica (`docs/PITR.md` Step 5).
- `--transaction-expiration-ms` (`PRIVATE_CHANNEL_TRANSACTION_EXPIRATION_MS`) is deprecated. When set it still overrides `--max-blockhashes` with `transaction_expiration_ms / blocktime_ms` and logs a warning; set `--max-blockhashes`, a block count, instead. It is removed after this release.
- Ansible now sends reconciliation halts to `notify_webhook`; before, they went to a no-op.
