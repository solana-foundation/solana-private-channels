# Upgrading

How to move a running stack from one release to the next, and back. Cutting a release is
in [RELEASING.md](RELEASING.md). Per-release notes are in [CHANGELOG.md](CHANGELOG.md).

## Before every upgrade

1. Read the release's upgrade notes in CHANGELOG.md. They say whether the upgrade is an
   image swap, needs `scripts/migrate-stack.sh`, needs a resync, or needs a program
   upgrade.
2. Take a labelled base backup of both clusters and keep it until the new release is
   confirmed:

   ```bash
   docker compose exec pg-backup-primary sh -c '[ -n "${PGPASSWORD_FILE:-}" ] && PGPASSWORD="$(cat "$PGPASSWORD_FILE")";
     export PGPASSWORD; pg_basebackup -h postgres-primary -U "$PGUSER" -D /backups/pre-upgrade_$(date +%Y%m%d_%H%M%S) -Ft -z -X stream'
   docker compose exec pg-backup-indexer sh -c '[ -n "${PGPASSWORD_FILE:-}" ] && PGPASSWORD="$(cat "$PGPASSWORD_FILE")";
     export PGPASSWORD; pg_basebackup -h postgres-indexer -U "$PGUSER" -D /backups/pre-upgrade_$(date +%Y%m%d_%H%M%S) -Ft -z -X stream'
   ```

   On a stack deployed with `private-channel-deploy` the sidecars get the password as a
   file (`PGPASSWORD_FILE`), not in env, so the command reads it from there first.

   The sidecar only prunes directories named `base_*`, so `pre-upgrade_*` survives
   retention. It carries its own WAL (`-X stream`) and restores to the moment it was
   taken, but it cannot be rolled forward: the sidecar prunes archived WAL older than its
   oldest `base_*`, so the WAL after this backup is gone once those rotate past it. For a
   later recovery target, use a `base_*` backup and `docs/PITR.md`.

## Kinds of upgrade

| Kind | What to do |
|---|---|
| Image swap | Redeploy with the new `image_tag`. |
| Roles or Grafana admin on existing volumes | `scripts/migrate-stack.sh` (the Ansible deploy runs the same steps on every run). |
| Resync | A change to the channel address index or the bitmap generation. The release notes name the command. |
| On-chain program upgrade | `docs/DEVNET_QUICKSTART.md` step 0, then new images and clients, because program ids are compiled in. |

## Stop order

Databases and the `pg-backup-*` sidecars stay up.

```bash
docker compose stop operator-solana operator-private-channel
docker compose stop indexer-solana indexer-private-channel
docker compose stop gateway auth read-node write-node
```

## Start order

Compose `depends_on` does not encode the withdraw operator's boot gate, and the Ansible
deploy starts everything in one `up -d --wait`, so an upgrade over existing state is
started by hand in this order:

```bash
docker compose up -d write-node
docker compose logs -f write-node                 # wait for "Redis cache aligned with Postgres"
docker compose up -d read-node gateway
docker compose --profile auth up -d auth          # only when JWT_PUBLIC_KEY is set (gateway enforces JWT)
docker compose up -d operator-private-channel
docker compose logs -f operator-private-channel   # wait for "Withdrawal bitmap verification passed"
docker compose up -d indexer-solana indexer-private-channel operator-solana
```

A read node returns `-32000` on `getLatestBlockhash` until a writer on the same build has
published its blockhash window, so the writer always goes first.

## Rollback

Redeploy the previous `image_tag`. That is the whole rollback when the release changed no
schema and no on-chain program. A release that changes a program says in its notes whether
the program must be rolled back first.

Schema changes are forward-only. A database restore is disaster recovery, not a rollback:
`docs/PITR.md` forbids restoring the primary alone, requires the indexer database restored
to a target at least 60 s earlier plus a replica wipe, and the withdraw operator refuses
to boot on an indexer database rolled back past a release. A release that changes schema
says so in its notes and cannot be rolled back by image swap.

## Token-2022 channel

Breaking. The channel's only token program becomes Token-2022, so this release is not an
image swap:

- **Reset required.** Existing channel mints and token accounts cannot move under the new
  release. Every channel mint is emptied, the channel account state is wiped, and each
  mint is recreated on its first deposit. Follow
  [docs/runbooks/t22_channel_reset.md](docs/runbooks/t22_channel_reset.md); its supply
  sign-off is the only gate.
- **New env vars.** `PRIVATE_CHANNEL_PERMANENT_DELEGATE` (required on write and aio
  nodes, no fallback), `OPERATOR_PERMANENT_DELEGATE` (required, must equal it; not checked at
  startup, but the deploy fills both from one value and compose falls back to the node's
  when it is blank) and the optional `PRIVATE_CHANNEL_COMPLIANCE_OWNER` (blank or unset means seize is off). See
  [docs/CONFIG.md](docs/CONFIG.md).
- **Channel ATAs change.** Clients must derive channel ATAs with the Token-2022 program
  id, and channel ownership handoffs stop working.
- **Rollback.** Before the reset, redeploy the previous `image_tag`. After it, restore
  the pre-reset base backups as the runbook describes.

## Secrets management upgrade

For stacks deployed with `private-channel-deploy`. Raw compose on `.env.local` is
unchanged: `make docker-up` still signs both roles with the one admin key and reads
secrets from env. The exception is a checkout that ran `make build-devnet`: it leaves an
`OPERATOR_PRIVATE_KEY` in `.env`, which local compose also loads, so remove that line before
local runs or every local release fails. Check that by hand after pulling this release (`make docker-up`, then a
deposit and a withdrawal).

Raw compose on devnet changes: the next `make build-devnet` creates
`keypairs/withdraw-operator.json` and writes it to `.env` as `OPERATOR_PRIVATE_KEY`, and
the withdraw operator signs releases with it. Register it before restarting the stack,
or every `ReleaseFunds` fails:

```bash
cargo run --bin add_operator -- <solana-rpc> <escrow-admin-keypair> <instance-id> \
  "$(solana-keygen pubkey keypairs/withdraw-operator.json)"
```

A 0.1.0 devnet stack registered the channel admin as operator, and that Operator PDA
still lets the admin key sign `ReleaseFunds`. Nothing checks it on raw compose. Once a
withdrawal works with the new key, remove it:

```bash
# Same values Compose reads: .env overrides .env.devnet.
pg() { cat .env.devnet .env 2>/dev/null | grep "^$1=" | tail -1 | cut -d= -f2-; }
export DATABASE_URL="postgres://$(pg POSTGRES_INDEXER_USER):$(pg POSTGRES_INDEXER_PASSWORD)@127.0.0.1:5434/$(pg POSTGRES_INDEXER_DB)"
cargo run --bin remove_operator -- <solana-rpc> <escrow-admin-keypair> <instance-id> \
  "$(solana-keygen pubkey keypairs/operator-keypair.json)"
unset DATABASE_URL
```

1. **Register the new withdraw operator key first.** The withdraw operator now signs
   `ReleaseFunds` with its own key, not the channel admin's. Create it (or set up a remote
   signer, see `private-channel-deploy/examples/signers/`), then add it with the escrow
   `Instance.admin` key before deploying:

   ```bash
   cargo run --bin add_operator -- <solana-rpc> <escrow-admin-keypair> <instance-id> <operator-pubkey>
   ```

   Preflight refuses an operator with no Operator PDA whenever an escrow instance is
   set (localnet included), and off localnet refuses an operator key equal to the
   admin key. Set `operator_keypair_path` (memory) or
   `operator_signer` and its vars in `vars/<env>.yml`. Mainnet refuses the memory
   signer for either role.
2. **Deploy an image with `with-secrets`.** Secrets now reach containers as files, and the
   app image entrypoint `/usr/local/bin/with-secrets` turns them back into env. The deploy
   checks the pulled image and refuses one without it, so `v0.1.0` and older tags cannot be
   deployed or rolled back to by this playbook.
3. **Downgrade the GHCR PAT.** `ghcr_token` must be a classic PAT with exactly
   `read:packages`; preflight refuses any other scope set and fine-grained `github_pat_`
   tokens. Create the new token, put it in `secrets.yml` or Doppler, deploy, then revoke
   the old one. Keep a `write:packages` PAT only where you push images.
4. **Expect the first deploy to re-apply Postgres passwords.** Every deploy now sets the
   primary's superuser and replicator passwords from the secrets and rewrites the
   replica's `primary_conninfo`. If the stored passwords drifted from `secrets.yml`, the
   first deploy brings them back in line rather than leaving the replica broken.
5. **The old GHCR login is removed.** Older bootstraps wrote the deploy PAT into the deploy
   user's `~/.docker/config.json` on the target. The deploy deletes that `ghcr.io` entry
   when its username equals `ghcr_user`, and keeps a personal login under any other name.
   Pulls use a throwaway docker config from then on.
6. **Move secrets out of vars files.** `notify_webhook` and `alert_webhook_url` are secrets
   now: move them from `vars/<env>.yml` to `secrets.yml` or Doppler (`ALERT_WEBHOOK_URL`,
   `GRAFANA_ALERT_WEBHOOK_URL`). Move a keyed `rpc_url`, `fallback_rpc_url` or
   `gateway_whitelist_rpc_url` too (Doppler `RPC_URL`, `FALLBACK_RPC_URL`,
   `GATEWAY_WHITELIST_RPC_URL`).
7. **Retire the admin's Operator PDA.** If the channel admin key held the Operator PDA
   before (the old single-key setup), remove it once withdrawals work with the new key.
   Off localnet the deploy refuses while `pc_admin_pubkey` or any `extra_admin_keys`
   entry still holds one. For the one transition deploy that brings up the new operator
   key, pass `-e pc_allow_admin_operator_pda=true`; it warns on every run until dropped.

   ```bash
   export DATABASE_URL="postgres://<postgres_indexer_user>:$(sudo cat {{ host_data_dir }}/secrets/postgres-indexer/POSTGRES_PASSWORD)@127.0.0.1:5434/<postgres_indexer_db>"
   cargo run --bin remove_operator -- <solana-rpc> <escrow-admin-keypair> <instance-id> <channel-admin-pubkey>
   unset DATABASE_URL
   ```

   It reads the indexer database and refuses while a release is in flight. The deploy
   can only probe keys it knows: an Operator account stores no owner key, so a former
   admin listed in no deploy var must be checked by hand (`solana find-program-derived-address
   <escrow-program-id> string:operator pubkey:<instance-id> pubkey:<old-admin>`, then
   `getAccountInfo` on it must return `null`).

A separate operator key also lowers how many transfer-hook accounts a release fits, from
15 to 12; see the CHANGELOG note before upgrading a stack that allows hook mints.

The secret files live under `{{ host_data_dir }}/secrets/<service>/`, root-owned. Read
them with `sudo`; the rendered `.env` keeps their keys empty. Rotation:
[docs/runbooks/secret_rotation.md](docs/runbooks/secret_rotation.md) and
[docs/runbooks/key_rotation.md](docs/runbooks/key_rotation.md).

## JWT keypair

Login tokens are now signed with an Ed25519 key only auth holds, and the gateway verifies
them with its public key. `JWT_SECRET` and `JWT_SECRET_PREVIOUS` are no longer read.

1. Create the keypair: `scripts/rotate-secret.sh jwt_signing_key` (add
   `--backend doppler --project P --config C` for Doppler). It writes `jwt_signing_key`
   and `jwt_public_key`. Raw compose: paste the two lines `scripts/jwt-keypair.sh` prints
   into `.env`.
2. Delete `jwt_secret` and `jwt_secret_previous` (`JWT_SECRET`, `JWT_SECRET_PREVIOUS`).
   No service reads them. In raw compose a leftover `JWT_SECRET` makes the gateway refuse to
   start until `JWT_PUBLIC_KEY` is set.
3. Deploy auth and the gateway together.

Every issued token stops verifying, so users log in again. Internal services carry no
token and are unaffected.

## v1 transactions

The operator builds every transaction as v1, on Solana and on the channel. It is an image
swap with no schema or program change, so rolling back is an image swap too.

- The Solana cluster must accept v1. Mainnet-beta does, and `solana-test-validator` turns
  on every feature unless started with `--deactivate-feature`.
- The admin and operator keys sign the raw message (`sign_message`), which memory, Vault
  and Turnkey all do.
- Anything outside the stack that reads the operator's transactions (monitoring, block
  explorers, scripts) must ask for `maxSupportedTransactionVersion: 1`, or its
  `getTransaction` and `getBlock` fail with -32015.
- The runbooks read a transaction's contents with `getTransaction` and
  `"maxSupportedTransactionVersion": 1`, since `solana confirm -v` may not show a v1
  transaction; they use `solana confirm` only for its status.
- Transfer-hook withdrawals parked `hook_unresolvable` whose reason says
  `the release is N bytes > 1232` fit now: re-arm them, as in
  [withdrawal_manual_review.md](docs/runbooks/withdrawal_manual_review.md).

## SBPF v3 programs

Since SIMD-0500 (devnet 2 December, mainnet 10 December 2026), the upgradeable loader
refuses to deploy or upgrade a program built as SBPF v0, v1 or v2. Programs already
deployed keep running.

- `make build` and `make build-devnet` in both program directories build v3. A `.so`
  from a release before this change is v0: to roll back, check out that tag and rebuild
  with `cd <program dir>/program && cargo-build-sbf --arch v3`.
- Check a binary before deploying: byte 48 of the ELF (`e_flags`) is 3 for v3.
  `od -An -tx1 -j48 -N1 target/deploy/private_channel_escrow_program.so` prints `03`.
- `cargo-build-sbf` 4.1 builds v3; Anza recommends 4.2 or later with platform-tools
  1.56.
- Program ids, accounts and instructions do not change. Compute use may differ slightly.

## Post-quantum SSH

Every deploy, compose and k3s, limits the host's sshd to post-quantum hybrid key
exchanges. It writes `/etc/ssh/sshd_config.d/01-pc-kex.conf`, checks it, reloads sshd and
logs in again from the control node. If any of that fails, it removes the file and stops.

- The host needs OpenSSH 8.5 or later. The control node and every client need 8.9 or
  later, or 8.5 to 8.8 with `KexAlgorithms +sntrup761x25519-sha512@openssh.com` in
  `~/.ssh/config`, since those know the hybrid but do not offer it by default. Check with
  `ssh -G <host> | grep kexalgorithms`. The deploy refuses a host or control node without a
  shared hybrid before touching sshd.
- Once it applies, these clients can no longer log in: OpenSSH on Debian 11 (8.4) and
  Ubuntu 20.04 (8.2); OpenSSH on RHEL or Rocky 9 (8.7) and macOS 12 (8.6) until the line
  above is added; and clients that are not OpenSSH, such as Paramiko (including Ansible's
  `paramiko` connection), libssh2, PuTTY before 0.78 and some cloud browser SSH consoles.
  They fail with `no matching key exchange method found`.
- `scripts/k3s-migrate-from-compose.sh` asks for the same hybrids, so the compose host it
  reads from needs OpenSSH 8.5 or later too.
- Teardown keeps the file. To undo it, delete it and run `systemctl reload ssh`.

## TLS on gateway and auth

Opt-in. 8899 and 8903 stay on plain HTTP until `tls_acme_name` (automatic, Let's Encrypt) or
`tls_cert` and `tls_key` (supplied) are set; until then the deploy warns off localnet. Once
set, the next deploy switches 8899 and 8903 to https, and clients still on `http://` get
connection errors until they switch.

1. Tell users and integrators the date, and that the URLs become `https://<ip or domain>:8899`
   and `https://<ip or domain>:8903`.
2. For `tls_acme_name`, open port 80 to the internet in the cloud firewall first: the first
   deploy gets the certificate during bootstrap and stops if Let's Encrypt cannot reach it.
3. Set it, see [TLS](private-channel-deploy/README.md#tls), and redeploy.

To go back, empty it and redeploy; ACME mode also removes lego's units from the host.

Every TLS link accepts only the post-quantum hybrid key exchange (X25519MLKEM768) by default.
With TLS on, 8899 and 8903 refuse classic-only clients and TLS 1.2. Even without it, the app's
outgoing connections (Solana RPC, Yellowstone, signers, `notify_webhook`) refuse a classic-only
server from this upgrade on. Before upgrading, check each outgoing peer with the new image; a
completed handshake means it accepts the hybrid:

```bash
docker run --rm --entrypoint openssl <new app image> s_client -connect <host>:<port> -servername <host> -groups X25519MLKEM768 -tls1_3 -brief </dev/null
```

On 2026-12-16 PagerDuty (`events.pagerduty.com`) and Vault before 1.19 did not;
[docs/PQC_TRACKER.md](docs/PQC_TRACKER.md) lists the peers checked. For one that does not,
set `tls_outgoing_openssl_accept_classic` (signers, Solana RPC, webhooks) and
`tls_outgoing_rustls_accept_classic` (Yellowstone, the gateway's whitelist RPC client) before
upgrading. For clients of 8899 and 8903 without the hybrid (OpenSSL before 3.5, so Node.js whose
`node -p process.versions.openssl` is older; Rust on rustls's ring provider), set
`tls_inbound_accept_classic`; with it on, the gateway's
`private_channel_gateway_tls_handshakes_total{group}` shows when it can go off again.

## Mints with more withdrawn than deposited

The escrow indexer now refuses to start when a mint has more withdrawn than deposited, and
sets the reconciliation halt. Earlier versions read that as nothing owed, which hid the
missing deposit rows. There is no schema or program change, so rolling back is an image swap.

Before upgrading, look for such mints in the indexer database:

```sql
-- drill: overdrawn_mints
SELECT mint, SUM(amount) AS net
  FROM (SELECT t.mint,
               CASE WHEN t.transaction_type = 'deposit' THEN t.amount
                    WHEN t.status = 'completed' OR r.withdrawal_nonce IS NOT NULL
                    THEN -LEAST(COALESCE(r.amount, t.amount), t.amount)
                    ELSE 0 END AS amount
          FROM transactions t
          LEFT JOIN observed_releases r ON r.withdrawal_nonce = t.withdrawal_nonce) ledger
 GROUP BY mint
HAVING SUM(amount) < 0;
```

If it finds one, do the
[repair](docs/runbooks/reconciliation_halt_runbook.md#repair-a-ledger-with-more-withdrawn-than-deposited)
on the old version, then upgrade normally. The old startup check ignores negative totals, so
in step 9 of the repair rerun the query once the escrow indexer has caught up, before
starting the operators.

If the escrow indexer didn't start at or before the instance's creation slot, run the escrow
resync before upgrading, even if the query finds nothing.

Both the repair and the resync refuse on a truncated channel, so first run the
`getFirstAvailableBlock` check at the end of
[step 1](docs/runbooks/reconciliation_halt_runbook.md#1-set-a-halt-then-rule-out-a-drain) of
the repair. If the result is not `0`, [escalate](docs/runbooks/_escalation.md) before upgrading.

## Rehearsal

Before the first upgrade on a shared environment, rehearse on devnet: deploy N, run a
reduced smoke test, deploy N+1, roll back to N, and confirm the PITR fence and the
blockhash window checks pass on both transitions.
