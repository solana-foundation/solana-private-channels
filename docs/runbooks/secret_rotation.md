# Runbook - Secret Rotation

How to rotate every secret of a stack deployed with `private-channel-deploy`. Signing
keys (channel admin, withdraw operator, `Instance.admin`) are on-chain identities and
have their own runbook: [`key_rotation.md`](key_rotation.md).

## How secrets reach the stack

- The source of truth is `private-channel-deploy/secrets.yml` (file backend) or a Doppler
  config (Doppler backend). See the deploy README, "Secrets backends".
- Each deploy writes every container's secrets to
  `{{ host_data_dir }}/secrets/<service>/<KEY>` on the host: a root-owned 0700 parent,
  0755 service dirs and 0444 files. Each container mounts only its own dir at
  `/run/secrets`. The rendered `.env` keeps the keys but no values.
- Each service carries a `secrets-rev` label derived from its secret values. A changed
  secret changes the label, and the deploy recreates the services that need a restart to
  use it. Postgres passwords and the Grafana admin password are applied live instead (see
  [Postgres](#postgres) and [Grafana](#grafana-admin)).
- So every rotation is: change the value at the source, then redeploy.

```bash
cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
```

Check what a container reads, as root on the host:

```bash
sudo ls -l {{ host_data_dir }}/secrets/<service>/
docker inspect -f '{{ index .Config.Labels "secrets-rev" }}' private-channel-<service>
```

## `scripts/rotate-secret.sh`

```
scripts/rotate-secret.sh <key> [--backend file|doppler --project P --config C]
                               [--value-stdin] [--finish] [--secrets-file PATH]
```

- **Generated keys** get a fresh random value: `openssl rand -hex 16` for the Postgres
  passwords and `grafana_admin_password`, `scripts/jwt-keypair.sh` for `jwt_signing_key`.
- **Supplied keys** (tokens, webhooks, provider URLs, signer secrets) are refused without
  `--value-stdin`. The value is read from stdin, and refused if empty or containing a
  newline.
- **File backend** (default): edits `private-channel-deploy/secrets.yml` in place, or
  `--secrets-file PATH`. Only the target line changes (a JWT stage also sets
  `jwt_public_key` and `jwt_public_key_previous`), the value is written as a
  single-quoted YAML scalar, and the file stays 0600. A key that is not in the file yet
  is appended.
- **Doppler backend**: `--backend doppler --project P --config C`, both required. It runs
  `doppler secrets set` with the value on stdin and `DOPPLER_TOKEN` unset, so it uses
  your own `doppler login`, which needs write access. The deploy still reads with its
  read-only service token. Doppler names are the upper-case key, except `notify_webhook`
  (`ALERT_WEBHOOK_URL`) and `alert_webhook_url` (`GRAFANA_ALERT_WEBHOOK_URL`).
- No value reaches a command line or the output. The script ends by printing the
  redeploy command.

Examples:

```bash
# Generated value, file backend
scripts/rotate-secret.sh postgres_runtime_password

# Generated value, Doppler backend
scripts/rotate-secret.sh postgres_runtime_password --backend doppler --project <project> --config <config>

# Supplied value: read it without echo, then pipe it in
read -rs NEW && printf '%s' "$NEW" | scripts/rotate-secret.sh ghcr_token --value-stdin; unset NEW
```

## Every secret

| Key (Doppler name) | Kind | Read by | Notes |
|---|---|---|---|
| `postgres_password` | generated | primary and replica | Primary superuser. See [Postgres](#postgres) |
| `postgres_replication_password` | generated | primary, replica, `pg-backup-primary` | Replicator. See [Postgres](#postgres) |
| `postgres_runtime_password` | generated | write-node, read-node, streamer (localnet) | |
| `postgres_auth_runtime_password` | generated | auth | |
| `postgres_auth_owner_password` | generated | auth-migrate | |
| `postgres_gateway_password` | generated | gateway | |
| `postgres_monitoring_password` | generated | primary postgres-exporter | |
| `postgres_grafana_password` | generated | Grafana datasource | Indexer cluster |
| `postgres_indexer_password` | generated | indexers, operators, streamer (localnet), `pg-backup-indexer`, indexer exporter | Indexer cluster superuser |
| `jwt_signing_key` (`JWT_SIGNING_KEY`) | generated | auth | See [JWT](#jwt) |
| `jwt_public_key` (`JWT_PUBLIC_KEY`) | set by the script | gateway, auth | Generated with `jwt_signing_key` |
| `jwt_public_key_previous` (`JWT_PUBLIC_KEY_PREVIOUS`) | set by the script | gateway, auth | Only during a JWT rotation |
| `grafana_admin_password` | generated | Grafana | See [Grafana](#grafana-admin) |
| `ghcr_token` | supplied | control node and the pull only | See [GHCR](#ghcr-pat) |
| `notify_webhook` (`ALERT_WEBHOOK_URL`) | supplied | indexers, operators, report phase | See [Webhooks](#webhooks) |
| `alert_webhook_url` (`GRAFANA_ALERT_WEBHOOK_URL`) | supplied | Grafana contact point | See [Webhooks](#webhooks) |
| `rpc_url` (`RPC_URL`) | supplied | indexer-solana, both operators | Off localnet only. See [Provider URLs](#provider-urls-and-yellowstone) |
| `fallback_rpc_url` (`FALLBACK_RPC_URL`) | supplied | indexer-solana, withdraw operator | Off localnet only |
| `gateway_whitelist_rpc_url` (`GATEWAY_WHITELIST_RPC_URL`) | supplied | gateway | |
| `yellowstone_token` | supplied | indexer-solana | Off localnet only |
| `admin_vault_token`, `operator_vault_token` | supplied | operators | See [Signer secrets](#signer-secrets) |
| `admin_turnkey_api_private_key`, `operator_turnkey_api_private_key` | supplied | operators | |
| `admin_privy_app_secret`, `operator_privy_app_secret` | supplied | operators | |
| `tls_cert`, `tls_key` (`TLS_CERT`, `TLS_KEY`) | supplied, not in the script | gateway, auth | See [TLS certificate](#tls-certificate) |
| `escrow_confidential_keys` (`ESCROW_CONFIDENTIAL_KEYS`) | supplied, not in the script | indexer-solana, both operators | Never rotate once an escrow account is configured: deposits would become unreadable. See [confidential_transfers.md](confidential_transfers.md) |

`ghcr_user` is not rotated by the script: change it by hand together with the token.
`backup_s3_access_key_id` and `backup_s3_secret_access_key` (k3s backups only) are not
rotated by the script either: change them by hand.
Doppler `ADMIN_KEYPAIR` and `OPERATOR_KEYPAIR` are signing keys, see
[`key_rotation.md`](key_rotation.md).

## Postgres

```bash
scripts/rotate-secret.sh <postgres key>
cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
```

Every deploy applies all passwords to the running clusters before the services start, over
the containers' trusted local socket, so the old password is never needed:

- the five primary service logins, from `init-auth-roles.sql`;
- the primary superuser (`postgres_password`) and replicator
  (`postgres_replication_password`), with `ALTER ROLE`;
- the indexer superuser (`postgres_indexer_password`) and the Grafana login on the
  indexer cluster.

Before and after the full `up`, when the replica accepts connections, the deploy writes the
new replicator password to a 0600 passfile in the replica's PGDATA (`primary_conninfo`
points at it) and restarts the walreceiver, so streaming reconnects with the new password. The services that
read a rotated password, `pg-backup-*` included, are recreated by their `secrets-rev`
label.

Check after a replicator rotation:

```bash
docker exec private-channel-postgres-replica psql -U <postgres_user> -d postgres -tAc 'SELECT status FROM pg_stat_wal_receiver'
docker exec private-channel-postgres-primary psql -U <postgres_user> -d <postgres_db> -tAc 'SELECT count(*) FROM pg_stat_replication'
```

The first should print `streaming`, the second at least `1`.

On a raw compose stack, `make docker-up` and its variants apply the service logins, the
indexer and Grafana logins and the Grafana admin through `scripts/migrate-stack.sh`, but
not the superuser or replicator password and not the replica's passfile.

`rotate-secret.sh` edits only `secrets.yml` or Doppler. On raw compose, put the new value
in `.env` under the upper-case name (a scratch file through `--secrets-file` generates it;
a JWT stage sets `JWT_SIGNING_KEY`, `JWT_PUBLIC_KEY` and `JWT_PUBLIC_KEY_PREVIOUS`, and
`--finish` blanks the last) and run `make docker-up`. For the replicator, also apply it by hand, or `pg-backup-primary`
fails with `password authentication failed for user "replicator"` and the replica breaks
at its next reconnect, since `primary_conninfo` still holds the old password. The value
goes through the environment, never a command line. Restart the replica rather than
`pg_reload_conf()`: a reload logs the new `primary_conninfo`, password included.

```bash
NEW="$(. scripts/env-resolve.sh && resolve_var POSTGRES_REPLICATION_PASSWORD .env)"
printf '%s\n' '\set pw `printenv PW`' "ALTER ROLE <replication_user> PASSWORD :'pw';" \
  | PW="$NEW" docker exec -i -e PW private-channel-postgres-primary psql -U <postgres_user> -d postgres
# conninfo syntax: quote the password and escape its \ and ' so spaces survive.
PW="$NEW" docker exec -i -e PW private-channel-postgres-replica psql -U <postgres_user> -d postgres <<'SQL'
\set pw `printenv PW`
SELECT format('user=<replication_user> password=''%s'' host=postgres-primary port=5432',
  replace(replace(:'pw', '\', '\\'), '''', '\''')) AS ci \gset
ALTER SYSTEM SET primary_conninfo = :'ci';
SQL
unset NEW
docker restart private-channel-postgres-replica private-channel-pg-backup-primary
```

Then run the two checks above, and check `pg-backup-primary` logs `Backup complete`. The
superuser (`POSTGRES_PASSWORD`) takes the same `ALTER ROLE <postgres_user>` on the primary;
the replica reads it only to reach the primary at start.

## JWT

Auth signs tokens with `jwt_signing_key` (Ed25519, 24 h lifetime); auth and the gateway
verify them with `jwt_public_key`. Only auth holds the signing key. During a rotation
`jwt_public_key_previous` holds the old public key, and tokens signed for either are
accepted.

**Routine rotation** (nobody is logged out):

1. Stage it. A new keypair is generated and the current public key moves to
   `jwt_public_key_previous`. Refused if a previous key is already set.

   ```bash
   scripts/rotate-secret.sh jwt_signing_key [--backend doppler --project P --config C]
   cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
   ```

2. Wait at least 24 hours, so every token signed with the old key has expired.
3. Finish it. `jwt_public_key_previous` is cleared (deleted in Doppler). Refused if it is
   already empty.

   ```bash
   scripts/rotate-secret.sh jwt_signing_key --finish [--backend doppler --project P --config C]
   cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
   ```

Until step 3, any token signed with the old signing key is accepted, including tokens
newly forged with it if it leaked.

**After a signing key leak**, do a hard cut, with no deploy until the last step:

1. `--finish`, if a rotation is in progress (the stage refuses to run otherwise).
2. Stage a new keypair.
3. `--finish`, so the leaked key is not kept as the previous one.
4. Deploy once.

A deploy after the stage alone would keep accepting tokens signed with the leaked key.
Every issued token stops working at once and users log in again.

After a gateway compromise, do a hard cut too. The gateway holds no signing key, but it
saw every live token it relayed, and those stay valid for up to 24 hours.

Preflight, auth and the gateway refuse a previous key equal to the current one, or
without a current one.

## Grafana admin

```bash
scripts/rotate-secret.sh grafana_admin_password
cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
```

Grafana applies its admin password only when it creates the admin user, so the monitoring
phase resets the stored password on every deploy. Log in as `admin` with the new value.

## TLS certificate

With `tls_acme_name`, lego renews on its own and nothing here applies. After a key leak, force a
new key and certificate on the host: `sudo rm -rf /var/lib/pc-acme/certificates`, then
`sudo systemctl start pc-acme.service`. If `tls-cert-renewal-failing` fires,
`journalctl -u pc-acme.service` says why; port 80 must be reachable from the internet.

With `tls_cert` and `tls_key`, renew before the `tls-cert-expiring` alert (14 days left), or
after a key leak:

1. Get the new chain and key: PEM, chain leaf first, key unencrypted.
2. Replace `tls_cert` and `tls_key` together, by hand (YAML blocks in `secrets.yml`, or
   Doppler `TLS_CERT` and `TLS_KEY`). The script does not handle them.
3. Redeploy. Nothing restarts: gateway and auth serve the new pair to new connections within
   about a minute (a few on k3s). A pair that does not load is refused with a warning in
   their logs, and the old one stays.
4. Check: `openssl s_client -connect <domain>:8899 </dev/null | openssl x509 -noout -enddate`.

## GHCR PAT

1. Create a new classic PAT with exactly `read:packages`, ideally on an org-scoped bot
   account. Fine-grained `github_pat_` tokens and any other scope set are refused.
2. `read -rs NEW && printf '%s' "$NEW" | scripts/rotate-secret.sh ghcr_token --value-stdin; unset NEW`
3. Redeploy. Preflight checks the scopes with GitHub (it only warns when GitHub does not
   answer 200 or 401), and the pull uses the token from a
   throwaway docker config, so the new token takes effect on this deploy.
4. Revoke the old PAT on GitHub.

## Webhooks

Webhook URLs carry their own credential.

- `notify_webhook` (Doppler `ALERT_WEBHOOK_URL`, `NOTIFY_WEBHOOK` also accepted): the
  indexers' and operators' row alerts, the escrow operator's reconciliation halts, and
  the deploy report.
- `alert_webhook_url` (Doppler `GRAFANA_ALERT_WEBHOOK_URL`): Grafana's contact point.
  Empty keeps the no-op default.

```bash
read -rs NEW && printf '%s' "$NEW" | scripts/rotate-secret.sh notify_webhook --value-stdin; unset NEW
cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
```

Revoke the old URL at the provider after the deploy. A test alert from Grafana
(Alerting, Contact points, Test) confirms the contact point.

## Provider URLs and Yellowstone

`rpc_url`, `fallback_rpc_url` and `gateway_whitelist_rpc_url` usually carry a provider API
key, and `yellowstone_token` is one.

```bash
read -rs NEW && printf '%s' "$NEW" | scripts/rotate-secret.sh rpc_url --value-stdin; unset NEW
cd private-channel-deploy && ansible-playbook deploy.yml -l <group>
```

- A value in `secrets.yml` overrides the same key in `vars/<env>.yml`. A non-empty Doppler
  value does too; an empty one keeps the vars value.
- On localnet `rpc_url` and `fallback_rpc_url` point at the bundled validator and are not
  secret files; `gateway_whitelist_rpc_url` still is, when set.
- Issue the new provider key before rotating and revoke the old one after the deploy,
  so the indexer and operators never run without a working endpoint.

## Signer secrets

The Vault token, Turnkey API private key or Privy app secret of a remote signer. The
signing key itself does not change, so nothing happens on chain.

1. Issue the new credential at the provider (a new Vault token with the same policy, a new
   Turnkey API key pair, a new Privy app secret).
2. `read -rs NEW && printf '%s' "$NEW" | scripts/rotate-secret.sh admin_vault_token --value-stdin; unset NEW`
   (or the operator, Turnkey or Privy key). A new Turnkey API key pair also changes
   `<role>_turnkey_api_public_key` in vars.
3. Redeploy. Only the operators that read it are recreated.
4. Revoke the old credential.
