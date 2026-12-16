#!/usr/bin/env bash
set -euo pipefail

# Compose contract for secret files, via `docker compose config` (no daemon needed):
#   1. no secret reaches the config (env, command, labels, entrypoint);
#   2. each service mounts only secrets/<itself>, and its _FILE set is its secret_files;
#   3. operator-solana has no OPERATOR_* signer var; the withdraw operator has its own,
#      for each of the 4 backends;
#   4. raw compose (no override) still matches the config from before secret files,
#      apart from the listed, intended changes;
#   5. the replica command parses and carries no secret;
#   6. with a TLS certificate, gateway and auth read it from files and probe over https.
# The .env and override are rendered from the real templates with sentinel secrets.
# Needs ansible-playbook, docker compose and jq; skips without them, except in CI.
# Run from the repo root: ./scripts/tests/compose-secrets.test.sh

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
# shellcheck source=scripts/tests/deploy-test-lib.sh
. "$REPO/scripts/tests/deploy-test-lib.sh"

for tool in ansible-playbook jq; do
  command -v "$tool" >/dev/null || { skip "compose-secrets ($tool missing)"; exit 0; }
done
docker compose version >/dev/null 2>&1 || { skip "compose-secrets (docker compose missing)"; exit 0; }

deploy_test_setup
sentinel_secrets "$D/secrets.yml"
FIX="$REPO/scripts/tests/fixtures/compose-golden"
INSTANCE=7HgtQ4VcSZJDtzUBQbjqMWcSr5dauigbqRFqpQMK8pwz
ADMIN_PUB=AdminRemote1111111111111111111111111111111
OPERATOR_PUB=OperRemote11111111111111111111111111111111

# Renders .env, the override and the evaluated secret_files map for one setup:
# render_setup <name> <network> [ansible args].
render_setup() {
  local name="$1" network="$2"
  shift 2
  local out="$TMP/$name"
  mkdir -p "$out"
  cat >"$TMP/render-$name.yml" <<EOF
- hosts: localhost
  gather_facts: false
  vars_files: [ "$D/vars/common.yml", "$D/vars/dev.yml", "$D/secrets.yml" ]
  tasks:
  - ansible.builtin.template: { src: "$D/templates/env.j2", dest: "$out/.env" }
  - ansible.builtin.template: { src: "$D/templates/compose.yml.j2", dest: "$out/override.yml" }
  - ansible.builtin.copy: { content: "{{ secret_files | to_json }}", dest: "$out/secret_files.json" }
    no_log: true
EOF
  playbook "$out/render.log" "$TMP/render-$name.yml" -e image_tag=t -e image_registry=reg.invalid/o \
    -e network="$network" -e "host_data_dir=$TMP/host" -e escrow_instance_id=$INSTANCE \
    -e pc_admin_pubkey=$ADMIN_PUB -e pc_operator_pubkey=$OPERATOR_PUB \
    -e pc_admin_private_key=SNTLmemadminkey -e pc_operator_private_key=SNTLmemoperatorkey \
    -e "_secrets_rev={}" "$@" || { fail "render $name"; tail -20 "$out/render.log" >&2; return 1; }
  printf 'SNTLmemadminkey\nSNTLmemoperatorkey\n' >>"$TMP/sentinels.txt"
  local file=docker-compose.yml
  [[ $network != localnet ]] && file=docker-compose.devnet.yml
  (cd "$REPO" && docker compose -p pc-test --env-file versions.env --env-file "$out/.env" \
    -f "$file" -f "$out/override.yml" --profile auth config --format json) >"$out/config.json" 2>"$out/config.err" \
    || { fail "compose config $name: $(cat "$out/config.err")"; return 1; }
}

check_setup() {
  local name="$1" out="$TMP/$1"
  # 1. No sentinel anywhere in the resolved config.
  assert_no_sentinel "$name compose config" "$out/config.json"
  # 2. Mounts and _FILE sets.
  python3 - "$out/config.json" "$out/secret_files.json" "$TMP/host" <<'PY' || fail "$name: mounts or _FILE sets wrong"
import json, sys
cfg = json.load(open(sys.argv[1]))["services"]
want = json.load(open(sys.argv[2]))
host = sys.argv[3]
bad = []
for svc, c in cfg.items():
    files = sorted(i["key"] for i in want.get(svc, []) if i["value"])
    env = sorted(k[:-5] for k in (c.get("environment") or {}) if k.endswith("_FILE") and (c["environment"][k] or "").startswith("/run/secrets/"))
    if svc in want and env != files:
        bad.append(f"{svc}: _FILE {env} != secret_files {files}")
    mounts = [v for v in c.get("volumes", []) if v.get("target") == "/run/secrets"]
    srcs = [m["source"] for m in mounts]
    if svc in want and srcs != [f"{host}/secrets/{svc}"]:
        bad.append(f"{svc}: /run/secrets from {srcs}")
    if svc in want and mounts and not mounts[0].get("read_only"):
        bad.append(f"{svc}: secrets mount is writable")
    for m in c.get("volumes", []):
        if "/secrets/" in (m.get("source") or "") and m.get("source") != f"{host}/secrets/{svc}":
            bad.append(f"{svc}: mounts another service's secrets {m['source']}")
if bad:
    print("\n".join(bad), file=sys.stderr)
    sys.exit(1)
PY
  # 3. Operator signer vars.
  if jq -e '.services["operator-solana"].environment | keys | map(select(test("^OPERATOR_(SIGNER|PRIVATE_KEY|VAULT_|TURNKEY_|PRIVY_)"))) | length > 0' \
    "$out/config.json" >/dev/null; then
    fail "$name: operator-solana carries an OPERATOR_* signer var"
  fi
  # 5. Replica command parses as bash once compose's $$ escape is undone.
  jq -r '.services["postgres-replica"].command[2]' "$out/config.json" | sed 's/\$\$/$/g' >"$out/replica.sh"
  bash -n "$out/replica.sh" || fail "$name: replica command does not parse"
}

# Per backend, the withdraw operator gets exactly that backend's OPERATOR_* vars.
# shellcheck disable=SC2034 # read via ${!keys}
SIGNER_KEYS_memory="PRIVATE_KEY"
# shellcheck disable=SC2034 # read via ${!keys}
SIGNER_KEYS_vault="VAULT_ADDR VAULT_TOKEN VAULT_KEY_NAME VAULT_PUBKEY"
# shellcheck disable=SC2034 # read via ${!keys}
SIGNER_KEYS_turnkey="TURNKEY_API_PUBLIC_KEY TURNKEY_API_PRIVATE_KEY TURNKEY_ORGANIZATION_ID TURNKEY_PRIVATE_KEY_ID TURNKEY_PUBKEY"
# shellcheck disable=SC2034 # read via ${!keys}
SIGNER_KEYS_privy="PRIVY_APP_ID PRIVY_APP_SECRET PRIVY_WALLET_ID"
for backend in memory vault turnkey privy; do
  vars=(-e "admin_signer=$backend" -e "operator_signer=$backend")
  for role in admin operator; do
    vars+=(-e "${role}_vault_addr=https://vault.invalid" -e "${role}_vault_key_name=k" -e "${role}_pubkey=$ADMIN_PUB"
      -e "${role}_turnkey_api_public_key=pk" -e "${role}_turnkey_organization_id=org" -e "${role}_turnkey_private_key_id=kid"
      -e "${role}_privy_app_id=app" -e "${role}_privy_wallet_id=wal")
  done
  render_setup "devnet-$backend" devnet "${vars[@]}" || continue
  check_setup "devnet-$backend"
  keys="SIGNER_KEYS_$backend"
  want="$(for k in ${!keys}; do echo "OPERATOR_$k"; done | sort | tr '\n' ' ')"
  # Base compose keeps a blank OPERATOR_PRIVATE_KEY, which a remote backend never reads.
  got="$(jq -r '.services["operator-private-channel"].environment | to_entries[] | select(.value != "" and .value != null) | .key | select(test("^OPERATOR_(PRIVATE_KEY|VAULT_|TURNKEY_|PRIVY_)"))' \
    "$TMP/devnet-$backend/config.json" | sed 's/_FILE$//' | sort -u | tr '\n' ' ')"
  [[ "$want" == "$got" ]] || fail "devnet-$backend: withdraw operator OPERATOR_* '$got' != '$want'"
  [[ "$(jq -r '.services["operator-private-channel"].environment.OPERATOR_SIGNER' "$TMP/devnet-$backend/config.json")" == "$backend" ]] \
    || fail "devnet-$backend: OPERATOR_SIGNER is not $backend"
done
render_setup localnet localnet && check_setup localnet
echo "ok: rendered compose (1, 2, 3, 5)"

# TLS: manual or ACME, gateway and auth read the pair from /run/tls, mounted read-only from the
# host's TLS dir and never from their secrets, and their healthchecks speak https. Without TLS
# (every setup above), none of that.
check_tls() {
  local name="$1" config="$TMP/$1/config.json"
  for svc in gateway auth; do
    [[ "$(jq -r ".services.$svc.environment.TLS_CERT_FILE" "$config")" == /run/tls/tls.crt ]] \
      || fail "$name: $svc TLS_CERT_FILE is not /run/tls/tls.crt"
    [[ "$(jq -r ".services.$svc.environment.TLS_KEY_FILE" "$config")" == /run/tls/tls.key ]] \
      || fail "$name: $svc TLS_KEY_FILE is not /run/tls/tls.key"
    jq -e --arg src "$TMP/host/tls/live" ".services.$svc.volumes[] | select(.target == \"/run/tls\" and .source == \$src and .read_only)" \
      "$config" >/dev/null || fail "$name: $svc does not mount the TLS dir read-only at /run/tls"
    jq -r ".services.$svc.healthcheck.test[1]" "$config" | grep -q 'https://localhost' \
      || fail "$name: $svc healthcheck is not https"
  done
  if jq -e '[.[][] | .key] | any(startswith("TLS_"))' "$TMP/$name/secret_files.json" >/dev/null; then
    fail "$name: the TLS pair is in secret_files"
  fi
}
tls_vars="$(jq -cn '{tls_cert: "-----BEGIN CERTIFICATE-----\nSNTLtlscert\n-----END CERTIFICATE-----",
  tls_key: "-----BEGIN PRIVATE KEY-----\nSNTLtlskey\n-----END PRIVATE KEY-----"}')"
printf 'SNTLtlscert\nSNTLtlskey\n' >>"$TMP/sentinels.txt"
render_setup devnet-tls devnet -e "$tls_vars" && check_setup devnet-tls && check_tls devnet-tls
render_setup devnet-acme devnet -e tls_acme_name=203.0.113.7 && check_setup devnet-acme && check_tls devnet-acme
for svc in gateway auth; do
  if jq -e ".services.$svc.environment | has(\"TLS_CERT_FILE\") or has(\"TLS_KEY_FILE\")" "$TMP/localnet/config.json" >/dev/null; then
    fail "localnet: $svc reads TLS files without a certificate"
  fi
  if jq -e ".services.$svc.volumes[]? | select(.target == \"/run/tls\")" "$TMP/localnet/config.json" >/dev/null; then
    fail "localnet: $svc mounts /run/tls without a certificate"
  fi
  if jq -r ".services.$svc.healthcheck.test[1]" "$TMP/localnet/config.json" | grep -q 'https://'; then
    fail "localnet: $svc healthcheck is https without a certificate"
  fi
done
echo "ok: TLS files and healthchecks"

# The three accept-classic switches reach exactly the services they govern, and are off by
# default: the binaries and the image's OPENSSL_CONF then offer only the hybrid.
if render_setup devnet-classic devnet -e tls_acme_name=203.0.113.7 -e tls_inbound_accept_classic=true \
  -e tls_outgoing_rustls_accept_classic=true -e tls_outgoing_openssl_accept_classic=true; then
  config="$TMP/devnet-classic/config.json"
  has_env() { [[ "$(jq -r ".services[\"$1\"].environment[\"$2\"] // empty" "$config")" == "$3" ]]; }
  for svc in gateway auth; do
    has_env "$svc" TLS_ACCEPT_CLASSIC 1 || fail "devnet-classic: $svc lacks TLS_ACCEPT_CLASSIC=1"
  done
  for svc in gateway indexer-solana indexer-private-channel operator-solana operator-private-channel; do
    has_env "$svc" TLS_OUTGOING_ACCEPT_CLASSIC 1 || fail "devnet-classic: $svc lacks TLS_OUTGOING_ACCEPT_CLASSIC=1"
  done
  has_env write-node TLS_OUTGOING_ACCEPT_CLASSIC "" || fail "devnet-classic: write-node has TLS_OUTGOING_ACCEPT_CLASSIC"
  for svc in write-node read-node gateway auth indexer-solana operator-private-channel; do
    has_env "$svc" OPENSSL_CONF /etc/ssl/openssl.cnf || fail "devnet-classic: $svc lacks the stock OPENSSL_CONF"
  done
  has_env postgres-primary OPENSSL_CONF "" || fail "devnet-classic: postgres-primary has OPENSSL_CONF"
fi
if jq -e '[.services[].environment // {} | keys[]] | any(. == "TLS_ACCEPT_CLASSIC" or . == "TLS_OUTGOING_ACCEPT_CLASSIC" or . == "OPENSSL_CONF")' \
  "$TMP/devnet-acme/config.json" >/dev/null; then
  fail "devnet-acme: an accept-classic switch is on by default"
fi
echo "ok: accept-classic switches"

# 4. Raw compose dual mode against the golden config from before secret files.
# The intended changes are dropped from both sides and checked on their own.
# Compose versions differ on printing bind create_host_path, so it is dropped too.
normalize() {
  jq -S 'walk(if type == "object" then del(.create_host_path) else . end)
    | del(.services["postgres-replica"].command)
    | del(.services["operator-solana"].environment.OPERATOR_SIGNER, .services["operator-solana"].environment.OPERATOR_PRIVATE_KEY)
    | del(.services["operator-private-channel"].environment.OPERATOR_PRIVATE_KEY)
    | del(.services.gateway.environment | .JWT_SECRET, .JWT_SECRET_PREVIOUS, .JWT_PUBLIC_KEY, .JWT_PUBLIC_KEY_PREVIOUS, .GATEWAY_REQUIRE_JWT)
    | del(.services.auth.environment | .JWT_SECRET, .JWT_SECRET_PREVIOUS, .JWT_SIGNING_KEY, .JWT_PUBLIC_KEY, .JWT_PUBLIC_KEY_PREVIOUS)' "$1"
}
for name in local devnet; do
  file=docker-compose.yml
  [[ $name == devnet ]] && file=docker-compose.devnet.yml
  if ! (cd "$REPO" && env -i PATH="$PATH" HOME="$HOME" docker compose -f "$file" --env-file "$FIX/$name.env" \
    --profile auth config --format json) 2>"$TMP/golden-$name.err" | sed "s|$REPO|REPO|g" >"$TMP/now-$name.json"; then
    fail "raw $name compose config: $(cat "$TMP/golden-$name.err")"
    continue
  fi
  if ! diff <(normalize "$FIX/$name.json") <(normalize "$TMP/now-$name.json") >"$TMP/golden-$name.diff"; then
    fail "raw $name compose drifted from the golden config:"
    head -40 "$TMP/golden-$name.diff" >&2
  fi
  # Localnet keeps one key for both roles; devnet never hands the admin key to the release role.
  want=GOLDENadminkey
  [[ $name == devnet ]] && want=""
  [[ "$(jq -r '.services["operator-private-channel"].environment.OPERATOR_PRIVATE_KEY' "$TMP/now-$name.json")" == "$want" ]] \
    || fail "raw $name: withdraw OPERATOR_PRIVATE_KEY is not '$want'"
  for k in JWT_PUBLIC_KEY JWT_PUBLIC_KEY_PREVIOUS GATEWAY_REQUIRE_JWT; do
    [[ "$(jq -r ".services.gateway.environment.$k" "$TMP/now-$name.json")" == "" ]] || fail "raw $name: gateway $k is not blank"
  done
  # An env file from before key pairs still sets JWT_SECRET: the gateway must refuse to
  # start without JWT_PUBLIC_KEY rather than serve with RBAC off.
  required="$(cd "$REPO" && env -i PATH="$PATH" HOME="$HOME" JWT_SECRET=leftover docker compose -f "$file" \
    --env-file "$FIX/$name.env" --profile auth config --format json 2>/dev/null | jq -r '.services.gateway.environment.GATEWAY_REQUIRE_JWT')"
  [[ "$required" == 1 ]] || fail "raw $name: a leftover JWT_SECRET left GATEWAY_REQUIRE_JWT '$required'"
  # Raw mode reads the replica passwords from env at runtime, as before.
  jq -r '.services["postgres-replica"].command[2]' "$TMP/now-$name.json" | sed 's/\$\$/$/g' >"$TMP/raw-replica.sh"
  bash -n "$TMP/raw-replica.sh" || fail "raw $name: replica command does not parse"
  grep -q 'printf %s "$POSTGRES_PASSWORD"' "$TMP/raw-replica.sh" || fail "raw $name: replica no longer falls back to POSTGRES_PASSWORD"
done
echo "ok: raw compose golden (4)"

if [[ $failures -gt 0 ]]; then
  echo "$failures failure(s)" >&2
  exit 1
fi
echo "compose-secrets tests passed"
