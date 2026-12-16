#!/usr/bin/env bash
# Step 16c: ACME. Pebble (Let's Encrypt's test CA) runs on the host network. A deploy with
# tls_acme_name set to the host IP gets a 6-day IP certificate through lego and HTTP-01 on
# port 80 and serves it on 8899 and 8903; lego runs as pc-acme and nothing listens on port 80
# between checks; a forced renewal reaches both ports with no gateway or auth restart. Ends back
# on plain HTTP with the ACME units removed.
. "$(dirname "$0")/lib.sh"
progress "STEP $STEP ($E2E_PROFILE) ACME certificate on the public ports"
PEBBLE_VERSION=2.10.3
inst_args=(-e reset_state=false -e validator_reset=false)
[[ -n "${INSTANCE:-}" ]] && inst_args+=(-e "escrow_instance_id=$INSTANCE")
deploy() { local name="$1"; shift; sync_repo; playbook "$STEP-$name" k3s.yml "${inst_args[@]}" "$@" || die "deploy $name failed (logs/$STEP-$name.log)"; }
code() { ctl "curl -s -m 5 -o /dev/null -w '%{http_code}' $*" || true; }
# Issuer and serial of the certificate port $1 serves, read in its own pod: the image's openssl
# (3.5) does the hybrid both ports require by default, which the control node's may not.
served() {
  local svc=gateway
  [[ "$1" == 8903 ]] && svc=auth
  hk -n $NS exec "deploy/$svc" -c "$svc" -- sh -c "echo | openssl s_client -connect localhost:$1 2>/dev/null | openssl x509 -noout -issuer -serial" || true
}
pods() { hk -n $NS get pods -l 'app.kubernetes.io/name in (gateway,auth)' -o jsonpath='{range .items[*]}{.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort; }
trap 'hk delete namespace pc-e2e-acme --ignore-not-found --wait=false >/dev/null 2>&1 || true' EXIT

# lego reaches Pebble at localhost:14000 and trusts its test CA; Pebble checks the host IP on port 80.
curl -fsSL "https://raw.githubusercontent.com/letsencrypt/pebble/v$PEBBLE_VERSION/test/certs/pebble.minica.pem" \
  -o "$RUN/pebble-ca.pem" 2>>"$LOG" || die "cannot fetch Pebble's test CA"
ctl "cat > /tmp/pebble-ca.pem" <"$RUN/pebble-ca.pem"
hk apply -f - >>"$LOG" 2>&1 <<EOF || die "cannot start Pebble"
apiVersion: v1
kind: Namespace
metadata: { name: pc-e2e-acme }
---
apiVersion: v1
kind: ConfigMap
metadata: { name: pebble, namespace: pc-e2e-acme }
data:
  pebble.json: |
    {"pebble": {"listenAddress": "0.0.0.0:14000", "managementListenAddress": "127.0.0.1:15000",
      "certificate": "test/certs/localhost/cert.pem", "privateKey": "test/certs/localhost/key.pem",
      "httpPort": 80, "tlsPort": 443, "ocspResponderURL": "", "externalAccountBindingRequired": false,
      "keyAlgorithm": "ecdsa",
      "profiles": {"default": {"description": "default", "validityPeriod": 7776000},
                   "shortlived": {"description": "6 days", "validityPeriod": 518400}}}}
---
apiVersion: v1
kind: Pod
metadata: { name: pebble, namespace: pc-e2e-acme }
spec:
  hostNetwork: true
  containers:
  - name: pebble
    image: ghcr.io/letsencrypt/pebble:$PEBBLE_VERSION
    args: [ -config, /config/pebble.json ]
    env: [ { name: PEBBLE_VA_NOSLEEP, value: "1" }, { name: PEBBLE_WFE_NONCEREJECT, value: "0" } ]
    volumeMounts: [ { name: config, mountPath: /config } ]
  volumes: [ { name: config, configMap: { name: pebble } } ]
EOF
hk -n pc-e2e-acme wait --for=condition=Ready pod/pebble --timeout=180s >>"$LOG" 2>&1 || die "Pebble did not become ready"

deploy acme -e "tls_acme_name=$E2E_HOST_IP" -e tls_acme_server=https://localhost:14000/dir \
  -e tls_acme_ca_file=/tmp/pebble-ca.pem
for port in 8899 8903; do
  s="$(served "$port")"
  grep -q 'Pebble' <<<"$s" || die "$port does not serve the ACME certificate: $s"
done
ok "deploy with tls_acme_name got an IP certificate through lego and serves it on 8899 and 8903"

[[ "$(onhost "systemctl show -p User --value pc-acme.service")" == pc-acme ]] || die "lego does not run as pc-acme"
[[ -z "$(onhost "ss -Htln 'sport = :80'")" ]] || die "something listens on port 80 between checks"
ok "lego runs as pc-acme, and port 80 has no listener between checks"

# Force a renewal through the unit itself, the way the deploy does after an issuer change:
# /etc/pc-acme/once.env adds --renew-force --no-random-sleep to one run.
before_serial="$(served 8899 | grep serial)"
before_pods="$(pods)"
[[ -n "$before_pods" ]] || die "no gateway or auth pods found"
onhost "printf 'PC_ACME_FLAGS=--renew-force --no-random-sleep\n' >/etc/pc-acme/once.env; systemctl start pc-acme.service; rc=\$?; rm -f /etc/pc-acme/once.env; exit \$rc" \
  >>"$LOG" 2>&1 || die "the forced renewal failed (journalctl -u pc-acme.service on the host)"
renewed() { for port in 8899 8903; do s="$(served "$port" | grep serial)"; [[ -n "$s" && "$s" != "$before_serial" ]] || return 1; done; }
wait_for 240 renewed || die "8899 and 8903 still serve the old ACME certificate"
[[ "$(pods)" == "$before_pods" ]] || die "the ACME renewal restarted gateway or auth"
ok "a forced ACME renewal is served on 8899 and 8903 with no restart"

deploy off
for port in 8899 8903; do
  c="$(code "http://$E2E_HOST_IP:$port/health")"
  [[ "$c" == 200 ]] || die "plain HTTP did not come back on $port ($c)"
done
[[ -z "$(onhost "systemctl list-unit-files 'pc-acme*' --no-legend")" ]] || die "the ACME units are still installed"
onhost "test ! -e /var/lib/pc-acme && ! id pc-acme" >/dev/null 2>&1 || die "the ACME keys or the pc-acme user are still there"
ok "back on plain HTTP; ACME units, keys and user removed"
pass
