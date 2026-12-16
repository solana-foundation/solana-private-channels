#!/usr/bin/env bash
# Step 16b: TLS on gateway 8899 and auth 8903 from a self-signed certificate. The deploy's
# health and sanity phases pass over https; both ports answer off-host and refuse plain HTTP;
# by default they serve the certificate to a client offering only X25519MLKEM768 and refuse a
# classic-only one, and the image's OpenSSL clients refuse a classic-only server; the blackbox
# still probes the gateway and exports the certificate expiry; a renewed certificate is served
# with no gateway or auth restart; the three accept-classic switches let classic peers through.
# Ends back on plain HTTP. Checks that need the hybrid run in the app pods (Debian 13 curl,
# OpenSSL 3.5), since the control node's OpenSSL may lack it.
. "$(dirname "$0")/lib.sh"
progress "STEP $STEP ($E2E_PROFILE) TLS on the public ports"
extra="$RUN/e2e-$E2E_PROFILE-secrets.extra.yml"
inst_args=(-e reset_state=false -e validator_reset=false)
[[ -n "${INSTANCE:-}" ]] && inst_args+=(-e "escrow_instance_id=$INSTANCE")
deploy() { local name="$1"; shift; sync_repo; playbook "$STEP-$name" k3s.yml "${inst_args[@]}" "$@" || die "deploy $name failed (logs/$STEP-$name.log)"; }
code() { ctl "curl -s -m 5 -o /dev/null -w '%{http_code}' $*" || true; }
in_pod() { local svc="$1"; shift; hk -n $NS exec "deploy/$svc" -c "$svc" -- "$@" || true; }
# HTTP code of $1's own port $2 over https, trusting only the certificate file $3 and checking
# that it names E2E_HOST_IP, the way an outside client does.
verified() {
  hk -n $NS exec -i "deploy/$1" -c "$1" -- sh -c "cat >/tmp/e2e-ca.crt && curl -s -m 5 -o /dev/null -w '%{http_code}' --cacert /tmp/e2e-ca.crt --connect-to $E2E_HOST_IP:$2:localhost:$2 https://$E2E_HOST_IP:$2/health" <"$3" || true
}

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj "/CN=$E2E_HOST_IP" \
  -addext "subjectAltName=IP:$E2E_HOST_IP" -keyout "$RUN/tls.key" -out "$RUN/tls.crt" 2>>"$LOG" || die "openssl failed"
{ echo "tls_cert: |"; sed 's/^/  /' "$RUN/tls.crt"; echo "tls_key: |"; sed 's/^/  /' "$RUN/tls.key"; } >"$extra"
# A step that fails midway must not leave TLS on for every later step's deploy.
trap 'rm -f "$extra"; hk -n default delete pod pc-e2e-classic-tls --ignore-not-found >/dev/null 2>&1 || true' EXIT
deploy on
ok "deploy with TLS passed its health and sanity phases over https"

for port in 8899 8903; do
  ctl "timeout 5 bash -c 'exec 3<>/dev/tcp/$E2E_HOST_IP/$port'" >>"$LOG" 2>&1 || die "$port is unreachable off-host"
  c="$(code "http://$E2E_HOST_IP:$port/health")"
  [[ "$c" == 000 ]] || die "plain HTTP on $port still answered $c"
done
ok "8899 and 8903 answer off-host and refuse plain HTTP"

for svc_port in gateway:8899 auth:8903; do
  svc="${svc_port%%:*}"; port="${svc_port#*:}"
  c="$(verified "$svc" "$port" "$RUN/tls.crt")"
  [[ "$c" == 200 ]] || die "$svc: https with the certificate answered $c"
  c="$(in_pod "$svc" curl -sk -m 5 --curves X25519MLKEM768 -o /dev/null -w '%{http_code}' "https://localhost:$port/health")"
  [[ "$c" == 200 ]] || die "$svc: a client offering only X25519MLKEM768 got $c"
  c="$(in_pod "$svc" curl -sk -m 5 --curves X25519 -o /dev/null -w '%{http_code}' "https://localhost:$port/health")"
  [[ "$c" == 000 ]] || die "$svc: a classic-only (X25519) client got $c by default"
done
ok "gateway and auth serve the certificate to a hybrid client and refuse a classic-only one by default"

prom() { hk -n pc-monitoring exec prometheus-pc-kps-prometheus-0 -c prometheus -- wget -qO- "http://localhost:9090/api/v1/query?query=$1"; }
wait_for 180 bash -c "$(declare -f prom hk); E2E_HOST='$E2E_HOST'; prom probe_ssl_earliest_cert_expiry | grep -q '\"value\"'" \
  || die "the blackbox exports no probe_ssl_earliest_cert_expiry"
# Only the gateway's blackbox target carries tls_profile. probe_success{tls_profile!=""}
gateway_probed() { prom 'probe_success%7Btls_profile%21%3D%22%22%7D' | grep -q '"1"\]'; }
wait_for 180 gateway_probed || die "the blackbox cannot probe the hybrid-only gateway"
ok "the blackbox probes the gateway (Go 1.24+ offers the hybrid) and exports the certificate expiry"

# A classic-only TLS server outside the namespace's NetworkPolicies, TLS 1.2 with an RSA
# certificate (RSA key exchange ignores Groups): OpenSSL clients in the image refuse it by
# default, and reach it with tls_outgoing_openssl_accept_classic below.
hk -n default run pc-e2e-classic-tls --image=alpine/openssl:3.5.10 --restart=Never --command -- sh -c \
  'openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=classic -keyout /tmp/k -out /tmp/c 2>/dev/null && exec openssl s_server -quiet -tls1_2 -accept 9443 -www -cert /tmp/c -key /tmp/k' \
  >>"$LOG" 2>&1 || die "cannot start the classic-only TLS server"
hk -n default wait --for=condition=Ready pod/pc-e2e-classic-tls --timeout=180s >>"$LOG" 2>&1 || die "the classic-only TLS server did not start"
classic_ip="$(hk -n default get pod pc-e2e-classic-tls -o jsonpath='{.status.podIP}')"
c="$(in_pod gateway curl -sk -m 5 -o /dev/null -w '%{http_code}' "https://$classic_ip:9443/")"
[[ "$c" == 000 ]] || die "an OpenSSL client reached a classic-only server ($c) by default"
ok "OpenSSL clients in the image refuse a classic-only server by default"

# The Secret volume updates in place and both services re-read their files.
pods() { hk -n $NS get pods -l 'app.kubernetes.io/name in (gateway,auth)' -o jsonpath='{range .items[*]}{.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort; }
before="$(pods)"
[[ -n "$before" ]] || die "no gateway or auth pods found"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj "/CN=$E2E_HOST_IP" \
  -addext "subjectAltName=IP:$E2E_HOST_IP" -keyout "$RUN/tls2.key" -out "$RUN/tls2.crt" 2>>"$LOG" || die "openssl failed"
{ echo "tls_cert: |"; sed 's/^/  /' "$RUN/tls2.crt"; echo "tls_key: |"; sed 's/^/  /' "$RUN/tls2.key"; } >"$extra"
deploy renew
renewed() { for svc_port in gateway:8899 auth:8903; do [[ "$(verified "${svc_port%%:*}" "${svc_port#*:}" "$RUN/tls2.crt")" == 200 ]] || return 1; done; }
wait_for 240 renewed || die "8899 and 8903 still serve the old certificate"
[[ "$(pods)" == "$before" ]] || die "the renewal restarted gateway or auth"
ok "a renewed certificate is served on 8899 and 8903 with no restart"

# The three accept-classic switches, all on.
deploy classic -e tls_inbound_accept_classic=true -e tls_outgoing_rustls_accept_classic=true \
  -e tls_outgoing_openssl_accept_classic=true
for svc_port in gateway:8899 auth:8903; do
  svc="${svc_port%%:*}"; port="${svc_port#*:}"
  c="$(in_pod "$svc" curl -sk -m 5 --curves X25519 -o /dev/null -w '%{http_code}' "https://localhost:$port/health")"
  [[ "$c" == 200 ]] || die "$svc: a classic-only (X25519) client got $c with tls_inbound_accept_classic"
done
ok "tls_inbound_accept_classic: 8899 and 8903 serve a classic-only client"
c="$(in_pod gateway curl -sk -m 5 -o /dev/null -w '%{http_code}' "https://$classic_ip:9443/")"
[[ "$c" == 200 ]] || die "an OpenSSL client cannot reach a classic-only server ($c) with tls_outgoing_openssl_accept_classic"
hk -n default delete pod pc-e2e-classic-tls --ignore-not-found >>"$LOG" 2>&1
ok "tls_outgoing_openssl_accept_classic: OpenSSL clients reach a classic-only server"

rm -f "$extra"
deploy off
for port in 8899 8903; do
  c="$(code "http://$E2E_HOST_IP:$port/health")"
  [[ "$c" == 200 ]] || die "plain HTTP did not come back on $port ($c)"
done
ok "back on plain HTTP on 8899 and 8903"
pass
