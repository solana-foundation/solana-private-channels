#!/usr/bin/env bash
# Step 16b: TLS on gateway 8899 and auth 8903 from a self-signed certificate. The deploy's
# health and sanity phases pass over https; off-host https answers and plain HTTP does not;
# a client offering only X25519MLKEM768 (Debian 13 curl in the app image) completes the
# handshake; the blackbox exports the certificate expiry; a renewed certificate is served
# with no gateway or auth restart. Ends back on plain HTTP.
. "$(dirname "$0")/lib.sh"
progress "STEP $STEP ($E2E_PROFILE) TLS on the public ports"
extra="$RUN/e2e-$E2E_PROFILE-secrets.extra.yml"
inst_args=(-e reset_state=false -e validator_reset=false)
[[ -n "${INSTANCE:-}" ]] && inst_args+=(-e "escrow_instance_id=$INSTANCE")
deploy() { sync_repo; playbook "$STEP-$1" k3s.yml "${inst_args[@]}" || die "deploy $1 failed (logs/$STEP-$1.log)"; }
code() { ctl "curl -s -m 5 -o /dev/null -w '%{http_code}' $*" || true; }

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj "/CN=$E2E_HOST_IP" \
  -addext "subjectAltName=IP:$E2E_HOST_IP" -keyout "$RUN/tls.key" -out "$RUN/tls.crt" 2>>"$LOG" || die "openssl failed"
{ echo "tls_cert: |"; sed 's/^/  /' "$RUN/tls.crt"; echo "tls_key: |"; sed 's/^/  /' "$RUN/tls.key"; } >"$extra"
# A step that fails midway must not leave TLS on for every later step's deploy.
trap 'rm -f "$extra"' EXIT
ctl "cat > /tmp/tls.crt" <"$RUN/tls.crt"
deploy on
ok "deploy with TLS passed its health and sanity phases over https"

for port in 8899 8903; do
  c="$(code --cacert /tmp/tls.crt "https://$E2E_HOST_IP:$port/health")"
  [[ "$c" == 200 ]] || die "https on $port answered $c"
  c="$(code "http://$E2E_HOST_IP:$port/health")"
  [[ "$c" == 000 ]] || die "plain HTTP on $port still answered $c"
done
ok "8899 and 8903 answer https with the certificate and refuse plain HTTP"

for svc_port in gateway:8899 auth:8903; do
  svc="${svc_port%%:*}"; port="${svc_port#*:}"
  c="$(hk -n $NS exec "deploy/$svc" -c "$svc" -- curl -sk -m 5 --curves X25519MLKEM768 -o /dev/null -w '%{http_code}' "https://localhost:$port/health" || true)"
  [[ "$c" == 200 ]] || die "$svc: a client offering only X25519MLKEM768 got $c"
done
ok "gateway and auth complete a hybrid-only (X25519MLKEM768) handshake"

prom() { hk -n pc-monitoring exec prometheus-pc-kps-prometheus-0 -c prometheus -- wget -qO- "http://localhost:9090/api/v1/query?query=$1"; }
wait_for 180 bash -c "$(declare -f prom hk); E2E_HOST='$E2E_HOST'; prom probe_ssl_earliest_cert_expiry | grep -q '\"value\"'" \
  || die "the blackbox exports no probe_ssl_earliest_cert_expiry"
ok "blackbox exports the certificate expiry"

# The Secret volume updates in place and both services re-read their files.
pods() { hk -n $NS get pods -l 'app.kubernetes.io/name in (gateway,auth)' -o jsonpath='{range .items[*]}{.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort; }
before="$(pods)"
[[ -n "$before" ]] || die "no gateway or auth pods found"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj "/CN=$E2E_HOST_IP" \
  -addext "subjectAltName=IP:$E2E_HOST_IP" -keyout "$RUN/tls2.key" -out "$RUN/tls2.crt" 2>>"$LOG" || die "openssl failed"
{ echo "tls_cert: |"; sed 's/^/  /' "$RUN/tls2.crt"; echo "tls_key: |"; sed 's/^/  /' "$RUN/tls2.key"; } >"$extra"
ctl "cat > /tmp/tls2.crt" <"$RUN/tls2.crt"
deploy renew
renewed() { for port in 8899 8903; do [[ "$(code --cacert /tmp/tls2.crt "https://$E2E_HOST_IP:$port/health")" == 200 ]] || return 1; done; }
wait_for 240 renewed || die "8899 and 8903 still serve the old certificate"
[[ "$(pods)" == "$before" ]] || die "the renewal restarted gateway or auth"
ok "a renewed certificate is served on 8899 and 8903 with no restart"

rm -f "$extra"
deploy off
for port in 8899 8903; do
  c="$(code "http://$E2E_HOST_IP:$port/health")"
  [[ "$c" == 200 ]] || die "plain HTTP did not come back on $port ($c)"
done
ok "back on plain HTTP on 8899 and 8903"
pass
