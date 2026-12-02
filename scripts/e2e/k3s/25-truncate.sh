#!/usr/bin/env bash
# Step 25: admin truncate through the k3s Job (scripts/k3s-truncate.sh), all --dry-run:
# the window gate names the smallest passing --keep-slots and that value passes while one
# less is refused; a missing withdraw indexer URL is refused; the checkpoint gate refuses a
# cut past a stalled withdraw indexer.
. "$(dirname "$0")/lib.sh"
progress "STEP $STEP ($E2E_PROFILE) truncation gates"
[[ -n "${MINT:-}" ]] || die "needs step 17 (channel traffic)"
sync_repo
connect_ctl
trunc() { ctl "cd $CTL_REPO && KUBECONFIG=$KC scripts/k3s-truncate.sh $*" 2>&1 | tee -a "$LOG"; }
out="$(trunc 1 --dry-run || true)"
need="$(grep -oE 'keep_slots >= [0-9]+' <<<"$out" | grep -oE '[0-9]+' | head -1)"
[[ -n "$need" ]] || die "keep-slots 1 was not refused with a named minimum: $(tail -3 <<<"$out")"
grep -q pg_dump_ok <<<"$out" || die "pg_dump did not run in the Job"
ok "keep-slots 1 refused: use keep_slots >= $need"
# The minimum is 300 blocks counted in slots, so it drifts with block density between Job
# runs: one below must be refused, unless a fresh read shows the minimum has since dropped.
out="$(trunc "$((need - 1))" --dry-run || true)"
got="$(grep -oE 'keep_slots >= [0-9]+' <<<"$out" | grep -oE '[0-9]+' | head -1 || true)"
if [[ -n "$got" ]]; then
  ((got > need - 1)) || die "keep-slots $((need - 1)) refused with a minimum $got it already meets"
else
  now="$(trunc 1 --dry-run || true)"
  now="$(grep -oE 'keep_slots >= [0-9]+' <<<"$now" | grep -oE '[0-9]+' | head -1 || true)"
  [[ -n "$now" ]] && ((now <= need - 1)) || die "keep-slots $((need - 1)) passed while the minimum is ${now:-unknown}"
  need="$now"
  say "the minimum moved to $need between runs; keep-slots one below the old minimum was valid"
fi
if ! out="$(trunc "$need" --dry-run)"; then
  got="$(grep -oE 'keep_slots >= [0-9]+' <<<"$out" | grep -oE '[0-9]+' | head -1 || true)"
  [[ -n "$got" ]] && ((got > need)) || die "keep-slots $need refused: $(tail -3 <<<"$out")"
  say "the minimum moved up to $got between runs"
  need="$got"
  out="$(trunc "$need" --dry-run)" || die "keep-slots $need refused: $(tail -3 <<<"$out")"
fi
ok "keep-slots $need passes the window gate (dry run): $(grep -oE 'blocks_deleted[^,]*' <<<"$out" | head -1)"
out="$(trunc "$need" --dry-run --no-withdraw-url || true)"
grep -qiE 'withdraw-indexer-db-url|withdraw indexer' <<<"$out" || die "a missing withdraw indexer URL was not refused: $(tail -3 <<<"$out")"
ok "a missing --withdraw-indexer-db-url is refused"
# Checkpoint gate: stall the withdraw indexer until the channel tip is more than the cut's
# keep-slots past where it stopped, so its checkpoint is behind the cut, then cut.
# Restore the withdraw indexer on every exit, including a failed slot read or timeout.
trap 'hk -n $NS scale sts/indexer-private-channel --replicas=1 >>"$LOG"' EXIT
hk -n $NS scale sts/indexer-private-channel --replicas=0 >>"$LOG"
pf $NS svc/write-node 18910:8900
pf $NS svc/read-node 18901:8901
slot() { ctl "curl -s -H 'content-type: application/json' -d '{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"getSlot\"}' http://127.0.0.1:18901" | jq -r .result; }
# A failed read must reach the die below, not exit silently under set -e.
s0="$(slot)" || true
[[ "$s0" =~ ^[0-9]+$ ]] || die "no channel slot from the read node: $s0"
ctl "cp /work/repo/scripts/e2e/k3s/chan_tx.py /tmp/chan_tx.py"
for _ in $(seq 1 15); do ctl "python3 /tmp/chan_tx.py http://127.0.0.1:18910 http://127.0.0.1:18901 burn $(key user) $MINT $(cpub user) 1" >>"$LOG" 2>&1 || true; sleep 2; done
target=$((s0 + need + 50))
end=$((SECONDS + 1800))
until [[ "$(slot)" -ge $target ]]; do ((SECONDS < end)) || die "channel tip did not pass slot $target in 30 min"; sleep 10; done
say "withdraw indexer stopped near slot $s0; tip now past $target"
out="$(trunc "$need" --dry-run || true)"
hk -n $NS scale sts/indexer-private-channel --replicas=1 >>"$LOG"
grep -qi 'checkpoint.*behind' <<<"$out" || die "checkpoint gate did not refuse a cut past the stalled withdraw indexer: $(tail -2 <<<"$out")"
ok "checkpoint gate refused: $(grep -i checkpoint <<<"$out" | head -1 | cut -c1-200)"
hk -n $NS rollout status sts/indexer-private-channel --timeout=300s >>"$LOG"
pass
