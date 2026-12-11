#!/usr/bin/env bash
# Validate research/residency-replay's cache model against one real vLLM engine (engine_check.py), unattended.
#
#   hack/gpu/run-kvcheck.sh <results-dir>          e.g. research/residency-replay/engine-runs/kv-001
#
# Per condition (SESSIONS: interleaved sessions, more = more cache pressure) and seed (SEEDS): plan the slice, empty
# the engine's prefix cache, start the in-pod KV event subscriber, send the requests at the planned times, stop the
# subscriber, compare. A run during which the engine restarted is discarded and repeated once the engine serves again
# (RETRIES times at most). summary.md is rewritten after every run, so a stopped night still leaves a table.
# Environment: SESSIONS ("10 20 40")  SEEDS ("0 1 2")  CAPACITY (800: --num-gpu-blocks-override; all of it
# is usable)  RETRIES (2)  STOP_AT (epoch seconds: no new run starts after it; 0 = none)  PLAN_ARGS (extra plan flags)
#              MANIFEST (vllm-kv.yaml; a copy with another --num-gpu-blocks-override for another cache size)
#              FREE_GPU (1: at the end, scale to 0 and wait for the pod to go, hack/gpu/free-gpu.sh)
set -uo pipefail
OUT="${1:?results dir}"
NS=ilo-gpu; POD=vllm-kv-0
SESSIONS="${SESSIONS:-10 20 40}"; SEEDS="${SEEDS:-0 1 2}"; CAPACITY="${CAPACITY:-800}"; RETRIES="${RETRIES:-2}"
STOP_AT="${STOP_AT:-0}"; PLAN_ARGS="${PLAN_ARGS:-}"; MANIFEST="${MANIFEST:-}"
HERE="$(cd "$(dirname "$0")" && pwd)"; MANIFEST="${MANIFEST:-$HERE/vllm-kv.yaml}"; REPO="$(cd "$HERE/../.." && pwd)"; RR="$REPO/research/residency-replay"
mkdir -p "$OUT"; OUT="$(cd "$OUT" && pwd)"
log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$OUT/driver.log"; }
restarts() { kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null; }

PF=""
start_pf() {
  [[ -n "$PF" ]] && kill "$PF" 2>/dev/null
  kubectl -n "$NS" port-forward "pod/$POD" 18000:8000 > "$OUT/portforward.log" 2>&1 &
  PF=$!
  for _ in $(seq 30); do curl -fs http://127.0.0.1:18000/health > /dev/null 2>&1 && return 0; sleep 1; done
  return 1
}
wait_ready() {
  log "waiting for $POD to serve"
  kubectl -n "$NS" wait --for=condition=ready "pod/$POD" --timeout=60m > /dev/null 2>&1 || { log "not ready after 60 min"; return 1; }
  start_pf || { log "port-forward failed"; return 1; }
}
cleanup() { [[ -n "$PF" ]] && kill "$PF" 2>/dev/null; kubectl -n "$NS" exec "$POD" -- touch /tmp/kvsub.stop > /dev/null 2>&1; }
trap cleanup EXIT

kubectl -n "$NS" scale statefulset vllm --replicas=0 > /dev/null 2>&1   # never two engines on the GPU
kubectl apply -f "$MANIFEST" > /dev/null
cp "$MANIFEST" "$OUT/vllm-kv.yaml"
kubectl -n "$NS" rollout status statefulset/vllm-kv --timeout=60m > /dev/null 2>&1 || log "rollout not finished after 60 min"
wait_ready || exit 1
python3 "$HERE/engine_info.py" --namespace "$NS" --selector app=vllm-kv --out "$OUT/engine.json" | tee -a "$OUT/driver.log"
kubectl -n "$NS" logs "$POD" | grep -E "num_gpu_blocks|GPU KV cache size" | tee -a "$OUT/driver.log"
log "start: sessions=[$SESSIONS] seeds=[$SEEDS] capacity=$CAPACITY plan_args=[$PLAN_ARGS]"
if [[ ! -d "$OUT/plans" ]]; then   # the traces load once (about a minute, 0.8 GB), then every run reuses its plan
  nice -n 10 python3 "$RR/engine_check.py" plan --sessions $SESSIONS --seeds $SEEDS $PLAN_ARGS --root "$OUT/plans" \
    | tee -a "$OUT/driver.log" || { log "planning failed"; exit 1; }
fi

for s in $SESSIONS; do
  for seed in $SEEDS; do
    run="s${s}-seed${seed}"; d="$OUT/$run"
    if [[ -f "$d/compare.json" ]]; then log "$run done earlier, kept"; continue; fi
    for try in $(seq 0 "$RETRIES"); do
      if (( STOP_AT > 0 && $(date +%s) >= STOP_AT )); then log "stop time reached before $run"; break 3; fi
      rm -rf "$d"; mkdir -p "$d"; cp "$OUT/plans/$run/plan.jsonl" "$d/plan.jsonl"
      r0="$(restarts)"
      curl -fs -X POST http://127.0.0.1:18000/reset_prefix_cache > /dev/null || { start_pf; curl -fs -X POST http://127.0.0.1:18000/reset_prefix_cache > /dev/null; }
      kubectl -n "$NS" exec -i "$POD" -- python3 -u - tcp://127.0.0.1:5557 /tmp/kvsub.stop 7200 \
        < "$RR/kv_subscriber.py" > "$d/events.jsonl" 2> "$d/subscriber.err" &
      SUB=$!
      for _ in $(seq 180); do grep -q '"ready"' "$d/events.jsonl" 2>/dev/null && break; sleep 1; done   # importing vLLM in the pod took over 60 s once
      grep -q '"ready"' "$d/events.jsonl" || log "$run: subscriber not ready (see subscriber.err); running without events"
      log "$run: sending (try $try)"
      python3 "$RR/engine_check.py" send --plan "$d/plan.jsonl" --out "$d/requests.jsonl" > "$d/send.json"
      cat "$d/send.json" | tee -a "$OUT/driver.log"
      sleep 3
      kubectl -n "$NS" exec "$POD" -- touch /tmp/kvsub.stop > /dev/null 2>&1
      wait "$SUB" 2>/dev/null
      r1="$(restarts)"
      if [[ "$r0" == "$r1" ]] && grep -q '"error"' "$d/send.json" && ! grep -q '"error": 0' "$d/send.json"; then
        log "$run: some requests failed without an engine restart; kept, see requests.jsonl"
      fi
      if [[ "$r0" != "$r1" ]]; then
        log "$run: engine restarted during the run (restarts $r0 -> $r1); discarded"
        mv "$d" "$d-crashed-$(date +%H%M%S)"
        wait_ready || exit 1
        continue
      fi
      python3 "$RR/engine_check.py" compare --dir "$d" --capacity "$CAPACITY" > "$d/compare.log" 2>&1 || log "$run: compare failed (compare.log)"
      python3 "$RR/engine_check.py" summary "$OUT"/s*-seed* > "$OUT/summary.md" 2>/dev/null
      break
    done
  done
done
log "finished"
[[ "${FREE_GPU:-1}" == "1" ]] && "$HERE/free-gpu.sh" | tee -a "$OUT/driver.log"   # FREE_GPU=0 keeps the engine for another set
cat "$OUT/summary.md" 2>/dev/null
