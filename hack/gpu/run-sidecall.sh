#!/usr/bin/env bash
# semantic-router #8821 on real engines (research/sidecall-demo), unattended:
#
#   hack/gpu/run-sidecall.sh <results-dir>          e.g. research/sidecall-demo/runs/sc-001
#
# The two replicas of hack/gpu/vllm.yaml (pods vllm-0 and vllm-1) stand for the main model's two candidates and the
# side-call model (sidecall_demo.py). Per condition (NOISES x SEEDS): plan once, route both arms with the Router's own
# estimator (DECIDER, built from research/sidecall-demo/decider), then per arm, in alternating order: empty both
# prefix caches, scrape /metrics, send at the planned times, scrape again. An arm during which an engine restarted is
# discarded and repeated (RETRIES). summary.md is rewritten after every arm.
# Environment: SESSIONS (4)  SEEDS ("0 1 2")  NOISES ("0.005")  RETRIES (2)  STOP_AT (epoch s; 0 = none)
#              DECIDER (required: the decider binary)  EXTRA_ARGS (appended to vLLM's args, e.g. "--kv-cache-metrics")
#              DEMO (the demo script, research/sidecall-demo/sidecall_demo.py or one with the same commands)
#              FREE_GPU (1: scale to 0 at the end, hack/gpu/free-gpu.sh)
set -uo pipefail
OUT="${1:?results dir}"
NS=ilo-gpu
SESSIONS="${SESSIONS:-4}"; SEEDS="${SEEDS:-0 1 2}"; NOISES="${NOISES:-0.005}"; RETRIES="${RETRIES:-2}"
STOP_AT="${STOP_AT:-0}"; DECIDER="${DECIDER:?path to the decider binary}"; EXTRA_ARGS="${EXTRA_ARGS:-}"
HERE="$(cd "$(dirname "$0")" && pwd)"; REPO="$(cd "$HERE/../.." && pwd)"; SC="$REPO/research/sidecall-demo"
DEMO="${DEMO:-$SC/sidecall_demo.py}"
mkdir -p "$OUT"; OUT="$(cd "$OUT" && pwd)"
log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$OUT/driver.log"; }
restarts() { kubectl -n "$NS" get pod vllm-0 vllm-1 -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount} {end}' 2>/dev/null; }
URLS=(http://127.0.0.1:18001 http://127.0.0.1:18002)

PF=()
start_pf() {
  for p in "${PF[@]}"; do kill "$p" 2>/dev/null; done; PF=()
  for i in 0 1; do
    kubectl -n "$NS" port-forward "pod/vllm-$i" "1800$((i + 1)):8000" > "$OUT/portforward-$i.log" 2>&1 &
    PF+=($!)
  done
  for _ in $(seq 30); do
    curl -fs "${URLS[0]}/health" > /dev/null 2>&1 && curl -fs "${URLS[1]}/health" > /dev/null 2>&1 && return 0; sleep 1
  done
  return 1
}
wait_ready() {
  log "waiting for vllm-0 and vllm-1 to serve"
  for i in 0 1; do
    kubectl -n "$NS" wait --for=condition=ready "pod/vllm-$i" --timeout=60m > /dev/null 2>&1 || { log "vllm-$i not ready after 60 min"; return 1; }
  done
  start_pf || { log "port-forward failed"; return 1; }
}
scrape() { for i in 0 1; do curl -fs "${URLS[$i]}/metrics" > "$1-$i.prom" 2>/dev/null || log "metrics of replica $i not scraped"; done; }
cleanup() { for p in "${PF[@]}"; do kill "$p" 2>/dev/null; done; }
trap cleanup EXIT

# vllm.yaml with EXTRA_ARGS appended to the container's args
MANIFEST="$OUT/vllm.yaml"
python3 - "$HERE/vllm.yaml" "$MANIFEST" $EXTRA_ARGS <<'EOF'
import sys
src, dst, extra = sys.argv[1], sys.argv[2], sys.argv[3:]
lines = open(src).read().split("\n")
if extra:
    i = next(n for n, l in enumerate(lines) if l.strip() == "- --enable-prompt-tokens-details")
    indent = lines[i][: len(lines[i]) - len(lines[i].lstrip())]
    lines[i + 1:i + 1] = [f"{indent}- {a}" for a in extra]
open(dst, "w").write("\n".join(lines))
EOF
kubectl -n "$NS" scale statefulset vllm-kv --replicas=0 > /dev/null 2>&1   # never another engine on the GPU
kubectl apply -f "$MANIFEST" > /dev/null
kubectl -n "$NS" scale statefulset vllm --replicas=2 > /dev/null
kubectl -n "$NS" rollout status statefulset/vllm --timeout=60m > /dev/null 2>&1 || log "rollout not finished after 60 min"
wait_ready || exit 1
python3 "$HERE/engine_info.py" --namespace "$NS" --selector app=vllm-pool --out "$OUT/engine.json" | tee -a "$OUT/driver.log"
for i in 0 1; do kubectl -n "$NS" logs "vllm-$i" | grep -E "GPU KV cache size|unrecognized" | tee -a "$OUT/driver.log"; done
log "start: sessions=$SESSIONS seeds=[$SEEDS] noises=[$NOISES] extra_args=[$EXTRA_ARGS]"

for noise in $NOISES; do
  for seed in $SEEDS; do
    root="$OUT"
    run="n${noise}-s${seed}"; d="$root/$run"
    mkdir -p "$d"
    [[ -f "$d/plan.jsonl" ]] || nice -n 10 python3 "$DEMO" plan --sessions "$SESSIONS" --seed "$seed" --out "$d/plan.jsonl" | tee -a "$OUT/driver.log"
    arms="last warm"; (( seed % 2 )) && arms="warm last"   # alternate which arm goes first
    for policy in $arms; do
      a="$d/$policy"
      if [[ -f "$a/send.json" ]]; then log "$run/$policy done earlier, kept"; continue; fi
      for try in $(seq 0 "$RETRIES"); do
        if (( STOP_AT > 0 && $(date +%s) >= STOP_AT )); then log "stop time reached before $run/$policy"; break 4; fi
        rm -rf "$a"; mkdir -p "$a"
        python3 "$DEMO" route --plan "$d/plan.jsonl" --policy "$policy" --decider "$DECIDER" --seed "$seed" \
          --noise "$noise" --out "$a/routed.jsonl" | tee -a "$OUT/driver.log"
        r0="$(restarts)"
        for u in "${URLS[@]}"; do
          curl -fs -X POST "$u/reset_prefix_cache" > /dev/null || { start_pf; curl -fs -X POST "$u/reset_prefix_cache" > /dev/null; }
        done
        scrape "$a/metrics-before"
        log "$run/$policy: sending (try $try)"
        python3 "$DEMO" send --routed "$a/routed.jsonl" --urls "${URLS[@]}" --out "$a/requests.jsonl" > "$a/send.tmp"
        scrape "$a/metrics-after"
        r1="$(restarts)"
        cat "$a/send.tmp" | tee -a "$OUT/driver.log"
        if [[ "$r0" != "$r1" ]]; then
          log "$run/$policy: an engine restarted during the arm (restarts $r0-> $r1); discarded"
          mv "$a" "$a-crashed-$(date +%H%M%S)"
          wait_ready || exit 1
          continue
        fi
        mv "$a/send.tmp" "$a/send.json"
        python3 "$DEMO" summary "$root"/n* > "$root/summary.md" 2>/dev/null
        break
      done
    done
  done
done
log "finished"
[[ "${FREE_GPU:-1}" == "1" ]] && "$HERE/free-gpu.sh" | tee -a "$OUT/driver.log"
cat "$OUT/summary.md" 2>/dev/null
