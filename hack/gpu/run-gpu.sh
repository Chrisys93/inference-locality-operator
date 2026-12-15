#!/usr/bin/env bash
# Routing and rebalancing on the GPU: two vLLM replicas of the lightest tier (hack/gpu/vllm.yaml). Three arms:
#   R1         stock llm-d router (queue, KV-cache and prefix-cache scorers); the operator does not move buckets
#   R2s-index  bucket-affinity-scorer, strict; buckets move in index order (policy without scorerMetrics)
#   R2s-load   bucket-affinity-scorer, strict; the busiest bucket that fits moves first (scorerMetrics set)
#   R2s-ctx    as R2s-load, but buckets keyed by the x-context-id request header instead of the prompt's first 2,048 bytes
#              (router-values-r2-strict-ctx.yaml)
# PROMPTS=facts: PREAMBLE_WORDS sets the shared template's length (over ~330 words it outgrows the 2,048-byte key); every arm gets the same requests, all carrying x-context-id (CONTEXT_HEADER=1), which only
# R2s-ctx reads.
# WORKLOAD (zipf, shift; EXPERIMENTS.md), closed loop or open loop at RATE. Zipf: HOT_OFFSET picks which documents are popular and so how skewed the map's start is (offset 1: ~82%
# of requests on vllm-0). Before each run: both replicas' prefix caches emptied (POST /reset_prefix_cache, vLLM dev
# mode; the replicas stay loaded, since a reload from disk took ~10 min on this machine), the router restarted (empty
# prefix index), and a fresh map. During each run the policy status is recorded every 10 s; before and after it, each
# replica's vLLM counters (vLLM returns no pod header, so the split per replica comes from their difference).
#   hack/gpu/run-gpu.sh results/gpu-rebalance-001
set -uo pipefail
# Helm reads ~/.docker/config.json for registry credentials. When its credsStore helper cannot run (WSL with Windows
# interop off: docker-credential-desktop.exe, "exec format error"), every pull of the public llm-d chart fails and so
# does every router switch (2026-12-11). Then use an empty Docker config for this run; nothing here needs credentials.
_creds="$(python3 -c "import json,os;print(json.load(open(os.path.expanduser('~/.docker/config.json'))).get('credsStore',''))" 2>/dev/null)"
if [[ -n "$_creds" && -z "${DOCKER_CONFIG:-}" ]] && ! docker-credential-"$_creds" list > /dev/null 2>&1; then
  export DOCKER_CONFIG="$(mktemp -d)"; echo '{}' > "$DOCKER_CONFIG/config.json"
  echo "Docker credential helper docker-credential-$_creds cannot run: using an empty Docker config ($DOCKER_CONFIG)" >&2
fi

OUT=${1:?results directory}
HERE=$(cd "$(dirname "$0")" && pwd)
SIM=$HERE/../sim-baseline
NS=ilo-gpu
POLICY=gpu-pool
MODEL=${MODEL:-phi3.5:3.8b-mini-instruct-q4_K_M}
REPEATS=${REPEATS:-2}
REQUESTS=${REQUESTS:-1500}
CONCURRENCY=${CONCURRENCY:-16}
MAX_TOKENS=${MAX_TOKENS:-32}
WORKLOAD=${WORKLOAD:-zipf}
RATE=${RATE:-}           # requests/s, open loop (Poisson); empty = closed loop at CONCURRENCY
ARRIVAL_CV=${ARRIVAL_CV:-}  # open loop: empty or 1 = Poisson; e.g. 1.9 = bursty (Gamma gaps, same mean)
DOCS=${DOCS:-}           # documents in the catalogue; empty = 32
ZIPF_S=${ZIPF_S:-}       # Zipf exponent; empty = 1.2
ZIPF_Q=${ZIPF_Q:-}       # Zipf-Mandelbrot offset (flattens the head); empty = 0
PROMPTS=${PROMPTS:-rag}  # rag | facts (checkable answers)
LAYOUT=${LAYOUT:-context_first}
WORDING=${WORDING:-identical}
PREAMBLE_WORDS=${PREAMBLE_WORDS:-40}
DOC_WORDS=${DOC_WORDS:-300}
CONTEXT_HEADER=${CONTEXT_HEADER:-1}
OFFSETS=${OFFSETS:-"1 8"}
ARMS=${ARMS:-"R1 R2s-index R2s-load"}
JOB_TIMEOUT=${JOB_TIMEOUT:-900s}
CHART=oci://ghcr.io/llm-d/charts/llm-d-router-standalone

mkdir -p "$OUT"
LOG="$OUT/run.log"
log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$LOG"; }

ROUTER=""
set_router() {  # R1 | R2s | R2c (strict, header key); helm upgrade only when it changes
  [ "$ROUTER" = "$1" ] && return 0
  local extra=()
  [ "$1" = R2s ] && extra=(-f "$HERE/router-values-r2-strict.yaml")
  [ "$1" = R2c ] && extra=(-f "$HERE/router-values-r2-strict.yaml" -f "$HERE/router-values-r2-strict-ctx.yaml")
  helm upgrade router $CHART --version v1.0.0 -n $NS -f "$HERE/router-values.yaml" "${extra[@]}" \
    --force-conflicts --wait --timeout 300s >/dev/null || return 1   # Helm 4 refuses fields the patch below owns
  kubectl -n $NS patch deployment router-epp --patch-file "$HERE/router-probes.yaml" >/dev/null || return 1
  kubectl -n $NS rollout status deployment/router-epp --timeout=300s >/dev/null || return 1
  ROUTER=$1
}

router_state() {  # the router pod, its restarts and when it last became ready: the same before and after a clean run
  kubectl -n $NS get pods -l llm-d-router-gateway=router-epp -o json | python3 -c '
import json, sys
print(json.dumps([{"pod": p["metadata"]["name"],
    "restarts": {c["name"]: c["restartCount"] for c in p["status"].get("containerStatuses", [])},
    "ready_since": next((c["lastTransitionTime"] for c in p["status"].get("conditions", [])
                         if c["type"] == "Ready" and c["status"] == "True"), None)}
    for p in json.load(sys.stdin)["items"] if "deletionTimestamp" not in p["metadata"]]))'
}

router_answers() {  # the router is reachable: five HTTP answers in a row, whatever the status except a gateway error
  local ok=0
  for _ in $(seq 1 60); do
    if timeout 30 kubectl -n $NS exec vllm-0 -- python3 -c '
import urllib.error, urllib.request
try:
    urllib.request.urlopen("http://router-epp:8081/v1/models", timeout=10).read()
except urllib.error.HTTPError as e:
    assert e.code not in (502, 503, 504), e.code' >/dev/null 2>&1; then
      ok=$((ok + 1)); [ $ok = 5 ] && return 0
    else
      ok=0; sleep 2
    fi
  done
  return 1
}

set_policy() {  # R1: no moves; R2s-index: moves, no counts; R2s-load: moves by counts
  local moves=4 scorer=0
  case $1 in R1) moves=0 ;; R2s-load|R2s-ctx) scorer=1 ;; esac
  kubectl -n $NS patch prefixaffinitypolicy $POLICY --type merge \
    -p "{\"spec\":{\"rebalance\":{\"maxMovesPerInterval\":$moves}}}" >/dev/null || return 1
  if [ $scorer = 1 ]; then
    kubectl -n $NS patch prefixaffinitypolicy $POLICY --type merge \
      -p '{"spec":{"scorerMetrics":{"service":"router-epp","auth":"ServiceAccountToken"}}}' >/dev/null
  else
    kubectl -n $NS patch prefixaffinitypolicy $POLICY --type json \
      -p '[{"op":"remove","path":"/spec/scorerMetrics"}]' >/dev/null 2>&1 || true
  fi
}

reset_caches() {  # empty both replicas' prefix caches (vLLM dev mode); retried, since kubectl exec on this node can
  local p try      # time out for a while after a router switch
  for p in vllm-0 vllm-1; do
    for try in 1 2 3 4 5; do
      timeout 90 kubectl -n $NS exec $p -- python3 -c '
import urllib.request
r = urllib.request.urlopen(urllib.request.Request("http://localhost:8000/reset_prefix_cache", data=b"", method="POST"),
                           timeout=30)
assert r.status == 200, r.status' && continue 2
      sleep 15
    done
    return 1
  done
}

fresh_start() {  # empty prefix caches, restarted router, a map built from scratch
  reset_caches || { log "prefix-cache reset failed"; return 1; }
  kubectl -n $NS rollout restart deployment/router-epp >/dev/null &&
    kubectl -n $NS rollout status deployment/router-epp --timeout=300s >/dev/null || return 1
  kubectl -n $NS delete configmap $POLICY-bucket-map --ignore-not-found >/dev/null
  local pods owners
  for _ in $(seq 1 90); do
    pods=$(kubectl -n $NS get pods -l app=vllm-pool -o json | python3 -c '
import json, sys
items = json.load(sys.stdin)["items"]
ready = [p["metadata"]["name"] for p in items if "deletionTimestamp" not in p["metadata"] and any(
    c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))]
print(" ".join(sorted(ready)))')
    owners=$(kubectl -n $NS get configmap $POLICY-bucket-map -o jsonpath='{.data.map\.json}' 2>/dev/null |
               python3 -c 'import json,sys; print(" ".join(sorted(set(json.load(sys.stdin)["owners"]))))' 2>/dev/null)
    [ "$pods" = "vllm-0 vllm-1" ] && [ "$owners" = "$pods" ] && return 0
    sleep 2
  done
  log "map owners [$owners] never matched ready pods [$pods]"
  return 1
}

operator_state() {  # the operator pod and its restarts: the same before and after a run whose moves.log is complete
  kubectl -n inference-locality-operator-system get pods -l control-plane=controller-manager -o json | python3 -c '
import json, sys
print(json.dumps([{"pod": p["metadata"]["name"],
    "restarts": sum(c["restartCount"] for c in p["status"].get("containerStatuses", []))}
    for p in json.load(sys.stdin)["items"] if "deletionTimestamp" not in p["metadata"]]))'
}

operator_moves() {  # moves logged since $1; after a restart the previous container's lines too (the count is in the status)
  local d=deploy/inference-locality-operator-controller-manager
  { [ "$2" = restarted ] && kubectl -n inference-locality-operator-system logs $d --previous --since-time="$1" 2>/dev/null
    kubectl -n inference-locality-operator-system logs $d --since-time="$1" 2>/dev/null
  } | grep -E 'bucket moved|no bucket can move'
}

status_once() {  # the policy status, one JSON line with the time it was read
  kubectl -n $NS get prefixaffinitypolicy $POLICY -o json 2>/dev/null |
    python3 -c 'import json,sys,time; s=json.load(sys.stdin)["status"]; s["t"]=time.time(); print(json.dumps(s))'
}

watch_status() {
  while true; do
    status_once
    sleep 10
  done
}

vllm_counters() {  # one JSON line per replica: totals since its start
  for p in vllm-0 vllm-1; do
    kubectl -n $NS exec $p -- python3 -c '
import json, sys, urllib.request
t = urllib.request.urlopen("http://localhost:8000/metrics").read().decode()
def g(n):
    return sum(float(l.split()[-1]) for l in t.splitlines() if l.startswith(n + "{") or l.startswith(n + " "))
print(json.dumps({"pod": sys.argv[1], "requests": g("vllm:request_success_total"),
    "prompt_tokens": g("vllm:prompt_tokens_total"), "prefix_hits": g("vllm:prefix_cache_hits_total"),
    "prefix_queries": g("vllm:prefix_cache_queries_total"), "preemptions": g("vllm:num_preemptions_total"),
    "queue_s": g("vllm:request_queue_time_seconds_sum"), "inference_s": g("vllm:request_inference_time_seconds_sum")}))' $p
  done
}

replica_state() {  # "<ready count> <restart total>" of the two replicas
  kubectl -n $NS get pods -l app=vllm-pool -o json | python3 -c '
import json, sys
items = json.load(sys.stdin)["items"]
cs = [c for p in items for c in p["status"].get("containerStatuses", [])]
print(sum(c["ready"] for c in cs), sum(c["restartCount"] for c in cs))'
}

replicas_unchanged() {  # stop the whole comparison when a replica restarted or is not ready: a reload took up to
  local now                # 10 min on this machine and failed 35 times in a row overnight, so it is not retried here
  now=$(replica_state)
  [ "$now" = "2 $RESTARTS0" ] && return 0
  log "STOP: replicas changed (ready, restarts now: $now; at start: 2 $RESTARTS0)"
  return 1
}

# A run that finished cleanly in an earlier try of the same condition (<dir> or <dir>-tryN, N lower) is kept rather
# than repeated: every run starts from empty prefix caches (fresh_start), so a replica restart after it does not
# change it. Clean: every request answered 200, the router unchanged, and each replica's request counter after the run
# at least its counter before (a restart during the run resets it). The reuse is logged and listed in reused.txt.
# REUSE=0 turns this off.
reuse_run() {  # $1 = job; copies its files from the newest earlier try with a clean copy
  [ "${REUSE:-1}" = 1 ] || return 1
  local base=${OUT%-try*} cur=1 src n
  [[ $OUT =~ -try([0-9]+)$ ]] && cur=${BASH_REMATCH[1]}
  for (( n = cur - 1; n >= 1; n-- )); do
    src=$base; (( n > 1 )) && src=$base-try$n
    [ -f "$src/$1.jsonl" ] && [ -f "$src/$1.vllm.jsonl" ] && [ -f "$src/$1.router.json" ] || continue
    python3 -I - "$src" "$1" <<'PY' || continue
import json, pathlib, sys
d, job = pathlib.Path(sys.argv[1]), sys.argv[2]
lines = lambda f: [json.loads(x) for x in (d / f).read_text().splitlines() if x.strip()]
reqs = [r for r in lines(f"{job}.jsonl") if r.get("type") == "req"]
ok = bool(reqs) and all(r.get("status") == 200 for r in reqs)
rt = json.loads((d / f"{job}.router.json").read_text())
ok = ok and rt.get("before") is not None and rt.get("before") == rt.get("after")
before = {v["pod"]: v.get("requests", 0) for v in lines(f"{job}.vllm-before.jsonl")}
after = {v["pod"]: v.get("requests", 0) for v in lines(f"{job}.vllm.jsonl")}
ok = ok and set(before) == set(after) == {"vllm-0", "vllm-1"} and all(after[p] >= before[p] for p in after)
sys.exit(0 if ok else 1)
PY
    cp "$src/$1".* "$OUT"/
    echo "$1 $src" >> "$OUT/reused.txt"
    log "reused $1 from $src (clean there; not repeated)"
    return 0
  done
  return 1
}

read -r ready0 RESTARTS0 <<<"$(replica_state)"
[ "$ready0" = 2 ] || { log "STOP: $ready0 of 2 replicas ready at start"; exit 1; }
kubectl -n $NS create configmap loadgen --from-file="$SIM/loadgen.py" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
log "start: arms=[$ARMS] repeats=$REPEATS offsets=[$OFFSETS] workload=$WORKLOAD rate=${RATE:-closed} arrival_cv=${ARRIVAL_CV:-1} docs=${DOCS:-32} zipf_s=${ZIPF_S:-1.2} zipf_q=${ZIPF_Q:-0} prompts=$PROMPTS layout=$LAYOUT wording=$WORDING preamble_words=$PREAMBLE_WORDS doc_words=$DOC_WORDS context_header=$CONTEXT_HEADER requests=$REQUESTS concurrency=$CONCURRENCY max_tokens=$MAX_TOKENS"
for off in $OFFSETS; do
for rep in $(seq 1 "$REPEATS"); do
  arms=$ARMS
  (( rep % 2 )) || arms=$(echo $ARMS | tr ' ' '\n' | tac | tr '\n' ' ')   # reverse the order on even repeats
  for arm in $arms; do
    job="gpu-$(echo $arm | tr 'A-Z' 'a-z')-o$off-$rep"
    reuse_run "$job" && continue
    replicas_unchanged || exit 1
    # Before every run, in every arm: drop the node's file cache (DROP_CACHES=1, the default). On this laptop (15.4 GB,
    # WSL VM 12 GB) Windows otherwise compresses and pages out the VM's memory; the VM then stalls and the replicas'
    # CUDA calls fail ("CUDA error: unknown error", three times on 2026-12-11). Only file cache is dropped.
    [ "${DROP_CACHES:-1}" = 1 ] && { docker exec minikube sh -c 'sync; echo 1 > /proc/sys/vm/drop_caches' 2>/dev/null       || log "WARNING: file cache not dropped before $job"; }
    case $arm in R1) set_router R1 ;; R2s-ctx) set_router R2c ;; *) set_router R2s ;; esac || { log "router switch failed before $job"; continue; }
    set_policy "$arm" || { log "policy patch failed before $job"; continue; }
    fresh_start || { log "fresh start failed before $job"; continue; }
    router_answers || log "WARNING: router not answering steadily before $job; running anyway"
    router0=$(router_state)
    since=$(date -u +%FT%TZ)
    op0=$(operator_state)
    vllm_counters > "$OUT/$job.vllm-before.jsonl"
    watch_status > "$OUT/$job.status.jsonl" &
    watcher=$!
    kubectl -n $NS delete job "$job" --ignore-not-found >/dev/null
    JOB=$job ARM=$arm TARGET=http://router-epp:8081 WORKLOAD=$WORKLOAD REQUESTS=$REQUESTS CONCURRENCY=$CONCURRENCY \
      SEED=$rep HOT_OFFSET=$off MODEL=$MODEL MAX_TOKENS=$MAX_TOKENS RATE=$RATE ARRIVAL_CV=$ARRIVAL_CV DOCS=$DOCS ZIPF_S=$ZIPF_S ZIPF_Q=$ZIPF_Q \
      PROMPTS=$PROMPTS LAYOUT=$LAYOUT WORDING=$WORDING PREAMBLE_WORDS=$PREAMBLE_WORDS DOC_WORDS=$DOC_WORDS \
      CONTEXT_HEADER=$CONTEXT_HEADER envsubst < "$SIM/loadgen-job.yaml.tpl" |
      sed "s/namespace: ilo-sim/namespace: $NS/" | kubectl apply -f - >/dev/null
    if kubectl -n $NS wait --for=condition=complete job/"$job" --timeout=$JOB_TIMEOUT >/dev/null; then
      kubectl -n $NS logs job/"$job" > "$OUT/$job.jsonl"
      log "done $job ($(grep -c '"type": "req"' "$OUT/$job.jsonl") requests)"
    else
      kubectl -n $NS logs job/"$job" > "$OUT/$job.failed.jsonl" 2>&1
      kubectl -n $NS delete job "$job" --ignore-not-found >/dev/null
      log "FAILED $job"
    fi
    kill $watcher 2>/dev/null
    status_once >> "$OUT/$job.status.jsonl"   # moves up to the end of the load, between two samples
    router1=$(router_state)
    echo "{\"before\": ${router0:-null}, \"after\": ${router1:-null}}" > "$OUT/$job.router.json"
    [ "$router0" = "$router1" ] || log "ROUTER CHANGED during $job (restart or not ready): do not compare this run"
    vllm_counters > "$OUT/$job.vllm.jsonl"
    op1=$(operator_state)
    echo "{\"before\": ${op0:-null}, \"after\": ${op1:-null}}" > "$OUT/$job.operator.json"
    if [ "$op0" = "$op1" ]; then operator_moves "$since" > "$OUT/$job.moves.log"
    else operator_moves "$since" restarted > "$OUT/$job.moves.log"
      log "OPERATOR CHANGED during $job (restart): moves.log may miss lines; the analysis counts moves from the status"
    fi
  done
done
done
set_policy R2s-load
log "finished"
