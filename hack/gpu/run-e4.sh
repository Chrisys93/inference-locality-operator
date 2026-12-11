#!/usr/bin/env bash
# E4 unattended (EXPERIMENTS.md): the three arms with a shared template longer than the bucket key (false locality) and
# a short one (control), REPEATS runs each, then the replicas scaled to 0. A condition stopped by a replica restart is
# started again in a new directory, up to TRIES times (numbered from FIRST_TRY, to continue an earlier invocation); runs
# that finished cleanly in an earlier try are kept, not repeated (run-gpu.sh, reuse_run). Documents of ~550 tokens: after the long template (1,706 tokens)
# a replica's KV cache (5,976) holds 7-8 of the 32.
#   hack/gpu/run-e4.sh results/e4-001        # writes results/e4-001-{long,short}[-tryN]
set -uo pipefail
OUT=${1:?results prefix}
HERE=$(cd "$(dirname "$0")" && pwd)
export PROMPTS=facts DOC_WORDS=${DOC_WORDS:-100} REQUESTS=${REQUESTS:-600} CONCURRENCY=${CONCURRENCY:-8} MAX_TOKENS=16
export REPEATS=${REPEATS:-3} OFFSETS=${OFFSETS:-1} ARMS=${ARMS:-"R1 R2s-load R2s-ctx"}
trap '"$(dirname "$0")/free-gpu.sh"' EXIT   # scale to 0 and wait for the pods to be gone
# Attention kernels: ATTENTION_BACKEND empty = vLLM chooses for the GPU (default); set (e.g. FLASH_ATTN) to pin it with
# --attention-backend. Applied to the StatefulSet before the replicas start, so every arm and run gets the same one;
# a pin left by an earlier run is removed when ATTENTION_BACKEND is empty. engine_info.py records the backend
# actually used (from each replica's start-up log) in <dir>/engine.json, and analyze-gpu.py prints it.
kubectl -n ilo-gpu get statefulset vllm -o json | python3 -I "$HERE/pin-attention.py" "${ATTENTION_BACKEND:-}" \
  | kubectl replace -f - > /dev/null || echo "WARNING: attention backend setting not applied" >&2
kubectl -n ilo-gpu scale statefulset vllm --replicas=2
for cond in ${CONDS:-long:350 short:40}; do   # CONDS: conditions as name:template_words
  for try in $(seq "${FIRST_TRY:-1}" $(( ${FIRST_TRY:-1} + ${TRIES:-3} - 1 ))); do
    dir=$OUT-${cond%%:*}; (( try > 1 )) && dir=$dir-try$try
    "$HERE/wait-replicas.sh" || exit 1
    mkdir -p "$dir"; python3 -I "$HERE/engine_info.py" --namespace ilo-gpu --selector app=vllm-pool --out "$dir/engine.json"
    PREAMBLE_WORDS=${cond##*:} "$HERE/run-gpu.sh" "$dir" && ok=1 || ok=0
    python3 -I "$HERE/analyze-gpu.py" "$dir"
    [ $ok = 1 ] && break
  done
done
