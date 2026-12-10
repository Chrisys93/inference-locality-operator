#!/usr/bin/env bash
# Wait until both vLLM replicas are ready (a load takes 2-10 min here, and may fail and retry while the GPU is short of
# memory), so that an unattended run starts by itself. WAIT: at most this many seconds (default 4 h).
#   hack/gpu/wait-replicas.sh && hack/gpu/run-gpu.sh results/<name>
set -uo pipefail
end=$((SECONDS + ${WAIT:-14400}))
while (( SECONDS < end )); do
  n=$(kubectl -n ilo-gpu get statefulset vllm -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
  [ "${n:-0}" = 2 ] && exit 0
  sleep 10
done
echo "replicas not ready after ${WAIT:-14400} s" >&2
exit 1
