#!/usr/bin/env bash
# Free the GPU: scale the vLLM StatefulSets in ilo-gpu to 0 and wait until their pods are gone; with --stop, then stop
# minikube.
#
#   hack/gpu/free-gpu.sh [--stop]
#
# Waiting matters: a pod still in its termination grace period when minikube stops is restored with the node, and
# loads its model again on the next `minikube start` although its StatefulSet is at 0 (seen 2026-12-11, after a
# cleanup that stopped minikube 20 s after scaling down).
set -uo pipefail
NS=ilo-gpu
if ! kubectl get namespace "$NS" > /dev/null 2>&1; then
  echo "cluster not reachable (or no $NS namespace): nothing checked"
  exit 2
fi
for sts in vllm vllm-kv; do
  kubectl -n "$NS" get statefulset "$sts" > /dev/null 2>&1 && kubectl -n "$NS" scale statefulset "$sts" --replicas=0 > /dev/null
done
for sel in app=vllm-pool app=vllm-kv; do
  [[ -z "$(kubectl -n "$NS" get pods -l "$sel" -o name 2>/dev/null)" ]] && continue
  kubectl -n "$NS" wait --for=delete pod -l "$sel" --timeout=180s > /dev/null 2>&1 \
    || { echo "pods ($sel) still there after 180 s; deleting them"; kubectl -n "$NS" delete pod -l "$sel" --wait=true --timeout=120s; }
done
left="$(kubectl -n "$NS" get pods -l 'app in (vllm-pool,vllm-kv)' -o name 2>/dev/null)"
[[ -z "$left" ]] && echo "GPU free: no vLLM pods in $NS" || { echo "still there: $left"; exit 1; }
[[ "${1:-}" == "--stop" ]] && minikube stop
exit 0
