# Side calls on real engines (semantic-router #8821)

Does remembering every warm model, not only the last, send an agent's main-loop request back to the replica that
holds its prefix after a side call to another model? `sidecall_demo.py` answers it on two vLLM replicas, with the
Router's own cache-affinity estimator deciding; see its docstring for the setup and what is simplified.

- `decider/`: a small Go program that runs semantic-router's `selection.ComputeCacheAffinityAdjustments` on JSON
  lines. Its `go.mod` points at a local checkout of semantic-router next to this repository
  (`../semantic-router`, branch `fix/8821-warm-models`); without `WarmModels` in the input the estimator behaves as
  on semantic-router main, so one binary serves both arms.
- `hack/gpu/run-sidecall.sh`: the unattended GPU run (both replicas of `hack/gpu/vllm.yaml`).

```
(cd research/sidecall-demo/decider && GOTOOLCHAIN=go1.25.14 go build -o /tmp/decider .)
DECIDER=/tmp/decider hack/gpu/run-sidecall.sh research/sidecall-demo/runs/sc-001
```

Runs are written to `runs/`, which is not committed.
