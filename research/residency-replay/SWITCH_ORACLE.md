# #5442 (b): does eviction change the switch decision? (design, prep)

Agreed in semantic-router #5442 (subin9, 2026-12-20): the cost side of #3412 on main is `EvaluateCacheSwitch`
(#6743). It prices a switch from the current model's last receipt and treats that model's cache as warm until the TTL
runs out. Eviction before the TTL is the gap an oracle closes. The #5357 traces contain no cache-driven model changes,
so switch points are synthetic, quality is held equal, and only cost and TTFT are reported, said up front. Rows follow
#5359's `policy_eval.py` layout.

## Switch points

Taken from the existing replay (`replay.py run`), so eviction, load and worker restarts are the ones already
validated against vLLM (README, engine checks). At a sampled main-stream request with a prior call on the same stream,
the Router is assumed to propose moving the stream from its current model A to a cheaper model B (Opus to Sonnet in
the traces' terms). No sampling: every eligible request is a point, since a what-if does not disturb the replay, and every arm
decides on the same points. Results are split by the gap since the stream's last call (under 5 min, 5 min to 1 h,
over 1 h), because that gap is where receipt and residency part, and the long gaps are few.

Each point records what each arm needs:

- the receipt main would hold: the stream's previous call on A (prompt, cached and written tokens as the engine would
  report them, and its age);
- the truth at decision time: A's resident prefix for this request on the best replica of A's pool (the replay's
  `lead`), and B's (usually none);
- the stream's actual remaining main-stream turns (oracle only; main uses its prior or the default of 3).

## Arms

| arm | what decides |
|---|---|
| hold, switch | constants |
| main (#6743) | `EvaluateCacheSwitch` on the last receipt, its age, the TTL (5 min or 1 h) and 3 remaining turns |
| residency | the same function, the cached prefix set to what is resident now and age 0: what a backend signal would give |
| warm | main, with the receipt's turn priced as a warm one. Main multiplies the last turn's cost by the remaining turns, so a turn that wrote its prompt once counts as if every later turn wrote it again; this keeps that effect apart from eviction |
| warm+resid. | both |
| warm+res.+turns | both, told the stream's true remaining turns within the horizon |
| oracle | the cheaper action, knowing both outcomes |

Decisions come from the Go function itself (`tools/cacheswitch_eval`, bulk mode), never a port; only its receipt
changes. Under self-hosted prices the receipt reports reads but no writes, as vLLM does.

## Outcomes (one-step counterfactual)

Per point, the cost and TTFT of each action over the next R turns of the stream (R = its true remaining turns, at most 3, which is
main's default, or 20):

- hold: turn 1 on A reads what is resident and writes the rest; later turns as the replay served them (the traffic did
  stay on A);
- switch: turn 1 on B writes the whole prompt (or reads what B holds); later turns find the same cached tokens on B as
  the replay found on A. Assuming B always warm would credit the switch with A's bad luck; `--b-always-warm` runs that
  as a sensitivity check.

Only the decided stream changes; the effect of one switch on other streams' cache is ignored (switch points are a small
share of traffic one at a time; they are not meant to be taken all at once). Quality: `ok` = 1 for both actions, by construction.

Cost: two rate sets, both parameters. API-style: cache reads at 0.1 of the prompt rate, 5-minute writes at 1.25, B at
a configurable fraction of A. Self-hosted: cost in prefill compute, so cached tokens are free, writes cost the prompt
rate, and B's rate is its prefill cost relative to A. TTFT: a fixed overhead plus uncached prompt tokens over a
prefill rate per model. The rates are measured, not assumed, in an overnight GPU run (vLLM, the replay's engine
setup: cold against warm prefix at several lengths).

## Output

- `switch_points.jsonl`: one line per point, in the Go harness's input format, plus the replay's truth fields;
- `rows.jsonl` in `policy_eval.py`'s layout: `{"id", "task": session, "attempts": {"hold": {"ok": 1, "cost"},
  "switch": {"ok": 1, "cost"}}}`, with `ttft` beside `cost`;
- per arm: total cost, TTFT (mean, p50, p95), the share of points where it decides differently from the oracle and
  from main, all by load setting, restart rate and gap bucket. The question it answers: at which loads does eviction
  change the choice, and by how much does a residency signal close the gap.

## Steps

1. Done: Go harness around main's `EvaluateCacheSwitch`, checked on hand-made points (hold when the rewrite is not
   repaid, switch when the receipt is past the TTL).
2. Done: switch-point extraction (`switch_points.py`, through one optional read-only hook in `replay.run`; tests).
3. Done: outcome pricing (`switch_arms.py`), arms, rows; unit tests on hand-made streams (an evicted prefix must flip main's hold to the
   oracle's switch).
4. Done: prefill-rate calibration for TTFT (`ttft_calib.py`, engine-runs/ttft-001, `switch_arms.py --ttft`).
5. Grid at the existing load settings; write-up for #5442 (cost and TTFT only, quality held equal, said first).
