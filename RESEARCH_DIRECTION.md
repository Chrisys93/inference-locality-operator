# What to research first: the placement layer or semantic routing (2026-12-07)

Written after reading the report "vLLM Semantic Router: Who Runs It and How Its KV-Cache Plan Compares to a
Prefix-Affinity Operator" (2026-12-06) and checking its key claims against the live issues on 2026-12-07. The
conversation the report came from was not available, so the roles being targeted are not taken into account; the last
section says what would change with them.

## Recommendation

**Continue on this line first: the replica-level placement layer (E1, E2, E4), and let semantic awareness enter it
through E4's context keys rather than through model selection.** The vLLM Semantic Router project states plainly
that it does not do replica-level, cache-aware placement and leaves it to llm-d, Dynamo and similar systems, so this
operator works on the layer that project hands down, not on the one it owns. Model selection by meaning is an
active, well-staffed research line with its own academic group, and it needs a fleet of models to evaluate credibly,
which one 12 GB GPU cannot provide. The one point where the two meet, a measured per-model cache residency signal
(epic #5442), is worth one short, concrete offer now, because the issue was marked stale today.

## What was checked, and what changed from the report

| Claim in the report | As found on 2026-12-07 |
|---|---|
| #5442 (cache-aware logical model selection) is open, unassigned, needs acceptance, no milestone | Holds, and it was labelled **stale** today by the inactivity bot: without activity it will close |
| subin9 asked on 7 Nov for a replay against a residency oracle | The comment is dated **29 Oct 2026**. It proposes replaying recorded sessions (#5357 traces, #4080 sessions) "under current routing, current routing with the #3412 cache-loss term, and an oracle that knows the true residency. If the oracle only gains a few percent in cost and latency, we could keep this on the Router side and skip the Dynamo and llm-d integrations." It also notes that llm-d's router "picks a model with scorers next to the pool's KV state, so if residency turns out to matter, a cache scorer there might be a better home" |
| An evidence contract for per-model cache cost does not exist | Partly: epic #2332 (accepted, in progress, 4 of 5 sub-issues done, nobody assigned) has an engine-neutral backend telemetry contract whose fields include "KV/prefix-cache affinity or availability indicators" with source, freshness and expiry. #5442 would build on it |
| #2976 cross-model KV reuse is active research code | Holds; open, accepted, MoM and Routing Workgroup; a different problem (what is in the cache, not where requests go) |
| vLLM Router RFC #294 (event-driven exact KV-aware routing) is the closest competitor at the replica layer | Holds; open, assigned to two people, and its discussion is now about a multi-tier residency contract (who owns a cached block, on which medium). It scores each request; it does not move ownership ahead of load |

Not re-checked here: the people and funding sections, and the Dynamo, MoRI-UMBP and AIBrix details.

## Where the two routes meet

Semantic routing decides *which model* a request should go to, from what it means. This operator decides *which
replica* should own a group of requests, from where their cache is and how loaded each replica is. They meet in two
places:

1. **Residency as evidence for model choice (#5442).** A model-selection layer that knows where a session's KV cache
   lives can avoid switching models mid-session and throwing that cache away. The open question upstream is whether
   that evidence is worth having at all, which is exactly a replay against a residency oracle. The operator's bucket
   map is a residency model (which replica owns which prefix bucket, and how warm it is), so it can supply one of the
   arms.
2. **Meaning as a placement key (E4).** The operator's bucket key is the first bytes of the prompt, so prompts that
   share a template but not a context land in one bucket: load concentrates with little reuse (false locality). E4
   tests keys taken from the context's identity (document or chunk IDs) or an embedding of the context part of the
   prompt. That is semantic awareness used for placement, measured by the share of answers correct for their own
   context. This is the SEND idea of interest-aware placement carried over, and the evidence found does not show
   anyone doing it at the replica layer. That is an absence of evidence, not proof; it is the first thing a related-work
   check has to settle.

llm-d's own index has the same failure in a smaller form: issue #4996 (filed 2026-12-06) shows the approximate-prefix
index recording prefixes the engine never computed for requests with `truncate_prompt_tokens`, pushing another
tenant's real prefix out. That is a residency estimate that is wrong, and the operator's whole question is how wrong
locality estimates cost load and correctness.

## Comparison

| | Placement layer (this operator) | Semantic routing (model selection) | The boundary (#5442 replay) |
|---|---|---|---|
| Room for a new result | Proactive rebalancing and context-correct placement: no published or upstream equivalent found | Crowded: an active project with its own research group, 20 papers and drafts claimed | Small, well-defined question |
| Fit with what exists | Built and measured: +12-14 points cached share, +16-29% requests/s (gpu-rebalance-002) | Little: no model-selection code here | Medium: bucket map as a residency estimate |
| Feasible on one 12 GB GPU | Yes (two Phi-3.5-mini replicas, already run) | Weak: needs several models to evaluate | Yes, if traces are public; replay is CPU work |
| Time to a first result | E4 workload and exact-match check: about two weeks | Months | Weeks, but gated by acceptance |
| Upstream visibility | llm-d router issues and scorer interface | High profile but gated (needs-acceptance) | Visible to both projects |
| Main risk | Laptop-scale results are not persuasive alone; tail latency did not improve | Competing with the project's own lab | The issue closes as stale; the traces are not public |

## Plan for the next six to eight weeks

1. **Weeks 1-2: make the existing results solid.** Fix the router-pod restarts that failed 0-43 requests in 6 of 12
   runs, and the index-order run that recorded no moves. Rerun gpu-rebalance with three runs per cell. *Stop
   condition*: if the cached-share gain does not hold with three runs, write that up before going further.
2. **Weeks 2-4: E4, the context-correct experiment.** Synthetic factual documents with exact-match answers; arms:
   byte-prefix key, context-ID key, context-embedding key; layouts and wordings as in EXPERIMENTS.md. Output: the share
   of answers correct for their own context, cached share and load concentration per arm. With exact reuse this should
   stay at 100%; the interesting results are false locality under the byte-prefix key and what the context keys recover.
3. **Weeks 3-5: E1 and E2 (convergence after a popularity shift, warming the new owner).** These answer the tail-latency
   gap that gpu-rebalance-002 left open.
4. **Week 1, in parallel and small: the upstream contacts below (#5442; #5010 if it is triaged).** If #5442 is accepted and the traces are
   public, run the replay (weeks 4-6). If not, drop it: nothing else depends on it.
5. **Weeks 6-8: write-up.** A short paper on context-correct placement (E4 with E1/E2 as supporting evidence), and a
   talk-sized version for the llm-d community.

## Contribution candidates

| # | Where | What | Size | Why it fits | Status (2026-12-07) |
|---|---|---|---|---|---|
| 1 | [llm-d/llm-d-router #4996](https://github.com/llm-d/llm-d-router/issues/4996) | **Not ours to fix** (corrected the same evening): the reporter offered in the issue to open the PR once maintainers pick an option, and a contributor who self-assigned it unassigned to leave it to them. Nothing in this repository fixes it either: the bucket scorer is a separate plugin and does not touch the approximate-prefix producer. Use it instead as a fault-injection arm for E1/E4 (a residency estimate that records prefixes the engine never computed) and cite it as motivation | - | A documented case of a wrong locality estimate evicting a real tenant's entry | Open, needs triage; the reporter's fix pending |
| 2 | [llm-d/llm-d-router #5010](https://github.com/llm-d/llm-d-router/issues/5010) | Contract and conformance test for KV events translated into vLLM's format | M | Measurement and contracts, and it is how a non-vLLM engine joins precise scoring | Open, unassigned, needs triage, no comments |
| 3 | [vllm-project/semantic-router #5442](https://github.com/vllm-project/semantic-router/issues/5442) | The residency bound the thread asked for, then the policy arms (`research/residency-replay/`) | M | Residency estimates against truth: the operator's question, one layer up | Open, needs acceptance, stale since 2026-12-07; first measurement done 2026-12-08 |
| 4 | [vllm-project/router #294](https://github.com/vllm-project/router/issues/294) | Review comment: an evaluation scenario for the residency contract (popularity shift, false locality), not code | S | The scenarios exist here (E1, E4) | Open, assigned to two people |
| 5 | This repository | E4 workload generator and exact-match checker; context-ID and context-embedding key arms | M | The main research result | Not started |
| 6 | This repository | Router-restart fix; the no-moves bug; three runs per cell | S-M | Makes every later result credible | Known since 2026-11-25 |

### #5442: first measurement done (2026-12-08)

The draft that offered the bucket map as an arm is superseded. The thread had already agreed what it needs (current
routing with the #3412 cache-loss term against a residency-aware oracle, under self-hosted eviction and worker churn),
and the issue's author had not posted numbers since 2026-11-07. `research/residency-replay/` measures the bound on
that comparison: on the #5357 traces, the Router's own-history estimate of the cached prefix against true residency
under a vLLM-style cache, KV-aware placement, worker restarts and rising load. Result: 2-5% of input tokens mis-estimated
depending on load, and the "too optimistic" part (evicted prefixes of active sessions) grows with load; remembering only
a stream's last model costs about 11% on its own. Next: validate the cache model against real vLLM KV events on one
GPU, then the policy arms. The comment to post is in the session notes, not here.

## Now, or engineering for ever? (added the same evening)

Not now-or-never, but not open-ended either. The line becomes research the moment it has a falsifiable question with
a measured answer nobody else has; E4 (false locality under byte-prefix keys, and what context keys recover) is that
question, and the engineering it needs is bounded: the restart fix, the no-moves bug and three runs per cell, about
two weeks. Iterating on the operator beyond that is what would keep it engineering. The window is set by upstream:
llm-d's precise prefix scorer, the vLLM router's residency contract (#294) and the semantic router's cache-aware
selection (#5442) are all moving, and once one of them ships proactive or context-keyed placement the novelty is
gone. So: start E4 now, with a stop rule. If four weeks from now E4 shows no false-locality cost worth recovering on
this setup, write that up as a negative result and move to proposal 2 or to the semantic side; do not keep tuning.

## Research proposals

1. **Context-correct placement (E4; the main one).** *Question*: does keying placement by context identity instead of
   leading bytes remove false locality without losing reuse, and does any approximate key keep answers correct?
   *Hypotheses*: H1-H3 in EXPERIMENTS.md. *Experiment*: as in step 2 of the plan, on the existing two-replica setup.
   *Baselines*: stock llm-d router, byte-prefix bucket ownership. *Metrics*: share of answers correct for their own
   context, cached share, busiest-replica share, p50/p95. *Closest work to check first*: semantic-cache correctness
   (vCache, category-aware semantic caching), approximate KV reuse (CacheBlend, EPIC), and llm-d's precise prefix
   scorer; none measures placement and per-context correctness together, as far as RELATED_WORK.md found. *Risk*: with
   exact reuse, correctness is 100% by construction, so the result rests on the false-locality numbers and on whether
   an approximate arm is added.
2. **Proactive rebalancing against per-request scoring (E1 + E2).** Does moving bucket ownership ahead of load, with
   warming, converge faster and with fewer cold prefills than scoring each request (stock router, and the precise
   prefix scorer)? *Risk*: the precise scorer may already close most of the gap; that is a result too.
3. **Is residency worth knowing above the replica layer? (#5442 replay; only if the traces are public).** Arms:
   current routing, the cache-loss term, the bucket-map estimate, the true-residency oracle. *Risk*: depends on
   another project's data and acceptance.

Venue deadlines were not verified in this pass (the planned search did not run); check the EuroMLSys 2027 and
MLSys 2027 calls before fixing the write-up date.

## What this could not take into account

The roles being targeted. For a **research role**, proposal 1 first and the paper is the output. For an
**inference-platform engineering role** at an organisation building on llm-d, contributions 1, 2 and 6 come first,
since merged code in llm-d-router is the evidence that counts. For a role around **vLLM Semantic Router or its
backers**, contribution 3 rises to first place, while the research stays on proposal 1. In all three cases, starting
on model-selection research would mean competing with the project's own laboratory on a fleet this laptop cannot run.
