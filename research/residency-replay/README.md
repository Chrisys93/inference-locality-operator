# Residency replay (semantic-router #5442)

[vllm-project/semantic-router #5442](https://github.com/vllm-project/semantic-router/issues/5442) proposes a
per-model cache-residency signal from the backends (Dynamo, llm-d) as evidence for the Router's model choice. Before
committing to backend contracts, the thread agreed on a replay: current routing, current routing with #3412's
cache-loss term, and an oracle that knows the true residency, "using actual eviction and worker churn under
self-hosted load". If the oracle gains only a few percent, the signal can stay on the Router side.

An oracle can only beat the Router where it knows something the Router does not. This replay measures that gap
directly, before any policy: for each request, the cached prefix the Router can infer from its own traffic against the
prefix actually resident on the best replica of the model's pool, on the public traces #5357 analysed, with replicas
whose KV cache is finite and evicts the way vLLM's does. The gap is an upper bound on what residency evidence can
change; it says nothing yet about how much of it a policy would turn into cost or latency.

## Method

- **Traces**: SemiAnalysis `cc-traces-weka-with-subagents-060526` at revision `8a5df339`, the revision semantic-router
  PR #5371 pins (Apache-2.0; 336 Claude Code sessions, 93,994 requests, 13.4 billion input tokens; prompts as chained
  64-token block ids, so a block id identifies its whole prefix). Downloaded and checked by SHA-256; not committed.
- **Pools**: each model in the traces is its own pool (a cache on one model is useless to another); 8 replicas shared
  in proportion to each model's input tokens, at least one per model (12 in all: 7 for Opus 4.8).
- **Cache**: per replica, KV blocks up to its capacity (1M or 2M tokens; the largest prompt is 775k). Blocks of
  running requests are pinned; a finished request's blocks stay cached and are evicted least-recently-freed first, the
  tail of a prompt before its head, as vLLM's free-block queue does. Only prompt blocks are cached.
- **Placement within a pool**: the replica with the longest resident prefix, ties to the one with fewer pinned blocks
  (what Dynamo's and llm-d's KV-aware placement do below the Router).
- **Timing**: within a session, the recorded request times; a request holds its blocks for its recorded `api_time`.
- **Load**: every session is replayed k times (each copy with its own cache keys), each copy starting at a seeded
  uniform offset within 24 hours. Load is reported as measured: requests and prompt tokens in flight, time-weighted
  over the 24 hours, and the in-flight tokens' share of all replicas' KV capacity.
- **Worker churn**: optionally, each replica restarts at exponential intervals (mean 4 hours) with an empty cache.
- **What the Router sees**, two variants:
  - *own history*: for each stream (a session's main agent, each subagent) and model, the blocks the Router has
    already sent to that model on that stream; its estimate is the leading run of the request's blocks among them, if
    the stream last used that model within the TTL (5 min, 1 h, or no TTL). This is the best a Router can do from its
    own traffic, without backend evidence;
  - *last model only*: the prefix shared with the stream's previous request, if that request used the same model and
    the stream returned within the TTL.
- **Measures**, as shares of all input tokens: *over*, tokens the Router expects cached that are not (evicted, or the
  replica restarted); *under*, tokens cached that the Router does not count (a stream back after the TTL, or a prefix
  shared with a sibling subagent); and *wrong*, the share of requests the estimate puts on the other side of half the
  prompt cached from the truth.

## Results

| KV per replica | restarts | session copies in 24 h | in flight: requests / prompt tokens (share of KV) | evicted blocks | cached (truth) | own history, TTL 5 min: over / under / wrong | own history, TTL 1 h: over / under / wrong | own history, no TTL: over / under / wrong | last model only, TTL 5 min: over / under / wrong |
|---|---|---|---|---|---|---|---|---|---|
| 1M | none | 1 x 336 | 6.4 / 0.9M (7%) | 6,254,299 | 96.9% | 0.2% / 2.1% / 1.9% | 0.5% / 0.4% / 1.0% | 0.8% / 0.3% / 1.1% | 0.1% / 11.4% / 22.9% |
| 1M | none | 4 x 336 | 26.6 / 3.8M (31%) | 42,318,319 | 94.9% | 1.4% / 1.2% / 2.3% | 2.4% / 0.3% / 2.4% | 2.8% / 0.2% / 2.7% | 1.1% / 10.5% / 22.8% |
| 1M | none | 8 x 336 | 53.7 / 7.6M (63%) | 124,007,486 | 92.6% | 3.5% / 1.0% / 3.7% | 4.6% / 0.2% / 4.1% | 5.0% / 0.2% / 4.4% | 3.0% / 10.0% / 23.8% |
| 1M | every 4 h | 8 x 336 | 53.7 / 7.6M (63%) | 141,892,007 | 91.2% | 4.5% / 0.6% / 4.3% | 6.0% / 0.2% / 5.0% | 6.4% / 0.1% / 5.3% | 3.9% / 9.5% / 23.9% |
| 2M | none | 8 x 336 | 53.7 / 7.6M (32%) | 116,394,239 | 93.0% | 3.1% / 1.0% / 3.4% | 4.2% / 0.2% / 3.7% | 4.6% / 0.2% / 4.0% | 2.7% / 10.1% / 23.6% |

Shares of all input tokens (13.4 billion per copy); *wrong* is a share of requests. 12 replicas (7 for Opus 4.8),
seed 0 (a second seed, tried on an earlier and lighter setup, changed no figure at the first decimal). Per-run JSON in `results/`.

- **The gap grows with load, and at load it is all eviction of active sessions.** With the Router's own history and a
  5-minute TTL, the tokens it expects cached that are gone rise from 0.2% (7% of KV held by running requests) to 1.4%
  (31%) and 3.5% (63%); with restarts every 4 hours, 4.5%. At 8 copies every one of those tokens is in a request back
  within 5 minutes, almost all main-agent turns: the prefix of a session that is still working was evicted between
  its turns. Doubling the KV per replica barely changes it (3.5% to 3.1%): the prefixes of recently active sessions
  outgrow the free cache either way.
- **What the Router misses on the other side shrinks with load** (2.1% to 1.0%): mostly streams back after more than
  5 minutes whose prefix was still cached. A longer TTL trades one error for the other.
- **The Router can close most of its own gap.** Remembering only a stream's last model misses about 11% of input tokens
  and puts 23% of requests on the wrong side of half cached, at every load: Claude Code's Haiku side calls switch the
  stream's last model while the Opus prefix stays warm. Remembering what was sent to each model removes that.
- **What this bounds.** An oracle that knows residency can only decide differently where the Router's estimate is
  wrong: here 2-5% of input tokens (*over* plus *under*, 5-minute TTL), depending on load. How much of that a
  policy turns into lower cost or TTFT needs the policy arms (current routing, the #3412 cache-loss term, the oracle)
  on top, and model changes these traces do not contain (below).

## Validation against a real engine

`engine_check.py` replays slices of the same traces through one vLLM 0.32.0 replica (Phi-3.5-mini AWQ on an RTX 5070
Ti Laptop GPU, `hack/gpu/vllm-kv.yaml`) with KV cache events on, and drives `replay.py`'s `Replica` with the engine's
own send and finish times, so it is the cache policy that is compared, not the timing model.

- **Slice**: N sessions of the largest pool (Opus 4.8), each starting at a seeded offset within 5 minutes, the time
  between a session's requests compressed 60-fold, 10 minutes of requests; at most 8 in flight (the client waits when
  more are due and records the actual send time).
- **Prompts as real tokens**: every 64th trace block (the last of each group of 64, which identifies the whole prefix
  before it) becomes one 16-token engine block whose tokens are a fixed function of (session, block id); prompts are
  cut at 128 engine blocks. Sharing between prompts is the traces', at 1/64 of the length. One output token.
- **Capacity**: `--num-gpu-blocks-override` fixes the engine's cache at 800 or 400 blocks; the simulator gets the same.
- **Truth, two ways**: the engine's cached prefix per request (`usage.prompt_tokens_details.cached_tokens`), and every
  block it stores and evicts (`BlockStored` / `BlockRemoved` events, read in the pod by `kv_subscriber.py`), from
  which the resident set at the end of the run is rebuilt.

Results are not published yet.

## What it leaves out

- **The cache model has been checked against one engine at small scale only** (previous section: one vLLM replica
  with a 400- or 800-block cache, prompts scaled down 64-fold).
- **No compute contention.** Requests hold blocks for Anthropic's recorded `api_time`; a loaded self-hosted replica
  would serve them more slowly, pinning more cache for longer. Overflow (blocks admitted while everything else was
  pinned) is recorded per run.
- **One Router, no other traffic.** The Router's own history is complete here; several Router replicas, or traffic
  that bypasses the Router, would make its view less complete and *over* larger.
- **Output tokens are not cached**: the traces do not say which next-prompt blocks were the previous output, so a
  stream's next turn re-computes them in both the truth and the estimates.
- **Session copies share their timing**: k copies replay the same 336 sessions; they add load, not variety.
- **Model changes in these traces are side calls.** Of 2,020 requests whose stream changed model (one copy), the new
  prompt shared 1,920 tokens in all with the stream's previous call, and the previous model's pool held 960 of them:
  in this corpus a model change is in effect always a call with a different prompt (Claude Code's Haiku side calls),
  not a conversation moving to another model. Traffic where a Router does move conversations needs its own traces
  (#4080's sessions).

## Reproduce

```
python replay.py fetch && python replay.py prepare        # 1.1 GB download, about 30 s to prepare
python -m unittest test_replay -v
python replay.py run --capacity 1000000 --copies 4         # one configuration: about 7 min and 1.5 GB on one core
python replay.py grid                                      # every configuration in the table, about an hour
python -m pytest test_engine_check.py                      # the engine comparison's logic
hack/gpu/run-kvcheck.sh research/residency-replay/engine-runs/kv-001     # from the repository root, minikube with GPU;
CAPACITY=400 SESSIONS="20 40" MANIFEST=<copy of vllm-kv.yaml with 400 blocks> hack/gpu/run-kvcheck.sh .../kv-002
```
