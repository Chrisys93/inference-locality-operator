"""How often does what the Router can see about cache residency differ from the truth, under self-hosted eviction?

vllm-project/semantic-router #5442 asks whether a per-model cache-residency signal from the backends should feed the
Router's model choice. The maintainers asked first for a replay: current routing, current routing with #3412's
cache-loss term, and an oracle that knows the true residency, "using actual eviction and worker churn under
self-hosted load". An oracle can only beat the Router where it knows something the Router does not, so this measures
that gap first: for every request of the public SemiAnalysis Claude Code traces (the ones #5357 analysed), the cached
prefix the Router can infer from what it sees (the stream's last model and how long ago it returned) against the
prefix actually resident on the best replica of the model's pool, when the traffic runs on replicas with a finite KV
cache that evicts the way vLLM does.

Model of the serving side (stated, not measured; README.md lists what it leaves out):
- each model in the traces is its own pool of replicas (a cache on one model is useless to another);
- a replica holds KV blocks up to its capacity. Blocks of running requests are pinned; a finished request's blocks
  stay cached and are evicted least-recently-freed first, the tail of a prompt before its head, as vLLM's free-block
  queue does. Only prompt blocks are cached (the trace does not say which next-prompt blocks were this output);
- a request goes to the replica of its model's pool holding the longest resident prefix, ties to the replica with
  fewer pinned blocks (cache-aware worker placement, as Dynamo and llm-d do below the Router);
- a request holds its blocks for its recorded api_time;
- load: every session is replayed `--copies` times, each copy with its own cache keys, each copy starting at a seeded
  uniform offset within `--window-h` hours (the traces give times within a session only). Load is reported as
  measured: requests and prompt tokens in flight over the window, and their share of all replicas' KV capacity.

What the Router sees (main today, per #5442's thread): a stream's last model and when it last returned. Its estimate of
a request's cached prefix is the prefix shared with that stream's previous request if the model is the same and the
stream returns within the TTL, otherwise nothing. Streams: a session's main agent, and each subagent.

    python replay.py fetch                       # the traces at the revision #5371 pins, sha256 checked
    python replay.py prepare                     # traces.jsonl -> traces.npz (blocks as int32), once
    python replay.py run --replicas 8 --capacity 1000000 --copies 4 [--window-h 24 --restart-h 4 --seed 0 --json out.json]
    python replay.py grid --out results/          # the grid in README.md
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import heapq
import json
import pathlib
import random
import sys
import urllib.request

import numpy as np

HERE = pathlib.Path(__file__).resolve().parent
DATA = HERE / "data"
DATASET = "semianalysisai/cc-traces-weka-with-subagents-060526"   # as pinned by semantic-router PR #5371
REVISION = "8a5df339ba3c31a48dd79a2f5ceb81e08679266b"
SHA256 = "954157040cbae47fef3bec70532bdb3406c75ed894e207e502461d70fa06639c"
BLOCK = 64                                                         # tokens per trace block
TTLS = (300.0, 3600.0)
GAPS = ((float("-inf"), 300, "back within 5 min"), (300, 3600, "5 min to 1 h"), (3600, float("inf"), "after 1 h"))


# ---------------------------------------------------------------- data

def fetch() -> pathlib.Path:
    DATA.mkdir(parents=True, exist_ok=True)
    out = DATA / "traces.jsonl"
    if not out.exists():
        url = f"https://huggingface.co/datasets/{DATASET}/resolve/{REVISION}/traces.jsonl"
        urllib.request.urlretrieve(url, out)
    h = hashlib.sha256()
    with out.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    if h.hexdigest() != SHA256:
        raise SystemExit(f"{out}: sha256 {h.hexdigest()}, expected {SHA256}")
    return out


def prepare(src: pathlib.Path | None = None) -> pathlib.Path:
    """One row per request: session, stream, kind, model, t, in, out, api_time, and its blocks (offsets into one array)."""
    src = src or DATA / "traces.jsonl"
    models: dict[str, int] = {}
    rows, blocks, offs = [], [], [0]
    with src.open() as fh:
        for s, line in enumerate(fh):
            trace = json.loads(line)
            flat = []
            for r in trace["requests"]:
                if r.get("type") == "subagent":
                    for i, q in enumerate(r["requests"]):
                        flat.append((q, r["agent_id"], 1 if i == 0 else 2))
                else:
                    flat.append((r, None, 0))
            streams: dict = {}
            for q, agent, kind in sorted(flat, key=lambda x: x[0]["t"]):
                m = models.setdefault(q["model"], len(models))
                st = streams.setdefault(agent, len(streams))
                rows.append((s, st, kind, m, q["t"], q["in"], q["out"], q.get("api_time") or 0.0))
                b = np.asarray(q["hash_ids"], dtype=np.int64)
                if b.size and b.max() >= 2**31:
                    raise SystemExit("hash id does not fit int32")
                blocks.append(b.astype(np.int32))
                offs.append(offs[-1] + b.size)
    out = DATA / "traces.npz"
    r = np.array(rows, dtype=np.float64)
    np.savez(out, rows=r, blocks=np.concatenate(blocks), offs=np.array(offs, dtype=np.int64),
             models=np.array(sorted(models, key=models.get)))
    return out


def load():
    z = np.load(DATA / "traces.npz")
    return z["rows"], z["blocks"], z["offs"], [str(m) for m in z["models"]]


# ---------------------------------------------------------------- the serving side

class Replica:
    __slots__ = ("cap", "free", "pin", "evicted", "overflow", "dead", "restarts")

    def __init__(self, cap_blocks: int):
        self.cap = cap_blocks
        self.free: collections.OrderedDict = collections.OrderedDict()   # cached, unpinned: front is evicted first
        self.pin: dict = {}                                              # block -> running requests holding it
        self.evicted = 0
        self.overflow = 0                                                # blocks admitted beyond capacity
        self.dead: set = set()                                           # pinned at a restart: dropped on release
        self.restarts = 0

    def restart(self) -> None:
        """Worker churn: a restarted engine has an empty cache (running requests' blocks are dropped when they end)."""
        self.free.clear()
        self.dead = set(self.pin)
        self.restarts += 1

    def lead(self, keys) -> int:
        n = 0
        free, pin = self.free, self.pin
        for k in keys:
            if k in pin or k in free:
                n += 1
            else:
                break
        return n

    def admit(self, keys) -> None:
        free, pin = self.free, self.pin
        for k in keys:
            c = pin.get(k)
            if c is not None:
                pin[k] = c + 1
                continue
            if k in free:
                del free[k]
            elif len(free) + len(pin) >= self.cap:
                if free:
                    free.popitem(last=False)
                    self.evicted += 1
                else:
                    self.overflow += 1
            pin[k] = 1

    def release(self, keys) -> None:
        free, pin = self.free, self.pin
        for k in reversed(keys):          # tail first into the queue: a prompt's tail is evicted before its head
            c = pin[k]
            if c > 1:
                pin[k] = c - 1
            else:
                del pin[k]
                if k in self.dead:
                    self.dead.discard(k)
                else:
                    free[k] = None


def shared_prefix(a: np.ndarray, b: np.ndarray) -> int:
    n = min(a.size, b.size)
    if n == 0:
        return 0
    neq = np.flatnonzero(a[:n] != b[:n])
    return int(neq[0]) if neq.size else n


# ---------------------------------------------------------------- the replay

def run(replicas: int, capacity: int, window_h: float = 24.0, copies: int = 1, seed: int = 0, data=None,
        restart_h: float = 0.0, on_request=None) -> dict:
    """Every session `copies` times (each copy its own cache keys), each copy starting at a seeded uniform offset in
    [0, window_h). Load is reported as measured (requests and prompt tokens in flight over the window), not set.

    on_request, if given, is called for every request before it is admitted, with (now, row index, session copy, keys,
    resident prefix tokens, pools). It must only read: switch_points.py uses it to record what each policy would see."""
    rows, blocks, offs, models = data or load()
    n_sess = int(rows[:, 0].max()) + 1
    n_req = len(rows)
    window = window_h * 3600
    rng = random.Random(seed)
    start = np.array([rng.uniform(0, window) for _ in range(n_sess * copies)])     # index: copy * n_sess + session
    req = np.tile(np.arange(n_req), copies)
    copy = np.repeat(np.arange(copies), n_req)
    sess_eff = copy * n_sess + rows[req, 0].astype(np.int64)
    arrive = start[sess_eff] + rows[req, 4]
    finish = arrive + rows[req, 7]

    # replicas per model in proportion to its input tokens, at least one each
    tok = np.bincount(rows[:, 3].astype(int), weights=rows[:, 5], minlength=len(models))
    per_model = np.maximum(1, np.round(replicas * tok / tok.sum())).astype(int)
    pools = [[Replica(capacity // BLOCK) for _ in range(k)] for k in per_model]

    # worker churn: each replica restarts at exponential intervals with mean restart_h hours (0: never)
    churn = random.Random(seed + 1)
    flat = [r for p in pools for r in p]
    nxt = [churn.expovariate(1 / (restart_h * 3600)) if restart_h else float("inf") for _ in flat]

    # measured load over the window: requests and prompt tokens in flight, time-weighted
    ev_t = np.concatenate([arrive, finish])
    ev_n = np.concatenate([np.ones_like(arrive), -np.ones_like(arrive)])
    ev_k = np.concatenate([rows[req, 5], -rows[req, 5]])
    o = np.argsort(ev_t, kind="stable")
    ev_t, n_fly, k_fly = ev_t[o], np.cumsum(ev_n[o]), np.cumsum(ev_k[o])
    dt = np.diff(np.clip(ev_t, 0, window))
    measured = {"inflight_requests_mean": float((n_fly[:-1] * dt).sum() / window),
            "inflight_tokens_mean": float((k_fly[:-1] * dt).sum() / window),
            "inflight_tokens_peak": float(k_fly.max())}

    order = np.argsort(arrive, kind="stable")
    done: list = []                                       # (time, seq, replica, keys)
    last: dict = {}                                       # (session, stream) -> (model, end time, blocks)
    hist: dict = {}                                       # (session, stream, model) -> [end of last use, blocks sent]
    warm: dict = {}                                       # (session, stream, model) -> (end time, blocks) of its last call
    acc = collections.defaultdict(float)
    seq = 0
    for e in order:
        now = arrive[e]
        i = int(req[e])
        while done and done[0][0] <= now:
            _, _, rep, keys = heapq.heappop(done)
            rep.release(keys)
        for j, r in enumerate(flat):
            while nxt[j] <= now:
                r.restart()
                nxt[j] += churn.expovariate(1 / (restart_h * 3600))
        s, st, kind, m = int(sess_eff[e]), int(rows[i, 1]), int(rows[i, 2]), int(rows[i, 3])
        n_in = rows[i, 5]
        b = blocks[offs[i]:offs[i + 1]]
        keys = [(s << 32) | int(x) for x in b]
        leads = [r.lead(keys) for r in pools[m]]
        best = max(range(len(leads)), key=lambda j: (leads[j], -len(pools[m][j].pin)))
        truth = min(n_in, leads[best] * BLOCK)
        prev = last.get((s, st))
        gap = now - prev[1] if prev else float("inf")
        shared = min(n_in, shared_prefix(b, prev[2]) * BLOCK) if prev else 0.0
        # the strongest estimate the Router can make from its own traffic: the prefix of this request it has already
        # sent to this model on this stream, if that model was last used on the stream within the TTL
        hk = (s, st, m)
        h = hist.get(hk)
        hlead = 0
        if h is not None:
            seen = h[1]
            for x in b.tolist():
                if x not in seen:
                    break
                hlead += 1
        hgap = now - h[0] if h is not None else float("inf")
        # semantic-router #8821: the Router keeps every model that served the stream within the TTL, not only the last,
        # and credits a model with what it shares with that model's own last call on the stream
        w = warm.get(hk)
        wgap = now - w[0] if w is not None else float("inf")
        wshared = min(n_in, shared_prefix(b, w[1]) * BLOCK) if w is not None else 0.0
        est = {}
        for ttl in TTLS:
            est[f"last{ttl:.0f}"] = shared if (prev and prev[0] == m and gap <= ttl) else 0.0
            est[f"hist{ttl:.0f}"] = min(n_in, hlead * BLOCK) if hgap <= ttl else 0.0
            est[f"warm{ttl:.0f}"] = wshared if wgap <= ttl else 0.0
            # the Router itself credits the request's history to a model it considers warm: own history, gated on the
            # last model being m (main) or on m having served the stream within the TTL (#8821)
            est[f"rlast{ttl:.0f}"] = min(n_in, hlead * BLOCK) if (prev and prev[0] == m and hgap <= ttl) else 0.0
            est[f"rwarm{ttl:.0f}"] = min(n_in, hlead * BLOCK) if hgap <= ttl else 0.0
        est["histinf"] = min(n_in, hlead * BLOCK)

        acc["requests"] += 1
        acc["input"] += n_in
        acc["truth"] += truth
        bucket = next(lbl for lo, hi, lbl in GAPS if lo <= gap < hi) if prev else "first call of its stream"
        acc[f"input|{bucket}"] += n_in
        acc[f"truth|{bucket}"] += truth
        acc[f"requests|{bucket}"] += 1
        kind_lbl = ("main", "subagent first call", "subagent later call")[kind]
        acc[f"input|{kind_lbl}"] += n_in
        acc[f"truth|{kind_lbl}"] += truth
        for name, e in est.items():
            over, under = max(0.0, e - truth), max(0.0, truth - e)   # expects cache that is gone / misses cache that is there
            wrong = (e >= 0.5 * n_in) != (truth >= 0.5 * n_in)
            acc[f"est_{name}"] += e
            acc[f"over_{name}"] += over
            acc[f"under_{name}"] += under
            acc[f"wrong_{name}"] += wrong
            acc[f"over_{name}|{bucket}"] += over
            acc[f"under_{name}|{bucket}"] += under
            acc[f"under_{name}|{kind_lbl}"] += under
            acc[f"over_{name}|{kind_lbl}"] += over

        # model changes on a stream: was the old model's prefix still resident had the request stayed?
        if prev and prev[0] != m:
            stay = min(n_in, max(r.lead(keys) for r in pools[prev[0]]) * BLOCK)
            acc["switches"] += 1
            acc["switch_input"] += n_in
            acc["switch_stay_truth"] += stay
            acc["switch_stay_warm"] += stay >= 0.5 * n_in
            acc["switch_stay_shared"] += shared

        if on_request is not None:
            on_request(now, i, s, keys, truth, pools)
        rep = pools[m][best]
        rep.admit(keys)
        seq += 1
        heapq.heappush(done, (now + rows[i, 7], seq, rep, keys))
        last[(s, st)] = (m, now + rows[i, 7], b)
        warm[hk] = (now + rows[i, 7], b)
        if h is None:
            hist[hk] = h = [0.0, set()]
        h[0] = now + rows[i, 7]
        h[1].update(b.tolist())

    cap_total = capacity * int(per_model.sum())
    measured["kv_utilisation"] = measured["inflight_tokens_mean"] / cap_total
    out = {"config": {"replicas": int(per_model.sum()), "replicas_per_model": dict(zip(models, per_model.tolist())),
                      "capacity_tokens": capacity, "copies": copies, "seed": seed,
                      "window_h": window_h, "restart_h": restart_h},
           "load": measured,
           "restarts": sum(r.restarts for r in flat),
           "evicted_blocks": sum(r.evicted for p in pools for r in p),
           "overflow_blocks": sum(r.overflow for p in pools for r in p)}
    out.update({k: v for k, v in acc.items()})
    return out


# ---------------------------------------------------------------- reporting

def pct(a: float, b: float) -> str:
    return f"{100 * a / b:.1f}%" if b else "-"


NAMES = [("hist300", "own history, TTL 5 min"), ("hist3600", "own history, TTL 1 h"),
         ("histinf", "own history, no TTL"), ("last300", "last model only, TTL 5 min")]
# semantic-router #8821, before and after, as the Router credits a model: the request's history the model has seen, if
# the model is the stream's last one (main) or served the stream within the TTL (the fix). The Router's TTL is 1 h; 5 min
# is a provider's default cache lifetime. (last*/warm* instead credit only the prefix shared with one earlier call.)
NAMES_8821 = [("rlast3600", "before: last model only, TTL 1 h"), ("rwarm3600", "after: every model within TTL 1 h"),
              ("rlast300", "before: last model only, TTL 5 min"), ("rwarm300", "after: every model within TTL 5 min")]


def table(results: list[dict], names=NAMES) -> str:
    """Per configuration: cached share (truth), and for each Router-side estimate the tokens it overstates (expects
    cache that was evicted) and understates (cache it does not know about), as shares of all input tokens, and the
    share of requests it puts on the wrong side of half the prompt cached."""
    head = "| KV per replica | open sessions | evicted blocks | cached (truth) | " + " | ".join(
        f"{lbl}: over / under / wrong" for _, lbl in names) + " |"
    head = head.replace("| KV per replica | open sessions |",
                        "| KV per replica | restarts | session copies in 24 h | in flight: requests / prompt tokens (share of KV) |", 1)
    lines = [head, "|" + "---|" * (6 + len(names))]
    for r in results:
        c, inp, n = r["config"], r["input"], r["requests"]
        cells = [f"{pct(r['over_' + k], inp)} / {pct(r['under_' + k], inp)} / {pct(r['wrong_' + k], n)}" for k, _ in names]
        churn = f"every {c['restart_h']:g} h" if c.get("restart_h") else "none"
        ld = r["load"]
        lines.append(f"| {c['capacity_tokens'] / 1e6:g}M | {churn} | {c['copies']} x 336 | {ld['inflight_requests_mean']:.1f} / "
                     f"{ld['inflight_tokens_mean'] / 1e6:.1f}M ({100 * ld['kv_utilisation']:.0f}%) | {r['evicted_blocks']:,} | "
                     f"{pct(r['truth'], inp)} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("fetch")
    sub.add_parser("prepare")
    r = sub.add_parser("run")
    r.add_argument("--replicas", type=int, default=8)
    r.add_argument("--capacity", type=int, default=2_000_000, help="KV cache per replica, tokens")
    r.add_argument("--window-h", type=float, default=24.0, help="session copies start uniformly within this window")
    r.add_argument("--copies", type=int, default=1, help="copies of each session, each with its own cache keys")
    r.add_argument("--seed", type=int, default=0)
    r.add_argument("--restart-h", type=float, default=0.0, help="mean hours between restarts of each replica (0: none)")
    r.add_argument("--json")
    g = sub.add_parser("grid")
    g.add_argument("--out", default=str(HERE / "results"))
    a = ap.parse_args(argv)
    if a.cmd == "fetch":
        print(fetch())
    elif a.cmd == "prepare":
        print(prepare())
    elif a.cmd == "run":
        res = run(a.replicas, a.capacity, a.window_h, a.copies, a.seed, restart_h=a.restart_h)
        print(json.dumps(res, indent=1)) if not a.json else pathlib.Path(a.json).write_text(json.dumps(res, indent=1))
        print(table([res]), file=sys.stderr)
    elif a.cmd == "grid":
        out = pathlib.Path(a.out)
        out.mkdir(parents=True, exist_ok=True)
        data = load()
        results = []
        runs = [(1_000_000, 1, 0.0), (1_000_000, 4, 0.0), (1_000_000, 8, 0.0), (1_000_000, 8, 4.0), (2_000_000, 8, 0.0)]
        for cap, copies, restart_h in runs:
            res = run(8, cap, 24.0, copies, 0, data, restart_h=restart_h)
            results.append(res)
            name = f"c{cap // 1_000_000}M-x{copies}" + (f"-restart{restart_h:g}h" if restart_h else "")
            (out / f"{name}.json").write_text(json.dumps(res, indent=1))
            print(table([res]).splitlines()[-1], flush=True)
        (out / "grid.md").write_text(table(results) + "\n")
        (out / "before-after-8821.md").write_text(table(results, NAMES_8821) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
