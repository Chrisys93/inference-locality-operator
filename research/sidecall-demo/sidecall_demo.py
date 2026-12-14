"""semantic-router #8821 on real engines: does keeping every warm model, not only the last, send an agent's main-loop
request back to the replica that holds its prefix after a side call to another model?

Traffic: sessions of the public Claude Code traces (#5357) that switch models on a stream, scaled to the engine as
research/residency-replay/engine_check.py does (every K-th trace block becomes one 16-token engine block, prompts cut
at MAX_BLOCKS blocks, time compressed by SPEEDUP). The traces' main model (claude-opus-4-8) is served by two equally
good candidates, big-a on replica 0 and big-c on replica 1; every other model is a side call to "small", served on
replica 1. Each big request is routed by semantic-router's own estimator (decider/, built from the local
fix/8821-warm-models checkout): base scores 0.5 plus the same seeded noise in both arms, plus the cache-affinity
adjustment, highest wins. The two arms differ only in what the Router remembers:

    last  semantic-router main: PreviousModel, the last model on the stream
    warm  with #8821: PreviousModel and WarmModels, every model used on the stream within the TTL

The engines report the truth: vLLM's cached_tokens per request.

The Router's memory is keyed as the Router keys it: a Claude Code session sends one session id, so its main agent and
its subagents share one memory.

    python sidecall_demo.py plan  --sessions 4 --seed 0 --out runs/x/plan.jsonl
    python sidecall_demo.py route --plan runs/x/plan.jsonl --policy warm --decider ./decider-bin --out runs/x/warm/routed.jsonl
    python sidecall_demo.py send  --routed runs/x/warm/routed.jsonl --urls http://127.0.0.1:18001 http://127.0.0.1:18002 \
                                  --out runs/x/warm/requests.jsonl
    python sidecall_demo.py summary runs/*                        # one table over every run directory with both arms

Simplifications, on purpose: the Router records a model when the request is routed (it does so when the response
returns; at this time compression the order is the same except for overlapping calls on one stream, which the traces
rarely have); idle ages are in trace time.
"""
from __future__ import annotations

import argparse
import collections
import json
import pathlib
import random
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import numpy as np

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "residency-replay"))
import replay  # noqa: E402
from engine_check import ENGINE_BLOCK, TAIL_TOKEN, block_tokens, simulate  # noqa: E402

BIG_TRACE_MODEL = "claude-opus-4-8"
CANDIDATES = ("big-a", "big-c")
SIDE = "small"
REPLICA = {"big-a": 0, "big-c": 1, SIDE: 1}
TTL = 3600.0          # the Router's warm-model TTL, trace seconds
SERVED = "phi3.5:3.8b-mini-instruct-q4_K_M"   # what both replicas serve (hack/gpu/vllm.yaml); the names above are routing only


# ---------------------------------------------------------------- plan

def plan(sessions: int, seed: int, k: int, max_blocks: int, speedup: float, window: float, duration: float,
         data=None) -> list[dict]:
    rows, blocks, offs, models = data or replay.load()
    big = models.index(BIG_TRACE_MODEL)
    last: dict = {}
    switching = set()
    for i in range(len(rows)):
        key = (int(rows[i, 0]), int(rows[i, 1]))
        m = int(rows[i, 3])
        if key in last and last[key] != m:
            switching.add(key[0])
        last[key] = m
    rng = random.Random(seed)
    chosen = rng.sample(sorted(switching), sessions)
    out = []
    for s in chosen:
        idx = np.flatnonzero(rows[:, 0] == s)
        t0 = rows[idx, 4].min()
        start = rng.uniform(0, window)
        for i in idx:
            arrive = start + (rows[i, 4] - t0) / speedup
            if arrive > duration:
                continue
            b = blocks[offs[i]:offs[i + 1]]
            sampled = b[k - 1::k][:max_blocks]
            if sampled.size == 0:
                continue
            out.append({"arrive": round(float(arrive), 4), "trace_t": float(rows[i, 4]), "session": int(s),
                        "stream": int(rows[i, 1]), "kind": "big" if int(rows[i, 3]) == big else "side",
                        "trace_model": models[int(rows[i, 3])], "trace_row": int(i),
                        "keys": [(int(s) << 32) | int(x) for x in sampled]})
    out.sort(key=lambda r: r["arrive"])
    for j, r in enumerate(out):
        r["id"] = j
    return out


# ---------------------------------------------------------------- route

def _shared(a: list[int], b: list[int]) -> int:
    n = 0
    for x, y in zip(a, b):
        if x != y:
            break
        n += 1
    return n


def session_key(r: dict):
    return r["session"]


def route(plan_rows: list[dict], policy: str, decider: str, seed: int, noise: float, memory_key=session_key) -> list[dict]:
    proc = subprocess.Popen([decider], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    streams: dict = {}     # memory key -> {"turns", "last", "warm": model -> trace time, "keys"}
    held: dict = {}        # (session, stream) -> (big replica that last served it, trace time): where its prefix is
    out = []
    for r in plan_rows:
        key = memory_key(r)
        st = streams.setdefault(key, {"turns": 0, "last": "", "warm": {}, "keys": []})
        hb, ht = held.get((r["session"], r["stream"]), ("", -1e18))
        rec = dict(r, policy=policy, previous_model=st["last"], after_side=st["last"] == SIDE,
                   warm_big=hb if r["trace_t"] - ht <= TTL else "")
        if r["kind"] == "side":
            model = SIDE
        else:
            rnd = random.Random(f"{seed}:{r['id']}")
            base = {c: 0.5 + rnd.uniform(-noise, noise) for c in CANDIDATES}
            ctx = {"turn_index": st["turns"], "previous_model": st["last"], "prompt_cache_key": str(key),
                   "history_tokens": _shared(r["keys"], st["keys"]) * ENGINE_BLOCK,
                   "context_tokens": len(r["keys"]) * ENGINE_BLOCK + 1}
            if policy == "warm":
                ctx["warm_models_idle_s"] = {m: r["trace_t"] - t for m, t in st["warm"].items() if r["trace_t"] - t <= TTL}
            proc.stdin.write(json.dumps({"candidates": list(CANDIDATES), "base": base, "ctx": ctx}) + "\n")
            res = json.loads(proc.stdout.readline())
            adj = res.get("adjustments") or {}
            score = {c: base[c] + adj.get(c, 0.0) for c in CANDIDATES}
            model = max(CANDIDATES, key=lambda c: (score[c], c))
            rec.update(base=base, adjustments=adj, lambda_req=res.get("lambda", 0.0))
            held[(r["session"], r["stream"])] = (model, r["trace_t"])
        rec.update(model=model, replica=REPLICA[model])
        st["turns"] += 1
        st["last"] = model
        st["warm"][model] = r["trace_t"]
        st["keys"] = r["keys"]
        out.append(rec)
    proc.stdin.close()
    proc.wait()
    return out


# ---------------------------------------------------------------- send

def send(routed: list[dict], urls: list[str], concurrency: int, out: pathlib.Path, timeout: float) -> dict:
    """Open loop at the planned times, as engine_check.send, each request to its routed replica."""
    sem = threading.Semaphore(concurrency)
    lock = threading.Lock()
    fh = out.open("w")
    stats = collections.Counter()

    def one(r):
        body = json.dumps({"model": SERVED, "prompt": [t for k in r["keys"] for t in block_tokens(k)] + [TAIL_TOKEN],
                           "max_tokens": 1, "temperature": 0}).encode()
        req = urllib.request.Request(urls[r["replica"]].rstrip("/") + "/v1/completions", body,
                                     {"Content-Type": "application/json"})
        rec = {"id": r["id"], "t_send": time.time()}
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                u = json.loads(resp.read())["usage"]
            rec.update(status=200, prompt_tokens=u["prompt_tokens"],
                       cached_tokens=((u.get("prompt_tokens_details") or {}).get("cached_tokens") or 0))
        except Exception as e:  # noqa: BLE001
            rec.update(status=getattr(e, "code", -1), error=str(e)[:200])
        rec["t_end"] = time.time()
        with lock:
            fh.write(json.dumps(rec) + "\n")
            stats["ok" if rec["status"] == 200 else "error"] += 1
        sem.release()

    t0 = time.time() + 1.0
    late = 0.0
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for r in routed:
            wait = t0 + r["arrive"] - time.time()
            if wait > 0:
                time.sleep(wait)
            sem.acquire()
            late = max(late, time.time() - (t0 + r["arrive"]))
            pool.submit(one, r)
    fh.close()
    return {"requests": len(routed), **stats, "max_client_delay_s": round(late, 2), "wall_s": round(time.time() - t0, 1)}


# ---------------------------------------------------------------- summary

def arm(d: pathlib.Path) -> dict:
    routed = {r["id"]: r for r in map(json.loads, (d / "routed.jsonl").open())}
    reqs = [q for q in map(json.loads, (d / "requests.jsonl").open()) if q.get("status") == 200]
    errors = sum(1 for q in map(json.loads, (d / "requests.jsonl").open()) if q.get("status") != 200)

    def agg(sel):
        qs = [q for q in reqs if sel(routed[q["id"]])]
        p = sum(q["prompt_tokens"] for q in qs)
        lat = [q["t_end"] - q["t_send"] for q in qs]
        return {"n": len(qs), "cached": sum(q["cached_tokens"] for q in qs) / p if p else 0.0,
                "lat_median": statistics.median(lat) if lat else 0.0,
                "to_warm": sum(1 for q in qs if routed[q["id"]]["model"] == routed[q["id"]]["warm_big"])}

    return {"big": agg(lambda r: r["kind"] == "big"),
            "after_side": agg(lambda r: r["kind"] == "big" and r["after_side"] and r["warm_big"]),
            "all": agg(lambda r: True), "errors": errors}


def capacity_from_metrics(prom: pathlib.Path) -> int | None:
    """Usable KV blocks of a replica: num_gpu_blocks from vLLM's cache_config_info, minus the one vLLM keeps back."""
    import re
    for line in prom.open():
        if line.startswith("vllm:cache_config_info"):
            m = re.search(r'num_gpu_blocks="(\d+)"', line)
            if m:
                return int(m.group(1)) - 1
    return None


def cache_model(d: pathlib.Path) -> dict:
    """The replay's cache model per replica, as engine_check.compare does for one: each replica's requests drive
    replay.Replica at the engine's own send and finish times, and the simulated resident prefix is compared with the
    engine's cached_tokens. Capacity from the replica's /metrics."""
    routed = {r["id"]: r for r in map(json.loads, (d / "routed.jsonl").open())}
    ok = [q for q in map(json.loads, (d / "requests.jsonl").open()) if q.get("status") == 200]
    out = {}
    for rep in (0, 1):
        cap = capacity_from_metrics(d / f"metrics-before-{rep}.prom")
        qs = [q for q in ok if routed[q["id"]]["replica"] == rep]
        if cap is None or not qs:
            continue
        rows = [routed[q["id"]] for q in qs]
        lead = simulate(rows, qs, cap, True)["lead"]
        eng = {q["id"]: q["cached_tokens"] // ENGINE_BLOCK for q in qs}
        n_tok = sum(len(routed[i]["keys"]) for i in eng)
        wrong = sum((lead[i] * 2 >= len(routed[i]["keys"])) != (eng[i] * 2 >= len(routed[i]["keys"])) for i in eng)
        out[rep] = {"capacity_blocks": cap, "requests": len(qs),
                    "engine_cached": sum(eng.values()) / n_tok, "sim_cached": sum(lead[i] for i in eng) / n_tok,
                    "over": sum(max(0, lead[i] - eng[i]) for i in eng) / n_tok,
                    "under": sum(max(0, eng[i] - lead[i]) for i in eng) / n_tok,
                    "exact": sum(lead[i] == eng[i] for i in eng) / len(eng), "wrong": wrong / len(eng)}
    return out


def cache_model_table(dirs: list[pathlib.Path]) -> str:
    lines = ["| run | arm | replica | KV blocks | requests | engine cached | sim cached | sim over / under / exact / wrong |",
             "|---|---|---|---|---|---|---|---|"]
    for d in dirs:
        for policy in ("last", "warm"):
            if not (d / policy / "requests.jsonl").exists():
                continue
            for rep, c in cache_model(d / policy).items():
                lines.append(f"| {d.name} | {policy} | {rep} | {c['capacity_blocks']} | {c['requests']} | "
                             f"{100 * c['engine_cached']:.1f}% | {100 * c['sim_cached']:.1f}% | {100 * c['over']:.2f}% / "
                             f"{100 * c['under']:.2f}% / {100 * c['exact']:.1f}% / {100 * c['wrong']:.1f}% |")
    return "\n".join(lines)


def summary(dirs: list[pathlib.Path]) -> str:
    head = ("| run | arm | main-loop requests after a side call: n / to the warm replica / cached / median latency | "
            "all main-loop requests: n / cached / median latency | all requests cached | errors |")
    lines = [head, "|---|---|---|---|---|---|"]
    for d in dirs:
        for policy in ("last", "warm"):
            if not (d / policy / "requests.jsonl").exists():
                continue
            a = arm(d / policy)
            s, b = a["after_side"], a["big"]
            lines.append(f"| {d.name} | {policy} | {s['n']} / {s['to_warm']} / {100 * s['cached']:.1f}% / "
                         f"{s['lat_median']:.3f} s | {b['n']} / {100 * b['cached']:.1f}% / {b['lat_median']:.3f} s | "
                         f"{100 * a['all']['cached']:.1f}% | {a['errors']} |")
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--sessions", type=int, default=4)
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--k", type=int, default=64, help="trace blocks per engine block")
    p.add_argument("--max-blocks", type=int, default=128)
    p.add_argument("--speedup", type=float, default=60.0)
    p.add_argument("--window", type=float, default=60.0, help="session starts spread over this many seconds")
    p.add_argument("--duration", type=float, default=600.0)
    p.add_argument("--out", type=pathlib.Path, required=True)
    r = sub.add_parser("route")
    r.add_argument("--plan", type=pathlib.Path, required=True)
    r.add_argument("--policy", choices=("last", "warm"), required=True)
    r.add_argument("--decider", required=True)
    r.add_argument("--seed", type=int, default=0)
    r.add_argument("--noise", type=float, default=0.005, help="base scores are 0.5 +/- this, the same in both arms")
    r.add_argument("--out", type=pathlib.Path, required=True)
    s = sub.add_parser("send")
    s.add_argument("--routed", type=pathlib.Path, required=True)
    s.add_argument("--urls", nargs=2, required=True, help="replica 0 and replica 1")
    s.add_argument("--concurrency", type=int, default=8)
    s.add_argument("--timeout", type=float, default=120.0)
    s.add_argument("--out", type=pathlib.Path, required=True)
    m = sub.add_parser("summary")
    m.add_argument("dirs", nargs="+", type=pathlib.Path)
    a = ap.parse_args(argv)
    if a.cmd == "plan":
        rows = plan(a.sessions, a.seed, a.k, a.max_blocks, a.speedup, a.window, a.duration)
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text("".join(json.dumps(x) + "\n" for x in rows))
        n = collections.Counter(x["kind"] for x in rows)
        print(json.dumps({"requests": len(rows), **n}))
    elif a.cmd == "route":
        rows = route([json.loads(x) for x in a.plan.open()], a.policy, a.decider, a.seed, a.noise)
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text("".join(json.dumps(x) + "\n" for x in rows))
        big = [x for x in rows if x["kind"] == "big"]
        after = [x for x in big if x["after_side"] and x["warm_big"]]
        print(json.dumps({"policy": a.policy, "big": len(big), "after_side": len(after),
                          "after_side_to_warm": sum(x["model"] == x["warm_big"] for x in after),
                          "per_replica": collections.Counter(x["replica"] for x in rows)}))
    elif a.cmd == "send":
        routed = [json.loads(x) for x in a.routed.open()]
        print(json.dumps(send(routed, a.urls, a.concurrency, a.out, a.timeout)))
    else:
        print(summary(a.dirs))
        print("\nThe replay's cache model against each engine:\n")
        print(cache_model_table(a.dirs))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
