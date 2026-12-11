"""Validate replay.py's cache model against a real vLLM engine: the README's "not yet validated" step.

A slice of the traces is replayed through one vLLM replica with KV cache events on. Each request's prompt is made of
real tokens so the engine's prefix cache sees the same sharing structure as the simulator: every K-th trace block
(the last of each group of K, so it identifies the whole prefix before it, the trace's block ids being chained)
becomes one 16-token engine block whose token ids are a fixed function of (session, block id); prompts are truncated
to MAX_BLOCKS engine blocks. The same keys then go through replay.py's Replica (same capacity, the engine's own
send/finish times), and the two are compared per request: the engine's cached prefix (usage cached_tokens) against
the simulator's resident prefix, and the engine's stored/evicted blocks (KV events) against the simulator's.

    python engine_check.py plan --sessions 10 20 40 --seeds 0 1 2 --root runs/   # runs/s20-seed0/plan.jsonl ...
    python engine_check.py send --plan runs/x/plan.jsonl --url http://127.0.0.1:18000 --out runs/x/requests.jsonl
    python engine_check.py compare --dir runs/x --capacity 999
    python engine_check.py summary runs/*                   # one table over runs

What differs from replay.py on purpose: one model's pool of one replica (the cache policy is per engine); the time
between requests is the trace's compressed by --speedup, and a request holds its blocks for as long as the engine
actually takes, not the recorded api_time (the simulator is driven by the measured send and finish times, so it is
the cache policy that is compared, not the timing model); output is one token.
"""
from __future__ import annotations

import argparse
import collections
import heapq
import json
import pathlib
import random
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import numpy as np

import replay

ENGINE_BLOCK = 16                 # vLLM --block-size
VOCAB_LO, VOCAB_SPAN = 1000, 30000  # token ids used (Phi-3.5's vocabulary is 32,064; avoids the special tokens)
# vLLM 0.32 never stores the block holding a prompt's last token, and never counts it as a hit (measured: a prompt of
# n whole blocks leaves n-1 blocks cached, whatever the output length). At real scale that is 16 tokens per request;
# here one engine block stands for K trace blocks, so every prompt ends with one extra token: its n blocks then all
# lie before the last token, are all stored and can all be hit, as replay.py assumes. The extra token and the output
# share one partial, never-cached block (the simulator's "output block").
TAIL_TOKEN = 500


def _mix(x: int) -> int:
    """splitmix64: a fixed, well-spread function, so distinct keys get distinct token blocks."""
    x = (x + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    return x ^ (x >> 31)


def block_tokens(key: int) -> list[int]:
    return [VOCAB_LO + _mix(key * ENGINE_BLOCK + j) % VOCAB_SPAN for j in range(ENGINE_BLOCK)]


# ---------------------------------------------------------------- plan

def plan(sessions: int, seed: int, k: int, max_blocks: int, speedup: float, window: float, duration: float,
         model: str | None, data=None) -> list[dict]:
    rows, blocks, offs, models = data or replay.load()
    if model is None:   # the pool with the most input tokens (Opus 4.8 in these traces)
        tok = np.bincount(rows[:, 3].astype(int), weights=rows[:, 5], minlength=len(models))
        m = int(tok.argmax())
    else:
        m = models.index(model)
    sess_ids = sorted({int(s) for s in rows[rows[:, 3] == m, 0]})
    rng = random.Random(seed)
    chosen = rng.sample(sess_ids, sessions)
    out = []
    for s in chosen:
        idx = np.flatnonzero((rows[:, 0] == s) & (rows[:, 3] == m))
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
            keys = [(s << 32) | int(x) for x in sampled]
            out.append({"arrive": round(float(arrive), 4), "session": s, "stream": int(rows[i, 1]),
                        "trace_row": int(i), "keys": keys})
    out.sort(key=lambda r: r["arrive"])
    for j, r in enumerate(out):
        r["id"] = j
    return out


# ---------------------------------------------------------------- send

def send(plan_rows: list[dict], url: str, model: str, concurrency: int, out: pathlib.Path, timeout: float) -> dict:
    """Open loop at the planned times, at most `concurrency` in flight (a request that would exceed it waits in the
    client; its actual send time is recorded, and the comparison uses the actual times)."""
    sem = threading.Semaphore(concurrency)
    lock = threading.Lock()
    fh = out.open("w")
    stats = collections.Counter()

    def one(r):
        body = json.dumps({"model": model, "prompt": [t for k in r["keys"] for t in block_tokens(k)] + [TAIL_TOKEN],
                           "max_tokens": 1, "temperature": 0}).encode()
        req = urllib.request.Request(url.rstrip("/") + "/v1/completions", body, {"Content-Type": "application/json"})
        t_send = time.time()
        rec = {"id": r["id"], "t_send": t_send, "n_blocks": len(r["keys"])}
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
        for r in plan_rows:
            wait = t0 + r["arrive"] - time.time()
            if wait > 0:
                time.sleep(wait)
            sem.acquire()
            late = max(late, time.time() - (t0 + r["arrive"]))
            pool.submit(one, r)
    fh.close()
    return {"t0": t0, "requests": len(plan_rows), **stats, "max_client_delay_s": round(late, 2),
            "wall_s": round(time.time() - t0, 1)}


# ---------------------------------------------------------------- compare

def _release(rep, keys) -> None:
    """A finished request's prompt blocks join the eviction queue; its output block (negative key) is freed empty: the
    engine reuses empty blocks before it evicts a cached one (measured: with them queued like cached blocks the
    simulator evicted 709 blocks in a run where the engine evicted none)."""
    for k in keys:
        if k < 0:
            del rep.pin[k]
    rep.release([k for k in keys if k >= 0])


def simulate(plan_rows, reqs, capacity: int, scratch: bool) -> dict:
    """replay.Replica driven by the engine's measured send/finish times. With scratch=True each running request also
    holds one uncached block (its tail token and output, see TAIL_TOKEN) while it runs, as the engine does."""
    by_id = {r["id"]: r for r in plan_rows}
    rep = replay.Replica(capacity)
    done: list = []
    lead = {}
    scratch_ids = set()
    for q in sorted(reqs, key=lambda q: q["t_send"]):
        while done and done[0][0] <= q["t_send"]:
            _, _, keys = heapq.heappop(done)
            _release(rep, keys)
        keys = list(by_id[q["id"]]["keys"])
        lead[q["id"]] = rep.lead(keys)
        if scratch:
            sk = -(q["id"] + 1)
            scratch_ids.add(sk)
            keys = keys + [sk]
        rep.admit(keys)
        heapq.heappush(done, (q["t_end"], q["id"], keys))
    while done:
        _, _, keys = heapq.heappop(done)
        _release(rep, keys)
    final = {k for k in list(rep.free) + list(rep.pin) if k >= 0}
    return {"lead": lead, "evicted": rep.evicted, "overflow": rep.overflow, "final": final}


def engine_residency(events: list[dict], token_key: dict, reqs) -> dict:
    """The engine's own resident set over time from its KV events (BlockStored adds, BlockRemoved and
    AllBlocksCleared remove), and from it each request's resident prefix at its send time."""
    hash_key: dict = {}
    resident: set = set()
    unknown = 0
    evs = sorted((e for e in events if "type" in e), key=lambda e: (e["ts"], e.get("seq") or 0))
    stored = sum(len(e["block_hashes"]) for e in evs if e["type"] == "BlockStored")
    removed = sum(len(e["block_hashes"]) for e in evs if e["type"] == "BlockRemoved")
    out = {}
    j = 0
    for q in sorted(reqs, key=lambda q: q["t_send"]):
        while j < len(evs) and evs[j]["ts"] <= q["t_send"]:
            e = evs[j]
            j += 1
            if e["type"] == "BlockStored":
                toks = e.get("token_ids") or []
                bs = e.get("block_size") or ENGINE_BLOCK
                for n, h in enumerate(e["block_hashes"]):
                    key = token_key.get(tuple(toks[n * bs:(n + 1) * bs]))
                    if key is None:
                        unknown += 1
                        continue
                    hash_key[str(h)] = key
                    resident.add(key)
            elif e["type"] == "BlockRemoved":
                for h in e["block_hashes"]:
                    key = hash_key.pop(str(h), None)
                    if key is not None:
                        resident.discard(key)
            elif e["type"] == "AllBlocksCleared":
                resident.clear()
                hash_key.clear()
        keys = q["_keys"]
        n = 0
        for k in keys:
            if k not in resident:
                break
            n += 1
        out[q["id"]] = n
    for e in evs[j:]:    # to the end of the run: the engine's final resident set
        if e["type"] == "BlockStored":
            toks, bs = e.get("token_ids") or [], e.get("block_size") or ENGINE_BLOCK
            for n, h in enumerate(e["block_hashes"]):
                key = token_key.get(tuple(toks[n * bs:(n + 1) * bs]))
                if key is not None:
                    hash_key[str(h)] = key
                    resident.add(key)
        elif e["type"] == "BlockRemoved":
            for h in e["block_hashes"]:
                key = hash_key.pop(str(h), None)
                if key is not None:
                    resident.discard(key)
        elif e["type"] == "AllBlocksCleared":
            resident.clear()
            hash_key.clear()
    return {"lead": out, "stored": stored, "removed": removed, "unknown_blocks": unknown, "final": resident}


def compare(d: pathlib.Path, capacity: int) -> dict:
    plan_rows = [json.loads(x) for x in (d / "plan.jsonl").open()]
    reqs = [json.loads(x) for x in (d / "requests.jsonl").open()]
    ok = [q for q in reqs if q.get("status") == 200]
    by_id = {r["id"]: r for r in plan_rows}
    for q in ok:
        q["_keys"] = by_id[q["id"]]["keys"]
    eng = {q["id"]: q["cached_tokens"] // ENGINE_BLOCK for q in ok}
    n_tok = sum(len(q["_keys"]) for q in ok)

    def score(pred: dict) -> dict:
        over = sum(max(0, pred[i] - eng[i]) for i in eng)
        under = sum(max(0, eng[i] - pred[i]) for i in eng)
        exact = sum(pred[i] == eng[i] for i in eng)
        wrong = 0
        for q in ok:
            n = len(q["_keys"])
            wrong += (pred[q["id"]] * 2 >= n) != (eng[q["id"]] * 2 >= n)
        return {"over": over / n_tok, "under": under / n_tok, "exact_requests": exact / len(ok),
                "wrong_side_of_half": wrong / len(ok)}

    res = {"requests_ok": len(ok), "requests_failed": len(reqs) - len(ok), "prompt_blocks": n_tok,
           "engine_cached_share": sum(eng.values()) / n_tok, "capacity_blocks": capacity}
    # load, as replay.py reports it: blocks of running requests, time-weighted, as a share of capacity
    ev = sorted([(q["t_send"], len(q["_keys"]) + 1) for q in ok] + [(q["t_end"], -(len(q["_keys"]) + 1)) for q in ok])
    t = np.array([x[0] for x in ev])
    c = np.cumsum([x[1] for x in ev])
    dt = np.diff(t)
    span = t[-1] - t[0]
    res["inflight_blocks_mean"] = float((c[:-1] * dt).sum() / span) if span > 0 else 0.0
    res["inflight_share_of_kv"] = res["inflight_blocks_mean"] / capacity
    res["inflight_requests_mean"] = float(sum(q["t_end"] - q["t_send"] for q in ok) / span) if span > 0 else 0.0
    finals = {}
    for name, cap, scratch in (("sim", capacity, True), ("sim_no_output_block", capacity, False),
                               ("sim_capacity_plus_1", capacity + 1, True)):
        s = simulate(plan_rows, ok, cap, scratch)
        finals[name] = s["final"]
        res[name] = {**score(s["lead"]), "sim_cached_share": sum(s["lead"][i] for i in eng) / n_tok,
                     "evicted": s["evicted"], "overflow": s["overflow"]}
    evp = d / "events.jsonl"
    if evp.exists():
        events = []
        for line in evp.open():
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                pass
        token_key = {}
        for r in plan_rows:
            for k in r["keys"]:
                token_key[tuple(block_tokens(k))] = k
        er = engine_residency(events, token_key, ok)
        fin, sim_fin = er["final"], finals["sim"]
        res["final_resident"] = {"engine": len(fin), "sim": len(sim_fin), "both": len(fin & sim_fin),
                                 "jaccard": len(fin & sim_fin) / max(1, len(fin | sim_fin))}
        res["events"] = {**score(er["lead"]), "stored": er["stored"], "removed": er["removed"],
                         "unknown_blocks": er["unknown_blocks"],
                         "types": dict(collections.Counter(e.get("type", "meta") for e in events))}
    (d / "compare.json").write_text(json.dumps(res, indent=1))
    return res


def summary(dirs: list[pathlib.Path]) -> str:
    head = ("| run | requests | KV held by running requests | engine cached | sim cached | sim over / under / exact"
            " / wrong | engine evicted (events) / sim evicted | final resident blocks: engine / sim / Jaccard |")
    lines = [head, "|" + "---|" * 8]
    for d in dirs:
        p = d / "compare.json"
        if not p.exists():
            continue
        r = json.loads(p.read_text())
        s, e = r["sim"], r.get("events") or {}
        lines.append(
            f"| {d.name} | {r['requests_ok']} | {r['inflight_share_of_kv']:.0%} | {r['engine_cached_share']:.1%} | "
            f"{s['sim_cached_share']:.1%} | {s['over']:.2%} / {s['under']:.2%} / {s['exact_requests']:.1%} / "
            f"{s['wrong_side_of_half']:.1%} | "
            + (f"{e['removed']} / {s['evicted']} | {r['final_resident']['engine']} / {r['final_resident']['sim']} / "
               f"{r['final_resident']['jaccard']:.3f} |" if e else f"- / {s['evicted']} | - |"))
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan", help="one plan per (sessions, seed): <root>/s<S>-seed<N>/plan.jsonl (loads the traces once)")
    p.add_argument("--sessions", type=int, nargs="+", default=[20])
    p.add_argument("--seeds", type=int, nargs="+", default=[0])
    p.add_argument("--k", type=int, default=64, help="trace blocks per engine block")
    p.add_argument("--max-blocks", type=int, default=128)
    p.add_argument("--speedup", type=float, default=60.0, help="trace time / run time")
    p.add_argument("--window", type=float, default=300.0, help="session starts spread over this many seconds")
    p.add_argument("--duration", type=float, default=600.0, help="requests planned after this are dropped")
    p.add_argument("--model", default=None)
    p.add_argument("--root", type=pathlib.Path, required=True)
    s = sub.add_parser("send")
    s.add_argument("--plan", type=pathlib.Path, required=True)
    s.add_argument("--url", default="http://127.0.0.1:18000")
    s.add_argument("--model", default="phi3.5:3.8b-mini-instruct-q4_K_M")
    s.add_argument("--concurrency", type=int, default=8)
    s.add_argument("--timeout", type=float, default=120.0)
    s.add_argument("--out", type=pathlib.Path, required=True)
    c = sub.add_parser("compare")
    c.add_argument("--dir", type=pathlib.Path, required=True)
    c.add_argument("--capacity", type=int, required=True, help="usable KV blocks (vLLM's num_gpu_blocks minus 1)")
    m = sub.add_parser("summary")
    m.add_argument("dirs", nargs="+", type=pathlib.Path)
    a = ap.parse_args(argv)
    if a.cmd == "plan":
        data = replay.load()
        for n in a.sessions:
            for seed in a.seeds:
                rows = plan(n, seed, a.k, a.max_blocks, a.speedup, a.window, a.duration, a.model, data)
                out = a.root / f"s{n}-seed{seed}" / "plan.jsonl"
                out.parent.mkdir(parents=True, exist_ok=True)
                with out.open("w") as fh:
                    for r in rows:
                        fh.write(json.dumps(r) + "\n")
                nb = [len(r["keys"]) for r in rows]
                print(f"{out.parent.name}: {len(rows)} requests, {sum(nb)} blocks (median {int(np.median(nb))}, "
                      f"max {max(nb)}), {len(rows) / max(r['arrive'] for r in rows):.1f} req/s planned, "
                      f"last at {rows[-1]['arrive']:.0f} s", flush=True)
    elif a.cmd == "send":
        rows = [json.loads(x) for x in a.plan.open()]
        print(json.dumps(send(rows, a.url, a.model, a.concurrency, a.out, a.timeout)))
    elif a.cmd == "compare":
        print(json.dumps(compare(a.dir, a.capacity), indent=1))
    else:
        print(summary(a.dirs))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
