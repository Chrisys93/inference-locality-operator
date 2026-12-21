"""Time to first token against cached and uncached prompt tokens, measured on one vLLM engine (#5442 (b)).

switch_arms.py counts the prompt tokens each arm leaves uncached on the turn it decides. This turns those counts into
seconds for one self-hosted engine: TTFT = overhead + uncached / prefill rate (+ cached x a small per-token cost of
reading the cache), fitted by least squares on requests whose uncached part is set exactly:

- the prefix cache is emptied (POST /reset_prefix_cache, VLLM_SERVER_DEV_MODE) before each cold request;
- a prompt of L random token ids is sent cold, then again (all but the last block cached), then a prompt sharing its
  first P tokens with it (P cached, L - P not);
- one output token, streamed; TTFT is the time to the first streamed chunk, measured at the client.

The engine is hack/gpu/vllm-kv.yaml (Phi-3.5-mini AWQ, RTX 5070 Ti Laptop GPU, max 4,096 tokens), port-forwarded to
--url. The rates are this engine's, not a hosted model's: they give the TTFT of the self-hosted price set only.

    python ttft_calib.py --url http://127.0.0.1:18000 --out engine-runs/ttft-001 [--reps 5]
"""
from __future__ import annotations

import argparse
import json
import pathlib
import random
import time
import urllib.request

import numpy as np

LENGTHS = (256, 512, 1024, 2048, 3072, 3840)
SHARED = (0.25, 0.5, 0.75)
VOCAB = (1000, 30000)            # token ids well inside Phi-3.5's vocabulary, away from special tokens


def post(url: str, body: dict | None = None, stream: bool = False):
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    return urllib.request.urlopen(req, timeout=300)


def ttft(base: str, model: str, ids: list[int]) -> tuple[float, int | None]:
    """Seconds to the first streamed chunk, and the cached prompt tokens the engine reports."""
    body = {"model": model, "prompt": ids, "max_tokens": 1, "temperature": 0, "stream": True,
            "stream_options": {"include_usage": True}}
    t0 = time.perf_counter()
    first, cached = None, None
    with post(f"{base}/v1/completions", body) as r:
        for raw in r:
            line = raw.decode().strip()
            if not line.startswith("data:") or line == "data: [DONE]":
                continue
            if first is None:
                first = time.perf_counter() - t0
            u = json.loads(line[5:]).get("usage")
            if u:
                cached = ((u.get("prompt_tokens_details") or {}).get("cached_tokens"))
    return first, cached


def measure(base: str, model: str, reps: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    rows = []
    for rep in range(reps):
        for n in LENGTHS:
            ids = [rng.randrange(*VOCAB) for _ in range(n)]
            post(f"{base}/reset_prefix_cache").read()
            for kind, prompt in [("cold", ids), ("warm", ids)] + [
                    (f"shared{f}", ids[:int(f * n)] + [rng.randrange(*VOCAB) for _ in range(n - int(f * n))])
                    for f in SHARED]:
                t, cached = ttft(base, model, prompt)
                rows.append({"rep": rep, "len": n, "kind": kind, "ttft": t, "cached": cached})
                print(json.dumps(rows[-1]), flush=True)
    return rows


def fit(rows: list[dict]) -> dict:
    """TTFT = a + b * uncached + c * cached, by least squares (cached as the engine reports it)."""
    r = [x for x in rows if x["cached"] is not None and x["rep"] > 0]          # rep 0 warms up kernels
    cached = np.array([x["cached"] for x in r], float)
    unc = np.array([x["len"] for x in r], float) - cached
    y = np.array([x["ttft"] for x in r])
    X = np.column_stack([np.ones_like(y), unc, cached])
    coef, *_ = np.linalg.lstsq(X, y, rcond=None)
    pred = X @ coef
    return {"overhead_s": coef[0], "s_per_uncached_token": coef[1], "s_per_cached_token": coef[2],
            "prefill_tokens_per_s": 1 / coef[1] if coef[1] > 0 else None, "n": len(y),
            "r2": 1 - ((y - pred) ** 2).sum() / ((y - y.mean()) ** 2).sum(),
            "max_abs_err_s": float(np.abs(y - pred).max())}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", default="http://127.0.0.1:18000")
    ap.add_argument("--model", default="phi3.5:3.8b-mini-instruct-q4_K_M")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rows = measure(a.url.rstrip("/"), a.model, a.reps, a.seed)
    (out / "ttft.jsonl").write_text("".join(json.dumps(x) + "\n" for x in rows))
    f = {k: (float(v) if v is not None else None) for k, v in fit(rows).items()}
    (out / "fit.json").write_text(json.dumps(f, indent=1))
    print(json.dumps(f))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
