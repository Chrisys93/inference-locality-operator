"""Prices the switch points of switch_points.py under each policy arm (#5442 (b); design in SWITCH_ORACLE.md).

Arms (each decides hold or switch at every point):
  hold, switch    constants
  main            semantic-router's EvaluateCacheSwitch on the last receipt, its age, the TTL and 3 remaining turns
  residency       the same function, with the cached prefix set to what is resident now, age 0
  warm            main, with the receipt's turn priced as a warm one (its whole prompt read from cache). Main multiplies
                  the last turn's cost by the remaining turns, so a turn that wrote its prompt once counts as if every
                  later turn wrote it again; this arm removes that, to keep it apart from eviction
  warm+resid.     warm, with the resident prefix in place of the whole prompt, age 0
  warm+res.+turns the same, told the stream's true remaining turns (within the horizon)
  rate            warm, with the prefix discounted by the evicted share measured from earlier receipts (turns whose
                  prompt grew: the receipt's prefix minus what the next answer read); no residency signal
  policy          the cost terms of #8533's session policy (pkg/sessionpolicy, Decide), from the same receipt: warm
                  share = the last answer's cached / prompt tokens, within its TTL; guardrails and margin not applied
  policy+resid.   the same, with the warm share set to what is resident now, age 0
  oracle          the cheaper action, knowing both outcomes
The decisions of the middle seven come from the Go function itself (tools/cacheswitch_eval), not from a port; only the
receipt it is given changes. API prices: the receipt reports reads and writes. Self-hosted: reads only, as vLLM does, so
after a cold turn main sees an empty cache.

Outcome of an action: the cost of this turn and the stream's next ones, up to `horizon` turns in all.
  hold    this turn reads what is resident on the current model and writes the rest
  switch  this turn reads what the proposed model holds (here: nothing) and writes the rest
  later turns, both: the cached tokens the replay found for that turn. B's cache is thus as exposed to eviction after
  the switch as A's was; assuming B always warm would credit the switch with A's bad luck (--b-always-warm does it).
Quality is equal by construction. Costs are in units of A's price for one uncached prompt token.

    python switch_arms.py switch-runs/c1M-x8 [--rows rows.jsonl]
"""
from __future__ import annotations

import argparse
import json
import pathlib
import subprocess
import tempfile

import numpy as np

HERE = pathlib.Path(__file__).resolve().parent
GO = HERE / "switch-runs" / "cacheswitch_eval"
ARMS = ("hold", "switch", "main", "residency", "warm", "rate", "warm+resid.", "warm+res.+turns", "policy", "policy+resid.",
        "oracle")
SESSIONS = 336
# relative to A's prompt price: read, write, completion. api: reads 0.1, 5-minute writes 1.25; self: reads free, a miss
# costs its prefill. Completion 5 in both. B costs `ratio` times A on every item.
PRICES = {"api": (0.1, 1.25, 5.0), "self": (0.0, 1.0, 5.0)}


def price(kind: str, ratio: float = 1.0) -> dict:
    read, write, comp = PRICES[kind]
    return {"currency": "USD", "prompt_per_1m": ratio, "cached_input_per_1m": read * ratio,
            "cache_write_per_1m": write * ratio, "completion_per_1m": comp * ratio}


def turn_cost(p: dict, n_in, cached, out):
    return cached * p["cached_input_per_1m"] + (n_in - cached) * p["cache_write_per_1m"] + out * p["completion_per_1m"]


def outcomes(z, a: dict, b: dict, horizon: int, b_always_warm: bool = False):
    """(cost of holding, cost of switching, turns counted) per point."""
    i = z["pt_i"]
    n_in, out, res = z["rec_in"], z["rec_out"], np.minimum(z["rec_resident"], z["rec_in"])
    later_b = res.copy()
    if b_always_warm:
        later_b[i] = np.maximum(res[i], z["pt_shared"])
    ca, cb = turn_cost(a, n_in, res, out), turn_cost(b, n_in, later_b, out)
    sa, sb = np.r_[0, np.cumsum(ca)], np.r_[0, np.cumsum(cb)]
    turns = np.minimum(z["pt_turns_left"] + 1, horizon)
    end = i + turns
    hold = sa[end] - sa[i]
    switch = turn_cost(b, n_in[i], np.minimum(z["pt_resident_b"], n_in[i]), out[i]) + sb[end] - sb[i + 1]
    return hold, switch, turns


def eviction_rate(z) -> np.ndarray:
    """Per point, the evicted share measured on the turns before it (#5442, sohom-cs): over earlier points whose
    prompt grew (an edited or compacted prompt also lowers the reads), the receipt's prefix minus what the next answer
    read, over the receipt's prefix. Measured from receipts alone; one model here, so one rate."""
    exp, res = z["pt_receipt_prefix"], np.minimum(z["pt_resident"], z["pt_receipt_prefix"])
    grown = z["pt_in"] >= exp
    order = np.argsort(z["rec_t"][z["pt_i"]], kind="stable")
    num = np.where(grown, np.maximum(exp - res, 0), 0)[order]
    den = np.where(grown, exp, 0)[order]
    cn, cd = np.cumsum(num) - num, np.cumsum(den) - den           # strictly earlier points
    out = np.empty(len(exp))
    out[order] = np.divide(cn, cd, out=np.zeros_like(cn), where=cd > 0)
    return out


def receipts(z, arm: str, writes_reported: bool):
    """(prompt, cached, write, age) of the receipt each arm gives the function."""
    prompt, n = z["pt_receipt_prefix"], len(z["pt_i"])
    zero, resident = np.zeros(n), np.minimum(z["pt_resident"], z["pt_receipt_prefix"])
    if arm == "main":
        cached = np.minimum(z["pt_receipt_cached"], prompt)
        return prompt, cached, prompt - cached if writes_reported else zero, z["pt_age"]
    if arm == "residency":
        return prompt, resident, zero, zero
    if arm == "warm":
        return prompt, prompt, zero, z["pt_age"]
    if arm == "policy":
        return prompt, np.minimum(z["pt_receipt_cached"], prompt), zero, z["pt_age"]
    if arm == "rate":
        return prompt, prompt * (1 - eviction_rate(z)), zero, z["pt_age"]
    if arm == "policy+resid.":
        return prompt, resident, zero, zero
    return resident, resident, zero, zero                        # warm+resid.


def go_decide(z, a: dict, b: dict, ttl: int, arm: str, turns=None, writes_reported: bool = True) -> np.ndarray:
    """True where EvaluateCacheSwitch allows the switch. turns: array, or None for main's default of 3."""
    prompt, cached, write, age = receipts(z, arm, writes_reported)
    n, prev = len(prompt), z["pt_i"] - 1
    v = np.column_stack([prompt, cached, write, z["rec_out"][prev], age, np.full(n, -1.0) if turns is None else turns])
    with tempfile.NamedTemporaryFile("w", suffix=".json") as f:
        json.dump({"current": "A", "proposed": "B", "rates": {"A": a, "B": b},
                   "config": {"cache_ttl_seconds": ttl, "default_remaining_turns": 3}}, f)
        f.flush()
        flags = ["-policy"] if arm.startswith("policy") else []
        raw = subprocess.run([str(GO), "-bulk", f.name, *flags], input=v.astype("<f8").tobytes(), capture_output=True, check=True)
    d = np.frombuffer(raw.stdout, dtype=np.uint8)
    if len(d) != n or (d == 2).any():
        raise RuntimeError(f"{len(d)} decisions for {n} points, {int((d == 2).sum())} fallbacks")
    return d == 1


def decide(z, kind, a, b, ttl, hold, switch, turns) -> dict:
    n, w = len(hold), kind == "api"
    d = {k: go_decide(z, a, b, ttl, k, None, w) for k in ("main", "residency", "warm", "rate", "warm+resid.", "policy",
                                                         "policy+resid.")}
    return {"hold": np.zeros(n, bool), "switch": np.ones(n, bool), **d,
            "warm+res.+turns": go_decide(z, a, b, ttl, "warm+resid.", turns, w), "oracle": switch < hold}


def ttft(fit: dict, uncached, cached):
    """Seconds to the first token on the decided turn, from ttft_calib.py's linear fit. Linear in tokens: the engine
    was measured up to 4k tokens, these prompts run to hundreds of thousands, where attention's quadratic part
    makes long prefills slower than this (an underestimate that grows with length; the same for every arm)."""
    return fit["overhead_s"] + uncached * fit["s_per_uncached_token"] + cached * max(fit["s_per_cached_token"], 0.0)


def evaluate(z, kind: str, ratio: float, ttl: int, horizon: int, warm: bool = False, boot: int = 500,
             fit: dict | None = None) -> dict:
    a, b = price(kind), price(kind, ratio)
    hold, switch, turns = outcomes(z, a, b, horizon, warm)
    d = decide(z, kind, a, b, ttl, hold, switch, turns)
    i = z["pt_i"]
    n_in = z["rec_in"][i]
    miss = {False: n_in - np.minimum(z["pt_resident"], n_in), True: n_in - np.minimum(z["pt_resident_b"], n_in)}
    sess = (z["rec_session"][i].astype(int)) % SESSIONS           # copies of a session are one cluster
    cost = {k: np.where(v, switch, hold) for k, v in d.items()}
    per = {k: np.bincount(sess, weights=c, minlength=SESSIONS) for k, c in cost.items()}
    w = np.random.default_rng(0).multinomial(SESSIONS, np.full(SESSIONS, 1 / SESSIONS), size=boot)
    best = per["oracle"]
    out = {"price": kind, "ratio": ratio, "ttl": ttl, "horizon": horizon, "points": len(i), "arms": {}}
    for k in ARMS:
        over = (w @ per[k]) / (w @ best) - 1
        gain = 1 - (w @ per[k]) / (w @ per["main"])
        out["arms"][k] = {
            "switch_share": float(d[k].mean()), "differs_from_oracle": float((d[k] != d["oracle"]).mean()),
            "differs_from_main": float((d[k] != d["main"]).mean()),
            "over_oracle": float(per[k].sum() / best.sum() - 1), "over_oracle_ci": np.percentile(over, [2.5, 97.5]).tolist(),
            "saves_vs_main": float(1 - per[k].sum() / per["main"].sum()), "saves_vs_main_ci": np.percentile(gain, [2.5, 97.5]).tolist(),
            "uncached_this_turn": float(np.where(d[k], miss[True], miss[False]).mean())}
        if fit is not None:
            unc = np.where(d[k], miss[True], miss[False])
            t = ttft(fit, unc, n_in - unc)
            out["arms"][k]["ttft_s"] = {"mean": float(t.mean()), "p50": float(np.percentile(t, 50)),
                                        "p95": float(np.percentile(t, 95))}
    return out


def write_rows(z, path, kind="api", ratio=0.6, horizon=3) -> None:
    """One row per point in policy_eval.py's layout; quality equal by construction."""
    hold, switch, _ = outcomes(z, price(kind), price(kind, ratio), horizon)
    s, st, r = z["rec_session"][z["pt_i"]].astype(int), z["rec_stream"][z["pt_i"]].astype(int), z["rec_row"][z["pt_i"]].astype(int)
    with open(path, "w") as f:
        for j in range(len(hold)):
            f.write(json.dumps({"id": f"{s[j]}:{st[j]}:{r[j]}", "task": f"session-{s[j] % SESSIONS}", "attempts": {
                "hold": {"ok": 1, "cost": hold[j] / 1e6}, "switch": {"ok": 1, "cost": switch[j] / 1e6}}}) + "\n")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run")
    ap.add_argument("--rows")
    ap.add_argument("--b-always-warm", action="store_true")
    ap.add_argument("--ttft", help="fit.json from ttft_calib.py: adds each arm's time to first token")
    a = ap.parse_args(argv)
    z = dict(np.load(f"{a.run}.npz"))
    if a.rows:
        write_rows(z, a.rows)
        return 0
    fit = json.loads(pathlib.Path(a.ttft).read_text()) if a.ttft else None
    res = [evaluate(z, k, ratio, ttl, h, a.b_always_warm, fit=fit) for k in PRICES for ratio in (0.6, 0.2) for ttl in (300, 3600)
           for h in (3, 20)]
    pathlib.Path(f"{a.run}.arms{'-bwarm' if a.b_always_warm else ''}.json").write_text(json.dumps(res, indent=1))
    for r in res:
        print(f"{r['price']} B={r['ratio']} ttl={r['ttl']} h={r['horizon']}: " + " | ".join(
            f"{k} sw {v['switch_share']:.1%} +{v['over_oracle']:.1%}" for k, v in r["arms"].items()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
