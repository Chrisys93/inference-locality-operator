"""Switch points for #5442 (b): what the Router believes and what is resident, at every turn it could switch models.

Design: SWITCH_ORACLE.md. The replay runs as usual and a read-only hook records every main-stream request. A switch
point is a main-stream request whose previous call on the same stream ran on the same, `--current`, model: the Router
holds a receipt for that model and is assumed to propose `--proposed`. Every eligible request is a point (no
sampling): an arm's choice is priced as a one-step what-if and never changes the replay, so all arms see the same points.

    python switch_points.py --copies 8 --capacity 1000000 [--restart-h 4 --seed 0] --out switch-runs/c1M-x8
"""
from __future__ import annotations

import argparse
import json
import pathlib

import numpy as np

import replay

FIELDS = ("session", "stream", "t", "end", "model", "in", "out", "resident", "resident_b", "row")
GAPS = ((0, 300, "under 5 min"), (300, 3600, "5 min to 1 h"), (3600, float("inf"), "over 1 h"))


class Recorder:
    """The replay's on_request hook: one record per main-stream request (kind 0)."""

    def __init__(self, rows, proposed: int):
        self.rows, self.proposed, self.rec = rows, proposed, []

    def __call__(self, now, i, s, keys, truth, pools) -> None:
        r = self.rows[i]
        if int(r[2]) != 0:
            return
        res_b = min(r[5], max(p.lead(keys) for p in pools[self.proposed]) * replay.BLOCK)
        self.rec.append((s, r[1], now, now + r[7], r[3], r[5], r[6], truth, res_b, i))

    def table(self) -> dict:
        a = np.array(self.rec, dtype=np.float64).reshape(-1, len(FIELDS))
        a = a[np.lexsort((a[:, 2], a[:, 1], a[:, 0]))]          # by stream, then time
        return {f: a[:, j] for j, f in enumerate(FIELDS)}


def points(rec: dict, current: set[int]) -> dict:
    """Indices into rec of the switch points, with the receipt's view and the truth of each.

    receipt_prefix: reads plus writes of the previous call, i.e. its whole prompt (what EvaluateCacheSwitch calls the
    cached prefix); age: time since that call ended (0 if it had not ended yet); turns_left: later calls of the stream
    that stay on the current model without a break; evicted: prompt tokens the stream already sent in that call that
    are no longer resident, bounded by this prompt (a shortened prompt is not an eviction)."""
    n = len(rec["t"])
    same = np.zeros(n, dtype=bool)
    same[1:] = ((rec["session"][1:] == rec["session"][:-1]) & (rec["stream"][1:] == rec["stream"][:-1])
                & (rec["model"][1:] == rec["model"][:-1]))
    left = np.zeros(n, dtype=np.int64)
    for k in range(n - 2, -1, -1):
        if same[k + 1]:
            left[k] = left[k + 1] + 1
    ix = np.flatnonzero(same & np.isin(rec["model"], list(current)))
    return {"i": ix, "age": np.maximum(rec["t"][ix] - rec["end"][ix - 1], 0), "receipt_prefix": rec["in"][ix - 1],
            "receipt_cached": rec["resident"][ix - 1], "resident": rec["resident"][ix],
            "resident_b": rec["resident_b"][ix], "in": rec["in"][ix], "turns_left": left[ix]}


def add_evicted(pts: dict, rec: dict, blocks, offs) -> None:
    """Tokens this prompt shares with the previous call but no longer finds resident."""
    out = np.zeros(len(pts["i"]))
    for j, k in enumerate(pts["i"]):
        a, b = int(rec["row"][k]), int(rec["row"][k - 1])
        shared = replay.shared_prefix(blocks[offs[a]:offs[a + 1]], blocks[offs[b]:offs[b + 1]]) * replay.BLOCK
        out[j] = max(0.0, min(shared, rec["in"][k]) - rec["resident"][k])
    pts["evicted"] = out
    pts["shared"] = out + np.minimum(pts["resident"], pts["in"])


def summary(pts: dict) -> list[dict]:
    """Per gap: points, and those where at least half of what was shared with the last call is gone."""
    rows = []
    for lo, hi, name in GAPS:
        m = (pts["age"] >= lo) & (pts["age"] < hi)
        lost = m & (pts["evicted"] > 0) & (pts["evicted"] >= 0.5 * pts["shared"])
        rows.append({"gap": name, "points": int(m.sum()), "any_evicted": int((m & (pts["evicted"] > 0)).sum()),
                     "half_evicted": int(lost.sum()),
                     "evicted_tokens_share": float(pts["evicted"][m].sum() / max(pts["in"][m].sum(), 1))})
    return rows


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--replicas", type=int, default=8)
    ap.add_argument("--capacity", type=int, default=1_000_000)
    ap.add_argument("--copies", type=int, default=1)
    ap.add_argument("--restart-h", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--current", default="opus", help="substring of the models a stream may be moved from")
    ap.add_argument("--proposed", default="claude-sonnet-4-6", help="the model proposed instead")
    ap.add_argument("--out", required=True, help="output prefix: PREFIX.npz and PREFIX.json")
    a = ap.parse_args(argv)
    data = rows, blocks, offs, models = replay.load()
    rec = Recorder(rows, models.index(a.proposed))
    res = replay.run(a.replicas, a.capacity, 24.0, a.copies, a.seed, data, restart_h=a.restart_h, on_request=rec)
    table = rec.table()
    pts = points(table, {j for j, m in enumerate(models) if a.current in m})
    add_evicted(pts, table, blocks, offs)
    out = pathlib.Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(f"{out}.npz", **{f"rec_{k}": v for k, v in table.items()},
                        **{f"pt_{k}": v for k, v in pts.items()}, models=np.array(models))
    info = {"args": vars(a), "points": len(pts["i"]), "by_gap": summary(pts), "replay": res}
    pathlib.Path(f"{out}.json").write_text(json.dumps(info, indent=1))
    print(json.dumps({k: info[k] for k in ("points", "by_gap")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
