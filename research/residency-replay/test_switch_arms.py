import json
import pathlib
import subprocess
import unittest

import numpy as np

import switch_arms as sa
from test_switch_points import A1, A2, record


def z_of(reqs, cap):
    _, t, p = record(reqs, cap)
    return {**{f"rec_{k}": v for k, v in t.items()}, **{f"pt_{k}": v for k, v in p.items()}}


# three warm turns, then a fourth: 10 s apart, one stream; OTHER evicts everything just before the last turn
WARM = [(0, 0, 0, 0, 10 * n, 1, A1) for n in range(4)]
EVICTED = WARM[:3] + [(0, 1, 1, 0, 25, 1, list(range(100, 115)))] + WARM[3:]


class Pricing(unittest.TestCase):
    def test_outcomes_by_hand(self):
        z = z_of([(0, 0, 0, 0, 0, 1, A1), (0, 0, 0, 0, 10, 1, A2), (0, 0, 0, 0, 20, 1, A2)], 100)
        hold, switch, turns = sa.outcomes(z, sa.price("api"), sa.price("api", 0.5), 3)
        self.assertEqual(turns.tolist(), [2, 1])
        # turn 1: 640 read, 128 written; turn 2: 768 read; 10 output tokens each, in units of A's prompt price
        self.assertAlmostEqual(hold[0], (640 * .1 + 128 * 1.25 + 50) + (768 * .1 + 50))
        self.assertAlmostEqual(switch[0], 0.5 * ((768 * 1.25 + 50) + (768 * .1 + 50)))

    def test_same_price_never_pays(self):
        z = z_of(WARM, 100)
        hold, switch, _ = sa.outcomes(z, sa.price("api"), sa.price("api", 1.0), 20)
        self.assertTrue((hold < switch).all())


@unittest.skipUnless(sa.GO.exists(), "build tools/cacheswitch_eval first")
class Arms(unittest.TestCase):
    def arms(self, reqs, cap, kind="api", horizon=3, ttl=300):
        z = z_of(reqs, cap)
        a, b = sa.price(kind), sa.price(kind, 0.6)
        hold, switch, turns = sa.outcomes(z, a, b, horizon)
        return sa.decide(z, kind, a, b, ttl, hold, switch, turns)

    def test_warm_is_held_by_all(self):
        d = self.arms(WARM, 100)
        for k in ("main", "residency", "warm", "warm+resid.", "oracle"):
            self.assertFalse(d[k][-1], k)

    def test_eviction_flips_the_decision(self):
        d = self.arms(EVICTED, 15)
        self.assertFalse(d["main"][-1])            # the receipt is 10 s old and warm: hold
        self.assertFalse(d["warm"][-1])
        for k in ("residency", "warm+resid.", "oracle"):
            self.assertTrue(d[k][-1], k)

    def test_one_off_write_is_extrapolated_by_main(self):
        for kind in ("api", "self"):
            d = self.arms(WARM, 100, kind)         # first point: the receipt is the stream's first, cold, call
            self.assertTrue(d["main"][0], kind)
            self.assertFalse(d["warm"][0], kind)
            self.assertFalse(d["oracle"][0], kind)

    def test_policy(self):
        # #8533's policy prices an instruction as 3 requests with 1,500 new and 600 output tokens each, so its cache
        # term only weighs in on long prompts: 2,000 blocks (128k tokens) here
        big = list(range(2000))
        warm = [(0, 0, 0, 0, 10 * n, 1, big) for n in range(3)]
        d = self.arms(warm, 2100)
        self.assertFalse(d["policy"][-1])          # warm, read share 1: hold
        self.assertFalse(d["policy+resid."][-1])
        self.assertTrue(d["policy"][0])            # after the cold first call its read share is 0: it moves
        evicted = warm[:2] + [(0, 1, 1, 0, 15, 1, list(range(5000, 7000)))] + warm[2:]
        d = self.arms(evicted, 2100)
        self.assertFalse(d["policy"][-1])          # the receipt still reads warm
        self.assertTrue(d["policy+resid."][-1])

    def test_bulk_equals_json_mode(self):
        z = z_of(EVICTED, 15)
        a, b = sa.price("api"), sa.price("api", 0.6)
        bulk = sa.go_decide(z, a, b, 300, "main")
        prompt, cached, write, age = sa.receipts(z, "main", True)
        lines = "\n".join(json.dumps({"id": str(j), "current": "A", "proposed": "B", "rates": {"A": a, "B": b},
            "receipt": {"model": "A", "cache_reported": True, "usage": {"prompt_tokens": int(prompt[j]),
            "cached_input_tokens": int(cached[j]), "cache_write_tokens": int(write[j]), "completion_tokens": 10}},
            "receipt_age_seconds": age[j], "config": {"cache_ttl_seconds": 300}}) for j in range(len(prompt)))
        out = subprocess.run([str(sa.GO)], input=lines, capture_output=True, text=True, check=True).stdout.splitlines()
        self.assertEqual([json.loads(x)["economics"]["decision"] == "switch" for x in out], bulk.tolist())


if __name__ == "__main__":
    unittest.main()
