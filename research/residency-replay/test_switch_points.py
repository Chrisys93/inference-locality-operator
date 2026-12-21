import unittest

import numpy as np

import replay
import switch_points as sp


def traces(reqs, models=("opus", "sonnet")):
    """reqs: (session, stream, kind, model, t, api_time, block ids); 64 tokens per block."""
    rows = np.array([(s, st, k, m, t, len(b) * replay.BLOCK, 10, d) for s, st, k, m, t, d, b in reqs], dtype=float)
    blocks = np.concatenate([np.array(b, dtype=np.int32) for *_, b in reqs])
    offs = np.cumsum([0] + [len(b) for *_, b in reqs])
    return rows, blocks, offs, list(models)


def record(reqs, cap_blocks, proposed=1):
    data = traces(reqs)
    rec = sp.Recorder(data[0], proposed)
    out = replay.run(1, cap_blocks * replay.BLOCK, 1e-9, 1, 0, data, on_request=rec)
    table = rec.table()
    pts = sp.points(table, {0})
    sp.add_evicted(pts, table, data[1], data[2])
    return out, table, pts


A1, A2 = list(range(10)), list(range(12))


class SwitchPoints(unittest.TestCase):
    def test_warm_stream(self):
        _, _, p = record([(0, 0, 0, 0, 0, 1, A1), (0, 0, 0, 0, 11, 1, A2)], 100)
        self.assertEqual(len(p["i"]), 1)                       # the first call has no receipt
        self.assertEqual(p["resident"][0], 10 * 64)
        self.assertEqual(p["receipt_prefix"][0], 10 * 64)
        self.assertEqual(p["evicted"][0], 0)
        self.assertAlmostEqual(p["age"][0], 10, places=3)
        self.assertEqual(p["resident_b"][0], 0)

    def test_evicted_within_ttl(self):
        # another stream of the same model fills the cache between the two calls: the receipt is 10 s old, the cache gone
        other = list(range(100, 115))
        _, _, p = record([(0, 0, 0, 0, 0, 1, A1), (0, 1, 1, 0, 3, 1, other), (0, 0, 0, 0, 11, 1, A2)], 15)
        self.assertEqual(len(p["i"]), 1)                       # the subagent call is not a point
        self.assertEqual(p["resident"][0], 0)
        self.assertEqual(p["evicted"][0], 10 * 64)
        self.assertEqual(sp.summary(p)[0]["half_evicted"], 1)

    def test_shortened_prompt_is_not_eviction(self):
        _, _, p = record([(0, 0, 0, 0, 0, 1, A1), (0, 0, 0, 0, 11, 1, A1[:4])], 100)
        self.assertEqual(p["evicted"][0], 0)

    def test_model_change_and_turns_left(self):
        calls = [(0, 0, 0, m, 10 * n, 1, A1) for n, m in enumerate((0, 0, 0, 1, 0, 0))]
        _, t, p = record(calls, 100)
        self.assertEqual(p["i"].tolist(), [1, 2, 5])           # not the call after a change: its receipt is the other model's
        self.assertEqual(p["turns_left"].tolist(), [1, 0, 0])

    def test_hook_changes_nothing(self):
        data = traces([(0, 0, 0, 0, 0, 1, A1), (0, 0, 0, 0, 11, 1, A2)])
        plain = replay.run(1, 640, 1e-9, 1, 0, data)
        hooked = replay.run(1, 640, 1e-9, 1, 0, data, on_request=sp.Recorder(data[0], 1))
        self.assertEqual(plain, hooked)


if __name__ == "__main__":
    unittest.main()
