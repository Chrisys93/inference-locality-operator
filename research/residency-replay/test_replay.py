"""The cache model's arithmetic on tiny cases: python -m unittest test_replay -v (from this directory)."""
import unittest

import numpy as np

import replay
from replay import Replica, shared_prefix


class CacheModel(unittest.TestCase):
    def test_lead_stops_at_first_missing_block(self):
        r = Replica(10)
        r.admit([1, 2, 3])
        r.release([1, 2, 3])
        self.assertEqual(r.lead([1, 2, 3, 4]), 3)
        self.assertEqual(r.lead([1, 9, 3]), 1)

    def test_tail_is_evicted_before_head_and_pinned_blocks_stay(self):
        r = Replica(4)
        r.admit([1, 2, 3])
        r.release([1, 2, 3])          # free queue: 3, 2, 1 (3 evicted first)
        r.admit([7, 8])               # needs one eviction: 3 goes
        self.assertEqual(r.lead([1, 2, 3]), 2)
        self.assertEqual(r.evicted, 1)
        r.admit([5, 6])               # 7, 8 pinned; 2 then 1 are evicted
        self.assertEqual(r.lead([1]), 0)
        self.assertEqual(r.lead([7, 8]), 2)

    def test_overflow_when_everything_is_pinned(self):
        r = Replica(2)
        r.admit([1, 2])
        r.admit([3])
        self.assertEqual(r.overflow, 1)

    def test_a_hit_moves_blocks_out_of_the_eviction_queue(self):
        r = Replica(3)
        r.admit([1, 2]); r.release([1, 2])
        r.admit([1, 2]); r.admit([3]); r.admit([4])   # 1 and 2 are pinned again: nothing evictable
        self.assertEqual(r.lead([1, 2]), 2)
        self.assertEqual(r.overflow, 1)

    def test_restart_empties_the_cache_and_drops_running_blocks_on_release(self):
        r = Replica(10)
        r.admit([1, 2]); r.release([1, 2])
        r.admit([3])
        r.restart()
        self.assertEqual(r.lead([1]), 0)
        r.release([3])
        self.assertEqual(r.lead([3]), 0)

    def test_shared_prefix(self):
        a = np.array([1, 2, 3, 4], dtype=np.int32)
        self.assertEqual(shared_prefix(a, np.array([1, 2, 9], dtype=np.int32)), 2)
        self.assertEqual(shared_prefix(a, a[:2]), 2)
        self.assertEqual(shared_prefix(a, np.array([], dtype=np.int32)), 0)


if __name__ == "__main__":
    unittest.main()


class SideCall(unittest.TestCase):
    """semantic-router #8821 on one stream: a long call to model 0, a short side call to model 1, then the next long
    call to model 0. Remembering the last model only, the third call is credited with nothing although its prefix is
    resident; remembering every model within the TTL credits it with what it shares with model 0's last call."""

    def test_every_model_within_ttl_sees_the_warm_prefix(self):
        main1, side, main2 = np.arange(1, 11), np.array([500]), np.arange(1, 13)
        blocks = np.concatenate([main1, side, main2]).astype(np.int32)
        offs = np.array([0, 10, 11, 23], dtype=np.int64)
        #               session, stream, kind, model, t, in, out, api_time
        rows = np.array([[0, 0, 0, 0, 0.0, 640, 10, 1.0],
                         [0, 0, 0, 1, 10.0, 64, 5, 1.0],
                         [0, 0, 0, 0, 20.0, 768, 10, 1.0]])
        r = replay.run(2, 1_000_000, window_h=0.0, data=(rows, blocks, offs, ["big", "small"]))
        self.assertEqual(r["truth"], 640)                      # the third call finds model 0's 10 blocks resident
        self.assertEqual(r["est_last300"], 0)                  # the side call replaced model 0 as the last model
        self.assertEqual(r["est_warm300"], 640)
        self.assertEqual(r["under_last300"], 640)
        self.assertEqual(r["under_warm300"], 0)
        self.assertEqual(r["over_warm300"], 0)

