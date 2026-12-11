"""engine_check.py: token mapping, the simulator driven by measured times, and the engine's residency from KV events."""
import engine_check as ec


def test_block_tokens_fixed_and_distinct():
    a, b = ec.block_tokens(1 << 32 | 7), ec.block_tokens(1 << 32 | 8)
    assert a == ec.block_tokens(1 << 32 | 7)
    assert len(a) == ec.ENGINE_BLOCK and a != b
    assert all(ec.VOCAB_LO <= t < ec.VOCAB_LO + ec.VOCAB_SPAN for t in a + b)


def _req(i, t0, t1, keys):
    return {"id": i, "t_send": t0, "t_end": t1, "_keys": keys}


def test_simulate_hits_and_eviction():
    plan = [{"id": 0, "keys": [1, 2, 3]}, {"id": 1, "keys": [1, 2, 3]}, {"id": 2, "keys": [9, 8, 7]},
            {"id": 3, "keys": [1, 2, 3]}]
    reqs = [_req(0, 0, 1, [1, 2, 3]), _req(1, 2, 3, [1, 2, 3]), _req(2, 4, 5, [9, 8, 7]), _req(3, 6, 7, [1, 2, 3])]
    # capacity 4 blocks, one output block per request: request 2 needs 4 and evicts all of request 0's blocks
    s = ec.simulate(plan, reqs, 4, scratch=True)
    assert s["lead"][0] == 0
    assert s["lead"][1] == 3          # whole prompt resident (the tail token is what gets recomputed)
    assert s["lead"][3] == 0          # evicted by request 2
    big = ec.simulate(plan, reqs, 100, scratch=True)
    assert big["lead"][3] == 3 and big["evicted"] == 0


def test_engine_residency_from_events():
    k1, k2 = 11, 12
    t1, t2 = ec.block_tokens(k1), ec.block_tokens(k2)
    token_key = {tuple(t1): k1, tuple(t2): k2}
    events = [{"type": "BlockStored", "ts": 1.0, "block_hashes": ["a", "b"], "token_ids": t1 + t2, "block_size": 16},
              {"type": "BlockRemoved", "ts": 3.0, "block_hashes": ["b"]},
              {"type": "AllBlocksCleared", "ts": 5.0}]
    reqs = [_req(0, 2.0, 2.5, [k1, k2, 99]), _req(1, 4.0, 4.5, [k1, k2, 99]), _req(2, 6.0, 6.5, [k1, 99])]
    r = ec.engine_residency(events, token_key, reqs)
    assert r["lead"] == {0: 2, 1: 1, 2: 0}   # 99 never stored
    assert r["stored"] == 2 and r["removed"] == 1 and r["unknown_blocks"] == 0
