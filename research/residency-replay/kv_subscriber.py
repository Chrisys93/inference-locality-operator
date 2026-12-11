"""Runs INSIDE the vLLM pod (its Python has pyzmq, msgspec and vLLM): subscribes to the engine's KV cache events and
prints one JSON line per event to stdout, which engine_check.py's driver writes to events.jsonl on the host.

    kubectl exec -i vllm-kv-0 -- python3 -u - [endpoint] [stop_file] [max_seconds] < kv_subscriber.py > events.jsonl

Prints {"ready": ...} once subscribed (ZMQ drops what is published before a subscriber connects, so the driver waits
for it). Ends when stop_file exists or after max_seconds, whichever comes first, so a dropped `kubectl exec` cannot
leave it running in the pod for long.
"""
import json
import os
import sys
import time

import msgspec
import zmq

endpoint = sys.argv[1] if len(sys.argv) > 1 else "tcp://127.0.0.1:5557"
stop_file = sys.argv[2] if len(sys.argv) > 2 else "/tmp/kvsub.stop"
max_seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 3600.0

try:  # vLLM's own event types, so the fields come out named; raw msgpack lists if the module moved
    from vllm.distributed.kv_events import KVEventBatch
    decoder = msgspec.msgpack.Decoder(type=KVEventBatch)
except Exception as e:  # noqa: BLE001
    print(json.dumps({"warning": f"typed decoder unavailable: {e}"}), flush=True)
    decoder = None


def plain(x):
    if isinstance(x, (bytes, bytearray)):
        return x.hex()
    if isinstance(x, (list, tuple)):
        return [plain(v) for v in x]
    if isinstance(x, dict):
        return {k: plain(v) for k, v in x.items()}
    if isinstance(x, msgspec.Struct):
        d = {f: plain(getattr(x, f)) for f in x.__struct_fields__}
        d["type"] = type(x).__name__
        return d
    if isinstance(x, int) and not isinstance(x, bool) and abs(x) >= 2**53:
        return str(x)          # JSON readers lose precision above 2^53; hashes are compared as strings anyway
    return x


if os.path.exists(stop_file):
    os.remove(stop_file)
ctx = zmq.Context()
sock = ctx.socket(zmq.SUB)
sock.setsockopt(zmq.SUBSCRIBE, b"")
sock.setsockopt(zmq.RCVTIMEO, 500)
sock.connect(endpoint)
time.sleep(1.0)                       # let the subscription reach the publisher before declaring ready
print(json.dumps({"ready": time.time(), "endpoint": endpoint}), flush=True)
end = time.time() + max_seconds
n = 0
while time.time() < end and not os.path.exists(stop_file):
    try:
        parts = sock.recv_multipart()
    except zmq.Again:
        continue
    recv = time.time()
    payload = parts[-1]
    seq = int.from_bytes(parts[1], "big") if len(parts) >= 3 else None
    if decoder is not None:
        batch = decoder.decode(payload)
        ts, events = batch.ts, batch.events
    else:
        raw = msgspec.msgpack.decode(payload)
        ts, events = raw[0], raw[1]
    for ev in events:
        d = plain(ev) if not isinstance(ev, list) else {"raw": plain(ev)}
        d["ts"], d["recv"], d["seq"] = ts, recv, seq
        print(json.dumps(d), flush=True)
        n += 1
print(json.dumps({"stopped": time.time(), "events": n}), flush=True)
