"""E4 offline check: which buckets the loadgen's facts prompts fall into under the byte-prefix key (the scorer's
FNV-1a 64 over the first 2,048 bytes of "role\\ncontent\\n", internal/buckets/buckets.go) and under the context key
(FNV-1a 64 over the x-context-id value), for a short and a long shared template. No cluster, no GPU.

    python research/e4/offline_buckets.py
"""
import importlib.util
import json
import os
import pathlib
import random
import sys

LOADGEN = pathlib.Path(__file__).resolve().parents[2] / "hack" / "sim-baseline" / "loadgen.py"
BUCKETS, PREFIX = 64, 2048


def fnv1a64(b: bytes) -> int:
    h = 0xcbf29ce484222325
    for x in b:
        h = ((h ^ x) * 0x100000001b3) & 0xFFFFFFFFFFFFFFFF
    return h


def byte_key(text: str) -> int:
    return fnv1a64(text.encode()[:PREFIX]) % BUCKETS


def load(preamble_words: int, layout: str, wording: str):
    os.environ.update({"TARGET": "http://unused", "PROMPTS": "facts", "PREAMBLE_WORDS": str(preamble_words),
                       "LAYOUT": layout, "WORDING": wording})
    spec = importlib.util.spec_from_file_location(f"lg{preamble_words}{layout}{wording}", LOADGEN)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    out = []
    for pw in (40, 400):
        for layout, wording in (("context_first", "identical"), ("question_first", "paraphrase")):
            m = load(pw, layout, wording)
            rng = random.Random(1)
            by_doc_byte, by_doc_ctx, byte_buckets = {}, {}, set()
            for i in range(2000):
                doc = m.pick_doc(rng, i)
                prompt, _ = m.facts_prompt(rng, doc, i)
                text = "user\n" + prompt + "\n"                       # PromptText of a one-message chat request
                b = byte_key(text)
                byte_buckets.add(b)
                by_doc_byte.setdefault(doc, set()).add(b)
                by_doc_ctx[doc] = fnv1a64(f"service-{doc}".encode()) % BUCKETS
            row = {"preamble_words": pw, "preamble_bytes": len(m.PREAMBLE.encode()), "layout": layout,
                   "wording": wording, "docs_seen": len(by_doc_byte),
                   "byte_key_buckets_used": len(byte_buckets),
                   "byte_key_buckets_per_doc": round(sum(map(len, by_doc_byte.values())) / len(by_doc_byte), 2),
                   "ctx_key_buckets_used": len(set(by_doc_ctx.values()))}
            out.append(row)
            print(json.dumps(row))
    return out


if __name__ == "__main__":
    sys.exit(main() and 0)
