#!/usr/bin/env python3
"""
engine_info.py -- record which attention backend (and KV-cache type) each serving engine actually runs with.

    python eval/engine_info.py --namespace code-doc --out eval/results/<group>/engine.json
    python eval/engine_info.py --namespace ilo-gpu --selector app=vllm-pool --out results/<run>/engine.json

The engines choose their attention kernels themselves at start-up unless the deployment pins one (vLLM
--attention-backend, SGLang --attention-backend, llama.cpp --flash-attn, Ollama OLLAMA_FLASH_ATTENTION), and the
choice is only visible in the pod's start-up log. This reads every serving pod's log once, keeps the first
LOG_LINES lines next to the JSON (engine-<pod>.log, so the source of every value can be checked), and writes per pod:
the image, whether the backend was pinned or chosen automatically, the backend found in the log, the KV-cache dtype,
the restart count, and the GPU. A backend that is no longer in the log (log rotated, container restarted) is recorded
as null, never guessed. Exit code 0 even then: a missing record must not stop a run.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess

LOG_LINES = 600
# Pods of these components serve models (code-doc-assistant's chart labels them app.kubernetes.io/component=<x>)
ENGINES = ("vllm", "sglang", "llamacpp", "ollama", "strata")
DEFAULT_SELECTOR = "app.kubernetes.io/component in (" + ",".join(ENGINES) + ")"

# Start-up log lines, per engine. vLLM: "Using FLASH_ATTN attention backend out of potential backends: [...]" (older
# releases: "Using FLASH_ATTN backend." or "Using AttentionBackendEnum.FLASH_ATTN backend"); SGLang prints its resolved
# ServerArgs(... attention_backend='flashinfer' ...); llama.cpp and Ollama's runner print "flash_attn = auto" and,
# when auto, "Flash Attention was auto, set to enabled".
VLLM_BACKEND = re.compile(r"Using (?:AttentionBackendEnum\.|_Backend\.)?([A-Z][A-Z0-9_]+) (?:attention )?backend")
VLLM_CANDIDATES = re.compile(r"potential backends: \[([^\]]*)\]")
VLLM_KV = re.compile(r"kv_cache_dtype=([\w.]+)")
SGLANG_BACKEND = re.compile(r"\battention_backend='([^']*)'")
SGLANG_KV = re.compile(r"\bkv_cache_dtype='([^']*)'")
LLAMA_FA_AUTO = re.compile(r"Flash Attention was auto, set to (\w+)")
LLAMA_FA = re.compile(r"\bflash_attn\s*=\s*(\w+)")
LLAMA_KV = re.compile(r"\btype_k\s*=\s*'?(\w+)'?")
PIN_FLAGS = ("--attention-backend", "--attention-config.backend", "-ac.backend", "--flash-attn", "-fa")
PIN_ENV = ("VLLM_ATTENTION_BACKEND", "OLLAMA_FLASH_ATTENTION")


def _first(rx: re.Pattern, text: str) -> str | None:
    m = rx.search(text)
    return m.group(1) if m else None


def parse_log(kind: str, text: str) -> dict:
    """Attention backend, candidates and KV-cache dtype from an engine's start-up log; None where absent."""
    if kind == "vllm":
        m = VLLM_BACKEND.search(text)
        cands = _first(VLLM_CANDIDATES, text)
        return {"attention_backend": m.group(1) if m else None,
                "candidates": [c.strip(" '\"") for c in cands.split(",")] if cands else None,
                "kv_cache_dtype": _first(VLLM_KV, text), "log_line": m.group(0) if m else None}
    if kind == "sglang":
        b = _first(SGLANG_BACKEND, text)
        return {"attention_backend": b, "candidates": None, "kv_cache_dtype": _first(SGLANG_KV, text),
                "log_line": f"attention_backend='{b}'" if b is not None else None}
    # llama.cpp family (llamacpp, ollama, strata): flash attention on or off is the choice that exists
    fa = _first(LLAMA_FA_AUTO, text) or _first(LLAMA_FA, text)
    return {"attention_backend": f"flash_attn={fa}" if fa else None, "candidates": None,
            "kv_cache_dtype": _first(LLAMA_KV, text), "log_line": fa and f"flash_attn={fa}"}


def kind_of(pod: dict) -> str:
    labels = pod["metadata"].get("labels") or {}
    comp = labels.get("app.kubernetes.io/component", "")
    if comp in ENGINES:
        return comp
    image = pod["spec"]["containers"][0].get("image", "")
    for k, needle in (("vllm", "vllm"), ("sglang", "sglang"), ("ollama", "ollama"), ("llamacpp", "llama")):
        if needle in image:
            return k
    return "unknown"


def pinned(container: dict) -> str | None:
    """The backend the deployment asks for, if any (flag or environment variable); None = the engine chooses."""
    args = [str(a) for a in (container.get("command") or []) + (container.get("args") or [])]
    for i, a in enumerate(args):
        for f in PIN_FLAGS:
            if a == f and i + 1 < len(args):
                return f"{f} {args[i + 1]}"
            if a.startswith(f + "="):
                return a
    for e in container.get("env") or []:
        if e.get("name") in PIN_ENV and e.get("value") not in (None, ""):
            return f"{e['name']}={e['value']}"
    return None


def kubectl(*a: str) -> str:
    return subprocess.run(["kubectl", *a], capture_output=True, text=True, timeout=120, check=True).stdout


def gpu() -> dict | None:
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=name,compute_cap,driver_version", "--format=csv,noheader"],
                             capture_output=True, text=True, timeout=30, check=True).stdout.strip().splitlines()
        name, cap, drv = [x.strip() for x in out[0].split(",")]
        return {"name": name, "compute_capability": cap, "driver": drv}
    except Exception:  # noqa: BLE001
        return None


def collect(namespace: str, selector: str, outdir: str) -> dict:
    pods = json.loads(kubectl("-n", namespace, "get", "pods", "-l", selector, "-o", "json"))["items"]
    engines = []
    for p in pods:
        name, c = p["metadata"]["name"], p["spec"]["containers"][0]
        kind = kind_of(p)
        st = next((s for s in (p.get("status") or {}).get("containerStatuses") or [] if s["name"] == c["name"]), {})
        rec = {"pod": name, "engine": kind, "image": c.get("image"), "image_id": st.get("imageID"),
               "restarts": st.get("restartCount"), "started": (st.get("state") or {}).get("running", {}).get("startedAt"),
               "pinned": pinned(c)}
        try:
            log = kubectl("-n", namespace, "logs", name, "-c", c["name"])
        except Exception as e:  # noqa: BLE001
            log, rec["log_error"] = "", str(e)[:300]
        head = "\n".join(log.splitlines()[:LOG_LINES])
        with open(os.path.join(outdir, f"engine-{name}.log"), "w", encoding="utf-8") as f:
            f.write(head + "\n")
        rec.update(parse_log(kind, log))
        rec["choice"] = "pinned" if rec["pinned"] else "automatic"
        engines.append(rec)
    return {"namespace": namespace, "selector": selector, "gpu": gpu(), "engines": engines}


def flat(info: dict) -> dict[str, str]:
    """MLflow parameters: engine.<engine>.<field>, one value per engine kind (pods of one kind must agree, else
    'mixed: a | b'). Strings: an attention backend is a category, not a number."""
    out: dict[str, set] = {}
    for e in info.get("engines", []):
        for k in ("attention_backend", "choice", "pinned", "kv_cache_dtype", "image"):
            out.setdefault(f"engine.{e['engine']}.{k}", set()).add(str(e.get(k)))
    params = {k: (v.pop() if len(v) == 1 else "mixed: " + " | ".join(sorted(v))) for k, v in out.items()}
    g = info.get("gpu") or {}
    if g:
        params["engine.gpu"] = f"{g['name']} (sm {g['compute_capability']}, driver {g['driver']})"
    return params


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--namespace", required=True)
    ap.add_argument("--selector", default=DEFAULT_SELECTOR)
    ap.add_argument("--out", required=True, help="engine.json path; the logs go next to it")
    args = ap.parse_args(argv)
    outdir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(outdir, exist_ok=True)
    try:
        info = collect(args.namespace, args.selector, outdir)
    except Exception as e:  # noqa: BLE001
        info = {"namespace": args.namespace, "selector": args.selector, "error": str(e)[:500], "engines": []}
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(info, f, indent=1)
    for e in info["engines"]:
        print(f"engine {e['pod']}: {e['engine']} attention={e['attention_backend']} ({e['choice']}"
              f"{', ' + e['pinned'] if e['pinned'] else ''}) kv={e['kv_cache_dtype']} restarts={e['restarts']}")
    if not info["engines"]:
        print("engine_info: no serving pods found" + (f" ({info['error']})" if info.get("error") else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
