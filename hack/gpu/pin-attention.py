#!/usr/bin/env python3
"""StatefulSet JSON on stdin -> the same with vLLM's --attention-backend set to argv[1], or removed if argv[1] is empty.
    kubectl -n ilo-gpu get statefulset vllm -o json | python3 -I hack/gpu/pin-attention.py FLASH_ATTN | kubectl replace -f -
"""
import json
import sys

FLAG = "--attention-backend"
sts = json.load(sys.stdin)
c = sts["spec"]["template"]["spec"]["containers"][0]
args = [str(a) for a in c.get("args", [])]
if FLAG in args:
    i = args.index(FLAG)
    del args[i:i + 2]
args = [a for a in args if not a.startswith(FLAG + "=")]
if len(sys.argv) > 1 and sys.argv[1]:
    args += [FLAG, sys.argv[1]]
c["args"] = args
for k in ("resourceVersion", "uid", "creationTimestamp", "generation", "managedFields"):
    sts["metadata"].pop(k, None)
sts.pop("status", None)
json.dump(sts, sys.stdout)
