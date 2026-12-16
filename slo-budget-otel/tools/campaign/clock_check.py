#!/usr/bin/env python3
"""(2026-12-15) The nodes' clocks in one run, for sanity.py's full check: per direction (the parent's node -> the child's) the share of
the cross-node calls whose child starts before its parent or whose parent ends before its child, and each node's estimated offset
against node-1 (tools/eval/sloeval/clock.py, the method every replay corrects with).  Reads the run's shadow; writes nothing.  One JSON
object on stdout.  Needs numpy: run it with the simulator's venv (sanity.py does).
    clock_check.py RUN_DIR"""
from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "eval"))
from sloeval import clock  # noqa: E402
from sloeval.spans import read_shadow  # noqa: E402


def main() -> int:
    rd = sys.argv[1]
    meta = json.load(open(os.path.join(rd, "meta.json")))
    path = next((os.path.join(rd, f) for f in ("shadow.jsonl.zst", "shadow.jsonl.gz", "shadow.jsonl") if os.path.exists(os.path.join(rd, f))), None)
    if path is None:
        print(json.dumps({"error": "no shadow"}))
        return 0
    t = read_shadow(path)
    est = clock.estimate(t, meta)
    est["spans"] = t.n
    print(json.dumps(est))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
