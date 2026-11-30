#!/usr/bin/env python3
"""Memory and CPU of every container during an overhead run's load, sampled from the kubelet summary API every INTERVAL
seconds (default 15) into a JSON-lines file, one line per sample: {"t": epoch, "containers": {"ns/pod/container": {"node", "ws",
"rss", "cpu_ns", "t"}}}, ws and rss in bytes (cAdvisor's workingSetBytes / rssBytes; the working set is what the kubelet counts
against limits), cpu_ns the cumulative usageCoreNanoSeconds (cpu_snapshot.py's figure, so the two files agree), t the time cAdvisor
sampled the container.  The loop ends when STOP_FILE appears or on SIGTERM; tables.py takes the mean and the peak of each group's
working set over the samples inside the load.

    python3 tools/overhead/mem_sampler.py <out.jsonl> <stop-file> [--interval 15]
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import signal
import subprocess
import sys
import time


def sampled(x: dict) -> float | None:
    try:
        return datetime.datetime.fromisoformat(x["time"].replace("Z", "+00:00")).timestamp()
    except (KeyError, ValueError, TypeError):
        return None


def snapshot(nodes: list[str]) -> dict:
    snap = {"t": time.time(), "containers": {}, "nodes": {}}
    for n in nodes:
        try:
            s = json.loads(subprocess.check_output(["kubectl", "get", "--raw", f"/api/v1/nodes/{n}/proxy/stats/summary"], text=True, timeout=20))
        except (subprocess.SubprocessError, ValueError) as e:
            snap.setdefault("errors", []).append(f"{n}: {e}")
            continue
        node = s.get("node") or {}
        nm, nc = node.get("memory") or {}, node.get("cpu") or {}
        snap["nodes"][n] = {"ws": nm.get("workingSetBytes"), "rss": nm.get("rssBytes"), "cpu_ns": nc.get("usageCoreNanoSeconds"), "t": sampled(nc)}
        for p in s.get("pods") or []:
            ref = p["podRef"]
            for c in p.get("containers") or []:
                m, cpu = c.get("memory") or {}, c.get("cpu") or {}
                if m.get("workingSetBytes") is None and cpu.get("usageCoreNanoSeconds") is None:
                    continue
                snap["containers"][f"{ref['namespace']}/{ref['name']}/{c['name']}"] = {
                    "node": n, "ws": m.get("workingSetBytes"), "rss": m.get("rssBytes"),
                    "cpu_ns": cpu.get("usageCoreNanoSeconds"), "t": sampled(cpu) or sampled(m)}
    return snap


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("out")
    ap.add_argument("stop_file")
    ap.add_argument("--interval", type=float, default=15.0)
    a = ap.parse_args()
    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    nodes = subprocess.check_output(["kubectl", "get", "nodes", "-o", "jsonpath={.items[*].metadata.name}"], text=True).split()
    with open(a.out, "a", encoding="utf-8") as f:
        while not stop["now"] and not os.path.exists(a.stop_file):
            t = time.time()
            f.write(json.dumps(snapshot(nodes)) + "\n")
            f.flush()
            rest = a.interval - (time.time() - t)
            while rest > 0 and not stop["now"] and not os.path.exists(a.stop_file):
                time.sleep(min(1.0, rest))
                rest -= 1.0
    return 0


if __name__ == "__main__":
    sys.exit(main())
