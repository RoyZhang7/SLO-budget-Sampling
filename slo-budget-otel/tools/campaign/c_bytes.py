"""Bytes of a live run at the collector's cap gate (item 5c): over the load's periods (the gate's 5-s periods inside [t0, t1)), the mean bytes
admitted per period and the bytes per admitted span unit, from the run's central.log 'capgate period' lines (gate.jsonl once
post-processed).  Prints one JSON line.
    c_bytes.py RUN_DIR"""
import json, math, os, sys

rd = sys.argv[1]
meta = json.load(open(os.path.join(rd, "meta.json")))
t0, t1 = float(meta["t0"]), float(meta["t1"])
src = os.path.join(rd, "gate.jsonl")
lines = open(src).read().splitlines() if os.path.exists(src) else [l[l.find("{"):] for l in open(os.path.join(rd, "central.log"), errors="replace") if "capgate period" in l]
rows = {}
for l in lines:
    try:
        d = json.loads(l)
    except ValueError:
        continue
    rows[int(d["period"])] = d
lo, hi = math.ceil(t0 / 5), math.floor(t1 / 5)
load = [rows[k] for k in range(lo, hi) if k in rows]
b = sum(d.get("bytes_admitted", 0) for d in load)
u = sum(d.get("admitted", 0) for d in load)          # spans admitted (the plan's b = bytes_admitted / admitted)
print(json.dumps({"run_id": meta.get("run_id"), "periods": len(load), "bytes_per_period": b / max(1, len(load)),
                  "bytes_per_unit": b / max(1, u), "admitted_per_period": u / max(1, len(load)),
                  "cap_dropped": sum(d.get("cap_dropped", 0) for d in load)}))
