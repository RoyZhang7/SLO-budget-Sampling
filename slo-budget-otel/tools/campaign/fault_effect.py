"""Did the fault have the intended effect?  (user, 2026-12-14: each new recording type's trial must pass the campaign's sanity check and
this check.)  From the run's full record (the shadow) and its fault.json:
  - every target service's own time (server spans: duration minus their direct children), P95 over the fault window (from 5 s after
    the fault starts to its end) against the 180 s before it: the ratio must be at least MIN_RATIO (1.5)
  - requests over the SLO (root spans longer than the route's SLO, 23.4 ms): at least MIN_OVER (10 %) of the requests in the fault
    window, and at least MIN_RISE (5 points) above the 180 s before
The archived single-service burns gave own-time P95 about 2 x the healthy threshold and 20-31 % of requests over the SLO.
Prints the figures as JSON and a last line "EFFECT PASS" or "EFFECT FAIL: <why>"; a run without a fault prints "EFFECT n/a".
    fault_effect.py RUN_DIR [TARGET[,TARGET2]] [--own SLICE_MS MIN_PER_PERIOD] [--node NODE]     (targets default to meta.fault.targets)
(2026-12-15) --own: the target's server spans whose own time exceeds SLICE_MS, per 5-s period of the fault window, must be at least
MIN_PER_PERIOD, and its own-time P95 ratio at least MIN_RATIO; the requests' figures are reported, not required.  --node: the target's
spans from that node only (the shadow's resource attribute k8s.node.name: one copy of a service on two nodes); the other copies are
reported."""
import json, os, sys
import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "eval"))
import shutil  # noqa: E402
import sloeval.spans as _spans  # noqa: E402
from sloeval.spans import SERVER, norm_service, read_shadow  # noqa: E402

if shutil.which("zstd") is None:          # node-4 has no zstd CLI: Python 3.14's own (as an20/a3.py does)
    def _open_lines(path):
        if path.endswith(".zst"):
            from compression import zstd
            with zstd.open(path, "rt", encoding="utf-8") as fh:
                yield from fh
        else:
            with open(path, encoding="utf-8") as fh:
                yield from fh
    _spans.open_lines = _open_lines

MIN_RATIO, MIN_OVER, MIN_RISE = 1.5, 0.10, 0.05
args = sys.argv[1:]
OWN, NODE = None, None
if "--own" in args:                       # (2026-12-15)
    i = args.index("--own")
    OWN = (float(args[i + 1]), float(args[i + 2]))
    del args[i:i + 3]
if "--node" in args:
    i = args.index("--node")
    NODE = args[i + 1]
    del args[i:i + 2]
sys.argv = [sys.argv[0]] + args
rd = sys.argv[1]
meta = json.load(open(os.path.join(rd, "meta.json")))
f = meta.get("fault")
if not f:
    print(json.dumps({"run_id": meta.get("run_id"), "fault": None}))
    print("EFFECT n/a")
    sys.exit(0)
targets = (sys.argv[2].split(",") if len(sys.argv) > 2 else list(f.get("targets") or []))
targets = [t.replace("-", "") for t in targets]
every = targets == ["all"]          # (2026-12-14) every service slowed (late_everywhere): no single target
slo_ms = float(list((meta.get("slo_ms") or {"compose_post": 23.4}).values())[0])
shadow = next((os.path.join(rd, n) for n in ("shadow.jsonl.zst", "shadow.jsonl", "shadow.jsonl.gz") if os.path.exists(os.path.join(rd, n))), None)
t = read_shadow(shadow)
s = t.start / 1e9
fs, fe = float(f["start"]), float(f["end"])
before = (s >= fs - 180) & (s < fs)
during = (s >= fs + 5) & (s < fe)
names = [norm_service(x) for x in t.services]
if every:                           # every service with server spans that are not roots: ratios reported, not required
    targets = [x for i, x in enumerate(names) if ((t.kind == SERVER) & (t.svc == i) & ~t.is_root).sum() >= 100]
own = t.own if t.own is not None else t.dur
node_of = None
if NODE:                                  # (2026-12-15) span id -> node, from the shadow's resource attribute k8s.node.name
    import json as _json
    from sloeval.spans import _id64
    ids = {}
    for line in _spans.open_lines(shadow):
        if "k8s.node.name" not in line:
            continue
        for rs in _json.loads(line).get("resourceSpans") or ():
            nd = next(((a.get("value") or {}).get("stringValue") for a in (rs.get("resource") or {}).get("attributes") or () if a.get("key") == "k8s.node.name"), None)
            if nd:
                for ss in rs.get("scopeSpans") or ():
                    for sp in ss.get("spans") or ():
                        ids[_id64(sp.get("spanId", ""))] = nd
    node_of = np.array([ids.get(int(x), "") for x in t.sid], dtype=object)
out = {"run_id": meta.get("run_id"), "scenario": meta.get("scenario"), "targets": {}, "fault": {k: f.get(k) for k in ("mode", "target", "level", "kind")}}
why = []
if len(targets) > 1 and not every:      # (review 2026-12-14) two faults at once: on two services on different nodes
    pl = meta.get("placement") or {}
    nodes = [pl.get(tg) for tg in targets]
    out["target_nodes"] = dict(zip(targets, nodes))
    if None in nodes or len(set(nodes)) < len(nodes):
        why.append(f"the targets are not on different nodes ({out['target_nodes']})")
for tg in targets:
    if tg not in names:
        why.append(f"{tg} not in the record")
        continue
    m = (t.kind == SERVER) & (t.svc == names.index(tg))
    if node_of is not None:               # (2026-12-15) the faulted copy only; the others reported
        for nd in sorted(set(node_of[m]) - {"", NODE}):
            ob_, od_ = own[m & before & (node_of == nd)], own[m & during & (node_of == nd)]
            if len(ob_) >= 50 and len(od_) >= 50:
                out.setdefault("other_copies", {})[f"{tg}@{nd}"] = {"ratio": round(float(np.percentile(od_, 95) / np.percentile(ob_, 95)), 2),
                                                                     "spans_during": int(len(od_))}
        out.setdefault("copy_spans_during", {})[tg] = {nd: int((m & during & (node_of == nd)).sum()) for nd in sorted(set(node_of[m]))}
        m = m & (node_of == NODE)
        if not m.any():
            why.append(f"{tg}: no spans from {NODE} (k8s.node.name)")
    b, d = own[m & before], own[m & during]
    if len(b) < 50 or len(d) < 50:
        why.append(f"{tg}: too few spans ({len(b)} before, {len(d)} during)")
        continue
    pb, pd = float(np.percentile(b, 95)) / 1e6, float(np.percentile(d, 95)) / 1e6
    out["targets"][tg] = {"own_p95_ms_before": round(pb, 3), "own_p95_ms_during": round(pd, 3), "ratio": round(pd / pb, 2), "spans_during": int(len(d))}
    if pd / pb < MIN_RATIO and not every:
        why.append(f"{tg} own-time P95 x{pd / pb:.2f} < x{MIN_RATIO}")
    if OWN:                                # (2026-12-15) the target's own outliers over the slice, per 5-s period of the window
        nper = max(1.0, (fe - fs - 5.0) / 5.0)
        pp = float((own[m & during] > OWN[0] * 1e6).sum()) / nper
        out["targets"][tg].update({"slice_ms": OWN[0], "over_slice_per_period": round(pp, 1), "min_per_period": OWN[1]})
        if pp < OWN[1]:
            why.append(f"{tg}: {pp:.0f} spans over {OWN[0]} ms per period < {OWN[1]:.0f}")
roots = t.is_root
dur_ms = (t.end - t.start) / 1e6
ob = float((dur_ms[roots & before] > slo_ms).mean()) if (roots & before).any() else float("nan")
od = float((dur_ms[roots & during] > slo_ms).mean()) if (roots & during).any() else float("nan")
out["over_slo"] = {"slo_ms": slo_ms, "before": round(ob, 4), "during": round(od, 4), "requests_during": int((roots & during).sum())}
if not OWN and not (od >= MIN_OVER):        # (2026-12-15) with --own the requests are reported, not required
    why.append(f"over-SLO {od:.3f} < {MIN_OVER}")
if not OWN and not (od - ob >= MIN_RISE):
    why.append(f"over-SLO rise {od - ob:+.3f} < {MIN_RISE}")
if every:
    out["services_at_ratio"] = sum(1 for v in out["targets"].values() if v["ratio"] >= MIN_RATIO)
print(json.dumps(out))
tag = f" (requests only; every service slowed: {out.get('services_at_ratio')} of {len(out['targets'])} services at x{MIN_RATIO} or more)" if every else ""
if OWN:
    tag = f" (own outliers; requests reported: {od:.3f} over the SLO in the fault, {ob:.3f} before)"
if NODE:
    tag += f" (the copy on {NODE})"
print(("EFFECT PASS" + tag) if not why else "EFFECT FAIL: " + "; ".join(why) + tag)
