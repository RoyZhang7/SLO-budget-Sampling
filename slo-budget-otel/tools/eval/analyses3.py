#!/usr/bin/env python3
"""The user's analyses of 2026-11-26 (items 3b, 5, 6, 8) on a run's 100 % shadow and export, with the campaign's evaluation library
(tools/eval/sloeval) and the simulator (replays).  One run per call, one JSON result per run; `tables.py` here pools them.

    PYTHONPATH=$M/tools/eval python3 analyses.py fp        RUN --sim SIM --out OUT.json    item 3b: 8a's false positives against the own-time truth
    ...                                        refusals  RUN ...                            item 5 (8a): refusals by cause per fault-window period, culprit host
    ...                                        hostpeak  RUN ...                            item 5 (8c): per-host peak per period against the per-host pool
    ...                                        replay    RUN ... [--variants nneed2 nneed4 unbounded]   item 6: N_need x2 / x4 and threshold-only
    ...                                        waitshare RUN ...                            item 8: the culprit's wait share of within-service latency

Facts the results rest on (from the code, 2026-11-26): the own-time truth is handler own time (CLIENT children in the shadow subtracted,
clipped) over the healthy p95 share B, no wait, no margin; the live within-service measure is own_us (CLIENT children seen within the
200 ms hold) plus the wait start - arrival_ns; the live threshold b is not recorded per period (only the route-level T in central-status).
"""
from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import subprocess
import sys

import numpy as np

from sloeval import arrivals, runinfo
from sloeval.evaluate import find, healthy_mask, ws_graph_fits, WS_CALLGRAPH
from sloeval.metrics import FLAG_REASONS
from sloeval.oracle import build_oracle, import_sim, load_callgraph, lookup_arrays
from sloeval.spans import CLIENT, SERVER, _id64, _iter_export_traces, join, own_client, read_export, read_shadow

HOLD_NS = 200_000_000           # ServerHold default (factory.go)
WORK = os.environ.get("AN15_TMP", "/storage/royno7/an15/tmp")     # decompressed exports live here while a run is analysed


def export_path(run_dir: str) -> str:
    """export.json of the run: the file itself, else export.json.zst decompressed into WORK/<run>/ (removed by cleanup())"""
    p = os.path.join(run_dir, "export.json")
    if os.path.exists(p):
        return p
    z = p + ".zst"
    if not os.path.exists(z):
        raise FileNotFoundError(f"{run_dir}: no export.json or export.json.zst")
    d = os.path.join(WORK, os.path.basename(run_dir.rstrip("/")))
    os.makedirs(d, exist_ok=True)
    out = os.path.join(d, "export.json")
    if not os.path.exists(out):
        subprocess.run(["zstd", "-dq", "-f", z, "-o", out], check=True)
    return out


def cleanup(run_dir: str):
    d = os.path.join(WORK, os.path.basename(run_dir.rstrip("/")))
    shutil.rmtree(d, ignore_errors=True)


def q(x, p):
    x = np.asarray(x, dtype=float)
    x = x[np.isfinite(x)]
    return float(np.quantile(x, p)) if len(x) else math.nan


def clock_correct(t, meta: dict, run_dir: str):
    """(2026-12-15, standard in every replay) each node's clock offset against node-1, estimated from the run's own cross-node calls
    (sloeval.clock), is taken out of its spans (start, end, arrival stamp) before the truths, the oracle and the replay's corpus are
    built.  SLOBGT_CLOCK_OFFSETS = a JSON file {rid: {node: offset_us}}: a run in it takes those offsets instead (an37's file gives the
    same figures); SLOBGT_CLOCK_CORRECT=0: no correction (the tables made before 2026-12-15).  What was applied: t.clock."""
    if os.environ.get("SLOBGT_CLOCK_CORRECT", "1") == "0":
        return t
    from sloeval import clock
    rid = os.path.basename(run_dir.rstrip("/"))
    node, names = clock.span_nodes(t, meta)
    path = os.environ.get("SLOBGT_CLOCK_OFFSETS")
    offs = json.load(open(path)).get(rid) if path else None
    if offs:
        info = {"source": path, "offsets_us": offs}
    else:
        est = clock.estimate(t, meta, node, names)
        offs = est["fit"]["offsets_us"]
        info = {"source": "estimated", "offsets_us": offs, "asymmetry_us": est["fit"]["asymmetry_us"],
                "largest_residual_us": max((abs(x) for x in est["fit"]["residuals_us"]), default=None),
                "method": est["fit"]["method"], "flagged": {k: est["pairs"][k]["impossible"] for k in est["flagged"]}}
    t = clock.apply(t, node, names, offs)
    t.clock = info
    print(f"clock {rid}: " + ", ".join(f"{k} {v:+.1f} us" for k, v in sorted(offs.items())) + f" ({info['source']})", file=sys.stderr)
    return t


def load(run_dir: str, sim: str):
    """shadow, export, oracle, truths and masks of a run (what evaluate.py builds before compute())"""
    meta = runinfo.load_meta(run_dir)
    CallGraph, Calibrator = import_sim(sim)
    local_cg = os.path.join(run_dir, "callgraph.json")
    cg = local_cg if os.path.exists(local_cg) else os.path.join(runinfo.DEPLOY, meta.get("callgraph") or "callgraph.json")
    graph = load_callgraph(cg, CallGraph)
    t = read_shadow(find(run_dir, "shadow.jsonl.zst", "shadow.jsonl.gz", "shadow.jsonl"))
    t = clock_correct(t, meta, run_dir)                                         # (2026-12-15) every replay: the nodes' clocks
    kept = read_export(export_path(run_dir))
    kidx = join(t, kept)
    ok = kidx >= 0
    routes_slo = {r: ms / 1000.0 for r, ms in meta["slo_ms"].items()}
    healthy = healthy_mask(meta, t)
    cal = build_oracle(t, healthy, graph, Calibrator, routes_slo)
    T, B = lookup_arrays(t, cal)
    other_kids = (t.pidx >= 0) & (t.kind != CLIENT) & (t.kind[np.maximum(t.pidx, 0)] == SERVER)
    own2d = own_client(t) if other_kids.any() else t.own                       # ns, the truth's measure
    wait = arrivals.stamped_wait(t)                                             # ns, start - arrival (0: none or after the start)
    try:
        ws_graph = load_callgraph(os.path.join(runinfo.DEPLOY, WS_CALLGRAPH), CallGraph) if ws_graph_fits(graph) else graph
    except Exception:                                                           # noqa: BLE001 - a test tree without deploy/
        ws_graph = graph
    ws_x, ws_b = arrivals.within_service(t, arrivals.estimated_wait(t, meta, healthy), own2d, healthy, ws_graph, Calibrator, routes_slo)
    n = t.n
    truth_dur = (~np.isnan(T) & ((t.end - t.start) / 1e9 > T)) | t.err
    truth_own = (~np.isnan(B) & (own2d / 1e9 > B)) | t.err
    truth_ws = (np.isfinite(ws_b) & (ws_x > ws_b)) | t.err
    kept_mask = np.zeros(n, bool); kept_mask[kidx[ok]] = True
    reason = np.full(n, "", dtype=object); reason[kidx[ok]] = np.array(kept.reason, dtype=object)[ok]
    admit = np.full(n, -1, np.int64); admit[kidx[ok]] = kept.admit[ok]
    flagged = kept_mask & np.isin(reason, FLAG_REASONS)
    t0, t1, P = float(meta["t0"]), float(meta["t1"]), float(meta["period_s"])
    s = t.start / 1e9
    pop = (s >= t0) & (s <= t1)
    f = meta.get("fault") or {}
    window = (s >= float(f["start"])) & (s < float(f["end"])) if f else np.zeros(n, bool)
    culprit = f.get("culprit")
    is_cul = (t.svc == t.services.index(culprit)) if culprit in t.services else np.zeros(n, bool)
    place = meta.get("placement") or {}
    svc_host = np.array([place.get(x, "?") for x in t.services], dtype=object)
    return dict(meta=meta, t=t, kept=kept, kidx=kidx, graph=graph, Calibrator=Calibrator, routes_slo=routes_slo, healthy=healthy,
                cal=cal, T=T, B=B, own2d=own2d, wait=wait, ws_x=ws_x, ws_b=ws_b, truth_dur=truth_dur, truth_own=truth_own,
                truth_ws=truth_ws, kept_mask=kept_mask, reason=reason, admit=admit, flagged=flagged, t0=t0, t1=t1, P=P, pop=pop,
                window=window, culprit=culprit, is_cul=is_cul, svc_host=svc_host, s=s)


def export_own_us(path: str) -> dict[int, float]:
    """span id -> slobudget.own_us (the agent's handler own time at release, no wait), from the export's tags"""
    out = {}
    for tr in _iter_export_traces(path):
        for sp in tr.get("spans") or ():
            for tg in sp.get("tags") or ():
                if tg.get("key") == "slobudget.own_us":
                    try:
                        out[_id64(sp.get("spanID", ""))] = float(tg.get("value"))
                    except (TypeError, ValueError):
                        pass
                    break
    return out


def late_children(t, rows: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """per server span in `rows`: the number of CLIENT children that ended after the span's end + the hold, and their time (ns,
    clipped to the span) -- what the live own time could not subtract"""
    is_c = (t.kind == CLIENT) & (t.pidx >= 0)
    cidx = np.flatnonzero(is_c)
    par = t.pidx[cidx]
    late = t.end[cidx] > t.end[par] + HOLD_NS
    cnt = np.bincount(par[late], minlength=t.n)
    clip = np.maximum(0, np.minimum(t.end[cidx], t.end[par]) - np.maximum(t.start[cidx], t.start[par]))
    tm = np.bincount(par[late], weights=clip[late], minlength=t.n)
    return cnt[rows], tm[rows]


def cmd_fp(a):
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    own_us = export_own_us(export_path(a.run))
    live_own = np.full(t.n, np.nan)
    for i in np.flatnonzero(r["kept_mask"]):
        v = own_us.get(int(t.sid[i]))
        if v is not None:
            live_own[i] = v * 1e3                                   # ns
    live_within = live_own + r["wait"]
    B = r["B"] * 1e9
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "culprit": r["culprit"],
           "live_b_recorded": False, "rows": [], "truth_B_ms": {}}
    for si, svc in enumerate(t.services):
        m = (t.svc == si) & (t.kind == SERVER) & r["pop"]
        if m.any() and np.isfinite(r["B"][m]).any():
            out["truth_B_ms"][svc] = round(float(np.nanmedian(r["B"][m])) * 1e3, 3)
    for wname, wmask in (("fault", r["window"]), ("healthy", r["healthy"])):
        for si, svc in enumerate(t.services):
            fl = r["flagged"] & (t.svc == si) & wmask & (t.kind == SERVER)
            if not fl.any():
                continue
            fp = fl & ~r["truth_own"]
            rows = np.flatnonzero(fp)
            has_live = np.isfinite(live_own[rows])
            lc, lt = late_children(t, rows)
            arr = t.arrival[rows]
            row = {"window": wname, "service": svc, "culprit": svc == r["culprit"], "flagged": int(fl.sum()), "fp": int(fp.sum()),
                   "fp_share": round(float(fp.sum() / fl.sum()), 3), "fp_with_live_own_us": int(has_live.sum()),
                   "med_live_within_over_B": q(live_within[rows] / B[rows], .5), "med_recomputed_own_over_B": q(r["own2d"][rows] / B[rows], .5),
                   "med_recomputed_plus_wait_over_B": q((r["own2d"][rows] + r["wait"][rows]) / B[rows], .5),
                   "med_live_minus_recomputed_ms": q((live_own[rows] - r["own2d"][rows]) / 1e6, .5),
                   "p90_live_minus_recomputed_ms": q((live_own[rows] - r["own2d"][rows]) / 1e6, .9),
                   "med_wait_ms": q(r["wait"][rows] / 1e6, .5),
                   "fp_wait_positive": int((r["wait"][rows] > 0).sum()),
                   "fp_over_B_with_wait": int(((r["own2d"][rows] + r["wait"][rows]) > B[rows]).sum()),       # would be true with the wait in the truth
                   "fp_live_own_over_B": int((live_own[rows] > B[rows]).sum()),                                # flagged on own time alone (no wait needed)
                   "fp_with_late_children": int((lc > 0).sum()), "med_late_children_ms": q(lt[lc > 0] / 1e6, .5) if (lc > 0).any() else math.nan,
                   "fp_arrival_after_start": int(((arr > 0) & (arr >= t.start[rows])).sum()), "fp_no_stamp": int((arr <= 0).sum()),
                   "fp_error_status": int(t.err[rows].sum())}
            out["rows"].append(row)
    # every culprit server span of the fault window: how many arrivals come after the handler start, how many have no stamp
    cm = r["is_cul"] & r["window"] & (t.kind == SERVER) & r["pop"]
    out["culprit_window_spans"] = int(cm.sum())
    out["culprit_window_arrival_after_start"] = int(((t.arrival > 0) & (t.arrival >= t.start) & cm).sum())
    out["culprit_window_no_stamp"] = int(((t.arrival <= 0) & cm).sum())
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "rows"}), len(out["rows"]), "rows")


def period_records(run_dir: str):
    """agent-<node>.log 'slobudget period' records by node, period number as logged"""
    recs = runinfo.agent_period_records(run_dir, "slobudget period")
    return {node: {int(x["period"]): x for x in lst if "period" in x} for node, lst in recs.items()}


def cmd_refusals(a):
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    P, t0 = r["P"], r["t0"]
    recs = period_records(a.run)
    status = runinfo.load_status(a.run) or {}
    place = meta.get("placement") or {}
    chost = place.get(r["culprit"], "?")
    node = chost if chost in recs else None
    # the log's period numbers: absolute (floor(epoch / P)) in the campaign; aligned by the first period with requests >= 1
    k_of = {}
    for nd, by in recs.items():
        ks = sorted(by)
        if ks:
            base = int(math.floor(t0 / P))
            k_of[nd] = base if min(ks) >= base - 2 else ks[0]
    f = meta.get("fault") or {}
    kf = int(math.floor((float(f["start"]) - t0) / P)) if f else 0
    kl = int(math.ceil((float(f["end"]) - t0) / P)) if f else 0
    k_start = np.floor((r["s"] - t0) / P).astype(np.int64)
    k_admit = np.where(r["admit"] >= 0, np.floor((r["admit"] / 1e9 - t0) / P), np.floor((t.end / 1e9 - t0) / P)).astype(np.int64)
    host_of_span = r["svc_host"][t.svc]
    rows = []
    for k in range(kf, kl):
        rec = recs.get(node, {}).get(k_of.get(node, 0) + k) if node else None
        inp = (k_start == k) & r["is_cul"] & (t.kind == SERVER) & r["pop"]
        on_host_admit = (k_admit == k) & r["kept_mask"] & (host_of_span == chost)
        row = {"period": k, "culprit_truth_outliers_own": int((inp & r["truth_own"]).sum()), "culprit_truth_outliers_ws": int((inp & r["truth_ws"]).sum()),
               "culprit_kept_as_outlier": int((inp & r["flagged"]).sum()), "culprit_kept_any": int((inp & r["kept_mask"]).sum()),
               "host_keeps": int(on_host_admit.sum()), "host_outlier_keeps": int((on_host_admit & r["flagged"]).sum()),
               "host_plan_keeps": int((on_host_admit & (r["reason"] == "plan")).sum()),
               "host_root_keeps": int((on_host_admit & t.is_root).sum())}
        row["host_plan_share_of_keeps"] = round(row["host_plan_keeps"] / row["host_keeps"], 3) if row["host_keeps"] else math.nan
        if rec:
            row.update({"log_refused_budget": rec.get("refused_budget"), "log_refused_pool": rec.get("refused_pool"), "log_kept": rec.get("kept"),
                        "log_kept_outlier": rec.get("kept_outlier"), "log_requests": rec.get("requests"), "log_B": rec.get("B"), "log_n_need": rec.get("n_need")})
        row["not_kept_outliers_own"] = row["culprit_truth_outliers_own"] - int((inp & r["truth_own"] & r["kept_mask"]).sum())
        rows.append(row)
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "culprit": r["culprit"], "culprit_host": chost,
           "agent_log_found": node is not None, "log_period_base": k_of.get(node) if node else None, "fault_periods": [kf, kl],
           "pool_full_last_update": (status.get("update") or {}).get("pool_full"), "v_star": meta.get("v_star"),
           "n_need_drops_recorded": False, "pool_left_recorded": False, "rows": rows}
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "rows"}), len(rows), "periods")


def cmd_hostpeak(a):
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    P, t0 = r["P"], r["t0"]
    v_star = float(meta.get("v_star") or 0.0)
    host_of_span = r["svc_host"][t.svc]
    hosts = sorted(set(host_of_span.tolist()))
    pop_sv = r["pop"] & (t.kind != 0)
    share = {h: float(((host_of_span == h) & pop_sv).sum()) / max(1, int(pop_sv.sum())) for h in hosts}
    pool = {h: max(1.0, round(v_star * share[h])) for h in hosts}       # pool_factor 1.0 x V* x host share (sampler.go)
    k_admit = np.where(r["admit"] >= 0, np.floor((r["admit"] / 1e9 - t0) / P), np.floor((t.end / 1e9 - t0) / P)).astype(np.int64)
    nper = int(math.ceil((r["t1"] - t0) / P))
    chost = (meta.get("placement") or {}).get(r["culprit"], "?")
    f = meta.get("fault") or {}
    kf, kl = (int(math.floor((float(f["start"]) - t0) / P)), int(math.ceil((float(f["end"]) - t0) / P))) if f else (0, 0)
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "culprit": r["culprit"], "culprit_host": chost,
           "v_star": v_star, "host_share": share, "host_pool": pool, "hosts": {}}
    for h in hosts:
        m = r["kept_mask"] & (host_of_span == h) & (k_admit >= 0) & (k_admit < nper)
        per = np.bincount(k_admit[m], minlength=nper).astype(float)
        fw = per[kf:kl] if kl > kf else per
        out["hosts"][h] = {"peak": float(per.max()), "peak_over_pool": round(float(per.max()) / pool[h], 3), "mean": round(float(per.mean()), 1),
                           "periods_over_pool": int((per > pool[h]).sum()), "fault_window_peak": float(fw.max()) if len(fw) else math.nan,
                           "fault_window_peak_over_pool": round(float(fw.max()) / pool[h], 3) if len(fw) else math.nan,
                           "fault_window_periods_over_pool": int((fw > pool[h]).sum()) if len(fw) else 0}
    peaks = [v["peak"] for v in out["hosts"].values()]
    out["overall_peak"] = max(peaks) if peaks else math.nan
    out["overall_peak_over_pool"] = max(v["peak_over_pool"] for v in out["hosts"].values()) if peaks else math.nan
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps(out))


def corpus_from_table(r, name: str, clients: bool = True, real_trace_ids: bool = True):
    """the simulator's Corpus from the shadow: whole traces, the server spans (the wait by the stamp, the own time at distance 2)
    and, with `clients`, the CLIENT spans as the deployed tracer emits them (a span of the caller from the call to the reply, the
    callee's parent, so that keep_parent forces it as live).  A shadow read with sizes (SpanTable.nbytes) gives a corpus with wire
    sizes (otlpsize.kept_sizes: the bytes the cap gate counts per kept span and per record, the client spans' SDK batches) and,
    with `real_trace_ids`, the trace ids' low 64 bits (the agent's trace coin input); otherwise every span is 300 bytes and the
    trace ids are the shadow's dense codes + 1.  Returns (corpus, S: shadow row of corpus span i)"""
    from slo_budget_sim.model import Corpus, Span
    t, meta = r["t"], r["meta"]
    wire = getattr(t, "nbytes", None) is not None
    if wire:
        from sloeval import otlpsize
        full_b, rec_b, batch_b, frame_b = otlpsize.kept_sizes(t, own_client(t))
    tids = t.tid64 if (wire and real_trace_ids and getattr(t, "tid64", None) is not None) else None
    S = np.flatnonzero((t.kind == SERVER) & r["pop"])
    par = t.sparent[S]
    ntr = int(t.trace.max()) + 1
    roots = np.bincount(t.trace[S[t.is_root[S]]], minlength=ntr)
    orphans = np.bincount(t.trace[S[~t.is_root[S] & (par < 0)]], minlength=ntr)
    good = (roots == 1) & (orphans == 0)
    S = S[good[t.trace[S]]]
    if clients:
        srv_in = np.zeros(t.n, bool)
        srv_in[S] = True
        C = np.flatnonzero((t.kind == CLIENT) & r["pop"] & good[t.trace] & (t.sparent >= 0))
        C = C[srv_in[t.sparent[C]]]                      # its caller's server span is in the corpus
        S = np.concatenate([S, C])
    S = S[np.lexsort((t.start[S], t.trace[S]))]
    new = np.full(t.n, -1, np.int64); new[S] = np.arange(len(S))
    pidx = t.pidx if getattr(t, "pidx", None) is not None else None
    base_ns = int(math.floor(r["t0"] / r["P"]) * r["P"]) * 10 ** 9
    place = meta.get("placement") or {}
    # an entry service on several nodes (wrk2api): each of its spans belongs to the node that served it, which the tracing
    # library stamps as slo.root_host on every span of the request (meta placement names one node per service)
    nodes = meta.get("placement_nodes") or {}
    entry = {t.services[c] for c in np.unique(t.svc[t.is_root & r["pop"]])}
    served = {sv for sv in entry if len(nodes.get(sv) or ()) > 1}
    copied = (meta.get("copies") or {}).get("service")      # (2026-12-15) one non-entry service on two nodes (run_one COPIED_SERVICE)
    spans, rootlist = [], []
    for i, s in enumerate(S.tolist()):
        cli = bool(t.kind[s] == CLIENT)
        svc = t.services[t.svc[s]]
        # the parent: the tracer's (a server span's parent is the caller's client span) when it is in the corpus, else the
        # nearest server ancestor
        p = int(pidx[s]) if (clients and pidx is not None and pidx[s] >= 0 and new[pidx[s]] >= 0) else int(t.sparent[s])
        pi = int(new[p]) if p >= 0 else -1
        if copied and svc == copied and getattr(t, "rnode", None) is not None and len(t.rnode) and t.rnode[s] >= 0:
            host = t.nodes[t.rnode[s]]                  # (2026-12-15) a copy of a non-entry service: its span's own node
        elif svc in served and len(t.hosts) and t.rhost is not None and t.rhost[s] >= 0:
            host = t.hosts[t.rhost[s]]
        else:
            host = place.get(svc) or (t.hosts[t.rhost[s]] if len(t.hosts) and t.rhost is not None and t.rhost[s] >= 0 else "node-1")
        route = t.routes[t.route[s]]
        if not route and 0 <= pi < len(spans):
            route = spans[pi].route
        own = 0.0 if cli else max(int(r["own2d"][s]), 0) / 1e9
        sp = Span(i, i + 1, int(tids[s]) if tids is not None else int(t.trace[s]) + 1, pi, svc, host, (int(t.start[s]) - base_ns) / 1e9,
                  (int(t.end[s]) - int(t.start[s])) / 1e9, not bool(t.err[s]), 0, route, route + "|any", int(full_b[s]) if wire else 300, 0.0, own,
                  kind="client" if cli else "server")
        sp.wait = 0.0 if cli else max(0.0, float(r["wait"][s]) / 1e9)
        if wire:
            sp.rec_nbytes, sp.batch, sp.frame = float(rec_b[s]), int(batch_b[s]), int(frame_b[s])
        spans.append(sp)
        if pi < 0:
            rootlist.append(i)
    hosts = sorted({x.host for x in spans})
    corpus = Corpus(name, spans, rootlist, dict(r["routes_slo"]), r["graph"], hosts, {h: 0.0 for h in hosts}, float(r["P"]), 0.0)
    corpus.wire_sizes = wire
    for x in spans:
        x.children = []
    for x in spans:
        if x.parent_idx >= 0:
            spans[x.parent_idx].children.append(x.idx)
    for rt in rootlist:
        st = [(rt, 0)]
        while st:
            i, d = st.pop()
            spans[i].depth = d
            st.extend((c, d + 1) for c in spans[i].children)
    f = meta.get("fault")
    if f:
        corpus.fault_window = (float(f["start"]) - base_ns / 1e9, float(f["end"]) - base_ns / 1e9)
    return corpus, S


# chosen-v2 (the campaign's arm) sizes N_need relative to V*: n_need_frac x V* / services (n_min 3); x2 / x4 scale that fraction
VARIANTS = {"live": {}, "nneed2": {"n_need_frac_mult": 2.0}, "nneed4": {"n_need_frac_mult": 4.0}, "unbounded": {"unbounded": True}}


def cmd_replay(a):
    sys.path.insert(0, a.sim)
    from slo_budget_sim.replay import replay
    from slo_budget_sim.sampler import BudgetSampler, make_budget_arm
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    corpus, S = corpus_from_table(r, os.path.basename(a.run.rstrip("/")))
    nper = max(1, int(math.ceil((r["t1"] - r["t0"]) / r["P"])))
    v_star = float(meta.get("v_star") or (float(meta["volume_frac"]) * len(corpus.spans) / nper))
    cap = float(meta.get("cap") or 1.25 * v_star)
    win = r["window"]
    def recall(kept_rows, truth):
        m = truth & r["is_cul"] & win & (t.kind == SERVER) & r["pop"]
        return round(float((m & kept_rows).sum()) / m.sum(), 3) if m.any() else math.nan
    live_rows = r["kept_mask"]
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "v_star": v_star, "cap": cap, "periods": nper,
           "corpus_spans": len(corpus.spans), "shadow_server_spans_in_population": int(((t.kind == SERVER) & r["pop"]).sum()),
           "live_run": {"kept_full": int(live_rows.sum()), "volume_ratio": round(float(live_rows.sum()) / (v_star * nper), 3),
                        "culprit_recall_dur": recall(live_rows, r["truth_dur"]), "culprit_recall_own": recall(live_rows, r["truth_own"]),
                        "culprit_recall_ws": recall(live_rows, r["truth_ws"])}, "variants": {}}
    for name in a.variants:
        cfg = dict(own_measure="within_service", **{k: v for k, v in VARIANTS[name].items() if k != "n_need_frac_mult"})
        base = make_budget_arm("chosen-v2", own_measure="within_service").cfg
        if "n_need_frac_mult" in VARIANTS[name]:
            cfg["n_need_frac"] = base.n_need_frac * VARIANTS[name]["n_need_frac_mult"]
        sampler = BudgetSampler(make_budget_arm("chosen-v2", **cfg).cfg, name="chosen-v2")
        res = replay(corpus, sampler, v_star, cap, seed=1000 + int(meta.get("seed") or 1))
        full = res.full_mask
        rows = np.zeros(t.n, bool); rows[S[full]] = True
        fl = np.array([x in FLAG_REASONS for x in res.kept_reason], dtype=bool)
        flag_rows = np.zeros(t.n, bool); flag_rows[S[np.asarray(res.kept_idx)[fl]]] = True
        reasons = {}
        for rs in res.kept_reason:
            reasons[rs] = reasons.get(rs, 0) + 1
        out["variants"][name] = {"config": VARIANTS[name], "n_need_mode": sampler.cfg.n_need_mode, "n_need_frac": sampler.cfg.n_need_frac,
                                 "n_need_eff": (None if sampler.cfg.unbounded else getattr(sampler, "n_need", None)), "unbounded": sampler.cfg.unbounded,
                                 "kept_full": int(full.sum()), "volume_ratio": round(float(full.sum()) / (v_star * nper), 3),
                                 "kept_by_reason": reasons, "culprit_recall_dur": recall(rows, r["truth_dur"]),
                                 "culprit_recall_own": recall(rows, r["truth_own"]), "culprit_recall_ws": recall(rows, r["truth_ws"]),
                                 "outlier_keeps_culprit_window": int((flag_rows & r["is_cul"] & win).sum()),
                                 "elapsed_s": round(res.elapsed_s, 1)}
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps(out))


# ---------------------------------------------------------------------------------------------------------------------------------
# the budget-rule study (item 1) and the low-target replays (item 2), 2026-11-26 21:30 EST
RULES = {
    "today": {},
    "outliers_first": {"outlier_policy": "first"},
    "nneed_when_ahead": {"outlier_policy": "nneed_when_ahead"},
    "demand_pools+first": {"pool_follow_demand": True, "outlier_policy": "first"},
    "demand_pools+when_ahead": {"pool_follow_demand": True, "outlier_policy": "nneed_when_ahead"},
}
STRUGGLING = 0.02       # metrics.py: a service struggles in a period when at least this share of its spans are true outliers


def _wq(values, weights, q):
    o = np.argsort(values)
    v, w = values[o], weights[o]
    c = np.cumsum(w)
    return float(v[min(len(v) - 1, int(np.searchsorted(c, q * c[-1])))])


def replay_metrics(r, res, S, v_star, cap, nper):
    """what the user asked for per rule: volume, cap, the culprit on the common truth, coverage, plan share, P95 error, refusals,
    pool dominance"""
    t = r["t"]
    full = res.full_mask
    rows = np.zeros(t.n, bool); rows[S[full]] = True
    kidx_c = np.asarray(res.kept_idx)
    reasons = np.array(res.kept_reason, dtype=object)
    p_c = np.full(len(S), np.nan); p_c[kidx_c] = res.kept_p
    p_rows = np.full(t.n, np.nan); p_rows[S] = p_c
    srv = (t.kind == SERVER) & r["pop"]
    win, cul = r["window"], r["is_cul"]
    nonroot = ~t.is_root
    by_reason = {}
    for x in res.kept_reason:
        by_reason[x] = by_reason.get(x, 0) + 1
    out = {"volume_ratio": round(float(full.sum()) / (v_star * nper), 3), "kept_full": int(full.sum()),
           "periods_over_cap": int(sum(1 for ps in res.periods if ps.dropped.get("cap", 0) > 0)),
           "cap_dropped": int(sum(ps.dropped.get("cap", 0) for ps in res.periods)), "kept_by_reason": by_reason,
           "plan_share": round(by_reason.get("plan", 0) / max(1, int(full.sum())), 3)}
    # the culprit on the common truth, in the fault window
    tw = r["truth_ws"] & nonroot & srv & win
    out["culprit_truth_outliers_ws_window"] = int((tw & cul).sum())
    out["culprit_kept_ws_window"] = int((tw & cul & rows).sum())
    out["culprit_recall_ws_window"] = round(float((tw & cul & rows).sum()) / (tw & cul).sum(), 3) if (tw & cul).any() else math.nan
    out["outliers_truth_ws_window"] = int(tw.sum())
    out["outliers_recall_ws_window"] = round(float((tw & rows).sum()) / tw.sum(), 3) if tw.any() else math.nan
    out["culprit_recall_dur_window"] = round(float((r["truth_dur"] & cul & win & srv & rows).sum()) / max(1, int((r["truth_dur"] & cul & win & srv).sum())), 3) if (r["truth_dur"] & cul & win & srv).any() else math.nan
    out["culprit_recall_own_window"] = round(float((r["truth_own"] & cul & win & srv & rows).sum()) / max(1, int((r["truth_own"] & cul & win & srv).sum())), 3) if (r["truth_own"] & cul & win & srv).any() else math.nan
    # services covered / struggling covered (metrics.py's definitions) in the window
    k = np.floor((r["s"] - r["t0"]) / r["P"]).astype(np.int64)
    ns = max(1, len(t.services))
    inw = srv & nonroot & win
    if inw.any():
        kmax = int(k[inw].max()) + 1
        cells = lambda m: np.bincount(k[m] * ns + t.svc[m], minlength=kmax * ns).reshape(-1, ns)
        c_all, c_tr, c_kept = cells(inw), cells(inw & r["truth_ws"]), cells(inw & r["truth_ws"] & rows)
        there = c_all.sum(axis=1) > 0
        has_out = (c_tr > 0).sum(axis=1)[there]; has_k = ((c_tr > 0) & (c_kept > 0)).sum(axis=1)[there]
        some = has_out > 0
        out["services_covered_ws"] = round(float((has_k[some] / has_out[some]).mean()), 3) if some.any() else math.nan
        strug = (c_tr > 0) & (c_tr >= STRUGGLING * c_all)
        n_s, n_k = strug.sum(axis=1)[there], (strug & (c_kept > 0)).sum(axis=1)[there]
        some = n_s > 0
        out["struggling_covered_ws"] = round(float((n_k[some] / n_s[some]).mean()), 3) if some.any() else math.nan
    else:
        out["services_covered_ws"] = out["struggling_covered_ws"] = math.nan
    # reweighted P95 error per service (duration of server spans, kept weighted 1/p)
    dur = (t.end - t.start) / 1e9
    err = {}
    for i, svc in enumerate(t.services):
        m_all = srv & (t.svc == i); m_k = m_all & rows & np.isfinite(p_rows) & (p_rows > 0)
        if m_all.sum() < 100 or m_k.sum() < 30:
            continue
        tq = float(np.quantile(dur[m_all], 0.95)); eq = _wq(dur[m_k], 1.0 / p_rows[m_k], 0.95)
        err[svc] = round(abs(eq - tq) / tq, 4)
    out["p95_err_svc"] = err
    out["p95_err_svc_mean"] = round(float(np.mean(list(err.values()))), 4) if err else math.nan
    out["p95_err_svc_max"] = round(float(max(err.values())), 4) if err else math.nan
    # refusals by cause over the population (every span the arm did not keep, by reason), and cap drops by would-be reason
    dr = np.array(res.drop_reason, dtype=object)
    popc = r["pop"][S]
    ref = {}
    for x in dr[popc]:
        if x:
            ref[x] = ref.get(x, 0) + 1
    out["refusals"] = dict(sorted(ref.items(), key=lambda kv: -kv[1]))
    # does one service take most of a host's pool: per (host, period) the largest service share of the host's kept spans
    host_of = r["svc_host"][t.svc]
    hosts = sorted(set(host_of[r["pop"]].tolist()))
    dom = {}
    for h in hosts:
        m = rows & (host_of == h) & r["pop"]
        if not m.any():
            continue
        per = np.bincount(k[m] * ns + t.svc[m], minlength=(int(k[m].max()) + 1) * ns).reshape(-1, ns)
        tot = per.sum(axis=1); ok = tot >= 10
        if not ok.any():
            continue
        share = per[ok].max(axis=1) / tot[ok]
        top = np.bincount(per[ok].argmax(axis=1), minlength=ns).argmax()
        dom[h] = {"mean_top_share": round(float(share.mean()), 3), "periods_top_over_half": round(float((share > 0.5).mean()), 3),
                  "top_service": t.services[int(top)], "periods": int(ok.sum())}
    out["host_dominance"] = dom
    return out


def cmd_rules(a):
    sys.path.insert(0, a.sim)
    from slo_budget_sim.replay import replay
    from slo_budget_sim.sampler import BudgetSampler, make_budget_arm
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    corpus, S = corpus_from_table(r, os.path.basename(a.run.rstrip("/")))
    nper = max(1, int(math.ceil((r["t1"] - r["t0"]) / r["P"])))
    v_star = float(meta.get("v_star") or (float(meta["volume_frac"]) * len(corpus.spans) / nper))
    cap = float(meta.get("cap") or 1.25 * v_star)
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "culprit": r["culprit"], "v_star": v_star,
           "cap": cap, "periods": nper, "live_run": {"volume_ratio": round(float(r["kept_mask"].sum()) / (v_star * nper), 3)}, "rules": {}}
    for name in a.rules:
        cfg = dict(own_measure="within_service", **RULES[name])
        sampler = BudgetSampler(make_budget_arm("chosen-v2", **cfg).cfg, name="chosen-v2")
        res = replay(corpus, sampler, v_star, cap, seed=1000 + int(meta.get("seed") or 1))
        m = replay_metrics(r, res, S, v_star, cap, nper)
        m["config"] = RULES[name]; m["elapsed_s"] = round(res.elapsed_s, 1)
        out["rules"][name] = m
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "rules"}), list(out["rules"]))


def cmd_lowtarget(a):
    sys.path.insert(0, a.sim)
    from slo_budget_sim.replay import replay
    from slo_budget_sim.sampler import BudgetSampler, make_budget_arm
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    corpus, S = corpus_from_table(r, os.path.basename(a.run.rstrip("/")))
    nper = max(1, int(math.ceil((r["t1"] - r["t0"]) / r["P"])))
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "periods": nper, "corpus_spans": len(corpus.spans), "targets": {}}
    for frac in a.targets:
        v_star = frac * len(corpus.spans) / nper
        cap = 1.25 * v_star
        for arm, cfg in (("ours", dict(own_measure="within_service")), ("threshold", dict(own_measure="within_service", unbounded=True))):
            sampler = BudgetSampler(make_budget_arm("chosen-v2", **cfg).cfg, name="chosen-v2")
            res = replay(corpus, sampler, v_star, cap, seed=1000 + int(meta.get("seed") or 1))
            m = replay_metrics(r, res, S, v_star, cap, nper)
            dr = np.array(res.drop_reason, dtype=object)
            capd = np.array([x.startswith("cap:") for x in dr], dtype=bool)
            by_reason, by_kind, by_svc = {}, {}, {}
            for x in dr[capd]:
                by_reason[x[4:]] = by_reason.get(x[4:], 0) + 1
            rows = S[capd]
            for kind, mm in (("root", t.is_root[rows]), ("non-root", ~t.is_root[rows])):
                by_kind[kind] = int(mm.sum())
            for i in np.unique(t.svc[rows]):
                by_svc[t.services[int(i)]] = int((t.svc[rows] == i).sum())
            m["cap_drops_by_would_be_reason"] = by_reason
            m["cap_drops_by_kind"] = by_kind
            m["cap_drops_by_service"] = dict(sorted(by_svc.items(), key=lambda kv: -kv[1])[:6])
            m["v_star"], m["cap"] = round(v_star, 1), round(cap, 1)
            out["targets"][f"{frac:g}:{arm}"] = m
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "targets"}), list(out["targets"]))


# ---------------------------------------------------------------------------------------------------------------------------------
# the per-service budget study (item 2 of 2026-11-26 22:20 EST)
def _variants2():
    v = {"today": {}, "today K1 (deployed)": {"table_smooth": 1}, "threshold-only": {"unbounded": True}}
    for split in ("slo", "volume", "equal"):
        base = {"budget_split": split}
        v[f"{split} / none"] = dict(base, borrow="none")
        for F in (20, 50):
            v[f"{split} / across F{F}"] = dict(base, borrow="across", borrow_floor=F)
        for D in (2, 6):
            v[f"{split} / save D{D}"] = dict(base, borrow="save", borrow_periods=D)
        for D in (2, 6):
            v[f"{split} / overdraft D{D}"] = dict(base, borrow="overdraft", borrow_periods=D)
        for F in (20, 50):
            for D in (2, 6):
                v[f"{split} / across F{F} + save D{D}"] = dict(base, borrow="across+save", borrow_floor=F, borrow_periods=D)
    return v


def _variants3():
    vol = {"budget_split": "volume"}
    v = {"today": {}, "threshold-only": {"unbounded": True},
         "volume / across F20": dict(vol, borrow="across", borrow_floor=20),
         "volume / overdraft D6": dict(vol, borrow="overdraft", borrow_periods=6),
         "volume / across F20 + save D6": dict(vol, borrow="across+save", borrow_floor=20, borrow_periods=6)}
    for D in (2, 6):
        v[f"volume / across F20 + overdraft D{D}"] = dict(vol, borrow="across+overdraft", borrow_floor=20, borrow_periods=D)
    for frac in (0.1, 0.2):
        pct = round(frac * 100)
        v[f"volume / across + save D6, floor {pct} %"] = dict(vol, borrow="across+save", borrow_periods=6, borrow_floor_frac=frac)
        for D in (2, 6):
            v[f"volume / across + overdraft D{D}, floor {pct} %"] = dict(vol, borrow="across+overdraft", borrow_periods=D,
                                                                        borrow_floor_frac=frac)
    return v


VARIANTS2 = _variants3()       # the 2026-11-27 rules (the 2026-11-26 study's are in an15/analyses.py)


def replay_metrics2(r, res, S, v_star, cap, nper, sampler):
    """replay_metrics plus what item 2 asks: volume per period and over 6-period windows, the culprit in the first two periods
    of the fault, each service's ordinary sample, and the share bookkeeping (lent, saved, debt)"""
    out = replay_metrics(r, res, S, v_star, cap, nper)
    t = r["t"]
    per = [ps for ps in res.periods if ps.requests > 0]
    if len(per) > 2:
        per = per[:-1]                      # the last period is partial
    vol = np.array([ps.cost_post for ps in per], dtype=float) / v_star if per else np.zeros(0)
    out["vol_per_period_mean"] = round(float(vol.mean()), 3) if len(vol) else math.nan
    out["vol_per_period_max"] = round(float(vol.max()), 3) if len(vol) else math.nan
    if len(vol) >= 6:
        w6 = np.convolve(vol, np.ones(6), mode="valid") / 6.0
        out["vol_6p_mean"], out["vol_6p_max"] = round(float(w6.mean()), 3), round(float(w6.max()), 3)
    else:
        out["vol_6p_mean"] = out["vol_6p_max"] = math.nan
    # the culprit in the first two periods of the fault, on the common truth
    f = r["meta"].get("fault") or {}
    full = res.full_mask
    rows = np.zeros(t.n, bool); rows[S[full]] = True
    if f and r["culprit"]:
        fs = float(f["start"])
        first2 = (r["s"] >= fs) & (r["s"] < fs + 2 * r["P"])
        m = r["truth_ws"] & ~t.is_root & (t.kind == SERVER) & r["pop"] & r["is_cul"] & first2
        out["culprit_first2_truth"] = int(m.sum())
        out["culprit_first2_kept"] = int((m & rows).sum())
        out["culprit_first2_recall"] = round(float((m & rows).sum()) / m.sum(), 3) if m.any() else math.nan
    else:
        out["culprit_first2_truth"] = out["culprit_first2_kept"] = 0
        out["culprit_first2_recall"] = math.nan
    # each service's ordinary sample per period (kept for the plan) and its outlier keeps per period
    kidx = np.asarray(res.kept_idx)
    rs = np.array(res.kept_reason, dtype=object)
    svc_of = t.svc[S[kidx]] if len(kidx) else np.zeros(0, np.int64)
    n_p = max(1, len(per))
    kind_c = t.kind[S[kidx]] if len(kidx) else np.zeros(0, np.int8)
    root_c = t.is_root[S[kidx]] if len(kidx) else np.zeros(0, bool)
    isrec = rs == "ckpt_record"
    out["ordinary_per_period"] = {t.services[int(i)]: round(float(((rs == "plan") & (svc_of == i) & (kind_c == SERVER)).sum()) / n_p, 1)
                                  for i in np.unique(t.svc[S])}
    # the kept volume per period by kind (the gate's units): server spans (roots apart), roots, client spans, records
    out["kept_per_period_by_kind"] = {"server": round(float(((kind_c == SERVER) & ~root_c & ~isrec).sum()) / n_p, 1),
                                      "roots": round(float((root_c & ~isrec).sum()) / n_p, 1),
                                      "client": round(float((kind_c == CLIENT).sum()) / n_p, 1),
                                      "records": round(float(isrec.sum()) / n_p, 1)}
    out["corpus"] = ("server and client spans, with the budget of all spans" if (t.kind[S] == CLIENT).any()
                     else "server spans only, with the budget of all spans")
    err = out.get("p95_err_svc") or {}
    if err and len(kidx):
        wsvc = max(err, key=err.get)
        wi = t.services.index(wsvc)
        kk = np.floor((r["s"][S[kidx]] - r["t0"]) / r["P"]).astype(np.int64)
        ordk = np.bincount(np.clip(kk[(rs == "plan") & (svc_of == wi)], 0, None), minlength=n_p)[:n_p]
        lo = min(6, max(0, n_p - 1))                     # after the warm-up
        seg = ordk[lo:] if n_p > lo else ordk
        kmin = int(np.argmin(seg)) + lo if len(seg) else 0
        w = {"service": wsvc, "err": err[wsvc], "ordinary_min": int(ordk[kmin]) if len(ordk) else 0, "ordinary_min_period": kmin,
             "ordinary_mean": round(float(seg.mean()), 1) if len(seg) else math.nan}
        if f:
            kf0 = int(math.floor((float(f["start"]) - r["t0"]) / r["P"]))
            kf1 = int(math.floor((float(f["end"]) - r["t0"]) / r["P"]))
            w["fault_periods"] = [kf0, kf1]
            w["ordinary_min_from_fault_start"] = kmin - kf0
            inside = ordk[max(0, kf0):max(0, min(n_p, kf1 + 1))]
            outside = np.concatenate([ordk[lo:max(lo, kf0)], ordk[min(n_p, kf1 + 1):]])
            w["ordinary_mean_fault"] = round(float(inside.mean()), 1) if len(inside) else math.nan
            w["ordinary_mean_outside"] = round(float(outside.mean()), 1) if len(outside) else math.nan
        out["worst_p95"] = w
    out["outliers_per_period"] = {t.services[int(i)]: round(float(((rs == "outlier") & (svc_of == i)).sum()) / n_p, 1) for i in np.unique(t.svc[S])}
    # the share bookkeeping (per-service budget only): what was lent, the largest bank and debt, periods with a cutoff
    sh = [d["share"] for d in sampler.diagnostics() if "share" in d]
    if sh:
        out["share_lent_per_period"] = round(sum(sum(x[1] for x in p.values()) for p in sh) / len(sh), 1)
        out["share_max_bank"] = round(max(max(x[9] for x in p.values()) for p in sh), 1)
        out["share_max_debt"] = round(max(max(x[8] for x in p.values()) for p in sh), 1)
        if r["culprit"] and r["culprit"] in sh[-1]:
            c = [p[r["culprit"]] for p in sh if r["culprit"] in p]
            out["culprit_share_mean"] = round(float(np.mean([x[0] for x in c])), 1)
            out["culprit_extra_max"] = round(float(max(x[3] for x in c)), 1)
    return out


def cmd_budget2(a):
    sys.path.insert(0, a.sim)
    from slo_budget_sim.replay import replay
    from slo_budget_sim.sampler import BudgetSampler, make_budget_arm
    r = load(a.run, a.sim)
    meta = r["meta"]
    corpus, S = corpus_from_table(r, os.path.basename(a.run.rstrip("/")))
    nper = max(1, int(math.ceil((r["t1"] - r["t0"]) / r["P"])))
    own = float(meta.get("v_star") or (float(meta["volume_frac"]) * len(corpus.spans) / nper))
    budgets = [("own", own)] + [(f"{x:g}", x * len(corpus.spans) / nper) for x in a.targets]
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "variant": meta.get("variant"),
           "culprit": r["culprit"], "volume_frac": meta.get("volume_frac"), "periods": nper, "corpus_spans": len(corpus.spans), "budgets": {}}
    for bname, v_star in budgets:
        cap = 1.25 * v_star
        res_b = {"v_star": round(v_star, 1), "cap": round(cap, 1), "variants": {}}
        for name in a.variants2 or list(VARIANTS2):
            cfg = dict(own_measure="within_service", **VARIANTS2[name])
            sampler = BudgetSampler(make_budget_arm("chosen-v2", **cfg).cfg, name="chosen-v2")
            res = replay(corpus, sampler, v_star, cap, seed=1000 + int(meta.get("seed") or 1))
            m = replay_metrics2(r, res, S, v_star, cap, nper, sampler)
            m["elapsed_s"] = round(res.elapsed_s, 1)
            res_b["variants"][name] = m
        out["budgets"][bname] = res_b
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "budgets"}), list(out["budgets"]))


def cmd_waitshare(a):
    r = load(a.run, a.sim)
    t, meta = r["t"], r["meta"]
    out = {"run": os.path.basename(a.run.rstrip("/")), "scenario": meta["scenario"], "arm": meta["arm"], "culprit": r["culprit"], "windows": {}}
    for wname, wmask in (("fault", r["window"]), ("healthy", r["healthy"])):
        m = r["is_cul"] & wmask & (t.kind == SERVER) & r["pop"]
        w = r["wait"][m].astype(float); o = r["own2d"][m].astype(float)
        tot = o + w
        share = np.where(tot > 0, w / np.maximum(tot, 1), 0.0)
        out["windows"][wname] = {"spans": int(m.sum()), "stamped": int((t.arrival[m] > 0).sum()), "wait_positive": int((w > 0).sum()),
                                 "share_median": q(share, .5), "share_p90": q(share, .9), "share_mean": float(share.mean()) if len(share) else math.nan,
                                 "wait_ms_median": q(w / 1e6, .5), "wait_ms_p90": q(w / 1e6, .9), "within_ms_median": q(tot / 1e6, .5), "own_ms_median": q(o / 1e6, .5)}
    json.dump(out, open(a.out, "w"), indent=1)
    print(json.dumps(out))


def cmd_all(a):
    """one load of the run, then the analyses in --steps; writes <out>/<run>-<step>.json each"""
    global load
    os.makedirs(a.out, exist_ok=True)
    run = os.path.basename(a.run.rstrip("/"))
    try:
        r = load(a.run, a.sim)
    except Exception as e:                                            # noqa: BLE001 - a run that cannot be loaded is reported, not fatal
        print(f"{run} load FAILED: {e!r}", file=sys.stderr)
        json.dump({"run": run, "step": "load", "error": repr(e)}, open(os.path.join(a.out, f"{run}-load.json"), "w"))
        cleanup(a.run)
        return
    load = lambda *_: r      # noqa: E731 - the steps below reuse the loaded run
    for step in a.steps:
        b = argparse.Namespace(**vars(a))
        b.out = os.path.join(a.out, f"{run}-{step}.json")
        try:
            globals()["cmd_" + step](b)
        except Exception as e:                                        # noqa: BLE001 - one failed step must not lose the others
            print(f"{run} {step} FAILED: {e!r}", file=sys.stderr)
            json.dump({"run": run, "step": step, "error": repr(e)}, open(b.out, "w"))
    cleanup(a.run)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["fp", "refusals", "hostpeak", "replay", "waitshare", "rules", "lowtarget", "budget2", "all"])
    ap.add_argument("run")
    ap.add_argument("--sim", default=os.path.expanduser("~/slo-budget-sim"))
    ap.add_argument("--out", required=True, help="a file (one step) or a directory (all)")
    ap.add_argument("--variants", nargs="+", default=["live", "nneed2", "nneed4", "unbounded"], choices=list(VARIANTS))
    ap.add_argument("--steps", nargs="+", default=["fp", "refusals", "waitshare", "replay"], help="all: the steps to run")
    ap.add_argument("--rules", nargs="+", default=list(RULES), choices=list(RULES))
    ap.add_argument("--targets", nargs="+", type=float, default=[0.02, 0.01])
    ap.add_argument("--variants2", nargs="+", default=None, help="budget2: a subset of the variants (names as in VARIANTS2)")
    a = ap.parse_args()
    try:
        globals()["cmd_" + a.cmd](a)
    finally:
        if a.cmd != "all":
            cleanup(a.run)


if __name__ == "__main__":
    main()
