"""The nodes' clocks in a recording (2026-12-15): each span's node, the cross-node calls whose times are impossible (the child starts
before its parent, or the parent ends before its child), and each node's clock offset against node-1, taken out of the spans.

A call from a parent on node A to a child on node B: d1 = child start - parent start, d2 = parent end - child end.  A child clock ahead of
the parent's by o adds o to d1 and takes it from d2, so theta = (d1 - d2) / 2 is o plus half the difference of the two one-way delays;
theta from the 5th percentiles of d1 and d2 (the fastest calls: the least queueing).  Over every direction with at least MIN_CALLS calls,
by least squares: theta(A->B) = o_B - o_A + b, one asymmetry term b shared by all directions, o of node-1 (else of the first node) = 0.
When the directions cannot separate b from the offsets, b = 0; when they cannot fix every offset either, no offset (and no correction).
Same method and rounding as an37's clock_offsets.py --fit (0.1 us), so its offsets reproduce exactly."""
from __future__ import annotations

import numpy as np

MIN_CALLS = 200         # a direction with fewer cross-node calls is listed and flagged but not fitted
FLAG_SHARE = 0.01       # a direction with more impossible calls than this share flags the recording (any call count)
REF = "node-1"


def span_nodes(t, meta: dict) -> tuple[np.ndarray, list]:
    """Each span's node, as a code into the returned names (-1: unknown).  The span's own node (resource k8s.node.name,
    SpanTable.rnode) where the shadow has it; else, for a service placed on several nodes (meta.placement_nodes: the entry's
    DaemonSet), the request's root host (slo.root_host); else its service's placement (meta.placement).  The copied service
    (meta.copies.service, one service on two nodes) has only its own node: a span of it without one is unknown."""
    place = meta.get("placement") or {}
    multi = {s for s, ns in (meta.get("placement_nodes") or {}).items() if len(ns or ()) > 1}
    copied = (meta.get("copies") or {}).get("service")
    hosts = list(t.hosts or []) if t.rhost is not None else []
    rnode = getattr(t, "rnode", None)
    own_names = list(getattr(t, "nodes", None) or []) if rnode is not None and len(rnode) else []
    names = sorted(({v for v in place.values() if v} | set(hosts) | set(own_names)) - {""})
    code = {x: i for i, x in enumerate(names)}
    by_svc = np.array([-1 if (s in multi or s == copied) else code.get(place.get(s) or "", -1) for s in t.services] + [-1],
                      dtype=np.int64)
    node = by_svc[t.svc]
    root_svcs = [i for i, s in enumerate(t.services) if s in multi and s != copied]
    if root_svcs and len(hosts) and len(t.rhost):
        hc = np.array([code.get(h, -1) for h in hosts] + [-1], dtype=np.int64)
        m = np.isin(t.svc, root_svcs)
        node[m] = hc[np.where(t.rhost >= 0, t.rhost, len(hosts))][m]
    if own_names:
        nc = np.array([code.get(x, -1) for x in own_names] + [-1], dtype=np.int64)
        own = nc[np.where(rnode >= 0, rnode, len(own_names))]
        node = np.where(own >= 0, own, node)
    return node, names


def _pct(x, k) -> float:
    return round(float(np.percentile(x, k)), 1)


def call_stats(t, node: np.ndarray, names: list) -> dict:
    """Per direction 'A->B' (the parent's node, the child's), over the cross-node parent/child pairs of the whole recording: the
    number of calls, the share whose child starts before its parent, whose parent ends before its child, either; d1 and d2 (us) at
    p1/p5/p50/p95; theta at p5 and at the medians (us)."""
    if t.pidx is None:
        t.finish()
    c = np.flatnonzero(t.pidx >= 0)
    p = t.pidx[c]
    a, b = node[p], node[c]
    m = (a >= 0) & (b >= 0) & (a != b)
    c, p, a, b = c[m], p[m], a[m], b[m]
    d1 = (t.start[c] - t.start[p]) / 1e3
    d2 = (t.end[p] - t.end[c]) / 1e3
    k = len(names)
    key = a * k + b
    out = {}
    for kk in np.unique(key):
        s = key == kk
        x1, x2 = d1[s], d2[s]
        out[f"{names[kk // k]}->{names[kk % k]}"] = {
            "n": int(s.sum()),
            "child_starts_first": round(float(np.mean(x1 < 0)), 4),
            "parent_ends_first": round(float(np.mean(x2 < 0)), 4),
            "impossible": round(float(np.mean((x1 < 0) | (x2 < 0))), 4),
            "impossible_n": int(((x1 < 0) | (x2 < 0)).sum()),
            "d1_us": {f"p{q}": _pct(x1, q) for q in (1, 5, 50, 95)},
            "d2_us": {f"p{q}": _pct(x2, q) for q in (1, 5, 50, 95)},
            "theta_p5_us": round(float((np.percentile(x1, 5) - np.percentile(x2, 5)) / 2), 1),
            "theta_med_us": round(float((np.median(x1) - np.median(x2)) / 2), 1)}
    return out


def _solve(rows: list, y: list, k: int):
    A = np.array(rows, dtype=float).reshape(len(rows), k)
    if len(rows) < k or np.linalg.matrix_rank(A) < k:
        return None
    sol, *_ = np.linalg.lstsq(A, np.array(y, dtype=float), rcond=None)
    return sol, A @ sol - np.array(y, dtype=float)


def fit(pairs: dict, ref: str = REF, min_calls: int = MIN_CALLS) -> dict:
    """Each node's offset against ref (us; a clock ahead of ref's is positive) over the directions with at least min_calls calls."""
    dirs = [(k.split("->"), v["theta_p5_us"]) for k, v in sorted(pairs.items()) if v["n"] >= min_calls]
    ns = sorted({x for (a, b), _ in dirs for x in (a, b)})
    if not ns:
        return {"ref": None, "offsets_us": {}, "asymmetry_us": None, "residuals_us": [], "method": "no cross-node calls"}
    ref = ref if ref in ns else ns[0]
    unk = [x for x in ns if x != ref]
    for with_b in (True, False):
        k = len(unk) + (1 if with_b else 0)
        rows, y = [], []
        for (a, b), th in dirs:
            r = [0.0] * k
            if b != ref:
                r[unk.index(b)] += 1.0
            if a != ref:
                r[unk.index(a)] -= 1.0
            if with_b:
                r[-1] = 1.0
            rows.append(r)
            y.append(th)
        got = _solve(rows, y, k)
        if got is not None:
            sol, res = got
            return {"ref": ref, "offsets_us": {ref: 0.0, **{u: round(float(sol[i]), 1) for i, u in enumerate(unk)}},
                    "asymmetry_us": round(float(sol[-1]), 1) if with_b else 0.0,
                    "residuals_us": [round(float(z), 1) for z in res],
                    "method": "offsets and one asymmetry term" if with_b else "offsets only (the asymmetry is not separable: b = 0)"}
    return {"ref": ref, "offsets_us": {}, "asymmetry_us": None, "residuals_us": [],
            "method": "these directions cannot fix every offset: no correction"}


def flagged_directions(pairs: dict) -> list:
    """The directions whose impossible calls exceed FLAG_SHARE of their calls (exact counts, any number of calls), worst first."""
    return sorted((k for k, v in pairs.items() if v["impossible_n"] > FLAG_SHARE * v["n"]), key=lambda k: -pairs[k]["impossible_n"] / pairs[k]["n"])


def estimate(t, meta: dict, node: np.ndarray | None = None, names: list | None = None) -> dict:
    """The directions' figures, the fit, and the flag (flagged_directions)."""
    if node is None:
        node, names = span_nodes(t, meta)
    pairs = call_stats(t, node, names)
    flagged = flagged_directions(pairs)
    return {"nodes": names, "pairs": pairs, "fit": fit(pairs), "flag": bool(flagged), "flagged": flagged,
            "min_calls": MIN_CALLS, "flag_share": FLAG_SHARE}


def apply(t, node: np.ndarray, names: list, offsets_us: dict):
    """Every span moved by its node's offset (start, end, the arrival stamp where given); a node without an offset stays.  The table
    finished again (parents, depths, own times)."""
    per = np.array([int(round(float(offsets_us.get(x, 0.0)) * 1e3)) for x in names] + [0], dtype=np.int64)
    off = per[np.where(node >= 0, node, len(names))]
    if not off.any():
        return t
    t.start, t.end = t.start - off, t.end - off
    if t.arrival is not None and len(t.arrival):
        t.arrival = np.where(t.arrival > 0, t.arrival - off, t.arrival)
    return t.finish()
