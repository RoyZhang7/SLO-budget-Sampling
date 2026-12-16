"""sloeval.clock (2026-12-15): known node offsets and a known delay asymmetry are recovered from cross-node calls, the recording is
flagged while they are in the times and not after the correction, and each span's node follows the copied service's own node."""
from __future__ import annotations

import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sloeval import clock  # noqa: E402
from sloeval.spans import CLIENT, SERVER, SpanTable  # noqa: E402

OFFSETS = {"node-1": 0.0, "node-2": 200.0, "node-3": -400.0}     # us: each node's clock against node-1's
PLACE = {"s1": "node-1", "s2": "node-2", "s3": "node-3"}
DIRS = [("s1", "s2"), ("s2", "s3"), ("s3", "s1"), ("s2", "s1")]
REQ, RESP = 60, 40                                                # us: the one-way delays (+ the same queueing in both)


def _table(offsets=OFFSETS, rnode_for=None):
    """per direction 300 calls: a server span and its client span on the caller's node, the callee's server span; times in each
    node's own clock (true time + the node's offset)"""
    services = sorted(PLACE)
    rows = []                                   # (sid, pid, trace, start_ns, end_ns, kind, svc)
    sid = 1
    for d, (a, b) in enumerate(DIRS):
        oa, ob = offsets[PLACE[a]], offsets[PLACE[b]]
        for i in range(300):
            u = i % 100                         # queueing, the same set in every direction and both ways
            t0 = 1_000_000.0 * (d * 1000 + i)
            cs, ce = t0 + 100, t0 + 100 + REQ + u + 500 + RESP + u
            ss, se = cs + REQ + u, cs + REQ + u + 500
            tr = d * 1000 + i
            rows.append((sid, 0, tr, t0 + oa, ce + 100 + oa, SERVER, services.index(a)))
            rows.append((sid + 1, sid, tr, cs + oa, ce + oa, CLIENT, services.index(a)))
            rows.append((sid + 2, sid + 1, tr, ss + ob, se + ob, SERVER, services.index(b)))
            sid += 3
    n = len(rows)
    col = list(zip(*rows))
    t = SpanTable(sid=np.array(col[0], np.uint64), pid=np.array(col[1], np.uint64), trace=np.array(col[2], np.int64),
                  start=np.round(np.array(col[3]) * 1e3).astype(np.int64), end=np.round(np.array(col[4]) * 1e3).astype(np.int64),
                  kind=np.array(col[5], np.int8), svc=np.array(col[6], np.int32), cls=np.zeros(n, np.int32), route=np.zeros(n, np.int32),
                  err=np.zeros(n, bool), bdepth=np.full(n, -1, np.int16), services=services, classes=["r|any"], routes=["r"],
                  n_traces=len(DIRS) * 300, arrival=np.zeros(n, np.int64), rhost=np.full(n, -1, np.int16), hosts=[])
    if rnode_for:
        t.nodes = sorted(set(PLACE.values()))
        t.rnode = np.array([t.nodes.index(PLACE[services[s]]) if services[s] == rnode_for else -1 for s in t.svc], np.int16)
    return t.finish()


def test_offsets_and_asymmetry_are_recovered():
    est = clock.estimate(_table(), {"placement": PLACE})
    assert est["fit"]["offsets_us"] == OFFSETS
    assert est["fit"]["asymmetry_us"] == (REQ - RESP) / 2
    assert max(abs(x) for x in est["fit"]["residuals_us"]) == 0.0
    assert est["flag"] and "node-2->node-3" in est["flagged"]
    assert est["pairs"]["node-2->node-3"]["child_starts_first"] > 0.5


def test_the_correction_removes_the_impossible_calls():
    t = _table()
    node, names = clock.span_nodes(t, {"placement": PLACE})
    clock.apply(t, node, names, OFFSETS)
    est = clock.estimate(t, {"placement": PLACE})
    assert not est["flag"] and all(v["impossible"] == 0 for v in est["pairs"].values())
    assert est["fit"]["offsets_us"] == {"node-1": 0.0, "node-2": 0.0, "node-3": 0.0}


def test_equal_clocks_are_not_flagged():
    est = clock.estimate(_table({k: 0.0 for k in OFFSETS}), {"placement": PLACE})
    assert not est["flag"] and est["fit"]["offsets_us"] == {"node-1": 0.0, "node-2": 0.0, "node-3": 0.0}


def test_a_copied_service_has_only_its_own_node():
    meta = {"placement": {**PLACE, "s2": "node-1"}, "placement_nodes": {"s2": ["node-1", "node-2"]}, "copies": {"service": "s2"}}
    node, names = clock.span_nodes(_table(rnode_for="s2"), meta)
    t = _table(rnode_for="s2")
    assert {names[x] for x in node[t.svc == 1]} == {"node-2"}
    node, names = clock.span_nodes(_table(), meta)            # no k8s.node.name on its spans: unknown, never the placement
    assert (node[t.svc == 1] == -1).all()


def test_one_direction_only_falls_back_to_no_asymmetry():
    pairs = {"node-1->node-2": {"n": 500, "theta_p5_us": 120.0}}
    f = clock.fit(pairs)
    assert f["offsets_us"] == {"node-1": 0.0, "node-2": 120.0} and f["asymmetry_us"] == 0.0


def test_the_flag_is_any_share_above_one_percent():
    pairs = {"node-1->node-2": {"n": 20000, "impossible_n": 201}, "node-2->node-1": {"n": 20000, "impossible_n": 200},
             "node-1->node-3": {"n": 50, "impossible_n": 1}, "node-3->node-1": {"n": 50, "impossible_n": 0}}
    assert clock.flagged_directions(pairs) == ["node-1->node-3", "node-1->node-2"]
