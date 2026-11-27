"""Item 3 of 2026-11-27: CLIENT spans in the simulator, decided as the live agent decides them (client_spans plan): an ordinary
span of the caller on the caller's plan rate with the request's coin, the request budget applies; outside the per-service shares
and off V* before the split; a span of its service and host under the pool; never an outlier, never a calibration sample; a keep
marks the request kept for its records.  The corpora get the tracer's tree: a client span of the caller is the callee's parent."""
import math

import pytest

from slo_budget_sim.dump import events_dump
from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import coin_u, make_budget_arm
from slo_budget_sim.synthetic import build_scenario
from slo_budget_sim.ttable import Calibrator

VOL = 0.12
CS = dict(own_measure="within_service", budget_split="volume", borrow="across+overdraft", borrow_periods=2, borrow_floor_frac=0.1,
          plan_coin="trace_hash", table_mode="rate", rate_alpha=0.1, table_smooth=1, records="interior_kept")


@pytest.fixture(scope="module")
def pair():
    """the saturated scenario without and with client spans: the same server spans, plus a client span per call"""
    plain, _ = build_scenario("saturated", 1)
    withc, _ = build_scenario("saturated", 1, client_spans=True)
    return plain, withc


def v_star_of(corpus):
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    return VOL * len(corpus.spans) / nper


def kept_rows(corpus, res):
    return [(int(i), corpus.spans[i], r, p) for i, r, p in zip(res.kept_idx, res.kept_reason, res.kept_p)]


def test_the_generator_adds_a_client_span_per_call_and_leaves_the_server_spans_as_they_were(pair):
    plain, withc = pair
    srv = [s for s in withc.spans if s.kind == "server"]
    cli = [s for s in withc.spans if s.kind == "client"]
    assert len(srv) == len(plain.spans) and cli
    key = lambda s: (s.trace_id, s.start, s.service)
    for a, b in zip(sorted(plain.spans, key=key), sorted(srv, key=key)):
        assert (a.service, a.start, a.duration, a.status_ok, a.own) == (b.service, b.start, b.duration, b.status_ok, b.own)
    assert len(cli) == sum(1 for s in plain.spans if s.parent_idx >= 0)        # one per call
    for c in cli:
        caller = withc.spans[c.parent_idx]
        assert caller.kind == "server" and (caller.service, caller.host) == (c.service, c.host)
        assert len(c.children) == 1
        callee = withc.spans[c.children[0]]
        assert callee.kind == "server" and callee.parent_idx == c.idx
        assert c.start <= callee.start and callee.start + callee.duration <= c.start + c.duration + 1e-12
        assert c.status_ok == callee.status_ok
        assert c.depth % 2 == 1 and callee.depth == c.depth + 1 and caller.depth == c.depth - 1   # server spans at even depths
    cfg = make_budget_arm("chosen-v2").cfg
    assert "kind" not in events_dump(plain, cfg, 1.0, 1.25, 1, "a", "s", 1)["spans"]
    assert events_dump(withc, cfg, 1.0, 1.25, 1, "a", "s", 1)["spans"]["kind"].count("client") == len(cli)


def test_under_the_pool_a_client_span_is_the_callers_plan_sample_counted_as_its_span_and_never_calibrated(pair, monkeypatch):
    plain, withc = pair
    seen = []
    orig = Calibrator.observe
    monkeypatch.setattr(Calibrator, "observe", lambda self, span, p: (seen.append(span.kind), orig(self, span, p)))
    v = v_star_of(withc)
    s = make_budget_arm("chosen-v2", own_measure="within_service", plan_coin="trace_hash")        # today's rule: the pool
    res = replay(withc, s, v, 1.25 * v, seed=7)
    rows = kept_rows(withc, res)
    cli = [(sp, r, p) for _, sp, r, p in rows if sp.kind == "client"]
    assert cli
    for sp, r, p in cli:
        assert r == "plan" and coin_u(sp.trace_id) < p          # the request's coin under the caller's rate, never an outlier
    assert "server" in seen and "client" not in seen           # the central calibrates server spans only
    # it counts as a span of its service: the plan's denominators cover the client spans too
    s0 = make_budget_arm("chosen-v2", own_measure="within_service", plan_coin="trace_hash")
    replay(plain, s0, v_star_of(plain), 1.25 * v_star_of(plain), seed=7)
    assert sum(s.N_exp.values()) > 1.5 * sum(s0.N_exp.values())
    # the threshold-only arm (no budget) takes the same path
    s2 = make_budget_arm("chosen-v2", unbounded=True, **{k: v2 for k, v2 in CS.items() if k != "budget_split" and k != "borrow"
                                                              and k != "borrow_periods" and k != "borrow_floor_frac"})
    res2 = replay(withc, s2, v, 1.25 * v, seed=7)
    assert any(sp.kind == "client" and r == "plan" for _, sp, r, _ in kept_rows(withc, res2))


def test_under_the_shares_a_client_span_stays_outside_them_and_its_keeps_come_off_v_star(pair):
    _, withc = pair
    v = v_star_of(withc)
    s = make_budget_arm("chosen-v2", **CS)
    res = replay(withc, s, v, 1.25 * v, seed=7)
    rows = kept_rows(withc, res)
    cli = [(sp, r, p) for _, sp, r, p in rows if sp.kind == "client"]
    assert cli and all(r == "plan" and coin_u(sp.trace_id) < p for sp, r, p in cli)
    # the shares' per-service accounts saw server spans only: the ordinary spans seen per period never exceed the service's
    # server spans per period
    nper = max(1, int(math.ceil((max(x.start + x.duration for x in withc.spans) - withc.t0) / withc.period)))
    srv_pp = {}
    for x in withc.spans:
        if x.kind == "server":
            srv_pp[x.service] = srv_pp.get(x.service, 0) + 1
    for svc, n in s._sh_n_exp.items():
        assert n <= 1.05 * srv_pp[svc] / nper + 1
    # the client keeps' expected count comes off V* before the split: the next period's bases sum to V* minus what is off
    diags = [d for d in s.diagnostics() if "share" in d]
    assert any(d["clients_off_v_star"] > 0 for d in diags)
    for a, b in zip(diags[3:-1], diags[4:]):
        off = sum(a["off_v_star"]) + a["clients_off_v_star"]
        assert math.isclose(sum(x[0] for x in b["share"].values()), max(s.cfg.ordinary_floor * v, v - off), rel_tol=1e-3)


def test_keep_parent_forces_the_callers_client_span_and_its_anchor_as_the_live_agent_does(pair):
    _, withc = pair
    v = v_star_of(withc)
    # as live (keep_parent_anchor): the kept outlier's parent is the caller's CLIENT span, and its checkpoint anchor is the
    # caller's server span; both are forced
    s = make_budget_arm("chosen-v2", keep_parent=True, **CS)
    res = replay(withc, s, v, 1.25 * v, seed=7)
    kept = {int(i): r for i, r in zip(res.kept_idx, res.kept_reason)}
    parents = [i for i, r in kept.items() if r == "parent"]
    cli = [i for i in parents if withc.spans[i].kind == "client"]
    srv = [i for i in parents if withc.spans[i].kind == "server"]
    assert cli and srv
    for i in cli:
        assert any(kept.get(c) == "outlier" for c in withc.spans[i].children)          # forced by its kept outlier child
    for i in srv:
        assert any(withc.spans[c].kind == "client" and any(kept.get(g) == "outlier" for g in withc.spans[c].children)
                   for c in withc.spans[i].children)                                     # the anchor of a kept outlier grandchild
    # without the anchor only the client span is forced
    s2 = make_budget_arm("chosen-v2", keep_parent=True, keep_parent_anchor=False, **CS)
    res2 = replay(withc, s2, v, 1.25 * v, seed=7)
    assert all(withc.spans[int(i)].kind == "client" for i, r in zip(res2.kept_idx, res2.kept_reason) if r == "parent")


def test_the_volume_and_the_records_count_the_client_spans(pair):
    _, withc = pair
    v = v_star_of(withc)
    s = make_budget_arm("chosen-v2", **CS)
    res = replay(withc, s, v, 1.25 * v, seed=7)
    rows = kept_rows(withc, res)
    per = [ps for ps in res.periods if ps.requests > 0][1:-1]
    assert 0.85 <= sum(ps.cost_post for ps in per) / len(per) / v <= 1.1
    full = [(sp, r) for _, sp, r, _ in rows if r != "ckpt_record"]
    share = sum(1 for sp, _ in full if sp.kind == "client") / len(full)
    assert 0.2 <= share <= 0.6                                                # the live run: about a third of the kept volume
    assert all(sp.kind == "server" for _, sp, r, _ in rows if r == "ckpt_record")   # a record is never a client span
    # a request whose only full keep is a client span still gets its records (the agent's kept notice)
    by_trace = {}
    for _, sp, r, _ in rows:
        by_trace.setdefault(sp.trace_id, []).append((sp.kind, r))
    only_client = [t for t, L in by_trace.items()
                   if any(k == "client" for k, r in L) and not any(k == "server" and r != "ckpt_record" for k, r in L)]
    assert only_client and all(any(r == "ckpt_record" for _, r in by_trace[t]) for t in only_client)
