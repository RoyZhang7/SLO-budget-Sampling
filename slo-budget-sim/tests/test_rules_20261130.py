"""The two candidate rules of 2026-11-30 (prepare, don't build), replayed on the synthetic saturated scenario with client spans
under the change set's rule at the overdraft of 4 periods:
(a) parent_record: a kept outlier's parent (the caller's client span) leaves as a record (reason parent_record) at
    ckpt_record_cost when its own decision does not keep it as a full span; no anchor, no full "parent" keep;
(b) late_root: the root span of a request whose root duration exceeds its route's SLO is always kept (reason late_root),
    outside the shares like the pinned root.
Both off: the decisions are those of the change set."""
import math

import pytest

from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import make_budget_arm
from slo_budget_sim.synthetic import build_scenario

VOL = 0.12
CS = dict(own_measure="within_service", budget_split="volume", borrow="across+overdraft", borrow_periods=4, borrow_floor_frac=0.1,
          plan_coin="trace_hash", table_mode="rate", rate_alpha=0.1, table_smooth=1, records="interior_kept")


@pytest.fixture(scope="module")
def corpus():
    withc, _ = build_scenario("saturated", 1, client_spans=True)
    return withc


def v_star_of(corpus):
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    return VOL * len(corpus.spans) / nper


def kept_map(res):
    return {int(i): (r, p) for i, r, p in zip(res.kept_idx, res.kept_reason, res.kept_p)}


def test_parent_record_keeps_the_callers_client_span_as_a_record_at_the_records_cost(corpus):
    v = v_star_of(corpus)
    s = make_budget_arm("chosen-v2", parent_record=True, **CS)
    res = replay(corpus, s, v, 1.25 * v, seed=7)
    kept = kept_map(res)
    recs = [i for i, (r, _) in kept.items() if r == "parent_record"]
    assert recs
    for i in recs:                                                     # a record of the caller's client span, forced by its kept outlier child
        sp = corpus.spans[i]
        assert sp.kind == "client"
        assert any(kept.get(c, ("",))[0] in ("outlier", "escalate") for c in sp.children)
    # every kept outlier with a client parent has that parent in the export: as a record, or as a full span by its own plan
    for i, (r, _) in kept.items():
        sp = corpus.spans[i]
        if r == "outlier" and sp.parent_idx >= 0 and corpus.spans[sp.parent_idx].kind == "client":
            assert kept.get(sp.parent_idx, ("",))[0] in ("parent_record", "plan")
    # no full "parent" keep and no anchor: the caller's server span is not forced
    assert not any(r == "parent" for r, _ in kept.values())
    # the record's cost in the volume is the checkpoint record's, not a span's
    n_full = sum(1 for r, _ in kept.values() if r not in ("ckpt_record", "parent_record"))
    n_rec = sum(1 for r, _ in kept.values() if r in ("ckpt_record", "parent_record"))
    assert math.isclose(sum(ps.cost_post for ps in res.periods), n_full + s.cfg.ckpt_record_cost * n_rec, rel_tol=1e-6)
    # the records come off V* before the split (record_charge common), and the kept volume stays at the target
    diags = [d for d in s.diagnostics() if "share" in d]
    assert any(d["off_v_star"][1] > 0 for d in diags)
    per = [ps for ps in res.periods if ps.requests > 0][1:-1]
    assert 0.85 <= sum(ps.cost_post for ps in per) / len(per) / v <= 1.1
    # the rule and keep_parent together: the record wins for the parent
    s2 = make_budget_arm("chosen-v2", parent_record=True, keep_parent=True, **CS)
    res2 = replay(corpus, s2, v, 1.25 * v, seed=7)
    reasons2 = set(res2.kept_reason)
    assert "parent_record" in reasons2 and "parent" not in reasons2


def test_late_root_keeps_every_root_over_its_route_slo(corpus):
    v = v_star_of(corpus)
    slo = corpus.routes_slo
    res0 = replay(corpus, make_budget_arm("chosen-v2", **CS), v, 1.25 * v, seed=7)
    s = make_budget_arm("chosen-v2", late_root=True, **CS)
    res = replay(corpus, s, v, 1.25 * v, seed=7)
    kept0, kept = kept_map(res0), kept_map(res)
    roots = [i for i, sp in enumerate(corpus.spans) if sp.parent_idx < 0]
    late = [i for i in roots if corpus.spans[i].duration > slo.get(corpus.spans[i].route, math.inf)]
    assert late and len(late) < len(roots)
    assert all(kept.get(i, ("",))[0] == "late_root" for i in late)             # every late request keeps its root, at p = 1
    assert all(kept[i][1] == 1.0 for i in late)
    assert not any(kept.get(i, ("",))[0] == "late_root" for i in roots if i not in late)   # the others follow the root policy
    assert any(i not in kept0 for i in late)                                  # the rule adds roots the policy dropped
    # they are outside the shares: their expected count comes off V* before the split, with the pinned roots
    diags = [d for d in s.diagnostics() if "share" in d]
    assert max(d["off_v_star"][0] for d in diags) > 0


def test_both_rules_off_leave_the_decisions_of_the_change_set(corpus):
    v = v_star_of(corpus)
    a = replay(corpus, make_budget_arm("chosen-v2", **CS), v, 1.25 * v, seed=7)
    b = replay(corpus, make_budget_arm("chosen-v2", parent_record=False, late_root=False, **CS), v, 1.25 * v, seed=7)
    assert list(a.kept_idx) == list(b.kept_idx) and list(a.kept_reason) == list(b.kept_reason)
