"""Item 3 of 2026-11-27: the plan sample per request (plan_coin trace_hash) and the checkpoint records (records interior_kept)."""
import math

import pytest

from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import BudgetConfig, coin_u, make_budget_arm
from slo_budget_sim.synthetic import build_scenario

VOL = 0.12


@pytest.fixture(scope="module")
def saturated():
    corpus, _ = build_scenario("saturated", 1)
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    return corpus, VOL * len(corpus.spans) / nper


ARM = dict(budget_split="volume", borrow="across+save", borrow_periods=6, borrow_floor_frac=0.1)


def test_config():
    assert BudgetConfig().records == "none" and BudgetConfig().plan_coin == "span"
    for bad in ({"records": "x"}, {"records": "interior_kept"}, {"ckpt_record_cost": 0.0}, {"plan_coin": "nope"}):
        with pytest.raises(ValueError):
            BudgetConfig(**bad)
    BudgetConfig(records="interior_kept", budget_split="volume")


def test_the_plan_coin_per_request_keeps_ordinary_spans_together(saturated):
    corpus, v_star = saturated
    res = replay(corpus, make_budget_arm("chosen-v2", plan_coin="trace_hash", **ARM), v_star, 1.25 * v_star, seed=7)
    by_trace = {}
    for idx, p, reason in zip(res.kept_idx, res.kept_p, res.kept_reason):
        if reason == "plan":
            by_trace.setdefault(corpus.spans[idx].trace_id, []).append(idx)
            assert coin_u(corpus.spans[idx].trace_id) < p     # kept only when the request's coin is under the plan rate
    assert by_trace
    # a request the coin took keeps more than one ordinary span far more often than under a coin per span
    multi = sum(1 for v in by_trace.values() if len(v) > 1) / len(by_trace)
    res2 = replay(corpus, make_budget_arm("chosen-v2", plan_coin="hash", **ARM), v_star, 1.25 * v_star, seed=7)
    by2 = {}
    for idx, reason in zip(res2.kept_idx, res2.kept_reason):
        if reason == "plan":
            by2.setdefault(corpus.spans[idx].trace_id, []).append(idx)
    multi2 = sum(1 for v in by2.values() if len(v) > 1) / len(by2)
    assert multi > multi2


def test_records_for_interior_spans_of_requests_with_a_kept_span(saturated):
    corpus, v_star = saturated
    s = make_budget_arm("chosen-v2", plan_coin="trace_hash", records="interior_kept", **ARM)
    res = replay(corpus, s, v_star, 1.25 * v_star, seed=7)
    recs = [idx for idx, r in zip(res.kept_idx, res.kept_reason) if r == "ckpt_record"]
    full = {int(idx) for idx, r in zip(res.kept_idx, res.kept_reason) if r not in ("ckpt_record", "root_record")}
    assert recs
    kept_traces = {corpus.spans[i].trace_id for i in full}
    for idx in recs:
        sp = corpus.spans[idx]
        assert sp.children, "a record of a leaf"
        assert idx not in full, "a record of a kept span"
        assert sp.trace_id in kept_traces, "a record of a request without a kept span"
    # every interior span of a request with a kept span is kept or recorded (unless the cap dropped it)
    capped = {i for i, r in enumerate(res.drop_reason) if r.startswith("cap:")}
    recset = set(int(i) for i in recs)
    for sp in corpus.spans:
        if sp.children and sp.trace_id in kept_traces and sp.idx not in capped:
            assert sp.idx in full or sp.idx in recset, sp.idx
    # records cost their fraction of a span, count in the period's volume and never as kept spans
    rec_cost = sum(c for c, r in zip(res.kept_cost, res.kept_reason) if r == "ckpt_record")
    assert rec_cost == pytest.approx(len(recs) * s.cfg.ckpt_record_cost)
    assert not res.full_mask[recs].any()
    assert sum(ps.cost_post for ps in res.periods) == pytest.approx(float(res.kept_cost.sum()))
    rec_diag = [d["records"] for d in res.diagnostics if "records" in d]
    assert sum(n for n, _ in rec_diag) == len(recs) + sum(1 for i in capped if res.drop_reason[i] == "cap:ckpt_record")


def test_records_leave_the_rest_unchanged_when_off(saturated):
    corpus, v_star = saturated
    a = replay(corpus, make_budget_arm("chosen-v2", **ARM), v_star, 1.25 * v_star, seed=7)
    b = replay(corpus, make_budget_arm("chosen-v2", records="none", **ARM), v_star, 1.25 * v_star, seed=7)
    assert list(a.kept_idx) == list(b.kept_idx) and a.kept_reason == b.kept_reason


# 2026-11-27, the user's block of 02:45 EST: records off V* before the split (record_charge common, the default), the
# threshold-only arm with records and no budget, the forced parent outside the shares.

def test_record_charge_and_the_arms_validate():
    assert BudgetConfig().record_charge == "common"
    BudgetConfig(records="interior_kept", unbounded=True)                      # threshold-only: records without a budget
    BudgetConfig(records="interior_kept", budget_split="volume", keep_parent=True)
    for bad in ({"record_charge": "x"}, {"records": "interior_kept", "unbounded": True, "record_charge": "service"},
                {"records": "interior_kept"}):
        with pytest.raises(ValueError):
            BudgetConfig(**bad)


def _periods_with(res, key):
    return [d for d in res.diagnostics if key in d]


def test_records_come_off_v_star_before_the_split(saturated):
    corpus, v_star = saturated
    s = make_budget_arm("chosen-v2", plan_coin="trace_hash", records="interior_kept", **ARM)
    res = replay(corpus, s, v_star, 1.25 * v_star, seed=7)
    diags = res.diagnostics
    off = [d["off_v_star"] for d in diags if "off_v_star" in d]
    assert any(o[1] > 0 for o in off), "no record cost taken off V*"
    assert all(o[2] == 0.0 for o in off), "no forced parents without keep_parent"
    # the next period's shares sum to V* minus what stays outside them (roots and records), down to the ordinary floor
    for k in range(len(diags) - 1):
        if "off_v_star" not in diags[k] or "share" not in diags[k + 1]:
            continue
        total_base = sum(v[0] for v in diags[k + 1]["share"].values())
        want = max(s.cfg.ordinary_floor * v_star, v_star - sum(diags[k]["off_v_star"]))
        assert total_base == pytest.approx(want, rel=1e-3), (k, total_base, want)
    # against the per-service charge: the same records, more ordinary allowance left on the recorded services' shares
    s2 = make_budget_arm("chosen-v2", plan_coin="trace_hash", records="interior_kept", record_charge="service", **ARM)
    res2 = replay(corpus, s2, v_star, 1.25 * v_star, seed=7)
    assert sum(1 for r in res.kept_reason if r == "ckpt_record") > 0.8 * sum(1 for r in res2.kept_reason if r == "ckpt_record")


def test_threshold_only_counts_the_records_in_its_volume(saturated):
    corpus, v_star = saturated
    kw = dict(unbounded=True, plan_coin="trace_hash", table_mode="rate", table_smooth=1)
    with_recs = make_budget_arm("chosen-v2", records="interior_kept", **kw)
    a = replay(corpus, with_recs, v_star, 1.25 * v_star, seed=7)
    b = replay(corpus, make_budget_arm("chosen-v2", **kw), v_star, 1.25 * v_star, seed=7)
    recs = sum(1 for r in a.kept_reason if r == "ckpt_record")
    assert recs > 0 and with_recs.rec_exp > 0
    assert not any("share" in d for d in a.diagnostics), "no shares in the unbounded arm"
    assert all("records" in d for d in a.diagnostics[1:])
    # the plan target gives the records' cost back: a lower ordinary rate than without them, once the EWMA has caught up
    late = slice(len(a.diagnostics) // 2, None)
    pa = sum(d["plan_p_mean"] for d in a.diagnostics[late]) / len(a.diagnostics[late])
    pb = sum(d["plan_p_mean"] for d in b.diagnostics[late]) / len(b.diagnostics[late])
    assert pa < pb


def test_the_forced_parent_is_outside_the_shares(saturated):
    corpus, v_star = saturated
    s = make_budget_arm("chosen-v2", plan_coin="trace_hash", records="interior_kept", keep_parent=True, **ARM)
    res = replay(corpus, s, v_star, 1.25 * v_star, seed=7)
    parents = [i for i, r in zip(res.kept_idx, res.kept_reason) if r == "parent"]
    assert parents, "no forced parent kept"
    assert any(d["off_v_star"][2] > 0 for d in res.diagnostics if "off_v_star" in d)
    # per period and service: the full keeps are the share record's outliers and ordinary spans plus the parents, which the
    # shares never counted
    by_diag = {d["period"]: d for d in res.diagnostics if "share" in d}
    full = {}
    for idx, reason, per in zip(res.kept_idx.tolist(), res.kept_reason, res.kept_period):
        sp = corpus.spans[idx]
        if reason in ("outlier", "plan", "parent") and sp.parent_idx >= 0:
            key = (int(per), sp.service)
            full.setdefault(key, [0, 0])
            full[key][0] += 1
            full[key][1] += reason == "parent"
    checked = 0
    for (per, svc), (n, npar) in full.items():
        rec = by_diag.get(per, {}).get("share", {}).get(svc)
        if rec is None:
            continue
        assert n == rec[5] + rec[6] + npar, (per, svc, n, rec[5], rec[6], npar)
        checked += 1
    assert checked > 50
