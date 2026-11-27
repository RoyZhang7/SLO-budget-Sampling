"""The per-service budget of 2026-11-26 (budget_split, borrow): the shares hold, outliers come first, the borrowing rules move
budget as defined (across: max-min from lenders above their floor; save: unspent own share kept D periods; overdraft: spent
ahead, repaid from the ordinary sample)."""
import math

import pytest

from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import BudgetConfig, make_budget_arm
from slo_budget_sim.synthetic import build_scenario

VOL = 0.12


@pytest.fixture(scope="module")
def saturated():
    corpus, _ = build_scenario("saturated", 1)
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    return corpus, VOL * len(corpus.spans) / nper


def _run(corpus, v_star, **kw):
    s = make_budget_arm("chosen-v2", **kw)
    res = replay(corpus, s, v_star, 1.25 * v_star, seed=7)
    return s, res, [d["share"] for d in s.diagnostics() if "share" in d]


def test_shares_cap_every_service_and_outliers_come_first(saturated):
    corpus, v_star = saturated
    s, res, sh = _run(corpus, v_star, budget_split="equal")
    culprit = corpus.fault.culprit
    for per in sh[1:]:
        for svc, (base, lent, alloc, extra, ordv, kout, kord, dem, debt, bank) in per.items():
            assert lent == alloc == extra == debt == bank == 0.0
            assert kout + kord <= math.ceil(base), (svc, base, kout, kord)
            assert kord <= math.ceil(ordv), (svc, ordv, kord)
    # in the fault the culprit's outliers exceed its share: they take it, its ordinary sample gets nothing planned
    hot = [per[culprit] for per in sh if per[culprit][7] > per[culprit][0]]
    assert hot, "the culprit never exceeded its share"
    assert any(x[5] >= math.floor(x[0]) - 1 and x[6] <= 1 for x in hot[1:])
    assert all(r in ("outlier", "plan", "root") for r in res.kept_reason)
    assert {"share", "plan_coin"} <= set(res.drop_reason)


def test_the_split_follows_the_slo_shares_or_the_volume(saturated):
    corpus, v_star = saturated
    for split in ("slo", "volume"):
        s, res, sh = _run(corpus, v_star, budget_split=split)
        bases = sh[-1]
        assert len({round(b[0], 3) for b in bases.values()}) > 1, split       # not equal
        assert sum(b[0] for b in bases.values()) <= v_star * (1 + 1e-9)


def test_across_lends_max_min_and_conserves(saturated):
    corpus, v_star = saturated
    s, res, sh = _run(corpus, v_star, budget_split="equal", borrow="across", borrow_floor=20)
    lent_periods = [per for per in sh if any(x[2] > 0 for x in per.values())]
    assert lent_periods, "nobody borrowed"
    for per in lent_periods:
        tot_alloc = sum(x[2] for x in per.values())
        tot_lent = sum(x[1] for x in per.values())
        assert tot_alloc == pytest.approx(tot_lent, abs=0.01)
        for svc, x in per.items():
            assert not (x[1] > 0 and x[2] > 0), svc              # a service lends or borrows, not both
            if x[1] > 0:
                assert x[0] - x[1] >= 20 - 1e-6                    # a lender keeps at least its floor of the share


def test_save_keeps_unspent_share_for_d_periods(saturated):
    corpus, v_star = saturated
    s, res, sh = _run(corpus, v_star, budget_split="equal", borrow="save", borrow_periods=2)
    assert any(x[9] > 0 for per in sh for x in per.values()), "nothing was ever saved"
    for per in sh:
        for svc, x in per.items():
            assert x[5] + x[6] <= math.ceil(x[0] + x[3])            # never beyond its share and its savings
            assert x[9] <= 2 * x[0] + 0.01                          # at most D periods of its share are kept


def test_overdraft_spends_ahead_and_repays_from_the_ordinary_sample(saturated):
    corpus, v_star = saturated
    culprit = corpus.fault.culprit
    s, res, sh = _run(corpus, v_star, budget_split="equal", borrow="overdraft", borrow_periods=2)
    debts = [per[culprit][8] for per in sh]
    assert max(debts) > 0, "the culprit never overdrew"
    assert all(d <= 2 * per[culprit][0] + 1.0 for d, per in zip(debts, sh))         # D periods of its share ahead (+1: a whole span)
    for per in sh:
        x = per[culprit]
        assert x[5] + x[6] <= math.ceil(x[0] + x[3])                               # within its share and its headroom
    # a period that starts in debt plans no more ordinary spans than its share minus the debt and the expected outliers
    for prev, per in zip(sh, sh[1:]):
        if prev[culprit][8] > 0:
            assert per[culprit][4] <= max(0.0, per[culprit][0] - prev[culprit][8]) + 0.01


def test_today_is_unchanged_by_the_new_knobs(saturated):
    corpus, v_star = saturated
    a = replay(corpus, make_budget_arm("chosen-v2"), v_star, 1.25 * v_star, seed=7)
    b = replay(corpus, make_budget_arm("chosen-v2", budget_split="pool", borrow="none", borrow_floor=50, borrow_periods=6),
               v_star, 1.25 * v_star, seed=7)
    assert list(a.kept_idx) == list(b.kept_idx) and a.kept_reason == b.kept_reason
    with pytest.raises(ValueError):
        BudgetConfig(budget_split="equal", unbounded=True)


def test_across_with_overdraft_borrows_and_overdraws(saturated):
    corpus, v_star = saturated
    culprit = corpus.fault.culprit
    s, res, sh = _run(corpus, v_star, budget_split="equal", borrow="across+overdraft", borrow_floor=20, borrow_periods=2)
    assert any(per[culprit][2] > 0 for per in sh), "the culprit never borrowed"
    assert any(per[culprit][8] > 0 for per in sh), "the culprit never overdrew"
    for per in sh:
        x = per[culprit]
        assert x[5] + x[6] <= math.ceil(x[0] - x[1] + x[3])          # within its share, what it borrowed and its overdraft


def test_the_floor_fraction_keeps_every_ordinary_sample(saturated):
    corpus, v_star = saturated
    culprit = corpus.fault.culprit
    with pytest.raises(ValueError):
        BudgetConfig(budget_split="equal", borrow="across", borrow_floor_frac=1.0)
    for rule in ("across+save", "across+overdraft"):
        s0, res0, sh0 = _run(corpus, v_star, budget_split="equal", borrow=rule, borrow_periods=6)
        s, res, sh = _run(corpus, v_star, budget_split="equal", borrow=rule, borrow_floor_frac=0.2, borrow_periods=6)
        for prev, per in zip(sh, sh[1:]):
            for svc, x in per.items():
                assert x[4] >= 0.2 * x[0] - 2e-3, (rule, svc)          # the planned ordinary allowance never below the floor (the record keeps 3 decimals)
                if x[1] > 0:                                             # a lender keeps last period's demand and the floor
                    assert x[0] - x[1] >= prev[svc][7] + 0.2 * x[0] - 2e-3, (rule, svc)
                assert x[5] + x[6] <= math.ceil(x[0] - x[1] + x[3]), (rule, svc)
        hot = lambda shx: [per[culprit][6] for per in shx[1:] if per[culprit][7] > per[culprit][0]]
        h0, h = hot(sh0), hot(sh)
        assert h and h0
        assert sum(h) / len(h) > sum(h0) / len(h0), rule                # the culprit keeps more ordinary spans in its fault


def test_own_outliers_before_lending(saturated):
    corpus, v_star = saturated
    culprit = corpus.fault.culprit
    kw = dict(budget_split="equal", borrow="across+overdraft", borrow_periods=6, borrow_floor_frac=0.1)
    s0, res0, sh0 = _run(corpus, v_star, **kw)
    s1, res1, sh1 = _run(corpus, v_star, lend_outliers_first=True, **kw)
    assert any(x[1] > 0 for per in sh1 for x in per.values()), "nobody lent"
    for per in sh1:
        for svc, x in per.items():
            assert x[5] + x[6] <= math.ceil(x[0] + x[3]), svc          # a lender's outliers may use its whole share, no more
    # the lenders' outliers are never refused for what they lent: they keep at least as many as without the option
    out = lambda res: sum(1 for i, r in zip(res.kept_idx, res.kept_reason) if r == "outlier" and corpus.spans[i].service != culprit)
    assert out(res1) >= out(res0)


def test_the_overdraft_limit_keeps_the_total_room_within_the_cap_headroom(saturated):
    corpus, v_star = saturated
    culprit = corpus.fault.culprit
    with pytest.raises(ValueError):
        BudgetConfig(budget_split="equal", borrow="across+overdraft", overdraft_limit="x")
    s, res, sh = _run(corpus, v_star, budget_split="equal", borrow="across+overdraft", borrow_periods=6, borrow_floor_frac=0.1,
                      overdraft_limit="headroom")
    head = 1.25 * v_star - v_star
    for per in sh[1:]:
        rooms = [x[3] - x[2] for x in per.values()]                      # extra = borrowed + overdraft room (no saving here)
        assert min(rooms) >= -1e-3
        assert sum(rooms) <= head + 1e-2                                 # the record keeps 3 decimals per service
    # a service in its fault still overdraws: the culprit's room exceeds an equal split of the headroom in some period
    assert any(per[culprit][3] - per[culprit][2] > head / len(per) + 1e-6 for per in sh[1:])
