"""User 2026-11-27, item 3 of the 17:35 block: with the in-service filter on (filter_on), a rise of a service's ordinary plan rate
takes effect one period after it is published; cuts and the outlier allowances apply at once.  The filter polls the published rates
and is at most one table stale, so it then never drops a span the agent keeps.  Also the counter fix: the filter's dropped ordinary
spans count as seen by the service's share (the ordinary rate's denominator)."""
import math

import pytest

from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import BudgetSampler, make_budget_arm
from slo_budget_sim.synthetic import build_scenario

CS = dict(own_measure="within_service", budget_split="volume", borrow="across+overdraft", borrow_periods=2, borrow_floor_frac=0.1,
          plan_coin="trace_hash", table_mode="rate", rate_alpha=0.1, table_smooth=1, records="interior_kept")


class Recorder(BudgetSampler):
    """the published and the effective ordinary rates after every period"""

    def start_run(self, ctx):
        super().start_run(ctx)
        self.rows = []

    def on_period_end(self, period, volume):
        super().on_period_end(period, volume)
        self.rows.append((period, dict(self._plan_pub), dict(self._plan_p)))


@pytest.fixture(scope="module")
def saturated():
    corpus, _ = build_scenario("saturated", 1)
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    return corpus, 0.12 * len(corpus.spans) / nper


def test_a_rise_takes_effect_one_period_late_and_a_cut_at_once(saturated):
    corpus, v = saturated
    s = Recorder(make_budget_arm("chosen-v2", filter_on=True, **CS).cfg, name="x")
    replay(corpus, s, v, 1.25 * v, seed=7)
    rises = cuts = 0
    for k in range(1, len(s.rows)):
        _, pub, eff = s.rows[k]
        _, prev_pub, _ = s.rows[k - 1]
        for svc, p in pub.items():
            if svc not in prev_pub:
                assert eff[svc] == p
            elif p > prev_pub[svc]:                 # a rise: the previous publication stays in force for one period
                assert eff[svc] == prev_pub[svc]
                rises += 1
            else:                                  # a cut or the same: at once
                assert eff[svc] == p
                cuts += p < prev_pub[svc]
    assert rises > 0 and cuts > 0
    # the filter polls the published rates: with its two newest tables (at most one period stale) it always has a rate at least
    # the one the agent decides at
    for k in range(2, len(s.rows)):
        _, _, eff = s.rows[k]
        for svc, e in eff.items():
            have = [r[1].get(svc) for r in s.rows[k - 2:k] if svc in r[1]]
            assert have and max(have) >= e - 1e-12


def test_without_the_filter_the_published_rate_is_the_effective_one(saturated):
    corpus, v = saturated
    s = Recorder(make_budget_arm("chosen-v2", **CS).cfg, name="x")
    replay(corpus, s, v, 1.25 * v, seed=7)
    assert all(pub == eff for _, pub, eff in s.rows)
    # the pool arm (today's rule) publishes the same way
    s2 = Recorder(make_budget_arm("chosen-v2", own_measure="within_service").cfg, name="y")
    replay(corpus, s2, v, 1.25 * v, seed=7)
    assert all(pub == eff for _, pub, eff in s2.rows) and s2.rows[-1][1]


def test_the_filters_dropped_ordinary_spans_count_as_seen_by_the_share(saturated):
    corpus, v = saturated
    s = make_budget_arm("chosen-v2", **CS)
    s.start_run(__import__("slo_budget_sim.sampler", fromlist=["RunContext"]).RunContext(corpus, v, 1.25 * v, None, 1))
    s._sh_seen_ord.clear()
    s.on_count_record("socialgraph", "node-2", 40)
    assert s._sh_seen_ord["socialgraph"] == 40 and s._spans_svc["socialgraph"] == 40
    sp = next(x for x in corpus.spans if x.service == "socialgraph" and x.parent_idx >= 0)
    sp.dropped_before = 7
    from slo_budget_sim.sampler import RequestState
    req = RequestState(sp.trace_id, sp.route, sp.req_class)
    s.on_root_start(corpus.spans[corpus.roots[0]], req, 0.0)
    before = s._sh_seen_ord["socialgraph"]
    s.on_end(sp, req, sp.start + sp.duration)
    sp.dropped_before = 0
    assert s._sh_seen_ord["socialgraph"] >= before + 7
