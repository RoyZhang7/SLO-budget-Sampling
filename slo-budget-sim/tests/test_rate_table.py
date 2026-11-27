"""Item 3 (2026-11-26): the threshold table indexed by arrival rate."""
import math

import pytest

from slo_budget_sim.sampler import BudgetConfig
from slo_budget_sim.ttable import Calibrator
from tests.conftest import chain_corpus


def _period(cal, corpus, rate, frozen=frozenset()):
    for sp in corpus.spans:
        cal.observe(sp, 1.0)
    cal.end_period(set(frozen), {s: rate for s in ("a", "b", "c")})
    return cal.b[("r", "*", "b")], cal.O.get(("r", "*", "b"))


def test_each_rate_has_its_entry_and_a_return_finds_the_old_one():
    slow = chain_corpus([6.0, 2.0, 1.0], n_traces=60)        # b's own time 1 ms at the normal rate
    busy = chain_corpus([6.0, 4.0, 1.0], n_traces=60)        # 3 ms at three times the rate
    cal = Calibrator(slow.graph, slow.routes_slo, q=0.95, window=1, use_class=False, rate_index=True, rate_alpha=0.1)
    o_slow = [_period(cal, slow, 100.0)[1] for _ in range(4)][-1]
    assert o_slow == pytest.approx(0.001, rel=1e-6)
    o_busy = _period(cal, busy, 300.0)[1]                      # a new bucket: its first estimate sets the entry
    assert o_busy == pytest.approx(0.003, rel=1e-6)
    assert len({k[3] for k in cal.rate_tab}) == 2
    o_back = _period(cal, slow, 100.0)[1]                      # back at the normal rate: its entry, untouched by the burst
    assert o_back == pytest.approx(0.001, rel=1e-6)


def test_the_entry_moves_slowly_and_not_while_frozen():
    a = chain_corpus([6.0, 2.0, 1.0], n_traces=60)
    drift = chain_corpus([6.0, 4.0, 1.0], n_traces=60)
    cal = Calibrator(a.graph, a.routes_slo, q=0.95, window=1, use_class=False, rate_index=True, rate_alpha=0.1)
    for _ in range(3):
        _period(cal, a, 100.0)
    o1 = _period(cal, drift, 100.0)[1]                          # same rate: 10 % of the way to 3 ms
    assert o1 == pytest.approx(0.001 + 0.1 * 0.002, rel=1e-6)
    held = [_period(cal, drift, 100.0, {"b"})[1] for _ in range(3)]
    assert all(x == o1 for x in held)                            # frozen: the entry is not written


def test_config():
    assert BudgetConfig().table_mode == "window"
    for bad in ({"table_mode": "x"}, {"rate_alpha": 0.0}, {"rate_ratio": 1.0}):
        with pytest.raises(ValueError):
            BudgetConfig(**bad)
