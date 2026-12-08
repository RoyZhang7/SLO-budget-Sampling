"""Bytes accounting (2026-12-07): a corpus with wire sizes, the bytes the replay records per entry, and the per-service budget,
its prices and the cap in bytes (BudgetConfig unit bytes)."""
import math

import pytest

from slo_budget_sim.model import entry_bytes
from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import BudgetConfig, make_budget_arm
from slo_budget_sim.synthetic import build_scenario

RULE = dict(budget_split="volume", borrow="across+overdraft", borrow_periods=4, borrow_floor_frac=0.1, plan_coin="trace_hash",
            records="interior_kept", ckpt_record_cost=0.304)
SRV_B, CLI_B, REC_B, FRAME_B = 500, 200, 150.0, 180


def _corpus(wire):
    corpus, _ = build_scenario("saturated", 1, client_spans=True)
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    if wire:      # a server span leaves alone (its framing in nbytes); the client spans of one caller span share one SDK batch
        for s in corpus.spans:
            if s.kind == "client":
                s.nbytes, s.batch, s.frame = CLI_B, s.parent_idx, FRAME_B
            else:
                s.nbytes = SRV_B
            s.rec_nbytes = REC_B
        corpus.wire_sizes = True
    return corpus, 0.12 * len(corpus.spans) / nper


@pytest.fixture(scope="module")
def pair():
    return _corpus(False), _corpus(True)


def test_config():
    assert BudgetConfig().unit == "span"
    for bad in ({"unit": "x"}, {"unit": "bytes"}, {"unit": "bytes", "budget_split": "volume", "span_bytes": 0.0},
                {"unit": "bytes", "budget_split": "volume", "filter_on": True}, {"unit": "bytes", "budget_split": "volume", "escalation": "deadline"}):
        with pytest.raises(ValueError):
            BudgetConfig(**bad)
    BudgetConfig(unit="bytes", budget_split="volume")


def test_bytes_need_a_corpus_with_wire_sizes(pair):
    (plain, v_star), _ = pair
    with pytest.raises(ValueError):
        replay(plain, make_budget_arm("chosen-v2", unit="bytes", **RULE), v_star * SRV_B, 1.25 * v_star * SRV_B, seed=3)


def test_span_mode_ignores_the_sizes_and_records_each_entrys_bytes(pair):
    (plain, v_star), (wired, _) = pair
    a = replay(plain, make_budget_arm("chosen-v2", **RULE), v_star, 1.25 * v_star, seed=3)
    b = replay(wired, make_budget_arm("chosen-v2", **RULE), v_star, 1.25 * v_star, seed=3)
    assert list(a.kept_idx) == list(b.kept_idx) and a.kept_reason == b.kept_reason and b.unit == "span"
    assert list(a.kept_cost) == list(b.kept_cost)
    assert sum(ps.bytes_post for ps in b.periods) == pytest.approx(float(b.kept_bytes.sum()))
    # every entry at its wire bytes, a batch's framing on its first admitted entry only
    batches = {}
    for idx, reason, nb in zip(b.kept_idx, b.kept_reason, b.kept_bytes):
        s = wired.spans[idx]
        extra = nb - entry_bytes(s, reason)
        if s.batch >= 0:
            batches.setdefault(s.batch, []).append(extra)
        else:
            assert extra == 0
    assert batches and all(sorted(v) == [0] * (len(v) - 1) + [FRAME_B] for v in batches.values())


def test_the_budget_and_the_cap_in_bytes(pair):
    _, (wired, v_star) = pair
    vb, cb = v_star * SRV_B, 1.25 * v_star * SRV_B
    res = replay(wired, make_budget_arm("chosen-v2", unit="bytes", span_bytes=SRV_B, **RULE), vb, cb, seed=3)
    assert res.unit == "bytes" and list(res.kept_cost) == list(res.kept_bytes)
    per = [ps for ps in res.periods if ps.requests > 0][1:-1]
    assert all(ps.cost_post <= cb + 1e-6 for ps in res.periods)
    assert 0.8 * vb < sum(ps.cost_post for ps in per) / len(per) < 1.1 * vb
    # the same mechanism in spans keeps about as many outliers at the same budget (a span is SRV_B bytes)
    spans = replay(wired, make_budget_arm("chosen-v2", **RULE), v_star, 1.25 * v_star, seed=3)
    n_b = sum(1 for r in res.kept_reason if r == "outlier")
    n_s = sum(1 for r in spans.kept_reason if r == "outlier")
    assert n_s > 0 and abs(n_b - n_s) <= 0.15 * n_s
