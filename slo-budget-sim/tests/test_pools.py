"""Step 4 of 2026-12-07: the record-v6 mechanism (pools per service per node, credit in bytes, the fixed order, notices only for
errors and outliers, a ledger per agent, the cap with two limits)."""
import math

import pytest

from slo_budget_sim.pools import PoolConfig, PoolSampler
from slo_budget_sim.replay import replay
from slo_budget_sim.sampler import BudgetConfig, make_budget_arm
from slo_budget_sim.synthetic import build_scenario

RULE = dict(budget_split="volume", borrow="across+overdraft", borrow_periods=4, borrow_floor_frac=0.1, plan_coin="trace_hash",
            records="interior_kept", ckpt_record_cost=0.304, unit="bytes", span_bytes=500.0)


@pytest.fixture(scope="module")
def wired():
    corpus, _ = build_scenario("saturated", 1, client_spans=True)
    for s in corpus.spans:
        if s.kind == "client":
            s.nbytes, s.batch, s.frame = 200, s.parent_idx, 180
        else:
            s.nbytes = 500
        s.rec_nbytes = 150.0
    corpus.wire_sizes = True
    nper = max(1, int(math.ceil((max(s.start + s.duration for s in corpus.spans) - corpus.t0) / corpus.period)))
    return corpus, 0.12 * len(corpus.spans) / nper * 500


def _run(corpus, budget, **sw):
    cfg = make_budget_arm("chosen-v2", **RULE).cfg
    s = PoolSampler(cfg, PoolConfig(**sw))
    return s, replay(corpus, s, budget, 1.25 * budget, seed=3)


def test_config():
    with pytest.raises(ValueError):
        PoolConfig(held_start="x")
    with pytest.raises(ValueError):
        PoolSampler(BudgetConfig(budget_split="volume"), PoolConfig())


@pytest.mark.parametrize("sw", [{}, {"node_borrow": True, "held_start": "period", "notice_root": "record", "ledger_limit": 1.0},
                                {"records_from": "ancestors", "notice_route": "direct"}])
def test_the_cap_has_two_limits_and_the_ledger_books_notice_items(wired, sw):
    corpus, budget = wired
    s, res = _run(corpus, budget, **sw)
    reasons = set(res.kept_reason)
    assert "outlier" in reasons and "plan" in reasons and "minimum" in reasons
    assert all(ps.cost_post <= 1.25 * budget + 1e-6 for ps in res.periods)
    # ordinary entries never pass the budget: the running total when each was admitted stays within it
    by_per = {}
    for per, r, c in zip(res.kept_period, res.kept_reason, res.kept_cost):
        tot = by_per.get(per, 0.0) + c
        by_per[per] = tot
        if r == "plan":
            assert tot <= budget + 1e-6
    notice_bytes = sum(c for r, c in zip(res.kept_reason, res.kept_cost) if r in ("root", "root_record", "ckpt_record", "parent_record"))
    booked = sum(s._ledger_tot.values())
    assert booked >= notice_bytes - 1e-6 and booked > 0      # cap drops after booking make the ledger the larger
    assert s._msgs["kept_outliers"] > 0 and s._msgs["messages"] > 0


@pytest.mark.parametrize("sw", [{"cross": "ask"}, {"cross": "ask", "cross_net_ledger": True, "msg_delay": 0.2},
                                {"cross": "ask", "cross_bill": True}])
def test_credit_crosses_nodes_without_being_created(wired, sw):
    corpus, budget = wired
    budget = budget / 4                              # a tight budget: the cut binds and nodes run short
    s, res = _run(corpus, budget, node_borrow=True, held_start="period", notice_root="record", **sw)   # the step-4b setting
    tot = s._cross_tot
    assert tot["asks"] > 0 and tot["messages"] >= tot["asks"]
    assert tot["moved"] >= 0 and all(ps.cost_post <= 1.25 * budget + 1e-6 for ps in res.periods)
    if sw.get("cross_bill"):
        assert tot["billed"] >= tot["paid"] >= 0 and tot["written_off"] >= 0
    with pytest.raises(ValueError):
        PoolConfig(cross_bill=True)


def _whole_share(corpus, res):
    """the share of ordinary-sample server spans whose request has every server span kept in full"""
    full = {i for i, r in zip(res.kept_idx, res.kept_reason) if r not in ("root_record", "ckpt_record", "parent_record")}
    srv = {}
    for s in corpus.spans:
        if s.kind != "client":
            srv.setdefault(s.trace_id, []).append(s.idx)
    whole = {tr for tr, ix in srv.items() if all(i in full for i in ix)}
    plan = [i for i, r in zip(res.kept_idx, res.kept_reason) if r == "plan" and corpus.spans[i].kind != "client"]
    return sum(corpus.spans[i].trace_id in whole for i in plan) / max(1, len(plan))


def test_one_ordinary_fraction_per_agent_or_for_all_pools(wired):
    corpus, budget = wired
    base = dict(node_borrow=True, held_start="period", notice_root="record", records_from="ancestors", cross="ask", cut_earn=True)
    s0, r0 = _run(corpus, budget, **base)
    s1, r1 = _run(corpus, budget, ord_fraction="agent", **base)
    s2, r2 = _run(corpus, budget, ord_fraction="common", **base)
    host = {s.idx: s.host for s in corpus.spans}
    # F1: every ordinary keep of an agent in a period is at most the agent's fraction, and some are at it
    hit = 0
    for i, r, p, per in zip(r1.kept_idx, r1.kept_reason, r1.kept_p, r1.kept_period):
        if r == "plan":
            fa = s1.history[per]["f_agent"][host[i]]
            assert p <= fa + 1e-12
            hit += abs(p - fa) < 1e-12
    assert hit > 0
    # F2: one fraction for all pools in a period, set from the last period's numbers
    for per in range(1, len(s2.history)):
        ps = {p for p, r, k in zip(r2.kept_p, r2.kept_reason, r2.kept_period) if r == "plan" and k == per}
        assert len(ps) <= 1 and all(abs(p - s2.history[per]["f_common"]) < 1e-12 for p in ps)
    assert s2._cross_tot["asks"] > s0._cross_tot["asks"]           # F2: a pool short of credit for its ordinary sample asks
    assert 0.0 <= _whole_share(corpus, r1) <= 1.0 and 0.0 <= _whole_share(corpus, r2) <= 1.0
    for res in (r1, r2):
        assert all(ps.cost_post <= 1.25 * budget + 1e-6 for ps in res.periods)
    with pytest.raises(ValueError):
        PoolConfig(ord_fraction="x")


def test_the_waiting_time_doubles_after_an_ask_not_met_in_full(wired):
    corpus, budget = wired
    budget = budget / 4
    sw = dict(node_borrow=True, held_start="period", notice_root="record", cross="ask")
    s0, _ = _run(corpus, budget, **sw)
    s1, _ = _run(corpus, budget, ask_backoff=True, **sw)
    assert sum(h["doublings"] for h in s1.history) > 0
    assert max(h["wait_max_s"] for h in s1.history) >= 4 * s1._wait
    assert all(h["doublings"] == 0 and h["wait_max_s"] == s0._wait for h in s0.history)
    assert 0 < s1._cross_tot["asks"] < s0._cross_tot["asks"]
    assert not s1._ask_open or all(o[3] > 0 for o in s1._ask_open.values())
    with pytest.raises(ValueError):
        PoolConfig(ask_backoff=True)


def test_client_spans_of_normal_requests_and_credit_by_bytes(wired):
    from slo_budget_sim.sampler import coin_u
    corpus, budget = wired
    base = dict(node_borrow=True, held_start="period", notice_root="record", records_from="ancestors", cross="ask", cut_earn=True)
    s0, r0 = _run(corpus, budget, **base)
    kind = {s.idx: s.kind for s in corpus.spans}
    tid = {s.idx: s.trace_id for s in corpus.spans}
    # N1: no client span in the ordinary sample; the histograms ride on the fixed credit and are emitted each period
    s1, r1 = _run(corpus, budget, client_normal="none", **base)
    assert not any(kind[i] == "client" and r not in ("parent_record",) for i, r in zip(r1.kept_idx, r1.kept_reason))
    n_ops = sum(len(v) for v in s1._ops_pool.values()) + len(s1.pools)      # client calls and server operations
    assert n_ops > len(s1.pools) and abs(s1._fixed_total - s0._fixed_total - 210.0 * n_ops) < 1e-6
    assert all(0 < h["hist_bytes"] <= 210.0 * n_ops for h in s1.history[:-1])
    # N2: client spans of normal requests only as records, for a tenth of the caller's ordinary-sample requests
    s2, r2 = _run(corpus, budget, client_normal="records", **base)
    recs = [(i, p) for i, r, p in zip(r2.kept_idx, r2.kept_reason, r2.kept_p) if r == "client_record"]
    assert recs and all(kind[i] == "client" and coin_u(tid[i]) < p for i, p in recs)
    assert not any(kind[i] == "client" and r == "plan" for i, r in zip(r2.kept_idx, r2.kept_reason))
    assert sum(h["client_record_bytes"] for h in s2.history) > 0
    # N3: earned by bytes, a caller's fraction comes close to a leaf's
    s3, _ = _run(corpus, budget, earn="bytes", **base)

    def spread(s):
        fs = [p.f for p in s.pools.values() if (p.ord_seen_exp or 0) > 0]
        return min(fs) / max(fs)
    assert spread(s3) > spread(s0)
    with pytest.raises(ValueError):
        PoolConfig(client_normal="x")


def test_capped_backoff_and_the_agent_wide_pool_limit(wired):
    corpus, budget = wired
    sw = dict(node_borrow=True, held_start="period", notice_root="record", cross="ask")
    s1, _ = _run(corpus, budget / 4, ask_backoff=True, backoff_cap="period", **sw)
    assert sum(h["doublings"] for h in s1.history) > 0
    assert all(h["wait_max_s"] <= s1._P + 1e-9 for h in s1.history)
    with pytest.raises(ValueError):
        PoolConfig(cross="ask", backoff_cap="period")
    # agent_limit: earnings above one pool's limit go to its siblings, the lowest held against its limit first
    s2, _ = _run(corpus, budget, ord_fraction="agent", agent_limit=True, **sw)
    from slo_budget_sim.pools import _Pool
    host = next(h for h, ps in s2._npools.items() if len(ps) >= 2)
    extra = _Pool("extra", host, 500.0, s2._npools[host][0].share, 1.0, True)        # a third service on the node
    s2.pools[("extra", host)] = extra
    s2._npools[host].append(extra)
    a, b, c = s2._npools[host][:2] + [extra]
    for q in s2._npools[host]:
        q.credit = q.limit
    a.credit, b.credit = 0.5 * a.limit, 0.0
    d0, room = s2._discard_p, (a.limit - a.credit) + (b.limit - b.credit)
    s2._credit_in(c, room + 10.0)
    assert abs(a.credit - a.limit) < 1e-6 and abs(b.credit - b.limit) < 1e-6 and abs(s2._discard_p - d0 - 10.0) < 1e-6
    b.credit = 0.0
    s2._credit_in(c, 0.25 * b.limit)                 # the emptiest sibling first
    assert abs(b.credit - 0.25 * b.limit) < 1e-6
    assert all("clipped" in h for h in s2.history)


def test_held_credit_and_the_asking_variants(wired):
    """step 4h: the limit in periods of earnings; the lease (A2); the collector's named transfers (A3) and the collector lost (A4)"""
    corpus, budget = wired
    sw = dict(node_borrow=True, held_start="period", notice_root="record", ord_fraction="agent", agent_limit=True)
    s0, _ = _run(corpus, budget / 4, held_periods=0.25, cross="ask", **sw)
    assert all(abs(p.limit - max(p.fixed, 0.25 * p.share)) < 1e-6 for p in s0.pools.values())
    assert s0._kind_tot["ask"] > 0 and s0._kind_tot["report_poll"] == 2 * len(s0.hosts_all) * len(s0.history)   # every rule
    # A2: one ask to each other agent per lease or renewal, credit in batches, no empty answers
    s2, _ = _run(corpus, budget / 4, cross="lease", **sw)
    asks = s2._kind_tot["ask"] + s2._kind_p["ask"]
    assert s2._lease_n["asks"] > 0 and asks == (len(s2.hosts_all) - 1) * (s2._lease_n["asks"] + s2._lease_n["renewals"])
    assert s2._kind_tot["transfer"] > 0 and s2._kind_tot["empty_answer"] == 0
    assert all(h["unused_received"] <= sum(h["received_by_host"].values()) + 1e-6 for h in s2.history)
    assert all(h["unused_held"] <= sum(h["received_by_host"].values()) + 1e-6 for h in s2.history)
    h0 = s2.hosts_all[0]                             # a lease still running when the events run out is not renewed, even in overdraft
    s2._npools[h0][0].credit = -1e12
    s2._lease[h0] = s2._t + 1.0
    s2._push(s2._t + 1.0, "lease_end", (h0,))
    s2.finish()
    assert h0 not in s2._lease
    # A3: a report and a poll per agent and period; named transfers reach agents, which then stop today's asks
    s3, _ = _run(corpus, budget / 4, cross="named", **sw)
    assert s3._kind_tot["report_poll"] == 2 * len(s3.hosts_all) * len(s3.history)
    assert s3._named_seen and s3._kind_tot["transfer"] > 0 and not any(h["fallback"] for h in s3.history)
    # A4: the collector unreachable from the start of period 3: the last answer is kept one period, then today's rule
    s4, _ = _run(corpus, budget / 4, cross="named", collector_down_at=corpus.t0 + 3 * s3._P, **sw)
    fb = [h["fallback"] for h in s4.history]
    assert fb[:3] == [False] * 3 and all(fb[3:])
    assert all(h["named_transfers"] == 0 for h in s4.history[4:])
    with pytest.raises(ValueError):
        PoolConfig(cross="lease", cross_bill=True)
    with pytest.raises(ValueError):
        PoolConfig(held_periods=0.0)


def test_received_credit_repays_overdrafts_in_creation_order_or_in_proportion(wired):
    """step 4i: creation order repays each overdrawn pool in turn; proportional repays all of them at once, each by its share"""
    corpus, budget = wired
    s, _ = _run(corpus, budget / 4, node_borrow=True, held_start="period", notice_root="record", cross="ask", repay="proportional")
    host = next(h for h, ps in s._npools.items() if len(ps) >= 2)
    a, b = s._npools[host][:2]                       # a was created before b
    for repay, want_a, want_b in (("creation", -100.0, -100.0), ("proportional", -150.0, -50.0)):
        s.pcfg.repay = repay
        for q in s._npools[host]:
            q.credit = 0.0
        a.credit, b.credit = -300.0, -100.0
        s._receive(host, (a.svc, a.host), 200.0)
        assert abs(a.credit - want_a) < 1e-9 and abs(b.credit - want_b) < 1e-9
    a.credit, b.credit = -300.0, -100.0              # more than the overdrafts: the rest to the asking pool
    s._receive(host, (b.svc, b.host), 500.0)
    assert abs(a.credit) < 1e-9 and abs(b.credit - 100.0) < 1e-9
    with pytest.raises(ValueError):
        PoolConfig(repay="x")


def test_notice_items_are_paid_before_new_outliers(wired):
    """step 4j: notice_first keeps each pool's notice reserve (last period's notice spending, less this period's) from new outliers,
    its own and the reserves of the node's pools that lend to it; notice items and errors still pay down to the floor; today keeps none"""
    corpus, budget = wired
    sw = dict(node_borrow=True, held_start="period", notice_root="record", ord_fraction="agent", agent_limit=True, cross="ask")
    s, _ = _run(corpus, budget / 4, fixed_order="notice_first", **sw)
    host = next(h for h, ps in s._npools.items() if len(ps) >= 2)
    a, b = s._npools[host][:2]
    for q in s._npools[host]:
        q.credit, q.need, q.need_notice = 0.0, 0.0, 0.0
    s._need_notice_cur = {}
    a.credit, a.need_notice = 500.0, 300.0
    b.credit, b.need_notice = 400.0, 100.0
    today = a.credit + s.pcfg.overdraft_shares * a.share + b.credit
    assert abs(s._avail(a) - today) < 1e-6 and abs(s._avail(a, keep=True) - (today - 300.0 - 100.0)) < 1e-6
    s._need_notice_cur[(a.svc, a.host)] = 250.0       # notice items paid this period shrink the reserve
    assert abs(s._notice_reserve(a) - 50.0) < 1e-9
    s._need_notice_cur = {}
    price = s._avail(a, keep=True) + 1.0              # a new outlier past the reserves is refused; a notice item is paid
    assert not s._pay_fixed_order(a, price, keep=True) and abs(a.credit - 500.0) < 1e-9 and abs(b.credit - 400.0) < 1e-9
    assert s._pay_fixed_order(a, price, keep=False)
    s.pcfg.fixed_order = "today"
    assert s._notice_reserve(a) == 0.0 and s._avail(a, keep=True) == s._avail(a)
    with pytest.raises(ValueError):
        PoolConfig(fixed_order="x")


def test_notice_items_never_refused_for_credit(wired):
    """2026-12-15: notice_credit always pays a notice item the fixed order cannot pay, below the pool's overdraft limit, and counts the
    bytes beyond the limit; limit (today) refuses it and books the shortfall"""
    corpus, budget = wired
    sw = dict(node_borrow=True, held_start="period", notice_root="record", ord_fraction="agent", agent_limit=True, cross="ask")
    sp = None
    for mode in ("limit", "always"):
        s, _ = _run(corpus, budget / 4, notice_credit=mode, **sw)
        if sp is None:                                    # a server span whose pool has a share (an overdraft limit above zero)
            sp = next(x for x in corpus.spans if x.kind != "client" and s._poolof(x).share > 0)
        p = s._poolof(sp)
        for q in s._npools[p.host]:
            q.credit, q.need, q.need_notice = 0.0, 0.0, 0.0
        lim = s.pcfg.overdraft_shares * p.share
        p.credit = -lim                                   # at the overdraft floor, nothing to borrow on the node
        price = s._cost(sp, "root_record")
        s._short_p, s._beyond_p = {}, 0.0
        ok = s._notice_item(sp, "root_record", sp.service)
        assert price > 0 and lim > 0
        if mode == "limit":
            assert not ok and abs(p.credit + lim) < 1e-9 and abs(s._short_p.get(p.host, 0.0) - price) < 1e-9
        else:
            assert ok and abs(p.credit + lim + price) < 1e-9 and abs(s._beyond_p - price) < 1e-9 and not s._short_p
    s, _ = _run(corpus, budget / 4, notice_credit="extra", **sw)     # extra: at most one more share below the limit, then refused
    p = s._poolof(sp)
    for q in s._npools[p.host]:
        q.credit, q.need, q.need_notice = 0.0, 0.0, 0.0
    lim, price = s.pcfg.overdraft_shares * p.share, s._cost(sp, "root_record")
    assert price <= p.share
    p.credit = -lim
    s._short_p, s._beyond_p = {}, 0.0
    assert s._notice_item(sp, "root_record", sp.service) and abs(p.credit + lim + price) < 1e-9 and abs(s._beyond_p - price) < 1e-9
    p.credit = -lim - p.share                         # already a full share below the limit: refused
    s._short_p = {}
    assert not s._notice_item(sp, "root_record", sp.service) and abs(p.credit + lim + p.share) < 1e-9 and s._short_p
    with pytest.raises(ValueError):
        PoolConfig(notice_credit="x")
    with pytest.raises(ValueError):
        PoolConfig(notice_extra_shares=-1.0)


def test_lease_topup_and_the_return_of_unused_credit(wired):
    """step 4k: A5 sends one more ask of today's kind when the agent enters its overdraft, at most once per quarter period; the
    return sends credit the borrower received and did not use back to its lenders at the period's end, in proportion to each"""
    corpus, budget = wired
    sw = dict(node_borrow=True, held_start="period", notice_root="record", ord_fraction="agent", agent_limit=True)
    s2, _ = _run(corpus, budget / 4, cross="lease", **sw)
    s5, _ = _run(corpus, budget / 4, cross="lease", lease_topup=True, **sw)
    top = sum(h["topups"] for h in s5.history)
    assert top > 0 and sum(h["topups"] for h in s2.history) == 0
    asks = s5._kind_tot["ask"] + s5._kind_p["ask"]
    assert asks == (len(s5.hosts_all) - 1) * (s5._lease_n["asks"] + s5._lease_n["renewals"] + top)
    host = next(h for h, ps in s5._npools.items() if len(ps) >= 2)
    a = max(s5._npools[host], key=lambda q: q.share)  # a pool with room for an overdraft
    assert a.share > 1.0
    n0 = s5._topups_p
    s5._topup_last = {}
    for k, dt in enumerate((0.0, s5._P / 8, s5._P / 4 + 1e-6)):      # enters its overdraft three times: the second is too soon
        for q in s5._npools[host]:
            q.credit = 0.0
        s5._t = 1000.0 + dt
        assert s5._pay_fixed_order(a, 1.0)
        assert s5._topups_p == n0 + (1 if k < 2 else 2)
    sr, _ = _run(corpus, budget / 4, cross="lease", return_unused=True, **sw)
    assert sum(h["returned"] for h in sr.history) > 0 and sr._kind_tot["return"] + sr._kind_p["return"] > 0
    assert len(sr.hosts_all) >= 3
    b, l1, l2 = sr.hosts_all[0], sr.hosts_all[1], sr.hosts_all[2]
    for q in sr.pools.values():
        q.credit = 0.0
    sr._recv_h = {b: 300.0}
    sr._sent_pair_p = {(l1, b): 200.0, (l2, b): 100.0}
    sr._npools[b][0].credit = 150.0
    sr._returned_p = 0.0
    sr._return_unused({b: 150.0}, 0.0)                # holds 150 of the 300 received: returns 150, 100 and 50
    assert abs(sr._returned_p - 150.0) < 1e-9 and abs(sr._npools[b][0].credit) < 1e-9
    sent = sorted(d[1] for _, _, kind, d in sr._events if kind == "ret" and d[0] in (l1, l2))[-2:]
    assert abs(sent[0] - 50.0) < 1e-9 and abs(sent[1] - 100.0) < 1e-9
    with pytest.raises(ValueError):
        PoolConfig(lease_topup=True)
