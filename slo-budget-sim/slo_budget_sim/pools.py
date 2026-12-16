"""Step 4 of 2026-12-07: the mechanism of budget design record v6 with amendment 1, without credit crossing nodes.

Budget in bytes per period (V* in bytes), every price in bytes (a wire-size corpus).  A pool is one service on one node.

  earning    credit is earned per arrival (V1): every server span that arrives at a pool earns it the period's value,
             (budget - the fixed credits of all pools - all credit issued so far in excess of the budget) / the arrivals of the
             previous period; a pool holds at most one period of its earnings (its share), and at least its fixed credit
  fixed      each pool's fixed credit per period is the size of one of its normal spans; it pays for the guaranteed minimum (the
             first normal span that ends at the pool in the period, kept alone, no notice)
  order      at span end: errors, roots of requests that violate their SLO (entry service), outliers by the pool's cut, what is
             kept because of another service's notice, then the ordinary sample; the first four may spend the pool's credit down
             to its overdraft limit (overdraft_shares x its share); the ordinary sample spends only credit above zero, at the
             fraction set at the period's start, lowered at once when the fixed order spent more than expected
  cut        per pool: the violation degree of the k-th largest outlier of the last period, k = how many outliers the credit
             available now pays for (credit, overdraft room, and the node's lendable credit with node_borrow); errors skip it
  notices    only for kept errors and outliers: the entry service's agent keeps the request's root (switch notice_root: full
             span, or record with the route), the agents send the request's records (records_from: every dropped span with
             children, or only the kept spans' ancestors) and the caller's agent sends the caller's span as a record; each
             emitter pays from its own pool and books the bytes on its ledger against the triggering service (the service of
             the request's first kept error or outlier); a ledger limit (shares of the triggering service per agent and period)
             refuses notice items beyond it; nothing is settled.  notice_route broadcast: every agent hears; direct: the notice
             goes to the agent holding the caller's span and is passed up the path (messages counted per kept outlier)
  held       held_start none: the ordinary sample spends the credit held (pools start a fault empty); period: the ordinary sample
             spends at the rate credit is earned after refilling the pool to its limit (pools start a fault full)
  borrowing  node_borrow: a pool short of credit for the fixed order draws on the other pools of its node (what each holds above
             its last period's error and outlier spending), before its own overdraft; no credit crosses nodes
  crossing   (step 4b) cross ask: when every pool of an agent is used up (its own credit and its node's lendable credit cannot
             pay a fixed-order item), the agent asks every other agent for credit, at most once per waiting time (wait_s, default
             the round trip 2 x msg_delay); the request carries what the node is short (the item, plus its overdraft in use); each
             lender, when the request arrives (msg_delay later), gives its part (the request / the number of lenders) of what it
             holds above its last period's spending on errors, outliers and other services' notices (the fixed credit is never in
             the pools' credit), subtracts it and sends it; it arrives msg_delay later and repays the asking node's overdrafts
             first, the rest to the pool that asked.  cross_net_ledger (X2): the amount lent is reduced by what the asking agent's
             services owe the lender on its ledger for the period.  cross_bill (X3): at each period's end every agent bills the
             agents whose services triggered its roots and records; a bill is paid from the payer's credit above zero, the rest
             is written off
  fraction   (step 4d) ord_fraction pool: each pool's own ordinary fraction (above); agent (F1): one fraction per agent, its
             pools' ordinary targets over their expected ordinary bytes, lowered at once when the agent's fixed order spent more
             than expected; common (F2): one fraction for all pools, set by the collector each period and delivered on the poll,
             (budget - the fixed credits - last period's spending on errors, outliers, SLO roots and notice items) / the bytes of
             normal server spans seen last period (f2_den all: with the client spans the ordinary sample keeps with them), not
             lowered within the period.  Under agent and common an ordinary span pays from its pool's credit above zero, then
             from what the node's other pools may lend (node_borrow); under common a pool still short asks the other agents
             (cross ask) and the span is not kept
  back-off   (step 4d) ask_backoff: an agent's waiting time between asks doubles when an ask is answered (all answers in) with
             less than it asked, and goes back to wait_s when an ask is met in full; (step 4f) backoff_cap period: it is at most one
             period, and goes back to wait_s at each period's start
  agent      (step 4f) agent_limit: the pool limit applies to the agent's total credit: what a pool earns above its own limit goes to
             the agent's other pools below theirs (the lowest held against its limit first), and is discarded only when every pool
             of the agent is at its limit (the agent holds one period of its earnings); credit above a pool's new limit at a
             period's end moves the same way.  history: discarded (earnings above the limit), clipped (credit above a pool's new
             limit at the period's end, after any move)
  client     (step 4e) client_normal full: the client spans of normal requests go through the ordinary sample like server spans
             (steps 4-4d); none (N1, record 8.4 form 1): they are not kept; each pool's fixed credit carries one histogram per
             operation of hist_bytes (record 8.3, 27 on Social Network): its own server operation, and each call from its service
             on its node to one callee service; a histogram is emitted each period its operation is seen (history hist_bytes); records (N2, form 2): they are kept as records for client_record_rate of the
             requests in the caller's ordinary sample (trace hash under that share of the caller's fraction), paid as the
             ordinary sample is.  The caller's span of a kept outlier is a record on notice in every form
  earning    (step 4e) earn arrival: V1 above; bytes (N3): every span, server or client, earns its pool value x its size (its entry
             as kept in full) when it ends, value = (budget - fixed credits - running excess) / the bytes of all spans counted in
             the last period; a pool's share is that value x its bytes of the last period
  held       (step 4h) held_periods: a pool's limit is its share x held_periods (at least its fixed credit); pools start a fault at
             that limit under held_start period
  asking     (step 4h) cross lease (A2): no amount asked; an agent that becomes short (the signal that sends today's ask) with no
             lease running sends each other agent one ask; each lender, when the ask arrives, sends lease_batches times over one
             period (the first at once) what it holds above its recent need (as today's lender), split between the leases it
             serves at that moment; nothing when it holds nothing above it; at the lease's end the agent renews it (one ask to each
             other agent) if it was short in the lease's last batch interval or holds an overdraft, and sends nothing otherwise.
             cross named (A3): each agent's period-end report carries what it was short (fixed-order bytes refused for credit,
             plus its overdraft in use) and what it had spare (credit above its recent need, plus credit discarded or clipped at its
             pool limits); the collector answers the next poll with transfers: the total min(shortfall, spare), each lender in
             proportion to its spare, each borrower to its shortfall (an agent short is no lender); each named transfer is one
             direct message, sent when the answer arrives, of at most what the lender holds above its recent need then; an agent
             asks by today's rule until its first named transfer arrives.  collector_down_at (A4): from this time no report or
             poll reaches the collector; the agents keep the last answer for named_keep_periods periods, then use today's rule.
             Received credit repays the node's overdrafts first (creation order; step 4i repay proportional: all of them at once,
             each in proportion to its overdraft), the rest goes to the asking pool (today's
             rule) or to the node's pool that was last short (lease, named).  Counters by kind: ask, transfer (carries credit),
             empty_answer (today's lender with nothing above its need), report_poll (the period report and poll every rule sends,
             2 per agent and period; A3 adds its fields to them).  No lease is renewed once the events have run out (finish)
  top-up     (step 4k) lease_topup (A5): as the lease, plus one ask of today's kind when the agent enters its overdraft (one of its
             pools goes below zero while none was), for the overdraft its node then uses, at most once per quarter period
  return     (step 4k) return_unused: at the period's end each agent returns the credit received from other agents in the period and
             not used (at most what it holds above zero) to its lenders, in proportion to what each sent; one 'return' message each
  order      (step 4j) fixed_order notice_first: items 4 and 5 swapped, what is kept on another service's notice is paid before new
             outliers: each pool keeps a reserve for its notice items (last period's notice spending, less this period's so far); a
             new outlier (not an error), and the cut, use only the credit above the reserves of its pool and of the node's pools
             that lend to it.  (2026-12-15) notice_credit always: a notice item (root, record, checkpoint record) the fixed order
             cannot pay is paid anyway, below the pool's overdraft limit if need be; the pool repays it from later credit, the cap
             still applies, and the bytes beyond the limit are counted per period (history notice_beyond_limit); extra: the same,
             but at most notice_extra_shares of the pool's share below the overdraft limit
The collector's cap has two limits (cap_tier): the ordinary sample up to the budget, everything else up to the cap."""
from __future__ import annotations

import heapq
import math
from dataclasses import dataclass

from .model import entry_bytes
from .sampler import BudgetConfig, BudgetSampler, RequestState, RunContext, coin_u

NOTICE_REASONS = ("root", "root_record", "ckpt_record", "parent_record")


@dataclass
class PoolConfig:
    node_borrow: bool = False
    held_start: str = "none"           # none | period
    notice_root: str = "full"          # full | record
    ledger_limit: float = math.inf     # in shares of the triggering service, per (agent, triggering service, period)
    records_from: str = "interior"     # interior | ancestors
    notice_route: str = "broadcast"    # broadcast | direct
    overdraft_shares: float = 1.0
    hold_s: float = 2.0                # agents hold dropped roots and checkpoints this long for a notice
    rec_framing: float = 4.6           # a record's share of its agent's record batch (bytes)
    route_id_bytes: int = 23           # a root kept as a record carries the route as a numeric id (kv slobudget.route, int)
    ewma: float = 0.5
    cut_earn: bool = False             # the cut's k also counts what the pool expects to earn in the rest of the period
    cross: str = "none"                # none | ask
    cross_net_ledger: bool = False     # X2
    cross_bill: bool = False           # X3
    msg_delay: float = 0.010           # one way, seconds
    wait_s: float | None = None        # the waiting time between asks (None: 2 x msg_delay)
    ask_backoff: bool = False          # the waiting time doubles after an ask answered with less than asked, resets after one met in full
    backoff_cap: str = "none"          # none | period: the doubled waiting time is at most one period and resets at each period's start
    agent_limit: bool = False          # the pool limit applies to the agent's total credit (earnings above one pool's limit go to its siblings)
    ord_fraction: str = "pool"         # pool | agent (F1) | common (F2)
    f2_den: str = "server"             # F2's denominator: normal server spans | all (with the client spans kept with them)
    client_normal: str = "full"        # full | none (N1, with histograms) | records (N2)
    client_record_rate: float = 0.1    # N2: the share of the caller's ordinary-sample requests whose client spans are kept as records
    hist_bytes: float = 210.0          # N1: one histogram per operation per node per period
    earn: str = "arrival"              # arrival (V1) | bytes (N3)
    held_periods: float = 1.0          # (step 4h) a pool's limit in periods of its earnings
    lease_batches: int = 4             # (step 4h) cross lease: the batches a lender sends over one period
    collector_down_at: float = math.inf    # (step 4h) cross named (A4): from this time the collector is unreachable
    named_keep_periods: int = 1        # (step 4h) cross named: periods the agents keep the last answer when the collector is unreachable
    repay: str = "creation"            # (step 4i) received credit repays the node's overdrafts: creation (pool order) | proportional
    fixed_order: str = "today"         # (step 4j) today | notice_first: notice items are paid before new outliers (a reserve for them)
    lease_topup: bool = False          # (step 4k) A5, with cross lease: one more ask when the agent enters its overdraft, <= 1 per P/4
    return_unused: bool = False        # (step 4k) at the period's end an agent returns received credit it did not use to its lenders
    notice_credit: str = "limit"       # (2026-12-15) limit | always: notice items are never refused for credit (the pool may go below
                                       # its overdraft limit for them and repays from later credit; the cap still applies) | extra: they
                                       # may take the pool at most notice_extra_shares further below its overdraft limit
    notice_extra_shares: float = 1.0   # (2026-12-15) notice_credit extra: how far below the overdraft limit, in shares of the pool

    def __post_init__(self) -> None:
        if self.held_start not in ("none", "period") or self.notice_root not in ("full", "record"):
            raise ValueError("held_start none|period, notice_root full|record")
        if self.records_from not in ("interior", "ancestors") or self.notice_route not in ("broadcast", "direct"):
            raise ValueError("records_from interior|ancestors, notice_route broadcast|direct")
        if self.cross not in ("none", "ask", "lease", "named") or ((self.cross_net_ledger or self.cross_bill) and self.cross != "ask"):
            raise ValueError("cross none|ask|lease|named; cross_net_ledger and cross_bill need cross ask")
        if self.held_periods <= 0 or self.lease_batches < 1 or self.named_keep_periods < 0:
            raise ValueError("held_periods > 0, lease_batches >= 1, named_keep_periods >= 0")
        if self.repay not in ("creation", "proportional"):
            raise ValueError("repay creation|proportional")
        if self.fixed_order not in ("today", "notice_first"):
            raise ValueError("fixed_order today|notice_first")
        if self.notice_credit not in ("limit", "always", "extra") or self.notice_extra_shares < 0:
            raise ValueError("notice_credit limit|always|extra, notice_extra_shares >= 0")
        if (self.lease_topup and self.cross != "lease") or (self.return_unused and self.cross == "none"):
            raise ValueError("lease_topup needs cross lease; return_unused needs a crossing rule")
        if self.ord_fraction not in ("pool", "agent", "common") or self.f2_den not in ("server", "all"):
            raise ValueError("ord_fraction pool|agent|common, f2_den server|all")
        if self.ask_backoff and self.cross != "ask":
            raise ValueError("ask_backoff needs cross ask")
        if self.backoff_cap not in ("none", "period") or (self.backoff_cap != "none" and not self.ask_backoff):
            raise ValueError("backoff_cap none|period, and it needs ask_backoff")
        if self.client_normal not in ("full", "none", "records") or self.earn not in ("arrival", "bytes"):
            raise ValueError("client_normal full|none|records, earn arrival|bytes")


class _Pool:
    __slots__ = ("svc", "host", "credit", "fixed", "share", "limit", "arr", "arr_exp", "fo_spent", "fo_exp", "need",
                 "ord_seen", "ord_seen_exp", "ord_target", "ord_spent", "f", "deg_prev", "deg_cur", "min_done", "fixed_left",
                 "need_notice", "ord_seen_srv", "byt")

    def __init__(self, svc: str, host: str, fixed: float, share: float, arr_exp: float, held: bool) -> None:
        self.svc, self.host = svc, host
        self.fixed = fixed
        self.share = share
        self.limit = max(fixed, share)
        self.credit = self.limit if held else 0.0
        self.arr = 0
        self.arr_exp = arr_exp
        self.fo_spent = 0.0          # this period: errors, SLO roots, outliers, notice items
        self.fo_exp = 0.0
        self.need = 0.0              # last period's error and outlier spending (the lender's rule)
        self.need_notice = 0.0       # last period's spending on other services' notices (the crossing lender's rule)
        self.ord_seen = 0.0
        self.ord_seen_srv = 0.0      # of which server spans (F2's denominator)
        self.byt = 0.0               # N3: bytes of the spans that ended at the pool this period
        self.ord_seen_exp = None
        self.ord_target = 0.0
        self.ord_spent = 0.0
        self.f = 0.0
        self.deg_prev: list[float] = []
        self.deg_cur: list[float] = []
        self.min_done = False
        self.fixed_left = fixed


class PoolSampler(BudgetSampler):
    """The record-v6 mechanism on top of the budget sampler's calibration (threshold table, outlier test, freeze)."""

    def __init__(self, cfg: BudgetConfig, pcfg: PoolConfig, name: str = "pools") -> None:
        if cfg.unit != "bytes":
            raise ValueError("the pool mechanism prices in bytes (unit bytes)")
        super().__init__(cfg, name=name)
        self.pcfg = pcfg

    # -- set-up -------------------------------------------------------------------------------------------------------------
    def start_run(self, ctx: RunContext) -> None:
        super().start_run(ctx)
        c = ctx.corpus
        self._P = c.period
        nper = max(1, c.n_periods)
        self.budget = ctx.v_star
        self.hosts_all = sorted({s.host for s in c.spans})
        size, cnt = {}, {}
        for s in c.spans:
            if s.kind != "client":
                k = (s.service, s.host)
                size[k] = size.get(k, 0.0) + entry_bytes(s, "plan")
                cnt[k] = cnt.get(k, 0) + 1
        a_tot = sum(cnt.values()) / nper
        fixed = {k: size[k] / cnt[k] for k in cnt}
        self._ops_pool: dict = {}
        if self.pcfg.client_normal == "none":         # N1: the histograms ride on the fixed credit
            for s in c.spans:
                if s.kind == "client" and (s.service, s.host) in fixed:
                    self._ops_pool.setdefault((s.service, s.host), set()).add(self._callee(s, c.spans))
            for k in fixed:
                fixed[k] += self.pcfg.hist_bytes * (1 + len(self._ops_pool.get(k, ())))
        self._fixed_total = sum(fixed.values())
        held = self.pcfg.held_start == "period"
        if self.pcfg.earn == "bytes":                  # N3: shares in proportion to the bytes of all a pool's spans
            byt = {}
            for s in c.spans:
                k = (s.service, s.host)
                if k in cnt:
                    byt[k] = byt.get(k, 0.0) + entry_bytes(s, "plan")
            self.v = max(0.0, (self.budget - self._fixed_total) / max(1.0, sum(byt.values()) / nper))
            self.pools = {k: _Pool(k[0], k[1], fixed[k], self.v * byt.get(k, 0.0) / nper, cnt[k] / nper, held) for k in cnt}
        else:
            self.v = max(0.0, (self.budget - self._fixed_total) / max(1.0, a_tot))
            self.pools = {k: _Pool(k[0], k[1], fixed[k], self.v * cnt[k] / nper, cnt[k] / nper, held) for k in cnt}
        if self.pcfg.held_periods != 1.0:               # step 4h: the limit in periods of earnings
            for p in self.pools.values():
                p.limit = max(p.fixed, self.pcfg.held_periods * p.share)
                p.credit = p.limit if held else 0.0
        for p in self.pools.values():
            p.ord_target = max(0.0, p.share)
            p.f = self.cfg.initial_plan_p
        self._issued = 0.0
        self._periods_done = 0
        self._notice: dict[int, dict] = {}            # trace -> {t, trig, hosts (agents that heard), outliers}
        self._sent: set = set()                       # (trace, host) pairs that already sent / passed the notice
        self._caller_force: dict[int, str] = {}       # caller's client span -> triggering service
        self._ledger_p: dict[tuple[str, str], float] = {}
        self._ledger_tot: dict[tuple[str, str], float] = {}
        self._short_p: dict[str, float] = {}
        self._refused_out_p = 0
        self._beyond_p = 0.0                                      # (2026-12-15) notice_credit always: notice bytes paid beyond the limit
        self._discard_p = 0.0
        self._ord_bytes_p = 0.0
        self._msgs = {"kept_outliers": 0, "messages": 0}
        self.history: list[dict] = []
        self._svc_share: dict[str, float] = {}
        self._recompute_svc_share()
        self._events: list = []                       # crossing: (time, seq, kind, data)
        self._seq = 0
        self._ask_last: dict[str, float] = {}
        self._wait = self.pcfg.wait_s if self.pcfg.wait_s is not None else 2 * self.pcfg.msg_delay
        self._need_notice_cur: dict = {}
        self._ledger_pool_p: dict = {}                # (svc, host, trig) -> bytes this period
        self._moved_p = 0.0
        self._cross_msgs_p = 0
        self._asks_p = 0
        self._written_off_p = 0.0
        self._billed_p = 0.0
        self._cross_tot = {"moved": 0.0, "messages": 0, "asks": 0, "billed": 0.0, "paid": 0.0, "written_off": 0.0}
        self.moved_pairs: dict[tuple[str, str], float] = {}      # (lender, borrower) -> credit lent over the run
        self._npools: dict[str, list] = {}
        for p in self.pools.values():
            self._npools.setdefault(p.host, []).append(p)
        self._f_agent: dict[str, tuple[float, float]] = {        # F1: host -> (fraction, the agent's ordinary target)
            h: (self.cfg.initial_plan_p, sum(p.ord_target for p in pools)) for h, pools in self._npools.items()}
        self._f_common = self.cfg.initial_plan_p                  # F2
        self._wait_cur: dict[str, float] = {}                     # back-off: host -> its waiting time now
        self._ask_open: dict[int, list] = {}                      # back-off: ask -> [host, asked, received, answers due]
        self._ask_n = 0
        self._doublings_p = 0
        self._wait_max_p = self._wait                             # back-off: the longest waiting time in force this period
        self._ops_p: set = set()                                  # N1: operations seen this period (one histogram each)
        self._client_rec_p = 0.0                                  # N2: bytes of client records this period
        self._kind_p = {"ask": 0, "transfer": 0, "empty_answer": 0, "report_poll": 0}      # step 4h: messages by kind
        if self.pcfg.return_unused:
            self._kind_p["return"] = 0                                # step 4k: a return of unused credit (carries credit)
        self._topup_last: dict = {}                               # step 4k A5: host -> time of its last top-up ask
        self._topups_p = 0
        self._sent_pair_p: dict = {}                              # step 4k: (lender, borrower) -> credit sent this period
        self._returned_p = 0.0
        self._return_lost_p = 0.0
        self._kind_tot = dict(self._kind_p)
        self._recv_h: dict = {}                                   # host -> credit received from other agents this period
        self._discard_h: dict = {}                                # host -> earnings discarded at the limit this period
        self._short_rep: dict = {}                                # host -> bytes refused for credit in the period just ended
        self._discard_rep: dict = {}
        self._last_short: dict = {}                               # host -> (time it was last short, its pool)
        self._lease: dict = {}                                    # A2: borrower -> end of its lease
        self._serving: dict = {}                                  # A2: lender -> {borrower: end of the lease it serves}
        self._lease_n = {"asks": 0, "renewals": 0}
        self._named_seen: set = set()                             # A3: hosts a named transfer has reached
        self._plan: list = []                                     # A3: the collector's last answer, [(lender, borrower, amount)]
        self._plan_age = 0
        self._fallback = False                                    # A4: the kept answer ran out: today's rule for every agent
        self._named_p = 0                                         # A3: named transfers sent this period
        self._closing = False                                     # finish: the events have run out

    def _recompute_svc_share(self) -> None:
        sh: dict[str, float] = {}
        for p in self.pools.values():
            sh[p.svc] = sh.get(p.svc, 0.0) + p.share
        self._svc_share = sh

    def _poolof(self, span) -> _Pool:
        k = (span.service, span.host)
        p = self.pools.get(k)
        if p is None:                                  # a pool the corpus count missed: started from the average
            p = _Pool(span.service, span.host, self._fixed_total / max(1, len(self.pools)), 0.0, 0.0, False)
            self.pools[k] = p
            self._npools.setdefault(p.host, []).append(p)
        return p

    # -- earning per arrival -------------------------------------------------------------------------------------------------
    @staticmethod
    def _callee(span, spans) -> str:
        return spans[span.children[0]].service if span.children else "?"

    def _credit_in(self, p: _Pool, amt: float) -> None:
        self._issued += amt
        room = p.limit - p.credit
        if amt > room:
            over = amt - max(0.0, room)
            p.credit = max(p.credit, p.limit)
            if self.pcfg.agent_limit:
                over = self._spill(p, over)
            self._discard_p += over
            if over > 0:
                self._discard_h[p.host] = self._discard_h.get(p.host, 0.0) + over
        else:
            p.credit += amt

    def _spill(self, p: _Pool, over: float) -> float:
        """agent_limit: credit above one pool's limit goes to the agent's other pools below theirs, the lowest held against its limit
        first; returns what none of them has room for"""
        sib = [q for q in self._npools[p.host] if q is not p and q.limit - q.credit > 1e-9]
        sib.sort(key=lambda q: q.credit / max(1.0, q.limit))
        for q in sib:
            g = min(over, q.limit - q.credit)
            q.credit += g
            over -= g
            if over <= 1e-9:
                return 0.0
        return over

    def _earn_bytes(self, span) -> None:
        """N3: the span earns its pool value x its size when it ends"""
        p = self._poolof(span)
        nb = entry_bytes(span, "plan")
        p.byt += nb
        self._credit_in(p, self.v * nb)

    def _arrive(self, span) -> None:
        p = self._poolof(span)
        p.arr += 1
        if self.pcfg.earn == "bytes":
            return
        self._credit_in(p, self.v)

    def on_root_start(self, span, req: RequestState, t: float) -> None:
        super().on_root_start(span, req, t)
        self._advance(t)
        if span.parent_idx < 0:                       # an orphan (a child seen before its root) earns at on_start instead
            self._arrive(span)

    def on_start(self, span, req: RequestState, t: float) -> None:
        super().on_start(span, req, t)
        if span.kind != "client":
            self._advance(t)
            self._arrive(span)

    def on_end(self, span, req: RequestState, t: float):
        self._t = t                                    # the base sets it for server spans only; a caller's span may ask too
        self._advance(t)
        if self.pcfg.earn == "bytes":
            self._earn_bytes(span)
        return super().on_end(span, req, t)

    def finish(self):
        self._closing = True                           # step 4h: no lease is renewed after the last event
        self._advance(math.inf)                        # credit still in flight when the events run out is delivered
        return super().finish()

    # -- credit crossing nodes (step 4b) --------------------------------------------------------------------------------------
    def _push(self, t: float, kind: str, data) -> None:
        self._seq += 1
        heapq.heappush(self._events, (t, self._seq, kind, data))

    def _advance(self, t: float) -> None:
        ev = self._events
        while ev and ev[0][0] <= t:
            te, _, kind, data = heapq.heappop(ev)
            if kind == "lend":
                self._lend(te, *data)
            elif kind == "recv":
                self._receive(*data)
            elif kind == "lease_ask":
                self._lease_ask(te, *data)
            elif kind == "lease_batch":
                self._lease_batch(te, *data)
            elif kind == "lease_end":
                self._lease_end(te, *data)
            elif kind == "named":
                self._named(te, *data)
            elif kind == "ret":
                self._ret_in(*data)
            else:                                      # named_recv: a named transfer arrives
                self._named_seen.add(data[0])
                self._receive(*data)

    def _node_pools(self, host: str) -> list:
        return [q for q in self.pools.values() if q.host == host]

    def _maybe_ask(self, p: _Pool, price: float) -> None:
        """the agent's pools are used up when the pool's own credit and what its node's other pools may lend cannot pay the item"""
        if self.pcfg.cross == "none":
            return
        pos = max(0.0, p.credit)
        if self.pcfg.node_borrow:
            pos += sum(self._lendable(q) for q in self._node_pools(p.host) if q is not p)
        if pos < price:
            self._ask(p, price - pos)

    def _ask(self, p: _Pool, amount: float) -> None:
        cross = self.pcfg.cross
        if cross == "none":
            return
        if cross != "ask":                             # step 4h: the agent is short now
            self._last_short[p.host] = (self._t, (p.svc, p.host))
            if cross == "lease":
                self._lease_short(p)
                return
            if p.host in self._named_seen and not self._fallback:
                return                                 # A3: the collector names the transfers; the shortfall goes in the report
        t = self._t
        wait = self._wait_cur.get(p.host, self._wait) if self.pcfg.ask_backoff else self._wait
        if t - self._ask_last.get(p.host, -math.inf) < wait:
            return
        self._ask_last[p.host] = t
        others = [h for h in self.hosts_all if h != p.host]
        od = sum(-min(0.0, q.credit) for q in self._node_pools(p.host))
        # what the node is short now (the item, its overdraft in use) and, at last period's rate, until it may ask again (under F2
        # the rate counts the pool's ordinary sample at the common fraction too)
        ordn = self._f_common * (p.ord_seen_exp or 0.0) if self.pcfg.ord_fraction == "common" else 0.0
        ahead = max(0.0, p.need + p.need_notice + ordn - p.share) * wait / self._P
        req = amount + od + ahead
        self._asks_p += 1
        aid = None
        if self.pcfg.ask_backoff and others:
            self._ask_n += 1
            aid = self._ask_n
            self._ask_open[aid] = [p.host, req, 0.0, len(others)]
        for h in others:
            self._cross_msgs_p += 1
            self._kind_p["ask"] += 1
            self._push(t + self.pcfg.msg_delay, "lend", (h, p.host, (p.svc, p.host), req / len(others), aid))

    def _lend(self, t: float, lender: str, borrower: str, key, part: float, aid=None) -> None:
        pools = self._node_pools(lender)
        spare = {id(q): max(0.0, q.credit - q.need - q.need_notice) for q in pools}
        give = min(part, sum(spare.values()))
        if self.pcfg.cross_net_ledger:
            owed = sum(v for (h, svc), v in self._ledger_p.items() if h == lender and (svc, borrower) in self.pools)
            give = max(0.0, give - owed)
        self._cross_msgs_p += 1                        # the answer
        if give <= 0:
            self._kind_p["empty_answer"] += 1
            if aid is not None:                        # back-off: the empty answer still arrives
                self._push(t + self.pcfg.msg_delay, "recv", (borrower, key, 0.0, aid))
            return
        left = give
        for q in sorted(pools, key=lambda q: -spare[id(q)]):
            g = min(left, spare[id(q)])
            if g > 0:
                q.credit -= g
                left -= g
            if left <= 1e-9:
                break
        self._moved_p += give
        self.moved_pairs[(lender, borrower)] = self.moved_pairs.get((lender, borrower), 0.0) + give
        self._sent_pair_p[(lender, borrower)] = self._sent_pair_p.get((lender, borrower), 0.0) + give
        self._kind_p["transfer"] += 1
        self._push(t + self.pcfg.msg_delay, "recv", (borrower, key, give, aid))

    def _receive(self, borrower: str, key, amount: float, aid=None) -> None:
        got = amount
        if amount > 0:
            self._recv_h[borrower] = self._recv_h.get(borrower, 0.0) + amount
            if key is None:                            # lease, named: the node's pool that was last short
                key = self._recv_key(borrower)
        if self.pcfg.repay == "proportional":           # step 4i: every overdraft at once, in proportion to its size
            owed = [(q, -q.credit) for q in self._node_pools(borrower) if q.credit < 0]
            debt = sum(d for _, d in owed)
            if amount > 0 and debt > 0:
                part = min(amount, debt)
                for q, d in owed:
                    q.credit += part * d / debt
                amount -= part
        else:
            for q in self._node_pools(borrower):       # the overdrafts first, in pool creation order
                if q.credit < 0 and amount > 0:
                    g = min(amount, -q.credit)
                    q.credit += g
                    amount -= g
        if amount > 0:
            self.pools[key].credit += amount
        o = self._ask_open.get(aid) if aid is not None else None
        if o is not None:
            o[2] += got
            o[3] -= 1
            if o[3] == 0:                              # every answer is in: met in full, or the waiting time doubles
                del self._ask_open[aid]
                h = o[0]
                if o[2] < o[1] * (1.0 - 1e-9) - 1e-9:
                    w = 2.0 * self._wait_cur.get(h, self._wait)
                    self._wait_cur[h] = min(w, self._P) if self.pcfg.backoff_cap == "period" else w
                    self._doublings_p += 1
                    self._wait_max_p = max(self._wait_max_p, self._wait_cur[h])
                else:
                    self._wait_cur[h] = self._wait

    def _recv_key(self, host: str):
        ls = self._last_short.get(host)
        if ls is not None:
            return ls[1]
        q = min(self._npools[host], key=lambda q: q.credit / max(1.0, q.limit))
        return (q.svc, q.host)

    def _give(self, lender: str, amount: float) -> float:
        """take up to amount from what the lender's pools hold above their recent need, the most first; returns what was taken"""
        pools = self._node_pools(lender)
        spare = {id(q): max(0.0, q.credit - q.need - q.need_notice) for q in pools}
        give = min(amount, sum(spare.values()))
        if give <= 0:
            return 0.0
        left = give
        for q in sorted(pools, key=lambda q: -spare[id(q)]):
            g = min(left, spare[id(q)])
            if g > 0:
                q.credit -= g
                left -= g
            if left <= 1e-9:
                break
        return give

    def _send(self, te: float, lender: str, borrower: str, give: float, kind: str) -> None:
        self._moved_p += give
        self.moved_pairs[(lender, borrower)] = self.moved_pairs.get((lender, borrower), 0.0) + give
        self._sent_pair_p[(lender, borrower)] = self._sent_pair_p.get((lender, borrower), 0.0) + give
        self._cross_msgs_p += 1
        self._kind_p["transfer"] += 1
        self._push(te + self.pcfg.msg_delay, kind, (borrower, None, give, None))

    def _lease_short(self, p: _Pool) -> None:
        """A2: an agent short with no lease running asks each other agent once"""
        if self._lease.get(p.host, -math.inf) > self._t:
            return
        self._lease_n["asks"] += 1
        self._lease_start(p.host, self._t)

    def _lease_start(self, h: str, t: float) -> None:
        end = t + self._P
        self._lease[h] = end
        self._asks_p += 1
        for o in self.hosts_all:
            if o != h:
                self._cross_msgs_p += 1
                self._kind_p["ask"] += 1
                self._push(t + self.pcfg.msg_delay, "lease_ask", (o, h))
        self._push(end, "lease_end", (h,))

    def _lease_ask(self, te: float, lender: str, borrower: str) -> None:
        nb = self.pcfg.lease_batches
        self._serving.setdefault(lender, {})[borrower] = te + self._P
        for i in range(nb):
            self._push(te + i * self._P / nb, "lease_batch", (lender, borrower))

    def _lease_batch(self, te: float, lender: str, borrower: str) -> None:
        serving = self._serving.get(lender, {})
        n = sum(1 for e in serving.values() if e > te + 1e-9)
        pools = self._node_pools(lender)
        avail = sum(max(0.0, q.credit - q.need - q.need_notice) for q in pools)
        give = self._give(lender, avail / max(1, n))
        if give > 0:
            self._send(te, lender, borrower, give, "recv")

    def _lease_end(self, te: float, h: str) -> None:
        if self._lease.get(h, -math.inf) > te + 1e-9:
            return                                     # a later lease replaced this one
        last = self._last_short.get(h, (-math.inf, None))[0]
        od = any(q.credit < 0 for q in self._npools.get(h, []))
        if not self._closing and (last >= te - self._P / self.pcfg.lease_batches or od):
            self._lease_n["renewals"] += 1
            self._lease_start(h, te)
        else:
            self._lease.pop(h, None)

    def _return_unused(self, held_end: dict, t: float) -> None:
        """(step 4k) return_unused: each agent returns the credit it received this period and did not use (at most what it holds
        above zero) to its lenders, in proportion to what each sent it this period; one message per lender"""
        by_b: dict = {}
        for (lender, borrower), v in self._sent_pair_p.items():
            by_b.setdefault(borrower, {})[lender] = v
        for b, lenders in by_b.items():
            back = min(self._recv_h.get(b, 0.0), held_end.get(b, 0.0))
            if back <= 1e-9:
                continue
            left = back
            for q in sorted(self._npools[b], key=lambda q: -q.credit):     # from its pools above zero, the most first
                g = min(left, max(0.0, q.credit))
                q.credit -= g
                left -= g
                if left <= 1e-9:
                    break
            back -= left
            tot = sum(lenders.values())
            for lender, v in lenders.items():
                part = back * v / tot
                if part <= 0:
                    continue
                self._returned_p += part
                self._cross_msgs_p += 1
                self._kind_p["return"] += 1
                self._push(t + self.pcfg.msg_delay, "ret", (lender, part))
        self._sent_pair_p = {}

    def _ret_in(self, lender: str, amount: float) -> None:
        """(step 4k) returned credit at its lender: its overdrafts first (creation order), then its pools below their limit, the emptiest
        first; what finds no room is lost"""
        pools = self._npools.get(lender, [])
        for q in pools:
            if q.credit < 0 and amount > 0:
                g = min(amount, -q.credit)
                q.credit += g
                amount -= g
        for q in sorted(pools, key=lambda q: q.credit / max(1.0, q.limit)):
            if amount <= 1e-9:
                break
            g = min(amount, max(0.0, q.limit - q.credit))
            q.credit += g
            amount -= g
        if amount > 1e-9:
            self._return_lost_p += amount

    def _named(self, te: float, lender: str, borrower: str, amount: float) -> None:
        give = self._give(lender, amount)
        if give > 0:
            self._named_p += 1
            self._send(te, lender, borrower, give, "named_recv")

    def _named_plan(self, period: int, clip_h: dict) -> None:
        """A3: the collector's answer to the next poll, from the reports sent at this period's end"""
        t_next = self.ctx.corpus.t0 + (period + 1) * self._P
        if t_next < self.pcfg.collector_down_at:
            short, spare = {}, {}
            for h in self.hosts_all:
                pools = self._npools.get(h, [])
                short[h] = self._short_rep.get(h, 0.0) + sum(-min(0.0, q.credit) for q in pools)
                spare[h] = (sum(max(0.0, q.credit - q.need - q.need_notice) for q in pools) + self._discard_rep.get(h, 0.0)
                            + clip_h.get(h, 0.0))
            bor = {h: v for h, v in short.items() if v > 0}
            lend = {h: v for h, v in spare.items() if v > 0 and h not in bor}
            sb, sl = sum(bor.values()), sum(lend.values())
            tot = min(sb, sl)
            self._plan = [(a, b, tot * va / sl * vb / sb) for a, va in lend.items() for b, vb in bor.items()] if tot > 0 else []
            self._plan_age = 0
            self._fallback = False
        else:                                          # A4: no report arrives, no answer comes back
            self._plan_age += 1
            if self._plan_age > self.pcfg.named_keep_periods:
                self._plan = []
                self._fallback = True
        for a, b, amt in self._plan:
            self._push(t_next + self.pcfg.msg_delay, "named", (a, b, amt))

    def _bill(self) -> None:
        """X3: every agent bills the agents whose services triggered its roots and records this period"""
        for (h, trig), amt in list(self._ledger_p.items()):
            payers = sorted({q.host for q in self.pools.values() if q.svc == trig and q.host != h})
            if not payers or amt <= 0:
                continue
            self._billed_p += amt
            for ph in payers:
                due = amt / len(payers)
                pools = sorted(self._node_pools(ph), key=lambda q: -q.credit)
                avail = sum(max(0.0, q.credit) for q in pools)
                pay = min(due, avail)
                left = pay
                for q in pools:
                    g = min(left, max(0.0, q.credit))
                    if g > 0:
                        q.credit -= g
                        left -= g
                    if left <= 1e-9:
                        break
                self._cross_msgs_p += 2                # the bill and the payment
                self._written_off_p += due - pay
                if pay <= 0:
                    continue
                self._moved_p += pay
                self._cross_tot["paid"] += pay
                spent = {k: v for k, v in self._ledger_pool_p.items() if k[1] == h and k[2] == trig}
                tot = sum(spent.values())
                for (svc, hh, _), v in spent.items():
                    self.pools[(svc, hh)].credit += pay * v / tot if tot > 0 else 0.0

    # -- prices for the replay: the bytes the gate counts, and the cap's two limits -------------------------------------------
    def wire_bytes(self, span, reason: str) -> tuple[float, int]:
        if reason == "root_record":
            return entry_bytes(span, "ckpt_record") + self.pcfg.route_id_bytes, -1
        if reason == "client_record" or (reason == "parent_record" and span.kind == "client"):
            return entry_bytes(span, "parent_record") + self.pcfg.rec_framing, -1      # batched with the agent's records
        if reason in ("ckpt_record", "parent_record"):
            return entry_bytes(span, reason), -1
        return entry_bytes(span, reason), span.batch

    def cap_tier(self, span, reason: str) -> int:
        return 1 if reason in ("plan", "client_record") else 2

    def _cost(self, span, reason: str) -> float:
        nb, bid = self.wire_bytes(span, reason)
        if bid >= 0 and bid not in self._paid:
            nb += span.frame
        return nb

    # -- paying ----------------------------------------------------------------------------------------------------------------
    def _lendable(self, p: _Pool) -> float:
        return max(0.0, p.credit - p.need)

    def _avail(self, p: _Pool, keep: bool = False) -> float:
        """credit the fixed order may spend now: own credit down to the overdraft floor, plus the node's lendable credit; keep (a new
        outlier under step 4j notice_first): each pool's notice reserve stays"""
        a = p.credit + self.pcfg.overdraft_shares * p.share - (self._notice_reserve(p) if keep else 0.0)
        if self.pcfg.node_borrow:
            a += sum(self._lendable_above(q, keep) for q in self.pools.values() if q.host == p.host and q is not p)
        return max(0.0, a)

    def _lendable_above(self, q: _Pool, keep: bool) -> float:
        return max(0.0, self._lendable(q) - self._notice_reserve(q)) if keep else self._lendable(q)

    def _notice_reserve(self, p: _Pool) -> float:
        """(step 4j) notice_first: the credit a pool keeps for this period's notice items, which are paid before new outliers: what it
        paid for notice items last period, less what it has paid for them so far this period; today: none"""
        if self.pcfg.fixed_order != "notice_first":
            return 0.0
        return max(0.0, p.need_notice - self._need_notice_cur.get((p.svc, p.host), 0.0))

    def _pay_fixed_order(self, p: _Pool, price: float, keep: bool = False) -> bool:
        if not keep and p.credit >= price:
            p.credit -= price
            return True
        if keep and p.credit - self._notice_reserve(p) >= price:
            p.credit -= price
            return True
        short = price - max(0.0, p.credit)
        if self._avail(p, keep) < price - 1e-9:        # not payable even with the node's credit and the overdraft: nothing moves
            self._ask(p, short)
            return False
        if self.pcfg.node_borrow and short > 0:
            for q in self.pools.values():
                if q.host != p.host or q is p:
                    continue
                g = min(short, self._lendable_above(q, keep))
                if g > 0:
                    q.credit -= g
                    p.credit += g
                    short -= g
                if short <= 1e-9:
                    break
        if short > 1e-9:
            self._ask(p, short)
        if p.credit - price >= -self.pcfg.overdraft_shares * p.share - 1e-9:
            enter = self.pcfg.lease_topup and p.credit - price < 0 and all(q.credit >= 0 for q in self._npools[p.host])
            p.credit -= price
            if enter:                                  # step 4k A5: the agent enters its overdraft
                self._topup(p)
            return True
        return False

    def _topup(self, p: _Pool) -> None:
        """(step 4k) A5: one ask of today's kind for the overdraft the node now uses, at most once per quarter period per agent"""
        t = self._t
        if t - self._topup_last.get(p.host, -math.inf) < self._P / 4:
            return
        others = [h for h in self.hosts_all if h != p.host]
        if not others:
            return
        self._topup_last[p.host] = t
        req = sum(-min(0.0, q.credit) for q in self._node_pools(p.host))
        self._topups_p += 1
        self._asks_p += 1
        for h in others:
            self._cross_msgs_p += 1
            self._kind_p["ask"] += 1
            self._push(t + self.pcfg.msg_delay, "lend", (h, p.host, (p.svc, p.host), req / len(others), None))

    def _short(self, p: _Pool, price: float) -> None:
        self._short_p[p.host] = self._short_p.get(p.host, 0.0) + price

    # -- the cut -----------------------------------------------------------------------------------------------------------------
    def _cut_k(self, p: _Pool, price: float) -> int:
        """how many outliers the pool can pay for: from the credit available now (record v6) or, with cut_earn, that plus what the
        pool expects to earn in the rest of the period at its rate over the last period (its share)"""
        room = self._avail(p, keep=True)               # step 4j notice_first: above the notice reserves (today: none)
        if self.pcfg.cut_earn:
            t0, P = self.ctx.corpus.t0, self._P
            left = 1.0 - ((self._t - t0) / P - math.floor((self._t - t0) / P))
            room += p.share * left
        return int(room // max(1.0, price))

    def _cut(self, p: _Pool, price: float) -> float:
        n = len(p.deg_prev)
        if n == 0:
            return 0.0
        k = self._cut_k(p, price)
        if k >= n:
            return 0.0
        if k <= 0:
            return math.inf
        return p.deg_prev[k - 1]

    # -- notices -----------------------------------------------------------------------------------------------------------------
    def _notice_kept(self, span, t: float) -> None:
        tr = span.trace_id
        nt = self._notice.get(tr)
        if nt is None:
            nt = {"t": t, "trig": span.service, "hosts": set(), "outliers": []}
            self._notice[tr] = nt
        nt["outliers"].append(span.idx)
        self._msgs["kept_outliers"] += 1
        if self.pcfg.notice_route == "broadcast":
            nt["hosts"] = set(self.hosts_all)
            if (tr, span.host) not in self._sent:          # one notice per trace and sending agent, to every other agent
                self._sent.add((tr, span.host))
                self._msgs["messages"] += len(self.hosts_all) - 1
        else:
            nt["hosts"].add(span.host)
            self._sent.add((tr, span.host))
            cur_host = span.host
            j = span.parent_idx
            while j >= 0:                                    # up the path: each change of node is one message
                a = self.spans[j]
                if a.host != cur_host:
                    if (tr, a.host) in self._sent:
                        break                                # that agent already has it and passed it up
                    self._msgs["messages"] += 1
                    self._sent.add((tr, a.host))
                    nt["hosts"].add(a.host)
                    cur_host = a.host
                j = a.parent_idx
        if span.parent_idx >= 0 and self.spans[span.parent_idx].kind == "client":
            self._caller_force.setdefault(span.parent_idx, nt["trig"])

    def _notice_item(self, sp, reason: str, trig: str) -> bool:
        """a root, record or caller's span emitted because of a notice: paid by its own pool, booked on its agent's ledger"""
        p = self._poolof(sp)
        price = self._cost(sp, reason)
        key = (sp.host, trig)
        lim = self.pcfg.ledger_limit * self._svc_share.get(trig, 0.0)
        if self._ledger_p.get(key, 0.0) + price > lim + 1e-9:
            return False
        self._maybe_ask(p, price)
        if not self._pay_fixed_order(p, price):
            lim_od = self.pcfg.overdraft_shares * p.share
            deep = self.pcfg.notice_credit == "extra" and p.credit - price >= -(lim_od + self.pcfg.notice_extra_shares * p.share) - 1e-9
            if self.pcfg.notice_credit != "always" and not deep:
                self._short(p, price)
                return False
            # (2026-12-15) notice_credit always (or extra, within its depth): paid below the overdraft limit; the bytes beyond the limit
            # are counted per period
            beyond0 = max(0.0, -p.credit - lim_od)
            p.credit -= price
            self._beyond_p += max(0.0, -p.credit - lim_od) - beyond0
        p.fo_spent += price
        self._need_notice_cur[(p.svc, p.host)] = self._need_notice_cur.get((p.svc, p.host), 0.0) + price
        self._ledger_pool_p[(p.svc, p.host, trig)] = self._ledger_pool_p.get((p.svc, p.host, trig), 0.0) + price
        self._ledger_p[key] = self._ledger_p.get(key, 0.0) + price
        self._ledger_tot[key] = self._ledger_tot.get(key, 0.0) + price
        if sp.batch >= 0 and self.wire_bytes(sp, reason)[1] >= 0:
            self._paid.add(sp.batch)
        return True

    # -- decisions ---------------------------------------------------------------------------------------------------------------
    def _ordinary(self, span, req: RequestState, p: _Pool) -> tuple[bool, float, str]:
        price = self._cost(span, "plan")
        nb = entry_bytes(span, "plan")
        p.ord_seen += nb
        if span.kind != "client":
            p.ord_seen_srv += nb
        f = self._ord_fraction(p)
        if f <= 0.0 or coin_u(req.trace_id) >= f:
            return False, f, "plan_coin"
        if not self._pay_ord(p, price):
            return False, f, "credit"
        p.ord_spent += price
        self._ord_bytes_p += price
        if span.batch >= 0:
            self._paid.add(span.batch)
        return True, f, "plan"

    def _ord_fraction(self, p: _Pool) -> float:
        """the pool's ordinary fraction now: its own, its agent's (F1) or the common one (F2), lowered at once (not F2) when the fixed
        order spent more than expected"""
        mode = self.pcfg.ord_fraction
        if mode == "common":
            return self._f_common
        if mode == "agent":
            fa, tgt = self._f_agent.get(p.host, (self.cfg.initial_plan_p, 0.0))
            pools = self._npools[p.host]
            excess = max(0.0, sum(q.fo_spent for q in pools) - sum(q.fo_exp for q in pools))
            return fa * max(0.0, 1.0 - excess / max(1.0, tgt)) if tgt > 0 else 0.0
        excess = max(0.0, p.fo_spent - p.fo_exp)
        return p.f * max(0.0, 1.0 - excess / max(1.0, p.ord_target)) if p.ord_target > 0 else 0.0

    def _pay_ord(self, p: _Pool, price: float) -> bool:
        if self.pcfg.ord_fraction == "pool":
            if p.credit - price < 0:
                return False
            p.credit -= price
            return True
        return self._pay_ordinary(p, price)

    def _client_record(self, span, req: RequestState, p: _Pool) -> tuple[bool, float, str]:
        """N2: a normal request's client span, kept as a record for client_record_rate of the caller's ordinary-sample requests"""
        price = self._cost(span, "client_record")
        r = self.pcfg.client_record_rate
        p.ord_seen += r * price                         # its expected cost at fraction 1, in the pool's ordinary bytes
        f = self._ord_fraction(p) * r
        if f <= 0.0 or coin_u(req.trace_id) >= f:
            return False, f, "plan_coin"
        if not self._pay_ord(p, price):
            return False, f, "credit"
        p.ord_spent += price
        self._ord_bytes_p += price
        self._client_rec_p += price
        return True, f, "client_record"

    def _pay_ordinary(self, p: _Pool, price: float) -> bool:
        """F1, F2: the pool's credit above zero, then what the node's other pools may lend (all of it or nothing moves); under F2 a
        pool still short asks the other agents"""
        short = price - max(0.0, p.credit)
        if short > 1e-9 and self.pcfg.node_borrow:
            sib = [q for q in self._npools[p.host] if q is not p]
            if sum(self._lendable(q) for q in sib) >= short - 1e-9:
                for q in sib:
                    g = min(short, self._lendable(q))
                    if g > 0:
                        q.credit -= g
                        p.credit += g
                        short -= g
                    if short <= 1e-9:
                        break
        if short > 1e-9:
            if self.pcfg.ord_fraction == "common":
                self._ask(p, short)
            return False
        p.credit -= price
        return True

    def _minimum(self, span, p: _Pool) -> tuple[bool, float, str] | None:
        if p.min_done:
            return None
        p.min_done = True
        return True, 1.0, "minimum"

    def _fixed_order_span(self, span, req: RequestState, p: _Pool, outlier: bool, miss: float, t: float) -> tuple[bool, float, str]:
        price = self._cost(span, "outlier")
        err = not span.status_ok
        if not err:
            if miss < self._cut(p, price):
                # refused at the cut: the credit the node holds now (with its overdraft) does not pay for last period's
                # outliers; with crossing the agent asks for what would pay the ones the cut refuses
                if self.pcfg.cross != "none":
                    n, k = len(p.deg_prev), self._cut_k(p, price)
                    self._ask(p, price * max(1, n - k))
                self._short(p, price)
                self._refused_out_p += 1
                return False, 0.0, "cutoff"
        self._maybe_ask(p, price)                      # passed the cut (or an error): ask if the node cannot pay it from its own credit
        if not self._pay_fixed_order(p, price, keep=not err):       # step 4j notice_first: a new outlier above the notice reserves
            self._short(p, price)
            self._refused_out_p += 1
            return False, 0.0, "credit"
        p.fo_spent += price
        self._need_cur[(p.svc, p.host)] = self._need_cur.get((p.svc, p.host), 0.0) + price
        self._observe(span, 1.0, "outlier")
        self._notice_kept(span, t)
        return True, 1.0, "outlier"

    def _decide_share(self, span, req: RequestState) -> tuple[bool, float, str]:
        p = self._poolof(span)
        outlier, miss = self._outlier_test(span)
        if outlier:
            self._ndet[span.service] = self._ndet.get(span.service, 0) + 1
            p.deg_cur.append(miss)
            return self._fixed_order_span(span, req, p, outlier, miss, self._t)
        m = self._minimum(span, p)
        if m is not None:
            self._observe(span, 1.0, "minimum")
            return m
        out = self._ordinary(span, req, p)
        if out[0]:
            self._observe(span, out[1], "plan")
        return out

    def _decide_root(self, span, req: RequestState) -> tuple[bool, float, str]:
        p = self._poolof(span)
        self._spans_svc[span.service] = self._spans_svc.get(span.service, 0) + 1
        outlier, miss = self._outlier_test(span)
        if outlier:
            self._ndet[span.service] = self._ndet.get(span.service, 0) + 1
            p.deg_cur.append(miss)
        if outlier and not span.status_ok:
            return self._fixed_order_span(span, req, p, outlier, miss, self._t)
        if span.duration > self.slo.get(span.route, math.inf):        # step 3: the root of a request that violates its SLO
            price = self._cost(span, "late_root")
            self._maybe_ask(p, price)
            if self._pay_fixed_order(p, price):
                p.fo_spent += price
                self._observe(span, 1.0, "late_root")
                return True, 1.0, "late_root"
            self._short(p, price)
        if outlier:
            out = self._fixed_order_span(span, req, p, outlier, miss, self._t)
            if out[0]:
                return out
        nt = self._notice.get(span.trace_id)
        if nt is not None and span.end >= nt["t"] - self.pcfg.hold_s and (span.host in nt["hosts"]):
            reason = "root" if self.pcfg.notice_root == "full" else "root_record"
            if self._notice_item(span, reason, nt["trig"]):
                return True, 1.0, reason                  # not a calibration sample
            return False, 0.0, "notice_refused"
        if not outlier:
            m = self._minimum(span, p)
            if m is not None:
                self._observe(span, 1.0, "minimum")
                return m
        out = self._ordinary(span, req, p)
        if out[0]:
            self._observe(span, out[1], "plan")
        return out

    def _on_client_end(self, span, req: RequestState, t: float) -> tuple[bool, float, str]:
        trig = self._caller_force.pop(span.idx, None)
        if trig is not None:
            if self._notice_item(span, "parent_record", trig):
                return True, 1.0, "parent_record"
        p = self._poolof(span)
        cn = self.pcfg.client_normal
        if cn == "none":
            self._ops_p.add((p.svc, p.host, self._callee(span, self.spans)))
            return False, 0.0, "no_client"
        if cn == "records":
            return self._client_record(span, req, p)
        return self._ordinary(span, req, p)

    def _close_request(self, root, req: RequestState, root_kept: bool) -> None:
        nt = self._notice.pop(root.trace_id, None)
        cands = req.rec_cands
        req.rec_cands = []
        if nt is None:
            return
        if self.pcfg.records_from == "ancestors":
            anc = set()
            for i in nt["outliers"]:
                j = self.spans[i].parent_idx
                while j >= 0:
                    anc.add(j)
                    j = self.spans[j].parent_idx
            cands = [s for s in cands if s.idx in anc]
        for sp in cands:
            if sp.host not in nt["hosts"] or sp.end < nt["t"] - self.pcfg.hold_s:
                continue
            if self._notice_item(sp, "ckpt_record", nt["trig"]):
                self._releases.append((sp.idx, True, 1.0, "ckpt_record"))

    # -- the period ----------------------------------------------------------------------------------------------------------------
    def _reset_counters(self) -> None:
        super()._reset_counters()
        self._need_cur = {}

    def on_period_end(self, period: int, collector_volume: float) -> None:
        self._advance(self.ctx.corpus.t0 + (period + 1) * self._P)
        if self.pcfg.cross_bill:
            self._bill()
        need = self._need_cur                          # the base resets the counters at the period's end
        need_notice, self._need_notice_cur = self._need_notice_cur, {}
        super().on_period_end(period, collector_volume)
        a = self.pcfg.ewma
        unspent = sum(max(0.0, p.credit) for p in self.pools.values())
        self.history.append({"period": period, "short": dict(self._short_p), "ledger": {f"{h}|{s}": v for (h, s), v in self._ledger_p.items()},
                             "ledger_total": {f"{h}|{s}": v for (h, s), v in self._ledger_tot.items()},
                             "refused_outliers": self._refused_out_p, "unspent": unspent, "discarded": self._discard_p,
                             "notice_beyond_limit": self._beyond_p,
                             "ordinary_bytes": self._ord_bytes_p, "value": self.v,
                             "overdraft": sum(-min(0.0, p.credit) for p in self.pools.values()),
                             "moved": self._moved_p, "cross_messages": self._cross_msgs_p, "asks": self._asks_p,
                             "billed": self._billed_p, "written_off": self._written_off_p,
                             "doublings": self._doublings_p, "wait_max_s": self._wait_max_p,
                             "f_common": self._f_common if self.pcfg.ord_fraction == "common" else None,     # in force this period
                             "f_agent": {h: v[0] for h, v in self._f_agent.items()} if self.pcfg.ord_fraction == "agent" else None,
                             "hist_bytes": (len(self._ops_p) + sum(1 for p in self.pools.values() if p.arr > 0)) * self.pcfg.hist_bytes
                             if self.pcfg.client_normal == "none" else 0.0,
                             "client_record_bytes": self._client_rec_p,
                             "credit_by_host": {h: sum(p.credit for p in self.pools.values() if p.host == h) for h in self.hosts_all}})
        held_end = {h: sum(max(0.0, q.credit) for q in ps) for h, ps in self._npools.items()}     # step 4h, before the clip
        if self.pcfg.return_unused:                    # step 4k: unused received credit back to the lenders
            self._return_unused(held_end, self.ctx.corpus.t0 + (period + 1) * self._P)
        else:
            self._sent_pair_p = {}
        for k_, v_ in (("moved", self._moved_p), ("messages", self._cross_msgs_p), ("asks", self._asks_p), ("billed", self._billed_p),
                       ("written_off", self._written_off_p)):
            self._cross_tot[k_] += v_
        self._moved_p, self._cross_msgs_p, self._asks_p, self._billed_p, self._written_off_p = 0.0, 0, 0, 0.0, 0.0
        self._doublings_p = 0
        if self.pcfg.backoff_cap == "period":           # each period starts at the base waiting time
            self._wait_cur = {}
        self._wait_max_p = max([self._wait] + list(self._wait_cur.values()))
        self._ops_p, self._client_rec_p = set(), 0.0
        self._short_rep, self._discard_rep = self._short_p, self._discard_h
        self._short_p, self._ledger_p, self._ledger_pool_p = {}, {}, {}
        self._refused_out_p, self._discard_p, self._ord_bytes_p, self._beyond_p = 0, 0.0, 0.0, 0.0
        if self.pcfg.ord_fraction == "common":         # F2: the collector's fraction for the next period, delivered on the poll
            den = sum((p.ord_seen if self.pcfg.f2_den == "all" else p.ord_seen_srv) for p in self.pools.values())
            num = self.budget - self._fixed_total - sum(p.fo_spent for p in self.pools.values())
            if den > 0:
                self._f_common = min(1.0, max(0.0, num) / den)
        # V1: the value per arrival for the next period
        self._periods_done += 1
        byts = self.pcfg.earn == "bytes"
        arr = sum((p.byt if byts else p.arr) for p in self.pools.values())        # N3: the bytes of all spans counted
        excess = max(0.0, self._issued - self.budget * self._periods_done)
        if arr > 0:
            self.v = max(0.0, (self.budget - self._fixed_total - excess) / arr)
        clip: dict = {}
        for k, p in self.pools.items():
            p.arr_exp = p.arr if p.arr_exp is None else (1 - a) * p.arr_exp + a * p.arr
            p.share = self.v * (p.byt if byts else p.arr) if arr > 0 else p.share
            p.limit = max(p.fixed, self.pcfg.held_periods * p.share)
            if p.credit > p.limit:
                clip[k] = p.credit - p.limit
                p.credit = p.limit
        clipped = 0.0
        clip_h: dict = {}
        for k, c_ in clip.items():                     # credit above a pool's new limit: to its siblings (agent_limit), or lost
            lost = self._spill(self.pools[k], c_) if self.pcfg.agent_limit else c_
            clipped += lost
            clip_h[k[1]] = clip_h.get(k[1], 0.0) + lost
        self.history[-1]["clipped"] = clipped
        for k, p in self.pools.items():
            p.need = need.get(k, 0.0)
            p.need_notice = need_notice.get(k, 0.0)
            p.fo_exp = p.fo_spent if p.fo_exp is None else (1 - a) * p.fo_exp + a * p.fo_spent
            p.ord_seen_exp = p.ord_seen if p.ord_seen_exp is None else (1 - a) * p.ord_seen_exp + a * p.ord_seen
            if self.pcfg.held_start == "none":
                target = p.share - p.fo_exp + max(0.0, p.credit)
            else:
                target = p.share - p.fo_exp - max(0.0, p.limit - p.credit)
            p.ord_target = max(0.0, target)
            p.f = min(1.0, p.ord_target / max(1.0, p.ord_seen_exp or 0.0))
            p.deg_prev = sorted(p.deg_cur, reverse=True)
            p.deg_cur = []
            p.fo_spent = p.ord_seen = p.ord_spent = p.ord_seen_srv = 0.0
            p.arr = 0
            p.byt = 0.0
            p.min_done = False
        if self.pcfg.ord_fraction == "agent":           # F1: one fraction per agent
            for h, pools in self._npools.items():
                tgt = sum(p.ord_target for p in pools)
                seen = sum(p.ord_seen_exp or 0.0 for p in pools)
                self._f_agent[h] = (min(1.0, tgt / max(1.0, seen)), tgt)
        self._recompute_svc_share()
        if self.pcfg.cross == "named":
            self._named_plan(period, clip_h)
        hist = self.history[-1]                        # step 4h: messages by kind, credit received, discarded and clipped per agent
        self._kind_p["report_poll"] += 2 * len(self.hosts_all)
        hist["msg_kinds"] = dict(self._kind_p)
        hist["received_by_host"] = dict(self._recv_h)
        hist["discarded_by_host"] = dict(self._discard_rep)
        hist["clipped_by_host"] = clip_h
        # credit received this period and not used, two bounds per agent: lost at its limits (discarded or clipped) in the same
        # period; or still held above zero at the period's end (before the clip) or discarded
        hist["unused_received"] = sum(min(v, self._discard_rep.get(h, 0.0) + clip_h.get(h, 0.0)) for h, v in self._recv_h.items())
        hist["unused_held"] = sum(min(v, held_end.get(h, 0.0) + self._discard_rep.get(h, 0.0)) for h, v in self._recv_h.items())
        hist["named_transfers"] = self._named_p
        hist["topups"], hist["returned"], hist["return_lost"] = self._topups_p, self._returned_p, self._return_lost_p   # step 4k
        self._topups_p, self._returned_p, self._return_lost_p = 0, 0.0, 0.0
        self._named_p = 0
        hist["lease"] = dict(self._lease_n)
        hist["fallback"] = self._fallback
        for k_, v_ in self._kind_p.items():
            self._kind_tot[k_] += v_
        self._kind_p = {k_: 0 for k_ in self._kind_p}
        self._recv_h, self._discard_h = {}, {}
