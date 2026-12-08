"""The sampler interface and the chosen mechanism.

The interface is deliberately small so that a Go collector processor can mirror
it one to one:

    start_run(ctx)                         table, budget and pools initialised
    on_root_start(span, req, t)            budget issued into baggage, deadline set
    on_start(span, req, t)                 escalation check (reads baggage)
    on_end(span, req, t) -> keep, p, why   the decider
    flush_period(period) -> late keeps     only for arms that decide at period end
    on_period_end(period, volume)          refill, recalibrate, reset counters

`req` models the OTel baggage of one request: the integer budget, the root
service, the request class, the response-path flag ("a span of this request
was kept"), the credit spans used and (optionally) the deadline / escalate flag.

Pluggable parts (BudgetConfig):

  root_policy     pin        the root is always kept at p = 1, outside the budget
                  on_demand  the root is kept at p = 1 only if the flag arrived;
                             otherwise it is an ordinary span (outlier test, plan)
                  record     a compact record (trace id, root service, class,
                             start, duration, status) is always emitted at
                             `record_cost` of a span; the full root follows on_demand
                  plan       no pinning: the root is an ordinary span
  calib_source    kept       T_i from every kept span, 1/p-weighted
                  plan       T_i from plan-sampled ordinary spans (and roots kept at p = 1)
                  frozen     as kept, but a service whose outlier rate in the period
                             just ended is `freeze_rate_mult` x its healthy rate keeps
                             its previous calibration (L, O); its samples from frozen
                             periods never enter the window (`freeze_trigger=count`
                             is the pass-2 rule: over N_need).  A service frozen by
                             the rate trigger is released only at its
                             `freeze_release`-th consecutive period below the trigger
                             (Stage 3: 3; 1 is the Stage 2c rule, released at the first)
                  oracle     the ground-truth table (ceiling)
  n_need_mode     fixed      N_need = n_need
                  relative   N_need = max(n_min, floor(n_need_frac x V* / services))
  cold_prior      none       no T_i before a service's first calibrated period: plan sampling only
                  equal      the equal-share square-root split of the SLO stands in for T_i until
                             the service has been calibrated once (ttable.equal_share_prior)
  outlier_trigger own        Stage 2d (default): a span is an outlier when its OWN time (duration
                             minus the union of its client children's intervals; asynchronous
                             producer children are not subtracted) exceeds (1 + own_margin) x its
                             own-time share b_i, or its status is not OK.  b_i is the stage budget
                             of the same square-root split, taken before the shares are summed back
                             into inclusive budgets (ttable.split_budgets, Calibrator.lookup_b).
                             Callers above a slow callee stay ordinary and show as holes.
                  duration   the full-duration rule: duration > (1 + outlier_margin) x T_i
  own_margin      m          the margin of the own-time trigger, default 0.1 (the exp15 sweep)
  own_measure     handler    the own time is the handler's (default): its end minus its start minus the
                             client children's intervals
                  within_service  the within-service latency: the handler's end minus the request's
                             arrival at the pod minus the client children's intervals, i.e. the
                             own time plus span.wait (arrival to handler start; 0 when no arrival is
                             known).  Own trigger only.  The calibration is on the same measure: L
                             and O, and so b_i and T_i, are of spans that start at their arrival.
  outlier_margin  m          the margin of the duration trigger: a span is an outlier only when its
                             duration exceeds (1 + m) T_i (or its status is not OK); spans between
                             T_i and (1 + m) T_i are ordinary (plan-sampled).  0 = the plain rule.
                             Pass 5 rule (exp14), the Stage 2c default 0.1
  plan_coin       span       one plan coin per ordinary span (default); hash: the coin is a function of the span id
                             (coin_u), so an in-service filter and the agent draw the same one
                  trace      trace-consistent: an ordinary span is kept only if the trace's random
                             value (drawn once at the root, carried in baggage) is under the plan
                             rate, so a sampled request keeps its ordinary spans together (exp16)
  n_need_decay    d          0 (default): the N_need counters reset every period; d > 0: they are
                             multiplied by d at the period end instead (exp16)
  n_need_healthy  False/True a span over T_i is still an outlier for keeping, but the N_need
                             counter and the frozen trigger count only the misses beyond the
                             service's healthy over-T rate (the EWMA kept while not frozen):
                             n_eff = n_seen - rate x spans seen so far in the period, and the
                             trigger fires on (rate - healthy) instead of rate.  Pass 5 candidate rule
  calib_q         q          calibration percentile of the split (0.95; exp14 sweeps 0.975 and 0.99)
  outlier_credit  none       an outlier refused by the request budget or the host pool is dropped
                  credit     ... may be kept on credit while the host's credit for the
                             period (credit_frac x pool) lasts; the debt is repaid out of
                             the next period's plan sampling on that host (lower plan rate,
                             p recorded as usual); credit does not roll over
                  reserve    credit_frac x pool is set aside at the start of each period
                             for refused outliers; plan sampling and regular outlier keeps
                             draw from the remainder
                  eligibility, in order: the service is under N_need for the period;
                  below `credit_low_water` of the allowance a coin with p = miss ratio
                  clipped to [0.05, 1] (errors p = 1) is thrown and p recorded; at most
                  `credit_k` credit/reserve spans per request
"""
from __future__ import annotations

import math
import random
from dataclasses import dataclass

from .model import Corpus, Span, entry_bytes
from .ttable import PRIORS, Calibrator

ROOT_POLICIES = ("pin", "on_demand", "record", "plan")
OUTLIER_TRIGGERS = ("own", "duration")
OUTLIER_POLICIES = ("nneed", "first", "nneed_when_ahead")
BUDGET_SPLITS = ("pool", "slo", "volume", "equal")
BORROW_RULES = ("none", "across", "save", "overdraft", "across+save", "across+overdraft")
OWN_MEASURES = ("handler", "within_service")
PLAN_COINS = ("span", "trace", "hash", "trace_hash")
RECORD_RULES = ("none", "interior_kept")

HASH_BITS = 53


def coin_u(span_id: int) -> float:
    """The plan coin's value for a span id, in [0, 1): a fixed mix of the id (splitmix64's finaliser), the same in the Go port
    and in the SDK's filter, so that every stage that draws the coin for a span draws the same one (plan_coin: hash)."""
    z = span_id & 0xFFFFFFFFFFFFFFFF
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
    z ^= z >> 31
    return (z >> (64 - HASH_BITS)) / float(1 << HASH_BITS)


DRAW_SALT = 0x9E3779B97F4A7C15


def span_coin(span_id: int, draw: int) -> float:
    """The k-th draw (k >= 1) of the decision about a span, as a function of the span id: coin_u of the id mixed with the draw's
    number (never the plan coin's own value, coin_u(id)).  coin_source: span (the in-service filter's setting: the same decision
    for the same span whatever else the agent saw).  The same in the Go port (SpanCoin)."""
    return coin_u((span_id ^ ((draw * DRAW_SALT) & 0xFFFFFFFFFFFFFFFF)) & 0xFFFFFFFFFFFFFFFF)


class SpanCoins:
    """random() for a sampler with coin_source = span: the deciding span's own draws (see span_coin)."""

    def __init__(self, owner):
        self.owner = owner

    def random(self) -> float:
        o = self.owner
        o._draw += 1
        return span_coin(o._cur, o._draw)
CALIB_SOURCES = ("kept", "plan", "frozen", "oracle")
COIN_SOURCES = ("rng", "span")
CREDIT_POLICIES = ("none", "credit", "reserve")


def _maxmin(total: float, claims: dict) -> dict:
    """Max-min fair shares of `total` over `claims` (equal parts, each capped at its claim), in the claims' order by size."""
    got = {s: 0.0 for s in claims}
    left, need = total, {s: x for s, x in claims.items() if x > 1e-9}
    while left > 1e-9 and need:
        part = left / len(need)
        for s in sorted(need, key=lambda x: need[x]):
            g = min(part, need[s])
            got[s] += g
            need[s] -= g
            left -= g
        need = {s: x for s, x in need.items() if x > 1e-9}
    return got


@dataclass
class RunContext:
    corpus: Corpus
    v_star: float            # volume target: spans per period at the collector
    cap: float               # collector hard cap: spans per period
    oracle: Calibrator | None
    seed: int


class RequestState:
    """Per-request state that rides in baggage (plus a few bookkeeping fields)."""
    __slots__ = ("trace_id", "route", "cls", "budget", "budget0", "budget_by_host",
                 "deadline", "head_keep", "head_p", "flag", "credit_used", "plan_u", "kept_n", "rec_cands")

    def __init__(self, trace_id: int, route: str, cls: str):
        self.trace_id = trace_id
        self.route = route
        self.cls = cls
        self.budget = 0
        self.budget0 = 0
        self.budget_by_host = None
        self.deadline = math.inf
        self.head_keep = False
        self.head_p = 1.0
        self.flag = False            # response-path flag: a span of this request was kept
        self.credit_used = 0         # credit / reserve spans this request has used
        self.plan_u = 0.0            # the trace's plan value (plan_coin = trace), drawn at the root
        self.kept_n = 0              # records: spans of this request kept so far
        self.rec_cands = []          # records: its interior spans not kept, waiting for the request's end


class Sampler:
    name = "base"
    record_cost = 0.1       # cost of a compact root record, in span units (budget arms set it from config)

    def start_run(self, ctx: RunContext) -> None:
        self.ctx = ctx
        self.rng = random.Random(ctx.seed)
        self._diag: list[dict] = []

    def on_root_start(self, span: Span, req: RequestState, t: float) -> None:
        pass

    def on_start(self, span: Span, req: RequestState, t: float) -> None:
        pass

    def on_end(self, span: Span, req: RequestState, t: float) -> tuple[bool, float, str]:
        raise NotImplementedError

    def flush_period(self, period: int) -> list[tuple[int, float, str]]:
        return []

    def take_releases(self) -> list[tuple[int, bool, float, str]]:
        """Decisions for spans the arm deferred ("defer" from on_end) that it has
        now resolved: (idx, keep, p, reason).  Drained by the replay after every
        on_end, at the current time (tail-based arms decide at the root's end)."""
        return []

    def finish(self) -> list[tuple[int, bool, float, str]]:
        """Resolve whatever is still deferred when the replay ends."""
        return []

    def on_period_end(self, period: int, collector_volume: float) -> None:
        pass

    def diagnostics(self) -> list[dict]:
        return self._diag


# ---------------------------------------------------------------------------
# The chosen mechanism
# ---------------------------------------------------------------------------

@dataclass
class BudgetConfig:
    n_need: float = 15.0            # fixed N_need: outliers kept at p = 1 per (service, period) before p decays
    n_need_mode: str = "fixed"      # fixed | relative  (relative: max(n_min, floor(n_need_frac V* / services)))
    n_need_frac: float = 0.2
    n_min: int = 3
    p_rule: str = "linear"          # const | linear | sqrt | quadratic   (growth with size of miss)
    alpha: float = 0.5              # refill damping
    calib_q: float = 0.95           # calibration percentile for T_i
    calib_window: int = 2           # periods of kept spans used for calibration
    table_mode: str = "window"      # window (today) | rate: the threshold table indexed by the service's arrival rate (item 3)
    rate_alpha: float = 0.1         # table_mode rate: the entry's update weight per period
    rate_ratio: float = 2 ** 0.5    # table_mode rate: a bucket per this factor in the arrival rate
    records: str = "none"           # none | interior_kept: a dropped interior span of a request with a kept span leaves as a record
    ckpt_record_cost: float = 81 / 564   # a record's cost in spans: its OTLP bytes (ids, times, _br) against a kept span's
    table_smooth: int = 6           # the published b: mean of the last K calibrations (1: the latest alone); the freeze is kept;
                                    # 6 since 2026-11-26 (the smoothing study; 1 was today's 5-second recalculation)
    min_class_samples: int = 20     # class key falls back to the route key below this
    use_class: bool = True          # key T_i by (service, root, class) rather than (service, root)
    plan: str = "uniform"           # uniform | sqrt   (ordinary-span plan weights)
    plan_fill: float = 0.5          # ordinary spend per request = plan_fill * (B - expected outlier spend)
    escalation: str = "none"        # none | deadline | duration_sum
    escalate_bypass_budget: bool = False   # escalated spans skip the request budget (host pool still applies)
    budget_scope: str = "shared"    # shared: one counter per request; local: per (request, host)
    keep_parent: bool = False       # also keep the parent of a kept outlier
    keep_parent_anchor: bool = True  # keep_parent: also its checkpoint anchor (the caller's server span) when the parent is a
                                     # client span, as the live agent does (keep_parent_anchor)
    parent_record: bool = False     # 2026-11-30 (a): a kept outlier's parent (the caller's client span) leaves as a record (ids,
                                    # times, kind, name, status; reason parent_record) at ckpt_record_cost when its own decision does
                                    # not keep it as a full span: keep_parent's force without the anchor, the forced span reduced to
                                    # a record; charged as the checkpoint records are (record_charge)
    late_root: bool = False         # 2026-11-30 (b): the root span of a request whose root duration exceeds its route's SLO is
                                    # always kept at p = 1 (reason late_root), outside the shares like the pinned root
    unbounded: bool = False         # threshold-only: no budget, no pool, N_need = inf
    filter_on: bool = False         # the in-service filter is deployed: a rise of a service's ordinary plan rate takes effect one
                                    # period after it is published (the filter, one table stale, then never drops a span the agent
                                    # keeps); cuts and the outlier allowances apply at once
    calib_source: str = "kept"      # kept | plan | frozen | oracle   (see module docstring)
    table: str | None = None        # deprecated alias: "oracle" -> calib_source oracle, "calibrated" -> kept
    freeze_trigger: str = "rate"    # frozen source: rate (outlier rate vs healthy rate) | count (over N_need)
    freeze_rate_mult: float = 2.0   # freeze when the period's outlier rate >= mult x the service's healthy rate
    freeze_rate_floor: float = 0.01 # the healthy rate is taken as at least this
    freeze_ewma: float = 0.3        # smoothing of the healthy outlier rate (updated while not frozen)
    freeze_release: int = 3         # rate trigger: released at the k-th consecutive period below it (1: Stage 2c)
    freeze_arm_periods: int = 0     # 2026-11-29 (a): the healthy rate is learned only from periods in which the service has a
                                    # threshold, and the rate trigger cannot arm before this many such periods (0: as before)
    freeze_release_ratio: float = 0.0   # 2026-11-29 (b): while frozen, the service's threshold is recomputed from fresh samples; within
                                    # this ratio of the frozen one for freeze_release_periods periods -> released and adopted; beyond
                                    # it -> stays frozen (the quiet release does not apply).  0: off
    freeze_release_periods: int = 6
    cold_prior: str = "none"        # none | equal  (T_i before the first calibrated period, see module docstring)
    outlier_margin: float = 0.1     # duration trigger: outlier only when duration > (1 + m) T_i; Stage 2c default
    outlier_trigger: str = "own"    # own | duration  (Stage 2d: own time against the own-time share; see module docstring)
    own_margin: float = 0.1         # own trigger: outlier only when own > (1 + m) b_i (exp15)
    own_measure: str = "handler"    # handler | within_service  (own trigger and calibration; see module docstring)
    plan_coin: str = "span"         # span | trace  (trace-consistent plan coin, exp16)
    coin_source: str = "rng"        # rng | span: every other draw (the budget's fraction, the outlier coin beyond N_need, the
                                    # credit coin) from the seeded stream, or from the deciding span's id (the filter's setting)
    n_need_decay: float = 0.0       # 0: N_need counters reset every period; d > 0: multiplied by d instead (exp16)
    n_need_healthy: bool = False    # N_need and the frozen trigger count misses beyond the healthy over-T rate
    root_policy: str = "pin"        # pin | on_demand | record | plan  (see module docstring)
    root_flag_on: str = "outlier"   # outlier: outlier/escalate/parent keeps raise the flag; any: plan keeps too
    record_cost: float = 0.1        # a root record costs this fraction of a span
    outlier_credit: str = "none"    # none | credit | reserve  (see module docstring)
    credit_frac: float = 0.2        # c: fraction of the host's per-period pool
    credit_k: int = 2               # at most this many credit / reserve spans per request
    credit_low_water: float = 0.25  # below this fraction of the allowance the miss coin applies
    initial_budget: float = 3.0     # per-request budget before the first refill
    initial_plan_p: float = 0.15    # ordinary-span rate before the first plan
    pool_factor: float = 1.0        # host pool = pool_factor * V* * host share
    # the budget-rule study (2026-11-26): how outliers meet the budget, and how the host pools are sized
    outlier_policy: str = "nneed"   # nneed: today's rule | first: every outlier kept at p = 1 while its host's pool (its
                                    # share of the period's target) has room, neither N_need nor the request budget applies
                                    # to outliers, the plan fills the rest | nneed_when_ahead: today's N_need coin only while
                                    # the host's spend is ahead of pace within the period
    pool_follow_demand: bool = False  # each period the hosts' pools are reassigned in proportion to last period's outlier
                                      # demand (outliers detected per host), total unchanged, pool_demand_floor share each
    pool_demand_floor: float = 0.05
    # the per-service budget (2026-11-26 22:20 EST): see BudgetSampler._decide_share and _share_plan
    budget_split: str = "pool"      # pool (today) | slo | volume | equal: one share of the target per service
    borrow: str = "none"            # none | across | save | overdraft | across+save (per-service budget only)
    borrow_floor: int = 20           # across: the ordinary spans per period a lender keeps
    lend_outliers_first: bool = False   # a service's own outliers come before what it lends (lending takes ordinary spans only)
    lend_keep: str = "frac"            # frac | max: with borrow_floor_frac > 0 a lender keeps that fraction of its share (frac),
                                       # or the larger of borrow_floor spans and that fraction (max)
    overdraft_limit: str = "none"      # none | headroom: all services' overdraft room together at most cap - V* per period
    record_charge: str = "common"      # common | service: a record is charged to the budget as a whole (its expected cost per
                                       # period comes off V* before the split, as the roots'), or to its own service's share
    borrow_floor_frac: float = 0.0   # > 0: every service's ordinary sample keeps this fraction of its share (borrowers too),
                                     # and a lender keeps its outlier demand plus this fraction (replaces borrow_floor)
    borrow_periods: int = 2          # save: periods an unspent share is kept; overdraft: periods of share spent ahead
    b_min: float = 0.05             # B below 1 means most requests get budget 0 (root only)
    b_max: float = 64.0
    rate_ewma: float = 0.5          # smoothing of expected requests / counts
    ordinary_floor: float = 0.05    # ordinary spend never below this fraction of B (of V* when unbounded)
    # bytes accounting (2026-12-07, per-service budget only): unit bytes charges every keep its wire bytes (model.entry_bytes, plus
    # its SDK batch's framing for the first kept entry of the batch) and takes V* and the cap in bytes: the shares, the outlier
    # demand and the cut, the ordinary allowance and rate (bytes kept over bytes seen), the records, the roots and the client spans
    # off V*, the request budget B and the volume split's weights are all in bytes; the counts that stay counts (N_need's share of
    # V*, B's start and bounds, the lender's floor borrow_floor) are converted at span_bytes bytes per span
    unit: str = "span"              # span | bytes
    span_bytes: float = 565.0       # bytes per span unit (today's 12 % budget: 780 kB per 5-s period over 1380 span units)

    def __post_init__(self) -> None:
        if self.table is not None:
            self.calib_source = "oracle" if self.table == "oracle" else "kept"
        self.table = "oracle" if self.calib_source == "oracle" else "calibrated"
        if self.calib_source not in CALIB_SOURCES:
            raise ValueError(f"unknown calib_source {self.calib_source}; choose from {CALIB_SOURCES}")
        if self.root_policy not in ROOT_POLICIES:
            raise ValueError(f"unknown root_policy {self.root_policy}; choose from {ROOT_POLICIES}")
        if self.root_flag_on not in ("outlier", "any"):
            raise ValueError(f"unknown root_flag_on {self.root_flag_on}")
        if self.outlier_credit not in CREDIT_POLICIES:
            raise ValueError(f"unknown outlier_credit {self.outlier_credit}; choose from {CREDIT_POLICIES}")
        if self.n_need_mode not in ("fixed", "relative"):
            raise ValueError(f"unknown n_need_mode {self.n_need_mode}")
        if self.freeze_trigger not in ("rate", "count"):
            raise ValueError(f"unknown freeze_trigger {self.freeze_trigger}")
        if self.freeze_release < 1:
            raise ValueError("freeze_release must be >= 1")
        if self.freeze_arm_periods < 0 or self.freeze_release_ratio < 0 or self.freeze_release_periods < 1:
            raise ValueError("freeze_arm_periods >= 0, freeze_release_ratio >= 0, freeze_release_periods >= 1")
        if 0 < self.freeze_release_ratio < 1:
            raise ValueError("freeze_release_ratio is a ratio >= 1")
        if self.cold_prior not in PRIORS:
            raise ValueError(f"unknown cold_prior {self.cold_prior}; choose from {PRIORS}")
        if self.outlier_margin < 0.0:
            raise ValueError("outlier_margin must be >= 0")
        if self.outlier_trigger not in OUTLIER_TRIGGERS:
            raise ValueError(f"unknown outlier_trigger {self.outlier_trigger}; choose from {OUTLIER_TRIGGERS}")
        if self.own_margin < 0.0:
            raise ValueError("own_margin must be >= 0")
        if self.own_measure not in OWN_MEASURES:
            raise ValueError(f"unknown own_measure {self.own_measure}; choose from {OWN_MEASURES}")
        if self.own_measure != "handler" and self.outlier_trigger != "own":
            raise ValueError("own_measure within_service is a measure of the own trigger")
        if self.plan_coin not in PLAN_COINS:
            raise ValueError(f"unknown plan_coin {self.plan_coin}; choose from {PLAN_COINS}")
        if self.coin_source not in COIN_SOURCES:
            raise ValueError(f"unknown coin_source {self.coin_source}; choose from {COIN_SOURCES}")
        if not 0.0 <= self.n_need_decay < 1.0:
            raise ValueError("n_need_decay must be in [0, 1)")
        if int(self.table_smooth) < 1:
            raise ValueError("table_smooth must be >= 1")
        if self.table_mode not in ("window", "rate"):
            raise ValueError(f"unknown table_mode {self.table_mode}")
        if not 0.0 < self.rate_alpha <= 1.0 or self.rate_ratio <= 1.0:
            raise ValueError("rate_alpha must be in (0, 1] and rate_ratio > 1")
        if self.records not in RECORD_RULES:
            raise ValueError(f"unknown records {self.records}; choose from {RECORD_RULES}")
        if self.records != "none" and self.budget_split == "pool" and not self.unbounded:
            raise ValueError("records need the per-service budget (budget_split slo | volume | equal) or the unbounded arm")
        if self.records != "none" and self.budget_split == "pool" and self.record_charge != "common":
            raise ValueError("the unbounded arm has no shares: record_charge must be common")
        if not 0.0 < self.ckpt_record_cost <= 1.0:
            raise ValueError("ckpt_record_cost must be in (0, 1]")
        if self.outlier_policy not in OUTLIER_POLICIES:
            raise ValueError(f"unknown outlier_policy {self.outlier_policy}; choose from {OUTLIER_POLICIES}")
        if not 0.0 <= self.pool_demand_floor < 1.0:
            raise ValueError("pool_demand_floor must be in [0, 1)")
        if self.budget_split not in BUDGET_SPLITS:
            raise ValueError(f"unknown budget_split {self.budget_split}; choose from {BUDGET_SPLITS}")
        if self.borrow not in BORROW_RULES:
            raise ValueError(f"unknown borrow {self.borrow}; choose from {BORROW_RULES}")
        if self.borrow != "none" and self.budget_split == "pool":
            raise ValueError("borrow applies to the per-service budget (budget_split slo | volume | equal)")
        if self.budget_split != "pool" and self.unbounded:
            raise ValueError("the per-service budget is a budget: not with unbounded")
        if self.record_charge not in ("service", "common"):
            raise ValueError(f"unknown record_charge {self.record_charge}; service or common")
        if self.lend_keep not in ("frac", "max"):
            raise ValueError(f"unknown lend_keep {self.lend_keep}; frac or max")
        if self.overdraft_limit not in ("none", "headroom"):
            raise ValueError(f"unknown overdraft_limit {self.overdraft_limit}; none or headroom")
        if not 0.0 <= self.borrow_floor_frac < 1.0:
            raise ValueError("borrow_floor_frac must be in [0, 1)")
        if self.borrow_floor < 0 or self.borrow_periods < 1:
            raise ValueError("borrow_floor must be >= 0 and borrow_periods >= 1")
        if self.unit not in ("span", "bytes"):
            raise ValueError(f"unknown unit {self.unit}; span or bytes")
        if self.unit == "bytes" and (self.budget_split == "pool" or self.filter_on or self.escalation != "none" or self.span_bytes <= 0):
            raise ValueError("unit bytes needs the per-service budget (budget_split != pool), no in-service filter, no escalation "
                             "(its keeps go through the host pools in span units) and span_bytes > 0")


def _growth(rule: str):
    if rule == "const":
        return lambda miss: 1.0
    if rule == "linear":
        return lambda miss: 1.0 + miss
    if rule == "sqrt":
        return lambda miss: 1.0 + math.sqrt(miss)
    if rule == "quadratic":
        return lambda miss: (1.0 + miss) ** 2
    raise ValueError(f"unknown p rule {rule}")


class BudgetSampler(Sampler):
    name = "chosen"

    def __init__(self, cfg: BudgetConfig | None = None, name: str | None = None):
        self.cfg = cfg or BudgetConfig()
        if name:
            self.name = name
        self._g = _growth(self.cfg.p_rule)

    # -- lifecycle ---------------------------------------------------------
    def start_run(self, ctx: RunContext) -> None:
        super().start_run(ctx)
        cfg, corpus = self.cfg, ctx.corpus
        self._cur, self._draw = 0, 0
        if cfg.coin_source == "span":
            self.rng = SpanCoins(self)
        self.calibrated = cfg.calib_source != "oracle"
        self._within = cfg.own_measure == "within_service"
        self.cal = Calibrator(corpus.graph, corpus.routes_slo, q=cfg.calib_q, smooth=cfg.table_smooth,
                              rate_index=cfg.table_mode == "rate", rate_alpha=cfg.rate_alpha, rate_ratio=cfg.rate_ratio,
                              min_class_samples=cfg.min_class_samples,
                              window=cfg.calib_window, use_class=cfg.use_class,
                              prior=cfg.cold_prior if self.calibrated else "none", within=self._within)
        if not self.calibrated and ctx.oracle is None:
            raise ValueError("oracle table requested but none provided")
        if not self.calibrated and ctx.oracle.within != self._within:
            raise ValueError("the oracle table is on another own_measure")
        self.record_cost = cfg.record_cost
        self.ckpt_record_cost = cfg.ckpt_record_cost
        self.unit = cfg.unit
        self._ub = cfg.unit == "bytes"
        self._per_span = cfg.span_bytes if self._ub else 1.0       # bytes (or units) per span: converts the counts of a span unit
        if self._ub and not getattr(corpus, "wire_sizes", False):
            raise ValueError("unit bytes needs a corpus with wire sizes")
        self._paid: set[int] = set()                    # bytes: the SDK batches whose framing a kept entry already paid
        self._flag_reasons = ({"outlier", "escalate", "parent", "credit", "reserve"} if cfg.root_flag_on == "outlier"
                              else {"outlier", "escalate", "parent", "credit", "reserve", "plan"})
        n_svc = max(1, len(corpus.services()))
        if cfg.unbounded or (cfg.n_need_mode == "fixed" and math.isinf(cfg.n_need)):
            self.n_need = math.inf
        elif cfg.n_need_mode == "relative":
            self.n_need = float(max(cfg.n_min, math.floor(cfg.n_need_frac * ctx.v_star / self._per_span / n_svc)))
        else:
            self.n_need = float(cfg.n_need)
        self.hosts = list(corpus.hosts)
        self.skew = corpus.host_skew
        self.slo = corpus.routes_slo
        self.spans = corpus.spans
        self.B = cfg.initial_budget * self._per_span
        self.R_exp: float | None = None
        self.out_exp: float = 0.0
        self.N_exp: dict[str, float] = {}
        self._share = {h: 1.0 / max(1, len(self.hosts)) for h in self.hosts}
        self._pool_full = {h: math.inf if cfg.unbounded else max(1, round(cfg.pool_factor * ctx.v_star * self._share[h]))
                           for h in self.hosts}
        self._pool: dict[str, float] = {}
        self._allow: dict[str, float] = {}          # credit / reserve left per host this period
        self._allow_total: dict[str, float] = {}
        self._set_pools()
        self._plan_p: dict[str, float] = {}         # the ordinary rates the decisions use
        self._plan_pub: dict[str, float] = {}       # the rates as published (what the in-service filter polls); = _plan_p unless filter_on
        self._plan_prev_pub: dict[str, float] = {}  # ... as published at the previous period's end
        self._plan_scale: dict[str, float] = {}     # per host: plan-rate factor repaying last period's credit
        self._svc_host: dict[str, str] = {}
        self._esc: dict[int, bool] = {}
        self._elapsed: dict[int, float] = {}
        self._forced: set[int] = set()
        self._frozen: set[str] = set()
        self.rec_exp: float | None = None            # records: EWMA of their cost per period (off V* before the split, or
                                                     # off the unbounded arm's plan target)
        self._healthy_rate: dict[str, float] = {}
        self._quiet: dict[str, int] = {}             # frozen services: consecutive periods below the trigger
        self._thr_periods: dict[str, int] = {}       # freeze_arm_periods: periods in which the service had a threshold
        self._ratio_within: dict[str, int] = {}      # freeze_release_ratio: consecutive frozen periods with the fresh threshold within R
        self._ratio_log: list[tuple[int, str, float, bool]] = []   # (period, service, fresh / frozen threshold, released now)
        self._period_now = 0
        self._period_idx = 0                         # the current period's index (pace of the spend)
        if cfg.budget_split != "pool":
            self._share_init()
        self._t = corpus.t0
        self._reset_counters()
        self._exhausted_reason = ""

    def _reset_counters(self) -> None:
        self._nseen: dict[str, int] = {}     # outliers counted by the N_need rule (kept or coin-dropped)
        self._ndet: dict[str, int] = {}      # outliers detected (including those refused by budget / pool)
        self._ndet_host: dict[str, int] = {}  # the same per host: the outlier demand the pools may follow
        self._spans_svc: dict[str, int] = {}
        self._releases: list = []                       # records released at a request's end, drained by the replay
        self._rec_n, self._rec_cost = 0, 0.0             # records and their cost this period
        self._spans_host: dict[str, int] = {}
        self._requests = 0
        self._kept_outlier = 0
        self._kept_total = 0
        self._kept_by_reason: dict[str, int] = {}
        self._debt: dict[str, int] = {}
        self._cli_kept = 0                           # client spans kept outside the shares this period (off V* before the split)
        self._kept_b: dict[str, float] = {}          # bytes: the bytes kept per reason this period (roots, parents off V*)
        self._bytes_svc: dict[str, float] = {}       # bytes: the bytes seen per service (the volume split's weights)

    def _set_pools(self) -> None:
        """Split each host's per-period pool into the main pool and the credit /
        reserve allowance according to the credit policy."""
        cfg = self.cfg
        for h, full in self._pool_full.items():
            if cfg.unbounded or not math.isfinite(full):
                self._pool[h], self._allow[h], self._allow_total[h] = math.inf, 0.0, 0.0
            elif cfg.outlier_credit == "reserve":
                res = cfg.credit_frac * full
                self._pool[h] = max(1, round(full - res))
                self._allow[h] = self._allow_total[h] = res
            elif cfg.outlier_credit == "credit":
                self._pool[h] = full
                self._allow[h] = self._allow_total[h] = cfg.credit_frac * full
            else:
                self._pool[h], self._allow[h], self._allow_total[h] = full, 0.0, 0.0

    # -- baggage -------------------------------------------------------------
    def on_root_start(self, span: Span, req: RequestState, t: float) -> None:
        self._cur, self._draw = span.span_id, 0
        self._requests += 1
        req.flag = False
        req.credit_used = 0
        if self.cfg.unbounded:
            req.budget = req.budget0 = 1 << 30
        else:
            b = int(self.B)
            if self.rng.random() < self.B - b:
                b += 1
            req.budget = req.budget0 = max(1, b)
        if self.cfg.plan_coin == "trace":
            req.plan_u = self.rng.random()          # drawn only for the trace coin: the default stream is unchanged
        if self.cfg.budget_scope == "local":
            req.budget_by_host = {}
        if self.cfg.escalation == "deadline":
            req.deadline = span.start + self.skew.get(span.host, 0.0) + self.slo.get(span.route, math.inf)
        elif self.cfg.escalation == "duration_sum":
            self._elapsed[span.idx] = 0.0

    def on_start(self, span: Span, req: RequestState, t: float) -> None:
        pol = self.cfg.escalation
        if pol == "none" or span.parent_idx < 0:
            return
        parent = self.spans[span.parent_idx]
        if pol == "duration_sum":
            # elapsed time carried in baggage: the caller's elapsed at its own
            # start plus the time it spent (on its own clock) before this call
            el = self._elapsed.get(parent.idx, 0.0) + max(0.0, span.start - span.transit - parent.start)
            self._elapsed[span.idx] = el
        if self._esc.get(parent.idx):
            self._esc[span.idx] = True
            return
        T = self._lookup(span)
        if T is None:
            return
        if pol == "deadline":
            remaining = req.deadline - (span.start + self.skew.get(span.host, 0.0))
        else:
            remaining = self.slo.get(span.route, math.inf) - self._elapsed[span.idx]
        if remaining < T:
            self._esc[span.idx] = True

    # -- the decider -----------------------------------------------------------
    def _lookup_key(self, route: str, cls: str, service: str) -> float | None:
        if not self.calibrated:
            return self.ctx.oracle.lookup(route, cls, service)
        return self.cal.lookup(route, cls, service)

    def _lookup(self, span: Span) -> float | None:
        return self._lookup_key(span.route, span.req_class, span.service)

    def _lookup_b(self, span: Span) -> float | None:
        """The own-time share (stage budget) of the span's service, same fallback as T."""
        if not self.calibrated:
            return self.ctx.oracle.lookup_b(span.route, span.req_class, span.service)
        return self.cal.lookup_b(span.route, span.req_class, span.service)

    def _observe(self, span: Span, p: float, reason: str) -> None:
        """Feed the calibrator according to the configured source.  `p` is the
        probability with which this observation was selected."""
        if not self.calibrated:
            return
        if self.cfg.calib_source == "plan" and reason not in ("plan", "root"):
            return
        if span.kind == "client":                # the caller's view of a call: the central calibrates server spans only
            return
        self.cal.observe(span, p)

    def _exhausted(self, span: Span, req: RequestState, skip_budget: bool = False) -> bool:
        if self.cfg.unbounded:
            return False
        if not skip_budget:
            if self.cfg.budget_scope == "local":
                if req.budget_by_host.get(span.host, req.budget0) <= 0:
                    self._exhausted_reason = "budget"
                    return True
            elif req.budget <= 0:
                self._exhausted_reason = "budget"
                return True
        if self._pool.get(span.host, math.inf) <= 0:
            self._exhausted_reason = "pool"
            return True
        return False

    def _account(self, span: Span, req: RequestState, p: float, reason: str) -> tuple[bool, float, str]:
        """Bookkeeping shared by every keep: counters, calibration, flag, stamp."""
        self._kept_total += 1
        self._kept_by_reason[reason] = self._kept_by_reason.get(reason, 0) + 1
        if reason != "plan":
            self._kept_outlier += 1
        self._observe(span, p, "outlier" if reason in ("credit", "reserve") else reason)
        if span.parent_idx >= 0:
            if reason in self._flag_reasons:
                req.flag = True
            return True, p, reason
        # a root kept as an ordinary span: under the record policy its duration
        # reaches the collector either way (record or full span), so the stamp is 1
        return True, (1.0 if self.cfg.root_policy == "record" else p), reason

    def _spend(self, span: Span, req: RequestState, p: float, reason: str, skip_budget: bool = False) -> tuple[bool, float, str]:
        bypass = skip_budget or (reason == "escalate" and self.cfg.escalate_bypass_budget)
        if self._exhausted(span, req, skip_budget=bypass):
            return False, p, self._exhausted_reason
        if not self.cfg.unbounded:
            if not bypass:
                if self.cfg.budget_scope == "local":
                    req.budget_by_host[span.host] = req.budget_by_host.get(span.host, req.budget0) - 1
                else:
                    req.budget -= 1
            self._pool[span.host] = self._pool.get(span.host, math.inf) - 1
        return self._account(span, req, p, reason)

    def _try_credit(self, span: Span, req: RequestState, miss: float, refusal: str) -> tuple[bool, float, str]:
        """An outlier refused by the request budget or the host pool: keep it on
        credit / from the reserve if eligible, else report the refusal."""
        cfg = self.cfg
        pol = cfg.outlier_credit
        svc = span.service
        if pol == "none" or self._nseen.get(svc, 0) >= self.n_need:        # (a) only while under N_need
            return False, 0.0, refusal
        if req.credit_used >= cfg.credit_k:                                   # (c) at most k per request
            return False, 0.0, "credit_k"
        left = self._allow.get(span.host, 0.0)
        if left < 1.0:
            return False, 0.0, f"{pol}_exhausted"
        p = 1.0
        if left < cfg.credit_low_water * self._allow_total.get(span.host, 0.0):   # (b) scarce: miss coin, errors first
            p = 1.0 if not span.status_ok else min(1.0, max(0.05, miss))
            if p < 1.0 and self.rng.random() >= p:
                return False, p, "credit_coin"
        self._allow[span.host] = left - 1.0
        req.credit_used += 1
        if pol == "credit":
            self._debt[span.host] = self._debt.get(span.host, 0) + 1
        self._nseen[svc] = self._nseen.get(svc, 0) + 1
        return self._account(span, req, p, pol)

    def _keep_root(self, span: Span, reason: str = "root") -> tuple[bool, float, str]:
        """Pinned root: kept at p = 1, outside the request budget and the host pool (late_root: the same, reason late_root)."""
        self._kept_total += 1
        self._kept_by_reason[reason] = self._kept_by_reason.get(reason, 0) + 1
        self._pay(span, reason, self._price(span, reason))
        self._observe(span, 1.0, "root")
        return True, 1.0, reason

    def _decide_root(self, span: Span, req: RequestState) -> tuple[bool, float, str]:
        if self.cfg.late_root and span.duration > self.slo.get(span.route, math.inf):   # (b): a request over its SLO keeps its root
            return self._keep_root(span, "late_root")
        pol = self.cfg.root_policy
        if pol == "pin":
            return self._keep_root(span)
        self._spans_svc[span.service] = self._spans_svc.get(span.service, 0) + 1    # the root service gets a plan rate
        self._seen_bytes(span, 1)
        if pol in ("on_demand", "record") and req.flag:
            return self._keep_root(span)
        keep, p, reason = self._decide_span(span, req)
        if keep or pol != "record":
            return keep, p, reason
        # record policy: the full root was not kept, the compact record goes instead
        self._kept_by_reason["root_record"] = self._kept_by_reason.get("root_record", 0) + 1
        return True, 1.0, "root_record"

    def _outlier_test(self, span: Span) -> tuple[bool, float]:
        """Is the span an outlier, and by how much does it miss its threshold (>= 0)?"""
        cfg = self.cfg
        if cfg.outlier_trigger == "own":
            b = self._lookup_b(span)
            if b is None:                   # cold start: plan sampling only
                return False, 0.0
            own = span.own + span.wait if self._within else span.own
            miss = (own - b) / b
            outlier = miss > cfg.own_margin or not span.status_ok         # own time over its share
        else:
            T = self._lookup(span)
            if T is None:                   # cold start: plan sampling only
                return False, 0.0
            miss = (span.duration - T) / T
            outlier = miss > cfg.outlier_margin or not span.status_ok      # margin 0: the plain over-T rule
        return outlier, max(0.0, miss)

    def _force_parent(self, span: Span) -> None:
        """keep_parent: the kept outlier's parent (the caller's CLIENT span when the corpus has them) and, with
        keep_parent_anchor, its checkpoint anchor (the caller's server span), as the live agent forces them."""
        p = span.parent_idx
        self._forced.add(p)
        par = self.spans[p]
        if self.cfg.keep_parent and self.cfg.keep_parent_anchor and not self.cfg.parent_record and par.kind == "client" and par.parent_idx >= 0:
            self._forced.add(par.parent_idx)

    def _parent_record(self, span: Span) -> tuple[bool, float, str]:
        """parent_record: the forced parent of a kept outlier leaves as a record (what the agent's makeRecord keeps: ids, times,
        kind, name, status) at ckpt_record_cost, charged as the checkpoint records are (record_charge); it is neither a calibration
        sample nor a flag, and it does not count in kept_total (as a ckpt_record)."""
        c = self._price(span, "parent_record") if self._ub else self.cfg.ckpt_record_cost
        self._pay(span, "parent_record", c)
        self._kept_by_reason["parent_record"] = self._kept_by_reason.get("parent_record", 0) + 1
        if self.cfg.budget_split != "pool":
            if self.cfg.record_charge == "service":
                self._sh_spent[span.service] = self._sh_spent.get(span.service, 0) + c
            self._sh_rec[span.service] = self._sh_rec.get(span.service, 0.0) + c
        self._rec_n += 1
        self._rec_cost += c
        return True, 1.0, "parent_record"

    def _decide_span(self, span: Span, req: RequestState) -> tuple[bool, float, str]:
        """The Decide(...) of the plan: reads the span, the baggage and the
        per-period counters only."""
        cfg = self.cfg
        svc = span.service
        if self._esc and self._esc.get(span.idx):
            return self._spend(span, req, 1.0, "escalate")
        if (cfg.keep_parent or cfg.parent_record) and span.idx in self._forced:
            self._forced.discard(span.idx)
            if cfg.parent_record:                  # the forced parent leaves as a record
                return self._parent_record(span)
            if cfg.budget_split != "pool":        # outside the shares: its expected count comes off V* before the split
                return self._share_spend(span, req, 1.0, "parent", charge=False)
            return self._spend(span, req, 1.0, "parent")
        if cfg.budget_split != "pool":
            return self._decide_share(span, req)
        outlier, miss = self._outlier_test(span)
        if outlier:
            self._ndet[svc] = self._ndet.get(svc, 0) + 1
            self._ndet_host[span.host] = self._ndet_host.get(span.host, 0) + 1
            if cfg.outlier_policy == "first":
                # outliers first: kept while the host's share of the target has room; no N_need, no request budget
                if self._pool.get(span.host, math.inf) <= 0:
                    return False, 0.0, "pool"
                self._nseen[svc] = self._nseen.get(svc, 0) + 1
                keep, p, reason = self._spend(span, req, 1.0, "outlier", skip_budget=True)
                if keep and (cfg.keep_parent or cfg.parent_record) and span.parent_idx >= 0:
                    self._force_parent(span)
                return keep, p, reason
            if self._exhausted(span, req):
                return self._try_credit(span, req, miss, self._exhausted_reason)
            n = self._nseen.get(svc, 0) + 1
            self._nseen[svc] = n
            if cfg.n_need_healthy:
                # misses beyond what the service's healthy over-T rate predicts for the spans seen so far
                h = self._healthy_rate.get(svc)
                if h is not None and h > 0.0:
                    n = max(1.0, n - h * self._spans_svc.get(svc, 0))
            coin = cfg.outlier_policy != "nneed_when_ahead" or self._ahead_of_pace(span.host)
            p = 1.0 if (n <= self.n_need or not coin) else min(1.0, self.n_need / n * self._g(miss))
            if p < 1.0 and self.rng.random() >= p:
                return False, p, "outlier_coin"
            keep, p, reason = self._spend(span, req, p, "outlier")
            if keep and (cfg.keep_parent or cfg.parent_record) and span.parent_idx >= 0:
                self._force_parent(span)
            return keep, p, reason
        p = self._plan_p.get(svc, cfg.initial_plan_p) * self._plan_scale.get(span.host, 1.0)
        if cfg.plan_coin in ("trace", "trace_hash"):
            if p <= 0.0 or self._plan_u(req) >= p:     # the trace's value: a sampled request keeps its ordinary spans together
                return False, p, "plan_coin"
        elif cfg.plan_coin == "hash":
            if p <= 0.0 or (p < 1.0 and coin_u(span.span_id) >= p):
                return False, p, "plan_coin"
        elif p <= 0.0 or (p < 1.0 and self.rng.random() >= p):
            return False, p, "plan_coin"
        return self._spend(span, req, p, "plan")

    # -- bytes accounting ----------------------------------------------------------------------------------------------------
    def _price(self, span: Span, reason: str) -> float:
        """A keep's charge: 1 span unit, or (unit bytes) its wire bytes with its batch's framing when no kept entry of the batch
        paid it yet (_pay marks it paid once the keep is certain)."""
        if not self._ub:
            return 1.0
        b = entry_bytes(span, reason)
        if span.batch >= 0 and span.batch not in self._paid:
            b += span.frame
        return b

    def _pay(self, span: Span, reason: str, c: float) -> None:
        if self._ub:
            if span.batch >= 0:
                self._paid.add(span.batch)
            self._kept_b[reason] = self._kept_b.get(reason, 0.0) + c

    def _seen_bytes(self, span: Span, n: int) -> None:
        if self._ub and n:
            self._bytes_svc[span.service] = self._bytes_svc.get(span.service, 0.0) + n * entry_bytes(span, "plan")

    # -- the per-service budget -----------------------------------------------------------------------------------------------
    def _share_init(self) -> None:
        svcs = list(self.ctx.corpus.services())
        n = max(1, len(svcs))
        v = self.ctx.v_star
        self._sh_base = {s: v / n for s in svcs}       # S_i: the service's share of the period's target
        self._sh_lent = {s: 0.0 for s in svcs}         # across: what the service lends this period (taken from its ordinary sample)
        self._sh_alloc = {s: 0.0 for s in svcs}        # across: what it borrows this period (for outliers)
        self._sh_extra = {s: 0.0 for s in svcs}        # what its outliers may use beyond its own share (borrowed, saved, overdraft)
        self._sh_ord = {s: v / n for s in svcs}        # the ordinary sample's allowance this period
        self._sh_cut = {s: 0.0 for s in svcs}          # non-error outliers with a smaller miss are refused this period
        self._sh_o_exp: dict[str, float] = {}           # EWMA of the outlier demand per period
        self._sh_n_exp: dict[str, float] = {}           # EWMA of the ordinary spans seen per period
        self._sh_bank: dict[str, list] = {s: [] for s in svcs}   # save: [period, amount] of unspent own share
        self._sh_debt = {s: 0.0 for s in svcs}         # overdraft: own share spent ahead, repaid from later ordinary samples
        self._sh_root_exp: float | None = None          # EWMA of the root keeps per period (they stay outside the shares)
        self._sh_r_exp: dict[str, float] = {}           # records: EWMA of each service's record cost per period
        self._sh_par_exp: float | None = None           # keep_parent: EWMA of the forced parents kept per period (off V*)
        self._sh_cli_exp: float | None = None           # EWMA of the client keeps per period (outside the shares, off V*)
        self._sh_nb_exp: dict[str, float] = {}          # bytes: EWMA of the bytes seen per service (the volume split's weights)
        self._sh_reset()

    def _sh_reset(self) -> None:
        self._sh_spent: dict[str, int] = {}
        self._sh_spent_out: dict[str, int] = {}
        self._sh_spent_ord: dict[str, int] = {}
        self._sh_dem: dict[str, int] = {}
        self._sh_err: dict[str, int] = {}
        self._sh_miss: dict[str, list] = {}
        self._sh_seen_ord: dict[str, int] = {}
        self._sh_rec: dict[str, float] = {}

    def _share_spend(self, span: Span, req: RequestState, p: float, reason: str, charge: bool = True) -> tuple[bool, float, str]:
        """A keep under the per-service budget: the request budget as today, then the bookkeeping of _account; `charge`
        False keeps the span outside the shares (a forced parent)."""
        c = self._price(span, reason)
        if self.cfg.budget_scope == "local":
            b = req.budget_by_host.get(span.host, req.budget0)
            if b <= 0:
                return False, p, "budget"
            req.budget_by_host[span.host] = b - c
        else:
            if req.budget <= 0:
                return False, p, "budget"
            req.budget -= c
        svc = span.service
        if charge:
            self._sh_spent[svc] = self._sh_spent.get(svc, 0) + c
        self._pay(span, reason, c)
        return self._account(span, req, p, reason)

    def _decide_share(self, span: Span, req: RequestState) -> tuple[bool, float, str]:
        """Outliers first (errors, then the largest misses), then the ordinary sample, within the service's share."""
        cfg = self.cfg
        svc = span.service
        own = self._sh_base.get(svc, 0.0) - self._sh_lent.get(svc, 0.0)
        spent = self._sh_spent.get(svc, 0)
        if span.dropped_before:            # an in-service filter's dropped ordinary spans: seen by the service (the ordinary rate's denominator)
            self._sh_seen_ord[svc] = self._sh_seen_ord.get(svc, 0) + span.dropped_before * (entry_bytes(span, "plan") if self._ub else 1)
        outlier, miss = self._outlier_test(span)
        if outlier:
            c = self._price(span, "outlier")
            self._ndet[svc] = self._ndet.get(svc, 0) + 1
            self._sh_dem[svc] = self._sh_dem.get(svc, 0) + c
            if not span.status_ok:
                self._sh_err[svc] = self._sh_err.get(svc, 0) + c
            else:
                self._sh_miss.setdefault(svc, []).append((miss, c) if self._ub else miss)
                if miss < self._sh_cut.get(svc, 0.0):
                    return False, 0.0, "cutoff"
            floor = cfg.borrow_floor_frac * self._sh_base.get(svc, 0.0)
            own_o = self._sh_base.get(svc, 0.0) if cfg.lend_outliers_first else own
            if spent >= own_o + self._sh_extra.get(svc, 0.0) - max(0.0, floor - self._sh_spent_ord.get(svc, 0)):
                return False, 0.0, "share"
            keep, p, reason = self._share_spend(span, req, 1.0, "outlier")
            if keep:
                self._sh_spent_out[svc] = self._sh_spent_out.get(svc, 0) + c
                if (cfg.keep_parent or cfg.parent_record) and span.parent_idx >= 0:
                    self._force_parent(span)
            return keep, p, reason
        c = self._price(span, "plan")
        self._sh_seen_ord[svc] = self._sh_seen_ord.get(svc, 0) + c
        p = self._plan_p.get(svc, cfg.initial_plan_p)
        if cfg.plan_coin in ("trace", "trace_hash"):
            if p <= 0.0 or self._plan_u(req) >= p:
                return False, p, "plan_coin"
        elif cfg.plan_coin == "hash":
            if p <= 0.0 or (p < 1.0 and coin_u(span.span_id) >= p):
                return False, p, "plan_coin"
        elif p <= 0.0 or (p < 1.0 and self.rng.random() >= p):
            return False, p, "plan_coin"
        # what is left of the share after the outliers, and the planned ordinary allowance
        floor = cfg.borrow_floor_frac * self._sh_base.get(svc, 0.0)
        s_ord = self._sh_spent_ord.get(svc, 0)
        if s_ord >= self._sh_ord.get(svc, 0.0) or (spent >= own and (s_ord >= floor or spent >= own + self._sh_extra.get(svc, 0.0))):
            return False, p, "share"
        keep, p2, reason = self._share_spend(span, req, p, "plan")
        if keep:
            self._sh_spent_ord[svc] = self._sh_spent_ord.get(svc, 0) + c
        return keep, p2, reason

    def _share_weights(self, svcs: list[str]) -> dict[str, float]:
        split = self.cfg.budget_split
        if split == "volume":
            w = {s: max(0.0, (self._sh_nb_exp if self._ub else self.N_exp).get(s, 0.0)) for s in svcs}
        elif split == "slo":
            acc: dict[str, list] = {}
            for (route, cls, s), bv in (self.cal.b.items() if self.calibrated else ()):
                if bv is not None and bv > 0:
                    acc.setdefault(s, []).append(bv)
            b = {s: sum(v) / len(v) for s, v in acc.items()}
            fill = (sorted(b.values())[len(b) // 2] if b else 1.0)
            w = {s: b.get(s, fill) for s in svcs}
        else:
            w = {s: 1.0 for s in svcs}
        tot = sum(w.values())
        if tot <= 0:
            return {s: 1.0 / max(1, len(svcs)) for s in svcs}
        return {s: x / tot for s, x in w.items()}

    def _share_plan(self, period: int) -> None:
        """The period's bookkeeping against the shares (saving, overdraft) and the next period's shares, lending,
        allowances, miss cutoffs and ordinary rates."""
        cfg, v_star, a = self.cfg, self.ctx.v_star, self.cfg.rate_ewma
        D, F = cfg.borrow_periods, cfg.borrow_floor * self._per_span
        save = cfg.borrow in ("save", "across+save")
        across = cfg.borrow in ("across", "across+save", "across+overdraft")
        over_ok = cfg.borrow in ("overdraft", "across+overdraft")
        frac = cfg.borrow_floor_frac
        svcs = sorted(set(self._sh_base) | set(self._spans_svc))
        # this period's allowances, for the record (base, lent, borrowed, extra for outliers, ordinary allowance)
        cur = {s: (self._sh_base.get(s, 0.0), self._sh_lent.get(s, 0.0), self._sh_alloc.get(s, 0.0), self._sh_extra.get(s, 0.0),
                   self._sh_ord.get(s, 0.0)) for s in svcs}
        kr = self._kept_b if self._ub else self._kept_by_reason
        roots = kr.get("root", 0) + kr.get("late_root", 0)
        self._sh_root_exp = float(roots) if self._sh_root_exp is None else (1 - a) * self._sh_root_exp + a * roots
        common = cfg.record_charge == "common"
        parents = kr.get("parent", 0)
        self._sh_par_exp = float(parents) if self._sh_par_exp is None else (1 - a) * self._sh_par_exp + a * parents
        for s in svcs:
            d, n = self._sh_dem.get(s, 0), self._sh_seen_ord.get(s, 0)
            self._sh_o_exp[s] = float(d) if s not in self._sh_o_exp else (1 - a) * self._sh_o_exp[s] + a * d
            self._sh_n_exp[s] = float(n) if s not in self._sh_n_exp else (1 - a) * self._sh_n_exp[s] + a * n
            rc = self._sh_rec.get(s, 0.0)
            self._sh_r_exp[s] = rc if s not in self._sh_r_exp else (1 - a) * self._sh_r_exp[s] + a * rc
        # this period against its own share (base minus lent): borrowed first, then the bank, then the overdraft
        for s in svcs:
            own = self._sh_base.get(s, 0.0) - self._sh_lent.get(s, 0.0)
            over = self._sh_spent.get(s, 0) - own
            bank = self._sh_bank.setdefault(s, [])
            if over > 0:
                over -= min(over, self._sh_alloc.get(s, 0.0))
                while over > 1e-9 and bank:
                    take = min(over, bank[0][1])
                    bank[0][1] -= take
                    over -= take
                    if bank[0][1] <= 1e-9:
                        bank.pop(0)
                if over_ok:
                    self._sh_debt[s] = self._sh_debt.get(s, 0.0) + max(0.0, over)
            else:
                under = -over
                if over_ok and self._sh_debt.get(s, 0.0) > 0:
                    repay = min(self._sh_debt[s], under)
                    self._sh_debt[s] -= repay
                    under -= repay
                if save and under > 0:
                    bank.append([period, under])
            if save:
                self._sh_bank[s] = [e for e in bank if e[0] > period - D]     # usable for D periods after the one it was left in
        # the next period's shares
        # what stays outside the shares and comes off V* before the split: the roots, the records (record_charge common)
        # and the forced parents (keep_parent), each as its expected amount per period
        off = self._sh_root_exp or 0.0
        if common:
            off += self.rec_exp or 0.0
        off += self._sh_cli_exp or 0.0                  # the client spans kept on the callers' plan rates (outside the shares)
        if cfg.keep_parent:
            off += self._sh_par_exp or 0.0
        v_eff = max(cfg.ordinary_floor * v_star, v_star - off)
        w = self._share_weights(svcs)
        base = {s: v_eff * w[s] for s in svcs}
        alloc = {s: 0.0 for s in svcs}
        lent = {s: 0.0 for s in svcs}
        if across:
            dem = {s: self._sh_dem.get(s, 0) for s in svcs}
            deficit = {s: dem[s] - base[s] for s in svcs if dem[s] > base[s]}
            keep = {s: (F if frac <= 0 else (max(F, frac * base[s]) if cfg.lend_keep == "max" else frac * base[s])) for s in svcs}
            lendable = {s: max(0.0, base[s] - dem[s] - keep[s]) for s in svcs if s not in deficit}
            pool = sum(lendable.values())
            if deficit and pool > 0:
                left, need = pool, dict(deficit)                   # max-min fair: equal parts, capped at each deficit
                while left > 1e-9 and need:
                    part = left / len(need)
                    for s in sorted(need, key=lambda x: need[x]):
                        g = min(part, need[s])
                        alloc[s] += g
                        need[s] -= g
                        left -= g
                    need = {s: x for s, x in need.items() if x > 1e-9}
                used = pool - left
                for s, x in lendable.items():
                    lent[s] = x * used / pool
        room = {s: (max(0.0, D * base[s] - self._sh_debt.get(s, 0.0)) if over_ok else 0.0) for s in svcs}
        if over_ok and cfg.overdraft_limit == "headroom":
            H = max(0.0, self.ctx.cap - v_star)
            own_next = {s: (base[s] if cfg.lend_outliers_first else base[s] - lent[s]) for s in svcs}
            need = {s: min(room[s], self._sh_dem.get(s, 0) - own_next[s] - alloc[s]) for s in svcs}
            need = {s: x for s, x in need.items() if x > 1e-9}
            got = _maxmin(H, need)
            left = H - sum(got.values())
            rest = {s: room[s] for s in svcs if s not in need and room[s] > 1e-9}
            got.update(_maxmin(left, rest))
            room = {s: got.get(s, 0.0) for s in svcs}
        newp: dict[str, float] = {}                     # the next period's ordinary rates, published once below
        for s in svcs:
            debt = self._sh_debt.get(s, 0.0)
            if common:
                ordv = max(frac * base[s], base[s] - lent[s] - self._sh_o_exp.get(s, 0.0) - debt)
            else:
                ordv = max(frac * base[s], base[s] - lent[s] - self._sh_o_exp.get(s, 0.0) - self._sh_r_exp.get(s, 0.0) - debt)
            extra = alloc[s]
            if save:
                extra += sum(e[1] for e in self._sh_bank.get(s, []))
            if over_ok:
                extra += room[s]
            self._sh_base[s], self._sh_lent[s], self._sh_alloc[s], self._sh_extra[s], self._sh_ord[s] = base[s], lent[s], alloc[s], extra, ordv
            # outliers first: if last period's non-error outliers would not fit what the outliers have, keep the largest misses
            o_room = (base[s] if cfg.lend_outliers_first else base[s] - lent[s]) + extra - ordv - self._sh_err.get(s, 0)
            misses = sorted(self._sh_miss.get(s, []), reverse=True)
            if self._ub:                                # bytes: the largest misses whose bytes fit the room
                k, room_left = 0, o_room
                for _, mb in misses:
                    if mb > room_left:
                        break
                    room_left -= mb
                    k += 1
                misses = [m for m, _ in misses]
            else:
                k = int(o_room)
            if k >= len(misses):
                self._sh_cut[s] = 0.0
            elif k <= 0:
                self._sh_cut[s] = float("inf")
            else:
                self._sh_cut[s] = misses[k - 1]
            newp[s] = min(1.0, ordv / max(1.0, self._sh_n_exp.get(s, 0.0)))
        self._publish_plan({**self._plan_pub, **newp})
        # the period's record: its allowances, what it kept (outliers, ordinary), the outlier demand, and the debt and the bank
        # left after its bookkeeping
        self._diag[-1]["share"] = {s: (round(cur[s][0], 3), round(cur[s][1], 3), round(cur[s][2], 3), round(cur[s][3], 3),
                                      round(cur[s][4], 3), self._sh_spent_out.get(s, 0), self._sh_spent_ord.get(s, 0),
                                      self._sh_dem.get(s, 0), round(self._sh_debt.get(s, 0.0), 3),
                                      round(sum(e[1] for e in self._sh_bank.get(s, [])), 3)) for s in svcs}
        self._diag[-1]["off_v_star"] = (round(self._sh_root_exp, 3), round(self.rec_exp or 0.0, 3) if common else 0.0,
                                       round(self._sh_par_exp, 3) if cfg.keep_parent else 0.0)
        self._diag[-1]["clients_off_v_star"] = round(self._sh_cli_exp or 0.0, 3)
        self._sh_reset()

    def _ahead_of_pace(self, host: str) -> bool:
        """Has the host spent more of its pool than the elapsed share of the period (outlier_policy nneed_when_ahead)?"""
        full = self._pool_full.get(host, math.inf)
        if not math.isfinite(full) or full <= 0:
            return False
        period_len = self.ctx.corpus.period
        frac = (self._t - (self.ctx.corpus.t0 + self._period_idx * period_len)) / period_len
        frac = min(1.0, max(0.0, frac))
        spent = full - self._pool.get(host, full)
        return spent > frac * full

    def on_count_record(self, service: str, host: str, n: int) -> None:
        """An in-service filter's count record at a period's end: n ordinary spans of the service it dropped since its last
        report; they count as seen by the service and its host (the plan rates and the host pools)."""
        if self._ub:
            raise ValueError("unit bytes: a count record carries no sizes")
        self._spans_svc[service] = self._spans_svc.get(service, 0) + n
        self._spans_host[host] = self._spans_host.get(host, 0) + n
        self._svc_host[service] = host
        if self.cfg.budget_split != "pool":        # ... and by its share's ordinary count (they are ordinary spans by construction)
            self._sh_seen_ord[service] = self._sh_seen_ord.get(service, 0) + n

    def on_end(self, span: Span, req: RequestState, t: float) -> tuple[bool, float, str]:
        if span.kind == "client":
            return self._on_client_end(span, req, t)
        self._cur, self._draw = span.span_id, 0
        self._t = t
        self._spans_host[span.host] = self._spans_host.get(span.host, 0) + 1 + span.dropped_before
        self._svc_host[span.service] = span.host
        if span.parent_idx < 0:
            self._spans_svc[span.service] = self._spans_svc.get(span.service, 0) + span.dropped_before
            self._seen_bytes(span, span.dropped_before)
            out = self._decide_root(span, req)
            if self.cfg.records != "none":
                self._close_request(span, req, out[0])
            return out
        self._spans_svc[span.service] = self._spans_svc.get(span.service, 0) + 1 + span.dropped_before
        self._seen_bytes(span, 1 + span.dropped_before)
        out = self._decide_span(span, req)
        if self.cfg.records != "none":
            if out[0]:
                req.kept_n += 1
            elif span.children or span.interior:          # interior: the SDK's mark survives a filter's drop of the children
                req.rec_cands.append(span)
        return out

    def _on_client_end(self, span: Span, req: RequestState, t: float) -> tuple[bool, float, str]:
        """A CLIENT span, decided as the live agent decides it (client_spans plan): an ordinary span of its caller, never an
        outlier and never a calibration sample (the central calibrates server spans only, see _observe).  Under the pool it
        is the plan branch of _decide_span alone (the agent's planOnly: on_end with the table hidden and the status ok): it
        counts as a span of its service and host, pays the request budget and the host pool, and its keep counts in the
        plan's volume.  Under the per-service budget it stays outside the shares (the agent's ClientPlan): the caller's plan
        rate on the request's coin, the request budget, none of the shares' counters; the client keeps' expected count per
        period comes off V* before the split (_share_plan).  A keep marks the request kept for its records (the agent's kept
        notice)."""
        cfg = self.cfg
        self._t = t
        svc = span.service
        if cfg.budget_split != "pool":
            if (cfg.keep_parent or cfg.parent_record) and span.idx in self._forced:
                self._forced.discard(span.idx)
                out = self._parent_record(span) if cfg.parent_record else self._share_spend(span, req, 1.0, "parent", charge=False)
            else:
                p = self._plan_p.get(svc, cfg.initial_plan_p)
                if cfg.plan_coin in ("trace", "trace_hash"):
                    taken = p <= 0.0 or self._plan_u(req) >= p
                elif cfg.plan_coin == "hash":
                    taken = p <= 0.0 or (p < 1.0 and coin_u(span.span_id) >= p)
                else:
                    taken = p <= 0.0 or (p < 1.0 and self.rng.random() >= p)
                if taken:
                    out = (False, p, "plan_coin")
                else:
                    c = self._price(span, "plan")
                    if cfg.budget_scope == "local":
                        b = req.budget_by_host.get(span.host, req.budget0)
                        ok = b > 0
                        if ok:
                            req.budget_by_host[span.host] = b - c
                    else:
                        ok = req.budget > 0
                        if ok:
                            req.budget -= c
                    if not ok:
                        out = (False, p, "budget")
                    else:
                        self._pay(span, "client", c)
                        self._cli_kept += c
                        self._kept_total += 1
                        self._kept_by_reason["client"] = self._kept_by_reason.get("client", 0) + 1
                        out = (True, p, "plan")
        else:
            self._cur, self._draw = span.span_id, 0
            self._spans_host[span.host] = self._spans_host.get(span.host, 0) + 1 + span.dropped_before
            self._svc_host[svc] = span.host
            self._spans_svc[svc] = self._spans_svc.get(svc, 0) + 1 + span.dropped_before
            if (cfg.keep_parent or cfg.parent_record) and span.idx in self._forced:
                self._forced.discard(span.idx)
                out = self._parent_record(span) if cfg.parent_record else self._spend(span, req, 1.0, "parent")
            else:
                p = self._plan_p.get(svc, cfg.initial_plan_p) * self._plan_scale.get(span.host, 1.0)
                if cfg.plan_coin in ("trace", "trace_hash"):
                    taken = p <= 0.0 or self._plan_u(req) >= p
                elif cfg.plan_coin == "hash":
                    taken = p <= 0.0 or (p < 1.0 and coin_u(span.span_id) >= p)
                else:
                    taken = p <= 0.0 or (p < 1.0 and self.rng.random() >= p)
                out = (False, p, "plan_coin") if taken else self._spend(span, req, p, "plan")
        if cfg.records != "none" and out[0]:
            req.kept_n += 1
        return out

    def _plan_u(self, req: RequestState) -> float:
        """The request's plan value: drawn at its root (plan_coin trace), or the hash of its trace id (trace_hash), so that
        every agent that sees the request draws the same coin."""
        return coin_u(req.trace_id) if self.cfg.plan_coin == "trace_hash" else req.plan_u

    def _close_request(self, root: Span, req: RequestState, root_kept: bool) -> None:
        """records interior_kept: at the request's end (its root ends last), every interior span that was not kept leaves as a
        record if a span of the request was kept; each record is charged to its service's share."""
        cands = req.rec_cands
        if not root_kept and (root.children or root.interior):
            cands = cands + [root]
        if (req.kept_n > 0 or root_kept) and cands:
            for sp in cands:
                c = entry_bytes(sp, "ckpt_record") if self._ub else self.cfg.ckpt_record_cost
                self._releases.append((sp.idx, True, 1.0, "ckpt_record"))
                if self.cfg.budget_split != "pool":
                    if self.cfg.record_charge == "service":
                        self._sh_spent[sp.service] = self._sh_spent.get(sp.service, 0) + c
                    self._sh_rec[sp.service] = self._sh_rec.get(sp.service, 0.0) + c
                self._rec_n += 1
                self._rec_cost += c
        req.rec_cands = []

    def take_releases(self) -> list[tuple[int, bool, float, str]]:
        out, self._releases = self._releases, []
        return out

    # -- period boundary: calibration, refill, pools, plan -----------------------
    def _freeze_set(self) -> set[str]:
        """Services whose calibration is held for the next table.  `rate`: the
        period's outlier rate is >= freeze_rate_mult x the service's healthy
        rate (an EWMA updated only while not frozen, once a table exists), and
        a service it froze stays frozen until its `freeze_release`-th
        consecutive period below the trigger; `count`: the pass-2 rule, more
        than N_need outliers in the period."""
        cfg = self.cfg
        out: set[str] = set()
        has_table = bool(self.cal.table)
        R = cfg.freeze_release_ratio
        self.cal.keep_frozen_samples = R > 0
        with_thr = {k[2] for k in self.cal.b}       # the services that have a threshold this period
        for svc, n_sp in self._spans_svc.items():
            n_out = self._ndet.get(svc, 0)
            if cfg.freeze_trigger == "count":
                if n_out > self.n_need:
                    out.add(svc)
                continue
            if not has_table or n_sp <= 0:
                continue
            rate = n_out / n_sp
            base = self._healthy_rate.get(svc)
            excess = rate - base if (cfg.n_need_healthy and base is not None) else rate     # n_need_healthy: beyond the healthy rate
            has_thr = svc in with_thr
            if has_thr:
                self._thr_periods[svc] = self._thr_periods.get(svc, 0) + 1
            armed = cfg.freeze_arm_periods <= 0 or self._thr_periods.get(svc, 0) >= cfg.freeze_arm_periods   # (a)
            frozen = svc in self._frozen
            ratio = self.cal.fresh_ratio(svc) if (frozen and R > 0) else None
            if frozen and R > 0:                      # (b): the fresh threshold against the frozen one
                if ratio is not None and 1.0 / R <= ratio <= R:
                    self._ratio_within[svc] = self._ratio_within.get(svc, 0) + 1
                else:
                    self._ratio_within[svc] = 0
                if self._ratio_within[svc] >= cfg.freeze_release_periods:
                    self._ratio_log.append((self._period_now, svc, ratio, True))
                    self._quiet.pop(svc, None)
                    self._ratio_within.pop(svc, None)
                    continue                              # released: the window's fresh samples are adopted at this rebuild
                if ratio is not None:
                    self._ratio_log.append((self._period_now, svc, ratio, False))
            if armed and base is not None and n_out >= cfg.n_min and excess >= cfg.freeze_rate_mult * max(base, cfg.freeze_rate_floor):
                out.add(svc)
                self._quiet[svc] = 0
            elif frozen and self._quiet.get(svc, 0) + 1 < cfg.freeze_release:
                self._quiet[svc] = self._quiet.get(svc, 0) + 1     # below the trigger, not yet released
                out.add(svc)
            elif frozen and R > 0 and ratio is not None and ratio > R:
                out.add(svc)                              # (b): beyond R, the fresh samples still say fault: stays frozen
            else:
                self._quiet.pop(svc, None)
                self._ratio_within.pop(svc, None)
                if cfg.freeze_arm_periods <= 0 or has_thr:   # (a): learned only from periods with a threshold
                    self._healthy_rate[svc] = rate if base is None else (1 - cfg.freeze_ewma) * base + cfg.freeze_ewma * rate
        return out

    def _track_healthy_rates(self) -> None:
        """The healthy over-T rate EWMA for `n_need_healthy` when the frozen
        source (which maintains it in `_freeze_set`) is not in use."""
        cfg = self.cfg
        if not self.cal.table:
            return
        for svc, n_sp in self._spans_svc.items():
            if n_sp <= 0:
                continue
            rate = self._ndet.get(svc, 0) / n_sp
            base = self._healthy_rate.get(svc)
            self._healthy_rate[svc] = rate if base is None else (1 - cfg.freeze_ewma) * base + cfg.freeze_ewma * rate

    def on_period_end(self, period: int, collector_volume: float) -> None:
        cfg, v_star = self.cfg, self.ctx.v_star
        self._plan_prev_pub = dict(self._plan_pub)     # the rates published at the previous period's end (the rise rule's reference)
        self._period_now = period
        if self.calibrated:
            rates = ({s: n / self.ctx.corpus.period for s, n in self._spans_svc.items()} if cfg.table_mode == "rate" else None)
            if cfg.calib_source == "frozen":
                self._frozen = self._freeze_set()
                self.cal.end_period(self._frozen, rates)
            else:
                if cfg.n_need_healthy:
                    self._track_healthy_rates()
                self.cal.end_period(None, rates)
        R = self._requests
        if R > 0:
            self.R_exp = float(R) if self.R_exp is None else (1 - cfg.rate_ewma) * self.R_exp + cfg.rate_ewma * R
        b_raw = self.B
        if not cfg.unbounded and R > 0 and self.R_exp:
            K = collector_volume
            if K > 0:
                u = (K / R) / self.B                       # measured utilisation of the issued budget
                b_raw = v_star / (self.R_exp * u)
            else:
                b_raw = cfg.b_max * self._per_span
            b_raw = min(cfg.b_max * self._per_span, max(cfg.b_min * self._per_span, b_raw))
            self.B = (1 - cfg.alpha) * self.B + cfg.alpha * b_raw
        total_host = sum(self._spans_host.values())
        if total_host and not cfg.unbounded:
            for h in self.hosts:
                share = self._spans_host.get(h, 0) / total_host
                self._share[h] = (1 - cfg.rate_ewma) * self._share[h] + cfg.rate_ewma * share
                self._pool_full[h] = max(1, round(cfg.pool_factor * v_star * self._share[h]))
        if cfg.pool_follow_demand and not cfg.unbounded:
            # the pools follow last period's outlier demand per host (total unchanged), each host keeps a floor share
            demand = {h: self._ndet_host.get(h, 0) for h in self.hosts}
            tot = sum(demand.values())
            if tot > 0:
                nh = max(1, len(self.hosts))
                fl = min(cfg.pool_demand_floor, 1.0 / nh)
                for h in self.hosts:
                    sh = fl + (1.0 - nh * fl) * demand[h] / tot
                    self._pool_full[h] = max(1, round(cfg.pool_factor * v_star * sh))
        self._set_pools()                                   # credit does not roll over
        self.out_exp = (1 - cfg.rate_ewma) * self.out_exp + cfg.rate_ewma * self._kept_outlier
        for svc, n in self._spans_svc.items():
            prev = self.N_exp.get(svc)
            self.N_exp[svc] = float(n) if prev is None else (1 - cfg.rate_ewma) * prev + cfg.rate_ewma * n
        if cfg.records != "none" or cfg.parent_record:
            rc = self._rec_cost
            self.rec_exp = float(rc) if self.rec_exp is None else (1 - cfg.rate_ewma) * self.rec_exp + cfg.rate_ewma * rc
        if self._ub:
            for svc, nb in self._bytes_svc.items():
                prev = self._sh_nb_exp.get(svc)
                self._sh_nb_exp[svc] = nb if prev is None else (1 - cfg.rate_ewma) * prev + cfg.rate_ewma * nb
        if cfg.budget_split != "pool":                  # the client keeps (outside the shares) come off V* before the split
            ck = float(self._cli_kept)
            self._sh_cli_exp = ck if self._sh_cli_exp is None else (1 - cfg.rate_ewma) * self._sh_cli_exp + cfg.rate_ewma * ck
        self._replan(v_star)
        debt = dict(self._debt)
        self._plan_scale = self._repayment(debt) if cfg.outlier_credit == "credit" else {}
        prior_hits, self.cal.prior_hits = self.cal.prior_hits, 0        # the T_ratio diagnostic's lookups do not count
        self._diag.append({"period": period, "B": self.B, "requests": R, "collector_volume": collector_volume,
                           "kept": self._kept_total, "kept_outlier": self._kept_outlier, "n_need": self.n_need,
                           "plan_p_mean": (sum(self._plan_p.values()) / len(self._plan_p)) if self._plan_p else cfg.initial_plan_p,
                           "by_reason": dict(self._kept_by_reason), "debt": sum(debt.values()),
                           "plan_scale_min": min(self._plan_scale.values()) if self._plan_scale else 1.0,
                           "T_ratio": self._t_ratio(), "frozen": sorted(self._frozen), "prior_hits": prior_hits})
        self.cal.prior_hits = 0
        if cfg.records != "none" or cfg.parent_record:
            self._diag[-1]["records"] = (self._rec_n, round(self._rec_cost, 3))
        if cfg.budget_split != "pool":
            self._share_plan(period)
        if cfg.n_need_decay > 0.0:
            carry = {svc: n * cfg.n_need_decay for svc, n in self._nseen.items()}
            self._reset_counters()
            self._nseen = {svc: n for svc, n in carry.items() if n > 1e-9}     # counts decay instead of resetting
        else:
            self._reset_counters()
        self._period_idx = period + 1

    def _publish_plan(self, new: dict[str, float]) -> None:
        """The next period's ordinary rates: published for the in-service filter's poll (_plan_pub) and in force for the decisions
        (_plan_p).  With filter_on a service's rise takes effect one period after its publication, so that the filter, at most one
        table stale, has a rate at least the one the agent decides at; a cut applies at once."""
        if self.cfg.filter_on:
            prev = self._plan_prev_pub                      # not _plan_pub: _replan and _share_plan both publish within one period end
            self._plan_p = {s: (min(p, prev[s]) if s in prev else p) for s, p in new.items()}
        else:
            self._plan_p = dict(new)
        self._plan_pub = dict(new)

    def _repayment(self, debt: dict[str, int]) -> dict[str, float]:
        """Plan-rate factor per host for the next period that removes the
        host's credit debt from its expected plan keeps.  Outlier keeps are
        never reduced."""
        if not debt:
            return {}
        exp_plan: dict[str, float] = {}
        for svc, n in self.N_exp.items():
            h = self._svc_host.get(svc)
            if h is not None:
                exp_plan[h] = exp_plan.get(h, 0.0) + n * self._plan_p.get(svc, 0.0)
        scale = {}
        for h, d in debt.items():
            e = exp_plan.get(h, 0.0)
            scale[h] = max(0.0, 1.0 - d / e) if e > 0 else 0.0
        return scale

    def _t_ratio(self) -> dict[str, float]:
        """Per service: mean over the oracle's (route, class) keys of T_used / T_oracle,
        i.e. how far the table in force for the next period is from the truth."""
        oracle = self.ctx.oracle
        if oracle is None:
            return {}
        acc: dict[str, list[float]] = {}
        for (route, cls, svc), T_or in oracle.table.items():
            if cls == "*" or T_or <= 0:
                continue
            T_c = self._lookup_key(route, cls, svc)
            if T_c is not None:
                acc.setdefault(svc, []).append(T_c / T_or)
        return {svc: sum(v) / len(v) for svc, v in acc.items()}

    def _replan(self, v_star: float) -> None:
        """Ordinary-span rates for the next period.  Budget arms spread the part
        of the per-request budget that outliers are not expected to use over
        the request's ordinary spans, so the refill loop (through B) is the only
        volume control.  The unbounded (threshold) arm has no budget and targets
        V* minus roots minus outliers directly."""
        cfg = self.cfg
        if not self.N_exp or not self.R_exp:
            return
        total = sum(self.N_exp.values())
        if total <= 0:
            return
        if cfg.unbounded or cfg.outlier_policy == "first":
            roots = self.R_exp if cfg.root_policy == "pin" else 0.0
            recs = (self.rec_exp or 0.0) if (cfg.records != "none" or cfg.parent_record) else 0.0      # the records count in the arm's volume
            target = max(cfg.ordinary_floor * v_star, v_star - roots - self.out_exp - recs)
        else:
            # a request keeps Binomial(spans, p) ordinary spans; aiming below B
            # keeps the budget from truncating the plan (which would bias 1/p)
            per_request = max(cfg.ordinary_floor * self.B, cfg.plan_fill * (self.B - self.out_exp / self.R_exp))
            target = per_request * self.R_exp
        if cfg.plan == "uniform":
            p = min(1.0, target / total)
            self._publish_plan({svc: p for svc in self.N_exp})
        elif cfg.plan == "sqrt":
            w = {svc: math.sqrt(n) for svc, n in self.N_exp.items()}
            wsum = sum(w.values())
            self._publish_plan({svc: min(1.0, (target * w[svc] / wsum) / max(1.0, n)) for svc, n in self.N_exp.items()})
        else:
            raise ValueError(f"unknown plan {cfg.plan}")


# What the follow-up experiments selected; `chosen-v2` and exp8 use them.
BEST_ROOT_POLICY = "on_demand"          # exp6
BEST_CALIB_SOURCE = "frozen"            # exp7 (rate trigger since pass 3)
BEST_N_NEED_FRAC = 0.2                  # exp10
BEST_CREDIT = {"outlier_credit": "none"}   # pass 4: credit / reserve off (exp9: no gain worth the extra rule); the switch stays
BEST_COLD_PRIOR = "none"                   # exp12 (pass 4), see results/REPORT-pass4.md


def make_budget_arm(name: str, **overrides) -> BudgetSampler:
    """Named variants of the chosen mechanism used by the experiments."""
    presets = {
        "chosen": {},
        "chosen-local": {"budget_scope": "local"},
        "chosen-oracleT": {"calib_source": "oracle"},
        "chosen-v2": {"budget_scope": "local", "plan": "uniform", "escalation": "none", "use_class": True,
                      "root_policy": BEST_ROOT_POLICY, "calib_source": BEST_CALIB_SOURCE,
                      "n_need_mode": "relative", "n_need_frac": BEST_N_NEED_FRAC, **BEST_CREDIT,
                      "cold_prior": BEST_COLD_PRIOR},
        "threshold": {"unbounded": True, "n_need": math.inf, "n_need_mode": "fixed"},
        "keep-parent": {"keep_parent": True},
    }
    # ablations of chosen-v2: the same mechanism with one part removed or replaced
    v2 = presets["chosen-v2"]
    presets["v2-shared"] = {**v2, "budget_scope": "shared"}        # one budget per request instead of per (request, host)
    presets["v2-oracleT"] = {**v2, "calib_source": "oracle"}      # the ground-truth table instead of calibration
    presets["v2-keep-parent"] = {**v2, "keep_parent": True}        # also keep the parent of a kept outlier
    if name not in presets:
        raise KeyError(name)
    cfg = BudgetConfig(**{**presets[name], **overrides})
    return BudgetSampler(cfg, name=name)
