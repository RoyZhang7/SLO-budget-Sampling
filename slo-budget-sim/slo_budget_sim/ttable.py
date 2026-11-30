"""Per-service latency budgets T_i.

T_i comes from the Erms square-root split of the root's end-to-end SLO over the
own (self) time of each service along the route's call structure:

    O_i    = calibration quantile of the own (self) time of service i for
             (route, class): span duration minus the time spent in its outbound
             calls, which an agent computes locally from the server span and its
             client spans.  When O is unavailable it is derived from the
             inclusive quantiles L (L_i minus the callees' L), which is noisier.
    b_i    = SLO * sqrt(O_i) / W              W = sum of sqrt(O) over the contributing
                                              set (the root's critical structure; of the
                                              callees of one stage only the one with the
                                              largest inclusive L contributes)
    T_i    = b_i + sum over the stages of     inclusive budget; T_root = SLO after
             the largest callee's T           normalisation

A service's callees form sequential stages (CallGraph.stages); within a stage they run
concurrently.  Without stages the parallel flag decides: one stage with every callee, or one
stage per callee.

A span is an outlier when its inclusive duration exceeds T_i (or its status is
not OK).  Tables are keyed by (route, class, service); a class with fewer than
`min_class_samples` kept spans falls back to the route-level ("*") entry.

Cold start: before a service's first calibrated period there is no T_i.  With
`prior="equal"` the calibrator answers from the equal-share split instead (the
same square-root split with every own time taken as equal, so the SLO is shared
equally over the stages of the root's critical structure); the prior is dropped
for a service as soon as it has been calibrated once.
"""
from __future__ import annotations

import math
from collections import deque

from .model import CallGraph, Corpus, Span

EPS_OWN = 1e-4          # 0.1 ms floor for an own-time estimate
MIN_SAMPLES = 8         # fewer kept samples than this gives no L at all


def weighted_quantile(values, weights, q: float) -> float:
    """q-quantile of values with positive weights (Horvitz-Thompson style)."""
    if not values:
        raise ValueError("no samples")
    pairs = sorted(zip(values, weights))
    total = sum(w for _, w in pairs)
    target = q * total
    acc = 0.0
    for v, w in pairs:
        acc += w
        if acc >= target:
            return v
    return pairs[-1][0]


def own_from_inclusive(L: dict[str, float], graph: CallGraph, route: str) -> dict[str, float]:
    own = {}
    for s, Ls in L.items():
        kids = [c for c in graph.children.get((route, s), []) if c in L and c != s]
        cover = sum(max(L[c] for c in group) for group in graph.groups(route, s, kids)) if kids else 0.0
        own[s] = max(EPS_OWN, Ls - cover)
    return own


def sqrt_split(slo: float, L: dict[str, float], graph: CallGraph, route: str,
               O: dict[str, float] | None = None) -> dict[str, float]:
    """Inclusive budgets T per service from the inclusive quantiles L and the
    own-time quantiles O (derived from L when not given)."""
    return split_budgets(slo, L, graph, route, O)[0]


def split_budgets(slo: float, L: dict[str, float], graph: CallGraph, route: str,
                  O: dict[str, float] | None = None, held_T: dict[str, float] | None = None,
                  held_b: dict[str, float] | None = None) -> tuple[dict[str, float], dict[str, float]]:
    """(inclusive T per service, stage budget b per service), both scaled so
    that T_root = SLO.  Services in `held_T` (frozen) keep that T; the other
    services' stage budgets are then scaled so that T_root = SLO over them."""
    root = graph.root.get(route)
    if root is None or root not in L:
        return {}, {}
    own = own_from_inclusive(L, graph, route)
    if O:
        for s in own:
            if s in O:
                own[s] = max(EPS_OWN, O[s])

    def kids_of(s):
        return [c for c in graph.children.get((route, s), []) if c in own and c != s]

    # contributing set: follow the longest callee of every stage (every callee of a
    # sequential node, only the longest callee of a parallel node)
    contrib, stack = set(), [root]
    while stack:
        s = stack.pop()
        if s in contrib:
            continue
        contrib.add(s)
        ks = kids_of(s)
        if ks:
            stack.extend(max(group, key=lambda c: L[c]) for group in graph.groups(route, s, ks))
    W = sum(math.sqrt(own[s]) for s in sorted(contrib))      # fixed order: bit-identical across processes and the Go port
    b = {s: slo * math.sqrt(own[s]) / W for s in own}

    held = {s: v for s, v in (held_T or {}).items() if s in own and s != root}   # frozen services keep their T

    def t_with(k: float) -> dict[str, float]:
        """T per service with the unfrozen stage budgets scaled by k; held services keep their T."""
        T: dict[str, float] = {}
        visiting: set[str] = set()

        def t(s):
            if s in T:
                return T[s]
            if s in held:
                T[s] = held[s]
                return T[s]
            if s in visiting:          # cycle guard for odd graphs
                return k * b[s]
            visiting.add(s)
            ks = kids_of(s)
            if not ks:
                v = k * b[s]
            else:                      # the stages run one after the other, the callees of a stage together
                v = k * b[s] + sum(max(t(c) for c in group) for group in graph.groups(route, s, ks))
            visiting.discard(s)
            T[s] = v
            return v

        for s in own:
            t(s)
        return T

    if not held or t_with(0.0)[root] >= slo:
        # no frozen service (or the frozen ones alone exceed the SLO): the plain split, T_root = SLO
        T = t_with(1.0)
        scale = slo / T[root]
        return {s: v * scale for s, v in T.items()}, {s: v * scale for s, v in b.items()}
    # frozen services keep their T; the unfrozen stage budgets are scaled by k so that
    # T_root = SLO (T_root is increasing and piecewise linear in k: bisection, 60 steps)
    lo, hi = 0.0, 1.0
    while t_with(hi)[root] < slo and hi < 1e6:
        hi *= 2.0
    for _ in range(60):
        mid = (lo + hi) / 2.0
        if t_with(mid)[root] < slo:
            lo = mid
        else:
            hi = mid
    k = hi
    T = t_with(k)
    bh = held_b or {}
    return T, {s: (bh[s] if s in held and s in bh else k * b[s]) for s in b}


def equal_share_prior(slo: float, graph: CallGraph, route: str) -> dict[str, float]:
    """Cold-start prior: the square-root split with every service's own time
    taken as equal.  Every stage of the root's critical structure gets the same
    share of the SLO (SLO / |contributing set|; under a parallel fan-out the
    first callee in callee order is followed), T adds up along the tree and
    T_root = SLO.  Needs only the call graph and the SLO."""
    one = {s: 1.0 for s in graph.services(route)}
    return split_budgets(slo, one, graph, route, one)[0]


PRIORS = ("none", "equal")


class Calibrator:
    """Builds the T table each period from the kept spans of the last `window`
    periods, reweighted by 1/p.  `lookup` is what the decider calls."""

    def __init__(self, graph: CallGraph, routes_slo: dict[str, float], q: float = 0.95,
                 min_class_samples: int = 20, window: int = 2, use_class: bool = True, prior: str = "none", within: bool = False,
                 smooth: int = 1, rate_index: bool = False, rate_alpha: float = 0.1, rate_ratio: float = 2 ** 0.5):
        self.graph = graph
        self.routes_slo = routes_slo
        self.q = q
        # smooth K: the published b of a key is the mean of its last K calibrations' raw values (1: today's, the latest alone);
        # a frozen service's raw value is its held b, so the freeze is kept
        self.smooth = max(1, int(smooth))
        # the rate-indexed table (table_mode rate): (route, class, service, bucket) -> EWMA of (L, O); the services' arrival rates
        self.rate_index, self.rate_alpha, self.rate_ratio = bool(rate_index), float(rate_alpha), float(rate_ratio)
        self.rate_tab: dict[tuple[str, str, str, int], tuple[float, float]] = {}
        self.rates: dict[str, float] = {}
        self.rate_bucket_used: dict[str, int] = {}          # the bucket each service's entry came from at the last rebuild
        self._braw: list[dict[tuple[str, str, str], float]] = []
        self.min_class_samples = min_class_samples
        self.use_class = use_class
        if prior not in PRIORS:
            raise ValueError(f"unknown prior {prior}; choose from {PRIORS}")
        self.prior = prior
        self.prior_table: dict[tuple[str, str], float] = {}      # (route, service) -> T before the first calibration
        self.prior_b: dict[tuple[str, str], float] = {}          # (route, service) -> own-time share of the prior split
        if prior == "equal":
            for route, slo in routes_slo.items():
                if route in graph.root:
                    one = {s: 1.0 for s in graph.services(route)}
                    Tp, bp = split_budgets(slo, one, graph, route, one)       # equal_share_prior and its shares
                    for svc, T in Tp.items():
                        self.prior_table[(route, svc)] = T
                    for svc, bv in bp.items():
                        self.prior_b[(route, svc)] = bv
        self.calibrated: set[tuple[str, str]] = set()           # (route, service) calibrated at least once
        self.prior_hits = 0                                      # lookups answered by the prior
        self._buf: deque = deque(maxlen=max(1, window))
        self._cur: dict[tuple[str, str, str], tuple[list, list, list]] = {}
        self.table: dict[tuple[str, str, str], float] = {}
        self.b: dict[tuple[str, str, str], float] = {}      # stage budgets (own-time shares) of the last split
        self.L: dict[tuple[str, str, str], float] = {}
        self.O: dict[tuple[str, str, str], float] = {}
        self.freeze: set[str] = set()      # services whose previous L, O are reused at the next rebuild
        self.within = within               # the samples start at the request's arrival (span.wait), not at the handler's start
        self.version = 0
        # freeze_release_ratio (2026-11-29): frozen services' samples stay in the window and their fresh threshold is computed
        self.keep_frozen_samples = False
        self.fresh_b: dict[tuple[str, str, str], float] = {}   # frozen services: the b the split would give from fresh samples

    def observe(self, span: Span, p: float) -> None:
        cls = span.req_class if self.use_class else "*"
        d, o, w = self._cur.setdefault((span.route, cls, span.service), ([], [], []))
        wait = span.wait if self.within else 0.0
        d.append(span.duration + wait)
        o.append((span.own if span.own > 0.0 else span.duration) + wait)
        w.append(1.0 / p if p > 0 else 1.0)

    def discard_period(self) -> None:
        """Drop the open period's samples without a rebuild.  For a decider whose table comes from
        elsewhere (an agent under a central), which would otherwise keep a sample per kept span for
        as long as it runs: it never closes a period of its own."""
        self._cur = {}

    def _bucket(self, svc: str) -> int | None:
        r = self.rates.get(svc)
        if r is None or r <= 0:
            return None
        return int(round(math.log(r) / math.log(self.rate_ratio)))

    def _rate_entry(self, route: str, cls: str, svc: str, bk: int):
        e = self.rate_tab.get((route, cls, svc, bk))
        if e is not None:
            return e, bk
        near = [(abs(k[3] - bk), k[3]) for k in self.rate_tab if k[:3] == (route, cls, svc)]
        if not near:
            return None, None
        _, nb = min(near)
        return self.rate_tab[(route, cls, svc, nb)], nb

    def end_period(self, frozen: set[str] | None = None, rates: dict[str, float] | None = None) -> None:
        """Close the period.  Samples of `frozen` services from this period are
        purged before they enter the window, so that when the service unfreezes
        the window holds no samples from its frozen periods."""
        if frozen is not None:
            self.freeze = set(frozen)
        if rates:
            self.rates.update({s: r for s, r in rates.items() if r > 0})
        if self.freeze and not self.keep_frozen_samples:
            self._cur = {k: v for k, v in self._cur.items() if k[2] not in self.freeze}
        self._buf.append(self._cur)
        self._cur = {}
        merged: dict[tuple[str, str, str], tuple[list, list, list]] = {}
        for per in self._buf:
            for key, (d, o, w) in per.items():
                md, mo, mw = merged.setdefault(key, ([], [], []))
                md.extend(d)
                mo.extend(o)
                mw.extend(w)
        self.rebuild(merged)

    def rebuild(self, merged: dict[tuple[str, str, str], tuple[list, list, list]]) -> None:
        pooled: dict[tuple[str, str], tuple[list, list, list]] = {}
        for (route, cls, svc), (d, o, w) in merged.items():
            pd, po, pw = pooled.setdefault((route, svc), ([], [], []))
            pd.extend(d)
            po.extend(o)
            pw.extend(w)
        keys = {(r, c) for (r, c, _) in merged} | {(r, "*") for (r, _, _) in merged}
        # a frozen service whose samples were purged still needs its keys rebuilt
        keys |= {(r, c) for (r, c, _) in self.L}
        table, btab, Ltab, Otab = {}, {}, {}, {}
        held_keys: set = set()          # the keys of frozen services that kept their b: published as held, not smoothed
        fresh: dict[tuple[str, str, str], float] = {}
        empty = ([], [], [])
        for route, cls in keys:
            if route not in self.routes_slo or route not in self.graph.root:
                continue
            L, O = {}, {}
            held_T: dict[str, float] = {}
            held_b: dict[str, float] = {}
            fresh_L: dict[str, float] = {}
            fresh_O: dict[str, float] = {}
            for svc in self.graph.services(route):
                if svc in self.freeze:
                    if self.keep_frozen_samples:            # what the threshold would be from the fresh samples (freeze_release_ratio)
                        fd, fo, fw = merged.get((route, cls, svc), empty) if cls != "*" else pooled.get((route, svc), empty)
                        if cls != "*" and len(fd) < self.min_class_samples:
                            fd, fo, fw = pooled.get((route, svc), empty)
                        if len(fd) >= MIN_SAMPLES:
                            fresh_L[svc] = weighted_quantile(fd, fw, self.q)
                            fresh_O[svc] = weighted_quantile(fo, fw, self.q)
                    # frozen source: the service is over N_need, keep what the
                    # last healthy-enough table said instead of chasing the fault:
                    # its L, O (for the split's shares) and its T itself (Stage 2c:
                    # the renormalisation to T_root = SLO runs over the unfrozen
                    # services only, so a frozen T no longer shrinks when others inflate)
                    pL = self.L.get((route, cls, svc), self.L.get((route, "*", svc)))
                    pO = self.O.get((route, cls, svc), self.O.get((route, "*", svc)))
                    if pL is not None and pO is not None:
                        L[svc], O[svc] = pL, pO
                        hT = self.table.get((route, cls, svc), self.table.get((route, "*", svc)))
                        if hT is not None:
                            held_T[svc] = hT
                            hb = self.b.get((route, cls, svc), self.b.get((route, "*", svc)))
                            if hb is not None:
                                held_b[svc] = hb
                        continue
                if cls != "*":
                    d, o, w = merged.get((route, cls, svc), empty)
                    if len(d) < self.min_class_samples:
                        d, o, w = pooled.get((route, svc), empty)
                else:
                    d, o, w = pooled.get((route, svc), empty)
                if len(d) >= MIN_SAMPLES:
                    L[svc] = weighted_quantile(d, w, self.q)
                    O[svc] = weighted_quantile(o, w, self.q)
                if self.rate_index:
                    bk = self._bucket(svc)
                    if bk is not None:
                        if svc in L:                     # write this period's estimate into the entry at the service's rate
                            old = self.rate_tab.get((route, cls, svc, bk))
                            a = self.rate_alpha
                            self.rate_tab[(route, cls, svc, bk)] = ((L[svc], O[svc]) if old is None else
                                                                    ((1 - a) * old[0] + a * L[svc], (1 - a) * old[1] + a * O[svc]))
                        e, used = self._rate_entry(route, cls, svc, bk)
                        if e is not None:                # the split reads the entry at the current rate
                            L[svc], O[svc] = e
                            self.rate_bucket_used[svc] = used
            Tsplit, bsplit = split_budgets(self.routes_slo[route], L, self.graph, route, O, held_T, held_b)
            for svc in fresh_L:                           # the frozen service's fresh threshold: the split with it unfrozen
                L2, O2 = dict(L), dict(O)
                L2[svc], O2[svc] = fresh_L[svc], fresh_O[svc]
                _, b2 = split_budgets(self.routes_slo[route], L2, self.graph, route, O2,
                                      {k: v for k, v in held_T.items() if k != svc}, {k: v for k, v in held_b.items() if k != svc})
                if svc in b2:
                    fresh[(route, cls, svc)] = b2[svc]
            for svc, Tv in Tsplit.items():
                table[(route, cls, svc)] = Tv
                btab[(route, cls, svc)] = bsplit[svc]
            held_keys |= {(route, cls, svc) for svc in held_b}
            for svc in L:
                Ltab[(route, cls, svc)] = L[svc]
                Otab[(route, cls, svc)] = O[svc]
        self.table, self.L, self.O = table, Ltab, Otab
        self.fresh_b = fresh
        self._braw.append(btab)
        del self._braw[:-self.smooth]
        if self.smooth == 1:
            self.b = btab
        else:
            self.b = {}
            for key in btab:
                if key in held_keys:
                    self.b[key] = btab[key]                 # the freeze is kept: a frozen service's b does not move
                    continue
                vals = [h[key] for h in self._braw if key in h]
                self.b[key] = sum(vals) / len(vals)
        self.calibrated.update((r, s) for (r, _, s) in table)
        self.version += 1

    def fresh_ratio(self, service: str) -> float | None:
        """freeze_release_ratio: the frozen service's fresh threshold over its frozen (published) one, the route-level entry,
        the largest over its routes; None when no fresh estimate exists."""
        best = None
        for (route, cls, svc), fb in self.fresh_b.items():
            if svc != service or cls != "*":
                continue
            hb = self.b.get((route, cls, svc))
            if hb and hb > 0:
                r = fb / hb
                best = r if best is None or r > best else best
        return best

    def lookup(self, route: str, cls: str, service: str) -> float | None:
        v = self.table.get((route, cls, service))
        if v is None:
            v = self.table.get((route, "*", service))
        if v is None and self.prior_table and (route, service) not in self.calibrated:
            v = self.prior_table.get((route, service))          # cold start: the prior until the first calibration
            if v is not None:
                self.prior_hits += 1
        return v

    def lookup_b(self, route: str, cls: str, service: str) -> float | None:
        """Stage budget (own-time share) of a service, same fallback as lookup
        (the class entry, else the route entry, else the prior's share before the
        service's first calibration)."""
        v = self.b.get((route, cls, service))
        if v is None:
            v = self.b.get((route, "*", service))
        if v is None and self.prior_b and (route, service) not in self.calibrated:
            v = self.prior_b.get((route, service))
            if v is not None:
                self.prior_hits += 1
        return v


def oracle_table(reference: Corpus, q: float = 0.95, use_class: bool = True, within: bool = False) -> Calibrator:
    """The table the calibration procedure yields with complete (p = 1) data
    from a healthy reference workload: the ground-truth T_i."""
    cal = Calibrator(reference.graph, reference.routes_slo, q=q, min_class_samples=MIN_SAMPLES,
                     window=1, use_class=use_class, within=within)
    for s in reference.spans:
        if getattr(s, "kind", "server") == "client":     # the caller's view of a call: the central calibrates server spans only
            continue
        cal.observe(s, 1.0)
    cal.end_period()
    return cal
