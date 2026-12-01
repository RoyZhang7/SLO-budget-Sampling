package slobudget

import (
	"math"
	"sort"
)

// The change set of 2026-11-27, ported from sampler.py: the budget split per service (budget_split volume | equal; no per-host
// pool and no N_need), borrowing between services (borrow across | save | overdraft | across+save | across+overdraft, with the
// lenders' fixed floor BorrowFloor or the floor of BorrowFloorFrac of each service's share on every ordinary sample,
// LendOutliersFirst, OverdraftLimit, LendKeep), the plan coin per request (plan_coin trace_hash) and the records of interior spans of
// requests with a kept span (records interior_kept).  Every loop runs in Python's order and every float sum is PySum, so that
// the differential test sees the same decisions.

type bankEntry struct {
	period int
	amount float64
}

// shareState is the per-service budget's state (the _sh_* fields of the Python sampler).
type shareState struct {
	on                            bool
	base, lent, alloc, extra, ord map[string]float64
	cut                           map[string]float64
	oExp, nExp, rExp              map[string]float64
	bank                          map[string][]*bankEntry
	debt                          map[string]float64
	rootExp                       float64
	hasRootExp                    bool
	parExp                        float64 // keep_parent: EWMA of the forced parents kept per period (off V*)
	hasParExp                     bool
	spent                         map[string]float64 // this period: everything the service kept, records at their cost
	spentOut, spentOrd, dem, errs map[string]int
	missN                         map[string]int // the central: how many misses the agents saw (they report the largest)
	refShare, refCut              map[string]int // refusals per service this period (diagnostics)
	recBySvc                      map[string]int // records per service this period
	seenOrd                       map[string]int
	miss                          map[string][]float64
	rec                           map[string]float64
	releases                      []Release
	recN                          int
	recCost                       float64
	lastShare                     map[string][10]float64
	lastStats                     map[string]ShareStats // the period's counters, for ShareReports
	lastRecords                   [2]float64
	orderedSvcs                   []string
}

// Release is a decision made after a span's end: a record of an interior span, released when its request ends.
type Release struct {
	Idx    int
	Keep   bool
	P      float64
	Reason string
}

// ShareOn reports whether the per-service budget is in force.
func (s *Sampler) ShareOn() bool { return s.sh.on }

// InitShares is _share_init: every service of the corpus (or of the call graph, live) starts with an equal share of V*.
func (s *Sampler) InitShares(services []string) {
	if s.Cfg.BudgetSplit == "pool" {
		return
	}
	n := len(services)
	if n < 1 {
		n = 1
	}
	v := s.VStar
	sh := &s.sh
	sh.on = true
	sh.base, sh.lent, sh.alloc, sh.extra, sh.ord = map[string]float64{}, map[string]float64{}, map[string]float64{}, map[string]float64{}, map[string]float64{}
	sh.cut = map[string]float64{}
	sh.oExp, sh.nExp, sh.rExp = map[string]float64{}, map[string]float64{}, map[string]float64{}
	sh.bank, sh.debt = map[string][]*bankEntry{}, map[string]float64{}
	for _, svc := range services {
		sh.base[svc] = v / float64(n)
		sh.lent[svc], sh.alloc[svc], sh.extra[svc] = 0, 0, 0
		sh.ord[svc] = v / float64(n)
		sh.cut[svc] = 0
		sh.bank[svc] = nil
		sh.debt[svc] = 0
	}
	s.shReset()
}

func (s *Sampler) shReset() {
	sh := &s.sh
	sh.spent = map[string]float64{}
	sh.spentOut, sh.spentOrd, sh.dem, sh.errs, sh.seenOrd = map[string]int{}, map[string]int{}, map[string]int{}, map[string]int{}, map[string]int{}
	sh.missN, sh.recBySvc = map[string]int{}, map[string]int{}
	sh.refShare, sh.refCut = map[string]int{}, map[string]int{}
	sh.miss = map[string][]float64{}
	sh.rec = map[string]float64{}
}

// planU is _plan_u for plan_coin trace_hash: the hash of the request's trace id, the same coin at every agent.
func (s *Sampler) planU(req *RequestState) float64 { return CoinU(req.TraceID) }

// shareSpend is _share_spend: the request budget as today, then the service's spending and the keep's bookkeeping; charge
// false keeps the span outside the shares (a forced parent).
func (s *Sampler) shareSpend(sp *Span, req *RequestState, p float64, reason string, charge bool) Decision {
	if s.Cfg.BudgetScope == "local" {
		b, ok := req.BudgetByHost[sp.Host]
		if !ok {
			b = req.Budget0
		}
		if b <= 0 {
			return Decision{false, p, "budget"}
		}
		req.BudgetByHost[sp.Host] = b - 1
	} else {
		if req.Budget <= 0 {
			return Decision{false, p, "budget"}
		}
		req.Budget--
	}
	if charge {
		s.sh.spent[sp.Service] += 1
	}
	return s.account(sp, req, p, reason)
}

// decideShare is _decide_share: outliers first (errors, then the largest misses), then the ordinary sample, within the
// service's share.
func (s *Sampler) decideShare(sp *Span, req *RequestState) Decision {
	cfg := s.Cfg
	sh := &s.sh
	svc := sp.Service
	own := sh.base[svc] - sh.lent[svc]
	spent := sh.spent[svc]
	if sp.DroppedBefore > 0 { // an in-service filter's dropped ordinary spans: seen by the service (the ordinary rate's denominator)
		sh.seenOrd[svc] += sp.DroppedBefore
	}
	outlier, miss := s.outlierTest(sp)
	if outlier {
		s.ndet[svc]++
		sh.dem[svc]++
		if !sp.StatusOK {
			sh.errs[svc]++
		} else {
			sh.miss[svc] = append(sh.miss[svc], miss)
			if miss < sh.cut[svc] {
				sh.refCut[svc]++
				return Decision{false, 0.0, "cutoff"}
			}
		}
		floor := cfg.BorrowFloorFrac * sh.base[svc]
		ownO := own
		if cfg.LendOutliersFirst {
			ownO = sh.base[svc]
		}
		if spent >= ownO+sh.extra[svc]-math.Max(0.0, floor-float64(sh.spentOrd[svc])) {
			sh.refShare[svc]++
			return Decision{false, 0.0, "share"}
		}
		d := s.shareSpend(sp, req, 1.0, "outlier", true)
		if d.Keep {
			sh.spentOut[svc]++
			if s.parentForcing() && !sp.IsRoot {
				s.forceParent(sp)
			}
		}
		return d
	}
	sh.seenOrd[svc]++
	p, ok := s.planP[svc]
	if !ok {
		p = cfg.InitialPlanP
	}
	switch cfg.PlanCoin {
	case "trace_hash":
		if p <= 0.0 || s.planU(req) >= p {
			return Decision{false, p, "plan_coin"}
		}
	case "hash":
		if p <= 0.0 || (p < 1.0 && CoinU(sp.SpanID) >= p) {
			return Decision{false, p, "plan_coin"}
		}
	default:
		if p <= 0.0 || (p < 1.0 && s.rng.Random() >= p) {
			return Decision{false, p, "plan_coin"}
		}
	}
	floor := cfg.BorrowFloorFrac * sh.base[svc]
	sOrd := float64(sh.spentOrd[svc])
	if sOrd >= sh.ord[svc] || (spent >= own && (sOrd >= floor || spent >= own+sh.extra[svc])) {
		sh.refShare[svc]++
		return Decision{false, p, "share"}
	}
	d := s.shareSpend(sp, req, p, "plan", true)
	if d.Keep {
		sh.spentOrd[svc]++
	}
	return d
}

// shareWeights is _share_weights: volume (the services' N_exp) or equal.
func (s *Sampler) shareWeights(svcs []string) map[string]float64 {
	w := make(map[string]float64, len(svcs))
	vals := make([]float64, 0, len(svcs))
	for _, svc := range svcs {
		x := 1.0
		if s.Cfg.BudgetSplit == "volume" {
			n, _ := s.nExp.get(svc)
			x = math.Max(0.0, n)
		}
		w[svc] = x
		vals = append(vals, x)
	}
	tot := PySum(vals)
	if tot <= 0 {
		n := len(svcs)
		if n < 1 {
			n = 1
		}
		for _, svc := range svcs {
			w[svc] = 1.0 / float64(n)
		}
		return w
	}
	for _, svc := range svcs {
		w[svc] = w[svc] / tot
	}
	return w
}

// maxmin is _maxmin: max-min fair shares of total over the claims (equal parts, each capped at its claim), the claims taken
// in their order by size (stable on `order`).  It returns the shares in `order`.
func maxmin(total float64, order []string, claims map[string]float64) ([]string, map[string]float64) {
	got := map[string]float64{}
	var keys []string
	for _, k := range order {
		got[k] = 0
		keys = append(keys, k)
	}
	left := total
	need := map[string]float64{}
	var nk []string
	for _, k := range order {
		if claims[k] > 1e-9 {
			need[k] = claims[k]
			nk = append(nk, k)
		}
	}
	for left > 1e-9 && len(nk) > 0 {
		part := left / float64(len(nk))
		byNeed := append([]string(nil), nk...)
		sort.SliceStable(byNeed, func(i, j int) bool { return need[byNeed[i]] < need[byNeed[j]] })
		for _, k := range byNeed {
			g := math.Min(part, need[k])
			got[k] += g
			need[k] -= g
			left -= g
		}
		var keep []string
		for _, k := range nk {
			if need[k] > 1e-9 {
				keep = append(keep, k)
			}
		}
		nk = keep
	}
	return keys, got
}

// sharePlan is _share_plan: the period's bookkeeping against the shares (lending, saving, overdraft) and the next period's
// shares, allowances, miss cutoffs and ordinary rates.  It runs at the period's end, before the counters reset.
func (s *Sampler) sharePlan(period int) {
	cfg := s.Cfg
	sh := &s.sh
	vStar, a := s.VStar, cfg.RateEwma
	D, F := float64(cfg.BorrowPeriods), cfg.BorrowFloor
	save := cfg.Borrow == "save" || cfg.Borrow == "across+save"
	across := cfg.Borrow == "across" || cfg.Borrow == "across+save" || cfg.Borrow == "across+overdraft"
	overOK := cfg.Borrow == "overdraft" || cfg.Borrow == "across+overdraft"
	frac := cfg.BorrowFloorFrac
	set := map[string]bool{}
	for svc := range sh.base {
		set[svc] = true
	}
	for _, svc := range s.spansSvc.keys {
		set[svc] = true
	}
	svcs := make([]string, 0, len(set))
	for svc := range set {
		svcs = append(svcs, svc)
	}
	sort.Strings(svcs)
	cur := map[string][5]float64{}
	for _, svc := range svcs {
		cur[svc] = [5]float64{sh.base[svc], sh.lent[svc], sh.alloc[svc], sh.extra[svc], sh.ord[svc]}
	}
	roots := float64(s.keptByReason["root"] + s.keptByReason["late_root"])
	if !sh.hasRootExp {
		sh.rootExp, sh.hasRootExp = roots, true
	} else {
		sh.rootExp = (1-a)*sh.rootExp + a*roots
	}
	parents := float64(s.keptByReason["parent"] + s.keptByReason["parent_late"])
	if !sh.hasParExp {
		sh.parExp, sh.hasParExp = parents, true
	} else {
		sh.parExp = (1-a)*sh.parExp + a*parents
	}
	for _, svc := range svcs {
		d, n := float64(sh.dem[svc]), float64(sh.seenOrd[svc])
		if v, ok := sh.oExp[svc]; ok {
			sh.oExp[svc] = (1-a)*v + a*d
		} else {
			sh.oExp[svc] = d
		}
		if v, ok := sh.nExp[svc]; ok {
			sh.nExp[svc] = (1-a)*v + a*n
		} else {
			sh.nExp[svc] = n
		}
		rc := sh.rec[svc]
		if v, ok := sh.rExp[svc]; ok {
			sh.rExp[svc] = (1-a)*v + a*rc
		} else {
			sh.rExp[svc] = rc
		}
	}
	// this period against its own share (base minus lent): borrowed first, then the bank, then the overdraft
	for _, svc := range svcs {
		own := sh.base[svc] - sh.lent[svc]
		over := sh.spent[svc] - own
		bank := sh.bank[svc]
		if over > 0 {
			over -= math.Min(over, sh.alloc[svc])
			for over > 1e-9 && len(bank) > 0 {
				take := math.Min(over, bank[0].amount)
				bank[0].amount -= take
				over -= take
				if bank[0].amount <= 1e-9 {
					bank = bank[1:]
				}
			}
			if overOK {
				sh.debt[svc] = sh.debt[svc] + math.Max(0.0, over)
			}
		} else {
			under := -over
			if overOK && sh.debt[svc] > 0 {
				repay := math.Min(sh.debt[svc], under)
				sh.debt[svc] -= repay
				under -= repay
			}
			if save && under > 0 {
				bank = append(bank, &bankEntry{period, under})
			}
		}
		if save {
			var keep []*bankEntry
			for _, e := range bank {
				if float64(e.period) > float64(period)-D {
					keep = append(keep, e)
				}
			}
			bank = keep
		}
		sh.bank[svc] = bank
	}
	// the next period's shares
	// what stays outside the shares and comes off V* before the split: the roots, the records (record_charge common) and the
	// forced parents (keep_parent), each as its expected amount per period
	off := sh.rootExp
	if cfg.RecordCharge == "common" {
		off += s.recExp
	}
	off += s.cliExp // the client spans kept on the callers' plan rates (ClientPlan: an agent's, or the replay's for a corpus with client spans)
	if cfg.KeepParent {
		off += sh.parExp
	}
	vEff := math.Max(cfg.OrdinaryFloor*vStar, vStar-off)
	w := s.shareWeights(svcs)
	base, alloc, lent := map[string]float64{}, map[string]float64{}, map[string]float64{}
	for _, svc := range svcs {
		base[svc] = vEff * w[svc]
		alloc[svc], lent[svc] = 0, 0
	}
	if across {
		dem := map[string]float64{}
		deficit := map[string]float64{}
		var defOrder, lendOrder []string
		for _, svc := range svcs {
			dem[svc] = float64(sh.dem[svc])
			if dem[svc] > base[svc] {
				deficit[svc] = dem[svc] - base[svc]
				defOrder = append(defOrder, svc)
			}
		}
		lendable := map[string]float64{}
		var lv []float64
		for _, svc := range svcs {
			if _, isDef := deficit[svc]; isDef {
				continue
			}
			keep := F
			if frac > 0 {
				if cfg.LendKeep == "max" {
					keep = math.Max(F, frac*base[svc])
				} else {
					keep = frac * base[svc]
				}
			}
			lendable[svc] = math.Max(0.0, base[svc]-dem[svc]-keep)
			lendOrder = append(lendOrder, svc)
			lv = append(lv, lendable[svc])
		}
		pool := PySum(lv)
		if len(deficit) > 0 && pool > 0 {
			left := pool
			need := map[string]float64{}
			nk := append([]string(nil), defOrder...)
			for _, svc := range nk {
				need[svc] = deficit[svc]
			}
			for left > 1e-9 && len(nk) > 0 {
				part := left / float64(len(nk))
				byNeed := append([]string(nil), nk...)
				sort.SliceStable(byNeed, func(i, j int) bool { return need[byNeed[i]] < need[byNeed[j]] })
				for _, svc := range byNeed {
					g := math.Min(part, need[svc])
					alloc[svc] += g
					need[svc] -= g
					left -= g
				}
				var keep []string
				for _, svc := range nk {
					if need[svc] > 1e-9 {
						keep = append(keep, svc)
					}
				}
				nk = keep
			}
			used := pool - left
			for _, svc := range lendOrder {
				lent[svc] = lendable[svc] * used / pool
			}
		}
	}
	room := map[string]float64{}
	for _, svc := range svcs {
		if overOK {
			room[svc] = math.Max(0.0, D*base[svc]-sh.debt[svc])
		} else {
			room[svc] = 0
		}
	}
	if overOK && cfg.OverdraftLimit == "headroom" {
		H := math.Max(0.0, s.CapUnits-vStar)
		need := map[string]float64{}
		var needOrder []string
		for _, svc := range svcs {
			ownNext := base[svc] - lent[svc]
			if cfg.LendOutliersFirst {
				ownNext = base[svc]
			}
			x := math.Min(room[svc], float64(sh.dem[svc])-ownNext-alloc[svc])
			if x > 1e-9 {
				need[svc] = x
				needOrder = append(needOrder, svc)
			}
		}
		gotOrder, got := maxmin(H, needOrder, need)
		gv := make([]float64, 0, len(gotOrder))
		for _, svc := range gotOrder {
			gv = append(gv, got[svc])
		}
		left := H - PySum(gv)
		rest := map[string]float64{}
		var restOrder []string
		for _, svc := range svcs {
			if _, isNeed := need[svc]; !isNeed && room[svc] > 1e-9 {
				rest[svc] = room[svc]
				restOrder = append(restOrder, svc)
			}
		}
		_, got2 := maxmin(left, restOrder, rest)
		for _, svc := range restOrder {
			got[svc] = got2[svc]
		}
		for _, svc := range svcs {
			room[svc] = got[svc]
		}
	}
	newp := map[string]float64{} // the next period's ordinary rates, published once after the loop
	for _, svc := range svcs {
		debt := sh.debt[svc]
		var ordv float64
		if cfg.RecordCharge == "common" {
			ordv = math.Max(frac*base[svc], base[svc]-lent[svc]-sh.oExp[svc]-debt)
		} else {
			ordv = math.Max(frac*base[svc], base[svc]-lent[svc]-sh.oExp[svc]-sh.rExp[svc]-debt)
		}
		extra := alloc[svc]
		if save {
			bv := make([]float64, 0, len(sh.bank[svc]))
			for _, e := range sh.bank[svc] {
				bv = append(bv, e.amount)
			}
			extra += PySum(bv)
		}
		if overOK {
			extra += room[svc]
		}
		sh.base[svc], sh.lent[svc], sh.alloc[svc], sh.extra[svc], sh.ord[svc] = base[svc], lent[svc], alloc[svc], extra, ordv
		oRoom := base[svc] - lent[svc]
		if cfg.LendOutliersFirst {
			oRoom = base[svc]
		}
		oRoom = oRoom + extra - ordv - float64(sh.errs[svc])
		misses := append([]float64(nil), sh.miss[svc]...)
		sort.Sort(sort.Reverse(sort.Float64Slice(misses)))
		k := int(oRoom)
		n := len(misses)
		if sh.missN[svc] > n { // the central: the agents reported only their largest misses
			n = sh.missN[svc]
		}
		switch {
		case k >= n:
			sh.cut[svc] = 0.0
		case k <= 0:
			sh.cut[svc] = math.Inf(1)
		case k > len(misses): // beyond the reported misses: the smallest reported one (refuses a little more than exact)
			sh.cut[svc] = misses[len(misses)-1]
		default:
			sh.cut[svc] = misses[k-1]
		}
		newp[svc] = math.Min(1.0, ordv/math.Max(1.0, sh.nExp[svc]))
	}
	for svc, p := range s.planPub { // services outside this plan keep their published rate
		if _, ok := newp[svc]; !ok {
			newp[svc] = p
		}
	}
	s.publishPlan(newp)
	// the period's record (tests): this period's allowances, what it kept, the outlier demand, the debt and the bank left
	sh.lastShare = map[string][10]float64{}
	sh.lastStats = s.shareStats()
	for _, svc := range svcs {
		c := cur[svc]
		bv := make([]float64, 0, len(sh.bank[svc]))
		for _, e := range sh.bank[svc] {
			bv = append(bv, e.amount)
		}
		sh.lastShare[svc] = [10]float64{c[0], c[1], c[2], c[3], c[4], float64(sh.spentOut[svc]), float64(sh.spentOrd[svc]),
			float64(sh.dem[svc]), sh.debt[svc], PySum(bv)}
	}
	sh.orderedSvcs = svcs
	s.shReset()
}

// ShareReport is one service's account of the period that just ended and its allowances for the next, for the central's log
// line (diagnostics).
type ShareReport struct {
	Service                       string
	Base, Lent, Alloc, Extra, Ord float64 // the allowances in force in the period that ended
	Spent                         float64 // what the service kept, records at their cost under record_charge service
	Out, OrdKept, Dem, Err        int
	RefusedShare, RefusedCutoff   int
	Debt, Bank                    float64 // after the period's bookkeeping
	NextBase, NextLent, NextExtra float64 // the allowances published for the next period
	NextOrd, NextCut, NextPlanP   float64
}

// ShareReports is the per-service account of the period that just ended (after OnPeriodEnd, before the next LoadCounters).
func (s *Sampler) ShareReports() []ShareReport {
	sh := &s.sh
	out := make([]ShareReport, 0, len(sh.orderedSvcs))
	for _, svc := range sh.orderedSvcs {
		c := sh.lastShare[svc]
		x := sh.lastStats[svc]
		out = append(out, ShareReport{Service: svc, Base: c[0], Lent: c[1], Alloc: c[2], Extra: c[3], Ord: c[4], Out: int(c[5]), OrdKept: int(c[6]), Dem: int(c[7]),
			Debt: c[8], Bank: c[9], Spent: x.Spent, Err: x.Err, RefusedShare: x.RefusedShare, RefusedCutoff: x.RefusedCutoff,
			NextBase: sh.base[svc], NextLent: sh.lent[svc], NextExtra: sh.extra[svc], NextOrd: sh.ord[svc], NextCut: sh.cut[svc], NextPlanP: s.planP[svc]})
	}
	return out
}

// LastShare is the share record of the period that just ended (tests): per service base, lent, borrowed, extra, ordinary
// allowance, kept outliers, kept ordinary, outlier demand, debt and bank.
func (s *Sampler) LastShare() map[string][10]float64 { return s.sh.lastShare }

// LastRecords is the records of the period that just ended and their cost (tests).
func (s *Sampler) LastRecords() [2]float64 { return s.sh.lastRecords }

// closeRequest is _close_request: at a request's end (its root ends last), every interior span that was not kept leaves as a
// record if a span of the request was kept; each record is charged to its service's share.
func (s *Sampler) closeRequest(root *Span, req *RequestState, rootKept bool) {
	cands := req.RecCands
	if !rootKept && root.Interior {
		cands = append(append([]*Span(nil), cands...), root)
	}
	if (req.KeptN > 0 || rootKept) && len(cands) > 0 {
		c := s.Cfg.CkptRecordCost
		for _, sp := range cands {
			s.sh.releases = append(s.sh.releases, Release{sp.Idx, true, 1.0, "ckpt_record"})
			s.ChargeRecord(sp.Service, c)
		}
	}
	req.RecCands = nil
}

// ChargeRecord counts one record of a service (the agent calls it for a record it exports): always in the period's records,
// against the service's share only under record_charge service.
func (s *Sampler) ChargeRecord(service string, cost float64) {
	s.sh.recN++
	s.sh.recCost += cost
	if !s.sh.on {
		return
	}
	if s.Cfg.RecordCharge == "service" {
		s.sh.spent[service] += cost
	}
	s.sh.rec[service] += cost
	s.sh.recBySvc[service]++
}

// ClientPlan decides a client span under the per-service budget: an ordinary span of its caller, kept when the request's coin (or
// the span's, by plan_coin) falls under the caller's plan rate, outside the shares (the reference budgets server spans; the client
// keeps' expected count per period comes off V* before the split, like roots and records).  The request budget still applies, and
// a span forced by keep_parent is kept at p = 1 outside the shares too.
func (s *Sampler) ClientPlan(sp *Span, req *RequestState) Decision {
	if s.parentForcing() && s.forced[sp.SpanID] {
		delete(s.forced, sp.SpanID)
		if s.Cfg.ParentRecord {
			return s.parentRecord(sp)
		}
		return s.shareSpend(sp, req, 1.0, "parent", false)
	}
	p, ok := s.planP[sp.Service]
	if !ok {
		p = s.Cfg.InitialPlanP
	}
	switch s.Cfg.PlanCoin {
	case "trace_hash":
		if p <= 0.0 || s.planU(req) >= p {
			return Decision{false, p, "plan_coin"}
		}
	case "hash":
		if p <= 0.0 || (p < 1.0 && CoinU(sp.SpanID) >= p) {
			return Decision{false, p, "plan_coin"}
		}
	default:
		if p <= 0.0 || (p < 1.0 && s.rng.Random() >= p) {
			return Decision{false, p, "plan_coin"}
		}
	}
	if s.Cfg.BudgetScope == "local" {
		b, ok := req.BudgetByHost[sp.Host]
		if !ok {
			b = req.Budget0
		}
		if b <= 0 {
			return Decision{false, p, "budget"}
		}
		req.BudgetByHost[sp.Host] = b - 1
	} else {
		if req.Budget <= 0 {
			return Decision{false, p, "budget"}
		}
		req.Budget--
	}
	s.cliKept++
	s.keptTotal++
	s.keptByReason["client"]++
	return Decision{true, p, "plan"}
}

// CliExp is the client keeps' expected count per period (off V* before the split under the shares).
func (s *Sampler) CliExp() float64 { return s.cliExp }

// ClientEnd is the replay's decision for a CLIENT span, as the agent takes it (client_spans plan): under the shares ClientPlan;
// under the pool the plan branch alone (the agent's planOnly: OnEnd with the table hidden and the status ok), counted as a
// span of its service and host.  A client span is never a calibration sample (observe), and a keep marks the request kept for
// its records (the agent's kept notice).
func (s *Sampler) ClientEnd(sp *Span, req *RequestState) Decision {
	var d Decision
	if s.sh.on {
		d = s.ClientPlan(sp, req)
	} else {
		d = s.clientPool(sp, req)
	}
	if d.Keep && s.Cfg.Records != "none" {
		req.KeptN++
	}
	return d
}

func (s *Sampler) clientPool(sp *Span, req *RequestState) Decision {
	s.rng.deciding(sp.SpanID)
	s.spansHost[sp.Host] += 1 + sp.DroppedBefore
	s.svcHost[sp.Service] = sp.Host
	s.spansSvc.set(sp.Service, s.spansSvcGet(sp.Service)+1+float64(sp.DroppedBefore))
	if s.parentForcing() && s.forced[sp.SpanID] {
		delete(s.forced, sp.SpanID)
		if s.Cfg.ParentRecord {
			return s.parentRecord(sp)
		}
		return s.spend(sp, req, 1.0, "parent")
	}
	p, ok := s.planP[sp.Service]
	if !ok {
		p = s.Cfg.InitialPlanP
	}
	switch s.Cfg.PlanCoin {
	case "trace_hash":
		if p <= 0.0 || s.planU(req) >= p {
			return Decision{false, p, "plan_coin"}
		}
	case "hash":
		if p <= 0.0 || (p < 1.0 && CoinU(sp.SpanID) >= p) {
			return Decision{false, p, "plan_coin"}
		}
	default:
		if p <= 0.0 || (p < 1.0 && s.rng.Random() >= p) {
			return Decision{false, p, "plan_coin"}
		}
	}
	return s.spend(sp, req, p, "plan")
}

// TakeReleases drains the decisions made after a span's end (the replay calls it after every OnEnd).
func (s *Sampler) TakeReleases() []Release {
	out := s.sh.releases
	s.sh.releases = nil
	return out
}
