package slobudget

import (
	"fmt"
	"math"
	"sort"
)

// RequestState is the per-request state that rides in baggage (sampler.RequestState).
type RequestState struct {
	TraceID      uint64
	Route        string
	Class        string
	Budget       int
	Budget0      int
	BudgetByHost map[string]int // budget_scope local: per (request, host)
	Flag         bool           // response-path flag: a span of this request was kept
	KeptN        int            // records: spans of this request kept so far
	RecCands     []*Span        // records: its interior spans not kept, waiting for the request's end
}

// Decision is what on_end returns: keep, the stamped p and the reason
// (a keep reason or a refusal reason).
type Decision struct {
	Keep   bool
	P      float64
	Reason string
}

// PeriodDiag mirrors the per-period diagnostics dict of the Python sampler.
type PeriodDiag struct {
	Period          int
	B               float64
	Requests        int
	CollectorVolume float64
	Kept            int
	KeptOutlier     int
	NNeed           float64
	ByReason        map[string]int
	Frozen          []string
	PriorHits       int
	PlanPMean       float64
}

// Sampler is sampler.BudgetSampler: the chosen mechanism.
type Sampler struct {
	Cfg    Config
	Cal    *Calibrator // the per-period calibration (nil only when calib_source is oracle)
	Oracle *Calibrator // the ground-truth table (tests, calib_source oracle)
	rng    coins       // the seeded stream (PyRandom), or the deciding span's own draws (coin_source: span)
	g      func(float64) float64

	calibrated  bool
	within      bool // own_measure within_service: a span counts from its request's arrival
	flagReasons map[string]bool
	NNeed       float64
	Hosts       []string
	VStar       float64
	B           float64
	REXp        float64 // R_exp (nil in Python until the first period: hasR)
	hasR        bool
	outExp      float64
	nExp        *orderedMap // N_exp: insertion order matters for the float sum in replan
	share       map[string]float64
	poolFull    map[string]float64
	pool        map[string]float64
	poolStart   map[string]float64 // the pool each host started the period with (PoolFull)
	planP       map[string]float64 // the ordinary rates the decisions use
	planPub     map[string]float64 // the rates as published (what the in-service filter polls); = planP unless FilterOn
	planPrev    map[string]float64 // ... as published at the previous period\'s end
	svcHost     map[string]string
	frozen      map[string]bool
	healthyRate map[string]float64
	quiet       map[string]int  // frozen services: consecutive periods below the trigger
	thrPeriods  map[string]int  // freeze_arm_periods: periods in which the service had a threshold (_thr_periods)
	ratioWithin map[string]int  // freeze_release_ratio: consecutive frozen periods with the fresh threshold within R (_ratio_within)
	forced      map[uint64]bool // keep_parent / parent_record: span ids to keep (or record) when they end (_forced)
	slo         map[string]float64 // route -> end-to-end SLO (s): late_root

	// per-period counters (reset at the period end)
	nseen        map[string]int // outliers counted by the N_need rule (kept or coin-dropped)
	coinDropped  map[string]int // outliers the N_need coin dropped (the agent's period_detail_log)
	ndet         map[string]int // outliers detected (including those refused by budget / pool)
	spansSvc     *orderedMap    // _spans_svc, ordered: its iteration order seeds N_exp's order
	spansHost    map[string]int
	requests     int
	keptOutlier  int
	keptTotal    int
	keptByReason map[string]int

	exhaustedReason string
	Diag            []PeriodDiag

	sh        shareState // the per-service budget and the records (shares.go)
	recExp    float64    // records: EWMA of their cost per period (off V* before the split, or off the unbounded plan target)
	hasRecExp bool
	cliKept   int // client spans kept this period under the shares (ClientPlan): outside the shares, off V* before the split
	cliExp    float64
	hasCliExp bool
	PeriodLen float64 // the period in seconds (the rate index's rates are spans per second)
	CapUnits  float64 // the collector cap in span units (overdraft_limit headroom)
}

// NewSampler is BudgetSampler(cfg) + start_run(ctx): corpus facts (hosts,
// services, SLOs, graph), the volume target and the seed of the coin RNG.
// services is the number of distinct services (for the relative N_need).
func NewSampler(cfg Config, graph *CallGraph, routesSLO map[string]float64, hosts []string, nServices int,
	vStar float64, seed uint64, oracle *Calibrator) (*Sampler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	g, _ := growth(cfg.PRule)
	s := &Sampler{Cfg: cfg, g: g, rng: NewPyRandom(seed), VStar: vStar, Oracle: oracle}
	if cfg.CoinSource == "span" {
		s.rng = &spanCoins{}
	}
	s.calibrated = cfg.CalibSource != "oracle"
	s.within = cfg.OwnMeasure == "within_service"
	prior := "none"
	if s.calibrated {
		prior = cfg.ColdPrior
	}
	cal, err := NewCalibrator(graph, routesSLO, cfg.CalibQ, cfg.MinClassSamples, cfg.CalibWindow, cfg.UseClass, prior, cfg.TableSmooth)
	if err != nil {
		return nil, err
	}
	s.Cal = cal
	s.Cal.Within = s.within
	s.Cal.RateIndex, s.Cal.RateAlpha, s.Cal.RateRatio = cfg.TableMode == "rate", cfg.RateAlpha, cfg.RateRatio
	s.PeriodLen, s.CapUnits = 5.0, 1.25*vStar
	if !s.calibrated && oracle == nil {
		return nil, fmt.Errorf("oracle table requested but none provided")
	}
	if !s.calibrated && oracle.Within != s.within {
		return nil, fmt.Errorf("the oracle table is on another own_measure")
	}
	s.flagReasons = map[string]bool{"outlier": true, "escalate": true, "parent": true, "credit": true, "reserve": true}
	if cfg.RootFlagOn == "any" {
		s.flagReasons["plan"] = true
	}
	nSvc := nServices
	if nSvc < 1 {
		nSvc = 1
	}
	switch {
	case cfg.Unbounded || (cfg.NNeedMode == "fixed" && math.IsInf(cfg.NNeed, 1)):
		s.NNeed = math.Inf(1)
	case cfg.NNeedMode == "relative":
		s.NNeed = math.Max(float64(cfg.NMin), math.Floor(cfg.NNeedFrac*vStar/float64(nSvc)))
	default:
		s.NNeed = cfg.NNeed
	}
	s.Hosts = append([]string(nil), hosts...)
	s.B = cfg.InitialBudget
	s.nExp = newOrderedMap()
	s.share = map[string]float64{}
	s.poolFull = map[string]float64{}
	s.pool = map[string]float64{}
	s.poolStart = map[string]float64{}
	n := len(s.Hosts)
	if n < 1 {
		n = 1
	}
	for _, h := range s.Hosts {
		s.share[h] = 1.0 / float64(n)
		if cfg.Unbounded {
			s.poolFull[h] = math.Inf(1)
		} else {
			s.poolFull[h] = math.Max(1, PyRound(cfg.PoolFactor*vStar*s.share[h]))
		}
	}
	s.setPools()
	s.planP = map[string]float64{}
	s.planPub = map[string]float64{}
	s.svcHost = map[string]string{}
	s.frozen = map[string]bool{}
	s.healthyRate = map[string]float64{}
	s.quiet = map[string]int{}
	s.thrPeriods = map[string]int{}
	s.ratioWithin = map[string]int{}
	s.forced = map[uint64]bool{}
	s.slo = map[string]float64{}
	for r, v := range routesSLO {
		s.slo[r] = v
	}
	s.resetCounters()
	return s, nil
}

// Force marks a span id to be kept at p = 1 (reason "parent") when it ends: the
// collector agent calls it for a parent forced by another agent (keep_parent).
func (s *Sampler) Force(spanID uint64) { s.forced[spanID] = true }

// Unforce drops a forced span id (the agent expires entries whose span never came).
func (s *Sampler) Unforce(spanID uint64) { delete(s.forced, spanID) }

// IsForced reports whether a span id is forced.
func (s *Sampler) IsForced(spanID uint64) bool { return s.forced[spanID] }

// forceParent is keep_parent: the kept outlier's parent (the caller's client span when the corpus has them) and, with
// keep_parent_anchor, its checkpoint anchor (the caller's server span), as the agent forces them.  An agent's spans carry no
// AnchorSpanID: it forces the anchor itself from the _br attribute.
func (s *Sampler) forceParent(sp *Span) {
	s.forced[sp.ParentSpanID] = true
	if s.Cfg.KeepParent && s.Cfg.KeepParentAnchor && !s.Cfg.ParentRecord && sp.AnchorSpanID != 0 && sp.AnchorSpanID != sp.ParentSpanID {
		s.forced[sp.AnchorSpanID] = true
	}
}

// parentRecord is _parent_record (parent_record, 2026-11-30): the forced parent of a kept outlier leaves as a record (what the
// agent's makeRecord keeps: ids, times, kind, name, status) at CkptRecordCost, charged as the checkpoint records are; it is
// neither a calibration sample nor a flag, and it does not count in keptTotal (as a ckpt_record).
func (s *Sampler) parentRecord(sp *Span) Decision {
	s.keptByReason["parent_record"]++
	s.ChargeRecord(sp.Service, s.Cfg.CkptRecordCost)
	return Decision{true, 1.0, "parent_record"}
}

// parentForcing reports whether kept outliers force their parent (keep_parent, or parent_record for a record).
func (s *Sampler) parentForcing() bool { return s.Cfg.KeepParent || s.Cfg.ParentRecord }

// ForceKeep keeps a span the sampler already dropped because a force for it came late (keep_parent, the agent's grace
// window): the forced spend at p = 1 with the reason parent_late; the span was counted as seen when it was decided.
func (s *Sampler) ForceKeep(sp *Span, req *RequestState) Decision {
	delete(s.forced, sp.SpanID)
	if s.Cfg.ParentRecord { // the late forced parent leaves as a record too
		return s.parentRecord(sp)
	}
	if s.sh.on {
		return s.shareSpend(sp, req, 1.0, "parent_late", false)
	}
	return s.spend(sp, req, 1.0, "parent_late")
}

func (s *Sampler) resetCounters() {
	s.sh.recN, s.sh.recCost = 0, 0
	s.cliKept = 0
	s.nseen = map[string]int{}
	s.coinDropped = map[string]int{}
	s.ndet = map[string]int{}
	s.spansSvc = newOrderedMap()
	s.spansHost = map[string]int{}
	s.requests = 0
	s.keptOutlier = 0
	s.keptTotal = 0
	s.keptByReason = map[string]int{}
}

func (s *Sampler) setPools() {
	for h, full := range s.poolFull {
		if s.Cfg.Unbounded || math.IsInf(full, 1) {
			s.pool[h] = math.Inf(1)
		} else {
			s.pool[h] = full
		}
		s.poolStart[h] = s.pool[h]
	}
}

// coins is random(): the seeded stream, or the deciding span's own draws.
type coins interface {
	Random() float64
	deciding(spanID uint64)
}

func (r *PyRandom) deciding(uint64) {}

// spanCoins is SpanCoins: random() = SpanCoin(the deciding span, the draw's number).
type spanCoins struct {
	cur  uint64
	draw int
}

func (c *spanCoins) deciding(spanID uint64) { c.cur, c.draw = spanID, 0 }
func (c *spanCoins) Random() float64 {
	c.draw++
	return SpanCoin(c.cur, c.draw)
}

// CountDropped is on_count_record: an in-service filter's count record at a period's end, n ordinary spans of the service
// it dropped since its last report; they count as seen by the service and its host (the plan rates and the host pools).
func (s *Sampler) CountDropped(service, host string, n int) {
	s.spansSvc.set(service, s.spansSvcGet(service)+float64(n))
	s.spansHost[host] += n
	s.svcHost[service] = host
	if s.sh.on { // ... and by its share's ordinary count (they are ordinary spans by construction)
		s.sh.seenOrd[service] += n
	}
}

// OnRootStart is on_root_start: issue the integer budget (stochastic rounding of B).
func (s *Sampler) OnRootStart(sp *Span, req *RequestState) {
	s.rng.deciding(sp.SpanID)
	s.requests++
	req.Flag = false
	if s.Cfg.Unbounded {
		req.Budget, req.Budget0 = 1<<30, 1<<30
	} else {
		b := int(s.B) // int() truncates like Python's int() for B >= 0
		if s.rng.Random() < s.B-float64(b) {
			b++
		}
		if b < 1 {
			b = 1
		}
		req.Budget, req.Budget0 = b, b
	}
	if s.Cfg.BudgetScope == "local" {
		req.BudgetByHost = map[string]int{}
	}
}

// LookupB is _lookup_b: the own-time share b_i in force for (route, class, service).
func (s *Sampler) LookupB(route, cls, service string) (float64, bool) {
	if !s.calibrated {
		return s.Oracle.LookupB(route, cls, service)
	}
	return s.Cal.LookupB(route, cls, service)
}

// Lookup is _lookup_key: the T_i in force for (route, class, service).
func (s *Sampler) Lookup(route, cls, service string) (float64, bool) {
	if !s.calibrated {
		return s.Oracle.Lookup(route, cls, service)
	}
	return s.Cal.Lookup(route, cls, service)
}

func (s *Sampler) observe(sp *Span, p float64, reason string) {
	if !s.calibrated {
		return
	}
	if s.Cfg.CalibSource == "plan" && reason != "plan" && reason != "root" {
		return
	}
	if sp.IsClient { // the caller's view of a call: the central calibrates server spans only
		return
	}
	s.Cal.Observe(sp, p)
}

func (s *Sampler) exhausted(sp *Span, req *RequestState) bool {
	if s.Cfg.Unbounded {
		return false
	}
	if s.Cfg.BudgetScope == "local" {
		b, ok := req.BudgetByHost[sp.Host]
		if !ok {
			b = req.Budget0
		}
		if b <= 0 {
			s.exhaustedReason = "budget"
			return true
		}
	} else if req.Budget <= 0 {
		s.exhaustedReason = "budget"
		return true
	}
	if p, ok := s.pool[sp.Host]; ok && p <= 0 {
		s.exhaustedReason = "pool"
		return true
	}
	return false
}

func (s *Sampler) account(sp *Span, req *RequestState, p float64, reason string) Decision {
	s.keptTotal++
	s.keptByReason[reason]++
	if reason != "plan" {
		s.keptOutlier++
	}
	s.observe(sp, p, reason)
	if !sp.IsRoot {
		if s.flagReasons[reason] {
			req.Flag = true
		}
		return Decision{true, p, reason}
	}
	return Decision{true, p, reason}
}

func (s *Sampler) spend(sp *Span, req *RequestState, p float64, reason string) Decision {
	if s.exhausted(sp, req) {
		return Decision{false, p, s.exhaustedReason}
	}
	if !s.Cfg.Unbounded {
		if s.Cfg.BudgetScope == "local" {
			b, ok := req.BudgetByHost[sp.Host]
			if !ok {
				b = req.Budget0
			}
			req.BudgetByHost[sp.Host] = b - 1
		} else {
			req.Budget--
		}
		if cur, ok := s.pool[sp.Host]; ok {
			s.pool[sp.Host] = cur - 1
		} else {
			s.pool[sp.Host] = math.Inf(1) // Python: self._pool.get(host, inf) - 1 stays inf
		}
	}
	return s.account(sp, req, p, reason)
}

func (s *Sampler) keepRoot(sp *Span) Decision { return s.keepRootAs(sp, "root") }

// keepRootAs is _keep_root: the root kept at p = 1 outside the request budget and the host pool, with the given reason
// (root, or late_root for a request over its SLO).
func (s *Sampler) keepRootAs(sp *Span, reason string) Decision {
	s.keptTotal++
	s.keptByReason[reason]++
	s.observe(sp, 1.0, "root")
	return Decision{true, 1.0, reason}
}

func (s *Sampler) decideRoot(sp *Span, req *RequestState) Decision {
	if s.Cfg.LateRoot { // (b): a request over its route's SLO keeps its root
		if slo, ok := s.slo[sp.Route]; ok && sp.Duration > slo {
			return s.keepRootAs(sp, "late_root")
		}
	}
	pol := s.Cfg.RootPolicy
	if pol == "pin" {
		return s.keepRoot(sp)
	}
	s.spansSvc.set(sp.Service, s.spansSvcGet(sp.Service)+1) // the root service gets a plan rate
	if pol == "on_demand" && req.Flag {
		return s.keepRoot(sp)
	}
	return s.decideSpan(sp, req)
}

func (s *Sampler) spansSvcGet(svc string) float64 {
	v, _ := s.spansSvc.get(svc)
	return v
}

// SpansSvc is the spans of a service seen this period (tests).
func (s *Sampler) SpansSvc(svc string) (float64, bool) { return s.spansSvc.get(svc) }

// outlierTest is _outlier_test: is the span an outlier, and by how much does it miss its
// threshold (>= 0)?
func (s *Sampler) outlierTest(sp *Span) (outlier bool, miss float64) {
	if s.Cfg.OutlierTrigger == "own" {
		if b, ok := s.LookupB(sp.Route, sp.ReqClass, sp.Service); ok { // else cold start: plan sampling only
			own := sp.Own
			if s.within {
				own = sp.Own + sp.Wait
			}
			miss = (own - b) / b
			outlier = miss > s.Cfg.OwnMargin || !sp.StatusOK // own time over its share
		}
	} else if T, hasT := s.Lookup(sp.Route, sp.ReqClass, sp.Service); hasT { // else cold start: plan sampling only
		miss = (sp.Duration - T) / T
		outlier = miss > s.Cfg.OutlierMargin || !sp.StatusOK // margin 0: the plain over-T rule
	}
	if miss < 0.0 {
		miss = 0.0
	}
	return outlier, miss
}

// decideSpan is _decide_span: the Decide(...) of the plan.  It reads the
// span, the baggage state and the per-period counters only.
func (s *Sampler) decideSpan(sp *Span, req *RequestState) Decision {
	svc := sp.Service
	if s.parentForcing() && s.forced[sp.SpanID] { // the parent of a kept outlier
		delete(s.forced, sp.SpanID)
		if s.Cfg.ParentRecord { // the forced parent leaves as a record
			return s.parentRecord(sp)
		}
		if s.sh.on { // outside the shares: its expected count comes off V* before the split
			return s.shareSpend(sp, req, 1.0, "parent", false)
		}
		return s.spend(sp, req, 1.0, "parent")
	}
	if s.sh.on {
		return s.decideShare(sp, req)
	}
	outlier, miss := s.outlierTest(sp)
	if outlier {
		s.ndet[svc]++
		if s.exhausted(sp, req) {
			return Decision{false, 0.0, s.exhaustedReason} // _try_credit with outlier_credit none
		}
		n := s.nseen[svc] + 1
		s.nseen[svc] = n
		p := 1.0
		if float64(n) > s.NNeed {
			p = math.Min(1.0, s.NNeed/float64(n)*s.g(miss))
		}
		if p < 1.0 && s.rng.Random() >= p {
			s.coinDropped[svc]++
			return Decision{false, p, "outlier_coin"}
		}
		d := s.spend(sp, req, p, "outlier")
		if d.Keep && s.parentForcing() && !sp.IsRoot {
			s.forceParent(sp)
		}
		return d
	}
	p, ok := s.planP[svc]
	if !ok {
		p = s.Cfg.InitialPlanP
	}
	if s.Cfg.PlanCoin == "trace_hash" {
		if p <= 0.0 || s.planU(req) >= p {
			return Decision{false, p, "plan_coin"}
		}
	} else if s.Cfg.PlanCoin == "hash" {
		if p <= 0.0 || (p < 1.0 && CoinU(sp.SpanID) >= p) {
			return Decision{false, p, "plan_coin"}
		}
	} else if p <= 0.0 || (p < 1.0 && s.rng.Random() >= p) {
		return Decision{false, p, "plan_coin"}
	}
	return s.spend(sp, req, p, "plan")
}

// OnEnd is on_end: the decision for one finished span.
func (s *Sampler) OnEnd(sp *Span, req *RequestState) Decision {
	s.rng.deciding(sp.SpanID)
	s.spansHost[sp.Host] += 1 + sp.DroppedBefore
	s.svcHost[sp.Service] = sp.Host
	if sp.IsRoot {
		s.spansSvc.set(sp.Service, s.spansSvcGet(sp.Service)+float64(sp.DroppedBefore))
		d := s.decideRoot(sp, req)
		if s.Cfg.Records != "none" {
			s.closeRequest(sp, req, d.Keep)
		}
		return d
	}
	s.spansSvc.set(sp.Service, s.spansSvcGet(sp.Service)+1+float64(sp.DroppedBefore))
	d := s.decideSpan(sp, req)
	if s.Cfg.Records != "none" {
		if d.Keep {
			req.KeptN++
		} else if sp.Interior {
			req.RecCands = append(req.RecCands, sp)
		}
	}
	return d
}

// freezeSet is _freeze_set: services whose calibration is held for the next table.  A service
// the rate trigger froze stays frozen until its FreezeRelease-th consecutive period below it.
// 2026-11-29: with FreezeArmPeriods the healthy rate is learned only from periods in which the
// service has a threshold and the trigger arms after that many such periods; with
// FreezeReleaseRatio R a frozen service whose fresh threshold stays within [1/R, R] of the frozen
// one for FreezeReleasePeriods periods is released (the fresh table adopted at this rebuild), and
// one whose fresh threshold is beyond R stays frozen through the quiet release.
func (s *Sampler) freezeSet() map[string]bool {
	cfg := s.Cfg
	out := map[string]bool{}
	hasTable := s.Cal.HasTable()
	R := cfg.FreezeReleaseRatio
	s.Cal.KeepFrozenSamples = R > 0
	withThr := map[string]bool{} // the services that have a threshold this period
	for k := range s.Cal.B {
		withThr[k.Service] = true
	}
	for _, svc := range s.spansSvc.keys {
		nSp := s.spansSvc.vals[svc]
		nOut := s.ndet[svc]
		if cfg.FreezeTrigger == "count" {
			if float64(nOut) > s.NNeed {
				out[svc] = true
			}
			continue
		}
		if !hasTable || nSp <= 0 {
			continue
		}
		rate := float64(nOut) / nSp
		base, hasBase := s.healthyRate[svc]
		hasThr := withThr[svc]
		if hasThr {
			s.thrPeriods[svc]++
		}
		armed := cfg.FreezeArmPeriods <= 0 || s.thrPeriods[svc] >= cfg.FreezeArmPeriods // (a)
		frozen := s.frozen[svc]
		ratio, hasRatio := 0.0, false
		if frozen && R > 0 { // (b): the fresh threshold against the frozen one
			ratio, hasRatio = s.Cal.FreshRatio(svc)
			if hasRatio && 1.0/R <= ratio && ratio <= R {
				s.ratioWithin[svc]++
			} else {
				s.ratioWithin[svc] = 0
			}
			if s.ratioWithin[svc] >= cfg.FreezeReleasePeriods {
				delete(s.quiet, svc)
				delete(s.ratioWithin, svc)
				continue // released: the window's fresh samples are adopted at this rebuild
			}
		}
		if armed && hasBase && nOut >= cfg.NMin && rate >= cfg.FreezeRateMult*math.Max(base, cfg.FreezeRateFloor) {
			out[svc] = true
			s.quiet[svc] = 0
		} else if frozen && s.quiet[svc]+1 < cfg.FreezeRelease {
			s.quiet[svc]++ // below the trigger, not yet released
			out[svc] = true
		} else if frozen && R > 0 && hasRatio && ratio > R {
			out[svc] = true // (b): beyond R, the fresh samples still say fault: stays frozen
		} else {
			delete(s.quiet, svc)
			delete(s.ratioWithin, svc)
			if cfg.FreezeArmPeriods <= 0 || hasThr { // (a): learned only from periods with a threshold
				if !hasBase {
					s.healthyRate[svc] = rate
				} else {
					s.healthyRate[svc] = (1-cfg.FreezeEwma)*base + cfg.FreezeEwma*rate
				}
			}
		}
	}
	return out
}

// OnPeriodEnd is on_period_end: calibration, refill, pools, plan.
func (s *Sampler) OnPeriodEnd(period int, collectorVolume float64) {
	cfg, vStar := s.Cfg, s.VStar
	s.planPrev = s.planPub // the rates published at the previous period's end (the rise rule's reference; replan and sharePlan both publish here)
	if s.calibrated {
		if cfg.TableMode == "rate" { // the services' arrival rates: spans per second this period, count records included
			rates := map[string]float64{}
			for _, svc := range s.spansSvc.keys {
				rates[svc] = s.spansSvc.vals[svc] / s.PeriodLen
			}
			s.Cal.SetRates(rates)
		}
		if cfg.CalibSource == "frozen" {
			s.frozen = s.freezeSet()
			s.Cal.EndPeriod(s.frozen)
		} else {
			s.Cal.EndPeriod(nil)
		}
	}
	R := s.requests
	if R > 0 {
		if !s.hasR {
			s.REXp, s.hasR = float64(R), true
		} else {
			s.REXp = (1-cfg.RateEwma)*s.REXp + cfg.RateEwma*float64(R)
		}
	}
	bRaw := s.B
	if !cfg.Unbounded && R > 0 && s.hasR && s.REXp != 0 {
		K := collectorVolume
		if K > 0 {
			u := (K / float64(R)) / s.B
			bRaw = vStar / (s.REXp * u)
		} else {
			bRaw = cfg.BMax
		}
		bRaw = math.Min(cfg.BMax, math.Max(cfg.BMin, bRaw))
		s.B = (1-cfg.Alpha)*s.B + cfg.Alpha*bRaw
	}
	totalHost := 0
	for _, n := range s.spansHost {
		totalHost += n
	}
	if totalHost != 0 && !cfg.Unbounded {
		for _, h := range s.Hosts {
			share := float64(s.spansHost[h]) / float64(totalHost)
			s.share[h] = (1-cfg.RateEwma)*s.share[h] + cfg.RateEwma*share
			s.poolFull[h] = math.Max(1, PyRound(cfg.PoolFactor*vStar*s.share[h]))
		}
	}
	s.setPools()
	s.outExp = (1-cfg.RateEwma)*s.outExp + cfg.RateEwma*float64(s.keptOutlier)
	for _, svc := range s.spansSvc.keys {
		n := s.spansSvc.vals[svc]
		if prev, ok := s.nExp.get(svc); ok {
			s.nExp.set(svc, (1-cfg.RateEwma)*prev+cfg.RateEwma*n)
		} else {
			s.nExp.set(svc, n)
		}
	}
	if cfg.Records != "none" || cfg.ParentRecord {
		rc := s.sh.recCost
		if !s.hasRecExp {
			s.recExp, s.hasRecExp = rc, true
		} else {
			s.recExp = (1-cfg.RateEwma)*s.recExp + cfg.RateEwma*rc
		}
	}
	if s.sh.on { // the client keeps (ClientPlan) come off V* before the split
		ck := float64(s.cliKept)
		if !s.hasCliExp {
			s.cliExp, s.hasCliExp = ck, true
		} else {
			s.cliExp = (1-cfg.RateEwma)*s.cliExp + cfg.RateEwma*ck
		}
	}
	s.replan(vStar)
	priorHits := 0
	if s.calibrated {
		priorHits, s.Cal.PriorHits = s.Cal.PriorHits, 0
	}
	frozen := make([]string, 0, len(s.frozen))
	for svc := range s.frozen {
		frozen = append(frozen, svc)
	}
	sort.Strings(frozen)
	pm := cfg.InitialPlanP
	if len(s.planP) > 0 {
		sum := 0.0
		for _, p := range s.planP {
			sum += p
		}
		pm = sum / float64(len(s.planP))
	}
	by := map[string]int{}
	for k, v := range s.keptByReason {
		by[k] = v
	}
	s.Diag = append(s.Diag, PeriodDiag{Period: period, B: s.B, Requests: R, CollectorVolume: collectorVolume, Kept: s.keptTotal,
		KeptOutlier: s.keptOutlier, NNeed: s.NNeed, ByReason: by, Frozen: frozen, PriorHits: priorHits, PlanPMean: pm})
	s.sh.lastRecords = [2]float64{float64(s.sh.recN), s.sh.recCost} // the records' own line
	if s.sh.on {
		s.sharePlan(period)
	}
	s.resetCounters()
}

// replan is _replan: ordinary-span rates for the next period.
func (s *Sampler) replan(vStar float64) {
	cfg := s.Cfg
	if s.nExp.len() == 0 || !s.hasR || s.REXp == 0 {
		return
	}
	vals := make([]float64, len(s.nExp.keys))
	for i, svc := range s.nExp.keys {
		vals[i] = s.nExp.vals[svc]
	}
	total := PySum(vals)
	if total <= 0 {
		return
	}
	var target float64
	if cfg.Unbounded {
		roots := 0.0
		if cfg.RootPolicy == "pin" {
			roots = s.REXp
		}
		recs := 0.0 // the records count in the arm's volume
		if cfg.Records != "none" || cfg.ParentRecord {
			recs = s.recExp
		}
		target = math.Max(cfg.OrdinaryFloor*vStar, vStar-roots-s.outExp-recs)
	} else {
		perRequest := math.Max(cfg.OrdinaryFloor*s.B, cfg.PlanFill*(s.B-s.outExp/s.REXp))
		target = perRequest * s.REXp
	}
	switch cfg.Plan {
	case "uniform":
		p := math.Min(1.0, target/total)
		newp := map[string]float64{}
		for _, svc := range s.nExp.keys {
			newp[svc] = p
		}
		s.publishPlan(newp)
	case "sqrt":
		w := map[string]float64{}
		ws := make([]float64, 0, len(s.nExp.keys))
		for _, svc := range s.nExp.keys {
			w[svc] = math.Sqrt(s.nExp.vals[svc])
			ws = append(ws, w[svc])
		}
		wsum := PySum(ws)
		newp := map[string]float64{}
		for _, svc := range s.nExp.keys {
			n := s.nExp.vals[svc]
			newp[svc] = math.Min(1.0, (target*w[svc]/wsum)/math.Max(1.0, n))
		}
		s.publishPlan(newp)
	}
}

// Frozen returns the services held at the last period end (sorted).
func (s *Sampler) Frozen() []string {
	out := make([]string, 0, len(s.frozen))
	for svc := range s.frozen {
		out = append(out, svc)
	}
	sort.Strings(out)
	return out
}

// publishPlan is _publish_plan: the next period's ordinary rates, published for the in-service filter's poll (planPub) and in
// force for the decisions (planP).  With FilterOn a service's rise takes effect one period after its publication, so that the
// filter, at most one table stale, has a rate at least the one the agent decides at; a cut applies at once.
func (s *Sampler) publishPlan(newp map[string]float64) {
	eff := make(map[string]float64, len(newp))
	for svc, p := range newp {
		if prev, ok := s.planPrev[svc]; ok && s.Cfg.FilterOn {
			eff[svc] = math.Min(p, prev)
		} else {
			eff[svc] = p
		}
	}
	s.planP, s.planPub = eff, newp
}

// PlanPub is the service's ordinary rate as published (what the in-service filter polls).
func (s *Sampler) PlanPub(svc string) float64 {
	if p, ok := s.planPub[svc]; ok {
		return p
	}
	return s.Cfg.InitialPlanP
}

// PlanP returns the ordinary-span rate in force for a service.
func (s *Sampler) PlanP(svc string) float64 {
	if p, ok := s.planP[svc]; ok {
		return p
	}
	return s.Cfg.InitialPlanP
}

// PoolFull returns the pool the host started this period with (+Inf when unbounded or unknown).  It is not poolFull,
// which an update of the central may already have set for the next period (ApplyCentral).
func (s *Sampler) PoolFull(host string) float64 {
	if s.Cfg.Unbounded {
		return math.Inf(1)
	}
	if p, ok := s.poolStart[host]; ok {
		return p
	}
	return math.Inf(1)
}

// ServiceDetail is one service's state at a period's end for the agent's period_detail_log: the own-time shares b of the
// calibrated table for its keys (seconds; the outlier test's thresholds under outlier_trigger own, empty while a cold prior
// answers; T is not logged), what the N_need rule counted and what its coin dropped, and whether the service is frozen.
type ServiceDetail struct {
	Service     string
	B           map[TableKey]float64
	NSeen       int
	CoinDropped int
	Frozen      bool
	SpansSeen   int // spans of the service seen this period, count records included
}

// PeriodDetail returns the ServiceDetail of every service seen in the current period (in the order seen); call it
// before ResetPeriod.  Cost: a pass over the table per service, nothing on the span path beyond the coinDropped counter.
func (s *Sampler) PeriodDetail() []ServiceDetail {
	tab := s.Oracle
	if s.calibrated {
		tab = s.Cal
	}
	out := make([]ServiceDetail, 0, len(s.spansSvc.keys))
	for _, svc := range s.spansSvc.keys {
		d := ServiceDetail{Service: svc, B: map[TableKey]float64{}, NSeen: s.nseen[svc], CoinDropped: s.coinDropped[svc], Frozen: s.frozen[svc],
			SpansSeen: int(s.spansSvc.vals[svc])}
		if tab != nil {
			for k, b := range tab.B {
				if k.Service == svc {
					d.B[k] = b
				}
			}
		}
		out = append(out, d)
	}
	return out
}

// PoolLeft returns the host pool left in this period (+Inf when unbounded).
func (s *Sampler) PoolLeft(host string) float64 {
	if p, ok := s.pool[host]; ok {
		return p
	}
	return math.Inf(1)
}
