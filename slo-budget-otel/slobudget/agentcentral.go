package slobudget

import (
	"math"
	"regexp"
	"sort"
	"strings"
)

// The distributed split of the simulator's single Sampler.  Agents (one per
// host) run the span-end decisions with the table, budget B, N_need, plan
// rates and their host's pool as published by the central; the central
// collects the kept spans (1/p-weighted) into the calibrator, sums the agents'
// per-period counters and runs the period end (freeze set, table, refill,
// pools, plan) exactly as on_period_end does, then publishes a CentralUpdate.

// CentralUpdate is the config-channel payload the central publishes each period.
type CentralUpdate struct {
	Version  int                                      `json:"version"`
	Period   int64                                    `json:"period"`
	B        float64                                  `json:"b"`
	NNeed    float64                                  `json:"n_need"`
	VStar    float64                                  `json:"v_star"`
	Cap      float64                                  `json:"cap"`
	Table    map[string]map[string]map[string]float64 `json:"table"`              // route -> class -> service -> T (s)
	BTable   map[string]map[string]map[string]float64 `json:"btable"`             // route -> class -> service -> own-time share b (s), Stage 2d
	PlanP    map[string]float64                       `json:"plan_p"`             // service -> ordinary-span rate in force (the decisions)
	PlanPub  map[string]float64                       `json:"plan_pub,omitempty"` // ... as published (the in-service filter's poll); absent: plan_p
	PoolFull map[string]float64                       `json:"pool_full"`          // host -> span units per period
	Frozen   []string                                 `json:"frozen"`
	Services int                                      `json:"services"`
	Peers    map[string]string                        `json:"peers"` // agent host -> kept-notice address (ip:port)
	// Shares (budget_split volume | equal): every service's allowances for the period, from the central's share plan
	Shares map[string]ShareAllow `json:"shares,omitempty"`
}

// ShareAllow is one service's allowances for a period (shares.go): its share of V*, what it lends, what it borrowed, what
// its outliers may use beyond its own share, the ordinary sample's allowance and the miss cutoff (WireInf: every
// non-error outlier is refused).
type ShareAllow struct {
	Base  float64 `json:"base"`
	Lent  float64 `json:"lent"`
	Alloc float64 `json:"alloc"`
	Extra float64 `json:"extra"`
	Ord   float64 `json:"ord"`
	Cut   float64 `json:"cut"`
}

// ShareStats is an agent's counters of one service for a period under the per-service budget.
type ShareStats struct {
	Spent         float64   `json:"spent"`            // kept spans, records at their cost
	Out           int       `json:"out"`              // outliers kept
	Ord           int       `json:"ord"`              // ordinary spans kept
	Dem           int       `json:"dem"`              // outliers detected
	Err           int       `json:"err"`              // of them, errors
	SeenOrd       int       `json:"seen_ord"`         // ordinary spans seen
	Misses        []float64 `json:"misses,omitempty"` // the non-error outliers' misses, largest first, at most MaxReportedMisses
	MissN         int       `json:"miss_n"`           // how many misses there were
	Rec           float64   `json:"rec"`              // the records' cost
	RecN          int       `json:"rec_n"`            // records
	RefusedShare  int       `json:"refused_share"`    // spans refused for the share (outliers and ordinary)
	RefusedCutoff int       `json:"refused_cutoff"`   // outliers refused by the miss cutoff
}

// MaxReportedMisses bounds the misses an agent reports per service and period (a service decides at most a few thousand
// spans per 5-s period in the deployment); the cutoff needs only the largest ones.
const MaxReportedMisses = 4096

// WireInf is +Inf on the JSON config channel: encoding/json rejects infinities, and the
// threshold ablation's N_need is +Inf (unbounded, or n_need: .inf), so the central sends
// 1e300 instead, as the replay dumps do, and ApplyCentral maps it back.
const WireInf = 1e300

// WireFloat is x as the config channel carries it (+Inf -> WireInf).
func WireFloat(x float64) float64 {
	if math.IsInf(x, 1) {
		return WireInf
	}
	return x
}

// AgentStats is what an agent reports for one finished period.
type AgentStats struct {
	Host             string                `json:"host"`
	Period           int64                 `json:"period"`
	Requests         int                   `json:"requests"`   // root spans seen
	SpansSvc         map[string]float64    `json:"spans_svc"`  // spans decided per service
	Ndet             map[string]int        `json:"ndet"`       // outliers detected per service
	SpansHost        int                   `json:"spans_host"` // spans decided on this host
	KeptTotal        int                   `json:"kept_total"`
	KeptOutlier      int                   `json:"kept_outlier"`
	KeptByReason     map[string]int        `json:"kept_by_reason"`
	Notices          int                   `json:"notices"`      // kept-notices sent
	RootsHeld        int                   `json:"roots_held"`   // roots that waited for a notice
	RootsPinned      int                   `json:"roots_pinned"` // roots kept because a notice arrived
	ClientSpans      int                   `json:"client_spans"`
	RefusedPool      int                   `json:"refused_pool"`      // keeps the host pool refused (demand the refill should see)
	RefusedBudget    int                   `json:"refused_budget"`    // keeps the request budget refused
	NoticeAddr       string                `json:"notice_addr"`       // this agent's kept-notice address (ip:port) for unicast notices
	RequestsSeen     int                   `json:"requests_seen"`     // requests first seen this period
	BudgetPropagated int                   `json:"budget_propagated"` // of those, requests whose budget came from the SDK's baggage
	SDKPolls         int                   `json:"sdk_polls"`         // SDK polls of /slobudget/sdk answered
	Shares           map[string]ShareStats `json:"shares,omitempty"`  // per-service budget: the counters of the services decided here
	Records          int                   `json:"records"`           // records exported this period (their own line)
	ClientKept       int                   `json:"client_kept"`       // client spans kept under the shares (ClientPlan), off V* before the split
	RecordCost       float64               `json:"record_cost"`       // ... and their cost in span units
	Version          int                   `json:"version"`           // config version in force
}

// IssueBudget is on_root_start without the request counter: the integer
// budget by stochastic rounding of B (agents count roots separately).
func (s *Sampler) IssueBudget(req *RequestState) {
	req.Flag = false
	if s.Cfg.Unbounded {
		req.Budget, req.Budget0 = 1<<30, 1<<30
	} else {
		b := int(s.B)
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

// CountRequest counts one root span seen (R of the refill loop).
func (s *Sampler) CountRequest() { s.requests++ }

// ApplyCentral installs a published update on an agent: table, B, N_need,
// plan rates and this host's pool size (used from the next ResetPeriod on).
func (s *Sampler) ApplyCentral(u *CentralUpdate, host string) {
	if u == nil {
		return
	}
	if u.Table != nil {
		table := map[TableKey]float64{}
		for route, byCls := range u.Table {
			for cls, bySvc := range byCls {
				for svc, T := range bySvc {
					table[TableKey{route, cls, svc}] = T
					s.Cal.Calibrated[[2]string{route, svc}] = true
				}
			}
		}
		s.Cal.Table = table
		s.Cal.Version++
	}
	if u.BTable != nil {
		btab := map[TableKey]float64{}
		for route, byCls := range u.BTable {
			for cls, bySvc := range byCls {
				for svc, b := range bySvc {
					btab[TableKey{route, cls, svc}] = b
				}
			}
		}
		s.Cal.B = btab
	}
	if u.B > 0 {
		s.B = u.B
	}
	if u.NNeed > 0 {
		s.NNeed = u.NNeed
		if s.NNeed >= WireInf {
			s.NNeed = math.Inf(1)
		}
	}
	if u.VStar > 0 {
		s.VStar = u.VStar
	}
	if u.PlanP != nil {
		s.planP = map[string]float64{}
		for svc, p := range u.PlanP {
			s.planP[svc] = p
		}
		pub := u.PlanPub
		if pub == nil {
			pub = u.PlanP
		}
		s.planPub = map[string]float64{}
		for svc, p := range pub {
			s.planPub[svc] = p
		}
	}
	if pf, ok := u.PoolFull[host]; ok && pf > 0 {
		s.poolFull[host] = pf
		if _, known := s.share[host]; !known {
			s.Hosts = append(s.Hosts, host)
			s.share[host] = 1.0
		}
	}
	s.frozen = map[string]bool{}
	for _, svc := range u.Frozen {
		s.frozen[svc] = true
	}
	if u.Shares != nil {
		s.ApplyShares(u.Shares)
	}
}

// ApplyShares installs the central's allowances (per-service budget); the period's counters stay.
func (s *Sampler) ApplyShares(shares map[string]ShareAllow) {
	if !s.sh.on {
		s.InitShares(nil)
		if !s.sh.on { // budget_split pool here: the central's allowances are not this agent's (a config mismatch)
			return
		}
	}
	sh := &s.sh
	for svc, a := range shares {
		cut := a.Cut
		if cut >= WireInf {
			cut = math.Inf(1)
		}
		sh.base[svc], sh.lent[svc], sh.alloc[svc], sh.extra[svc], sh.ord[svc], sh.cut[svc] = a.Base, a.Lent, a.Alloc, a.Extra, a.Ord, cut
	}
}

// EnableShares turns the per-service budget on with no allowances yet: an agent before its first central update, where
// every span is refused for the share until the allowances arrive.
func (s *Sampler) EnableShares() {
	if s.Cfg.BudgetSplit != "pool" && !s.sh.on {
		s.InitShares(nil)
	}
}

// SeedEqualShare gives a service the agent has no allowance for an equal share of V* over n services (an agent before the
// central's first update: the reference starts every service with an equal share); the central's allowances replace it.
func (s *Sampler) SeedEqualShare(svc string, n int) {
	if !s.sh.on {
		return
	}
	if _, ok := s.sh.base[svc]; ok {
		return
	}
	if n < 1 {
		n = 1
	}
	sh := &s.sh
	share := s.VStar / float64(n)
	sh.base[svc], sh.lent[svc], sh.alloc[svc], sh.extra[svc], sh.ord[svc], sh.cut[svc] = share, 0, 0, 0, share, 0
	sh.debt[svc] = 0
}

// Snapshot returns this period's counters for the stats report.
func (s *Sampler) Snapshot(host string, period int64) AgentStats {
	st := AgentStats{Host: host, Period: period, Requests: s.requests, SpansSvc: map[string]float64{}, Ndet: map[string]int{},
		SpansHost: s.spansHost[host], KeptTotal: s.keptTotal, KeptOutlier: s.keptOutlier, KeptByReason: map[string]int{}}
	for _, svc := range s.spansSvc.keys {
		st.SpansSvc[svc] = s.spansSvc.vals[svc]
	}
	for svc, n := range s.ndet {
		st.Ndet[svc] = n
	}
	for k, v := range s.keptByReason {
		st.KeptByReason[k] = v
	}
	if s.sh.on {
		st.Shares = s.shareStats()
	}
	st.Records, st.RecordCost = s.sh.recN, s.sh.recCost
	st.ClientKept = s.cliKept
	return st
}

// shareStats is the period's share counters per service, for the stats report.
func (s *Sampler) shareStats() map[string]ShareStats {
	sh := &s.sh
	out := map[string]ShareStats{}
	upd := func(svc string, f func(x *ShareStats)) {
		x := out[svc]
		f(&x)
		out[svc] = x
	}
	for svc, v := range sh.spent {
		upd(svc, func(x *ShareStats) { x.Spent = v })
	}
	for svc, v := range sh.spentOut {
		upd(svc, func(x *ShareStats) { x.Out = v })
	}
	for svc, v := range sh.spentOrd {
		upd(svc, func(x *ShareStats) { x.Ord = v })
	}
	for svc, v := range sh.dem {
		upd(svc, func(x *ShareStats) { x.Dem = v })
	}
	for svc, v := range sh.errs {
		upd(svc, func(x *ShareStats) { x.Err = v })
	}
	for svc, v := range sh.seenOrd {
		upd(svc, func(x *ShareStats) { x.SeenOrd = v })
	}
	for svc, v := range sh.rec {
		upd(svc, func(x *ShareStats) { x.Rec = v })
	}
	for svc, v := range sh.recBySvc {
		upd(svc, func(x *ShareStats) { x.RecN = v })
	}
	for svc, v := range sh.refShare {
		upd(svc, func(x *ShareStats) { x.RefusedShare = v })
	}
	for svc, v := range sh.refCut {
		upd(svc, func(x *ShareStats) { x.RefusedCutoff = v })
	}
	for svc, m := range sh.miss {
		ms := append([]float64(nil), m...)
		sort.Sort(sort.Reverse(sort.Float64Slice(ms)))
		n := len(ms)
		if n > MaxReportedMisses {
			ms = ms[:MaxReportedMisses]
		}
		upd(svc, func(x *ShareStats) { x.Misses, x.MissN = ms, n })
	}
	return out
}

// ResetPeriod starts a new period on an agent: counters to zero, pools refilled, the kept
// spans' calibration samples dropped (an agent's table comes from the central, so its own
// calibrator never closes a period and would otherwise keep a sample per kept span for as
// long as it runs).
func (s *Sampler) ResetPeriod() {
	s.Cal.DiscardPeriod()
	s.resetCounters()
	s.setPools()
	if s.sh.on { // an agent's share counters; its allowances come from the central
		s.shReset()
	}
}

// LoadCounters sums the agents' reports into the central's period counters
// (what on_end would have accumulated in a single process).  Hosts seen for
// the first time get their observed share directly.
func (s *Sampler) LoadCounters(reports []AgentStats) {
	s.resetCounters()
	sort.SliceStable(reports, func(i, j int) bool { return reports[i].Host < reports[j].Host }) // the float sums in one order, whatever the arrival
	total := 0
	newHost := false
	for _, r := range reports {
		total += r.SpansHost
	}
	if s.sh.on {
		s.shReset()
		s.loadShares(reports)
	}
	for _, r := range reports {
		s.requests += r.Requests
		s.sh.recN += r.Records
		s.sh.recCost += r.RecordCost
		s.cliKept += r.ClientKept
		s.keptTotal += r.KeptTotal
		s.keptOutlier += r.KeptOutlier
		for k, v := range r.KeptByReason {
			s.keptByReason[k] += v
		}
		svcs := make([]string, 0, len(r.SpansSvc))
		for svc := range r.SpansSvc {
			svcs = append(svcs, svc)
		}
		sort.Strings(svcs)
		for _, svc := range svcs {
			s.spansSvc.set(svc, s.spansSvcGet(svc)+r.SpansSvc[svc])
		}
		for svc, n := range r.Ndet {
			s.ndet[svc] += n
		}
		if r.Host == "" {
			continue
		}
		s.spansHost[r.Host] += r.SpansHost
		if _, known := s.share[r.Host]; !known {
			s.Hosts = append(s.Hosts, r.Host)
			sort.Strings(s.Hosts)
			s.share[r.Host] = 0
			newHost = true
		}
	}
	if newHost {
		// a host seen for the first time: its observed share when there is traffic, else
		// equal shares (the simulator's 1 / hosts start), so no host starts with a pool of 1
		for _, h := range s.Hosts {
			share := 1.0 / float64(len(s.Hosts))
			if total > 0 {
				share = float64(s.spansHost[h]) / float64(total)
			}
			s.share[h] = share
			s.poolFull[h] = math.Max(1, PyRound(s.Cfg.PoolFactor*s.VStar*share))
		}
	}
}

// loadShares sums the agents' share counters into the central's, hosts and services in sorted order so that the float
// sums do not depend on the order the reports arrived in.
func (s *Sampler) loadShares(reports []AgentStats) {
	sh := &s.sh
	idx := make([]int, len(reports))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(i, j int) bool { return reports[idx[i]].Host < reports[idx[j]].Host })
	for _, i := range idx {
		r := reports[i]
		svcs := make([]string, 0, len(r.Shares))
		for svc := range r.Shares {
			svcs = append(svcs, svc)
		}
		sort.Strings(svcs)
		for _, svc := range svcs {
			x := r.Shares[svc]
			sh.spent[svc] += x.Spent
			sh.spentOut[svc] += x.Out
			sh.spentOrd[svc] += x.Ord
			sh.dem[svc] += x.Dem
			sh.errs[svc] += x.Err
			sh.seenOrd[svc] += x.SeenOrd
			if len(x.Misses) > 0 {
				sh.miss[svc] = append(sh.miss[svc], x.Misses...)
			}
			sh.missN[svc] += x.MissN
			sh.rec[svc] += x.Rec
			sh.recBySvc[svc] += x.RecN
			sh.refShare[svc] += x.RefusedShare
			sh.refCut[svc] += x.RefusedCutoff
		}
	}
}

// SetVolumeTarget updates V* (and the relative N_need) on the central when the
// observed load changes.
func (s *Sampler) SetVolumeTarget(vStar float64, nServices int) {
	s.VStar = vStar
	if nServices < 1 {
		nServices = 1
	}
	switch {
	case s.Cfg.Unbounded || (s.Cfg.NNeedMode == "fixed" && math.IsInf(s.Cfg.NNeed, 1)):
		s.NNeed = math.Inf(1)
	case s.Cfg.NNeedMode == "relative":
		s.NNeed = math.Max(float64(s.Cfg.NMin), math.Floor(s.Cfg.NNeedFrac*vStar/float64(nServices)))
	default:
		s.NNeed = s.Cfg.NNeed
	}
}

// Export builds the update to publish after a central period end.
func (s *Sampler) Export(version int, period int64, cap float64) *CentralUpdate {
	u := &CentralUpdate{Version: version, Period: period, B: s.B, NNeed: WireFloat(s.NNeed), VStar: s.VStar, Cap: cap,
		Table: map[string]map[string]map[string]float64{}, BTable: map[string]map[string]map[string]float64{},
		PlanP: map[string]float64{}, PoolFull: map[string]float64{}, Frozen: s.Frozen(), Services: s.nExp.len()}
	if s.sh.on {
		u.Shares = map[string]ShareAllow{}
		sh := &s.sh
		for svc, b := range sh.base {
			u.Shares[svc] = ShareAllow{Base: b, Lent: sh.lent[svc], Alloc: sh.alloc[svc], Extra: sh.extra[svc], Ord: sh.ord[svc], Cut: WireFloat(sh.cut[svc])}
		}
	}
	put := func(m map[string]map[string]map[string]float64, k TableKey, v float64) {
		byCls := m[k.Route]
		if byCls == nil {
			byCls = map[string]map[string]float64{}
			m[k.Route] = byCls
		}
		bySvc := byCls[k.Class]
		if bySvc == nil {
			bySvc = map[string]float64{}
			byCls[k.Class] = bySvc
		}
		bySvc[k.Service] = v
	}
	for k, b := range s.Cal.B {
		put(u.BTable, k, b)
	}
	for k, T := range s.Cal.Table {
		byCls := u.Table[k.Route]
		if byCls == nil {
			byCls = map[string]map[string]float64{}
			u.Table[k.Route] = byCls
		}
		bySvc := byCls[k.Class]
		if bySvc == nil {
			bySvc = map[string]float64{}
			byCls[k.Class] = bySvc
		}
		bySvc[k.Service] = T
	}
	for svc, p := range s.planP {
		u.PlanP[svc] = p
	}
	if s.Cfg.FilterOn {
		u.PlanPub = map[string]float64{}
		for svc, p := range s.planPub {
			u.PlanPub[svc] = p
		}
	}
	for h, pf := range s.poolFull {
		u.PoolFull[h] = pf
	}
	return u
}

// RecExp is the records' expected cost per period (what comes off V* before the split under record_charge common).
func (s *Sampler) RecExp() float64 { return s.recExp }

// RootExp is the roots' expected keeps per period (off V* before the split).
func (s *Sampler) RootExp() float64 { return s.sh.rootExp }

// KeptTotal / KeptOutlier of the current period (diagnostics).
func (s *Sampler) KeptTotal() int   { return s.keptTotal }
func (s *Sampler) KeptOutlier() int { return s.keptOutlier }

var serviceRe = regexp.MustCompile(`^(?:unknown_service:)?([A-Za-z0-9_-]+?)(?:_service)?(?:_(?:[a-z]+_)?(?:pb|cgpb|sb|eb|v|rc|nt|priority|realtime)_es)?(?:_proc)?$`)

// NormalizeService is jaeger.normalize_service: the service name as the
// simulator spells it (`unknown_service:post_storage_service_pb_es_proc` ->
// `poststorage`).
func NormalizeService(name string) string {
	m := serviceRe.FindStringSubmatch(name)
	if m == nil {
		return name
	}
	return strings.ReplaceAll(m[1], "_", "")
}
