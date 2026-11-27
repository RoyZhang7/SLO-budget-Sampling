package slobudget

import (
	"encoding/json"
	"math"
	"testing"
)

// shareTestCorpus is the chain a -> b -> c over three 1-s periods: every third request's c span misses its share, every
// seventh one is an error.
func shareTestCorpus() *Corpus {
	c := chainCorpus([3]float64{6, 2, 1}, 300)
	for k, r := range c.Roots {
		if k%3 == 1 {
			c.Spans[r+2].Duration, c.Spans[r+2].Own = 0.0045, 0.0045
			c.Spans[r+1].Duration = 0.0055
			c.Spans[r].Duration = 0.0095
		}
		if k%7 == 3 {
			c.Spans[r+1].StatusOK = false
		}
	}
	return c
}

func shareTestConfig() Config {
	cfg := ChosenV2()
	cfg.CalibSource = "oracle" // the three samplers below read the same table
	cfg.BudgetSplit, cfg.Borrow, cfg.BorrowPeriods, cfg.BorrowFloorFrac = "volume", "across+overdraft", 2, 0.1
	cfg.PlanCoin = "trace_hash"
	return cfg
}

// TestAgentCentralSharesMatchTheSingleSampler runs one agent and the central side by side with a single sampler on the same
// spans: the agent's decisions, the central's share plan from the agent's report, and the allowances the agent installs
// from the central's update must all equal the single sampler's, period after period.
func TestAgentCentralSharesMatchTheSingleSampler(t *testing.T) {
	c := shareTestCorpus()
	orc := OracleTable(chainCorpus([3]float64{6, 2, 1}, 300), 0.95, true)
	cfg := shareTestConfig()
	vStar := 60.0
	mk := func() *Sampler {
		s, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), vStar, 7, orc)
		if err != nil {
			t.Fatal(err)
		}
		s.PeriodLen, s.CapUnits = c.Period, 1.25*vStar
		return s
	}
	single, agent, central := mk(), mk(), mk()
	single.InitShares(c.Services)
	central.InitShares(c.Services)
	agent.EnableShares()
	agent.ApplyCentral(central.Export(0, 0, 1.25*vStar), "h1")
	decided := 0
	for per := 0; per < 3; per++ {
		vol := 0.0
		for k, r := range c.Roots {
			if int(c.Spans[r].Start/c.Period) != per {
				continue
			}
			rs, ra := RequestState{TraceID: c.Spans[r].TraceID, Route: "r", Class: "r|any"}, RequestState{TraceID: c.Spans[r].TraceID, Route: "r", Class: "r|any"}
			root := c.Spans[r]
			single.OnRootStart(&root, &rs)
			agent.OnRootStart(&root, &ra)
			for _, i := range []int{r + 2, r + 1, r} { // c ends first, the root last
				s1, s2 := c.Spans[i], c.Spans[i]
				d1, d2 := single.OnEnd(&s1, &rs), agent.OnEnd(&s2, &ra)
				if d1 != d2 {
					t.Fatalf("period %d request %d span %s: single %+v, agent %+v", per, k, c.Spans[i].Service, d1, d2)
				}
				if d1.Keep {
					vol++
				}
				decided++
			}
		}
		st := agent.Snapshot("h1", int64(per))
		raw, err := json.Marshal(st) // the report goes over the wire
		if err != nil {
			t.Fatal(err)
		}
		var back AgentStats
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		central.LoadCounters([]AgentStats{back})
		single.OnPeriodEnd(per, vol)
		central.OnPeriodEnd(per, vol)
		for svc, want := range single.LastShare() {
			if got := central.LastShare()[svc]; got != want {
				t.Fatalf("period %d %s: central share record %v, single %v", per, svc, got, want)
			}
			if single.planP[svc] != central.planP[svc] || single.sh.cut[svc] != central.sh.cut[svc] {
				t.Fatalf("period %d %s: plan p %v / %v, cutoff %v / %v", per, svc, central.planP[svc], single.planP[svc],
					central.sh.cut[svc], single.sh.cut[svc])
			}
		}
		u := central.Export(per+1, int64(per+1), 1.25*vStar)
		raw, err = json.Marshal(u) // the update too (an infinite cutoff travels as WireInf)
		if err != nil {
			t.Fatal(err)
		}
		var uu CentralUpdate
		if err := json.Unmarshal(raw, &uu); err != nil {
			t.Fatal(err)
		}
		agent.ApplyCentral(&uu, "h1")
		agent.ResetPeriod()
		for _, svc := range c.Services {
			sa, ss := agent.sh, single.sh
			if sa.base[svc] != ss.base[svc] || sa.lent[svc] != ss.lent[svc] || sa.alloc[svc] != ss.alloc[svc] ||
				sa.extra[svc] != ss.extra[svc] || sa.ord[svc] != ss.ord[svc] || sa.cut[svc] != ss.cut[svc] ||
				agent.planP[svc] != single.planP[svc] {
				t.Fatalf("period %d %s: the agent's allowances differ from the single sampler's", per, svc)
			}
			if sa.spent[svc] != 0 || sa.dem[svc] != 0 {
				t.Fatalf("period %d %s: the agent's counters were not reset", per, svc)
			}
		}
	}
	if decided != 900 {
		t.Fatalf("decided %d spans", decided)
	}
	if single.LastShare()["c"][7] == 0 { // the test has outlier demand
		t.Fatal("no outlier demand in the last period")
	}
}

// TestReportedMissesAreBounded checks the cutoff on the central when an agent reports only its largest misses: the
// count travels, the k-th largest miss within the reported ones is exact.
func TestReportedMissesAreBounded(t *testing.T) {
	cfg := shareTestConfig()
	cfg.CalibSource = "frozen"
	c := shareTestCorpus()
	s, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, 3, 60, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.InitShares(c.Services)
	ms := make([]float64, MaxReportedMisses+100)
	for i := range ms {
		ms[i] = float64(i)
	}
	s.sh.miss["c"] = ms
	st := s.shareStats()["c"]
	if st.MissN != len(ms) || len(st.Misses) != MaxReportedMisses || st.Misses[0] != float64(len(ms)-1) {
		t.Fatalf("reported %d of %d misses, largest %v", len(st.Misses), st.MissN, st.Misses[0])
	}
	if WireFloat(math.Inf(1)) != WireInf {
		t.Fatal("WireFloat")
	}
}

// TestClientKeepsComeOffVStarBeforeTheSplit: the client spans kept on the callers' plan rates (an agent's ClientPlan) are outside
// the shares, and their expected count per period is taken off V* before the split, like the roots'.
func TestClientKeepsComeOffVStarBeforeTheSplit(t *testing.T) {
	c := shareTestCorpus()
	cfg := shareTestConfig()
	cfg.CalibSource = "frozen"
	s, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), 60, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.InitShares(c.Services)
	s.planP["a"] = 1.0
	req := RequestState{TraceID: 77, Route: "r", Class: "r|any", Budget: 100, Budget0: 100, BudgetByHost: map[string]int{}}
	kept := 0
	for i := 0; i < 10; i++ {
		d := s.ClientPlan(&Span{SpanID: uint64(100 + i), TraceID: 77, Service: "a", Host: "h1"}, &req)
		if d.Keep {
			kept++
		}
	}
	if kept != 10 || s.sh.spent["a"] != 0 || s.sh.seenOrd["a"] != 0 || s.spansSvcGet("a") != 0 {
		t.Fatalf("client keeps %d; the share saw spent %v seen %d volume %v (want nothing)", kept, s.sh.spent["a"], s.sh.seenOrd["a"], s.spansSvcGet("a"))
	}
	s.OnPeriodEnd(0, 10)
	sum := 0.0
	for _, b := range s.sh.base {
		sum += b
	}
	if s.CliExp() != 10 || math.Abs(sum-(60-10)) > 1e-9 {
		t.Fatalf("client EWMA %v, shares sum %v (want 10 and 50)", s.CliExp(), sum)
	}
}
