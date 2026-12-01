package slobudget

import (
	"sort"
	"testing"
)

// The two candidate rules of 2026-11-30 (prepare, don't build), on the chain with client spans under the change set's rule at
// the overdraft of 4 periods: (a) parent_record, a kept outlier's parent (the caller's client span) leaves as a record at
// ckpt_record_cost when its own decision does not keep it; (b) late_root, the root of a request whose root duration exceeds its
// route's SLO is always kept.  Both off: the decisions of the change set.  The Python tests of the same rules are
// slo-budget-sim/tests/test_rules_20261130.py; the differential test covers the ports against each other.

func rules2Config() Config {
	cfg := ChosenV2()
	cfg.PlanCoin, cfg.Records = "trace_hash", "interior_kept"
	cfg.CalibSource = "oracle" // the healthy chain's table: the slow c spans are outliers from the first period
	cfg.BudgetSplit, cfg.Borrow, cfg.BorrowPeriods, cfg.BorrowFloorFrac = "volume", "across+overdraft", 4, 0.1
	return cfg
}

func rules2Replay(t *testing.T, c *Corpus, cfg Config) (*RunResult, *Sampler) {
	t.Helper()
	vStar := VolumeTarget(c, 0.25)
	res, s, err := Replay(c, cfg, vStar, 1.25*vStar, 1001, OracleTable(chainCorpus([3]float64{6, 2, 1}, 300), 0.95, true))
	if err != nil {
		t.Fatal(err)
	}
	return res, s
}

func TestParentRecordKeepsTheCallersClientSpanAsARecordAtTheRecordsCost(t *testing.T) {
	c := clientCorpus()
	cfg := rules2Config()
	cfg.ParentRecord = true
	res, _ := rules2Replay(t, c, cfg)
	nPR, cost := 0, 0.0
	for i, d := range res.Decisions {
		sp := &c.Spans[i]
		if !d.Keep {
			continue
		}
		switch d.Reason {
		case "parent_record":
			nPR++
			if !sp.IsClient || d.P != 1.0 {
				t.Fatalf("parent_record on span %d: client %v p %v", i, sp.IsClient, d.P)
			}
			forced := false // by a kept outlier child
			for j := range c.Spans {
				if c.Spans[j].ParentIdx == i && res.Decisions[j].Keep && res.Decisions[j].Reason == "outlier" {
					forced = true
				}
			}
			if !forced {
				t.Fatalf("parent_record %d without a kept outlier child", i)
			}
			cost += cfg.CkptRecordCost
		case "ckpt_record":
			cost += cfg.CkptRecordCost
		case "parent":
			t.Fatalf("a full parent keep (%d) under parent_record", i)
		default:
			cost += 1.0
		}
	}
	if nPR == 0 {
		t.Fatal("no parent_record")
	}
	// every kept outlier with a client parent has that parent in the export: as a record, or as a full span by its own plan
	for i, d := range res.Decisions {
		sp := &c.Spans[i]
		if d.Keep && d.Reason == "outlier" && sp.ParentIdx >= 0 && c.Spans[sp.ParentIdx].IsClient {
			pd := res.Decisions[sp.ParentIdx]
			if !pd.Keep || (pd.Reason != "parent_record" && pd.Reason != "plan") {
				t.Fatalf("outlier %d: its parent %d is %+v", i, sp.ParentIdx, pd)
			}
		}
	}
	// the record's cost in the volume is the checkpoint record's, not a span's
	total := 0.0
	for _, ps := range res.Periods {
		total += ps.CostPost
	}
	if !approx(total, cost, 1e-9) {
		t.Fatalf("volume %v, expected %v", total, cost)
	}
	// with keep_parent too, the record wins for the parent
	cfg2 := rules2Config()
	cfg2.ParentRecord, cfg2.KeepParent = true, true
	res2, _ := rules2Replay(t, c, cfg2)
	pr, par := 0, 0
	for _, d := range res2.Decisions {
		if d.Keep && d.Reason == "parent_record" {
			pr++
		}
		if d.Keep && d.Reason == "parent" {
			par++
		}
	}
	if pr == 0 || par != 0 {
		t.Fatalf("parent_record with keep_parent: %d records, %d full parents", pr, par)
	}
}

func TestLateRootKeepsEveryRootOverItsRouteSLO(t *testing.T) {
	c := clientCorpus()
	// an SLO between the ordinary and the slow requests' root durations
	var durs []float64
	for _, r := range c.Roots {
		durs = append(durs, c.Spans[r].Duration)
	}
	sort.Float64s(durs)
	slo := (durs[len(durs)/2] + durs[len(durs)-1]) / 2
	c.RoutesSLO = map[string]float64{"r": slo}
	cfg := rules2Config()
	cfg.LateRoot = true
	res, s := rules2Replay(t, c, cfg)
	late := 0
	for _, r := range c.Roots {
		d := res.Decisions[r]
		if c.Spans[r].Duration > slo {
			late++
			if !d.Keep || d.Reason != "late_root" || d.P != 1.0 {
				t.Fatalf("late root %d: %+v", r, d)
			}
		} else if d.Reason == "late_root" {
			t.Fatalf("root %d under the SLO kept as late_root", r)
		}
	}
	if late == 0 || late == len(c.Roots) {
		t.Fatalf("late roots %d of %d", late, len(c.Roots))
	}
	if s.keptByReason["late_root"] != 0 { // the period counters were reset at the last period end; the reports carry them
		t.Fatalf("late_root counter not reset: %d", s.keptByReason["late_root"])
	}
}

func TestBothRulesOffLeaveTheDecisionsOfTheChangeSet(t *testing.T) {
	c := clientCorpus()
	a, _ := rules2Replay(t, c, rules2Config())
	cfg := rules2Config()
	cfg.ParentRecord, cfg.LateRoot = false, false
	b, _ := rules2Replay(t, c, cfg)
	for i := range a.Decisions {
		if a.Decisions[i] != b.Decisions[i] {
			t.Fatalf("decision %d differs: %+v vs %+v", i, a.Decisions[i], b.Decisions[i])
		}
	}
}
