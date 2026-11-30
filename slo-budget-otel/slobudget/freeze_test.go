package slobudget

import "testing"

// one period end of the frozen source for service c: nSpans spans, nOut detected outliers
func freezePeriod(s *Sampler, nSpans, nOut int) bool {
	s.spansSvc = newOrderedMap()
	s.spansSvc.set("c", float64(nSpans))
	s.ndet = map[string]int{"c": nOut}
	s.frozen = s.freezeSet()
	return s.frozen["c"]
}

// Stage 3: a service the rate trigger froze is released only at its FreezeRelease-th
// consecutive period below the trigger (1 = the Stage 2c rule, released at the first).
func TestFreezeReleaseAfterConsecutivePeriodsBelowTheTrigger(t *testing.T) {
	c := chainCorpus([3]float64{6, 2, 1}, 20)
	// periods: trigger, below it (n_out < n_min), quiet, trigger, quiet, quiet, quiet
	periods := [][2]int{{40, 40}, {2, 2}, {40, 0}, {40, 40}, {40, 0}, {40, 0}, {40, 0}}
	for _, tc := range []struct {
		release int
		want    []bool
	}{
		{1, []bool{true, false, false, true, false, false, false}},
		{3, []bool{true, true, true, true, true, true, false}},
	} {
		cfg := ChosenV2()
		cfg.FreezeRelease = tc.release
		s, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), 300.0, 1001, nil)
		if err != nil {
			t.Fatal(err)
		}
		if s.Cal.Table == nil {
			s.Cal.Table = map[TableKey]float64{}
		}
		s.Cal.Table[TableKey{"r", "*", "c"}] = 0.003 // a table exists
		s.healthyRate["c"] = 0                       // healthy baseline
		for i, p := range periods {
			if got := freezePeriod(s, p[0], p[1]); got != tc.want[i] {
				t.Fatalf("release %d, period %d: frozen %v, want %v", tc.release, i, got, tc.want[i])
			}
			if tc.release == 3 && i == 1 && s.healthyRate["c"] != 0 {
				t.Fatalf("the healthy rate moved while c was held: %v", s.healthyRate["c"])
			}
		}
		if _, held := s.quiet["c"]; held {
			t.Fatalf("release %d: c released but its quiet count is kept", tc.release)
		}
	}
	cfg := ChosenV2()
	cfg.FreezeRelease = 0
	if _, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), 300.0, 1001, nil); err == nil {
		t.Fatal("freeze_release 0 should be rejected")
	}
}

// 2026-11-29 (a): the healthy rate is learned only from periods in which the service has a
// threshold (an entry in the published b table), and the rate trigger arms only after
// FreezeArmPeriods such periods.
func TestFreezeArmsAfterPeriodsWithAThreshold(t *testing.T) {
	c := chainCorpus([3]float64{6, 2, 1}, 20)
	cfg := ChosenV2()
	cfg.FreezeArmPeriods = 3
	s, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), 300.0, 1001, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.Cal.Table = map[TableKey]float64{{"r", "*", "c"}: 0.003} // a table exists
	s.Cal.B = map[TableKey]float64{}                           // ... but c has no threshold yet
	if freezePeriod(s, 40, 0) {
		t.Fatal("frozen without a threshold")
	}
	if _, ok := s.healthyRate["c"]; ok {
		t.Fatalf("the healthy rate was learned from a period without a threshold: %v", s.healthyRate["c"])
	}
	if s.thrPeriods["c"] != 0 {
		t.Fatalf("threshold periods counted without a threshold: %d", s.thrPeriods["c"])
	}
	s.Cal.B = map[TableKey]float64{{"r", "*", "c"}: 0.001}
	// quiet, fault, fault: the trigger cannot arm before the third period with a threshold
	for i, p := range [][2]int{{40, 0}, {40, 40}, {40, 40}} {
		want := i == 2
		if got := freezePeriod(s, p[0], p[1]); got != want {
			t.Fatalf("period %d: frozen %v, want %v (threshold periods %d)", i, got, want, s.thrPeriods["c"])
		}
	}
	if s.thrPeriods["c"] != 3 {
		t.Fatalf("threshold periods %d, want 3", s.thrPeriods["c"])
	}
}

// 2026-11-29 (b): while frozen, the fresh threshold (the calibrator's FreshB) is compared with
// the frozen one; within [1/R, R] for FreezeReleasePeriods consecutive periods the service is
// released although the trigger still fires; beyond R it stays frozen through the quiet release.
func TestFreezeReleaseByTheFreshThresholdRatio(t *testing.T) {
	c := chainCorpus([3]float64{6, 2, 1}, 20)
	cfg := ChosenV2()
	cfg.FreezeReleaseRatio = 1.25
	cfg.FreezeReleasePeriods = 2
	cfg.FreezeRelease = 3
	s, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), 300.0, 1001, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := TableKey{"r", "*", "c"}
	s.Cal.Table = map[TableKey]float64{key: 0.003}
	s.Cal.B = map[TableKey]float64{key: 0.004}
	s.healthyRate["c"] = 0
	if !freezePeriod(s, 40, 40) {
		t.Fatal("not frozen at the trigger")
	}
	if !s.Cal.KeepFrozenSamples {
		t.Fatal("the calibrator does not keep the frozen services' samples")
	}
	// the fresh threshold within R while the trigger still fires: released at the second such period
	s.Cal.FreshB = map[TableKey]float64{key: 0.0042}
	if !freezePeriod(s, 40, 40) {
		t.Fatal("released after one period within R")
	}
	if freezePeriod(s, 40, 40) {
		t.Fatal("not released after FreezeReleasePeriods periods within R")
	}
	if _, ok := s.ratioWithin["c"]; ok {
		t.Fatal("released but the within-R count is kept")
	}
	if s.healthyRate["c"] != 0 {
		t.Fatalf("the healthy rate moved at the release: %v", s.healthyRate["c"])
	}
	// frozen again; the fresh threshold beyond R: the quiet release does not apply
	if !freezePeriod(s, 40, 40) {
		t.Fatal("not frozen again at the trigger")
	}
	s.Cal.FreshB = map[TableKey]float64{key: 0.008}
	for i := 0; i < 5; i++ {
		if !freezePeriod(s, 40, 0) {
			t.Fatalf("released at quiet period %d although the fresh threshold is beyond R", i)
		}
	}
	// back within R: the quiet count is past FreezeRelease, so the quiet release applies at once
	s.Cal.FreshB = map[TableKey]float64{key: 0.0045}
	if freezePeriod(s, 40, 0) {
		t.Fatal("still frozen when the fresh threshold is within R and the service is quiet")
	}
	// no fresh estimate: the ratio test cannot release or hold
	if !freezePeriod(s, 40, 40) {
		t.Fatal("not frozen at the trigger")
	}
	s.Cal.FreshB = map[TableKey]float64{}
	for i := 0; i < 3; i++ {
		if !freezePeriod(s, 40, 40) {
			t.Fatalf("released at period %d without a fresh estimate", i)
		}
	}
	for _, bad := range []func(*Config){func(c *Config) { c.FreezeReleaseRatio = 0.8 }, func(c *Config) { c.FreezeReleasePeriods = 0 }, func(c *Config) { c.FreezeArmPeriods = -1 }} {
		cfg := ChosenV2()
		bad(&cfg)
		if _, err := NewSampler(cfg, c.Graph, c.RoutesSLO, c.Hosts, len(c.Services), 300.0, 1001, nil); err == nil {
			t.Fatal("an invalid freeze setting was accepted")
		}
	}
}

// The calibrator with KeepFrozenSamples: a frozen service's samples stay in the window and FreshB
// holds the b the split would give it from them, while its published b is held.
func TestCalibratorFreshThresholdOfAFrozenService(t *testing.T) {
	c1 := chainCorpus([3]float64{6, 2, 1}, 30)
	cal, err := NewCalibrator(c1.Graph, c1.RoutesSLO, 0.95, 20, 1, false, "none", 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := range c1.Spans {
		cal.Observe(&c1.Spans[i], 1.0)
	}
	cal.EndPeriod(nil)
	key := TableKey{"r", "*", "c"}
	b0, ok := cal.B[key]
	if !ok || b0 <= 0 {
		t.Fatalf("no b for c after the first period: %v", cal.B)
	}
	if len(cal.FreshB) != 0 {
		t.Fatalf("fresh thresholds without a frozen service: %v", cal.FreshB)
	}
	// c frozen, its new samples three times as long: b held, the fresh b larger
	c2 := chainCorpus([3]float64{6, 2, 3}, 30)
	cal.KeepFrozenSamples = true
	for i := range c2.Spans {
		cal.Observe(&c2.Spans[i], 1.0)
	}
	cal.EndPeriod(map[string]bool{"c": true})
	if cal.B[key] != b0 {
		t.Fatalf("the frozen service's b moved: %v -> %v", b0, cal.B[key])
	}
	fb, ok := cal.FreshB[key]
	if !ok {
		t.Fatalf("no fresh b for the frozen service: %v", cal.FreshB)
	}
	if fb <= b0 {
		t.Fatalf("fresh b %v not above the held b %v", fb, b0)
	}
	if r, ok := cal.FreshRatio("c"); !ok || r != fb/b0 {
		t.Fatalf("FreshRatio %v %v, want %v", r, ok, fb/b0)
	}
	if _, ok := cal.FreshRatio("a"); ok {
		t.Fatal("a fresh ratio for an unfrozen service")
	}
	// without KeepFrozenSamples the frozen service's samples are purged and no fresh b exists
	cal.KeepFrozenSamples = false
	for i := range c2.Spans {
		cal.Observe(&c2.Spans[i], 1.0)
	}
	cal.EndPeriod(map[string]bool{"c": true})
	if len(cal.FreshB) != 0 {
		t.Fatalf("fresh thresholds although the samples are purged: %v", cal.FreshB)
	}
}
