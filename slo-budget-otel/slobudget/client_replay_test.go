package slobudget

import (
	"math"
	"strings"
	"testing"
)

// clientCorpus is the chain a -> b -> c with the tracer's CLIENT spans: a's call to b and b's call to c are client spans of
// the caller, each the callee's parent (server spans at even depths), as the deployed services emit them.
func clientCorpus() *Corpus {
	c := shareTestCorpus() // 300 traces; every third request's c is slow (an outlier), every seventh's b an error
	var spans []Span
	for k, r := range c.Roots {
		a, b, cc := c.Spans[r], c.Spans[r+1], c.Spans[r+2]
		base := len(spans)
		a.Idx, a.ParentIdx, a.Depth = base, -1, 0
		ca := Span{Idx: base + 1, SpanID: uint64(1000000 + 2*k + 1), TraceID: a.TraceID, ParentIdx: base, Service: "a", Host: "h1",
			Start: b.Start - 0.0001, Duration: b.Duration + 0.0002, StatusOK: true, Depth: 1, Route: "r", ReqClass: "r|any", NBytes: 300, IsClient: true}
		b.Idx, b.ParentIdx, b.Depth = base+2, base+1, 2
		cb := Span{Idx: base + 3, SpanID: uint64(1000000 + 2*k + 2), TraceID: a.TraceID, ParentIdx: base + 2, Service: "b", Host: "h1",
			Start: cc.Start - 0.0001, Duration: cc.Duration + 0.0002, StatusOK: true, Depth: 3, Route: "r", ReqClass: "r|any", NBytes: 300, IsClient: true}
		cc.Idx, cc.ParentIdx, cc.Depth = base+4, base+3, 4
		spans = append(spans, a, ca, b, cb, cc)
	}
	c.Spans, c.Roots = spans, nil
	for i := range c.Spans {
		if c.Spans[i].ParentIdx < 0 {
			c.Roots = append(c.Roots, i)
		} else {
			c.Spans[i].ParentSpanID = c.Spans[c.Spans[i].ParentIdx].SpanID
		}
	}
	return c
}

// TestClientSpansAreTheCallersPlanSampleUnderThePoolAndOutsideTheShares replays the chain with client spans under the pool
// (today's rule) and under the per-service shares: a client span is kept on the caller's plan rate with the request's coin only,
// never as an outlier and never as a calibration sample; under the pool it counts as a span of its service, under the shares it
// does not; a keep marks the request kept for its records.
func TestClientSpansAreTheCallersPlanSampleUnderThePoolAndOutsideTheShares(t *testing.T) {
	for _, shares := range []bool{false, true} {
		c := clientCorpus()
		cfg := ChosenV2()
		cfg.PlanCoin, cfg.Records = "trace_hash", "interior_kept"
		cfg.CalibSource = "oracle" // the healthy chain's table: the slow c spans are outliers from the first period
		if shares {
			cfg.BudgetSplit, cfg.Borrow, cfg.BorrowPeriods, cfg.BorrowFloorFrac = "volume", "across+overdraft", 2, 0.1
		} else {
			cfg.Unbounded = true // records need the shares or the threshold-only arm
		}
		vStar := VolumeTarget(c, 0.25)
		res, s, err := Replay(c, cfg, vStar, 1.25*vStar, 1001, OracleTable(chainCorpus([3]float64{6, 2, 1}, 300), 0.95, true))
		if err != nil {
			t.Fatal(err)
		}
		cli, rec := 0, 0
		for i, d := range res.Decisions {
			sp := &c.Spans[i]
			if d.Reason == "ckpt_record" {
				rec++
				if sp.IsClient {
					t.Fatalf("shares=%v: a client span became a record", shares)
				}
			}
			if !sp.IsClient {
				continue
			}
			if d.Keep {
				cli++
				if d.Reason != "plan" || !(CoinU(sp.TraceID) < d.P) {
					t.Fatalf("shares=%v: client span kept as %q p=%v, coin %v", shares, d.Reason, d.P, CoinU(sp.TraceID))
				}
			} else if d.Reason != "plan_coin" && d.Reason != "budget" && d.Reason != "pool" && !strings.HasPrefix(d.Reason, "cap:") {
				t.Fatalf("shares=%v: client span refused as %q", shares, d.Reason)
			}
		}
		if cli == 0 || rec == 0 {
			t.Fatalf("shares=%v: %d client keeps, %d records", shares, cli, rec)
		}
		// the calibration never saw a client span: the client spans last 2.2 / 1.2 ms (5.7 / 4.7 ms on the slow requests), no
		// server span does
		for k, smp := range s.Cal.cur {
			for _, d := range smp.d {
				if math.Abs(d-0.0022) < 1e-6 || math.Abs(d-0.0012) < 1e-6 || math.Abs(d-0.0057) < 1e-6 || math.Abs(d-0.0047) < 1e-6 {
					t.Fatalf("shares=%v: a client span's duration in the calibration samples of %v", shares, k)
				}
			}
		}
		// under the pool the client spans count as spans of their service (two per request for a: none; b: one; the counts
		// run per period, so look at the last diagnostics); under the shares they do not
		nB, _ := s.nExp.get("b")
		nC, _ := s.nExp.get("c")
		if shares && !approx(nB, nC, 0.05) {
			t.Fatalf("shares: b's spans %v should equal c's %v (client spans outside the shares)", nB, nC)
		}
		if !shares && nB < 1.8*nC {
			t.Fatalf("pool: b's spans %v should count its client spans next to c's %v", nB, nC)
		}
		if shares && s.CliExp() <= 0 {
			t.Fatalf("shares: the client keeps' expected count %v should come off V*", s.CliExp())
		}
	}
}
