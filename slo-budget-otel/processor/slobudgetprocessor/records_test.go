package slobudgetprocessor

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/RoyZhang7/SLO-budget-Sampling/slo-budget-otel/slobudget"
)

// TestRecordsOfInteriorSpansOfKeptTraces: a dropped interior server span (it has a client child) leaves as a record when
// its trace has a kept span: at once when the keep came first, after the kept-notice when it came later; a record keeps its
// ids, times and path bridge only, is stamped ckpt_record and charged to its service.  The threshold-only arm with records
// (no shares) so that the outlier is kept without a central's allowances.
func TestRecordsOfInteriorSpansOfKeptTraces(t *testing.T) {
	sink := new(consumertest.TracesSink)
	cfg := testConfig(t)
	cfg.Period = time.Hour // no period boundary (and counter reset) during the test: it reads the period's counters at its end
	cfg.Sampler.Records, cfg.Sampler.Unbounded, cfg.Sampler.InitialPlanP = "interior_kept", true, 0 // no plan keeps: ordinary spans drop
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	a, err := newAgent(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Shutdown(context.Background()) }()
	base := time.Now().Add(-100 * time.Millisecond)
	// trace 1, the real order of ends: the callee's outlier (kept, the trace is known kept), the caller's client span, the
	// caller's server span (5 ms under T = 17.6: dropped, interior) and the root
	td := buildTraces(1, base, []spanSpec{
		{"socialgraph", "GetFollowers", 3, 4, 2 * time.Millisecond, 10 * time.Millisecond, ptrace.SpanKindServer},
		{"composepost", "socialgraph.call", 4, 2, time.Millisecond, 12 * time.Millisecond, ptrace.SpanKindClient},
		{"composepost", "ComposePost", 2, 1, time.Millisecond, 5 * time.Millisecond, ptrace.SpanKindServer},
		{"wrk2api", "Wrk2APIServiceServer_ComposePost", 1, 0, 0, 33 * time.Millisecond, ptrace.SpanKindServer},
	})
	for i := 0; i < td.ResourceSpans().Len(); i++ { // the caller's server span carries a path bridge
		if span := td.ResourceSpans().At(i).ScopeSpans().At(0).Spans().At(0); span.Name() == "ComposePost" {
			span.Attributes().PutStr(AttrBR, "br-bytes")
			span.Attributes().PutStr("rpc.method", "ComposePost")
		}
	}
	if err := a.ConsumeTraces(context.Background(), td); err != nil {
		t.Fatal(err)
	}
	if td.SpanCount() != 2 { // the outlier and the record stay in the batch
		t.Fatalf("batch after decisions: %d spans", td.SpanCount())
	}
	var rec ptrace.Span
	found := false
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		if span := td.ResourceSpans().At(i).ScopeSpans().At(0).Spans().At(0); span.Name() == "ComposePost" {
			rec, found = span, true
		}
	}
	if !found {
		t.Fatal("the caller's span is not in the batch as a record")
	}
	attrs := rec.Attributes().AsRaw()
	if attrs[AttrReason] != RecordReason || attrs[AttrBR] != "br-bytes" || len(attrs) != 2 {
		t.Fatalf("record attributes: %v", attrs)
	}
	if _, ok := attrs["rpc.method"]; ok {
		t.Fatalf("a record keeps only the path bridge and its mark: %v", attrs)
	}
	if _, ok := attrs[AttrOwnUS]; ok {
		t.Fatalf("a record is not a kept span (own time stamped): %v", attrs)
	}
	// trace 2, the other order: the caller's spans first (dropped and held), then the callee's outlier (kept: the hold is
	// released as a record) and the root
	first := buildTraces(2, base, []spanSpec{
		{"composepost", "socialgraph.call", 14, 12, time.Millisecond, 12 * time.Millisecond, ptrace.SpanKindClient},
		{"composepost", "ComposePost", 12, 11, time.Millisecond, 5 * time.Millisecond, ptrace.SpanKindServer},
	})
	if err := a.ConsumeTraces(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	held := a.heldRecords
	a.mu.Unlock()
	if first.SpanCount() != 0 || held != 1 {
		t.Fatalf("after the caller's spans: %d in the batch, %d held", first.SpanCount(), held)
	}
	second := buildTraces(2, base, []spanSpec{
		{"socialgraph", "GetFollowers", 13, 14, 2 * time.Millisecond, 10 * time.Millisecond, ptrace.SpanKindServer},
		{"wrk2api", "Wrk2APIServiceServer_ComposePost", 11, 0, 0, 33 * time.Millisecond, ptrace.SpanKindServer},
	})
	if err := a.ConsumeTraces(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	late := false
	for time.Now().Before(deadline) && !late {
		for _, tr := range sink.AllTraces() {
			for i := 0; i < tr.ResourceSpans().Len(); i++ {
				span := tr.ResourceSpans().At(i).ScopeSpans().At(0).Spans().At(0)
				if span.Name() == "ComposePost" && span.TraceID()[15] == 2 && span.Attributes().AsRaw()[AttrReason] == RecordReason {
					late = true
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !late {
		t.Fatal("the held span did not leave as a record after the trace's keep")
	}
	a.mu.Lock()
	st := a.s.Snapshot(a.host, 0)
	kp := a.stats
	held = a.heldRecords
	a.mu.Unlock()
	if kp.records != 2 || kp.recordsNow != 1 || kp.recordsLate != 1 || kp.keptNoticesSent != 2 || held != 0 {
		t.Fatalf("record counters %+v, held %d", kp, held)
	}
	want := 2 * cfg.Sampler.CkptRecordCost
	if st.Records != 2 || st.RecordCost < want-1e-9 || st.RecordCost > want+1e-9 {
		t.Fatalf("report: records %d cost %v (want 2, %v)", st.Records, st.RecordCost, want)
	}
}

// TestEqualSharesBeforeTheFirstUpdate: an agent under the per-service budget whose central has not answered yet gives every
// service it sees an equal share of its configured V*, so the first period's spans are decided instead of refused.
func TestEqualSharesBeforeTheFirstUpdate(t *testing.T) {
	sink := new(consumertest.TracesSink)
	cfg := testConfig(t)
	cfg.Central = "http://127.0.0.1:1" // nothing answers: no update arrives
	cfg.Sampler.BudgetSplit, cfg.Sampler.Borrow, cfg.Sampler.BorrowPeriods, cfg.Sampler.BorrowFloorFrac = "volume", "across+overdraft", 2, 0.1
	cfg.StandaloneVStar, cfg.Services = 1200, 12 // 100 spans per service and period before the first update
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	a, err := newAgent(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Shutdown(context.Background()) }()
	base := time.Now().Add(-100 * time.Millisecond)
	td := buildTraces(1, base, []spanSpec{
		{"socialgraph", "GetFollowers", 3, 2, 2 * time.Millisecond, 10 * time.Millisecond, ptrace.SpanKindServer}, // outlier (T = 3 ms)
		{"composepost", "ComposePost", 2, 1, time.Millisecond, 30 * time.Millisecond, ptrace.SpanKindServer},      // outlier (T = 17.6 ms)
		{"wrk2api", "Wrk2APIServiceServer_ComposePost", 1, 0, 0, 33 * time.Millisecond, ptrace.SpanKindServer},
	})
	if err := a.ConsumeTraces(context.Background(), td); err != nil {
		t.Fatal(err)
	}
	if td.SpanCount() != 2 {
		t.Fatalf("the two outliers must be kept on the equal shares, batch has %d spans", td.SpanCount())
	}
	a.mu.Lock()
	refused := a.stats.refusedShare
	st := a.s.Snapshot(a.host, 0)
	a.mu.Unlock()
	if refused != 0 {
		t.Fatalf("%d spans refused for the share before the first update", refused)
	}
	for _, svc := range []string{"socialgraph", "composepost"} {
		if st.Shares[svc].Out != 1 || st.Shares[svc].Spent != 1 {
			t.Fatalf("%s share counters %+v", svc, st.Shares[svc])
		}
	}
	// an update that covers other services only (the central has not seen this one yet): the equal share still applies
	a.mu.Lock()
	a.s.ApplyCentral(&slobudget.CentralUpdate{Version: 9, Shares: map[string]slobudget.ShareAllow{"composepost": {Base: 50, Ord: 50}}}, a.host)
	a.version = 9
	a.mu.Unlock()
	td2 := buildTraces(2, base, []spanSpec{
		{"hometimeline", "ReadHomeTimeline", 13, 11, 2 * time.Millisecond, 20 * time.Millisecond, ptrace.SpanKindServer}, // outlier (T = 10.5 ms)
		{"wrk2api", "Wrk2APIServiceServer_ReadHomeTimeline", 11, 0, 0, 23 * time.Millisecond, ptrace.SpanKindServer},
	})
	if err := a.ConsumeTraces(context.Background(), td2); err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	refused = a.stats.refusedShare
	a.mu.Unlock()
	if td2.SpanCount() != 1 || refused != 0 {
		t.Fatalf("a service missing from the update must get the equal share: batch %d, refused %d", td2.SpanCount(), refused)
	}
}

// TestRecordBatchesShareTheResource: late records leave in one batch per flush with one ResourceSpans per service, and the test
// reports the wire bytes per record (the record's charge is set from it against the mean kept span's bytes at the gate).
func TestRecordBatchesShareTheResource(t *testing.T) {
	sink := new(consumertest.TracesSink)
	cfg := testConfig(t)
	cfg.Sampler.Records, cfg.Sampler.Unbounded, cfg.Sampler.InitialPlanP = "interior_kept", true, 0
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	a, err := newAgent(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Shutdown(context.Background()) }()
	base := time.Now().Add(-100 * time.Millisecond)
	br := make([]byte, 41) // uvarint depth, 8-byte anchor, a 32-byte bloom
	for i := range br {
		br[i] = byte(i*7 + 3)
	}
	const N = 60
	for k := byte(1); k <= N; k++ {
		first := buildTraces(k, base, []spanSpec{
			{"composepost", "socialgraph.call", 14, 12, time.Millisecond, 12 * time.Millisecond, ptrace.SpanKindClient},
			{"composepost", "ComposePost", 12, 11, time.Millisecond, 5 * time.Millisecond, ptrace.SpanKindServer},
		})
		for i := 0; i < first.ResourceSpans().Len(); i++ {
			rs := first.ResourceSpans().At(i)
			rs.Resource().Attributes().PutStr("telemetry.sdk.language", "go")
			rs.Resource().Attributes().PutStr("k8s.pod.name", "composepost-service-pb-es-ctr-7d9f8b6c5d-x2k9q")
			if span := rs.ScopeSpans().At(0).Spans().At(0); span.Name() == "ComposePost" {
				span.Attributes().PutEmptyBytes(AttrBR).FromRaw(br)
				span.Attributes().PutInt("_d", 2)
				span.Attributes().PutStr("rpc.method", "ComposePost")
				span.Attributes().PutStr(AttrRoot, "compose_post")
				span.Attributes().PutStr(AttrClass, "compose_post|m")
			}
		}
		if err := a.ConsumeTraces(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		second := buildTraces(k, base, []spanSpec{
			{"socialgraph", "GetFollowers", 13, 14, 2 * time.Millisecond, 10 * time.Millisecond, ptrace.SpanKindServer},
		})
		if err := a.ConsumeTraces(context.Background(), second); err != nil {
			t.Fatal(err)
		}
	}
	a.mu.Lock()
	held := a.heldRecords
	pending := a.recCount
	a.flushRecords()
	kp := a.stats
	a.mu.Unlock()
	if held != 0 || pending != N {
		t.Fatalf("held %d, records in the batch before the flush %d (want 0, %d)", held, pending, N)
	}
	if kp.recordsSized != N || kp.records != N {
		t.Fatalf("records %d sized %d", kp.records, kp.recordsSized)
	}
	perRecord := float64(kp.recordBytes) / float64(N)
	deadline := time.Now().Add(2 * time.Second)
	var batch ptrace.Traces
	found := false
	for time.Now().Before(deadline) && !found {
		for _, tr := range sink.AllTraces() {
			n := 0
			for i := 0; i < tr.ResourceSpans().Len(); i++ {
				ss := tr.ResourceSpans().At(i).ScopeSpans().At(0).Spans()
				for j := 0; j < ss.Len(); j++ {
					if ss.At(j).Attributes().AsRaw()[AttrReason] == RecordReason {
						n++
					}
				}
			}
			if n == N {
				batch, found = tr, true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !found {
		t.Fatal("the records did not leave in one batch")
	}
	if batch.ResourceSpans().Len() != 1 {
		t.Fatalf("records of one service in %d resources", batch.ResourceSpans().Len())
	}
	var sizer ptrace.ProtoMarshaler
	t.Logf("WIRE BYTES PER RECORD: %.1f (batch of %d records, %d bytes, one resource)", perRecord, N, sizer.TracesSize(batch))
	if perRecord > 230 {
		t.Fatalf("a record costs %.0f bytes on the wire", perRecord)
	}
}

// TestClientSpansStayOutsideTheShares: under the per-service budget a client span is decided on its caller's plan rate with the
// request's coin, outside the shares: it neither counts in the caller's volume nor spends its share, and the agent reports it as a
// client keep (what comes off V* before the split).
func TestClientSpansStayOutsideTheShares(t *testing.T) {
	sink := new(consumertest.TracesSink)
	cfg := testConfig(t)
	cfg.Central = "http://127.0.0.1:1"
	cfg.ClientSpans = "plan"
	cfg.Sampler.BudgetSplit, cfg.Sampler.Borrow, cfg.Sampler.BorrowPeriods, cfg.Sampler.BorrowFloorFrac = "volume", "across+overdraft", 2, 0.1
	cfg.Sampler.PlanCoin, cfg.Sampler.InitialPlanP = "trace_hash", 1.0 // every client span passes the coin
	cfg.StandaloneVStar, cfg.Services = 1200, 12
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	a, err := newAgent(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Shutdown(context.Background()) }()
	base := time.Now().Add(-100 * time.Millisecond)
	td := buildTraces(1, base, []spanSpec{
		{"socialgraph", "GetFollowers", 3, 4, 2 * time.Millisecond, 10 * time.Millisecond, ptrace.SpanKindServer}, // outlier
		{"composepost", "socialgraph.call", 4, 2, time.Millisecond, 12 * time.Millisecond, ptrace.SpanKindClient}, // client: plan, outside the shares
		{"composepost", "ComposePost", 2, 1, time.Millisecond, 30 * time.Millisecond, ptrace.SpanKindServer},      // outlier
		{"wrk2api", "Wrk2APIServiceServer_ComposePost", 1, 0, 0, 33 * time.Millisecond, ptrace.SpanKindServer},
	})
	if err := a.ConsumeTraces(context.Background(), td); err != nil {
		t.Fatal(err)
	}
	if td.SpanCount() != 3 {
		t.Fatalf("the client span and the two outliers must stay in the batch, got %d spans", td.SpanCount())
	}
	a.mu.Lock()
	st := a.s.Snapshot(a.host, 0)
	a.mu.Unlock()
	cp := st.Shares["composepost"]
	if cp.Out != 1 || cp.Ord != 0 || cp.Spent != 1 || cp.SeenOrd != 0 {
		t.Fatalf("the caller's share must see its server outlier only: %+v", cp)
	}
	if st.SpansSvc["composepost"] != 1 || st.ClientKept != 1 || st.KeptByReason["client"] != 1 {
		t.Fatalf("volume %v (want 1 server span), client keeps %d, by reason %v", st.SpansSvc["composepost"], st.ClientKept, st.KeptByReason)
	}
}
