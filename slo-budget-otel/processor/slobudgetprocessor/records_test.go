package slobudgetprocessor

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor/processortest"
)

// TestRecordsOfInteriorSpansOfKeptTraces: a dropped interior server span (it has a client child) leaves as a record when
// its trace has a kept span: at once when the keep came first, after the kept-notice when it came later; a record keeps its
// ids, times and path bridge only, is stamped ckpt_record and charged to its service.  The threshold-only arm with records
// (no shares) so that the outlier is kept without a central's allowances.
func TestRecordsOfInteriorSpansOfKeptTraces(t *testing.T) {
	sink := new(consumertest.TracesSink)
	cfg := testConfig(t)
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
	if attrs[AttrReason] != RecordReason || attrs[AttrRecord] != true || attrs[AttrSamplingP] != 1.0 || attrs[AttrBR] != "br-bytes" {
		t.Fatalf("record attributes: %v", attrs)
	}
	if _, ok := attrs["rpc.method"]; ok {
		t.Fatalf("a record keeps only the path bridge and the request's labels: %v", attrs)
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
