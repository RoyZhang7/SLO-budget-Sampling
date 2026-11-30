package slobudgetcentralprocessor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/RoyZhang7/SLO-budget-Sampling/slo-budget-otel/slobudget"
)

// kept spans of one request as the agents would forward them: wrk2api -> composepost -> {socialgraph, poststorage}
func request(tid byte, base time.Time, slow bool) ptrace.Traces {
	td := ptrace.NewTraces()
	add := func(service string, id, parent byte, start, dur time.Duration, p float64) {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", "unknown_service:"+service+"_service_pb_es_proc")
		span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.SetName(service)
		var t pcommon.TraceID
		t[15], t[14] = tid, 1
		span.SetTraceID(t)
		var sid pcommon.SpanID
		sid[7], sid[6] = id, tid
		span.SetSpanID(sid)
		if parent != 0 {
			var pid pcommon.SpanID
			pid[7], pid[6] = parent, tid
			span.SetParentSpanID(pid)
		}
		span.SetKind(ptrace.SpanKindServer)
		span.SetStartTimestamp(pcommon.NewTimestampFromTime(base.Add(start)))
		span.SetEndTimestamp(pcommon.NewTimestampFromTime(base.Add(start + dur)))
		span.Attributes().PutDouble("sampling.p", p)
		span.Attributes().PutInt("slobudget.own_us", int64(dur/time.Microsecond)/2)
	}
	sg := 500 * time.Microsecond
	if slow {
		sg = 4 * time.Millisecond
	}
	add("socialgraph", 3, 2, 3*time.Millisecond, sg, 0.5)
	add("poststorage", 4, 2, 3*time.Millisecond+200*time.Microsecond, time.Millisecond, 0.5) // overlaps socialgraph: parallel
	add("composepost", 2, 1, time.Millisecond, 10*time.Millisecond, 0.5)
	add("wrk2api", 1, 0, 0, 13*time.Millisecond, 1.0)
	return td
}

func TestCentralCalibratesRefillsAndServesTheUpdate(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Listen = "127.0.0.1:0"
	cfg.VStar = 400
	cfg.StatsLog = false
	cfg.Services = 4
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	sink := new(consumertest.TracesSink)
	c, err := newCentral(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()
	base := time.Now()
	for i := 0; i < 60; i++ {
		if err := c.ConsumeTraces(context.Background(), request(byte(i), base, false)); err != nil {
			t.Fatal(err)
		}
	}
	// two agents report the period
	c.mu.Lock()
	per := c.period
	c.mu.Unlock()
	for _, host := range []string{"node-1", "node-2"} {
		st := slobudget.AgentStats{Host: host, Period: per, Requests: 30, SpansHost: 1200,
			SpansSvc: map[string]float64{"wrk2api": 60, "composepost": 60, "socialgraph": 60, "poststorage": 60},
			Ndet:     map[string]int{}, KeptTotal: 120, KeptOutlier: 0, KeptByReason: map[string]int{"plan": 120}}
		body, _ := json.Marshal(st)
		resp, err := http.Post("http://"+c.Addr()+"/slobudget/stats", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	c.closePeriod()
	resp, err := http.Get("http://" + c.Addr() + "/slobudget/config")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var u slobudget.CentralUpdate
	if err := json.NewDecoder(resp.Body).Decode(&u); err != nil {
		t.Fatal(err)
	}
	if u.Version != 1 || u.B <= 0 || u.NNeed != 20 { // floor(0.2 * 400 / 4)
		t.Fatalf("update %+v", u)
	}
	tab := u.Table["compose_post"]["*"]
	if tab == nil || len(tab) != 4 || tab["wrk2api"] != cfg.SLOMs["compose_post"]/1000.0 {
		t.Fatalf("table %v", u.Table)
	}
	if tab["socialgraph"] <= 0 || tab["socialgraph"] >= tab["composepost"] || tab["composepost"] >= tab["wrk2api"] {
		t.Fatalf("T order %v", tab)
	}
	if u.PoolFull["node-1"] != 200 || u.PoolFull["node-2"] != 200 { // equal shares of V* = 400
		t.Fatalf("pools %v", u.PoolFull)
	}
	if len(u.PlanP) != 4 {
		t.Fatalf("plan %v", u.PlanP)
	}
	g := c.graph.graph
	if g.Root["compose_post"] != "wrk2api" || len(g.Children["compose_post"]["composepost"]) != 2 || !g.Parallel["compose_post"]["composepost"] {
		t.Fatalf("learned graph %+v", g)
	}
	if sink.SpanCount() != 240 {
		t.Fatalf("forwarded %d", sink.SpanCount())
	}
}

func TestCentralCapIsAHardBackstop(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Listen = "127.0.0.1:0"
	cfg.VStar = 8
	cfg.CapFactor = 1.0
	cfg.StatsLog = false
	sink := new(consumertest.TracesSink)
	c, err := newCentral(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	for i := 0; i < 5; i++ { // 20 spans into a cap of 8
		_ = c.ConsumeTraces(context.Background(), request(byte(i), base, false))
	}
	if sink.SpanCount() != 8 || c.capDrops != 12 {
		t.Fatalf("admitted %d dropped %d", sink.SpanCount(), c.capDrops)
	}
}

// The threshold ablation runs with N_need = +Inf, which encoding/json rejects: the update and
// the status must still encode (N_need as 1e300, the replay dumps' inf), and an agent must read
// the update back as +Inf.
func TestCentralUnboundedUpdateIsEncodable(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Listen = "127.0.0.1:0"
	cfg.VStar = 400
	cfg.StatsLog = false
	cfg.Services = 4
	cfg.Sampler.Unbounded = true
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	c, err := newCentral(processortest.NewNopSettings(typeStr), cfg, new(consumertest.TracesSink))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Shutdown(context.Background()) }()
	base := time.Now()
	for i := 0; i < 20; i++ {
		if err := c.ConsumeTraces(context.Background(), request(byte(i), base, false)); err != nil {
			t.Fatal(err)
		}
	}
	c.closePeriod()
	resp, err := http.Get("http://" + c.Addr() + "/slobudget/config")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("config: HTTP %d", resp.StatusCode)
	}
	var u slobudget.CentralUpdate
	if err := json.NewDecoder(resp.Body).Decode(&u); err != nil {
		t.Fatal(err)
	}
	if u.Version != 1 || u.NNeed != slobudget.WireInf {
		t.Fatalf("update version %d n_need %v", u.Version, u.NNeed)
	}
	var agent slobudget.Sampler
	agent.ApplyCentral(&slobudget.CentralUpdate{Version: u.Version, NNeed: u.NNeed}, "node-1")
	if !math.IsInf(agent.NNeed, 1) {
		t.Fatalf("agent N_need %v, want +Inf", agent.NNeed)
	}
	st, err := http.Get("http://" + c.Addr() + "/slobudget/status")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Body.Close()
	body, _ := io.ReadAll(st.Body)
	if st.StatusCode != http.StatusOK || !json.Valid(body) {
		t.Fatalf("status: HTTP %d, %d bytes", st.StatusCode, len(body))
	}
}

func TestLoadCallGraphWithStages(t *testing.T) {
	plain, err := LoadCallGraph("../../deploy/callgraph.json")
	if err != nil || len(plain.Stages) != 0 {
		t.Fatalf("deploy/callgraph.json: %v, stages %v", err, plain.Stages)
	}
	g, err := LoadCallGraph("../../deploy/callgraph.stages.json")
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"media", "text", "uniqueid", "user"}, {"hometimeline", "poststorage", "usertimeline"}}
	if !reflect.DeepEqual(g.Stages["compose_post"]["composepost"], want) {
		t.Fatalf("composepost stages %v", g.Stages["compose_post"]["composepost"])
	}
	if !reflect.DeepEqual(g.Root, plain.Root) || !reflect.DeepEqual(g.Children, plain.Children) || !reflect.DeepEqual(g.Parallel, plain.Parallel) {
		t.Fatal("the staged file differs from deploy/callgraph.json in more than the stages")
	}
	dir := t.TempDir()
	for i, stages := range []string{`[["b"], ["x"]]`, `[["b"], ["b", "c"]]`} { // not a callee; named twice
		f := filepath.Join(dir, fmt.Sprintf("bad%d.json", i))
		body := `{"root": {"r": "a"}, "children": {"r": {"a": ["b", "c"]}}, "parallel": {"r": {}}, "stages": {"r": {"a": ` + stages + `}}}`
		if err := os.WriteFile(f, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadCallGraph(f); err == nil {
			t.Errorf("stages %s should be rejected", stages)
		}
	}
}

// own_measure within_service: the thresholds are calibrated from the arrivals the agents stamped.
func TestCentralCalibratesFromTheArrival(t *testing.T) {
	quantiles := func(measure string) (L, O float64) {
		cfg := createDefaultConfig().(*Config)
		cfg.Listen = "127.0.0.1:0"
		cfg.VStar = 1000
		cfg.StatsLog = false
		cfg.Sampler.OwnMeasure = measure
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		c, err := newCentral(processortest.NewNopSettings(typeStr), cfg, new(consumertest.TracesSink))
		if err != nil {
			t.Fatal(err)
		}
		base := time.Now()
		for i := 0; i < 30; i++ {
			td := request(byte(i), base, false)
			for k := 0; k < td.ResourceSpans().Len(); k++ {
				span := td.ResourceSpans().At(k).ScopeSpans().At(0).Spans().At(0)
				switch span.Name() {
				case "socialgraph": // 0.5 ms of handler, 2 ms after its request arrived
					span.Attributes().PutInt(attrArrival, int64(span.StartTimestamp())-2_000_000)
				case "poststorage": // a miss: the stamp is the span's own start
					span.Attributes().PutInt(attrArrival, int64(span.StartTimestamp()))
				}
			}
			if err := c.ConsumeTraces(context.Background(), td); err != nil {
				t.Fatal(err)
			}
		}
		c.s.Cal.Graph = &slobudget.CallGraph{Root: map[string]string{"compose_post": "wrk2api"}, Children: map[string]map[string][]string{"compose_post": {
			"wrk2api": {"composepost"}, "composepost": {"poststorage", "socialgraph"}}}, Parallel: map[string]map[string]bool{}}
		c.s.Cal.EndPeriod(nil)
		if v := c.s.Cal.O[slobudget.TableKey{Route: "compose_post", Class: "*", Service: "poststorage"}]; math.Abs(v-0.0005) > 1e-6 {
			t.Errorf("%s: poststorage's own quantile %v", measure, v)
		}
		k := slobudget.TableKey{Route: "compose_post", Class: "*", Service: "socialgraph"}
		return c.s.Cal.L[k], c.s.Cal.O[k]
	}
	if L, O := quantiles("handler"); math.Abs(L-0.0005) > 1e-6 || math.Abs(O-0.00025) > 1e-6 {
		t.Errorf("handler: L %v O %v", L, O)
	}
	if L, O := quantiles("within_service"); math.Abs(L-0.0025) > 1e-6 || math.Abs(O-0.00225) > 1e-6 {
		t.Errorf("within_service: L %v O %v", L, O)
	}
}

// one span per batch for the cap test: kind R root, P plan sample, F forced parent, O outlier, C client span, K record
func oneSpan(kind string, id byte, base time.Time) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "unknown_service:socialgraph_service_pb_es_proc")
	span := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.SetName("socialgraph")
	var tid pcommon.TraceID
	tid[15] = 7
	span.SetTraceID(tid)
	var sid pcommon.SpanID
	sid[7] = id
	span.SetSpanID(sid)
	if kind != "R" {
		var pid pcommon.SpanID
		pid[7] = 99
		span.SetParentSpanID(pid)
	}
	span.SetKind(ptrace.SpanKindServer)
	if kind == "C" {
		span.SetKind(ptrace.SpanKindClient)
	}
	span.SetStartTimestamp(pcommon.NewTimestampFromTime(base))
	span.SetEndTimestamp(pcommon.NewTimestampFromTime(base.Add(time.Millisecond)))
	span.Attributes().PutDouble("sampling.p", 1.0)
	span.Attributes().PutStr(attrReason, map[string]string{"R": "root", "P": "plan", "F": "parent", "O": "outlier", "C": "plan", "K": "ckpt_record"}[kind])
	return td
}

// The cap's drops are counted by kind (user, 2026-11-28).  The counting follows the drop decision: what is admitted stays the
// first arrivals of the period until the units reach the cap, whatever their kind, and the counts partition the drops.
func TestCentralCapDropsAreCountedByKindWithoutChangingAdmission(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Listen = "127.0.0.1:0"
	cfg.VStar = 6
	cfg.CapFactor = 1.0 // cap: 6 units
	cfg.CountKinds = "all"
	cfg.StatsLog = false
	cfg.Sampler.CkptRecordCost = 0.304
	sink := new(consumertest.TracesSink)
	c, err := newCentral(processortest.NewNopSettings(typeStr), cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	// arrival order and the running units: R1 P2 C3 O4 (4) K5 K6 (4.608) P7 (5.608) | C8 O9 R10 dropped, K11 admitted (5.912),
	// F12 C13 O14 dropped
	order := []string{"R", "P", "C", "O", "K", "K", "P", "C", "O", "R", "K", "F", "C", "O"}
	for i, k := range order {
		if err := c.ConsumeTraces(context.Background(), oneSpan(k, byte(i+1), base)); err != nil {
			t.Fatal(err)
		}
	}
	var got []int
	for _, td := range sink.AllTraces() {
		rss := td.ResourceSpans()
		for i := 0; i < rss.Len(); i++ {
			sss := rss.At(i).ScopeSpans()
			for j := 0; j < sss.Len(); j++ {
				spans := sss.At(j).Spans()
				for k := 0; k < spans.Len(); k++ {
					got = append(got, int(spans.At(k).SpanID()[7]))
				}
			}
		}
	}
	want := []int{1, 2, 3, 4, 5, 6, 7, 11}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("admitted %v, want the first arrivals up to the cap %v", got, want)
	}
	if c.capDrops != 6 || c.dropClients != 2 || c.dropOutliers != 2 || c.dropRoots != 1 || c.dropOrdinary != 1 || c.recDrops != 0 {
		t.Fatalf("drops %d: clients %d outliers %d roots %d ordinary %d records %d", c.capDrops, c.dropClients, c.dropOutliers, c.dropRoots, c.dropOrdinary, c.recDrops)
	}
	if c.dropClients+c.dropOutliers+c.dropRoots+c.dropOrdinary+c.recDrops != c.capDrops {
		t.Fatalf("the kinds do not partition the drops")
	}
	c.closePeriod()
	sum := c.history[len(c.history)-1]
	if sum.CapDropped != 6 || sum.DroppedClients != 2 || sum.DroppedOutliers != 2 || sum.DroppedRoots != 1 || sum.DroppedOrdinary != 1 || sum.RecordsDropped != 0 {
		t.Fatalf("period summary %+v", sum)
	}
	if c.dropClients+c.dropOutliers+c.dropRoots+c.dropOrdinary != 0 {
		t.Fatalf("the counters did not reset with the period")
	}
	js, _ := json.Marshal(sum)
	for _, key := range []string{"cap_dropped_outliers", "cap_dropped_ordinary", "cap_dropped_clients", "cap_dropped_roots", "records_cap_dropped"} {
		if !bytes.Contains(js, []byte(key)) {
			t.Fatalf("status history lacks %s", key)
		}
	}
}
