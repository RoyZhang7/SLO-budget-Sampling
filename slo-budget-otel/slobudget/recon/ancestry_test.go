package recon

import "testing"

func hexid(n byte) string {
	return "00000000000000" + string("0123456789abcdef"[n>>4]) + string("0123456789abcdef"[n&15])
}

func TestDecodeAncestry(t *testing.T) {
	self := sid(0x14)
	if got := DecodeAncestry(","+hexid(0x10)+","+hexid(0x11)+","+hexid(0x14), self); len(got) != 2 || got[0] != sid(0x10) || got[1] != sid(0x11) {
		t.Fatalf("eb path with a leading comma: %v", got)
	}
	if got := DecodeAncestry(hexid(0x14), self); got == nil || len(got) != 0 {
		t.Fatalf("a checkpoint's own path has no ancestors: %v", got)
	}
	for _, bad := range []string{"", "AAA=", hexid(0x10) + "," + hexid(0x13), hexid(0x10) + ",xyz," + hexid(0x14)} {
		if got := DecodeAncestry(bad, self); got != nil {
			t.Fatalf("%q decoded to %v", bad, got)
		}
	}
}

// R (kept root) -> A (client) -> B (server) -> C (client) -> D (server, kept, eb leaf with its path R,A,B,C,D): no _br, no _d.
// The path names every missing id, so D is placed under R with three placeholders of real ids and the trace is one tree with
// known ids only.  E (server, kept) carries a path whose top Z is neither kept nor the root: open, every link known.
func TestReconstructWithAncestry(t *testing.T) {
	g := graph(t)
	R, A, B, C, D := sid(0x10), sid(0x11), sid(0x12), sid(0x13), sid(0x14)
	spans := []Span{
		{ID: R, Service: "wrk2api", Kind: KindServer, Operation: "Wrk2APIServiceServer_ComposePost"},
		{ID: D, Parent: C, Service: "text", Kind: KindServer, Operation: "TextServiceServer_ComposeText", Ancestry: []SpanID{R, A, B, C}},
	}
	res := Reconstruct(TraceID{1}, "compose_post", spans, g, Options{SynthesizeIDs: false})
	if len(res.Orphans) != 1 || res.Orphans[0].Class != "kept" || res.Orphans[0].Hole != 3 {
		t.Fatalf("orphans %+v", res.Orphans)
	}
	parents := map[SpanID]SpanID{}
	for _, p := range res.Placeholders {
		if !p.RealID || p.Open {
			t.Fatalf("placeholder %+v", p)
		}
		parents[p.ID] = p.Parent
	}
	if len(parents) != 3 || parents[C] != B || parents[B] != A || parents[A] != R {
		t.Fatalf("chain %v", parents)
	}
	if !OneTree(spans, res.Placeholders) {
		t.Fatal("not one tree")
	}
	Z, Y, E := sid(0x20), sid(0x21), sid(0x22)
	open := Reconstruct(TraceID{2}, "compose_post", []Span{{ID: E, Parent: Y, Service: "text", Kind: KindServer, Ancestry: []SpanID{Z, Y}}}, g,
		Options{SynthesizeIDs: false})
	if len(open.Orphans) != 1 || open.Orphans[0].Class != "open" || open.Orphans[0].Hole != 2 {
		t.Fatalf("open orphan %+v", open.Orphans)
	}
}
