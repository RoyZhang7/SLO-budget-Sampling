// replaydump replays an events dump (slo_budget_sim.cli dump, or the export corpora dumped by the change-set study) with the
// Go sampler and writes the decisions in the dump's decisions format, so that the simulator's metrics can be computed from
// the Go replay and set next to the Python one.
//
//	replaydump -events X.events.json -out X.go-decisions.json
//
// The output: keep[], p[], reason[] per span index, and per period requests, spans, kept_post, cost_post and the drop counts.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/RoyZhang7/SLO-budget-Sampling/slo-budget-otel/slobudget"
)

type periodOut struct {
	Period   int            `json:"period"`
	Requests int            `json:"requests"`
	Spans    int            `json:"spans"`
	KeptPre  int            `json:"kept_pre"`
	KeptPost int            `json:"kept_post"`
	CostPre  float64        `json:"cost_pre"`
	CostPost float64        `json:"cost_post"`
	Dropped  map[string]int `json:"dropped"`
}

type out struct {
	Keep    []bool      `json:"keep"`
	P       []float64   `json:"p"`
	Reason  []string    `json:"reason"`
	NNeed   float64     `json:"n_need"`
	Periods []periodOut `json:"periods"`
}

func main() {
	ev := flag.String("events", "", "the events dump")
	dst := flag.String("out", "", "the decisions file to write")
	flag.Parse()
	if *ev == "" || *dst == "" {
		fmt.Fprintln(os.Stderr, "replaydump -events X.events.json -out X.go-decisions.json")
		os.Exit(2)
	}
	d, c, err := slobudget.LoadEvents(*ev)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	oracle := slobudget.OracleFromDump(d, c.Graph)
	res, s, err := slobudget.Replay(c, d.Config, d.VStar, d.Cap, d.RNGSeed, oracle)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	o := out{Keep: make([]bool, len(res.Decisions)), P: make([]float64, len(res.Decisions)), Reason: make([]string, len(res.Decisions)),
		NNeed: slobudget.WireFloat(s.NNeed)}
	for i, dc := range res.Decisions {
		o.Keep[i], o.P[i], o.Reason[i] = dc.Keep, dc.P, dc.Reason
	}
	for _, ps := range res.Periods {
		o.Periods = append(o.Periods, periodOut{ps.Period, ps.Requests, ps.Spans, ps.KeptPre, ps.KeptPost, ps.CostPre, ps.CostPost, ps.Dropped})
	}
	f, err := os.Create(*dst)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer f.Close()
	if err := json.NewEncoder(f).Encode(o); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
