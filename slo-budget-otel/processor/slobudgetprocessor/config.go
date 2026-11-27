package slobudgetprocessor

import (
	"errors"
	"fmt"
	"time"

	"github.com/RoyZhang7/SLO-budget-Sampling/slo-budget-otel/slobudget"
)

// Config of the per-host agent processor.
type Config struct {
	// Sampler holds the decider knobs (sampler.BudgetConfig names); the defaults are the
	// Stage 2 configuration (chosen-v2).
	Sampler slobudget.Config `mapstructure:"sampler"`
	// Host names this agent's host for the host pool and the stats report; default: $NODE_NAME,
	// then os.Hostname().
	Host string `mapstructure:"host"`
	// Period is the sampling period (wall clock, aligned to multiples of it).
	Period time.Duration `mapstructure:"period"`
	// Central is the base URL of the central collector's config channel
	// (http://host:port); empty runs standalone with StandaloneVStar.
	Central string `mapstructure:"central"`
	// StandaloneVStar is the volume target (spans per period) when there is no central.
	StandaloneVStar float64 `mapstructure:"standalone_v_star"`
	// DefaultRoute / DefaultClass label spans that carry no slo.r / slo.c attribute.
	DefaultRoute string `mapstructure:"default_route"`
	DefaultClass string `mapstructure:"default_class"`
	// RootHold is how long a root span waits for a kept-notice before it is
	// plan-sampled (on-demand root pinning).
	RootHold time.Duration `mapstructure:"root_hold"`
	// NoticeListen is the UDP address kept-notices arrive on; NoticePeers are the
	// other agents (host:port or a DNS name resolving to all agents); a span that
	// carries slo.h is noticed to that host only.
	NoticeListen string   `mapstructure:"notice_listen"`
	NoticePeers  []string `mapstructure:"notice_peers"`
	NoticePort   int      `mapstructure:"notice_port"`
	// ClientSpans: "plan" (ordinary spans of the caller, plan-sampled, never outliers),
	// "drop" (never exported) or "decide" (treated like any span).
	ClientSpans string `mapstructure:"client_spans"`
	// TTableFile seeds T_i (route -> service -> seconds) until the service's first
	// calibrated period (cold_prior: file).
	TTableFile string `mapstructure:"ttable_file"`
	// RequestTTL bounds the per-trace state (budget, children seen).
	RequestTTL time.Duration `mapstructure:"request_ttl"`
	// ServerHold (Stage 2d) holds every non-root server span this long before deciding it, so
	// that its CLIENT children (exported in the SDK's low-priority chunk of the same 100 ms
	// flush, i.e. usually right after the server span) are in: own time = duration minus the
	// union of the client children seen at release.  0 decides on arrival (Stage 2 behaviour).
	ServerHold time.Duration `mapstructure:"server_hold"`
	// StatsLog logs the period stats line.
	StatsLog bool `mapstructure:"stats_log"`
	// PeriodDetailLog (off by default) adds at each period's end one "slobudget service" line per service seen (the live
	// thresholds b in force per table key in ms, N_need, the outliers the N_need rule counted and its coin dropped, frozen)
	// and one "slobudget pool" line (the host pool at the period's start and what was left of it at its end).  Cheap: a
	// pass over the table per service once a period; on the span path only a counter.
	PeriodDetailLog bool `mapstructure:"period_detail_log"`
	// BudgetSource: "propagated" takes the request's budget from the SDK's slo.budget
	// attribute (issued at the root, carried in the trace's baggage) and issues it here only
	// for requests that carry none; "self" always issues it here.
	BudgetSource string `mapstructure:"budget_source"`
	// SDKListen is the HTTP address the SDK's budget issuer polls (GET /slobudget/sdk ->
	// {version, b, host}); empty disables it.
	SDKListen string `mapstructure:"sdk_listen"`
	// KeepParentAnchor (keep_parent ablation, sampler.keep_parent): a kept outlier forces
	// its parent span (the caller's client span) and, with this on, also its `_br`
	// checkpoint anchor (the caller's server span, its parent in the simulator's model).
	KeepParentAnchor bool `mapstructure:"keep_parent_anchor"`
	// KeepParentGrace (keep_parent ablation): a span this agent dropped is kept aside this long, so that a force for it
	// that arrives late (the child's agent decided after the parent reached here: the timing race) still exports it,
	// as parent_late.  0: a late force is counted and not honoured.
	KeepParentGrace time.Duration `mapstructure:"keep_parent_grace"`
	// ArrivalTable is the pin directory of the arrival program (arrivald): a server span gets
	// the arrival of its request at the pod (slobudget.arrival_ns), looked up by its parent span
	// id when the span reaches the agent; on a miss, its own start.  Decisions use it only with
	// sampler.own_measure within_service.  Empty: off (also when the stamp in the tee has attached
	// it already, slobudgetarrivalprocessor).
	ArrivalTable string `mapstructure:"arrival_table"`
	// RecordHold (sampler.records interior_kept): a dropped interior server span (a path-bridge checkpoint with client
	// children) is kept aside this long for a kept-notice of its trace (type 3, broadcast once per trace by any agent that
	// keeps a span of it; it pins no root).  When one arrives, or one was there already, the span leaves as a record: its ids,
	// times and path bridge only, charged ckpt_record_cost span units to its service.  0: a record only when the trace is
	// already known kept when the span is decided.
	RecordHold time.Duration `mapstructure:"record_hold"`
	// Services is how many services share standalone_v_star equally before the central's first update (budget_split
	// volume | equal): a service seen before any allowance arrived gets standalone_v_star / services for the period.
	Services int `mapstructure:"services"`
}

func (c *Config) Validate() error {
	cfg := c.Sampler
	if err := cfg.Validate(); err != nil {
		return err
	}
	if c.Period <= 0 {
		return errors.New("period must be positive")
	}
	if c.ServerHold < 0 {
		return errors.New("server_hold must be >= 0")
	}
	if c.RootHold < 0 {
		return errors.New("root_hold must be >= 0")
	}
	if c.RecordHold < 0 {
		return errors.New("record_hold must be >= 0")
	}
	if c.Services < 1 {
		return errors.New("services must be >= 1")
	}
	switch c.ClientSpans {
	case "plan", "drop", "decide":
	default:
		return fmt.Errorf("client_spans %q: choose plan, drop or decide", c.ClientSpans)
	}
	switch c.BudgetSource {
	case "", "propagated", "self":
	default:
		return fmt.Errorf("budget_source %q: choose propagated or self", c.BudgetSource)
	}
	if c.Central == "" && c.StandaloneVStar <= 0 {
		return errors.New("either central or standalone_v_star is required")
	}
	if c.Central == "" && c.Sampler.BudgetSplit != "pool" {
		return errors.New("the per-service budget (budget_split volume | equal) needs a central: the allowances come from its share plan")
	}
	if c.Sampler.ColdPrior == "file" && c.TTableFile == "" {
		return errors.New("cold_prior file needs ttable_file")
	}
	return nil
}
