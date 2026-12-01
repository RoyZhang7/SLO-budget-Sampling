package slobudget

import (
	"fmt"
	"math"
)

// Config is sampler.BudgetConfig with the same field names, defaults and
// validation.  The Stage 2 settings are fixed (local request budget, uniform
// plan weights, escalation off, class key on, on-demand roots, frozen
// calibration on the rate trigger, relative N_need, credit off), but the knobs
// the simulator swept are kept so that a replay can be configured like any
// Python run.  Mechanisms that are off in Stage 2 (escalation, credit /
// reserve, the record root policy) are not ported and are rejected by
// Validate; keep_parent (the Stage 3 ablation) is ported and off by default.
type Config struct {
	NNeed       float64 `json:"n_need" mapstructure:"n_need"`
	NNeedMode   string  `json:"n_need_mode" mapstructure:"n_need_mode"`
	NNeedFrac   float64 `json:"n_need_frac" mapstructure:"n_need_frac"`
	NMin        int     `json:"n_min" mapstructure:"n_min"`
	PRule       string  `json:"p_rule" mapstructure:"p_rule"`
	Alpha       float64 `json:"alpha" mapstructure:"alpha"`
	CalibQ      float64 `json:"calib_q" mapstructure:"calib_q"`
	CalibWindow int     `json:"calib_window" mapstructure:"calib_window"`
	// TableSmooth K: the published own-time share b of a key is the mean of its last K calibrations' raw values (1: the
	// latest alone); a frozen service's raw value is its held b, so the freeze is kept.  Study of 2026-11-26: K = 6 cuts the
	// period-to-period swing four-fold with the culprit's flags unchanged: 6 by default since then.
	TableSmooth          int     `json:"table_smooth" mapstructure:"table_smooth"`
	MinClassSamples      int     `json:"min_class_samples" mapstructure:"min_class_samples"`
	UseClass             bool    `json:"use_class" mapstructure:"use_class"`
	Plan                 string  `json:"plan" mapstructure:"plan"`
	PlanFill             float64 `json:"plan_fill" mapstructure:"plan_fill"`
	Escalation           string  `json:"escalation" mapstructure:"escalation"`
	EscalateBypassBudget bool    `json:"escalate_bypass_budget" mapstructure:"escalate_bypass_budget"`
	BudgetScope          string  `json:"budget_scope" mapstructure:"budget_scope"`
	KeepParent           bool    `json:"keep_parent" mapstructure:"keep_parent"`
	// KeepParentAnchor: with keep_parent, a kept outlier also forces its checkpoint anchor (the caller's server span) when its
	// parent is a client span (the replay: Span.AnchorSpanID; the agent forces the anchor itself from the _br attribute).
	KeepParentAnchor bool `json:"keep_parent_anchor" mapstructure:"keep_parent_anchor"`
	// ParentRecord (2026-11-30, rule a): a kept outlier's parent (the caller's client span) leaves as a record (ids, times, kind,
	// name, status; reason parent_record) at CkptRecordCost when its own decision does not keep it as a full span: keep_parent's
	// force without the anchor, the forced span reduced to a record, charged as the checkpoint records are (RecordCharge).
	ParentRecord bool `json:"parent_record" mapstructure:"parent_record"`
	// LateRoot (2026-11-30, rule b): the root span of a request whose root duration exceeds its route's SLO is always kept at
	// p = 1 (reason late_root), outside the shares like the pinned root.
	LateRoot bool `json:"late_root" mapstructure:"late_root"`
	Unbounded        bool `json:"unbounded" mapstructure:"unbounded"`
	// FilterOn: the in-service filter is deployed: a rise of a service's ordinary plan rate takes effect one period after it is
	// published (the filter, one table stale, then never drops a span the agent keeps); cuts and the outlier allowances apply at once.
	FilterOn        bool    `json:"filter_on" mapstructure:"filter_on"`
	CalibSource     string  `json:"calib_source" mapstructure:"calib_source"`
	FreezeTrigger   string  `json:"freeze_trigger" mapstructure:"freeze_trigger"`
	FreezeRateMult  float64 `json:"freeze_rate_mult" mapstructure:"freeze_rate_mult"`
	FreezeRateFloor float64 `json:"freeze_rate_floor" mapstructure:"freeze_rate_floor"`
	FreezeEwma      float64 `json:"freeze_ewma" mapstructure:"freeze_ewma"`
	ColdPrior       string  `json:"cold_prior" mapstructure:"cold_prior"`
	RootPolicy      string  `json:"root_policy" mapstructure:"root_policy"`
	RootFlagOn      string  `json:"root_flag_on" mapstructure:"root_flag_on"`
	RecordCost      float64 `json:"record_cost" mapstructure:"record_cost"`
	OutlierCredit   string  `json:"outlier_credit" mapstructure:"outlier_credit"`
	InitialBudget   float64 `json:"initial_budget" mapstructure:"initial_budget"`
	InitialPlanP    float64 `json:"initial_plan_p" mapstructure:"initial_plan_p"`
	PoolFactor      float64 `json:"pool_factor" mapstructure:"pool_factor"`
	BMin            float64 `json:"b_min" mapstructure:"b_min"`
	BMax            float64 `json:"b_max" mapstructure:"b_max"`
	RateEwma        float64 `json:"rate_ewma" mapstructure:"rate_ewma"`
	OrdinaryFloor   float64 `json:"ordinary_floor" mapstructure:"ordinary_floor"`
	// OutlierMargin m: a span is an outlier only when its duration exceeds (1 + m) T_i (or its
	// status is an error); spans between T_i and (1 + m) T_i are ordinary.  Stage 2c default 0.1.
	OutlierMargin float64 `json:"outlier_margin" mapstructure:"outlier_margin"`
	// OutlierTrigger (Stage 2d): "own" = a span is an outlier when its own time (duration minus
	// the union of its CLIENT children) exceeds (1 + own_margin) x its own-time share b (the stage
	// budget of the square-root split, before the shares are summed into inclusive budgets),
	// "duration" = the Stage 2c rule (duration over (1 + outlier_margin) x T).
	OutlierTrigger string  `json:"outlier_trigger" mapstructure:"outlier_trigger"`
	OwnMargin      float64 `json:"own_margin" mapstructure:"own_margin"`
	// OwnMeasure: "handler" = the own trigger reads the handler's own time (default),
	// "within_service" = the within-service latency, the handler's end minus the request's arrival
	// at the pod minus the downstream time, i.e. the own time plus the wait between the arrival
	// (slobudget.arrival_ns; without one the span's own start) and the handler's start.  The
	// calibration is on the same measure, so agents and central must have the same setting.
	OwnMeasure string `json:"own_measure" mapstructure:"own_measure"`
	// PlanCoin: span (a random coin per ordinary span) or hash (a function of the span id, CoinU: the same coin in an
	// in-service filter and here); NNeedDecay: only the default 0 is ported.
	PlanCoin   string  `json:"plan_coin" mapstructure:"plan_coin"`
	NNeedDecay float64 `json:"n_need_decay" mapstructure:"n_need_decay"`
	// CoinSource: rng (every other draw, the budget's fraction, the outlier coin beyond N_need, the credit coin, from the
	// seeded stream) or span (from the deciding span's id, SpanCoin: the in-service filter's setting, so that the same span
	// gets the same decision whatever else the agent saw)
	CoinSource string `json:"coin_source" mapstructure:"coin_source"`
	// FreezeRelease k: a service frozen by the rate trigger is released at its k-th consecutive
	// period below the trigger, so a fault whose detection rate dips for a period stays frozen
	// (Stage 3 default 3; 1 is the Stage 2c rule, released at the first).
	FreezeRelease int `json:"freeze_release" mapstructure:"freeze_release"`
	// The freeze changes of 2026-11-29.  FreezeArmPeriods (a): the healthy rate is learned only from periods in which the
	// service has a threshold, and the rate trigger cannot arm before this many such periods (0: as before).
	// FreezeReleaseRatio R (b): while a service is frozen its threshold is recomputed from fresh samples (the calibrator keeps
	// them); within [1/R, R] of the frozen one for FreezeReleasePeriods consecutive periods the service is released and the
	// fresh table adopted, beyond R it stays frozen (the quiet release does not apply).  0: off.
	FreezeArmPeriods     int     `json:"freeze_arm_periods" mapstructure:"freeze_arm_periods"`
	FreezeReleaseRatio   float64 `json:"freeze_release_ratio" mapstructure:"freeze_release_ratio"`
	FreezeReleasePeriods int     `json:"freeze_release_periods" mapstructure:"freeze_release_periods"`
	// The change set of 2026-11-27 (shares.go).  BudgetSplit: pool (today: host pools and N_need) | volume (each service's
	// share of V* follows its span volume) | equal; slo is not ported (its weights read the threshold table in an order Go maps
	// do not keep).  Borrow: none | across | save | overdraft | across+save | across+overdraft.  BorrowFloor: the ordinary
	// spans a lender keeps; BorrowFloorFrac > 0: every service's ordinary sample keeps this fraction of its share, borrowers
	// too, and it replaces BorrowFloor for lenders.  BorrowPeriods: D, the periods a saving lasts or an overdraft reaches.
	// LendOutliersFirst: a service's own outliers come before what it lends.  OverdraftLimit: none | headroom, all services'
	// overdraft room together at most the cap's headroom per period.  LendKeep (with BorrowFloorFrac > 0): frac, a lender
	// keeps that fraction of its share; max, the larger of BorrowFloor spans and that fraction.
	BudgetSplit       string  `json:"budget_split" mapstructure:"budget_split"`
	Borrow            string  `json:"borrow" mapstructure:"borrow"`
	BorrowFloor       float64 `json:"borrow_floor" mapstructure:"borrow_floor"`
	BorrowFloorFrac   float64 `json:"borrow_floor_frac" mapstructure:"borrow_floor_frac"`
	BorrowPeriods     int     `json:"borrow_periods" mapstructure:"borrow_periods"`
	LendOutliersFirst bool    `json:"lend_outliers_first" mapstructure:"lend_outliers_first"`
	OverdraftLimit    string  `json:"overdraft_limit" mapstructure:"overdraft_limit"`
	LendKeep          string  `json:"lend_keep" mapstructure:"lend_keep"`
	// TableMode: window (today: the last calib_window periods' quantiles) | rate, the threshold table indexed by the service's
	// arrival rate (RateAlpha: an entry's update weight per period; RateRatio: a bucket per this factor in the rate).
	TableMode string  `json:"table_mode" mapstructure:"table_mode"`
	RateAlpha float64 `json:"rate_alpha" mapstructure:"rate_alpha"`
	RateRatio float64 `json:"rate_ratio" mapstructure:"rate_ratio"`
	// Records: none | interior_kept, a dropped interior span of a request with a kept span leaves as a record (ids, times,
	// _br) charged CkptRecordCost spans, its bytes against a kept span's.
	Records string `json:"records" mapstructure:"records"`
	// RecordCharge: common, a record is charged to the budget as a whole (its expected cost per period comes off V* before the
	// split, as the roots'); service, to its own service's share.  The unbounded arm (no budget) counts the records in its volume.
	RecordCharge   string  `json:"record_charge" mapstructure:"record_charge"`
	CkptRecordCost float64 `json:"ckpt_record_cost" mapstructure:"ckpt_record_cost"`
}

// DefaultConfig is BudgetConfig() with the Python defaults.
func DefaultConfig() Config {
	return Config{
		NNeed: 15.0, NNeedMode: "fixed", NNeedFrac: 0.2, NMin: 3, PRule: "linear", Alpha: 0.5, CalibQ: 0.95,
		CalibWindow: 2, TableSmooth: 6, MinClassSamples: 20, UseClass: true, Plan: "uniform", PlanFill: 0.5, Escalation: "none",
		BudgetScope: "shared", CalibSource: "kept", FreezeTrigger: "rate", FreezeRateMult: 2.0, FreezeRateFloor: 0.01,
		FreezeEwma: 0.3, FreezeRelease: 3, FreezeReleasePeriods: 6, ColdPrior: "none", RootPolicy: "pin", RootFlagOn: "outlier", RecordCost: 0.1,
		OutlierCredit: "none", InitialBudget: 3.0, InitialPlanP: 0.15, PoolFactor: 1.0, BMin: 0.05, BMax: 64.0, KeepParentAnchor: true,
		RateEwma: 0.5, OrdinaryFloor: 0.05, OutlierMargin: 0.1,
		OutlierTrigger: "own", OwnMargin: 0.1, OwnMeasure: "handler", PlanCoin: "span", NNeedDecay: 0,
		BudgetSplit: "pool", Borrow: "none", BorrowFloor: 20, BorrowPeriods: 2, OverdraftLimit: "none", LendKeep: "frac",
		TableMode: "window", RateAlpha: 0.1, RateRatio: math.Sqrt2, Records: "none", CkptRecordCost: 81.0 / 564.0, RecordCharge: "common",
	}
}

// ChosenV2 is the `chosen-v2` preset of sampler.make_budget_arm as of pass 4:
// the Stage 2 configuration.
func ChosenV2() Config {
	c := DefaultConfig()
	c.BudgetScope = "local"
	c.Plan = "uniform"
	c.Escalation = "none"
	c.UseClass = true
	c.RootPolicy = "on_demand"
	c.CalibSource = "frozen"
	c.NNeedMode = "relative"
	c.NNeedFrac = 0.2
	c.OutlierCredit = "none"
	c.ColdPrior = "none"
	return c
}

// Validate mirrors BudgetConfig.__post_init__ and rejects the mechanisms the
// Go port leaves out.
func (c *Config) Validate() error {
	if c.TableSmooth < 1 {
		return fmt.Errorf("table_smooth must be >= 1")
	}
	if c.NNeed >= 1e300 { // the dump writes inf as 1e300 (JSON has no inf)
		c.NNeed = math.Inf(1)
	}
	if c.OutlierMargin < 0 {
		return fmt.Errorf("outlier_margin must be >= 0")
	}
	if c.OutlierTrigger != "own" && c.OutlierTrigger != "duration" {
		return fmt.Errorf("unknown outlier_trigger %q; choose own or duration", c.OutlierTrigger)
	}
	if c.OwnMargin < 0 {
		return fmt.Errorf("own_margin must be >= 0")
	}
	if c.OwnMeasure != "handler" && c.OwnMeasure != "within_service" {
		return fmt.Errorf("unknown own_measure %q; choose handler or within_service", c.OwnMeasure)
	}
	if c.OwnMeasure != "handler" && c.OutlierTrigger != "own" {
		return fmt.Errorf("own_measure within_service is a measure of the own trigger")
	}
	if c.PlanCoin != "span" && c.PlanCoin != "hash" && c.PlanCoin != "trace_hash" {
		return fmt.Errorf("plan_coin %q is not ported to Go (span, hash or trace_hash)", c.PlanCoin)
	}
	switch c.BudgetSplit {
	case "pool", "volume", "equal":
	case "slo":
		return fmt.Errorf("budget_split slo is not ported to Go (volume or equal)")
	default:
		return fmt.Errorf("unknown budget_split %q", c.BudgetSplit)
	}
	switch c.Borrow {
	case "none", "across", "save", "overdraft", "across+save", "across+overdraft":
	default:
		return fmt.Errorf("unknown borrow %q", c.Borrow)
	}
	if c.Borrow != "none" && c.BudgetSplit == "pool" {
		return fmt.Errorf("borrow applies to the per-service budget (budget_split volume | equal)")
	}
	if c.BudgetSplit != "pool" && c.Unbounded {
		return fmt.Errorf("the per-service budget is a budget: not with unbounded")
	}
	if c.LendKeep != "frac" && c.LendKeep != "max" {
		return fmt.Errorf("unknown lend_keep %q; frac or max", c.LendKeep)
	}
	if c.OverdraftLimit != "none" && c.OverdraftLimit != "headroom" {
		return fmt.Errorf("unknown overdraft_limit %q; none or headroom", c.OverdraftLimit)
	}
	if c.BorrowFloorFrac < 0 || c.BorrowFloorFrac >= 1 {
		return fmt.Errorf("borrow_floor_frac must be in [0, 1)")
	}
	if c.BorrowFloor < 0 || c.BorrowPeriods < 1 {
		return fmt.Errorf("borrow_floor must be >= 0 and borrow_periods >= 1")
	}
	if c.TableMode != "window" && c.TableMode != "rate" {
		return fmt.Errorf("unknown table_mode %q", c.TableMode)
	}
	if c.RateAlpha <= 0 || c.RateAlpha > 1 || c.RateRatio <= 1 {
		return fmt.Errorf("rate_alpha must be in (0, 1] and rate_ratio > 1")
	}
	if c.Records != "none" && c.Records != "interior_kept" {
		return fmt.Errorf("unknown records %q", c.Records)
	}
	if c.RecordCharge != "common" && c.RecordCharge != "service" {
		return fmt.Errorf("unknown record_charge %q; common or service", c.RecordCharge)
	}
	if c.Records != "none" && c.BudgetSplit == "pool" && !c.Unbounded {
		return fmt.Errorf("records need the per-service budget (budget_split volume | equal) or the unbounded arm")
	}
	if c.Records != "none" && c.BudgetSplit == "pool" && c.RecordCharge != "common" {
		return fmt.Errorf("the unbounded arm has no shares: record_charge must be common")
	}
	if c.CkptRecordCost <= 0 || c.CkptRecordCost > 1 {
		return fmt.Errorf("ckpt_record_cost must be in (0, 1]")
	}
	if c.CoinSource == "" {
		c.CoinSource = "rng"
	}
	if c.CoinSource != "rng" && c.CoinSource != "span" {
		return fmt.Errorf("coin_source %q: rng or span", c.CoinSource)
	}
	if c.NNeedDecay != 0 {
		return fmt.Errorf("n_need_decay %g is not ported to Go (only 0)", c.NNeedDecay)
	}
	switch c.CalibSource {
	case "kept", "plan", "frozen", "oracle":
	default:
		return fmt.Errorf("unknown calib_source %q; choose from kept, plan, frozen, oracle", c.CalibSource)
	}
	switch c.RootPolicy {
	case "pin", "on_demand", "plan":
	case "record":
		return fmt.Errorf("root_policy record is not ported to Go (Stage 2 uses on_demand)")
	default:
		return fmt.Errorf("unknown root_policy %q", c.RootPolicy)
	}
	if c.RootFlagOn != "outlier" && c.RootFlagOn != "any" {
		return fmt.Errorf("unknown root_flag_on %q", c.RootFlagOn)
	}
	if c.OutlierCredit != "none" {
		return fmt.Errorf("outlier_credit %q is not ported to Go (Stage 2 decision: credit and reserve off)", c.OutlierCredit)
	}
	if c.NNeedMode != "fixed" && c.NNeedMode != "relative" {
		return fmt.Errorf("unknown n_need_mode %q", c.NNeedMode)
	}
	if c.FreezeTrigger != "rate" && c.FreezeTrigger != "count" {
		return fmt.Errorf("unknown freeze_trigger %q", c.FreezeTrigger)
	}
	if c.FreezeRelease < 1 {
		return fmt.Errorf("freeze_release must be >= 1")
	}
	if c.FreezeArmPeriods < 0 || c.FreezeReleaseRatio < 0 || c.FreezeReleasePeriods < 1 {
		return fmt.Errorf("freeze_arm_periods >= 0, freeze_release_ratio >= 0, freeze_release_periods >= 1")
	}
	if c.FreezeReleaseRatio > 0 && c.FreezeReleaseRatio < 1 {
		return fmt.Errorf("freeze_release_ratio is a ratio >= 1")
	}
	switch c.ColdPrior {
	case "none", "equal", "file":
	default:
		return fmt.Errorf("unknown cold_prior %q; choose from none, equal, file", c.ColdPrior)
	}
	if c.Escalation != "none" {
		return fmt.Errorf("escalation %q is not ported to Go (Stage 2 setting: off)", c.Escalation)
	}
	if c.BudgetScope != "shared" && c.BudgetScope != "local" {
		return fmt.Errorf("unknown budget_scope %q", c.BudgetScope)
	}
	if c.Plan != "uniform" && c.Plan != "sqrt" {
		return fmt.Errorf("unknown plan %q", c.Plan)
	}
	if _, err := growth(c.PRule); err != nil {
		return err
	}
	return nil
}

func growth(rule string) (func(miss float64) float64, error) {
	switch rule {
	case "const":
		return func(float64) float64 { return 1.0 }, nil
	case "linear":
		return func(miss float64) float64 { return 1.0 + miss }, nil
	case "sqrt":
		return func(miss float64) float64 { return 1.0 + math.Sqrt(miss) }, nil
	case "quadratic":
		return func(miss float64) float64 { return (1.0 + miss) * (1.0 + miss) }, nil
	}
	return nil, fmt.Errorf("unknown p rule %q", rule)
}
