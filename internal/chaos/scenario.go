package chaos

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Timeline actions. Network actions are applied through Toxiproxy; custom
// actions are delegated to an Executor callback because they are outside the
// proxy (a poison record, a broker restart).
const (
	ActionDisable     = "disable"
	ActionEnable      = "enable"
	ActionLatency     = "latency"
	ActionBandwidth   = "bandwidth"
	ActionTimeout     = "timeout"
	ActionRemoveToxic = "remove-toxic"

	ActionPoison         = "poison"
	ActionKillController = "kill-controller"
)

// Invariants a scenario can assert. They are kept as strings so the YAML is
// self-describing; the Go test maps each name onto a concrete check.
const (
	InvConsumerErrorsOrRestarts = "consumer_errors_or_restarts"
	InvLagRisesThenDrains       = "lag_rises_then_drains"
	InvLagDrains                = "lag_drains"
	InvLossZero                 = "loss_zero"
	InvDuplicatesBounded        = "duplicates_bounded"
	InvDuplicatesBoundedReplay  = "duplicates_bounded_to_replay_window"
	InvThroughputDrops          = "throughput_drops"
	InvStallAndReplay           = "stall_and_replay"
	InvDecodeErrorCounted       = "decode_error_counted"
	InvRecordCommitted          = "record_committed"
	InvPartitionNeverStalls     = "partition_never_stalls"
	InvProducerRetries          = "producer_retries"
	InvConsumerRebalances       = "consumer_rebalances"
)

var knownInvariants = map[string]bool{
	InvConsumerErrorsOrRestarts: true,
	InvLagRisesThenDrains:       true,
	InvLagDrains:                true,
	InvLossZero:                 true,
	InvDuplicatesBounded:        true,
	InvDuplicatesBoundedReplay:  true,
	InvThroughputDrops:          true,
	InvStallAndReplay:           true,
	InvDecodeErrorCounted:       true,
	InvRecordCommitted:          true,
	InvPartitionNeverStalls:     true,
	InvProducerRetries:          true,
	InvConsumerRebalances:       true,
}

var knownActions = map[string]bool{
	ActionDisable:        true,
	ActionEnable:         true,
	ActionLatency:        true,
	ActionBandwidth:      true,
	ActionTimeout:        true,
	ActionRemoveToxic:    true,
	ActionPoison:         true,
	ActionKillController: true,
}

// Load describes the deterministic loadgen run that runs underneath the
// scenario. The fields mirror the Phase 3 loadgen flags so the same generator
// and manifest are reused.
type Load struct {
	Rate       int      `yaml:"rate" json:"rate"`
	Duration   Duration `yaml:"duration" json:"duration"`
	Count      int64    `yaml:"count" json:"count"`
	Seed       int64    `yaml:"seed" json:"seed"`
	Symbols    int      `yaml:"symbols" json:"symbols"`
	Partitions int      `yaml:"partitions" json:"partitions"`
	Batch      int      `yaml:"batch" json:"batch"`
	Warmup     Duration `yaml:"warmup" json:"warmup"`
	Shape      string   `yaml:"shape" json:"shape"`
	StartTime  string   `yaml:"start_time" json:"start_time"`
}

// Deadlines bounds a scenario with generous, explicit time budgets. Load is the
// time allowed for the producer/consumer to finish; Drain is the time allowed
// for lag to reach zero after the fault is healed.
type Deadlines struct {
	Load  Duration `yaml:"load" json:"load"`
	Drain Duration `yaml:"drain" json:"drain"`
}

// Event is one entry in a scenario timeline. At is relative to the start of the
// load window. For is the hold time for self-healing events (disable, latency,
// bandwidth, kill-controller); a matching enable/remove-toxic can also be
// scripted explicitly.
type Event struct {
	At      Duration          `yaml:"at" json:"at"`
	For     Duration          `yaml:"for" json:"for"`
	Action  string            `yaml:"action" json:"action"`
	Proxy   string            `yaml:"proxy" json:"proxy"`
	Name    string            `yaml:"name" json:"name"`
	Stream  string            `yaml:"stream" json:"stream"`
	Latency Duration          `yaml:"latency" json:"latency"`
	Jitter  Duration          `yaml:"jitter" json:"jitter"`
	RateKB  int               `yaml:"rate_kbps" json:"rate_kbps"`
	Count   int               `yaml:"count" json:"count"`
	Params  map[string]string `yaml:"params" json:"params"`
}

// Scenario is a complete, replayable failure-injection description.
type Scenario struct {
	Name        string    `yaml:"name" json:"name"`
	Description string    `yaml:"description" json:"description"`
	Load        Load      `yaml:"load" json:"load"`
	Timeline    []Event   `yaml:"timeline" json:"timeline"`
	Deadlines   Deadlines `yaml:"deadlines" json:"deadlines"`
	Invariants  []string  `yaml:"invariants" json:"invariants"`

	// DuplicatesMaxRatio bounds the replay window: (physical rows - distinct
	// event identities) / physical rows must stay under this ratio. A fault that
	// stalls for a larger share of the run is allowed a larger ratio.
	DuplicatesMaxRatio float64 `yaml:"duplicates_max_ratio" json:"duplicates_max_ratio"`
}

// Parse decodes, defaults, and validates a scenario document. Unknown fields
// are rejected so a typo in a scenario fails loudly instead of being ignored.
func Parse(data []byte) (Scenario, error) {
	var s Scenario
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return Scenario{}, fmt.Errorf("chaos: decode scenario: %w", err)
	}
	if err := s.normalize(); err != nil {
		return Scenario{}, err
	}
	if err := s.Validate(); err != nil {
		return Scenario{}, err
	}
	return s, nil
}

// LoadFile reads and parses one scenario file.
func LoadFile(path string) (Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Scenario{}, fmt.Errorf("chaos: read scenario %s: %w", path, err)
	}
	s, err := Parse(data)
	if err != nil {
		return Scenario{}, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// LoadDir parses every *.yaml scenario in dir, sorted by file name.
func LoadDir(dir string) ([]Scenario, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("chaos: read scenario dir %s: %w", dir, err)
	}
	var out []Scenario
	for _, entry := range entries {
		if entry.IsDir() || strings.ToLower(filepath.Ext(entry.Name())) != ".yaml" {
			continue
		}
		s, err := LoadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	if len(out) == 0 {
		return nil, fmt.Errorf("chaos: no scenarios in %s", dir)
	}
	return out, nil
}

func (s *Scenario) normalize() error {
	if s.Load.Shape == "" {
		s.Load.Shape = string(ShapeSteady)
	}
	if s.Load.Symbols <= 0 {
		s.Load.Symbols = 10
	}
	if s.Load.Partitions <= 0 {
		s.Load.Partitions = 6
	}
	if s.Load.Batch <= 0 {
		s.Load.Batch = 100
	}
	if s.Load.StartTime == "" {
		s.Load.StartTime = "2026-01-01T00:00:00Z"
	}
	if s.Deadlines.Drain <= 0 {
		s.Deadlines.Drain = Duration(3 * time.Minute)
	}
	if s.Deadlines.Load <= 0 {
		base := s.Load.Duration
		if base <= 0 && s.Load.Count > 0 {
			if s.Load.Rate <= 0 {
				return errors.New("chaos: load count requires a positive rate to derive a deadline")
			}
			base = Duration(time.Duration(float64(s.Load.Count) / float64(s.Load.Rate) * float64(time.Second)))
		}
		s.Deadlines.Load = Duration(base.Duration() + 2*time.Minute)
	}
	if s.DuplicatesMaxRatio <= 0 {
		s.DuplicatesMaxRatio = 0.5
	}
	return nil
}

// Validate checks the parts of a scenario that the executor and test depend on.
func (s Scenario) Validate() error {
	if strings.TrimSpace(s.Name) == "" {
		return errors.New("chaos: scenario name is required")
	}
	if s.Load.Rate < 1 {
		return fmt.Errorf("chaos: scenario %q load.rate must be >= 1", s.Name)
	}
	if s.Load.Duration <= 0 && s.Load.Count <= 0 {
		return fmt.Errorf("chaos: scenario %q needs load.duration or load.count", s.Name)
	}
	if s.Load.Duration > 0 && s.Load.Count > 0 {
		return fmt.Errorf("chaos: scenario %q cannot set both load.duration and load.count", s.Name)
	}
	switch Shape(s.Load.Shape) {
	case ShapeSteady, ShapeRamp, ShapeBurst:
	default:
		return fmt.Errorf("chaos: scenario %q has unknown load.shape %q", s.Name, s.Load.Shape)
	}
	if s.Load.Warmup < 0 {
		return fmt.Errorf("chaos: scenario %q load.warmup must be >= 0", s.Name)
	}
	if _, err := time.Parse(time.RFC3339, s.Load.StartTime); err != nil {
		return fmt.Errorf("chaos: scenario %q load.start_time: %w", s.Name, err)
	}
	if s.Deadlines.Load <= 0 || s.Deadlines.Drain <= 0 {
		return fmt.Errorf("chaos: scenario %q deadlines must be positive", s.Name)
	}
	if s.DuplicatesMaxRatio < 0 || s.DuplicatesMaxRatio > 1 {
		return fmt.Errorf("chaos: scenario %q duplicates_max_ratio must be within [0,1]", s.Name)
	}
	if len(s.Timeline) == 0 {
		return fmt.Errorf("chaos: scenario %q has an empty timeline", s.Name)
	}
	seenInvariant := map[string]bool{}
	for _, inv := range s.Invariants {
		if !knownInvariants[inv] {
			return fmt.Errorf("chaos: scenario %q has unknown invariant %q", s.Name, inv)
		}
		if seenInvariant[inv] {
			return fmt.Errorf("chaos: scenario %q repeats invariant %q", s.Name, inv)
		}
		seenInvariant[inv] = true
	}
	for i, event := range s.Timeline {
		if err := event.validate(s.Name, i); err != nil {
			return err
		}
	}
	return nil
}

func (e Event) validate(scenario string, index int) error {
	where := fmt.Sprintf("chaos: scenario %q timeline[%d]", scenario, index)
	if !knownActions[e.Action] {
		return fmt.Errorf("%s has unknown action %q", where, e.Action)
	}
	if e.At < 0 {
		return fmt.Errorf("%s at must be >= 0", where)
	}
	if e.For < 0 {
		return fmt.Errorf("%s for must be >= 0", where)
	}
	switch e.Action {
	case ActionDisable, ActionEnable, ActionLatency, ActionBandwidth, ActionTimeout, ActionRemoveToxic:
		if e.Proxy == "" {
			return fmt.Errorf("%s action %q needs a proxy", where, e.Action)
		}
	case ActionPoison:
		if e.Count < 1 {
			return fmt.Errorf("%s action %q needs count >= 1", where, e.Action)
		}
	case ActionKillController:
		if e.For <= 0 {
			return fmt.Errorf("%s action %q needs a positive for window", where, e.Action)
		}
	}
	switch e.Action {
	case ActionLatency:
		if e.Latency < 0 || e.Jitter < 0 {
			return fmt.Errorf("%s latency and jitter must be >= 0", where)
		}
		if e.For <= 0 {
			return fmt.Errorf("%s latency needs a positive for window", where)
		}
	case ActionBandwidth:
		if e.RateKB <= 0 {
			return fmt.Errorf("%s bandwidth needs rate_kbps > 0", where)
		}
		if e.For <= 0 {
			return fmt.Errorf("%s bandwidth needs a positive for window", where)
		}
	case ActionTimeout:
		if e.For <= 0 {
			return fmt.Errorf("%s timeout needs a positive for window", where)
		}
	}
	return nil
}

// Shape mirrors the loadgen shape names without importing the loadgen package.
type Shape string

// Load shapes.
const (
	ShapeSteady Shape = "steady"
	ShapeRamp   Shape = "ramp"
	ShapeBurst  Shape = "burst"
)

// StepKind is the resolved operation an executor performs at an offset.
type StepKind int

// Resolved step kinds.
const (
	StepDisable StepKind = iota
	StepEnable
	StepAddToxic
	StepRemoveToxic
	StepCustom
)

// Step is one compiled timeline operation with an absolute offset from the
// start of the run.
type Step struct {
	At      time.Duration
	Kind    StepKind
	Proxy   string
	Toxic   *Toxic
	Action  string
	Params  map[string]string
	For     time.Duration
	Count   int
	Comment string
}

// Compile resolves a scenario timeline into an ordered list of steps,
// expanding self-healing "for" windows into explicit restore steps. The output
// is a pure function of the scenario so two runs schedule identically.
func (s Scenario) Compile() ([]Step, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	type ordered struct {
		step Step
		seq  int
	}
	var steps []ordered
	add := func(step Step) {
		steps = append(steps, ordered{step: step, seq: len(steps)})
	}

	for i, event := range s.Timeline {
		at := event.At.Duration()
		restoreAt := at + event.For.Duration()
		switch event.Action {
		case ActionDisable:
			add(Step{At: at, Kind: StepDisable, Proxy: event.Proxy, Comment: "disable " + event.Proxy})
			if event.For > 0 {
				add(Step{At: restoreAt, Kind: StepEnable, Proxy: event.Proxy, Comment: "restore " + event.Proxy})
			}
		case ActionEnable:
			add(Step{At: at, Kind: StepEnable, Proxy: event.Proxy, Comment: "enable " + event.Proxy})
		case ActionLatency:
			toxic := &Toxic{
				Name:   toxicName(event, i),
				Type:   "latency",
				Stream: streamOr(event.Stream),
				Attributes: map[string]any{
					"latency": durationMillis(event.Latency),
					"jitter":  durationMillis(event.Jitter),
				},
			}
			add(Step{At: at, Kind: StepAddToxic, Proxy: event.Proxy, Toxic: toxic, Comment: "latency on " + event.Proxy})
			if event.For > 0 {
				add(Step{At: restoreAt, Kind: StepRemoveToxic, Proxy: event.Proxy, Toxic: &Toxic{Name: toxic.Name, Type: toxic.Type}, Comment: "remove " + toxic.Name})
			}
		case ActionBandwidth:
			toxic := &Toxic{
				Name:   toxicName(event, i),
				Type:   "bandwidth",
				Stream: streamOr(event.Stream),
				Attributes: map[string]any{
					"rate": event.RateKB,
				},
			}
			add(Step{At: at, Kind: StepAddToxic, Proxy: event.Proxy, Toxic: toxic, Comment: "bandwidth on " + event.Proxy})
			if event.For > 0 {
				add(Step{At: restoreAt, Kind: StepRemoveToxic, Proxy: event.Proxy, Toxic: &Toxic{Name: toxic.Name, Type: toxic.Type}, Comment: "remove " + toxic.Name})
			}
		case ActionTimeout:
			toxic := &Toxic{
				Name:   toxicName(event, i),
				Type:   "timeout",
				Stream: streamOr(event.Stream),
				Attributes: map[string]any{
					"timeout": durationMillis(event.For),
				},
			}
			add(Step{At: at, Kind: StepAddToxic, Proxy: event.Proxy, Toxic: toxic, Comment: "timeout on " + event.Proxy})
			if event.For > 0 {
				add(Step{At: restoreAt, Kind: StepRemoveToxic, Proxy: event.Proxy, Toxic: &Toxic{Name: toxic.Name, Type: toxic.Type}, Comment: "remove " + toxic.Name})
			}
		case ActionRemoveToxic:
			name := event.Name
			if name == "" {
				name = toxicName(event, i)
			}
			add(Step{At: at, Kind: StepRemoveToxic, Proxy: event.Proxy, Toxic: &Toxic{Name: name}, Comment: "remove " + name})
		case ActionPoison, ActionKillController:
			params := map[string]string{}
			for k, v := range event.Params {
				params[k] = v
			}
			if event.Count > 0 {
				params["count"] = fmt.Sprintf("%d", event.Count)
			}
			if event.For > 0 {
				params["for"] = event.For.String()
			}
			add(Step{
				At:     at,
				Kind:   StepCustom,
				Action: event.Action,
				Params: params,
				For:    event.For.Duration(),
				Count:  event.Count,
			})
		}
	}

	sort.SliceStable(steps, func(i, j int) bool {
		if steps[i].step.At != steps[j].step.At {
			return steps[i].step.At < steps[j].step.At
		}
		return steps[i].seq < steps[j].seq
	})
	out := make([]Step, len(steps))
	for i := range steps {
		out[i] = steps[i].step
	}
	return out, nil
}

// PoisonCount returns the number of invalid records the scenario asks for.
func (s Scenario) PoisonCount() int {
	count := 0
	for _, event := range s.Timeline {
		if event.Action == ActionPoison {
			count += event.Count
		}
	}
	return count
}

func toxicName(event Event, index int) string {
	if event.Name != "" {
		return event.Name
	}
	return fmt.Sprintf("%s_%s_%d", event.Action, event.Proxy, index)
}

func streamOr(stream string) string {
	if stream == "" {
		return "downstream"
	}
	return stream
}

func durationMillis(d Duration) int {
	return int(time.Duration(d) / time.Millisecond)
}
