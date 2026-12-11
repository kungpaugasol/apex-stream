package chaos

import (
	"path/filepath"
	"testing"
	"time"
)

const scenarioDir = "../../deploy/chaos/timelines"

func TestLoadScenarios(t *testing.T) {
	scenarios, err := LoadDir(scenarioDir)
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	want := map[string]bool{
		"broker-failover": false,
		"clickhouse-down": false,
		"clickhouse-slow": false,
		"poison":          false,
		"redis-down":      false,
	}
	if len(scenarios) != len(want) {
		t.Fatalf("loaded %d scenarios, want %d", len(scenarios), len(want))
	}
	for _, scenario := range scenarios {
		if _, ok := want[scenario.Name]; !ok {
			t.Errorf("unexpected scenario %q", scenario.Name)
			continue
		}
		want[scenario.Name] = true
		steps, err := scenario.Compile()
		if err != nil {
			t.Errorf("%s: Compile: %v", scenario.Name, err)
			continue
		}
		if len(steps) == 0 {
			t.Errorf("%s: no steps", scenario.Name)
		}
		for i := 1; i < len(steps); i++ {
			if steps[i].At < steps[i-1].At {
				t.Errorf("%s: steps not sorted at %d: %s before %s", scenario.Name, i, steps[i].At, steps[i-1].At)
			}
		}
	}
	for name, seen := range want {
		if !seen {
			t.Errorf("scenario %q was not loaded", name)
		}
	}
}

func TestRedisDownCompile(t *testing.T) {
	scenario, err := LoadFile(filepath.Join(scenarioDir, "redis-down.yaml"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	steps, err := scenario.Compile()
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(steps) != 2 {
		t.Fatalf("steps = %d, want 2 (disable + auto restore)", len(steps))
	}
	if steps[0].Kind != StepDisable || steps[0].Proxy != "redis" || steps[0].At != 15*time.Second {
		t.Fatalf("first step = %+v, want disable redis at 15s", steps[0])
	}
	if steps[1].Kind != StepEnable || steps[1].Proxy != "redis" || steps[1].At != 45*time.Second {
		t.Fatalf("second step = %+v, want enable redis at 45s", steps[1])
	}
}

func TestToxicCompile(t *testing.T) {
	scenario, err := LoadFile(filepath.Join(scenarioDir, "clickhouse-slow.yaml"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	steps, err := scenario.Compile()
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(steps) != 4 {
		t.Fatalf("steps = %d, want 4", len(steps))
	}
	latency := steps[0]
	if latency.Kind != StepAddToxic || latency.Toxic.Type != "latency" {
		t.Fatalf("first step = %+v, want add latency", latency)
	}
	if got := latency.Toxic.Attributes["latency"]; got != 200 {
		t.Errorf("latency = %v, want 200ms", got)
	}
	bandwidth := steps[1]
	if bandwidth.Kind != StepAddToxic || bandwidth.Toxic.Type != "bandwidth" {
		t.Fatalf("second step = %+v, want add bandwidth", bandwidth)
	}
	if got := bandwidth.Toxic.Attributes["rate"]; got != 1000 {
		t.Errorf("bandwidth rate = %v, want 1000 KB/s", got)
	}
	if steps[2].Kind != StepRemoveToxic || steps[2].At != 35*time.Second {
		t.Errorf("third step = %+v, want remove toxic at 35s", steps[2])
	}
	if steps[3].Kind != StepRemoveToxic || steps[3].At != 35*time.Second {
		t.Errorf("fourth step = %+v, want remove toxic at 35s", steps[3])
	}
	if steps[0].Toxic.Name == steps[1].Toxic.Name {
		t.Errorf("toxic names collide: %q", steps[0].Toxic.Name)
	}
}

func TestPoisonCount(t *testing.T) {
	scenario, err := LoadFile(filepath.Join(scenarioDir, "poison.yaml"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if got := scenario.PoisonCount(); got != 3 {
		t.Errorf("PoisonCount = %d, want 3", got)
	}
	steps, err := scenario.Compile()
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(steps) != 1 || steps[0].Kind != StepCustom || steps[0].Action != ActionPoison {
		t.Fatalf("steps = %+v, want one custom poison step", steps)
	}
	if steps[0].Params["count"] != "3" {
		t.Errorf("poison count param = %q, want 3", steps[0].Params["count"])
	}
}

func TestValidateRejectsBadScenarios(t *testing.T) {
	valid := `
name: example
load:
  rate: 10
  duration: 10s
timeline:
  - at: 1s
    action: disable
    proxy: redis
    for: 1s
invariants:
  - loss_zero
`
	if _, err := Parse([]byte(valid)); err != nil {
		t.Fatalf("valid scenario rejected: %v", err)
	}

	cases := map[string]string{
		"unknown field": `
name: example
load:
  rate: 10
  duration: 10s
timeline: [{at: 1s, action: disable, proxy: redis, for: 1s}]
invariants: [loss_zero]
surprise: true
`,
		"unknown action": `
name: example
load: {rate: 10, duration: 10s}
timeline: [{at: 1s, action: explode, proxy: redis}]
invariants: [loss_zero]
`,
		"missing proxy": `
name: example
load: {rate: 10, duration: 10s}
timeline: [{at: 1s, action: disable}]
invariants: [loss_zero]
`,
		"unknown invariant": `
name: example
load: {rate: 10, duration: 10s}
timeline: [{at: 1s, action: disable, proxy: redis, for: 1s}]
invariants: [everything_is_fine]
`,
		"bad duration": `
name: example
load: {rate: 10, duration: forever}
timeline: [{at: 1s, action: disable, proxy: redis, for: 1s}]
invariants: [loss_zero]
`,
		"latency without hold": `
name: example
load: {rate: 10, duration: 10s}
timeline: [{at: 1s, action: latency, proxy: clickhouse, latency: 10ms}]
invariants: [loss_zero]
`,
		"empty timeline": `
name: example
load: {rate: 10, duration: 10s}
timeline: []
invariants: [loss_zero]
`,
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse([]byte(doc)); err == nil {
				t.Fatal("expected a validation error")
			}
		})
	}
}

func TestDurationDecoding(t *testing.T) {
	scenario, err := Parse([]byte(`
name: example
load: {rate: 10, duration: 1m30s, warmup: 0}
timeline: [{at: 1500ms, action: disable, proxy: redis, for: 2s}]
invariants: [loss_zero]
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := scenario.Load.Duration.Duration(); got != 90*time.Second {
		t.Errorf("load.duration = %s, want 1m30s", got)
	}
	if got := scenario.Timeline[0].At.Duration(); got != 1500*time.Millisecond {
		t.Errorf("timeline[0].at = %s, want 1.5s", got)
	}
	if got := scenario.Deadlines.Load.Duration(); got != 3*time.Minute+30*time.Second {
		t.Errorf("default load deadline = %s, want 3m30s", got)
	}
}
