package chaos

import (
	"strings"
	"testing"
)

func healthyObservation(scenario Scenario) Observations {
	poison := scenario.PoisonCount()
	return Observations{
		Scenario:          scenario.Name,
		Passed:            true,
		Produced:          100,
		KafkaRecords:      100 + int64(poison),
		ValidKafkaRecords: 100,
		ClickHouseRows:    100,
		ClickHouseExact:   100,
		PoisonRecords:     poison,
		Loss:              0,
		PeakLag:           1000,
		FinalLag:          0,
		DecodeErrors:      float64(poison),
		WriteErrors:       1,
		UnderReplicated:   1,
		WriteP99Seconds:   0.2,
		ConsumerRestarts:  1,
		LagDrained:        true,
		ExpectedReplayMax: scenario.ExpectedReplayMax(),
	}
}

func TestEvaluateInvariantsHealthyScenariosPass(t *testing.T) {
	scenarios, err := LoadDir(scenarioDir)
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	for _, scenario := range scenarios {
		t.Run(scenario.Name, func(t *testing.T) {
			failures := EvaluateInvariants(scenario, healthyObservation(scenario))
			if len(failures) != 0 {
				t.Fatalf("healthy run failed invariants: %v", failures)
			}
		})
	}
}

func TestEvaluateInvariantsGateIsAlwaysEnforced(t *testing.T) {
	scenarios, err := LoadDir(scenarioDir)
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	scenario := scenarios[0]

	lost := healthyObservation(scenario)
	lost.Loss = 1
	if failures := EvaluateInvariants(scenario, lost); !contains(failures, "gate: loss") {
		t.Fatalf("loss gate missing: %v", failures)
	}

	stalled := healthyObservation(scenario)
	stalled.LagDrained = false
	stalled.FinalLag = 25
	if failures := EvaluateInvariants(scenario, stalled); !contains(failures, "gate: lag") {
		t.Fatalf("lag gate missing: %v", failures)
	}
}

func TestEvaluateInvariantsScenarioSpecific(t *testing.T) {
	scenarios, err := LoadDir(scenarioDir)
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	byName := map[string]Scenario{}
	for _, scenario := range scenarios {
		byName[scenario.Name] = scenario
	}

	duplicates := healthyObservation(byName["redis-down"])
	duplicates.Duplicates = 90
	duplicates.DuplicateRatio = 0.9
	if failures := EvaluateInvariants(byName["redis-down"], duplicates); !contains(failures, "duplicate ratio") {
		t.Fatalf("duplicate bound missing: %v", failures)
	}

	decode := healthyObservation(byName["poison"])
	decode.DecodeErrors = 0
	if failures := EvaluateInvariants(byName["poison"], decode); !contains(failures, "decode_error_counted") {
		t.Fatalf("decode error check missing: %v", failures)
	}

	slow := healthyObservation(byName["clickhouse-slow"])
	slow.WriteP99Seconds = 0.01
	if failures := EvaluateInvariants(byName["clickhouse-slow"], slow); !contains(failures, "throughput_drops") {
		t.Fatalf("throughput drop check missing: %v", failures)
	}

	broker := healthyObservation(byName["broker-failover"])
	broker.UnderReplicated = 0
	broker.PeakLag = 0
	if failures := EvaluateInvariants(byName["broker-failover"], broker); !contains(failures, "producer_retries") {
		t.Fatalf("producer retry check missing: %v", failures)
	}
}

func TestExpectedReplayMax(t *testing.T) {
	scenario, err := LoadFile(scenarioDir + "/redis-down.yaml")
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	// 30s at 500 records/s, doubled for a restart plus a 5s allowance.
	want := int64(2*30*500 + 5*500)
	if got := scenario.ExpectedReplayMax(); got != want {
		t.Errorf("ExpectedReplayMax = %d, want %d", got, want)
	}
}

func contains(list []string, substr string) bool {
	for _, item := range list {
		if strings.Contains(item, substr) {
			return true
		}
	}
	return false
}
