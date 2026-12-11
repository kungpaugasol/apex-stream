package chaos

import (
	"fmt"
	"time"
)

// Observations is the reconciled, scenario-independent result of one failure
// run. It is the input to EvaluateInvariants and is written verbatim to
// result.json.
type Observations struct {
	Scenario          string   `json:"scenario"`
	Topology          string   `json:"topology"`
	Passed            bool     `json:"passed"`
	Failures          []string `json:"failures,omitempty"`
	StartEpoch        int64    `json:"start_epoch"`
	EndEpoch          int64    `json:"end_epoch"`
	Produced          int64    `json:"produced"`
	KafkaRecords      int64    `json:"kafka_records"`
	ValidKafkaRecords int64    `json:"valid_kafka_records"`
	ClickHouseRows    int64    `json:"clickhouse_rows"`
	ClickHouseExact   int64    `json:"clickhouse_exact"`
	PoisonRecords     int      `json:"poison_records"`
	Loss              int64    `json:"loss"`
	Duplicates        int64    `json:"duplicates"`
	DuplicateRatio    float64  `json:"duplicate_ratio"`
	PeakLag           float64  `json:"peak_lag_records"`
	FinalLag          float64  `json:"final_lag_records"`
	DecodeErrors      float64  `json:"decode_errors"`
	WriteErrors       float64  `json:"write_errors"`
	UnderReplicated   float64  `json:"under_replicated_partitions"`
	WriteP99Seconds   float64  `json:"clickhouse_write_p99_seconds"`
	ConsumerRestarts  int      `json:"consumer_restarts"`
	IngestRestarts    int      `json:"ingest_restarts"`
	LagDrained        bool     `json:"lag_drained"`
	ExpectedReplayMax int64    `json:"expected_replay_max"`
}

// EvaluateInvariants turns a scenario's declared invariants into concrete
// checks. The reconciliation gate is always enforced: any loss or a lag that
// misses the drain deadline fails the run regardless of which invariants are
// listed. Poison records are already excluded from Loss by the caller.
func EvaluateInvariants(scenario Scenario, obs Observations) []string {
	var failures []string
	add := func(format string, args ...any) {
		failures = append(failures, fmt.Sprintf(format, args...))
	}

	if obs.Loss != 0 {
		add("gate: loss=%d (valid kafka %d - clickhouse exact %d)", obs.Loss, obs.ValidKafkaRecords, obs.ClickHouseExact)
	}
	if !obs.LagDrained {
		add("gate: lag did not drain by the deadline (final=%.0f)", obs.FinalLag)
	}

	for _, invariant := range scenario.Invariants {
		switch invariant {
		case InvLossZero:
			if obs.Loss != 0 {
				add("loss_zero: loss=%d", obs.Loss)
			}
		case InvLagDrains:
			if !obs.LagDrained {
				add("lag_drains: final lag=%.0f", obs.FinalLag)
			}
		case InvLagRisesThenDrains:
			if obs.PeakLag <= 0 {
				add("lag_rises_then_drains: peak lag=%.0f did not rise", obs.PeakLag)
			}
		case InvConsumerErrorsOrRestarts:
			if obs.WriteErrors <= 0 && obs.ConsumerRestarts <= 0 {
				add("consumer_errors_or_restarts: no write errors or consumer restarts observed")
			}
		case InvThroughputDrops:
			if obs.PeakLag <= 0 {
				add("throughput_drops: no backlog built during the slow window")
			}
			if obs.WriteP99Seconds <= 0.1 {
				add("throughput_drops: clickhouse write p99=%.3fs, want >0.1s", obs.WriteP99Seconds)
			}
		case InvStallAndReplay:
			if obs.PeakLag <= 0 {
				add("stall_and_replay: no backlog observed")
			}
			if obs.WriteErrors <= 0 && obs.ConsumerRestarts <= 0 {
				add("stall_and_replay: no write failure or consumer restart observed")
			}
		case InvDuplicatesBounded, InvDuplicatesBoundedReplay:
			if obs.DuplicateRatio > scenario.DuplicatesMaxRatio {
				add("%s: duplicate ratio %.4f exceeds %.4f", invariant, obs.DuplicateRatio, scenario.DuplicatesMaxRatio)
			}
			if invariant == InvDuplicatesBoundedReplay && obs.ExpectedReplayMax > 0 && obs.Duplicates > obs.ExpectedReplayMax {
				add("duplicates_bounded_to_replay_window: %d duplicate rows exceed replay bound %d", obs.Duplicates, obs.ExpectedReplayMax)
			}
		case InvDecodeErrorCounted:
			if obs.DecodeErrors < float64(obs.PoisonRecords) {
				add("decode_error_counted: %.0f decode errors, want >= %d", obs.DecodeErrors, obs.PoisonRecords)
			}
		case InvRecordCommitted:
			if !obs.LagDrained {
				add("record_committed: lag did not drain, poison offset may be uncommitted")
			}
		case InvPartitionNeverStalls:
			if !obs.LagDrained {
				add("partition_never_stalls: partition did not return to zero lag")
			}
			if obs.Loss != 0 {
				add("partition_never_stalls: valid records were lost")
			}
		case InvProducerRetries:
			if obs.UnderReplicated <= 0 && obs.PeakLag <= 0 {
				add("producer_retries: no under-replication or lag window observed")
			}
			if obs.Loss != 0 {
				add("producer_retries: a broker kill lost records")
			}
		case InvConsumerRebalances:
			if obs.PeakLag <= 0 && obs.ConsumerRestarts <= 0 {
				add("consumer_rebalances: no lag spike or consumer restart observed")
			}
		default:
			add("unknown invariant %q", invariant)
		}
	}
	return failures
}

// ExpectedReplayMax bounds the duplicate rows a fault is allowed to create. A
// disable window at the offered rate, with a small allowance for batch replay
// and a consumer restart, is the honest upper bound for one outage.
func (s Scenario) ExpectedReplayMax() int64 {
	var down time.Duration
	for _, event := range s.Timeline {
		switch event.Action {
		case ActionDisable, ActionLatency, ActionBandwidth:
			down += event.For.Duration()
		}
	}
	if down <= 0 {
		return 0
	}
	replay := int64(down.Seconds() * float64(s.Load.Rate))
	allowance := int64(s.Load.Rate * 5)
	return 2*replay + allowance
}
