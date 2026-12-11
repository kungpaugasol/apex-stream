package loadgen

import (
	"bytes"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"
)

func mustSchedule(t *testing.T, cfg ScheduleConfig) *Schedule {
	t.Helper()
	sched, err := NewSchedule(cfg)
	if err != nil {
		t.Fatalf("NewSchedule: %v", err)
	}
	return sched
}

func mustGenerator(t *testing.T, cfg GeneratorConfig) *Generator {
	t.Helper()
	gen, err := NewGenerator(cfg)
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}
	return gen
}

func renderStream(t *testing.T, gcfg GeneratorConfig, scfg ScheduleConfig) []byte {
	t.Helper()
	gen := mustGenerator(t, gcfg)
	sched := mustSchedule(t, scfg)

	var buf bytes.Buffer
	for i := int64(0); i < sched.Total(); i++ {
		if _, err := protodelim.MarshalTo(&buf, gen.Next(sched.IntendedAt(i))); err != nil {
			t.Fatalf("marshal record %d: %v", i, err)
		}
	}
	return buf.Bytes()
}

func TestGeneratorIsByteIdenticalForSameFlags(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	gcfg := GeneratorConfig{Seed: 42, SymbolCount: 5, Partitions: 3}
	scfg := ScheduleConfig{Start: start, Rate: 100, Shape: ShapeSteady, Count: 500}

	first := renderStream(t, gcfg, scfg)
	second := renderStream(t, gcfg, scfg)

	if !bytes.Equal(first, second) {
		t.Fatal("same seed+flags produced different record streams")
	}
	if len(first) == 0 {
		t.Fatal("expected a non-empty record stream")
	}
}

func TestGeneratorChangesWithSeedAndStart(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	base := renderStream(t,
		GeneratorConfig{Seed: 1, SymbolCount: 4, Partitions: 2},
		ScheduleConfig{Start: start, Rate: 100, Shape: ShapeSteady, Count: 50},
	)

	differentSeed := renderStream(t,
		GeneratorConfig{Seed: 2, SymbolCount: 4, Partitions: 2},
		ScheduleConfig{Start: start, Rate: 100, Shape: ShapeSteady, Count: 50},
	)
	if bytes.Equal(base, differentSeed) {
		t.Error("different seed produced the same stream")
	}

	differentStart := renderStream(t,
		GeneratorConfig{Seed: 1, SymbolCount: 4, Partitions: 2},
		ScheduleConfig{Start: start.Add(time.Second), Rate: 100, Shape: ShapeSteady, Count: 50},
	)
	if bytes.Equal(base, differentStart) {
		t.Error("different start_time produced the same stream")
	}
}

func TestGeneratorSequenceAndIdentity(t *testing.T) {
	gen := mustGenerator(t, GeneratorConfig{Seed: 7, SymbolCount: 3, Partitions: 1})
	runID := gen.RunID()
	if runID == "" {
		t.Fatal("expected a derived run id")
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for want := uint64(1); want <= 5; want++ {
		trade := gen.Next(at)
		if trade.GetSeq() != want {
			t.Errorf("seq = %d, want %d", trade.GetSeq(), want)
		}
		if trade.GetRunId() != runID {
			t.Errorf("run id = %q, want %q", trade.GetRunId(), runID)
		}
		if got := trade.GetTimestamp().AsTime(); !got.Equal(at) {
			t.Errorf("timestamp = %s, want %s", got, at)
		}
	}
}
