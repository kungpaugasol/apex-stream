package loadgen

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestBuildSeriesSortsBySecond(t *testing.T) {
	series := BuildSeries(map[int64]int64{30: 3, 10: 1, 20: 2})
	want := []int64{10, 20, 30}
	if len(series) != len(want) {
		t.Fatalf("series length = %d, want %d", len(series), len(want))
	}
	for i, point := range series {
		if point.T != want[i] {
			t.Errorf("series[%d].t = %d, want %d", i, point.T, want[i])
		}
		if point.Recs != int64(i+1) {
			t.Errorf("series[%d].recs = %d, want %d", i, point.Recs, i+1)
		}
	}
}

func TestWriteManifestRoundTripsSchema(t *testing.T) {
	dir := t.TempDir()
	in := Manifest{
		Seed:    99,
		GitSHA:  "abc123",
		Runtime: Runtime{Go: "go1", OS: "linux/amd64", CPU: "8 vCPU", MemBytes: 1024},
		ImageDigests: map[string]string{
			"loadgen": "sha256:deadbeef",
		},
		ComposeHash:  "compose",
		ScenarioHash: "scenario",
		Counts:       Counts{Produced: 10, Sent: 9, Failed: 1},
		ThroughputSeries: []ThroughputPoint{
			{T: 100, Recs: 4},
			{T: 101, Recs: 5},
		},
		Prom:           Prom{P50: 0.1, P95: 0.2, P99: 0.3},
		LagPeak:        7,
		Reconciliation: Reconciliation{Produced: 10, ClickhouseUniq: 10},
		DuplicateRate:  0.01,
	}
	if err := WriteManifest(dir, in); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var out Manifest
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if out.Seed != in.Seed || out.GitSHA != in.GitSHA {
		t.Errorf("identity mismatch: %+v", out)
	}
	if out.Counts != in.Counts || out.Reconciliation != in.Reconciliation {
		t.Errorf("counts/reconciliation mismatch: %+v", out)
	}
	if out.ImageDigests["loadgen"] != "sha256:deadbeef" {
		t.Errorf("image digest missing: %+v", out.ImageDigests)
	}
}

func TestWriteSlipsEmitsOneLinePerRecord(t *testing.T) {
	dir := t.TempDir()
	slips := []Slip{
		{Seq: 1, DelayNS: 5},
		{Seq: 2, DelayNS: -3},
	}
	if err := WriteSlips(dir, slips); err != nil {
		t.Fatalf("WriteSlips: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "schedule.jsonl"))
	if err != nil {
		t.Fatalf("read schedule: %v", err)
	}
	lines := 0
	for _, b := range data {
		if b == '\n' {
			lines++
		}
	}
	if lines != len(slips) {
		t.Fatalf("schedule lines = %d, want %d", lines, len(slips))
	}
}
