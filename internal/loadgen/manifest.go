package loadgen

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
)

// Runtime describes the host that produced a run.
type Runtime struct {
	Go       string `json:"go"`
	OS       string `json:"os"`
	CPU      string `json:"cpu"`
	MemBytes int64  `json:"mem_bytes"`
}

// Counts is the record accounting for a run.
type Counts struct {
	Produced int64 `json:"produced"`
	Sent     int64 `json:"sent"`
	Failed   int64 `json:"failed"`
}

// ThroughputPoint is one wall-clock second of sent records.
type ThroughputPoint struct {
	T    int64 `json:"t"`
	Recs int64 `json:"recs"`
}

// Prom holds end-to-end latency percentiles in seconds, filled after the run.
type Prom struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

// Reconciliation compares loadgen's produced count with ClickHouse identities.
type Reconciliation struct {
	Produced       int64 `json:"produced"`
	ClickhouseUniq int64 `json:"clickhouse_uniq"`
	Delta          int64 `json:"delta"`
}

// Manifest is the schema written to <output>/manifest.json. Loadgen fills the
// run-intrinsic fields; the bench harness fills Prom, LagPeak, Reconciliation,
// and DuplicateRate after querying Prometheus and ClickHouse.
type Manifest struct {
	Seed             int64             `json:"seed"`
	GitSHA           string            `json:"git_sha"`
	Runtime          Runtime           `json:"runtime"`
	ImageDigests     map[string]string `json:"image_digests"`
	ComposeHash      string            `json:"compose_hash"`
	ScenarioHash     string            `json:"scenario_hash"`
	Counts           Counts            `json:"counts"`
	ThroughputSeries []ThroughputPoint `json:"throughput_series"`
	Prom             Prom              `json:"prom"`
	LagPeak          float64           `json:"lag_peak"`
	Reconciliation   Reconciliation    `json:"reconciliation"`
	DuplicateRate    float64           `json:"duplicate_rate"`
}

// CurrentRuntime reports the Go version, OS, CPU, and host memory.
func CurrentRuntime() Runtime {
	return Runtime{
		Go:       runtime.Version(),
		OS:       runtime.GOOS + "/" + runtime.GOARCH,
		CPU:      strconv.Itoa(runtime.NumCPU()) + " vCPU",
		MemBytes: hostMemoryBytes(),
	}
}

// hostMemoryBytes reads MemTotal from /proc/meminfo and falls back to 0 when
// the file is unavailable (for example on non-Linux hosts).
func hostMemoryBytes() int64 {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "MemTotal:" {
			kb, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil {
				return 0
			}
			return kb * 1024
		}
	}
	return 0
}

// GitSHA returns the VCS revision embedded at build time, or "unknown".
func GitSHA() string {
	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" && setting.Value != "" {
				return setting.Value
			}
		}
	}
	return "unknown"
}

// BuildSeries turns a second->count map into a stable, sorted series.
func BuildSeries(series map[int64]int64) []ThroughputPoint {
	points := make([]ThroughputPoint, 0, len(series))
	for t, recs := range series {
		points = append(points, ThroughputPoint{T: t, Recs: recs})
	}
	sort.Slice(points, func(i, j int) bool { return points[i].T < points[j].T })
	return points
}

// WriteManifest writes dir/manifest.json.
func WriteManifest(dir string, m Manifest) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("loadgen: create output dir: %w", err)
	}
	return writeJSON(filepath.Join(dir, "manifest.json"), m)
}

// WriteSlips writes dir/schedule.jsonl with one intended-vs-actual slip per
// record.
func WriteSlips(dir string, slips []Slip) error {
	recorder, err := NewSlipRecorder(dir)
	if err != nil {
		return err
	}
	for i := range slips {
		if err := recorder.Record(slips[i]); err != nil {
			_ = recorder.Close()
			return err
		}
	}
	return recorder.Close()
}

// SlipRecorder streams slips to dir/schedule.jsonl without holding them in
// memory.
type SlipRecorder struct {
	f   *os.File
	bw  *bufio.Writer
	enc *json.Encoder
}

// NewSlipRecorder creates dir/schedule.jsonl for streaming slips.
func NewSlipRecorder(dir string) (*SlipRecorder, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("loadgen: create output dir: %w", err)
	}
	path := filepath.Join(dir, "schedule.jsonl")
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("loadgen: create schedule.jsonl: %w", err)
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	return &SlipRecorder{f: f, bw: bw, enc: json.NewEncoder(bw)}, nil
}

// Record appends one slip line.
func (r *SlipRecorder) Record(slip Slip) error {
	if err := r.enc.Encode(slip); err != nil {
		return fmt.Errorf("loadgen: encode slip: %w", err)
	}
	return nil
}

// Close flushes and closes the recorder.
func (r *SlipRecorder) Close() error {
	flushErr := r.bw.Flush()
	closeErr := r.f.Close()
	if flushErr != nil {
		return fmt.Errorf("loadgen: flush schedule.jsonl: %w", flushErr)
	}
	if closeErr != nil {
		return fmt.Errorf("loadgen: close schedule.jsonl: %w", closeErr)
	}
	return nil
}

// WriteScenario writes dir/scenario.json with the resolved run flags.
func WriteScenario(dir string, scenario any) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("loadgen: create output dir: %w", err)
	}
	return writeJSON(filepath.Join(dir, "scenario.json"), scenario)
}

func writeJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("loadgen: marshal %s: %w", filepath.Base(path), err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("loadgen: write %s: %w", filepath.Base(path), err)
	}
	return nil
}
