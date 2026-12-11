// Command benchcmp compares two loadgen manifest.json files.
//
// Usage:
//
//	benchcmp <a/manifest.json> <b/manifest.json>
//
// Each argument may be a manifest path or a run directory containing one.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"text/tabwriter"
)

type manifest struct {
	Counts           counts            `json:"counts"`
	ThroughputSeries []throughputPoint `json:"throughput_series"`
	Prom             prom              `json:"prom"`
	LagPeak          float64           `json:"lag_peak"`
	DuplicateRate    float64           `json:"duplicate_rate"`
}

type counts struct {
	Produced int64 `json:"produced"`
	Sent     int64 `json:"sent"`
	Failed   int64 `json:"failed"`
}

type throughputPoint struct {
	T    int64 `json:"t"`
	Recs int64 `json:"recs"`
}

type prom struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
}

// row is one comparison line. Delta is B - A.
type row struct {
	Label string
	A     float64
	B     float64
	Unit  string
}

func main() {
	asJSON := flag.Bool("json", false, "emit machine-readable JSON instead of a table")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "usage: benchcmp [-json] <a> <b>\n")
	}
	flag.Parse()
	if flag.NArg() != 2 {
		flag.Usage()
		os.Exit(2)
	}

	a, aPath, err := load(flag.Arg(0))
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchcmp:", err)
		os.Exit(1)
	}
	b, bPath, err := load(flag.Arg(1))
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchcmp:", err)
		os.Exit(1)
	}

	rows := []row{
		{Label: "throughput", A: throughput(a), B: throughput(b), Unit: "rec/s"},
		{Label: "p99", A: a.Prom.P99, B: b.Prom.P99, Unit: "s"},
		{Label: "lag", A: a.LagPeak, B: b.LagPeak, Unit: "records"},
		{Label: "duplicates", A: a.DuplicateRate, B: b.DuplicateRate, Unit: "ratio"},
	}

	if *asJSON {
		payload := map[string]any{
			"a":    aPath,
			"b":    bPath,
			"rows": rows,
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(payload); err != nil {
			fmt.Fprintln(os.Stderr, "benchcmp:", err)
			os.Exit(1)
		}
		return
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintf(tw, "metric\t%s\t%s\tdelta\n", displayName(aPath), displayName(bPath))
	for _, r := range rows {
		fmt.Fprintf(tw, "%s (%s)\t%.3f\t%.3f\t%+.3f\n", r.Label, r.Unit, r.A, r.B, r.B-r.A)
	}
	if err := tw.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, "benchcmp:", err)
		os.Exit(1)
	}
}

// throughput derives records/second from the per-second series span.
func throughput(m manifest) float64 {
	if len(m.ThroughputSeries) == 0 {
		return 0
	}
	var total int64
	first := m.ThroughputSeries[0].T
	last := first
	for _, p := range m.ThroughputSeries {
		total += p.Recs
		if p.T < first {
			first = p.T
		}
		if p.T > last {
			last = p.T
		}
	}
	span := last - first + 1
	if span < 1 {
		span = 1
	}
	return float64(total) / float64(span)
}

// displayName prefers the run directory name over the repeated file base.
func displayName(path string) string {
	if filepath.Base(path) == "manifest.json" {
		return filepath.Base(filepath.Dir(path))
	}
	return filepath.Base(path)
}

func load(target string) (manifest, string, error) {
	path := target
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		path = filepath.Join(path, "manifest.json")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return manifest{}, "", fmt.Errorf("read %s: %w", path, err)
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return manifest{}, "", fmt.Errorf("parse %s: %w", path, err)
	}
	return m, path, nil
}
