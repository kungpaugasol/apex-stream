// Command loadgen is a deterministic market-data feed generator for the bench
// profile. It listens on a TCP port and writes length-delimited
// marketdata.v1.Trade protobuf messages, exactly the framing the ingest worker
// reads from a network feed.
//
// The record stream is a pure function of the seed, start_time, and flags: the
// same inputs produce byte-identical trades in the same order on every run. Pacing
// is open-loop against absolute deadlines, and the intended-vs-actual slip for
// every record is written to <output>/schedule.jsonl. A manifest.json captures
// the run identity and accounting for comparison.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/loadgen"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/encoding/protodelim"
)

// options is the resolved, validated run configuration.
type options struct {
	Listen       string
	HealthAddr   string
	Output       string
	Seed         int64
	Rate         int
	Duration     time.Duration
	Count        int64
	Symbols      []string
	SymbolCount  int
	Partitions   int
	Batch        int
	Warmup       time.Duration
	Shape        loadgen.Shape
	StartTime    time.Time
	GitSHA       string
	ImageDigests map[string]string
	ComposeHash  string
	ScenarioHash string
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	opts, err := parseOptions(args)
	if err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	gen, err := loadgen.NewGenerator(loadgen.GeneratorConfig{
		Seed:        opts.Seed,
		Symbols:     opts.Symbols,
		SymbolCount: opts.SymbolCount,
		Partitions:  opts.Partitions,
	})
	if err != nil {
		return err
	}

	sched, err := loadgen.NewSchedule(loadgen.ScheduleConfig{
		Start:    opts.StartTime,
		Rate:     opts.Rate,
		Shape:    opts.Shape,
		Count:    opts.Count,
		Duration: opts.Duration,
		Warmup:   opts.Warmup,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := net.Listen("tcp", opts.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", opts.Listen, err)
	}

	conns := make(chan net.Conn, 1)
	writer := &feedWriter{conns: conns, batch: opts.Batch}

	var produced, sent atomic.Int64
	sink := func(ctx context.Context, trade *marketdatav1.Trade) error {
		produced.Add(1)
		if err := writer.write(ctx, trade); err != nil {
			return err
		}
		sent.Add(1)
		return nil
	}

	health := &http.Server{
		Addr:              opts.HealthAddr,
		Handler:           healthHandler(&produced, &sent),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := health.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("health server", "err", err)
		}
	}()

	go acceptLoop(ctx, listener, conns)

	flushStop := make(chan struct{})
	flushExited := make(chan struct{})
	go func() {
		defer close(flushExited)
		flushLoop(ctx, writer, flushStop)
	}()

	logger.Info("loadgen ready",
		"listen", opts.Listen,
		"health", opts.HealthAddr,
		"rate", opts.Rate,
		"count", sched.MeasuredCount(),
		"duration", opts.Duration.String(),
		"shape", string(opts.Shape),
		"warmup", opts.Warmup.String(),
		"symbols", len(opts.Symbols),
		"partitions", opts.Partitions,
		"seed", opts.Seed,
		"start_time", opts.StartTime.Format(time.RFC3339Nano),
	)

	scheduler := loadgen.NewScheduler(sched, gen)
	var recorder *loadgen.SlipRecorder
	var slipErr error
	if opts.Output != "" {
		recorder, err = loadgen.NewSlipRecorder(opts.Output)
		if err != nil {
			return err
		}
		scheduler.OnSlip(func(slip loadgen.Slip) {
			if slipErr == nil {
				slipErr = recorder.Record(slip)
			}
		})
	}

	stats, runErr := scheduler.Run(ctx, sink)

	if recorder != nil {
		if closeErr := recorder.Close(); closeErr != nil && slipErr == nil {
			slipErr = closeErr
		}
	}

	close(flushStop)
	_ = writer.flush()
	writer.close()
	_ = listener.Close()
	<-flushExited

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = health.Shutdown(shutdownCtx)

	elapsed := 0.0
	if !stats.StartedAt.IsZero() && !stats.FinishedAt.IsZero() {
		elapsed = stats.FinishedAt.Sub(stats.StartedAt).Seconds()
	}
	achieved := 0.0
	if elapsed > 0 {
		achieved = float64(stats.Sent) / elapsed
	}
	// A single structured summary line is parsed by the bench harness.
	logger.Info("loadgen finished",
		"sent", stats.Sent,
		"produced", stats.Produced,
		"failed", stats.Failed,
		"elapsed_seconds", round(elapsed, 3),
		"achieved_rate", round(achieved, 2),
		"target_rate", opts.Rate,
	)

	if opts.Output != "" {
		if slipErr != nil {
			return slipErr
		}
		if err := writeArtifacts(opts, stats); err != nil {
			return err
		}
		logger.Info("loadgen artifacts written", "output", opts.Output)
	}

	return runErr
}

func writeArtifacts(opts options, stats loadgen.Stats) error {
	manifest := loadgen.Manifest{
		Seed:             opts.Seed,
		GitSHA:           opts.GitSHA,
		Runtime:          loadgen.CurrentRuntime(),
		ImageDigests:     opts.ImageDigests,
		ComposeHash:      opts.ComposeHash,
		ScenarioHash:     opts.ScenarioHash,
		Counts:           loadgen.Counts{Produced: stats.Produced, Sent: stats.Sent, Failed: stats.Failed},
		ThroughputSeries: loadgen.BuildSeries(stats.Series),
		Reconciliation:   loadgen.Reconciliation{Produced: stats.Produced},
	}
	if err := loadgen.WriteManifest(opts.Output, manifest); err != nil {
		return err
	}
	return loadgen.WriteScenario(opts.Output, map[string]any{
		"seed":          opts.Seed,
		"rate":          opts.Rate,
		"duration":      opts.Duration.String(),
		"count":         opts.Count,
		"symbols":       opts.Symbols,
		"partitions":    opts.Partitions,
		"batch":         opts.Batch,
		"warmup":        opts.Warmup.String(),
		"shape":         string(opts.Shape),
		"start_time":    opts.StartTime.Format(time.RFC3339Nano),
		"git_sha":       opts.GitSHA,
		"compose_hash":  opts.ComposeHash,
		"scenario_hash": opts.ScenarioHash,
	})
}

func parseOptions(args []string) (options, error) {
	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)

	listen := fs.String("listen", env("APEX_LOADGEN_LISTEN", ":7000"), "TCP listen address for the protobuf feed")
	healthAddr := fs.String("health-addr", env("APEX_LOADGEN_HEALTH_ADDR", ":8080"), "HTTP health listen address")
	seed := fs.Int64("seed", envInt64("APEX_LOADGEN_SEED", 1), "RNG seed; same seed+flags gives an identical stream")
	rate := fs.Int("rate", envInt("APEX_LOADGEN_RATE", 2000), "records/s: steady=constant, ramp=end/peak rate (starts at 20%), burst=average rate")
	duration := fs.Duration("duration", envDuration("APEX_LOADGEN_DURATION", 0), "measured window (exactly one of duration|count)")
	count := fs.Int64("count", envInt64("APEX_LOADGEN_COUNT", 0), "measured record budget (exactly one of duration|count)")
	symbols := fs.String("symbols", env("APEX_LOADGEN_SYMBOLS", ""), "symbol count or comma-separated names")
	partitions := fs.Int("partitions", envInt("APEX_LOADGEN_PARTITIONS", 6), "expected Kafka partition count")
	batch := fs.Int("batch", envInt("APEX_LOADGEN_BATCH", 100), "records buffered before a feed flush")
	warmup := fs.Duration("warmup", envDuration("APEX_LOADGEN_WARMUP", 0), "pre-roll before the measured window (excluded from throughput)")
	shapeValue := fs.String("shape", env("APEX_LOADGEN_SHAPE", string(loadgen.ShapeSteady)), "offered-rate shape: steady|ramp|burst")
	startValue := fs.String("start_time", env("APEX_LOADGEN_START_TIME", ""), "RFC3339 virtual clock anchor")
	output := fs.String("output", env("APEX_LOADGEN_OUTPUT", ""), "directory for manifest.json and artifacts")

	if err := fs.Parse(args); err != nil {
		return options{}, err
	}

	seen := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { seen[f.Name] = true })
	if seen["duration"] && seen["count"] {
		return options{}, fmt.Errorf("--duration and --count are mutually exclusive")
	}
	if *count <= 0 && *duration <= 0 {
		return options{}, fmt.Errorf("one of --count or --duration is required")
	}
	if *rate < 1 {
		return options{}, fmt.Errorf("--rate must be >= 1")
	}
	if *batch < 1 {
		*batch = 1
	}
	if *partitions < 1 {
		*partitions = 1
	}

	shape, err := loadgen.ParseShape(*shapeValue)
	if err != nil {
		return options{}, err
	}

	start := time.Now().UTC().Truncate(time.Second)
	if *startValue != "" {
		start, err = time.Parse(time.RFC3339, *startValue)
		if err != nil {
			return options{}, fmt.Errorf("--start_time: %w", err)
		}
		start = start.UTC()
	}

	names, symbolCount := resolveSymbols(*symbols)

	gitSHA := env("APEX_GIT_SHA", "")
	if gitSHA == "" {
		gitSHA = loadgen.GitSHA()
	}

	return options{
		Listen:       *listen,
		HealthAddr:   *healthAddr,
		Output:       *output,
		Seed:         *seed,
		Rate:         *rate,
		Duration:     *duration,
		Count:        *count,
		Symbols:      names,
		SymbolCount:  symbolCount,
		Partitions:   *partitions,
		Batch:        *batch,
		Warmup:       *warmup,
		Shape:        shape,
		StartTime:    start,
		GitSHA:       gitSHA,
		ImageDigests: parseImageDigests(env("APEX_IMAGE_DIGESTS", "")),
		ComposeHash:  env("APEX_COMPOSE_HASH", ""),
		ScenarioHash: env("APEX_SCENARIO_HASH", ""),
	}, nil
}

// resolveSymbols accepts either an integer count ("10") or an explicit CSV of
// names ("AAPL,MSFT,..."), which keeps the Phase 2 compose environment working.
func resolveSymbols(value string) ([]string, int) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, 10
	}
	if n, err := strconv.Atoi(value); err == nil {
		if n < 1 {
			n = 1
		}
		return nil, n
	}
	parts := splitCSV(value)
	if len(parts) == 0 {
		return nil, 10
	}
	return parts, len(parts)
}

// acceptLoop hands accepted feed connections to the writer. A connection stays
// queued until the writer needs a fresh one after a drop.
func acceptLoop(ctx context.Context, listener net.Listener, conns chan<- net.Conn) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			return
		}
		select {
		case conns <- conn:
		case <-ctx.Done():
			_ = conn.Close()
			return
		}
	}
}

func flushLoop(ctx context.Context, writer *feedWriter, stop <-chan struct{}) {
	const interval = 100 * time.Millisecond
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-ticker.C:
			_ = writer.flush()
		}
	}
}

// feedWriter writes length-delimited trades to the most recent feed connection.
// If a write fails, the connection is discarded and the same record is retried
// on the next accepted connection, so a supervisor restart cannot lose a record.
type feedWriter struct {
	conns <-chan net.Conn
	batch int

	mu      sync.Mutex
	conn    net.Conn
	bw      *bufio.Writer
	pending int
}

func (w *feedWriter) write(ctx context.Context, trade *marketdatav1.Trade) error {
	for {
		w.mu.Lock()
		if w.conn == nil {
			w.mu.Unlock()
			var conn net.Conn
			select {
			case conn = <-w.conns:
			case <-ctx.Done():
				return ctx.Err()
			}
			w.mu.Lock()
			w.conn = conn
			w.bw = bufio.NewWriterSize(conn, 64*1024)
			w.pending = 0
		}

		_ = w.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err := protodelim.MarshalTo(w.bw, trade)
		if err == nil {
			w.pending++
			if w.pending >= w.batch {
				err = w.bw.Flush()
				w.pending = 0
			}
		}
		if err != nil {
			_ = w.conn.Close()
			w.conn = nil
			w.bw = nil
			w.pending = 0
			w.mu.Unlock()
			continue
		}
		w.mu.Unlock()
		return nil
	}
}

func (w *feedWriter) flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.bw == nil {
		return nil
	}
	w.pending = 0
	return w.bw.Flush()
}

func (w *feedWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conn == nil {
		return
	}
	_ = w.bw.Flush()
	_ = w.conn.Close()
	w.conn = nil
	w.bw = nil
	w.pending = 0
}

func healthHandler(produced, sent *atomic.Int64) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "ok produced=%d sent=%d\n", produced.Load(), sent.Load())
	})
	return mux
}

func round(value float64, digits int) float64 {
	scale := math.Pow(10, float64(digits))
	return math.Round(value*scale) / scale
}

func parseImageDigests(value string) map[string]string {
	out := map[string]string{}
	for _, pair := range splitCSV(value) {
		key, val, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		out[strings.TrimSpace(key)] = strings.TrimSpace(val)
	}
	return out
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func envInt64(key string, fallback int64) int64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func envDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
