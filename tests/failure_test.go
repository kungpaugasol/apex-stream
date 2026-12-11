//go:build chaos

// Package tests contains the Phase 4 failure-injection suite. It is excluded
// from the normal test build by the `chaos` tag and from PR CI by design: it
// needs Docker, ~15 minutes, and a host sized for the reference stack. Run it
// with `make test-failure` (or `go test -tags chaos ./tests -run TestFailure -v`).
package tests

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/chaos"
)

const (
	chaosTopic    = "market-data.trades"
	chaosGroup    = "apex-consumer"
	chaosPollWait = 3 * time.Second
)

// loadedScenario pairs a parsed scenario with the file it came from so the
// artifact can record a content hash.
type loadedScenario struct {
	Scenario chaos.Scenario
	Path     string
	Topology string
}

func TestFailureInjection(t *testing.T) {
	if testing.Short() {
		t.Skip("failure-injection suite needs Docker and a full stack")
	}
	if os.Getenv("APEX_CHAOS") != "1" {
		t.Skip("set APEX_CHAOS=1 to run the failure-injection suite")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("docker not found: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "info").CombinedOutput(); err != nil {
		t.Skipf("docker daemon unavailable: %v\n%s", err, out)
	}

	root := repoRoot(t)
	downAllTopologies(t, root)
	dir := filepath.Join(root, "deploy", "chaos", "timelines")
	scenarios := loadScenarios(t, dir)
	scenarios = filterScenarios(t, scenarios)
	if len(scenarios) == 0 {
		t.Fatal("no scenarios selected")
	}

	for _, loaded := range scenarios {
		loaded := loaded
		t.Run(loaded.Scenario.Name, func(t *testing.T) {
			runFailureScenario(t, root, loaded)
		})
	}
}

func runFailureScenario(t *testing.T, root string, loaded loadedScenario) {
	scenario := loaded.Scenario
	t.Logf("scenario=%s topology=%s load=%d/s for %s, drain deadline %s",
		scenario.Name, loaded.Topology, scenario.Load.Rate, scenario.Load.Duration, scenario.Deadlines.Drain)

	overall := scenario.Deadlines.Load.Duration() + scenario.Deadlines.Drain.Duration() + 10*time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), overall)
	defer cancel()

	stack := newComposeStack(t, root, loaded)

	outDir := filepath.Join(root, "deploy", "chaos", "results",
		time.Now().UTC().Format("20060102T150405Z")+"-"+scenario.Name)
	if err := os.MkdirAll(outDir, 0o777); err != nil {
		t.Fatalf("create result dir: %v", err)
	}
	_ = os.Chmod(outDir, 0o777)
	stack.env = append(stack.env, loadEnv(scenario, loaded, outDir)...)

	if keepStack() {
		t.Logf("APEX_CHAOS_KEEP=1: leaving the stack up")
	} else {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cleanupCancel()
			_ = stack.down(cleanupCtx)
		})
	}

	// Clean slate so Kafka offsets and ClickHouse begin at zero.
	if err := stack.down(ctx); err != nil {
		t.Logf("initial down: %v", err)
	}
	if err := stack.up(ctx); err != nil {
		t.Fatalf("bring up stack: %v", err)
	}
	if err := stack.waitReady(ctx, loaded); err != nil {
		t.Fatalf("wait for stack: %v", err)
	}

	toxi := chaos.NewToxiproxy(envOrDefault("APEX_CHAOS_TOXIPROXY_URL", "http://localhost:8474"))
	if err := toxi.Wait(ctx); err != nil {
		t.Fatalf("toxiproxy: %v", err)
	}
	if err := toxi.Reset(ctx); err != nil {
		t.Fatalf("reset toxics: %v", err)
	}
	if scenario.PoisonCount() > 0 {
		if err := stack.runBench(ctx, "build", "poison"); err != nil {
			t.Fatalf("build poison image: %v", err)
		}
	}

	steps, err := scenario.Compile()
	if err != nil {
		t.Fatalf("compile timeline: %v", err)
	}

	// Capture the baseline after the stack is idle and before any records move.
	startEpoch := time.Now().Unix()
	kafkaStart, err := stack.waitKafkaOffset(ctx)
	if err != nil {
		t.Fatalf("read starting kafka offset: %v", err)
	}
	consumerRestartsBefore := stack.restartCount(ctx, "consumer")
	ingestRestartsBefore := stack.restartCount(ctx, "ingest")

	if err := stack.startLoad(ctx); err != nil {
		t.Fatalf("start load: %v", err)
	}

	timeline := chaos.NewExecutor(toxi)
	timeline.Custom = stack.customHandler()
	timeline.Logf = t.Logf
	timelineErr := make(chan error, 1)
	go func() { timelineErr <- timeline.Run(ctx, steps) }()

	if err := stack.waitCompleted(ctx, "loadgen", scenario.Deadlines.Load.Duration()); err != nil {
		t.Fatalf("loadgen: %v", err)
	}
	if err := stack.finishIngest(ctx, 90*time.Second); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	select {
	case err := <-timelineErr:
		if err != nil {
			t.Fatalf("timeline: %v", err)
		}
	case <-time.After(3 * time.Minute):
		t.Fatal("timeline did not finish")
	}

	// Heal every proxy, then let the consumer drain with the scenario budget.
	if err := toxi.Reset(ctx); err != nil {
		t.Fatalf("heal toxics: %v", err)
	}
	drainCtx, drainCancel := context.WithTimeout(ctx, scenario.Deadlines.Drain.Duration())
	lagErr := waitLagZero(drainCtx)
	drainCancel()
	lagDrained := lagErr == nil
	if lagErr != nil {
		t.Errorf("lag did not drain by the deadline: %v", lagErr)
	}

	// Give Prometheus and the Kafka exporter one scrape past the final offset.
	sleepContext(ctx, 6*time.Second)

	endEpoch := time.Now().Unix()
	kafkaEnd, err := stack.waitKafkaOffset(ctx)
	if err != nil {
		t.Fatalf("read ending kafka offset: %v", err)
	}
	if kafkaEnd < kafkaStart {
		kafkaEnd = kafkaStart
	}
	rows, exact, err := stack.clickhouseCounts(ctx, startEpoch)
	if err != nil {
		t.Fatalf("clickhouse reconciliation: %v", err)
	}

	produced, err := loadgenProduced(outDir)
	if err != nil {
		t.Fatalf("loadgen manifest: %v", err)
	}

	obs := chaos.Observations{
		Scenario:          scenario.Name,
		Topology:          loaded.Topology,
		StartEpoch:        startEpoch,
		EndEpoch:          endEpoch,
		Produced:          produced,
		KafkaRecords:      kafkaEnd - kafkaStart,
		ClickHouseRows:    rows,
		ClickHouseExact:   exact,
		PoisonRecords:     scenario.PoisonCount(),
		ConsumerRestarts:  stack.restartCount(ctx, "consumer") - consumerRestartsBefore,
		IngestRestarts:    stack.restartCount(ctx, "ingest") - ingestRestartsBefore,
		LagDrained:        lagDrained,
		PeakLag:           peakLag(ctx, startEpoch, endEpoch),
		FinalLag:          finalLag(ctx),
		DecodeErrors:      promWindow(ctx, startEpoch, endEpoch, `max(max_over_time(apex_consumer_errors_total{stage="decode"}[%s]))`),
		WriteErrors:       promWindow(ctx, startEpoch, endEpoch, `max(max_over_time(apex_consumer_errors_total{stage="write"}[%s]))`),
		UnderReplicated:   promWindow(ctx, startEpoch, endEpoch, `max(max_over_time(kafka_topic_partition_under_replicated_partition{topic="market-data.trades"}[%s]))`),
		WriteP99Seconds:   promWindow(ctx, startEpoch, endEpoch, `histogram_quantile(0.99, sum by (le) (increase(apex_consumer_write_duration_seconds_bucket{writer=~".*clickhouse.*"}[%s])))`),
		ExpectedReplayMax: scenario.ExpectedReplayMax(),
	}
	obs.ValidKafkaRecords = obs.KafkaRecords - int64(obs.PoisonRecords)
	obs.Loss = obs.ValidKafkaRecords - obs.ClickHouseExact
	obs.Duplicates = obs.ClickHouseRows - obs.ClickHouseExact
	if obs.ClickHouseRows > 0 {
		obs.DuplicateRatio = float64(obs.Duplicates) / float64(obs.ClickHouseRows)
	}

	stack.saveLogs(ctx, outDir)
	obs.Failures = chaos.EvaluateInvariants(scenario, obs)
	obs.Passed = len(obs.Failures) == 0
	writeArtifacts(t, outDir, loaded, steps)
	writeResult(t, outDir, obs)
	if !obs.Passed {
		t.Errorf("failure invariants: %s", strings.Join(obs.Failures, "; "))
	}
	t.Logf("produced=%d kafka=%d valid_kafka=%d ch_exact=%d loss=%d dup_ratio=%.4f peak_lag=%.0f decode_errors=%.0f restarts(consumer=%d ingest=%d)",
		obs.Produced, obs.KafkaRecords, obs.ValidKafkaRecords, obs.ClickHouseExact, obs.Loss,
		obs.DuplicateRatio, obs.PeakLag, obs.DecodeErrors, obs.ConsumerRestarts, obs.IngestRestarts)
}

// loadScenarios reads every YAML scenario and tags it with its topology.
func loadScenarios(t *testing.T, dir string) []loadedScenario {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read scenarios: %v", err)
	}
	var out []loadedScenario
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".yaml" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		scenario, err := chaos.LoadFile(path)
		if err != nil {
			t.Fatalf("load %s: %v", path, err)
		}
		topology := "single-broker"
		if scenario.Name == "broker-failover" {
			topology = "three-broker"
		}
		out = append(out, loadedScenario{Scenario: scenario, Path: path, Topology: topology})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Scenario.Name < out[j].Scenario.Name })
	return out
}

func filterScenarios(t *testing.T, scenarios []loadedScenario) []loadedScenario {
	want := os.Getenv("APEX_CHAOS_SCENARIOS")
	if strings.TrimSpace(want) == "" {
		return scenarios
	}
	selected := map[string]bool{}
	for _, name := range strings.Split(want, ",") {
		if name = strings.TrimSpace(name); name != "" {
			selected[name] = true
		}
	}
	var out []loadedScenario
	for _, scenario := range scenarios {
		if selected[scenario.Scenario.Name] {
			out = append(out, scenario)
			delete(selected, scenario.Scenario.Name)
		}
	}
	for name := range selected {
		t.Fatalf("APEX_CHAOS_SCENARIOS: unknown scenario %q", name)
	}
	return out
}

func loadEnv(scenario chaos.Scenario, loaded loadedScenario, outDir string) []string {
	composePath := filepath.Join(filepath.Dir(loaded.Path), "..", "..", "compose.yaml")
	if loaded.Topology == "three-broker" {
		composePath = filepath.Join(filepath.Dir(loaded.Path), "..", "..", "failover", "compose.yaml")
	}
	return []string{
		"APEX_BENCH_RATE=" + strconv.Itoa(scenario.Load.Rate),
		"APEX_BENCH_DURATION=" + scenario.Load.Duration.String(),
		"APEX_BENCH_COUNT=" + strconv.FormatInt(scenario.Load.Count, 10),
		"APEX_BENCH_SEED=" + strconv.FormatInt(scenario.Load.Seed, 10),
		"APEX_BENCH_SYMBOLS=" + strconv.Itoa(scenario.Load.Symbols),
		"APEX_BENCH_PARTITIONS=" + strconv.Itoa(scenario.Load.Partitions),
		"APEX_BENCH_BATCH=" + strconv.Itoa(scenario.Load.Batch),
		"APEX_BENCH_WARMUP=" + scenario.Load.Warmup.String(),
		"APEX_BENCH_SHAPE=" + scenario.Load.Shape,
		"APEX_BENCH_START_TIME=" + scenario.Load.StartTime,
		"APEX_BENCH_OUTPUT_DIR=" + outDir,
		"APEX_BENCH_OUTPUT=/out",
		"APEX_BENCH_GIT_SHA=" + gitSHA(),
		"APEX_BENCH_COMPOSE_HASH=" + fileHash(composePath),
		"APEX_BENCH_SCENARIO_HASH=" + fileHash(loaded.Path),
	}
}

// --- Compose plumbing ----------------------------------------------------

type composeStack struct {
	t        *testing.T
	root     string
	files    []string
	topology string
	env      []string
}

func newComposeStack(t *testing.T, root string, loaded loadedScenario) *composeStack {
	file := filepath.Join(root, "deploy", "compose.yaml")
	if loaded.Topology == "three-broker" {
		file = filepath.Join(root, "deploy", "failover", "compose.yaml")
	}
	env := append(os.Environ(), "APEX_KAFKA_PARTITIONS="+strconv.Itoa(loaded.Scenario.Load.Partitions))
	return &composeStack{
		t:        t,
		root:     root,
		files:    []string{file},
		topology: loaded.Topology,
		env:      env,
	}
}

func (c *composeStack) command(ctx context.Context, bench bool, args ...string) *exec.Cmd {
	full := []string{"compose"}
	for _, file := range c.files {
		full = append(full, "-f", file)
	}
	if bench {
		full = append(full, "--profile", "bench")
	}
	full = append(full, args...)
	cmd := exec.CommandContext(ctx, "docker", full...)
	cmd.Dir = c.root
	cmd.Env = c.env
	return cmd
}

func (c *composeStack) run(ctx context.Context, args ...string) error {
	return c.runOpt(ctx, false, args...)
}

func (c *composeStack) runBench(ctx context.Context, args ...string) error {
	return c.runOpt(ctx, true, args...)
}

func (c *composeStack) runOpt(ctx context.Context, bench bool, args ...string) error {
	out, err := c.command(ctx, bench, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (c *composeStack) output(ctx context.Context, bench bool, args ...string) (string, error) {
	out, err := c.command(ctx, bench, args...).Output()
	if err != nil {
		return "", fmt.Errorf("docker compose %s: %w", strings.Join(args, " "), err)
	}
	return string(out), nil
}

func (c *composeStack) down(ctx context.Context) error {
	return c.runBench(ctx, "down", "--volumes", "--remove-orphans")
}

func (c *composeStack) up(ctx context.Context) error {
	return c.run(ctx, "up", "-d", "--build")
}

func (c *composeStack) waitReady(ctx context.Context, loaded loadedScenario) error {
	brokers := []string{"kafka"}
	if loaded.Topology == "three-broker" {
		brokers = []string{"kafka-1", "kafka-2", "kafka-3"}
	}
	for _, broker := range brokers {
		if err := c.waitHealthy(ctx, broker, 240*time.Second); err != nil {
			return err
		}
	}
	if err := c.waitHealthy(ctx, "redis", 90*time.Second); err != nil {
		return err
	}
	if err := c.waitHealthy(ctx, "clickhouse", 150*time.Second); err != nil {
		return err
	}
	if err := c.waitCompleted(ctx, "kafka-init", 150*time.Second); err != nil {
		return err
	}
	if err := c.waitHealthy(ctx, "toxiproxy", 90*time.Second); err != nil {
		return err
	}
	if err := c.waitHealthy(ctx, "consumer", 150*time.Second); err != nil {
		return err
	}
	return c.waitHealthy(ctx, "prometheus", 90*time.Second)
}

func (c *composeStack) startLoad(ctx context.Context) error {
	_ = c.runBench(ctx, "rm", "-sf", "ingest", "loadgen")
	if err := c.runBench(ctx, "up", "-d", "--force-recreate", "--no-deps", "loadgen"); err != nil {
		return err
	}
	if err := c.waitHealthy(ctx, "loadgen", 60*time.Second); err != nil {
		return err
	}
	return c.runBench(ctx, "up", "-d", "--force-recreate", "--no-deps", "ingest")
}

func (c *composeStack) finishIngest(ctx context.Context, grace time.Duration) error {
	if err := c.waitCompleted(ctx, "ingest", grace); err == nil {
		return nil
	}
	c.t.Logf("ingest did not exit after the feed ended; stopping it")
	return c.runBench(ctx, "stop", "ingest")
}

func (c *composeStack) serviceID(ctx context.Context, service string) string {
	out, err := c.output(ctx, true, "ps", "-a", "-q", service)
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(out, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			return line
		}
	}
	return ""
}

func (c *composeStack) inspect(ctx context.Context, service, format string) string {
	id := c.serviceID(ctx, service)
	if id == "" {
		return ""
	}
	out, err := exec.CommandContext(ctx, "docker", "inspect", "-f", format, id).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func (c *composeStack) waitHealthy(ctx context.Context, service string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	last := "missing"
	for time.Now().Before(deadline) {
		last = c.inspect(ctx, service, "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}")
		switch last {
		case "healthy", "running":
			return nil
		}
		if err := sleepContext(ctx, 2*time.Second); err != nil {
			return err
		}
	}
	return fmt.Errorf("timed out waiting for %s to be healthy (last=%s)", service, last)
}

func (c *composeStack) waitCompleted(ctx context.Context, service string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	last := "missing"
	for time.Now().Before(deadline) {
		last = c.inspect(ctx, service, "{{.State.Status}}")
		if last == "exited" {
			code := c.inspect(ctx, service, "{{.State.ExitCode}}")
			if code == "0" {
				return nil
			}
			return fmt.Errorf("%s exited with code %s", service, code)
		}
		if err := sleepContext(ctx, 2*time.Second); err != nil {
			return err
		}
	}
	return fmt.Errorf("timed out waiting for %s to finish (last=%s)", service, last)
}

func (c *composeStack) restartCount(ctx context.Context, service string) int {
	value := c.inspect(ctx, service, "{{.RestartCount}}")
	n, _ := strconv.Atoi(value)
	return n
}

func (c *composeStack) customHandler() chaos.CustomFunc {
	return func(ctx context.Context, step chaos.Step) error {
		switch step.Action {
		case chaos.ActionPoison:
			count := step.Count
			if count < 1 {
				count = 1
			}
			return c.runBench(ctx, "run", "--rm", "-T", "--no-deps",
				"-e", fmt.Sprintf("APEX_POISON_COUNT=%d", count), "poison")
		case chaos.ActionKillController:
			return c.killController(ctx, step.For)
		default:
			return fmt.Errorf("no handler for custom action %q", step.Action)
		}
	}
}

func (c *composeStack) killController(ctx context.Context, hold time.Duration) error {
	leader, err := c.controllerLeader(ctx)
	if err != nil {
		return err
	}
	service := fmt.Sprintf("kafka-%d", leader)
	c.t.Logf("killing KRaft controller leader %s for %s", service, hold)
	if err := c.run(ctx, "stop", service); err != nil {
		return fmt.Errorf("stop %s: %w", service, err)
	}
	if err := sleepContext(ctx, hold); err != nil {
		return err
	}
	if err := c.run(ctx, "start", service); err != nil {
		return fmt.Errorf("start %s: %w", service, err)
	}
	return c.waitHealthy(ctx, service, 240*time.Second)
}

var leaderPattern = regexp.MustCompile(`(?m)LeaderId:\s*(\d+)`)

func (c *composeStack) controllerLeader(ctx context.Context) (int, error) {
	out, err := c.output(ctx, false, "exec", "-T", "kafka-1",
		"/opt/kafka/bin/kafka-metadata-quorum.sh",
		"--bootstrap-server", "kafka-1:9094",
		"describe", "--status")
	if err != nil {
		return 0, fmt.Errorf("describe metadata quorum: %w", err)
	}
	match := leaderPattern.FindStringSubmatch(out)
	if len(match) != 2 {
		return 0, fmt.Errorf("could not find LeaderId in:\n%s", out)
	}
	leader, err := strconv.Atoi(match[1])
	if err != nil {
		return 0, fmt.Errorf("parse LeaderId %q: %w", match[1], err)
	}
	return leader, nil
}

func (c *composeStack) saveLogs(ctx context.Context, outDir string) {
	dir := filepath.Join(outDir, "logs")
	if err := os.MkdirAll(dir, 0o777); err != nil {
		c.t.Logf("create log dir: %v", err)
		return
	}
	for _, service := range []string{"consumer", "ingest", "loadgen"} {
		file, err := os.Create(filepath.Join(dir, service+".log"))
		if err != nil {
			c.t.Logf("create %s log: %v", service, err)
			continue
		}
		cmd := c.command(ctx, true, "logs", "--no-color", "--tail", "2000", service)
		cmd.Stdout = file
		cmd.Stderr = file
		_ = cmd.Run()
		_ = file.Close()
	}
}

// --- Reconciliation and metrics -----------------------------------------

func (c *composeStack) waitKafkaOffset(ctx context.Context) (int64, error) {
	expr := fmt.Sprintf(`sum(kafka_topic_partition_current_offset{topic=%q})`, chaosTopic)
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		value, ok := promScalar(ctx, expr)
		if ok {
			return int64(value), nil
		}
		if err := sleepContext(ctx, 2*time.Second); err != nil {
			return 0, err
		}
	}
	return 0, fmt.Errorf("kafka offset metric unavailable")
}

func (c *composeStack) clickhouseCounts(ctx context.Context, since int64) (rows, exact int64, err error) {
	query := fmt.Sprintf(
		"SELECT count(), uniqExact(run_id, seq) FROM trades WHERE ingested_at >= toDateTime64(%d, 9, 'UTC')",
		since)
	out, err := c.output(ctx, false, "exec", "-T", "clickhouse", "clickhouse-client", "--query", query)
	if err != nil {
		return 0, 0, err
	}
	fields := strings.Fields(out)
	if len(fields) < 2 {
		return 0, 0, fmt.Errorf("unexpected clickhouse output %q", strings.TrimSpace(out))
	}
	rows, err = strconv.ParseInt(fields[len(fields)-2], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse row count %q: %w", fields[len(fields)-2], err)
	}
	exact, err = strconv.ParseInt(fields[len(fields)-1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse exact count %q: %w", fields[len(fields)-1], err)
	}
	return rows, exact, nil
}

func loadgenProduced(outDir string) (int64, error) {
	data, err := os.ReadFile(filepath.Join(outDir, "manifest.json"))
	if err != nil {
		return 0, fmt.Errorf("read manifest: %w", err)
	}
	var manifest struct {
		Counts struct {
			Produced int64 `json:"produced"`
		} `json:"counts"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return 0, fmt.Errorf("decode manifest: %w", err)
	}
	return manifest.Counts.Produced, nil
}

func waitLagZero(ctx context.Context) error {
	consecutive := 0
	seenApp, seenExporter := false, false
	var appLag, exporterLag float64
	for {
		if value, ok := promScalar(ctx, `max(apex_consumer_lag_max_records{group="apex-consumer"})`); ok {
			appLag, seenApp = value, true
		}
		if value, ok := promScalar(ctx, `max(kafka_consumergroup_lag{consumergroup="apex-consumer"})`); ok {
			exporterLag, seenExporter = value, true
		}
		if seenApp && seenExporter && appLag <= 0 && exporterLag <= 0 {
			consecutive++
			if consecutive >= 3 {
				return nil
			}
		} else {
			consecutive = 0
		}
		if err := sleepContext(ctx, chaosPollWait); err != nil {
			return fmt.Errorf("lag app=%.0f exporter=%.0f: %w", appLag, exporterLag, err)
		}
	}
}

func peakLag(ctx context.Context, start, end int64) float64 {
	window := queryWindow(start, end)
	app := promInstant(ctx, fmt.Sprintf(
		`max(max_over_time(apex_consumer_lag_max_records{group="apex-consumer"}[%s]))`, window))
	exporter := promInstant(ctx, fmt.Sprintf(
		`max(max_over_time(kafka_consumergroup_lag{consumergroup="apex-consumer"}[%s]))`, window))
	if exporter > app {
		return exporter
	}
	return app
}

func finalLag(ctx context.Context) float64 {
	app := promInstant(ctx, `max(apex_consumer_lag_max_records{group="apex-consumer"})`)
	exporter := promInstant(ctx, `max(kafka_consumergroup_lag{consumergroup="apex-consumer"})`)
	if exporter > app {
		return exporter
	}
	return app
}

func promWindow(ctx context.Context, start, end int64, template string) float64 {
	return promInstantAt(ctx, end, fmt.Sprintf(template, queryWindow(start, end)))
}

func queryWindow(start, end int64) string {
	seconds := end - start + 30
	if seconds < 60 {
		seconds = 60
	}
	return fmt.Sprintf("%ds", seconds)
}

func promInstant(ctx context.Context, expr string) float64 {
	value, _ := promScalar(ctx, expr)
	return value
}

func promInstantAt(ctx context.Context, at int64, expr string) float64 {
	value, _ := promScalarAt(ctx, at, expr)
	return value
}

func promScalar(ctx context.Context, expr string) (float64, bool) {
	return promScalarAt(ctx, time.Now().Unix(), expr)
}

func promScalarAt(ctx context.Context, at int64, expr string) (float64, bool) {
	base := envOrDefault("APEX_CHAOS_PROM_URL", "http://localhost:9090")
	endpoint := base + "/api/v1/query?" + url.Values{
		"query": {expr},
		"time":  {strconv.FormatInt(at, 10)},
	}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, false
	}
	var payload struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.Status != "success" || len(payload.Data.Result) == 0 {
		return 0, false
	}
	raw, ok := payload.Data.Result[0].Value[1].(string)
	if !ok {
		return 0, false
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, false
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, false
	}
	return value, true
}

// --- Artifacts -----------------------------------------------------------

func writeArtifacts(t *testing.T, outDir string, loaded loadedScenario, steps []chaos.Step) {
	t.Helper()
	for name, value := range map[string]any{
		"chaos-scenario.json": loaded.Scenario,
		"timeline.json":       steps,
	} {
		data, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			t.Logf("marshal %s: %v", name, err)
			continue
		}
		data = append(data, '\n')
		if err := os.WriteFile(filepath.Join(outDir, name), data, 0o644); err != nil {
			t.Logf("write %s: %v", name, err)
		}
	}
}

func writeResult(t *testing.T, outDir string, obs chaos.Observations) {
	t.Helper()
	data, err := json.MarshalIndent(obs, "", "  ")
	if err != nil {
		t.Logf("marshal result: %v", err)
		return
	}
	data = append(data, '\n')
	if err := os.WriteFile(filepath.Join(outDir, "result.json"), data, 0o644); err != nil {
		t.Logf("write result.json: %v", err)
	}
}

// --- Small helpers -------------------------------------------------------

// downAllTopologies clears both project names before the suite starts so a
// stack left running by `make up` cannot hold the Toxiproxy/Prometheus ports.
func downAllTopologies(t *testing.T, root string) {
	t.Helper()
	files := []string{
		filepath.Join(root, "deploy", "compose.yaml"),
		filepath.Join(root, "deploy", "failover", "compose.yaml"),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for _, file := range files {
		cmd := exec.CommandContext(ctx, "docker", "compose", "-f", file,
			"--profile", "bench", "down", "--volumes", "--remove-orphans")
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Logf("pre-run down %s: %v\n%s", file, err, strings.TrimSpace(string(out)))
		}
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not find repo root")
		}
		dir = parent
	}
}

func keepStack() bool {
	return os.Getenv("APEX_CHAOS_KEEP") == "1"
}

func envOrDefault(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func gitSHA() string {
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func fileHash(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return "unknown"
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
