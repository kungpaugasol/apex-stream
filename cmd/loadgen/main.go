// Command loadgen is a deterministic market-data feed generator for the bench
// profile. It listens on a TCP port and writes length-delimited
// marketdata.v1.Trade protobuf messages, exactly the framing the ingest worker
// reads from a network feed.
//
// It is deliberately boring and reproducible: symbols, price walk, quantities,
// and event rates are a pure function of the seed. A bench run is bounded by a
// record count, a duration, or both.
package main

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type config struct {
	Listen     string
	HealthAddr string
	Rate       int
	Count      int64
	Duration   time.Duration
	Symbols    []string
	Seed       int64
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := loadConfig()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	gen := newGenerator(cfg.Symbols, cfg.Seed)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.Listen, err)
	}

	var sent atomic.Int64
	health := &http.Server{
		Addr:              cfg.HealthAddr,
		Handler:           healthHandler(&sent),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := health.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("health server", "err", err)
		}
	}()

	logger.Info("loadgen ready",
		"listen", cfg.Listen,
		"health", cfg.HealthAddr,
		"rate", cfg.Rate,
		"count", cfg.Count,
		"duration", cfg.Duration.String(),
		"symbols", len(cfg.Symbols),
		"seed", cfg.Seed,
	)

	remaining := int64(-1)
	if cfg.Count > 0 {
		remaining = cfg.Count
	}

	// The load window starts at the first feed connection, not at process start,
	// so a slow ingest startup cannot silently shrink the bench. A hard cap stops
	// the process if no feed ever connects.
	processStart := time.Now()
	var hardStop time.Time
	if cfg.Duration > 0 {
		hardStop = processStart.Add(cfg.Duration + 2*time.Minute)
	}
	var startedAt time.Time
	var deadline time.Time

	for ctx.Err() == nil && remaining != 0 {
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			break
		}
		if !hardStop.IsZero() && !time.Now().Before(hardStop) {
			logger.Warn("loadgen: no feed connection before hard stop")
			break
		}
		if tcp, ok := listener.(*net.TCPListener); ok {
			_ = tcp.SetDeadline(time.Now().Add(time.Second))
		}
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			logger.Warn("accept feed connection", "err", err)
			continue
		}

		if startedAt.IsZero() {
			startedAt = time.Now()
			if cfg.Duration > 0 {
				deadline = startedAt.Add(cfg.Duration)
			}
		}
		serve(ctx, conn, gen, cfg.Rate, &remaining, &sent, deadline, logger)
		_ = conn.Close()
	}

	_ = listener.Close()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = health.Shutdown(shutdownCtx)

	elapsed := 0.0
	if !startedAt.IsZero() {
		elapsed = time.Since(startedAt).Seconds()
	}
	achieved := 0.0
	if elapsed > 0 {
		achieved = float64(sent.Load()) / elapsed
	}
	// A single structured summary line is parsed by the bench harness.
	logger.Info("loadgen finished",
		"sent", sent.Load(),
		"elapsed_seconds", math.Round(elapsed*1000)/1000,
		"achieved_rate", math.Round(achieved*100)/100,
		"target_rate", cfg.Rate,
	)
	return nil
}

// serve streams trades over one accepted feed connection. Only one connection is
// served at a time, so the remaining budget needs no locking. If the ingest
// worker restarts or the connection drops, serve returns and the accept loop
// waits for a new feed connection, continuing from the same budget. The shared
// deadline is anchored to the first connection so reconnects do not reset it.
func serve(ctx context.Context, conn net.Conn, gen *generator, rate int, remaining *int64, sent *atomic.Int64, deadline time.Time, logger *slog.Logger) {
	writer := bufio.NewWriterSize(conn, 64*1024)
	const tick = 100 * time.Millisecond
	perTick := int(math.Round(float64(rate) * tick.Seconds()))
	if perTick < 1 {
		perTick = 1
	}

	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	var expired <-chan time.Time
	if !deadline.IsZero() {
		wait := time.Until(deadline)
		if wait <= 0 {
			_ = writer.Flush()
			return
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}

	for {
		select {
		case <-ctx.Done():
			_ = writer.Flush()
			return
		case <-expired:
			_ = writer.Flush()
			return
		case <-ticker.C:
			for i := 0; i < perTick; i++ {
				if *remaining == 0 {
					_ = writer.Flush()
					return
				}
				if _, err := protodelim.MarshalTo(writer, gen.trade()); err != nil {
					_ = writer.Flush()
					logger.Warn("write feed", "sent", sent.Load(), "err", err)
					return
				}
				if *remaining > 0 {
					*remaining--
				}
				sent.Add(1)
			}
			if err := writer.Flush(); err != nil {
				logger.Warn("flush feed", "sent", sent.Load(), "err", err)
				return
			}
		}
	}
}

func healthHandler(sent *atomic.Int64) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "ok sent=%d\n", sent.Load())
	})
	return mux
}

// generator produces a deterministic symbol/price walk. The random source is
// seeded so two runs with the same seed emit the same sequence of trades.
type generator struct {
	rng     *rand.Rand
	symbols []string
	prices  []float64
	next    uint64
}

func newGenerator(symbols []string, seed int64) *generator {
	rng := rand.New(rand.NewSource(seed))
	prices := make([]float64, len(symbols))
	for i := range prices {
		prices[i] = 50 + rng.Float64()*250
	}
	return &generator{rng: rng, symbols: symbols, prices: prices}
}

func (g *generator) trade() *marketdatav1.Trade {
	idx := int(g.next % uint64(len(g.symbols)))
	g.next++

	price := g.prices[idx]
	price += (g.rng.Float64() - 0.5) * price * 0.001
	if price < 0.01 {
		price = 0.01
	}
	g.prices[idx] = price

	return &marketdatav1.Trade{
		Symbol:    g.symbols[idx],
		Price:     math.Round(price*100) / 100,
		Quantity:  1 + g.rng.Int63n(1000),
		Timestamp: timestamppb.New(time.Now().UTC()),
	}
}

func loadConfig() config {
	symbols := splitCSV(getEnv("APEX_LOADGEN_SYMBOLS",
		"AAPL,MSFT,GOOG,NVDA,AMZN,META,TSLA,AMD,INTC,SPY"))
	if len(symbols) == 0 {
		symbols = []string{"AAPL"}
	}

	rate := getEnvInt("APEX_LOADGEN_RATE", 2000)
	if rate < 1 {
		rate = 1
	}

	return config{
		Listen:     getEnv("APEX_LOADGEN_LISTEN", ":7000"),
		HealthAddr: getEnv("APEX_LOADGEN_HEALTH_ADDR", ":8080"),
		Rate:       rate,
		Count:      int64(getEnvInt("APEX_LOADGEN_COUNT", 0)),
		Duration:   getEnvDuration("APEX_LOADGEN_DURATION", 0),
		Symbols:    symbols,
		Seed:       int64(getEnvInt("APEX_LOADGEN_SEED", 1)),
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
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

func getEnvDuration(key string, fallback time.Duration) time.Duration {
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
