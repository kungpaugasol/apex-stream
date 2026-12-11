// Command poison produces intentionally undecodable records into the market
// data topic. It is the poison-pill injector for the Phase 4 failure suite: the
// consumer must count a decode error, commit the offset, and keep consuming the
// partition instead of stalling forever.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/config"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "poison:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	count := envInt("APEX_POISON_COUNT", 1)
	size := envInt("APEX_POISON_BYTES", 64)
	key := env("APEX_POISON_KEY", "AAPL")
	if count < 1 {
		count = 1
	}
	if size < 2 {
		size = 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.DefaultProduceTopic(cfg.KafkaTopic),
	)
	if err != nil {
		return fmt.Errorf("create kafka client: %w", err)
	}
	defer client.Close()

	runID := fmt.Sprintf("poison-%d", time.Now().UnixNano())
	records := make([]*kgo.Record, 0, count)
	for i := 0; i < count; i++ {
		records = append(records, &kgo.Record{
			Topic: cfg.KafkaTopic,
			Key:   []byte(key),
			Value: invalidProtobuf(size, i),
			Headers: []kgo.RecordHeader{
				{Key: "content-type", Value: []byte("application/x-protobuf")},
				{Key: "run_id", Value: []byte(runID)},
				{Key: "seq", Value: []byte(strconv.Itoa(i + 1))},
				{Key: metrics.ProducedAtHeader, Value: []byte(strconv.FormatInt(time.Now().UnixNano(), 10))},
			},
		})
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("produce %d poison records: %w", count, err)
	}
	fmt.Printf("poison: produced %d undecodable records to %s (run_id=%s, key=%s)\n",
		count, cfg.KafkaTopic, runID, key)
	return nil
}

// invalidProtobuf returns bytes that fail proto.Unmarshal. Wire type 7 is not a
// valid protobuf wire type, so the first byte alone is enough to reject the
// message; the rest keeps the payload a realistic size.
func invalidProtobuf(size, index int) []byte {
	buf := make([]byte, size)
	buf[0] = 0x0f
	for i := 1; i < size; i++ {
		buf[i] = byte(0xa0 + (index+i)%16)
	}
	return buf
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
