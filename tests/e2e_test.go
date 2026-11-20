package tests

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/kungpaugasol/apex-stream/internal/consumers"
	consumerclickhouse "github.com/kungpaugasol/apex-stream/internal/consumers/clickhouse"
	consumerkafka "github.com/kungpaugasol/apex-stream/internal/consumers/kafka"
	consumerredis "github.com/kungpaugasol/apex-stream/internal/consumers/redis"
	ingestkafka "github.com/kungpaugasol/apex-stream/internal/ingest/kafka"
	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	e2eTopic     = "market-data.trades.e2e"
	redisPort    = "6379/tcp"
	kafkaImage   = "confluentinc/confluent-local:7.5.0"
	redisImage   = "redis:7"
	clickImage   = "clickhouse/clickhouse-server:23.3.8.21-alpine"
	startTimeout = 10 * time.Minute
	waitTimeout  = 60 * time.Second
	waitInterval = 250 * time.Millisecond
)

// TestPipelineEndToEnd spins up Kafka, Redis and ClickHouse with
// Testcontainers, then drives the real ingest -> Kafka -> consumer -> Redis +
// ClickHouse path and verifies the trade lands in both stores.
func TestPipelineEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping end-to-end test in short mode")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	brokers, redisAddr, clickDSN := startServices(ctx, t)

	if err := createTopic(ctx, brokers, e2eTopic); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	publisher, err := ingestkafka.NewPublisher(brokers, e2eTopic)
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	defer func() { _ = publisher.Close() }()

	redisWriter, err := consumerredis.NewWriter(consumerredis.Config{
		Addr:      redisAddr,
		KeyPrefix: "e2e:",
	})
	if err != nil {
		t.Fatalf("create redis writer: %v", err)
	}
	defer func() { _ = redisWriter.Close() }()
	if err := redisWriter.Ping(ctx); err != nil {
		t.Fatalf("ping redis: %v", err)
	}

	clickWriter, err := consumerclickhouse.NewWriter(consumerclickhouse.Config{
		DSN:   clickDSN,
		Table: "trades",
	})
	if err != nil {
		t.Fatalf("create clickhouse writer: %v", err)
	}
	defer func() { _ = clickWriter.Close() }()
	if err := clickWriter.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure clickhouse schema: %v", err)
	}

	consumer, err := consumerkafka.NewConsumer(
		consumerkafka.Config{
			Brokers: brokers,
			Topic:   e2eTopic,
			Group:   "apex-e2e",
		},
		[]consumers.TradeWriter{redisWriter, clickWriter},
		consumerkafka.WithLogger(discardLogger()),
	)
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()

	trade := &marketdatav1.Trade{
		Symbol:    "AAPL",
		Price:     123.45,
		Quantity:  10,
		Timestamp: timestamppb.New(time.Now().UTC().Truncate(time.Millisecond)),
	}
	if err := publisher.Publish(ctx, trade); err != nil {
		stop()
		t.Fatalf("publish trade: %v", err)
	}

	if err := waitFor(func() error {
		return checkRedis(ctx, redisAddr, trade)
	}); err != nil {
		stop()
		t.Fatalf("redis did not receive trade: %v", err)
	}

	if err := waitFor(func() error {
		return checkClickHouse(ctx, clickDSN, trade)
	}); err != nil {
		stop()
		t.Fatalf("clickhouse did not receive trade: %v", err)
	}

	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("consumer stopped with error: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("consumer did not stop after context cancellation")
	}
}

// startServices launches the three backing services and returns their
// connection details. Containers are registered for cleanup with t.
func startServices(ctx context.Context, t *testing.T) (brokers []string, redisAddr, clickDSN string) {
	t.Helper()

	kafkaContainer, err := kafka.Run(ctx, kafkaImage)
	if err != nil {
		t.Fatalf("start kafka: %v", err)
	}
	testcontainers.CleanupContainer(t, kafkaContainer)

	redisContainer, err := redis.Run(ctx, redisImage)
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	testcontainers.CleanupContainer(t, redisContainer)

	clickContainer, err := clickhouse.Run(ctx, clickImage)
	if err != nil {
		t.Fatalf("start clickhouse: %v", err)
	}
	testcontainers.CleanupContainer(t, clickContainer)

	brokers, err = kafkaContainer.Brokers(ctx)
	if err != nil {
		t.Fatalf("kafka brokers: %v", err)
	}
	redisAddr, err = redisContainer.PortEndpoint(ctx, redisPort, "")
	if err != nil {
		t.Fatalf("redis endpoint: %v", err)
	}
	clickDSN, err = clickContainer.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("clickhouse dsn: %v", err)
	}
	return brokers, redisAddr, clickDSN
}

// createTopic creates topic on the broker, retrying while the broker's
// listener is still accepting connections.
func createTopic(ctx context.Context, brokers []string, topic string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	return waitFor(func() error {
		req := kmsg.NewPtrCreateTopicsRequest()
		reqTopic := kmsg.NewCreateTopicsRequestTopic()
		reqTopic.Topic = topic
		reqTopic.NumPartitions = 1
		reqTopic.ReplicationFactor = 1
		req.Topics = append(req.Topics, reqTopic)

		resp, err := req.RequestWith(ctx, client)
		if err != nil {
			return err
		}
		for _, rt := range resp.Topics {
			if err := kerr.ErrorForCode(rt.ErrorCode); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
				return err
			}
		}
		return nil
	})
}

func checkRedis(ctx context.Context, addr string, trade *marketdatav1.Trade) error {
	client := goredis.NewClient(&goredis.Options{Addr: addr})
	defer client.Close()

	values, err := client.HGetAll(ctx, "e2e:trades:last:"+trade.GetSymbol()).Result()
	if err != nil {
		return err
	}
	if len(values) == 0 {
		return errors.New("trade not written yet")
	}

	price, err := strconv.ParseFloat(values["price"], 64)
	if err != nil {
		return fmt.Errorf("parse price: %w", err)
	}
	if price != trade.GetPrice() {
		return fmt.Errorf("price = %v, want %v", price, trade.GetPrice())
	}

	quantity, err := strconv.ParseInt(values["quantity"], 10, 64)
	if err != nil {
		return fmt.Errorf("parse quantity: %w", err)
	}
	if quantity != trade.GetQuantity() {
		return fmt.Errorf("quantity = %d, want %d", quantity, trade.GetQuantity())
	}
	return nil
}

func checkClickHouse(ctx context.Context, dsn string, trade *marketdatav1.Trade) error {
	opts, err := ch.ParseDSN(dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	conn, err := ch.Open(opts)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer conn.Close()

	var (
		symbol   string
		price    float64
		quantity int64
	)
	row := conn.QueryRow(ctx,
		"SELECT symbol, price, quantity FROM trades WHERE symbol = ? ORDER BY timestamp DESC LIMIT 1",
		trade.GetSymbol(),
	)
	if err := row.Scan(&symbol, &price, &quantity); err != nil {
		return err
	}
	if price != trade.GetPrice() {
		return fmt.Errorf("price = %v, want %v", price, trade.GetPrice())
	}
	if quantity != trade.GetQuantity() {
		return fmt.Errorf("quantity = %d, want %d", quantity, trade.GetQuantity())
	}
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitFor(condition func() error) error {
	deadline := time.Now().Add(waitTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		if err := condition(); err == nil {
			return nil
		} else {
			lastErr = err
		}
		time.Sleep(waitInterval)
	}
	return fmt.Errorf("condition not met within %s: %w", waitTimeout, lastErr)
}
