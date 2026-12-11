package config

import (
	"reflect"
	"testing"
	"time"
)

func TestLoadKafkaAndFeedConfig(t *testing.T) {
	t.Setenv("APEX_KAFKA_BROKERS", " a:9092 , ,b:9092 ")
	t.Setenv("APEX_KAFKA_TOPIC", "market-data.trades")
	t.Setenv("APEX_KAFKA_GROUP", "trades-consumer")
	t.Setenv("APEX_RUN_ID", "run-2026-12-11")
	t.Setenv("APEX_FEED_NETWORK", "tcp")
	t.Setenv("APEX_FEED_ADDR", "feed.internal:7000")
	t.Setenv("APEX_INGEST_BATCH_SIZE", "50")
	t.Setenv("APEX_INGEST_FLUSH_INTERVAL", "250ms")

	cfg := Load()

	if got, want := cfg.KafkaBrokers, []string{"a:9092", "b:9092"}; !reflect.DeepEqual(got, want) {
		t.Errorf("KafkaBrokers = %v, want %v", got, want)
	}
	if got, want := cfg.KafkaTopic, "market-data.trades"; got != want {
		t.Errorf("KafkaTopic = %q, want %q", got, want)
	}
	if got, want := cfg.KafkaGroup, "trades-consumer"; got != want {
		t.Errorf("KafkaGroup = %q, want %q", got, want)
	}
	if got, want := cfg.KafkaRunID, "run-2026-12-11"; got != want {
		t.Errorf("KafkaRunID = %q, want %q", got, want)
	}
	if got, want := cfg.FeedNetwork, "tcp"; got != want {
		t.Errorf("FeedNetwork = %q, want %q", got, want)
	}
	if got, want := cfg.FeedAddr, "feed.internal:7000"; got != want {
		t.Errorf("FeedAddr = %q, want %q", got, want)
	}
	if got, want := cfg.IngestBatch, 50; got != want {
		t.Errorf("IngestBatch = %d, want %d", got, want)
	}
	if got, want := cfg.IngestFlush, 250*time.Millisecond; got != want {
		t.Errorf("IngestFlush = %v, want %v", got, want)
	}
}

func TestLoadKafkaDefaults(t *testing.T) {
	t.Setenv("APEX_KAFKA_BROKERS", "")
	t.Setenv("APEX_KAFKA_TOPIC", "")
	t.Setenv("APEX_KAFKA_GROUP", "")
	t.Setenv("APEX_RUN_ID", "")
	t.Setenv("APEX_FEED_NETWORK", "")
	t.Setenv("APEX_FEED_ADDR", "")
	t.Setenv("APEX_INGEST_BATCH_SIZE", "")
	t.Setenv("APEX_INGEST_FLUSH_INTERVAL", "")

	cfg := Load()

	if got, want := cfg.KafkaBrokers, []string{"localhost:9092"}; !reflect.DeepEqual(got, want) {
		t.Errorf("KafkaBrokers = %v, want %v", got, want)
	}
	if got, want := cfg.KafkaTopic, "market-data.trades"; got != want {
		t.Errorf("KafkaTopic = %q, want %q", got, want)
	}
	if got, want := cfg.KafkaGroup, "apex-consumer"; got != want {
		t.Errorf("KafkaGroup = %q, want %q", got, want)
	}
	if got, want := cfg.KafkaRunID, ""; got != want {
		t.Errorf("KafkaRunID = %q, want %q", got, want)
	}
	if got, want := cfg.FeedNetwork, "tcp"; got != want {
		t.Errorf("FeedNetwork = %q, want %q", got, want)
	}
	if got, want := cfg.FeedAddr, ""; got != want {
		t.Errorf("FeedAddr = %q, want %q", got, want)
	}
	if got, want := cfg.IngestBatch, 100; got != want {
		t.Errorf("IngestBatch = %d, want %d", got, want)
	}
	if got, want := cfg.IngestFlush, time.Second; got != want {
		t.Errorf("IngestFlush = %v, want %v", got, want)
	}
}

func TestLoadMetricsAddr(t *testing.T) {
	t.Setenv("APEX_METRICS_ADDR", "127.0.0.1:9999")
	if got, want := Load().MetricsAddr, "127.0.0.1:9999"; got != want {
		t.Errorf("MetricsAddr = %q, want %q", got, want)
	}

	t.Setenv("APEX_METRICS_ADDR", "")
	if got, want := Load().MetricsAddr, ":9090"; got != want {
		t.Errorf("MetricsAddr default = %q, want %q", got, want)
	}
}

func TestLoadConsumerConfig(t *testing.T) {
	t.Setenv("APEX_REDIS_ADDR", "redis.internal:6380")
	t.Setenv("APEX_REDIS_PASSWORD", "secret")
	t.Setenv("APEX_REDIS_DB", "3")
	t.Setenv("APEX_REDIS_KEY_PREFIX", "market:")
	t.Setenv("APEX_CLICKHOUSE_DSN", "clickhouse://ch.internal:9000")
	t.Setenv("APEX_CLICKHOUSE_TABLE", "apex.trades")
	t.Setenv("APEX_CLICKHOUSE_MAX_OPEN_CONNS", "32")
	t.Setenv("APEX_CLICKHOUSE_MAX_IDLE_CONNS", "16")
	t.Setenv("APEX_CLICKHOUSE_CONN_MAX_LIFETIME", "30m")
	t.Setenv("APEX_CLICKHOUSE_DIAL_TIMEOUT", "2s")

	cfg := Load()

	if got, want := cfg.RedisAddr, "redis.internal:6380"; got != want {
		t.Errorf("RedisAddr = %q, want %q", got, want)
	}
	if got, want := cfg.RedisPassword, "secret"; got != want {
		t.Errorf("RedisPassword = %q, want %q", got, want)
	}
	if got, want := cfg.RedisDB, 3; got != want {
		t.Errorf("RedisDB = %d, want %d", got, want)
	}
	if got, want := cfg.RedisKeyPrefix, "market:"; got != want {
		t.Errorf("RedisKeyPrefix = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseDSN, "clickhouse://ch.internal:9000"; got != want {
		t.Errorf("ClickHouseDSN = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseTable, "apex.trades"; got != want {
		t.Errorf("ClickHouseTable = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseMaxOpenConns, 32; got != want {
		t.Errorf("ClickHouseMaxOpenConns = %d, want %d", got, want)
	}
	if got, want := cfg.ClickHouseMaxIdleConns, 16; got != want {
		t.Errorf("ClickHouseMaxIdleConns = %d, want %d", got, want)
	}
	if got, want := cfg.ClickHouseConnMaxLifetime, 30*time.Minute; got != want {
		t.Errorf("ClickHouseConnMaxLifetime = %v, want %v", got, want)
	}
	if got, want := cfg.ClickHouseDialTimeout, 2*time.Second; got != want {
		t.Errorf("ClickHouseDialTimeout = %v, want %v", got, want)
	}
}

func TestLoadConsumerDefaults(t *testing.T) {
	t.Setenv("APEX_REDIS_ADDR", "")
	t.Setenv("APEX_REDIS_PASSWORD", "")
	t.Setenv("APEX_REDIS_DB", "")
	t.Setenv("APEX_REDIS_KEY_PREFIX", "")
	t.Setenv("APEX_CLICKHOUSE_DSN", "")
	t.Setenv("APEX_CLICKHOUSE_TABLE", "")
	t.Setenv("APEX_CLICKHOUSE_MAX_OPEN_CONNS", "")
	t.Setenv("APEX_CLICKHOUSE_MAX_IDLE_CONNS", "")
	t.Setenv("APEX_CLICKHOUSE_CONN_MAX_LIFETIME", "")
	t.Setenv("APEX_CLICKHOUSE_DIAL_TIMEOUT", "")

	cfg := Load()

	if got, want := cfg.RedisAddr, "localhost:6379"; got != want {
		t.Errorf("RedisAddr = %q, want %q", got, want)
	}
	if got, want := cfg.RedisPassword, ""; got != want {
		t.Errorf("RedisPassword = %q, want %q", got, want)
	}
	if got, want := cfg.RedisDB, 0; got != want {
		t.Errorf("RedisDB = %d, want %d", got, want)
	}
	if got, want := cfg.RedisKeyPrefix, "apex:"; got != want {
		t.Errorf("RedisKeyPrefix = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseDSN, "clickhouse://localhost:9000"; got != want {
		t.Errorf("ClickHouseDSN = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseTable, "trades"; got != want {
		t.Errorf("ClickHouseTable = %q, want %q", got, want)
	}
	if got, want := cfg.ClickHouseMaxOpenConns, 8; got != want {
		t.Errorf("ClickHouseMaxOpenConns = %d, want %d", got, want)
	}
	if got, want := cfg.ClickHouseMaxIdleConns, 4; got != want {
		t.Errorf("ClickHouseMaxIdleConns = %d, want %d", got, want)
	}
	if got, want := cfg.ClickHouseConnMaxLifetime, time.Hour; got != want {
		t.Errorf("ClickHouseConnMaxLifetime = %v, want %v", got, want)
	}
	if got, want := cfg.ClickHouseDialTimeout, 5*time.Second; got != want {
		t.Errorf("ClickHouseDialTimeout = %v, want %v", got, want)
	}
}
