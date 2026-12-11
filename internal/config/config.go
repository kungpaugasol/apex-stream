package config

import (
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Host            string
	Port            int
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
	MetricsAddr     string
	LogLevel        string
	LogFormat       string

	KafkaBrokers []string
	KafkaTopic   string
	KafkaGroup   string
	KafkaRunID   string
	FeedNetwork  string
	FeedAddr     string
	IngestBatch  int
	IngestFlush  time.Duration

	RedisAddr       string
	RedisPassword   string
	RedisDB         int
	RedisKeyPrefix  string
	ClickHouseDSN   string
	ClickHouseTable string

	ClickHouseMaxOpenConns      int
	ClickHouseMaxIdleConns      int
	ClickHouseConnMaxLifetime   time.Duration
	ClickHouseDialTimeout       time.Duration
	ClickHouseDuplicateWindow   time.Duration
	ClickHouseDuplicateInterval time.Duration
}

func Load() Config {
	return Config{
		Host:            getEnv("APEX_HOST", "0.0.0.0"),
		Port:            getEnvInt("APEX_PORT", 8080),
		ReadTimeout:     getEnvDuration("APEX_READ_TIMEOUT", 5*time.Second),
		WriteTimeout:    getEnvDuration("APEX_WRITE_TIMEOUT", 10*time.Second),
		ShutdownTimeout: getEnvDuration("APEX_SHUTDOWN_TIMEOUT", 15*time.Second),
		MetricsAddr:     getEnv("APEX_METRICS_ADDR", ":9090"),
		LogLevel:        getEnv("APEX_LOG_LEVEL", "info"),
		LogFormat:       getEnv("APEX_LOG_FORMAT", "json"),

		KafkaBrokers: getEnvCSV("APEX_KAFKA_BROKERS", []string{"localhost:9092"}),
		KafkaTopic:   getEnv("APEX_KAFKA_TOPIC", "market-data.trades"),
		KafkaGroup:   getEnv("APEX_KAFKA_GROUP", "apex-consumer"),
		KafkaRunID:   getEnv("APEX_RUN_ID", ""),
		FeedNetwork:  getEnv("APEX_FEED_NETWORK", "tcp"),
		FeedAddr:     getEnv("APEX_FEED_ADDR", ""),
		IngestBatch:  getEnvInt("APEX_INGEST_BATCH_SIZE", 100),
		IngestFlush:  getEnvDuration("APEX_INGEST_FLUSH_INTERVAL", time.Second),

		RedisAddr:       getEnv("APEX_REDIS_ADDR", "localhost:6379"),
		RedisPassword:   getEnv("APEX_REDIS_PASSWORD", ""),
		RedisDB:         getEnvInt("APEX_REDIS_DB", 0),
		RedisKeyPrefix:  getEnv("APEX_REDIS_KEY_PREFIX", "apex:"),
		ClickHouseDSN:   getEnv("APEX_CLICKHOUSE_DSN", "clickhouse://localhost:9000"),
		ClickHouseTable: getEnv("APEX_CLICKHOUSE_TABLE", "trades"),

		ClickHouseMaxOpenConns:      getEnvInt("APEX_CLICKHOUSE_MAX_OPEN_CONNS", 8),
		ClickHouseMaxIdleConns:      getEnvInt("APEX_CLICKHOUSE_MAX_IDLE_CONNS", 4),
		ClickHouseConnMaxLifetime:   getEnvDuration("APEX_CLICKHOUSE_CONN_MAX_LIFETIME", time.Hour),
		ClickHouseDialTimeout:       getEnvDuration("APEX_CLICKHOUSE_DIAL_TIMEOUT", 5*time.Second),
		ClickHouseDuplicateWindow:   getEnvDuration("APEX_CLICKHOUSE_DUPLICATE_WINDOW", 5*time.Minute),
		ClickHouseDuplicateInterval: getEnvDuration("APEX_CLICKHOUSE_DUPLICATE_INTERVAL", 30*time.Second),
	}
}

func (c Config) Addr() string {
	return net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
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

func getEnvCSV(key string, fallback []string) []string {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return fallback
	}
	return out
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
