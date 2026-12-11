package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ProducedAtHeader is the Kafka record header carrying the producer timestamp in
// Unix nanoseconds. The ingest producer sets it so consumers can measure
// end-to-end latency.
const ProducedAtHeader = "x-produced-at-ns"

// e2eLatencyBuckets covers sub-millisecond through ten-second latencies.
var e2eLatencyBuckets = []float64{
	0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
	0.25, 0.5, 1, 2.5, 5, 10,
}

var (
	RequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "http",
			Name:      "requests_total",
			Help:      "Total number of HTTP requests processed.",
		},
		[]string{"method", "route", "status"},
	)

	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "apex",
			Subsystem: "http",
			Name:      "request_duration_seconds",
			Help:      "HTTP request latency in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"method", "route"},
	)

	InFlight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "apex",
			Subsystem: "http",
			Name:      "in_flight_requests",
			Help:      "Current number of in-flight HTTP requests.",
		},
	)

	IngestReadTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "ingest",
			Name:      "trades_read_total",
			Help:      "Total number of trades read from a feed.",
		},
		[]string{"source"},
	)

	IngestPublishedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "ingest",
			Name:      "trades_published_total",
			Help:      "Total number of trades successfully published.",
		},
		[]string{"source", "topic"},
	)

	IngestErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "ingest",
			Name:      "errors_total",
			Help:      "Total number of ingestion errors by stage.",
		},
		[]string{"source", "stage"},
	)

	ConsumerRecordsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "records_total",
			Help:      "Total number of Kafka records polled.",
		},
		[]string{"topic"},
	)

	ConsumerCommittedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "records_committed_total",
			Help:      "Total number of Kafka records committed.",
		},
		[]string{"group"},
	)

	ConsumerErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "errors_total",
			Help:      "Total number of consumer errors by stage.",
		},
		[]string{"stage"},
	)

	ConsumerLagRecords = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "lag_records",
			Help:      "Consumer group lag in records per topic partition (log-end offset minus committed offset).",
		},
		[]string{"group", "topic", "partition"},
	)

	ConsumerLagMaxRecords = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "lag_max_records",
			Help:      "Maximum consumer group lag in records across partitions for a topic.",
		},
		[]string{"group", "topic"},
	)

	ConsumerInflightRecords = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "inflight_records",
			Help:      "Records polled but not yet committed: polled minus committed.",
		},
		[]string{"group", "topic"},
	)

	ConsumerE2ELatency = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "e2e_latency_seconds",
			Help:      "End-to-end latency from producer timestamp header to consumption, in seconds.",
			Buckets:   e2eLatencyBuckets,
		},
		[]string{"topic"},
	)

	ConsumerWriteDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "write_duration_seconds",
			Help:      "Time spent dispatching a fetched batch to a single sink writer, in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"writer"},
	)

	IngestPublishDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "apex",
			Subsystem: "ingest",
			Name:      "publish_duration_seconds",
			Help:      "Time spent publishing a batch of trades, in seconds.",
			Buckets:   prometheus.DefBuckets,
		},
		[]string{"source", "topic"},
	)

	// ConsumerDuplicateRatio is sampled from ClickHouse, not the consumer loop:
	// only the store can see replays that were written before an uncommitted
	// batch was redelivered. Background merges can hide rows, so it is an
	// estimate over a sliding window, not the correctness gate.
	ConsumerDuplicateRatio = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "apex",
			Subsystem: "consumer",
			Name:      "duplicate_ratio",
			Help:      "Estimated share of physical ClickHouse rows that collapse to a distinct event identity over a sliding window.",
		},
		[]string{"window"},
	)
)

func Handler() http.Handler {
	return promhttp.Handler()
}

func InstrumentHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		InFlight.Inc()
		defer InFlight.Dec()

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}

		RequestsTotal.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).Inc()
		RequestDuration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
