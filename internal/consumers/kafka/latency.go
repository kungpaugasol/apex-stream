package kafka

import (
	"strconv"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

// parseProducedAt extracts the producer timestamp from the x-produced-at-ns
// header. It returns false when the header is missing, malformed, or not a
// positive Unix-nanosecond timestamp.
func parseProducedAt(headers []kgo.RecordHeader) (time.Time, bool) {
	for _, header := range headers {
		if header.Key != metrics.ProducedAtHeader {
			continue
		}
		ns, err := strconv.ParseInt(string(header.Value), 10, 64)
		if err != nil || ns <= 0 {
			return time.Time{}, false
		}
		return time.Unix(0, ns), true
	}
	return time.Time{}, false
}

// observeE2ELatency records end-to-end latency for a record when its producer
// timestamp header is present. Negative latencies from clock skew are clamped to
// zero.
func observeE2ELatency(topic string, headers []kgo.RecordHeader, now time.Time) {
	producedAt, ok := parseProducedAt(headers)
	if !ok {
		return
	}
	latency := now.Sub(producedAt).Seconds()
	if latency < 0 {
		latency = 0
	}
	metrics.ConsumerE2ELatency.WithLabelValues(topic).Observe(latency)
}
