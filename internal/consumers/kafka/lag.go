package kafka

import (
	"context"
	"log/slog"
	"sort"
	"strconv"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kadm"
)

// defaultLagInterval is how often the consumer samples group lag from the
// broker. It is a variable so tests can shorten it.
var defaultLagInterval = 5 * time.Second

// lagClient is the subset of *kadm.Client the lag reporter depends on. Keeping
// it narrow lets tests exercise the reporter without a broker.
type lagClient interface {
	Lag(ctx context.Context, groups ...string) (kadm.DescribedGroupLags, error)
}

// lagReporter periodically samples consumer-group lag and exports gauges.
type lagReporter struct {
	client   lagClient
	group    string
	topic    string
	logger   *slog.Logger
	interval time.Duration
	inflight func() int64
}

// newLagReporter builds a reporter that samples every defaultLagInterval. The
// inflight callback, when non-nil, reports polled minus committed records.
func newLagReporter(client lagClient, group, topic string, inflight func() int64, logger *slog.Logger) *lagReporter {
	if logger == nil {
		logger = slog.Default()
	}
	return &lagReporter{
		client:   client,
		group:    group,
		topic:    topic,
		logger:   logger,
		interval: defaultLagInterval,
		inflight: inflight,
	}
}

// Run samples lag every interval until ctx is cancelled.
func (r *lagReporter) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.report(ctx)
		}
	}
}

// report samples the group lag once and updates the exported gauges.
func (r *lagReporter) report(ctx context.Context) {
	// In-flight is computed from local counters, so export it even if the
	// broker cannot be reached.
	if r.inflight != nil {
		metrics.ConsumerInflightRecords.WithLabelValues(r.group, r.topic).Set(float64(r.inflight()))
	}

	lags, err := r.client.Lag(ctx, r.group)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("consumer lag: describe group", "group", r.group, "err", err)
		return
	}

	described, ok := lags[r.group]
	if !ok {
		return
	}
	if err := described.Error(); err != nil && ctx.Err() == nil {
		r.logger.Warn("consumer lag: fetch offsets", "group", r.group, "err", err)
	}

	for _, sample := range partitionLags(described.Lag) {
		metrics.ConsumerLagRecords.WithLabelValues(
			r.group,
			sample.topic,
			strconv.FormatInt(int64(sample.partition), 10),
		).Set(float64(sample.records))
	}
	for topic, maxRecords := range maxLagByTopic(described.Lag) {
		metrics.ConsumerLagMaxRecords.WithLabelValues(r.group, topic).Set(float64(maxRecords))
	}
}

// partitionLagSample is the lag of one group member on a single partition.
type partitionLagSample struct {
	topic     string
	partition int32
	records   int64
}

// partitionLags flattens a group lag into per-partition samples, dropping
// partitions whose lag could not be computed. Samples are sorted by topic then
// partition so callers observe a deterministic order.
func partitionLags(lag kadm.GroupLag) []partitionLagSample {
	var samples []partitionLagSample
	for topic, partitions := range lag {
		for partition, memberLag := range partitions {
			if memberLag.Err != nil || memberLag.Lag < 0 {
				continue
			}
			samples = append(samples, partitionLagSample{
				topic:     topic,
				partition: partition,
				records:   memberLag.Lag,
			})
		}
	}
	sort.Slice(samples, func(i, j int) bool {
		if samples[i].topic != samples[j].topic {
			return samples[i].topic < samples[j].topic
		}
		return samples[i].partition < samples[j].partition
	})
	return samples
}

// maxLagByTopic returns the largest valid lag across partitions for each topic.
// Every topic present in lag is included, with zero for topics whose partitions
// have no computable lag.
func maxLagByTopic(lag kadm.GroupLag) map[string]int64 {
	maxima := make(map[string]int64, len(lag))
	for topic, partitions := range lag {
		maxima[topic] = 0
		for _, memberLag := range partitions {
			if memberLag.Err != nil || memberLag.Lag < 0 {
				continue
			}
			if memberLag.Lag > maxima[topic] {
				maxima[topic] = memberLag.Lag
			}
		}
	}
	return maxima
}
