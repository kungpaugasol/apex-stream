package kafka

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestPartitionLags(t *testing.T) {
	lag := kadm.GroupLag{
		"trades": {
			1: {Topic: "trades", Partition: 1, Lag: 5},
			0: {Topic: "trades", Partition: 0, Lag: 2},
			2: {Topic: "trades", Partition: 2, Lag: -1},
			3: {Topic: "trades", Partition: 3, Lag: 9, Err: errors.New("missing end offset")},
		},
		"quotes": {
			0: {Topic: "quotes", Partition: 0, Lag: 0},
		},
	}

	got := partitionLags(lag)
	want := []partitionLagSample{
		{topic: "quotes", partition: 0, records: 0},
		{topic: "trades", partition: 0, records: 2},
		{topic: "trades", partition: 1, records: 5},
	}
	if len(got) != len(want) {
		t.Fatalf("partitionLags returned %d samples, want %d: %v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("sample %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestMaxLagByTopic(t *testing.T) {
	lag := kadm.GroupLag{
		"trades": {
			0: {Topic: "trades", Partition: 0, Lag: 3},
			1: {Topic: "trades", Partition: 1, Lag: 8},
			2: {Topic: "trades", Partition: 2, Lag: -1},
		},
		"quotes": {
			0: {Topic: "quotes", Partition: 0, Lag: 0},
		},
		"broken": {
			0: {Topic: "broken", Partition: 0, Lag: 0, Err: errors.New("no end offset")},
		},
	}

	got := maxLagByTopic(lag)
	want := map[string]int64{"trades": 8, "quotes": 0, "broken": 0}
	for topic, wantMax := range want {
		if gotMax, ok := got[topic]; !ok || gotMax != wantMax {
			t.Errorf("maxLagByTopic[%q] = %d, %v; want %d", topic, gotMax, ok, wantMax)
		}
	}
}

func TestParseProducedAt(t *testing.T) {
	want := time.Unix(0, 1_700_000_000_000_000_000)

	tests := []struct {
		name    string
		headers []kgo.RecordHeader
		wantOK  bool
	}{
		{
			name:    "valid",
			headers: []kgo.RecordHeader{{Key: metrics.ProducedAtHeader, Value: []byte("1700000000000000000")}},
			wantOK:  true,
		},
		{
			name: "valid among other headers",
			headers: []kgo.RecordHeader{
				{Key: "content-type", Value: []byte("application/x-protobuf")},
				{Key: metrics.ProducedAtHeader, Value: []byte("1700000000000000000")},
			},
			wantOK: true,
		},
		{name: "missing", headers: nil},
		{
			name:    "malformed",
			headers: []kgo.RecordHeader{{Key: metrics.ProducedAtHeader, Value: []byte("not-a-number")}},
		},
		{
			name:    "zero",
			headers: []kgo.RecordHeader{{Key: metrics.ProducedAtHeader, Value: []byte("0")}},
		},
		{
			name:    "negative",
			headers: []kgo.RecordHeader{{Key: metrics.ProducedAtHeader, Value: []byte("-5")}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseProducedAt(tc.headers)
			if ok != tc.wantOK {
				t.Fatalf("parseProducedAt ok = %v, want %v", ok, tc.wantOK)
			}
			if ok && !got.Equal(want) {
				t.Errorf("parseProducedAt = %v, want %v", got, want)
			}
		})
	}
}

func TestObserveE2ELatencyHandlesMissingHeader(t *testing.T) {
	// Must not panic when the header is absent or valid; the metrics themselves
	// are shared process state and are exercised through the reporter tests.
	observeE2ELatency("e2e-missing", nil, time.Now())
	observeE2ELatency("e2e-valid", []kgo.RecordHeader{
		{Key: metrics.ProducedAtHeader, Value: []byte("1700000000000000000")},
	}, time.Now())
}

type fakeLagClient struct {
	mu     sync.Mutex
	calls  int
	result kadm.DescribedGroupLags
	err    error
}

func (f *fakeLagClient) Lag(_ context.Context, _ ...string) (kadm.DescribedGroupLags, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.result, f.err
}

func (f *fakeLagClient) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestLagReporterLifecycle(t *testing.T) {
	const (
		group = "g-lifecycle"
		topic = "trades-lifecycle"
	)
	client := &fakeLagClient{result: kadm.DescribedGroupLags{
		group: {
			Group: group,
			Lag: kadm.GroupLag{
				topic: {
					0: {Topic: topic, Partition: 0, Lag: 4},
					1: {Topic: topic, Partition: 1, Lag: 7},
				},
			},
		},
	}}

	var inflight atomic.Int64
	inflight.Store(3)

	reporter := newLagReporter(client, group, topic, inflight.Load, discardLogger())
	reporter.interval = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		reporter.Run(ctx)
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for client.callCount() == 0 {
		select {
		case <-deadline:
			cancel()
			t.Fatal("reporter never sampled lag")
		case <-time.After(2 * time.Millisecond):
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reporter did not stop after context cancellation")
	}

	if got, want := testutil.ToFloat64(metrics.ConsumerLagRecords.WithLabelValues(group, topic, "0")), float64(4); got != want {
		t.Errorf("lag_records partition 0 = %v, want %v", got, want)
	}
	if got, want := testutil.ToFloat64(metrics.ConsumerLagRecords.WithLabelValues(group, topic, "1")), float64(7); got != want {
		t.Errorf("lag_records partition 1 = %v, want %v", got, want)
	}
	if got, want := testutil.ToFloat64(metrics.ConsumerLagMaxRecords.WithLabelValues(group, topic)), float64(7); got != want {
		t.Errorf("lag_max_records = %v, want %v", got, want)
	}
	if got, want := testutil.ToFloat64(metrics.ConsumerInflightRecords.WithLabelValues(group, topic)), float64(3); got != want {
		t.Errorf("inflight_records = %v, want %v", got, want)
	}
}

func TestLagReporterSurvivesErrorsAndStops(t *testing.T) {
	client := &fakeLagClient{err: errors.New("broker unavailable")}
	reporter := newLagReporter(client, "g-errors", "trades-errors", nil, discardLogger())
	reporter.interval = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		reporter.Run(ctx)
		close(done)
	}()

	deadline := time.After(2 * time.Second)
	for client.callCount() < 2 {
		select {
		case <-deadline:
			cancel()
			t.Fatal("reporter stopped sampling after an error")
		case <-time.After(2 * time.Millisecond):
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reporter did not stop after context cancellation")
	}
}
