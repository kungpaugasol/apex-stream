package kafka

import (
	"context"
	"strconv"
	"testing"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

func TestNewPublisherValidatesConfig(t *testing.T) {
	if _, err := NewPublisher(nil, "trades"); err == nil {
		t.Error("NewPublisher with no brokers returned nil error")
	}
	if _, err := NewPublisher([]string{"localhost:9092"}, ""); err == nil {
		t.Error("NewPublisher with no topic returned nil error")
	}
}

func TestNewPublisherRunID(t *testing.T) {
	p, err := NewPublisherWithRunID([]string{"localhost:9092"}, "trades", "run-x")
	if err != nil {
		t.Fatalf("NewPublisherWithRunID: %v", err)
	}
	defer p.Close()
	if got, want := p.RunID(), "run-x"; got != want {
		t.Errorf("RunID() = %q, want %q", got, want)
	}

	generated, err := NewPublisher([]string{"localhost:9092"}, "trades")
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	defer generated.Close()
	if generated.RunID() == "" {
		t.Error("NewPublisher generated an empty run ID")
	}
}

func TestPublishRejectsEmptySymbol(t *testing.T) {
	p := &Publisher{}
	if err := p.Publish(context.Background(), &marketdatav1.Trade{}); err == nil {
		t.Error("Publish with empty symbol returned nil error")
	}
}

func TestNewRecordStampsIdentity(t *testing.T) {
	p := &Publisher{topic: "trades", runID: "run-1"}
	trade := &marketdatav1.Trade{Symbol: "AAPL", Price: 100.5, Quantity: 10}

	record, err := p.newRecord(trade)
	if err != nil {
		t.Fatalf("newRecord: %v", err)
	}

	// The stamped identity is visible on the in-memory trade and in the encoded
	// message so consumers reconstruct the same key.
	if got, want := trade.GetRunId(), "run-1"; got != want {
		t.Errorf("trade RunId = %q, want %q", got, want)
	}
	if got, want := trade.GetSeq(), uint64(1); got != want {
		t.Errorf("trade Seq = %d, want %d", got, want)
	}

	decoded := &marketdatav1.Trade{}
	if err := proto.Unmarshal(record.Value, decoded); err != nil {
		t.Fatalf("unmarshal record: %v", err)
	}
	if got, want := decoded.GetRunId(), "run-1"; got != want {
		t.Errorf("decoded RunId = %q, want %q", got, want)
	}
	if got, want := decoded.GetSeq(), uint64(1); got != want {
		t.Errorf("decoded Seq = %d, want %d", got, want)
	}

	if got, want := headerValue(record.Headers, RunIDHeader), "run-1"; got != want {
		t.Errorf("header %s = %q, want %q", RunIDHeader, got, want)
	}
	if got, want := headerValue(record.Headers, SeqHeader), "1"; got != want {
		t.Errorf("header %s = %q, want %q", SeqHeader, got, want)
	}
	producedAt, err := strconv.ParseInt(headerValue(record.Headers, metrics.ProducedAtHeader), 10, 64)
	if err != nil || producedAt <= 0 {
		t.Errorf("header %s = %q, want positive Unix nanos", metrics.ProducedAtHeader, headerValue(record.Headers, metrics.ProducedAtHeader))
	}
}

func TestNewRecordIncrementsSeq(t *testing.T) {
	p := &Publisher{topic: "trades", runID: "run-1"}
	for want := uint64(1); want <= 3; want++ {
		record, err := p.newRecord(&marketdatav1.Trade{Symbol: "AAPL"})
		if err != nil {
			t.Fatalf("newRecord: %v", err)
		}
		decoded := &marketdatav1.Trade{}
		if err := proto.Unmarshal(record.Value, decoded); err != nil {
			t.Fatalf("unmarshal record: %v", err)
		}
		if got := decoded.GetSeq(); got != want {
			t.Errorf("Seq = %d, want %d", got, want)
		}
	}
}

func headerValue(headers []kgo.RecordHeader, key string) string {
	for _, header := range headers {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}
