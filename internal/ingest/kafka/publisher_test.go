package kafka

import (
	"context"
	"testing"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

func TestNewPublisherValidatesConfig(t *testing.T) {
	if _, err := NewPublisher(nil, "trades"); err == nil {
		t.Error("NewPublisher with no brokers returned nil error")
	}
	if _, err := NewPublisher([]string{"localhost:9092"}, ""); err == nil {
		t.Error("NewPublisher with no topic returned nil error")
	}
}

func TestPublishRejectsEmptySymbol(t *testing.T) {
	p := &Publisher{}
	if err := p.Publish(context.Background(), &marketdatav1.Trade{}); err == nil {
		t.Error("Publish with empty symbol returned nil error")
	}
}
