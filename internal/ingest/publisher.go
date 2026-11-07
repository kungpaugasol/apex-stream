package ingest

import (
	"context"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

// Publisher delivers trades to a downstream sink, such as a Kafka topic.
type Publisher interface {
	Publish(ctx context.Context, trade *marketdatav1.Trade) error
	Close() error
}

// BatchPublisher is a Publisher that can deliver several trades in one call.
// The worker uses it automatically when the publisher implements it.
type BatchPublisher interface {
	Publisher
	PublishBatch(ctx context.Context, trades []*marketdatav1.Trade) error
}
