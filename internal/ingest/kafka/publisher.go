// Package kafka provides a Kafka-backed ingest.Publisher.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Publisher publishes protobuf-encoded trades to a Kafka topic, keyed by symbol.
type Publisher struct {
	client *kgo.Client
	topic  string
}

// NewPublisher creates a Publisher for topic using the given broker addresses.
// Additional client options may be supplied and are applied after the defaults.
func NewPublisher(brokers []string, topic string, opts ...kgo.Opt) (*Publisher, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	if topic == "" {
		return nil, errors.New("kafka: no topic configured")
	}

	base := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
	}
	client, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka: create client: %w", err)
	}
	return &Publisher{client: client, topic: topic}, nil
}

// Publish encodes trade as protobuf and produces it to the configured topic.
func (p *Publisher) Publish(ctx context.Context, trade *marketdatav1.Trade) error {
	return p.PublishBatch(ctx, []*marketdatav1.Trade{trade})
}

// PublishBatch encodes trades as protobuf and produces them to the configured
// topic in a single produce request, keyed by symbol.
func (p *Publisher) PublishBatch(ctx context.Context, trades []*marketdatav1.Trade) error {
	if len(trades) == 0 {
		return nil
	}
	records := make([]*kgo.Record, 0, len(trades))
	for _, trade := range trades {
		record, err := p.newRecord(trade)
		if err != nil {
			return err
		}
		records = append(records, record)
	}
	return p.client.ProduceSync(ctx, records...).FirstErr()
}

func (p *Publisher) newRecord(trade *marketdatav1.Trade) (*kgo.Record, error) {
	if trade.GetSymbol() == "" {
		return nil, errors.New("kafka: trade has empty symbol")
	}
	value, err := proto.Marshal(trade)
	if err != nil {
		return nil, fmt.Errorf("kafka: marshal trade: %w", err)
	}
	return &kgo.Record{
		Topic: p.topic,
		Key:   []byte(trade.GetSymbol()),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/x-protobuf")},
			{Key: metrics.ProducedAtHeader, Value: []byte(strconv.FormatInt(time.Now().UnixNano(), 10))},
		},
	}, nil
}

// Close flushes and closes the underlying client.
func (p *Publisher) Close() error {
	p.client.Close()
	return nil
}
