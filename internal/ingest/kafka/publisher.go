// Package kafka provides a Kafka-backed ingest.Publisher.
package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"github.com/kungpaugasol/apex-stream/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Producer identity headers. run_id identifies one ingestion run (process) and
// seq is a monotonically increasing sequence number within that run. Together
// they let downstream sinks recognise an exact-event replay.
const (
	RunIDHeader = "run_id"
	SeqHeader   = "seq"
)

// Publisher publishes protobuf-encoded trades to a Kafka topic, keyed by symbol.
type Publisher struct {
	client *kgo.Client
	topic  string
	runID  string
	seq    atomic.Uint64
}

// NewPublisher creates a Publisher for topic using the given broker addresses.
// Additional client options may be supplied and are applied after the defaults.
// When no run ID is configured the publisher generates a random one so events
// still carry a stable identity within the process's lifetime.
func NewPublisher(brokers []string, topic string, opts ...kgo.Opt) (*Publisher, error) {
	return NewPublisherWithRunID(brokers, topic, "", opts...)
}

// NewPublisherWithRunID is NewPublisher with an explicit run ID, typically read
// from configuration so operators control event identity across restarts.
func NewPublisherWithRunID(brokers []string, topic, runID string, opts ...kgo.Opt) (*Publisher, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	if topic == "" {
		return nil, errors.New("kafka: no topic configured")
	}
	if runID == "" {
		runID = newRunID()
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
	return &Publisher{client: client, topic: topic, runID: runID}, nil
}

// RunID returns the identity stamped on every record produced by this Publisher.
func (p *Publisher) RunID() string { return p.runID }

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

	// Stamp deterministic identity before marshalling so the encoded message
	// carries the same run_id/seq as the record headers.
	seq := p.seq.Add(1)
	trade.RunId = p.runID
	trade.Seq = seq

	producedAt := strconv.FormatInt(time.Now().UnixNano(), 10)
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
			{Key: RunIDHeader, Value: []byte(p.runID)},
			{Key: SeqHeader, Value: []byte(strconv.FormatUint(seq, 10))},
			{Key: metrics.ProducedAtHeader, Value: []byte(producedAt)},
		},
	}, nil
}

// newRunID returns a random 128-bit identifier. It falls back to a nanosecond
// timestamp if the system entropy source is unavailable.
func newRunID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 16)
}

// Close flushes and closes the underlying client.
func (p *Publisher) Close() error {
	p.client.Close()
	return nil
}
