// Package consumers contains downstream writers fed by the ingestion worker.
package consumers

import (
	"context"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

// TradeWriter is a downstream sink for market data trades.
type TradeWriter interface {
	WriteTrade(ctx context.Context, trade *marketdatav1.Trade) error
	Close() error
}

// BatchTradeWriter is a TradeWriter that can persist several trades at once.
type BatchTradeWriter interface {
	TradeWriter
	WriteTrades(ctx context.Context, trades []*marketdatav1.Trade) error
}
