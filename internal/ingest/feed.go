package ingest

import (
	"bufio"
	"context"
	"io"
	"net"
	"sync"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/encoding/protodelim"
)

// Feed yields market data trades. Next blocks until a trade is available, the
// context is cancelled, or the feed is exhausted (returning io.EOF).
//
// Close must be safe to call concurrently with Next and more than once; it is
// used to unblock a pending Next during shutdown.
type Feed interface {
	Next(ctx context.Context) (*marketdatav1.Trade, error)
	Close() error
}

// ReaderFeed decodes length-delimited protobuf marketdata.v1.Trade messages
// from an io.Reader.
type ReaderFeed struct {
	r    *bufio.Reader
	stop io.Closer

	once     sync.Once
	closeErr error
}

// NewReaderFeed returns a Feed that reads from r. It does not close r.
func NewReaderFeed(r io.Reader) *ReaderFeed {
	return &ReaderFeed{r: bufio.NewReader(r)}
}

// NewReaderFeedCloser returns a Feed that reads from r and closes c on Close.
func NewReaderFeedCloser(r io.Reader, c io.Closer) *ReaderFeed {
	return &ReaderFeed{r: bufio.NewReader(r), stop: c}
}

func (f *ReaderFeed) Next(ctx context.Context) (*marketdatav1.Trade, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trade := &marketdatav1.Trade{}
	if err := protodelim.UnmarshalFrom(f.r, trade); err != nil {
		return nil, err
	}
	return trade, nil
}

func (f *ReaderFeed) Close() error {
	f.once.Do(func() {
		if f.stop != nil {
			f.closeErr = f.stop.Close()
		}
	})
	return f.closeErr
}

// DialFeed connects to a market feed at addr and returns a ReaderFeed backed by
// the connection.
func DialFeed(ctx context.Context, network, addr string) (*ReaderFeed, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return NewReaderFeedCloser(conn, conn), nil
}

// MultiFeed fans in several feeds. Next returns trades from any of them and
// returns io.EOF once every underlying feed is exhausted.
type MultiFeed struct {
	feeds []Feed

	once      sync.Once
	trades    chan feedResult
	remaining int
}

type feedResult struct {
	trade *marketdatav1.Trade
	err   error
}

// NewMultiFeed returns a Feed that merges the provided feeds.
func NewMultiFeed(feeds ...Feed) *MultiFeed {
	return &MultiFeed{
		feeds:     feeds,
		trades:    make(chan feedResult, len(feeds)),
		remaining: len(feeds),
	}
}

func (f *MultiFeed) start(ctx context.Context) {
	f.once.Do(func() {
		for _, feed := range f.feeds {
			go f.pump(ctx, feed)
		}
	})
}

func (f *MultiFeed) pump(ctx context.Context, feed Feed) {
	for {
		trade, err := feed.Next(ctx)
		select {
		case f.trades <- feedResult{trade: trade, err: err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func (f *MultiFeed) Next(ctx context.Context) (*marketdatav1.Trade, error) {
	f.start(ctx)

	for f.remaining > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case res := <-f.trades:
			if res.err != nil {
				if res.err != io.EOF {
					f.Close()
					return nil, res.err
				}
				f.remaining--
				continue
			}
			return res.trade, nil
		}
	}
	return nil, io.EOF
}

func (f *MultiFeed) Close() error {
	var firstErr error
	for _, feed := range f.feeds {
		if err := feed.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
