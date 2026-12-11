// Package loadgen produces a deterministic market-data record stream and an
// open-loop scheduler that paces it against absolute deadlines.
//
// Determinism is the point: for a fixed seed, start time, and flag set, the
// generator emits the same bytes in the same order on every run, independent of
// how fast the host happens to be. The scheduler is the only thing that touches
// the wall clock, and it records the intended-vs-actual slip for every record.
package loadgen

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// GeneratorConfig configures a deterministic record generator.
type GeneratorConfig struct {
	// Seed is the only entropy source. Same seed, same stream.
	Seed int64
	// Symbols are explicit symbol names. When empty, SymbolCount generated names
	// (SYM0000, SYM0001, ...) are used instead.
	Symbols []string
	// SymbolCount is the number of generated symbols when Symbols is empty.
	SymbolCount int
	// Partitions is recorded as run metadata and drives the symbol-to-partition
	// mapping used by the manifest scenario hash.
	Partitions int
	// RunID overrides the deterministic run identity derived from the seed.
	RunID string
}

// Generator emits trades whose symbol walk, price walk, and quantities are a
// pure function of the seed. Callers must call Next in order; it is not safe
// for concurrent use.
type Generator struct {
	rng    *rand.Rand
	names  []string
	prices []float64
	runID  string
	next   uint64
}

// NewGenerator validates cfg and pre-seeds the per-symbol price walk.
func NewGenerator(cfg GeneratorConfig) (*Generator, error) {
	if cfg.Partitions < 1 {
		return nil, fmt.Errorf("loadgen: partitions must be >= 1, got %d", cfg.Partitions)
	}

	names := cfg.Symbols
	if len(names) == 0 {
		if cfg.SymbolCount < 1 {
			return nil, fmt.Errorf("loadgen: symbols must be >= 1, got %d", cfg.SymbolCount)
		}
		names = make([]string, cfg.SymbolCount)
		for i := range names {
			names[i] = fmt.Sprintf("SYM%04d", i)
		}
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	prices := make([]float64, len(names))
	for i := range prices {
		prices[i] = 50 + rng.Float64()*250
	}

	runID := cfg.RunID
	if runID == "" {
		runID = deriveRunID(cfg.Seed, names, cfg.Partitions)
	}

	return &Generator{
		rng:    rng,
		names:  names,
		prices: prices,
		runID:  runID,
	}, nil
}

// RunID returns the identity stamped on every record this generator emits. The
// ingest publisher may reassign its own producer identity; this value keeps the
// raw loadgen stream self-describing and reproducible.
func (g *Generator) RunID() string { return g.runID }

// Next returns the next trade. at is the intended send time on the virtual
// clock; it becomes the record timestamp, so timestamps do not depend on how
// late the scheduler actually ran.
func (g *Generator) Next(at time.Time) *marketdatav1.Trade {
	idx := int(g.next % uint64(len(g.names)))

	price := g.prices[idx]
	price += (g.rng.Float64() - 0.5) * price * 0.001
	if price < 0.01 {
		price = 0.01
	}
	g.prices[idx] = price

	quantity := 1 + g.rng.Int63n(1000)
	g.next++

	return &marketdatav1.Trade{
		Symbol:    g.names[idx],
		Price:     math.Round(price*100) / 100,
		Quantity:  quantity,
		Timestamp: timestamppb.New(at.UTC()),
		RunId:     g.runID,
		Seq:       g.next,
	}
}

// deriveRunID returns a stable 128-bit identity for the seed/symbol/partition
// triple so a replayed stream carries the same run id.
func deriveRunID(seed int64, names []string, partitions int) string {
	h := sha256.New()
	fmt.Fprintf(h, "seed=%d;partitions=%d;", seed, partitions)
	for _, name := range names {
		h.Write([]byte(name))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}
