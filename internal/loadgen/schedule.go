package loadgen

import (
	"context"
	"fmt"
	"math"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

// Shape selects how the offered rate varies over the measured window.
type Shape string

const (
	// ShapeSteady emits at a constant rate.
	ShapeSteady Shape = "steady"
	// ShapeRamp raises the rate linearly from 20% to 100% of the target.
	ShapeRamp Shape = "ramp"
	// ShapeBurst emits each second's records in a 250ms burst, then idles.
	ShapeBurst Shape = "burst"
)

// ParseShape validates a shape name.
func ParseShape(value string) (Shape, error) {
	switch Shape(value) {
	case ShapeSteady, ShapeRamp, ShapeBurst:
		return Shape(value), nil
	default:
		return "", fmt.Errorf("loadgen: unknown shape %q (want steady|ramp|burst)", value)
	}
}

// rampStart is the fraction of the target rate at the beginning of a ramp.
const rampStart = 0.2

// burstDuty is the fraction of each second that carries records in burst mode.
const burstDuty = 0.25

// ScheduleConfig describes the virtual clock and the record budget.
type ScheduleConfig struct {
	// Start is the RFC3339 virtual clock anchor for the first measured record.
	Start time.Time
	// Rate is the nominal records-per-second target.
	Rate int
	// Shape selects the offered-rate profile.
	Shape Shape
	// Count is the measured record budget. Mutually exclusive with Duration.
	Count int64
	// Duration is the measured window. Mutually exclusive with Count.
	Duration time.Duration
	// Warmup is pre-roll emitted just before Start. Warmup records are produced
	// and reconciled but excluded from the measured throughput window.
	Warmup time.Duration
}

// Schedule computes intended send times on a virtual clock. Intended times are
// a pure function of the config, so the emitted stream is identical regardless
// of scheduling jitter.
type Schedule struct {
	cfg       ScheduleConfig
	warmupN   int64
	measuredN int64
	window    time.Duration
	spacing   time.Duration
}

// NewSchedule validates cfg and precomputes the record budget.
func NewSchedule(cfg ScheduleConfig) (*Schedule, error) {
	if cfg.Rate < 1 {
		return nil, fmt.Errorf("loadgen: rate must be >= 1, got %d", cfg.Rate)
	}
	if cfg.Count <= 0 && cfg.Duration <= 0 {
		return nil, fmt.Errorf("loadgen: one of count or duration is required")
	}
	if cfg.Warmup < 0 {
		return nil, fmt.Errorf("loadgen: warmup must be >= 0")
	}
	if _, err := ParseShape(string(cfg.Shape)); err != nil {
		return nil, err
	}

	rate := float64(cfg.Rate)
	var measuredN int64
	var window time.Duration

	switch cfg.Shape {
	case ShapeRamp:
		// Average rate over a full ramp is (rampStart+1)/2 of the target.
		avg := rate * (1 + rampStart) / 2
		if cfg.Count > 0 {
			measuredN = cfg.Count
			window = time.Duration(float64(measuredN) / avg * float64(time.Second))
		} else {
			window = cfg.Duration
			measuredN = int64(math.Round(avg * cfg.Duration.Seconds()))
		}
	default:
		if cfg.Count > 0 {
			measuredN = cfg.Count
			window = time.Duration(float64(measuredN) / rate * float64(time.Second))
		} else {
			window = cfg.Duration
			measuredN = int64(math.Round(rate * cfg.Duration.Seconds()))
		}
	}
	if measuredN < 1 {
		measuredN = 1
	}
	if window <= 0 {
		window = time.Duration(float64(measuredN) / rate * float64(time.Second))
	}

	warmupN := int64(math.Round(rate * cfg.Warmup.Seconds()))
	if cfg.Warmup <= 0 {
		warmupN = 0
	}

	return &Schedule{
		cfg:       cfg,
		warmupN:   warmupN,
		measuredN: measuredN,
		window:    window,
		spacing:   time.Duration(float64(time.Second) / rate),
	}, nil
}

// WarmupCount is the number of pre-roll records.
func (s *Schedule) WarmupCount() int64 { return s.warmupN }

// MeasuredCount is the number of records inside the measured window.
func (s *Schedule) MeasuredCount() int64 { return s.measuredN }

// Total is the number of records the schedule will emit.
func (s *Schedule) Total() int64 { return s.warmupN + s.measuredN }

// Origin is the virtual time of the first record (Start minus warmup).
func (s *Schedule) Origin() time.Time { return s.cfg.Start.Add(-s.cfg.Warmup) }

// Start is the virtual time of the first measured record.
func (s *Schedule) Start() time.Time { return s.cfg.Start }

// IntendedAt returns the virtual send time of the i-th record in emission order.
func (s *Schedule) IntendedAt(i int64) time.Time {
	if i < s.warmupN {
		// Back-fill warmup so the last warmup record lands one spacing before
		// Start and the measured window begins exactly on the anchor.
		back := time.Duration(s.warmupN-i) * s.spacing
		return s.cfg.Start.Add(-back)
	}

	j := i - s.warmupN
	start := s.cfg.Start

	switch s.cfg.Shape {
	case ShapeRamp:
		return start.Add(rampOffset(j, s.measuredN, s.window))
	case ShapeBurst:
		return start.Add(burstOffset(j, int64(s.cfg.Rate)))
	default:
		return start.Add(time.Duration(j) * s.spacing)
	}
}

// rampOffset is the inverse of the cumulative ramp curve: the fraction of the
// window in which j records have been offered.
func rampOffset(j, total int64, window time.Duration) time.Duration {
	if total <= 0 {
		return 0
	}
	frac := float64(j) / float64(total)
	u := (-rampStart + math.Sqrt(rampStart*rampStart+(1-rampStart*rampStart)*frac)) / (1 - rampStart)
	if u < 0 {
		u = 0
	}
	if u > 1 {
		u = 1
	}
	return time.Duration(u * float64(window))
}

// burstOffset packs each second's records into the first burstDuty of a second.
func burstOffset(j, rate int64) time.Duration {
	if rate < 1 {
		rate = 1
	}
	cycle := j / rate
	pos := j % rate
	burst := time.Duration(float64(pos) / float64(rate) * burstDuty * float64(time.Second))
	return time.Duration(cycle)*time.Second + burst
}

// Slip records one intended-vs-actual send. Delay is positive when the record
// was emitted late and negative when it was emitted early.
type Slip struct {
	Seq      uint64        `json:"seq"`
	Intended time.Time     `json:"intended"`
	Actual   time.Time     `json:"actual"`
	Delay    time.Duration `json:"-"`
	DelayNS  int64         `json:"delay_ns"`
}

// Stats summarizes one scheduled run.
type Stats struct {
	Produced   int64
	Sent       int64
	Failed     int64
	Slips      []Slip
	Series     map[int64]int64
	StartedAt  time.Time
	FinishedAt time.Time
}

// Sink delivers one record. Implementations may block waiting for a feed to
// connect; returning an error marks the record failed but does not stop the
// schedule unless ctx is done.
type Sink func(ctx context.Context, trade *marketdatav1.Trade) error

// Scheduler paces a generator against absolute deadlines. It never sleeps by a
// fixed interval: every record has an absolute deadline derived from a single
// anchor, so a late record is caught up rather than pushing the whole stream
// back (no sleep drift).
type Scheduler struct {
	sched *Schedule
	gen   *Generator

	// now and sleep are injectable for tests.
	now   func() time.Time
	sleep func(time.Duration)

	anchorReal    time.Time
	anchorVirtual time.Time
	started       bool
	next          int64
	onSlip        func(Slip)
}

// NewScheduler binds a schedule to a generator.
func NewScheduler(sched *Schedule, gen *Generator) *Scheduler {
	return &Scheduler{
		sched: sched,
		gen:   gen,
		now:   time.Now,
		sleep: time.Sleep,
	}
}

// OnSlip installs a streaming callback for slips. When set, slips are handed to
// the callback instead of being accumulated in Stats, which keeps memory flat
// for long runs.
func (s *Scheduler) OnSlip(fn func(Slip)) { s.onSlip = fn }

// Run emits every record in the schedule, calling sink for each. It returns
// once the schedule is exhausted or ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context, sink Sink) (Stats, error) {
	stats := Stats{Series: make(map[int64]int64)}
	if !s.started {
		s.started = true
		s.anchorVirtual = s.sched.Origin()
		s.anchorReal = s.now()
		stats.StartedAt = s.anchorReal
	}

	total := s.sched.Total()
	for s.next < total {
		if err := ctx.Err(); err != nil {
			stats.FinishedAt = s.now()
			return stats, err
		}

		i := s.next
		intended := s.sched.IntendedAt(i)
		deadline := s.anchorReal.Add(intended.Sub(s.anchorVirtual))

		if wait := deadline.Sub(s.now()); wait > 0 {
			s.sleep(wait)
		}
		actual := s.now()

		trade := s.gen.Next(intended)
		slip := Slip{
			Seq:      trade.GetSeq(),
			Intended: intended,
			Actual:   actual,
			Delay:    actual.Sub(deadline),
			DelayNS:  int64(actual.Sub(deadline)),
		}
		if s.onSlip != nil {
			s.onSlip(slip)
		} else {
			stats.Slips = append(stats.Slips, slip)
		}

		stats.Produced++
		if err := sink(ctx, trade); err != nil {
			stats.Failed++
			if ctx.Err() != nil {
				stats.FinishedAt = s.now()
				return stats, ctx.Err()
			}
		} else {
			stats.Sent++
			stats.Series[actual.Unix()]++
		}
		s.next++
	}

	stats.FinishedAt = s.now()
	return stats, nil
}
