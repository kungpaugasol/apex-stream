package loadgen

import (
	"context"
	"testing"
	"time"

	marketdatav1 "github.com/kungpaugasol/apex-stream/internal/marketdata/v1"
)

func TestSteadyScheduleSpacing(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sched := mustSchedule(t, ScheduleConfig{Start: start, Rate: 10, Shape: ShapeSteady, Count: 4})
	if got := sched.Total(); got != 4 {
		t.Fatalf("total = %d, want 4", got)
	}
	spacing := 100 * time.Millisecond
	for i := int64(0); i < 4; i++ {
		want := start.Add(time.Duration(i) * spacing)
		if got := sched.IntendedAt(i); !got.Equal(want) {
			t.Errorf("IntendedAt(%d) = %s, want %s", i, got, want)
		}
	}
}

func TestWarmupAnchorsMeasuredWindow(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sched := mustSchedule(t, ScheduleConfig{
		Start: start, Rate: 10, Shape: ShapeSteady, Count: 5, Warmup: time.Second,
	})
	if got, want := sched.WarmupCount(), int64(10); got != want {
		t.Fatalf("warmup count = %d, want %d", got, want)
	}
	if got, want := sched.Total(), int64(15); got != want {
		t.Fatalf("total = %d, want %d", got, want)
	}
	if got := sched.IntendedAt(0); !got.Equal(start.Add(-time.Second)) {
		t.Errorf("first warmup = %s, want %s", got, start.Add(-time.Second))
	}
	if got := sched.IntendedAt(sched.WarmupCount()); !got.Equal(start) {
		t.Errorf("first measured = %s, want %s", got, start)
	}
}

func TestRampScheduleIsMonotonicWithinWindow(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sched := mustSchedule(t, ScheduleConfig{Start: start, Rate: 100, Shape: ShapeRamp, Duration: time.Second})
	prev := sched.IntendedAt(0)
	if !prev.Equal(start) {
		t.Errorf("first ramp offset = %s, want %s", prev, start)
	}
	for i := int64(1); i < sched.Total(); i++ {
		at := sched.IntendedAt(i)
		if at.Before(prev) {
			t.Fatalf("ramp not monotonic at %d: %s < %s", i, at, prev)
		}
		prev = at
	}
	if last := sched.IntendedAt(sched.Total() - 1); last.After(start.Add(2 * time.Second)) {
		t.Errorf("ramp ran past its window: %s", last)
	}
}

func TestBurstSchedulePacksRecords(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const rate = 100
	sched := mustSchedule(t, ScheduleConfig{Start: start, Rate: rate, Shape: ShapeBurst, Duration: 2 * time.Second})

	// The first second's worth of records fits in the 250ms burst window.
	if got := sched.IntendedAt(rate - 1); got.After(start.Add(250 * time.Millisecond)) {
		t.Errorf("first burst ended at %s, want <= 250ms", got.Sub(start))
	}
	// The next second's records start one full cycle later.
	if got := sched.IntendedAt(rate); !got.Equal(start.Add(time.Second)) {
		t.Errorf("second burst started at %s, want 1s", got.Sub(start))
	}
}

// fakeClock lets the scheduler test reason about absolute deadlines.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }
func (c *fakeClock) sleep(d time.Duration) {
	if d > 0 {
		c.t = c.t.Add(d)
	}
}

func newTestScheduler(t *testing.T, scfg ScheduleConfig) (*Scheduler, *fakeClock) {
	t.Helper()
	sched := mustSchedule(t, scfg)
	gen := mustGenerator(t, GeneratorConfig{Seed: 1, SymbolCount: 2, Partitions: 1})
	s := NewScheduler(sched, gen)
	clock := &fakeClock{t: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
	s.now = clock.now
	s.sleep = clock.sleep
	return s, clock
}

func TestSchedulerUsesAbsoluteDeadlinesWithoutDrift(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s, clock := newTestScheduler(t, ScheduleConfig{Start: start, Rate: 10, Shape: ShapeSteady, Count: 5})

	// Simulate a slow first sink: consume 250ms of wall time, well past the
	// second and third deadlines.
	stats, err := s.Run(context.Background(), func(_ context.Context, trade *marketdatav1.Trade) error {
		if trade.GetSeq() == 1 {
			clock.t = clock.t.Add(250 * time.Millisecond)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Sent != 5 {
		t.Fatalf("sent = %d, want 5", stats.Sent)
	}

	// Deadlines are anchored once: record 4 is still due at anchor+300ms even
	// though records 2 and 3 were late. Its slip must therefore be 0, proving
	// the schedule caught up instead of drifting.
	wantDelays := []time.Duration{0, 150 * time.Millisecond, 50 * time.Millisecond, 0, 0}
	if len(stats.Slips) != len(wantDelays) {
		t.Fatalf("slips = %d, want %d", len(stats.Slips), len(wantDelays))
	}
	for i, want := range wantDelays {
		if got := stats.Slips[i].Delay; got != want {
			t.Errorf("slip[%d] = %s, want %s", i, got, want)
		}
	}
}

func TestSchedulerRecordsEverySlip(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s, _ := newTestScheduler(t, ScheduleConfig{Start: start, Rate: 100, Shape: ShapeSteady, Count: 20})
	stats, err := s.Run(context.Background(), func(context.Context, *marketdatav1.Trade) error { return nil })
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := len(stats.Slips); got != 20 {
		t.Fatalf("recorded %d slips, want 20", got)
	}
	for i, slip := range stats.Slips {
		if slip.Seq != uint64(i+1) {
			t.Errorf("slip[%d].seq = %d, want %d", i, slip.Seq, i+1)
		}
		if slip.DelayNS != int64(slip.Delay) {
			t.Errorf("slip[%d] delay mismatch: %d vs %d", i, slip.DelayNS, slip.Delay)
		}
	}
}

func TestSchedulerCountsFailures(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s, _ := newTestScheduler(t, ScheduleConfig{Start: start, Rate: 100, Shape: ShapeSteady, Count: 10})
	stats, err := s.Run(context.Background(), func(_ context.Context, trade *marketdatav1.Trade) error {
		if trade.GetSeq()%2 == 0 {
			return context.DeadlineExceeded
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Sent != 5 || stats.Failed != 5 {
		t.Fatalf("sent/failed = %d/%d, want 5/5", stats.Sent, stats.Failed)
	}
}

func TestNewScheduleRejectsBadConfig(t *testing.T) {
	if _, err := NewSchedule(ScheduleConfig{Rate: 0, Count: 1}); err == nil {
		t.Error("expected error for rate=0")
	}
	if _, err := NewSchedule(ScheduleConfig{Rate: 1}); err == nil {
		t.Error("expected error without count or duration")
	}
	if _, err := NewSchedule(ScheduleConfig{Rate: 1, Count: 1, Shape: "warp"}); err == nil {
		t.Error("expected error for unknown shape")
	}
}
