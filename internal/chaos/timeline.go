package chaos

import (
	"context"
	"fmt"
	"time"
)

// CustomFunc handles a timeline step that is not a Toxiproxy operation, such as
// producing a poison record or restarting the KRaft controller leader. It is
// injected by the caller so the executor stays free of Docker and Kafka
// dependencies.
type CustomFunc func(ctx context.Context, step Step) error

// Executor replays a compiled timeline against a Toxiproxy instance. Time is
// injectable so the scheduling behaviour can be tested without sleeping.
type Executor struct {
	// Toxi is the proxy client. Required for network steps.
	Toxi *Toxiproxy
	// Custom handles StepCustom actions.
	Custom CustomFunc
	// Now and Sleep are injectable; defaults are time.Now and a context-aware
	// timer.
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error
	// Logf receives one line per applied step. Optional.
	Logf func(format string, args ...any)
}

// NewExecutor returns an executor bound to a Toxiproxy client.
func NewExecutor(toxi *Toxiproxy) *Executor {
	return &Executor{Toxi: toxi}
}

// Run applies every step in order, waiting until each step's offset relative to
// the start of Run. Steps must be sorted (Compile does this). It stops on the
// first error or when ctx is cancelled.
func (e *Executor) Run(ctx context.Context, steps []Step) error {
	now := e.Now
	if now == nil {
		now = time.Now
	}
	sleep := e.Sleep
	if sleep == nil {
		sleep = sleepContext
	}
	logf := e.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}

	start := now()
	for _, step := range steps {
		target := start.Add(step.At)
		if wait := target.Sub(now()); wait > 0 {
			if err := sleep(ctx, wait); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		logf("chaos: +%s %s", step.At, step.Comment)
		if err := e.apply(ctx, step); err != nil {
			return fmt.Errorf("chaos: step +%s (%s): %w", step.At, step.Comment, err)
		}
	}
	return nil
}

func (e *Executor) apply(ctx context.Context, step Step) error {
	switch step.Kind {
	case StepDisable, StepEnable, StepAddToxic, StepRemoveToxic:
		if e.Toxi == nil {
			return fmt.Errorf("%s requires a toxiproxy client", step.Comment)
		}
	}
	switch step.Kind {
	case StepDisable:
		return e.Toxi.Disable(ctx, step.Proxy)
	case StepEnable:
		return e.Toxi.Enable(ctx, step.Proxy)
	case StepAddToxic:
		if step.Toxic == nil {
			return fmt.Errorf("add-toxic step has no toxic")
		}
		return e.Toxi.AddToxic(ctx, step.Proxy, *step.Toxic)
	case StepRemoveToxic:
		if step.Toxic == nil {
			return fmt.Errorf("remove-toxic step has no toxic")
		}
		return e.Toxi.RemoveToxic(ctx, step.Proxy, step.Toxic.Name)
	case StepCustom:
		if e.Custom == nil {
			return fmt.Errorf("no custom handler registered for %q", step.Action)
		}
		return e.Custom(ctx, step)
	default:
		return fmt.Errorf("unknown step kind %d", step.Kind)
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
