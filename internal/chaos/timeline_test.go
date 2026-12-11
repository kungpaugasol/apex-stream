package chaos

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestExecutorAppliesStepsInOrder(t *testing.T) {
	var (
		mu    sync.Mutex
		calls []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path+" "+strings.TrimSpace(string(body)))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	now := time.Unix(0, 0)
	var waits []time.Duration
	executor := NewExecutor(NewToxiproxy(server.URL))
	executor.Now = func() time.Time { return now }
	executor.Sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		now = now.Add(d)
		return nil
	}

	steps := []Step{
		{At: 0, Kind: StepDisable, Proxy: "redis", Comment: "disable redis"},
		{At: 10 * time.Millisecond, Kind: StepEnable, Proxy: "redis", Comment: "restore redis"},
	}
	if err := executor.Run(context.Background(), steps); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(waits) != 1 || waits[0] != 10*time.Millisecond {
		t.Fatalf("waits = %v, want one 10ms wait", waits)
	}
	if len(calls) != 2 {
		t.Fatalf("calls = %v, want 2", calls)
	}
	if !strings.Contains(calls[0], `"enabled":false`) {
		t.Errorf("first call = %q, want disable", calls[0])
	}
	if !strings.Contains(calls[1], `"enabled":true`) {
		t.Errorf("second call = %q, want enable", calls[1])
	}
}

func TestExecutorRunsCustomSteps(t *testing.T) {
	now := time.Unix(0, 0)
	var actions []string
	executor := NewExecutor(nil)
	executor.Now = func() time.Time { return now }
	executor.Sleep = func(_ context.Context, d time.Duration) error {
		now = now.Add(d)
		return nil
	}
	executor.Custom = func(_ context.Context, step Step) error {
		actions = append(actions, step.Action)
		return nil
	}
	steps := []Step{
		{At: 0, Kind: StepCustom, Action: ActionPoison, Params: map[string]string{"count": "3"}},
		{At: time.Second, Kind: StepCustom, Action: ActionKillController, For: time.Second},
	}
	if err := executor.Run(context.Background(), steps); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(actions) != 2 || actions[0] != ActionPoison || actions[1] != ActionKillController {
		t.Fatalf("actions = %v, want poison then kill-controller", actions)
	}
}

func TestExecutorHonorsCancellation(t *testing.T) {
	executor := NewExecutor(nil)
	executor.Custom = func(context.Context, Step) error {
		t.Fatal("custom step should not run after cancellation")
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := executor.Run(ctx, []Step{{At: 0, Kind: StepCustom, Action: ActionPoison}})
	if err == nil {
		t.Fatal("Run returned nil for a cancelled context")
	}
}
