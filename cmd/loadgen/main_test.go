package main

import (
	"testing"
	"time"
)

func TestParseOptionsRejectsBothDurationAndCountFlags(t *testing.T) {
	if _, err := parseOptions([]string{"--duration", "1s", "--count", "5"}); err == nil {
		t.Fatal("expected --duration with --count to be rejected")
	}
}

func TestParseOptionsRequiresABudget(t *testing.T) {
	t.Setenv("APEX_LOADGEN_DURATION", "")
	t.Setenv("APEX_LOADGEN_COUNT", "")
	if _, err := parseOptions(nil); err == nil {
		t.Fatal("expected missing duration and count to be rejected")
	}
}

func TestParseOptionsAcceptsDuration(t *testing.T) {
	t.Setenv("APEX_LOADGEN_COUNT", "")
	opts, err := parseOptions([]string{"--duration", "10s"})
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	if opts.Duration != 10*time.Second || opts.Count != 0 {
		t.Fatalf("duration/count = %s/%d, want 10s/0", opts.Duration, opts.Count)
	}
}

// Compose still supplies both values via the environment; count takes
// precedence so the Phase 2 harness keeps working.
func TestParseOptionsAllowsEnvCountWithDuration(t *testing.T) {
	t.Setenv("APEX_LOADGEN_COUNT", "240000")
	t.Setenv("APEX_LOADGEN_DURATION", "120s")
	opts, err := parseOptions(nil)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	if opts.Count != 240000 {
		t.Fatalf("count = %d, want 240000", opts.Count)
	}
}
