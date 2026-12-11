// Package chaos parses failure-injection scenario YAML and drives a Toxiproxy
// instance through a scripted timeline. It is the deterministic backbone of the
// Phase 4 failure suite: scenarios are data, not shell, so a run can be replayed
// from the YAML plus a fixed load generator seed.
package chaos

import (
	"fmt"
	"time"

	"go.yaml.in/yaml/v3"
)

// Duration is a time.Duration that decodes from a Go duration string such as
// "30s" or "1m30s". Using a named type keeps scenario files readable without
// giving up type safety in Go.
type Duration time.Duration

// Duration returns the underlying time.Duration.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

// String renders the duration in Go's canonical form.
func (d Duration) String() string { return time.Duration(d).String() }

// UnmarshalYAML decodes either a string duration ("200ms") or an integer
// number of nanoseconds.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode && node.Tag == "!!int" {
		var n int64
		if err := node.Decode(&n); err != nil {
			return err
		}
		*d = Duration(time.Duration(n))
		return nil
	}
	var s string
	if err := node.Decode(&s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("chaos: parse duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalYAML renders the duration as a string so resolved scenarios stay
// readable when written to an artifact.
func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}
