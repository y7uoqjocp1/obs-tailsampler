package policy

import (
	"encoding/json"
	"fmt"
)

type latency struct {
	minMS int64
}

func init() {
	Register("latency", newLatency)
}

func newLatency(params json.RawMessage) (Policy, error) {
	cfg := struct {
		MinMS int64 `json:"min_ms"`
	}{}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &cfg); err != nil {
			return nil, fmt.Errorf("latency params: %w", err)
		}
	}
	if cfg.MinMS <= 0 {
		return nil, fmt.Errorf("latency min_ms must be positive, got %d", cfg.MinMS)
	}
	return &latency{minMS: cfg.MinMS}, nil
}

func (l *latency) Name() string { return "latency" }

// Keep retains traces with at least one span slower than the threshold.
// Long traces are rare and usually carry the interesting queues and retries.
func (l *latency) Keep(t *Trace) bool {
	return t.MaxDurationMS() >= l.minMS
}
