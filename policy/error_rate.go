package policy

import (
	"encoding/json"
	"fmt"
)

type errorRate struct {
	threshold float64
	minSpans  int
}

func init() {
	Register("error_rate", newErrorRate)
}

func newErrorRate(params json.RawMessage) (Policy, error) {
	cfg := struct {
		Threshold float64 `json:"threshold"`
		MinSpans  int     `json:"min_spans"`
	}{Threshold: 0.1, MinSpans: 2}
	if len(params) > 0 {
		if err := json.Unmarshal(params, &cfg); err != nil {
			return nil, fmt.Errorf("error_rate params: %w", err)
		}
	}
	if cfg.Threshold <= 0 || cfg.Threshold > 1 {
		return nil, fmt.Errorf("error_rate threshold must be within (0,1], got %v", cfg.Threshold)
	}
	if cfg.MinSpans < 1 {
		return nil, fmt.Errorf("error_rate min_spans must be at least 1")
	}
	return &errorRate{threshold: cfg.Threshold, minSpans: cfg.MinSpans}, nil
}

func (e *errorRate) Name() string { return "error_rate" }

// Keep retains traces whose share of failed spans reaches the threshold.
func (e *errorRate) Keep(t *Trace) bool {
	if len(t.Spans) < e.minSpans {
		return false
	}
	return t.ErrorRatio() >= e.threshold
}
