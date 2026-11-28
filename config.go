package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// Config is the on-disk proxy configuration.
type Config struct {
	Listen string `json:"listen"`
	// Upstream receives the OTLP/HTTP JSON that survives sampling.
	Upstream        string            `json:"upstream"`
	UpstreamHeaders map[string]string `json:"upstream_headers"`
	// DecisionWait is how long a trace is buffered before it is decided.
	DecisionWait Duration `json:"decision_wait"`
	// MaxSpansPerTrace forces an early decision for very large traces.
	MaxSpansPerTrace int `json:"max_spans_per_trace"`
	// MaxTraces bounds buffered traces; the oldest trace is flushed first.
	MaxTraces int `json:"max_traces"`
	// SampleRate keeps this share of traces that no policy selected.
	SampleRate float64        `json:"sample_rate"`
	Policies   []PolicyConfig `json:"policies"`
}

// PolicyConfig enables a registered policy with its JSON parameters.
type PolicyConfig struct {
	Name   string          `json:"name"`
	Params json.RawMessage `json:"params"`
}

// Duration unmarshals from strings such as "30s".
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var raw string
	if err := json.Unmarshal(b, &raw); err != nil {
		return fmt.Errorf("duration must be a string: %w", err)
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := &Config{
		Listen:           ":4318",
		DecisionWait:     Duration(30 * time.Second),
		MaxSpansPerTrace: 2000,
		MaxTraces:        20000,
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return cfg, cfg.validate()
}

func (c *Config) validate() error {
	if c.Upstream == "" {
		return fmt.Errorf("upstream is required")
	}
	if c.Listen == "" {
		return fmt.Errorf("listen is required")
	}
	if c.SampleRate < 0 || c.SampleRate > 1 {
		return fmt.Errorf("sample_rate must be within [0,1], got %v", c.SampleRate)
	}
	if c.SampleRate == 0 && len(c.Policies) == 0 {
		return fmt.Errorf("sample_rate is 0 and no policy is enabled: nothing would be forwarded")
	}
	if c.DecisionWait <= 0 {
		return fmt.Errorf("decision_wait must be positive")
	}
	if c.MaxSpansPerTrace <= 0 || c.MaxTraces <= 0 {
		return fmt.Errorf("max_spans_per_trace and max_traces must be positive")
	}
	return nil
}
