// Package policy holds the trace selection rules used by the sampler.
package policy

import (
	"encoding/json"
	"fmt"
	"sync"
)

// Code values from the OTLP status enum.
const (
	StatusUnset = 0
	StatusOK    = 1
	StatusError = 2
)

// Span is the reduced view of a span that policies may inspect.
type Span struct {
	Name       string
	StatusCode int
	DurationMS int64
	Attributes map[string]json.RawMessage
}

// Trace is one trace assembled by the proxy.
type Trace struct {
	TraceID string
	Spans   []*Span
}

// ErrorRatio is the share of spans carrying an error status.
func (t *Trace) ErrorRatio() float64 {
	if len(t.Spans) == 0 {
		return 0
	}
	errors := 0
	for _, s := range t.Spans {
		if s.StatusCode == StatusError {
			errors++
		}
	}
	return float64(errors) / float64(len(t.Spans))
}

// MaxDurationMS is the longest span duration in the trace.
func (t *Trace) MaxDurationMS() int64 {
	var max int64
	for _, s := range t.Spans {
		if s.DurationMS > max {
			max = s.DurationMS
		}
	}
	return max
}

// Policy votes on a completed trace. A single keep vote keeps the trace.
type Policy interface {
	Name() string
	Keep(*Trace) bool
}

type constructor func(json.RawMessage) (Policy, error)

var (
	mu       sync.RWMutex
	registry = map[string]constructor{}
)

// Register makes a policy name available to the configuration loader.
func Register(name string, c constructor) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := registry[name]; dup {
		panic("policy: duplicate registration for " + name)
	}
	registry[name] = c
}

// New builds the named policy from its JSON parameters.
func New(name string, params json.RawMessage) (Policy, error) {
	mu.RLock()
	c, ok := registry[name]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown policy %q", name)
	}
	return c(params)
}
