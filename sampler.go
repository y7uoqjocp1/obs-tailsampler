package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/y7uoqjocp1/obs-tailsampler/policy"
)

// Wire types: only the span-level fields the sampler needs are typed, the
// resource and scope blocks are carried through untouched.
type otlpSpan struct {
	TraceID           string          `json:"traceId"`
	SpanID            string          `json:"spanId"`
	Name              string          `json:"name,omitempty"`
	Kind              *int            `json:"kind,omitempty"`
	StartTimeUnixNano string          `json:"startTimeUnixNano,omitempty"`
	EndTimeUnixNano   string          `json:"endTimeUnixNano,omitempty"`
	Attributes        json.RawMessage `json:"attributes,omitempty"`
	Status            json.RawMessage `json:"status,omitempty"`
}

type otlpScope struct {
	Scope json.RawMessage `json:"scope,omitempty"`
	Spans []otlpSpan      `json:"spans"`
}

type otlpResource struct {
	Resource   json.RawMessage `json:"resource,omitempty"`
	ScopeSpans []otlpScope     `json:"scopeSpans"`
}

type otlpPayload struct {
	ResourceSpans []otlpResource `json:"resourceSpans"`
}

type entry struct {
	resource json.RawMessage
	scope    json.RawMessage
	span     otlpSpan
	reduced  *policy.Span
}

type traceBuf struct {
	first   time.Time
	entries []entry
}

// Sampler buffers spans per trace and forwards the traces that survive.
type Sampler struct {
	cfg      *Config
	policies []policy.Policy
	client   *http.Client

	mu     sync.Mutex
	traces map[string]*traceBuf
}

func NewSampler(cfg *Config) (*Sampler, error) {
	policies := make([]policy.Policy, 0, len(cfg.Policies))
	for _, pc := range cfg.Policies {
		p, err := policy.New(pc.Name, pc.Params)
		if err != nil {
			return nil, fmt.Errorf("policy %q: %w", pc.Name, err)
		}
		policies = append(policies, p)
	}
	return &Sampler{
		cfg:      cfg,
		policies: policies,
		client:   &http.Client{Timeout: 10 * time.Second},
		traces:   map[string]*traceBuf{},
	}, nil
}

// Run flushes expired traces until ctx is cancelled.
func (s *Sampler) Run(ctx context.Context) {
	interval := time.Duration(s.cfg.DecisionWait) / 4
	if interval < 100*time.Millisecond {
		interval = 100 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.FlushAll()
			return
		case <-ticker.C:
			s.flushExpired(time.Now())
		}
	}
}

func (s *Sampler) flushExpired(now time.Time) {
	cutoff := now.Add(-time.Duration(s.cfg.DecisionWait))
	var ready [][]entry
	s.mu.Lock()
	for id, buf := range s.traces {
		if buf.first.Before(cutoff) {
			ready = append(ready, buf.entries)
			delete(s.traces, id)
		}
	}
	s.mu.Unlock()
	for _, entries := range ready {
		s.decide(entries)
	}
}

// FlushAll decides every buffered trace, used on shutdown.
func (s *Sampler) FlushAll() {
	s.mu.Lock()
	all := make([][]entry, 0, len(s.traces))
	for id, buf := range s.traces {
		all = append(all, buf.entries)
		delete(s.traces, id)
	}
	s.mu.Unlock()
	for _, entries := range all {
		s.decide(entries)
	}
}

func (s *Sampler) add(p *otlpPayload) (spans int, err error) {
	now := time.Now()
	var full [][]entry
	s.mu.Lock()
	for _, res := range p.ResourceSpans {
		for _, sc := range res.ScopeSpans {
			for _, sp := range sc.Spans {
				reduced, perr := reduce(&sp)
				if perr != nil {
					err = perr
					continue
				}
				if _, known := s.traces[sp.TraceID]; !known {
					s.evictOldestLocked()
					s.traces[sp.TraceID] = &traceBuf{first: now}
				}
				buf := s.traces[sp.TraceID]
				buf.entries = append(buf.entries, entry{
					resource: res.Resource,
					scope:    sc.Scope,
					span:     sp,
					reduced:  reduced,
				})
				spans++
				if len(buf.entries) >= s.cfg.MaxSpansPerTrace {
					full = append(full, buf.entries)
					delete(s.traces, sp.TraceID)
				}
			}
		}
	}
	s.mu.Unlock()
	for _, entries := range full {
		s.decide(entries)
	}
	return spans, err
}

func (s *Sampler) evictOldestLocked() {
	if len(s.traces) < s.cfg.MaxTraces {
		return
	}
	var oldestID string
	var oldest time.Time
	for id, buf := range s.traces {
		if oldestID == "" || buf.first.Before(oldest) {
			oldestID, oldest = id, buf.first
		}
	}
	if oldestID != "" {
		delete(s.traces, oldestID)
	}
}

func reduce(sp *otlpSpan) (*policy.Span, error) {
	if sp.TraceID == "" {
		return nil, fmt.Errorf("span %q has no traceId", sp.SpanID)
	}
	start, err := nanos(sp.StartTimeUnixNano)
	if err != nil {
		return nil, fmt.Errorf("span %s: %w", sp.SpanID, err)
	}
	end, err := nanos(sp.EndTimeUnixNano)
	if err != nil {
		return nil, fmt.Errorf("span %s: %w", sp.SpanID, err)
	}
	out := &policy.Span{Name: sp.Name, DurationMS: (end - start) / int64(time.Millisecond)}
	if len(sp.Status) > 0 {
		var st struct {
			Code int `json:"code"`
		}
		if err := json.Unmarshal(sp.Status, &st); err == nil {
			out.StatusCode = st.Code
		}
	}
	return out, nil
}

func nanos(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	return strconv.ParseInt(raw, 10, 64)
}

func (s *Sampler) decide(entries []entry) {
	if len(entries) == 0 {
		return
	}
	trace := &policy.Trace{TraceID: entries[0].span.TraceID, Spans: make([]*policy.Span, 0, len(entries))}
	for _, e := range entries {
		trace.Spans = append(trace.Spans, e.reduced)
	}
	if !s.keep(trace) {
		return
	}
	if err := s.forward(entries); err != nil {
		log.Printf("forward trace %s: %v", trace.TraceID, err)
	}
}

func (s *Sampler) keep(t *policy.Trace) bool {
	for _, p := range s.policies {
		if p.Keep(t) {
			return true
		}
	}
	return sampleHash(t.TraceID) < s.cfg.SampleRate
}

// sampleHash maps a trace ID onto [0,1) without allocation.
func sampleHash(traceID string) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(traceID))
	return float64(h.Sum64()%10000) / 10000
}

// forward rebuilds a payload that keeps the original resource and scope
// grouping, so downstream collectors see the spans in their real context.
func (s *Sampler) forward(entries []entry) error {
	type scopeKey struct{ resource, scope string }
	out := otlpPayload{}
	resourceIdx := map[string]int{}
	scopeIdx := map[scopeKey]int{}

	for _, e := range entries {
		rk := string(e.resource)
		ri, ok := resourceIdx[rk]
		if !ok {
			ri = len(out.ResourceSpans)
			resourceIdx[rk] = ri
			out.ResourceSpans = append(out.ResourceSpans, otlpResource{Resource: e.resource})
		}
		sk := scopeKey{resource: rk, scope: string(e.scope)}
		si, ok := scopeIdx[sk]
		if !ok {
			si = len(out.ResourceSpans[ri].ScopeSpans)
			scopeIdx[sk] = si
			out.ResourceSpans[ri].ScopeSpans = append(out.ResourceSpans[ri].ScopeSpans, otlpScope{Scope: e.scope})
		}
		out.ResourceSpans[ri].ScopeSpans[si].Spans = append(out.ResourceSpans[ri].ScopeSpans[si].Spans, e.span)
	}

	body, err := json.Marshal(out)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, s.cfg.Upstream, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range s.cfg.UpstreamHeaders {
		req.Header.Set(k, v)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("upstream returned %s", resp.Status)
	}
	return nil
}
