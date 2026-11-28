package policy

import "testing"

func durations(ms ...int64) []*Span {
	out := make([]*Span, len(ms))
	for i, d := range ms {
		out[i] = &Span{Name: "op", StatusCode: StatusOK, DurationMS: d}
	}
	return out
}

func TestLatencyKeepsSlowTrace(t *testing.T) {
	p := mustNew(t, "latency", `{"min_ms":500}`)
	trace := &Trace{TraceID: "a", Spans: durations(12, 640)}
	if !p.Keep(trace) {
		t.Fatal("trace with a slow span should be kept")
	}
}

func TestLatencyDropsFastTrace(t *testing.T) {
	p := mustNew(t, "latency", `{"min_ms":500}`)
	trace := &Trace{TraceID: "b", Spans: durations(12, 480)}
	if p.Keep(trace) {
		t.Fatal("trace under the threshold should be dropped")
	}
}

func TestLatencyKeepsTraceAtThreshold(t *testing.T) {
	p := mustNew(t, "latency", `{"min_ms":500}`)
	trace := &Trace{TraceID: "c", Spans: durations(500)}
	if !p.Keep(trace) {
		t.Fatal("span exactly at the threshold should be kept")
	}
}

func TestLatencyRejectsBadParams(t *testing.T) {
	for _, params := range []string{`{}`, `{"min_ms":0}`, `{"min_ms":-3}`} {
		if _, err := New("latency", []byte(params)); err == nil {
			t.Fatalf("expected error for %s", params)
		}
	}
}
