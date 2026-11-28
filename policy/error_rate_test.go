package policy

import "testing"

func mustNew(t *testing.T, name, params string) Policy {
	t.Helper()
	p, err := New(name, []byte(params))
	if err != nil {
		t.Fatalf("New(%s): %v", name, err)
	}
	return p
}

func spans(statuses ...int) []*Span {
	out := make([]*Span, len(statuses))
	for i, s := range statuses {
		out[i] = &Span{Name: "op", StatusCode: s, DurationMS: 5}
	}
	return out
}

func TestErrorRateKeepsFailedTrace(t *testing.T) {
	p := mustNew(t, "error_rate", `{"threshold":0.5,"min_spans":2}`)
	trace := &Trace{TraceID: "a", Spans: spans(StatusOK, StatusError)}
	if !p.Keep(trace) {
		t.Fatal("trace at threshold should be kept")
	}
}

func TestErrorRateDropsHealthyTrace(t *testing.T) {
	p := mustNew(t, "error_rate", `{"threshold":0.5,"min_spans":2}`)
	trace := &Trace{TraceID: "b", Spans: spans(StatusOK, StatusOK, StatusOK, StatusError)}
	if p.Keep(trace) {
		t.Fatal("trace under threshold should be dropped")
	}
}

func TestErrorRateIgnoresShortTraces(t *testing.T) {
	p := mustNew(t, "error_rate", `{"threshold":0.5,"min_spans":3}`)
	trace := &Trace{TraceID: "c", Spans: spans(StatusError)}
	if p.Keep(trace) {
		t.Fatal("trace shorter than min_spans should be dropped")
	}
}

func TestErrorRateRejectsBadParams(t *testing.T) {
	for _, params := range []string{`{"threshold":0}`, `{"threshold":0.2,"min_spans":0}`} {
		if _, err := New("error_rate", []byte(params)); err == nil {
			t.Fatalf("expected error for %s", params)
		}
	}
	if _, err := New("nope", nil); err == nil {
		t.Fatal("expected error for unknown policy")
	}
}

func TestMaxDurationMS(t *testing.T) {
	trace := &Trace{Spans: []*Span{{DurationMS: 3}, {DurationMS: 41}, {DurationMS: 7}}}
	if got := trace.MaxDurationMS(); got != 41 {
		t.Fatalf("MaxDurationMS = %d, want 41", got)
	}
}
