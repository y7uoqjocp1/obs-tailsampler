# obs-tailsampler

An OTLP/HTTP tail-sampling proxy. It buffers spans for a short window, decides
per completed trace whether it is worth keeping, and forwards only the kept
traces to your collector.

## Why

Head sampling decides before a trace exists, so it throws away the failures you
actually wanted. Tail sampling decides after the fact, which makes rules such as
"keep traces where more than 10% of spans failed" possible. That is the cheapest
byte of storage you will ever save: keep the traces that explain incidents and
sample the rest at a low fixed rate.

## Install

```sh
go build ./...
```

The proxy speaks OTLP/JSON over HTTP, so point an SDK or an agent exporter at it:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 \
OTEL_EXPORTER_OTLP_PROTOCOL=http/json \
  ./obs-tailsampler -config config.json
```

## Usage

```sh
curl -s localhost:4318/healthz            # 204 while healthy
```

Send a batch of spans:

```sh
curl -s -X POST localhost:4318/v1/traces \
  -H 'Content-Type: application/json' \
  -d @testdata/trace.json
```

### Sample config

```json
{
  "listen": ":4318",
  "upstream": "http://collector:4318/v1/traces",
  "decision_wait": "30s",
  "max_spans_per_trace": 2000,
  "max_traces": 20000,
  "sample_rate": 0.02,
  "policies": [
    {"name": "error_rate", "params": {"threshold": 0.1, "min_spans": 2}}
  ]
}
```

`sample_rate` is the fallback for traces no policy selected. Any single keep
vote from a policy keeps the trace.

Policies compose, so a slow trace survives even when it has no errors:

```json
{"name": "latency", "params": {"min_ms": 500}}
```

### Cost notes

- **Memory**: roughly `max_traces` times the average buffered trace size. A
  2000-span cap and 20k traces is fine for a few hundred MB; drop `max_traces`
  first on small hosts.
- **Latency**: spans are held for `decision_wait`, so traces land at the backend
  up to that much later. Do not put this proxy on a paging path.
- **Storage**: keeping 2% of an erroring 5% leaves only the interesting traces,
  and the keep rate is the direct multiplier on your ingest bill.
- The proxy needs full traces to decide, so all spans of a trace must reach the
  same instance. Run it as a sharded layer keyed by trace ID, not behind a
  random-load-balancing Service.

## Layout

```
main.go            flags, HTTP routes, shutdown
config.go          config parsing and validation
sampler.go         trace buffering, policy votes, forwarding
policy/policy.go   policy interface, registry, trace helpers
policy/error_rate.go  keep traces with too many failed spans
```

## Limits

Only span-level fields are rewritten; resource and scope blocks are passed
through byte for byte. Protobuf OTLP is not accepted (JSON only), and dropped
spans are not reported back through `partialSuccess`.

MIT licensed.
