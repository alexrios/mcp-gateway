# Metrics (`internal/metrics`)

## Overview
`internal/metrics` is a zero-internal-dependency OpenTelemetry metrics package (`otel.Meter("mcpgw")`, `service.name="mcpgw"`) that instruments MCP gateway tool invocations and exports over OTLP/HTTP (`otlpmetrichttp`) to an OpenTelemetry Collector (`otelcol`) when configured. When neither OTLP endpoint environment variable is set, an inlineable `atomic.Bool` fast path short-circuits recording at ~0.264 ns/op with zero heap allocations and zero network I/O.

## Interface
- `[metrics.go:Instruments]` — Holds the 8 active `mcpgw.*` OpenTelemetry instruments (`Requests` `mcpgw.requests`, `Errors` `mcpgw.errors`, `CacheHits` `mcpgw.cache.hits`, `CacheMisses` `mcpgw.cache.misses`, `BlobOffloads` `mcpgw.blobs.offloads`, `TokensSaved` `mcpgw.tokens.saved`, `ToolCalls` `mcpgw.upstream.calls`, `RequestDurationSec` `mcpgw.request.duration` in unit `"s"`).
- `[metrics.go:Init]` — Configures the process-global OpenTelemetry `MeterProvider` and returns a `shutdown(ctx) error` flush callback. Installs `noop.NewMeterProvider()` (`Enabled() == false`) when both `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` are unset; otherwise configures `otlpmetrichttp.New` with `sdkmetric.NewPeriodicReader` and `semconv.ServiceName("mcpgw")`.
- `[metrics.go:SetMeterProvider]` — Installs a custom `metric.MeterProvider` (for example `sdkmetric.NewManualReader()` in tests), binds all 8 instruments to `otel.Meter("mcpgw")` via `[metrics.go:newInstruments]`, and sets `Enabled()` to `false` for `nil` or `noop.MeterProvider` and `true` otherwise.
- `[metrics.go:Enabled]` — Inlineable lock-free `atomic.Bool` check reporting whether a non-noop OpenTelemetry `MeterProvider` is active.
- `[metrics.go:Current]` — Lock-free `atomic.Pointer[Instruments]` accessor returning the active instrument set (always non-nil).
- `[metrics.go:RecordRequest]` — Zero-overhead-when-disabled entry point recording request count, error count, cache hits/misses, upstream tool calls, blob offloads, schema tokens saved, and request duration histogram (`s`) via `[metrics.go:recordRequestEnabled]`.

## Invariants
- `[metrics.go:Init]` & `[metrics.go:SetMeterProvider]` — `Init` normalizes `nil` context to `context.Background()`, checks trimmed `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, and shuts down partially constructed exporters/providers on error; `SetMeterProvider` coerces `nil` to `noop.NewMeterProvider()`, binds instruments via `[metrics.go:newInstruments]`, and orders `enabled`/`current` atomic stores so concurrent readers never observe a nil `*Instruments` while enabled.
- `[metrics.go:Enabled]`, `[metrics.go:Current]`, `[metrics.go:RecordRequest]`, `[metrics.go:recordRequestEnabled]` & `[metrics.go:toolAttrOpt]` — Package `init()` seeds `current` with noop instruments so `Current()` is never `nil`; when disabled (`!enabled.Load()`), `RecordRequest` returns immediately in ~0.264 ns with zero heap allocations; when enabled, `recordRequestEnabled` normalizes `nil` context, clamps negative durations to `0`, skips non-positive counter deltas, and uses pre-built attribute sets for `"execute"` and `"search_tools"` via `toolAttrOpt`.
- Pure Go (`CGO_ENABLED=0`) leaf package with zero `internal/*` imports and race-free concurrent recording and provider swapping.

## Side Effects
- `[metrics.go:Init]` — Reads `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, and standard OpenTelemetry SDK environment variables (`otlpmetrichttp.New`, `resource.WithFromEnv`), mutates process-global `otel.SetMeterProvider`, and starts a background `sdkmetric.NewPeriodicReader` OTLP/HTTP export goroutine until the returned `shutdown(ctx)` callback is invoked.
- `[metrics.go:SetMeterProvider]` — Mutates process-global `otel.SetMeterProvider` and package-level atomic `current`/`enabled` state.
- `[metrics.go:RecordRequest]` — Emits observations to the active OpenTelemetry instruments via `[metrics.go:recordRequestEnabled]` when `Enabled()` is true (no-op otherwise).

## Verification
- Run: `go test -count=1 ./internal/metrics`
- Run (race detector): `go test -race -count=1 ./internal/metrics`
- Run disabled fast-path benchmark: `go test -run=^$ -bench=BenchmarkRecordRequest_Disabled -benchmem ./internal/metrics`
