# Bench (`internal/bench`)

## Overview
`internal/bench` implements the empirical and modeled Code-Mode benchmark harness for `mcpgw`. It measures Classic $O(T)$ vs. Gateway $O(1)$ schema footprints and 100/300/500 scaling curves, live upstream vs. lazy zero-spawn gateway startup latency, safe read-only live tool execution, an 18-operation Code-Mode gateway suite (including surgical per-server cache invalidation), Context Firewall payload compression, `mcp.parallel()` wave concurrency, and separates strictly `[MEASURED]` local timings from `[MODELED]` end-to-end LLM session latency.

## Interface
- `[bench.go:DefaultGatewayVersion]` (`"5.0.0"`), `[bench.go:DefaultProbeTimeout]` (`10s`), `[bench.go:DefaultWarmIterations]` (`10`), `[bench.go:DefaultColdIterations]` (`3`), `[bench.go:DefaultPrefillTokPerSec]` (`25000.0`), `[bench.go:DefaultBaseTurnSec]` (`1.8`), `[bench.go:SessionQueryCount]` (`18`), `[bench.go:GatewayConsolidatedTurns]` (`4`), `[bench.go:DefaultAvgBytesPerTool]` (`1224.0`) — Benchmark and modeling defaults.
- `[bench.go:Options]` — Configures manifest input, `SkipLive`, iteration counts, LLM modeling parameters, and optional test transport factories (`ProbeTransportFactory`, `PoolTransportFactory`).
- `[bench.go:Report]` — Top-level JSON-serializable benchmark report (`[bench.go:Report.FormatJSON]`, `[bench.go:Report.FormatMarkdown]`).
- `[bench.go:ServerSchemaMetrics]`, `[bench.go:ScalingPoint]`, `[bench.go:SchemaReport]` — Schema footprint and 100/300/500 scaling curve metrics.
- `[bench.go:ServerStartupMetrics]`, `[bench.go:StartupReport]` — Upstream vs. gateway cold startup metrics.
- `[bench.go:LiveToolBench]`, `[bench.go:ContextFirewallBench]`, `[bench.go:ParallelWaveBench]`, `[bench.go:OpBenchStep]`, `[bench.go:GatewayBench]`, `[bench.go:ExecutionReport]` — Live read-only tool timings, 18-op Code-Mode suite results, Context Firewall compression proof, and `mcp.parallel()` wave speedup metrics.
- `[bench.go:MeasuredLocalLatency]`, `[bench.go:ModeledEndToEndLatency]`, `[bench.go:PerceivedLatencyReport]` — Separate `[MEASURED]` local latency and `[MODELED]` end-to-end session latency reports.
- `[bench.go:Run]` — Runs the full benchmark suite and returns a populated `*Report`.
- `[bench.go:Report.FormatJSON]` — Serializes a `*Report` to indented JSON (returns an error if receiver is nil).
- `[bench.go:Report.FormatMarkdown]` — Renders a GitHub-flavored Markdown report with explicit `[MEASURED]` and `[MODELED]` section labels (returns `""` if receiver is nil).

## Invariants
- `[bench.go:Options.applyDefaults]` / `[bench.go:loadManifest]` — Unset or non-positive options fall back to package defaults; if neither `Options.Manifest` nor `Options.ManifestPath` is provided, `manifest.DefaultManifest()` is used.
- `[bench.go:isToolSafeReadOnlyZeroArg]` / `[bench.go:pickSafeReadOnlyZeroArgTool]` — Live tool benchmarks only execute tools with zero required arguments, no `DestructiveHint`, no substring matching `forbiddenToolSubstrings`, and either `ReadOnlyHint` or an allowlisted read-only prefix/suffix/name.
- `[bench.go:benchmarkCodeModeSuite]` — Verifies surgical per-server cache invalidation (`SurgicalInvalidationVerified` requires post-mutation `github` cache hit with 0 RPCs, `linear` refetch with 1 RPC / 0 cache hits, and preserved immutable blob) and returns an error if any warm cache iteration misses cache.
- `[bench.go:buildSchemaReport]` — Computes 100/300/500 scaling points using measured live bytes/tool when live servers are probed, falling back to `[bench.go:DefaultAvgBytesPerTool]`; estimates tokens as `(rawBytes + 3) / 4`.
- `[bench.go:computePerceivedLatency]` — Keeps `[MEASURED]` local timings (`MeasuredLocalLatency`) strictly separate from `[MODELED]` end-to-end LLM session latency (`ModeledEndToEndLatency`).

## Side Effects
- `[bench.go:Run]` — Creates and removes a temporary directory (`os.MkdirTemp("", "mcpgw-bench-*")` / `os.RemoveAll`) for isolated blob stores and daemon sockets; reads a manifest file from disk when `Options.ManifestPath` is set.
- `[bench.go:Run]` / `[bench.go:benchmarkLiveReadOnlyTools]` — When `SkipLive` is false and live servers exist, probes live upstream MCP servers via `discover.ProbeServersWithOptions` and invokes safe read-only zero-argument tools through `sandbox.NewGateway`, `gw.Pool().CallTool`, and `gw.Execute`.
- `[bench.go:measureStartup]`, `[bench.go:benchmarkCodeModeSuite]`, `[bench.go:benchmarkContextFirewall]`, `[bench.go:benchmarkParallelWave]` — Instantiate and close temporary `sandbox.Gateway` instances using `:memory:` telemetry, temp blob directories, and mock backends (including a 25ms simulated delay per tool in `benchmarkParallelWave`).

## Verification
- Run: `go test -count=1 ./internal/bench`
- Full suite (race detector): `go test -race -count=1 ./...`
