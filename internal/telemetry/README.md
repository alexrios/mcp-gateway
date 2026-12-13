# Telemetry (`internal/telemetry`)

## Overview
`internal/telemetry` implements a thread-safe, append-only JSONL telemetry store for recording MCP gateway tool invocations and aggregating latency, cache, blob-offload, and token-savings metrics. File-backed writes run asynchronously through a single-writer buffered channel with batched disk flushes and automatic size-based `.1` rotation, while all-time `Summary` calls serve in $O(1)$ from an incremental in-memory aggregator; an ephemeral bounded in-memory ring-buffer mode is also provided for tests and benchmarks. When OpenTelemetry export is enabled (`internal/metrics`), `Store.Record` also forwards each accepted event to `metrics.RecordRequest` with zero overhead when disabled.

## Interface
- `[store.go:DefaultMaxFileBytes]` — Default active JSONL rotation threshold (`50 MiB`).
- `[store.go:ErrStoreClosed]` — Sentinel error returned when `Record` or `Summary` is called on a closed store.
- `[store.go:Event]` — Single recorded MCP gateway tool invocation (`Timestamp`, `Tool`, `WallMS`, `UpstreamRPCs`, `CacheHits`, `BlobOffloads`, `ClassicSchemaTokens`, `GatewaySchemaTokens`, `Error`).
- `[store.go:StatsSummary]` — Aggregated telemetry metrics over a time window (`Since`, `TotalCalls`, `TotalUpstreamRPCs`, `CacheHits`, `BlobOffloads`, `TotalClassicSchemaTokens`, `TotalGatewaySchemaTokens`, `TokensSaved`, `TokensSavedPct`, `P50WallMS`, `P95WallMS`, `AvgWallMS`, `ErrorCount`, `CallsByTool`).
- `[store.go:Store]` — Concurrent-safe async JSONL or bounded in-memory telemetry store.
- `[store.go:Open]` — Opens or creates a store at `path` using `[store.go:DefaultMaxFileBytes]`.
- `[store.go:OpenWithMaxBytes]` — Opens or creates a store with a custom rotation threshold (pass `""` or `":memory:"` for in-memory mode).
- `[store.go:Store.Record]` — Enqueues an `Event` onto the async writer channel (synchronizing at imminent `maxFileBytes` rotation boundaries) or appends to the bounded in-memory ring buffer, and forwards accepted events to `internal/metrics` via `[store.go:recordOTelMetrics]` when `metrics.Enabled()` is true.
- `[store.go:Store.Summary]` — Returns an $O(1)$ incremental `StatsSummary` when `since` is zero (after flushing pending writes / lazy seeding), or stream-parses active and `.1` JSONL files for windowed `Timestamp >= since` queries.
- `[store.go:Store.Close]` — Idempotently flushes all queued async writes, drains the writer goroutine, and closes the underlying file handle.

## Invariants
- `[store.go:OpenWithMaxBytes]` — Non-positive `maxBytes` falls back to `[store.go:DefaultMaxFileBytes]`; `""` and `":memory:"` open an in-memory store backed by a ring buffer bounded at `maxMemoryEvents` (`100,000` events) with no filesystem access.
- `[store.go:Store.Record]`, `[store.go:recordOTelMetrics]` & `[store.go:Store.writerLoop]` — Honors `ctx.Err()`; zero timestamps default to `time.Now().UTC()` and non-zero timestamps normalize to UTC; rejects `NaN`/`Inf` `WallMS`; returns `[store.go:ErrStoreClosed]` after `Close`; file-backed events enqueue onto a buffered single-writer channel (`writeChannelCap=2048`), marshal via `segmentio/encoding/json.Append` into reusable batch buffers, and synchronize on imminent rotation boundaries tracked via `approxSize`. When `metrics.Enabled()` is true, `Store.Record` calls `recordOTelMetrics` after validating open state and releasing `sendMu` (for both `:memory:` and file-backed stores, passing `cacheMisses=0` because `Event.UpstreamRPCs` includes non-cacheable mutations); when disabled, it takes a single atomic-bool no-op check with zero allocations.
- `[store.go:Store.Summary]` — Returns `[store.go:ErrStoreClosed]` after `Close`; for zero `since` (all-time, e.g., `GET /metrics`), runs `[store.go:Store.flushBarrier]` if writes are pending or pre-existing files need lazy seeding (`[store.go:Store.seedAggFromDiskLocked]`) and returns an $O(1)$ snapshot from `[store.go:summaryAgg]` (exact cached nearest-rank P50/P95 via `[store.go:percentileNearestRank]` up to `maxTrackedLatencies=100,000` events with reservoir sampling beyond; falls back to `[store.go:summarizeSlice]` if `:memory:` wrapped); for non-zero `since`, flushes pending async writes and stream-parses outside any write lock using `[store.go:streamJSONLWithBackup]` (`os.SameFile` inode dedup) and `[store.go:scanJSONLFile]` (zero-copy `scanner.Bytes()` + `segmentio/encoding/json.Parse` rejecting trailing garbage and skipping malformed/partial trailing lines).
- `[store.go:Store.Close]` — Safe to call multiple times; guarantees all events accepted before `Close` are flushed to disk before closing the file descriptor.

## Side Effects
- `[store.go:OpenWithMaxBytes]` — Creates parent directories (`0700`), opens/creates the JSONL file with `0600` permissions, enforces `f.Chmod(0600)`, and spawns the background `[store.go:Store.writerLoop]` goroutine for file-backed stores.
- `[store.go:Store.Record]`, `[store.go:recordOTelMetrics]` & `[store.go:Store.writerLoop]` — Enqueues events onto `writeCh` (or mutates `memEvents` under `memMu`), batch-writes JSONL bytes to disk, updates `summaryAgg`, renames `<path>` to `<path>.1` before reopening a fresh `0600` file on rotation (`[store.go:Store.rotateWriter]`), and forwards accepted events to `metrics.RecordRequest` when `metrics.Enabled()` is true.
- `[store.go:Store.Summary]` — Sends a `[store.go:Store.flushBarrier]` request when writes are pending or lazy seeding is required; opens and stream-reads `<path>` and `<path>.1` from disk with a 4 MiB max scanner line buffer on lazy seed or windowed (`!since.IsZero()`) queries.
- `[store.go:Store.Close]` — Acquires `sendMu.Lock`, closes `writeCh`, waits for `[store.go:Store.writerLoop]` to exit, and closes the underlying OS file descriptor.

## Verification
- Run: `go test -count=1 ./internal/telemetry`
- Full suite (race detector): `go test -race -count=1 ./...`
