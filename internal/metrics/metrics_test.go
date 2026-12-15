package metrics_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/metrics"
	"github.com/coreaiutils/mcp-gateway/internal/telemetry"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func restoreNoopProvider(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		_ = metrics.SetMeterProvider(noop.NewMeterProvider())
	})
}

func collectMetrics(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("reader.Collect failed: %v", err)
	}
	return rm
}

func extractSumsAndHists(rm metricdata.ResourceMetrics) (
	sums map[string]int64,
	sumsByTool map[string]map[string]int64,
	histCounts map[string]uint64,
	histSums map[string]float64,
	units map[string]string,
) {
	sums = map[string]int64{}
	sumsByTool = map[string]map[string]int64{}
	histCounts = map[string]uint64{}
	histSums = map[string]float64{}
	units = map[string]string{}

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			units[m.Name] = m.Unit
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				var total int64
				byTool := map[string]int64{}
				for _, dp := range data.DataPoints {
					total += dp.Value
					if v, ok := dp.Attributes.Value(attribute.Key("tool")); ok {
						byTool[v.AsString()] += dp.Value
					}
				}
				sums[m.Name] = total
				if len(byTool) > 0 {
					sumsByTool[m.Name] = byTool
				}
			case metricdata.Histogram[float64]:
				var count uint64
				var sum float64
				for _, dp := range data.DataPoints {
					count += dp.Count
					sum += dp.Sum
				}
				histCounts[m.Name] = count
				histSums[m.Name] = sum
			}
		}
	}
	return sums, sumsByTool, histCounts, histSums, units
}

func TestInitNoopWhenEndpointUnset(t *testing.T) {
	restoreNoopProvider(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")

	ctx := context.Background()
	shutdown, err := metrics.Init(ctx)
	if err != nil {
		t.Fatalf("Init no-op failed: %v", err)
	}
	if metrics.Enabled() {
		t.Fatalf("Enabled() = true when OTLP endpoints are unset, want false")
	}
	if metrics.Current() == nil {
		t.Fatalf("Current() returned nil")
	}

	// Verify strict zero-allocation fast path when OTel is disabled.
	allocs := testing.AllocsPerRun(1000, func() {
		metrics.RecordRequest(ctx, "execute", true, 3, 1, 2, 1, 25000, 12*time.Millisecond)
	})
	if allocs != 0 {
		t.Fatalf("RecordRequest disabled allocs = %.1f, want 0", allocs)
	}

	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown no-op failed: %v", err)
	}
}

func TestManualReaderCollectsAllInstruments(t *testing.T) {
	restoreNoopProvider(t)
	ctx := context.Background()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(ctx) })

	if err := metrics.SetMeterProvider(mp); err != nil {
		t.Fatalf("SetMeterProvider failed: %v", err)
	}
	if !metrics.Enabled() {
		t.Fatalf("Enabled() = false after installing SDK MeterProvider, want true")
	}

	metrics.RecordRequest(ctx, "execute", false, 3, 2, 4, 1, 22700, 25*time.Millisecond)
	metrics.RecordRequest(ctx, "execute", true, 1, 1, 2, 0, 22700, 15*time.Millisecond)
	metrics.RecordRequest(ctx, "search_tools", false, 0, 0, 0, 0, 22700, 5*time.Millisecond)
	metrics.RecordRequest(ctx, "custom_tool", false, 0, 0, 1, 0, 0, -5*time.Millisecond)
	metrics.RecordRequest(nil, "", false, 0, 0, 0, 0, 0, 0)

	rm := collectMetrics(t, reader)
	if len(rm.ScopeMetrics) == 0 {
		t.Fatalf("expected non-empty ScopeMetrics")
	}
	if got := rm.ScopeMetrics[0].Scope.Name; got != "mcpgw" {
		t.Fatalf("Scope.Name = %q, want %q", got, "mcpgw")
	}

	sums, sumsByTool, histCounts, histSums, units := extractSumsAndHists(rm)

	wantSums := map[string]int64{
		"mcpgw.requests":       5,
		"mcpgw.errors":         1,
		"mcpgw.cache.hits":     4,
		"mcpgw.cache.misses":   3,
		"mcpgw.blobs.offloads": 1,
		"mcpgw.tokens.saved":   68100,
		"mcpgw.upstream.calls": 7,
	}
	for name, want := range wantSums {
		if got := sums[name]; got != want {
			t.Errorf("metric %s = %d, want %d", name, got, want)
		}
	}

	if got := sumsByTool["mcpgw.requests"]["execute"]; got != 2 {
		t.Errorf("mcpgw.requests{tool=execute} = %d, want 2", got)
	}
	if got := sumsByTool["mcpgw.requests"]["search_tools"]; got != 1 {
		t.Errorf("mcpgw.requests{tool=search_tools} = %d, want 1", got)
	}
	if got := sumsByTool["mcpgw.requests"]["custom_tool"]; got != 1 {
		t.Errorf("mcpgw.requests{tool=custom_tool} = %d, want 1", got)
	}
	if got := sumsByTool["mcpgw.errors"]["execute"]; got != 1 {
		t.Errorf("mcpgw.errors{tool=execute} = %d, want 1", got)
	}

	if got := histCounts["mcpgw.request.duration"]; got != 5 {
		t.Errorf("histogram mcpgw.request.duration count = %d, want 5", got)
	}
	wantDurSum := 0.045 // 25ms + 15ms + 5ms + 0ms (clamped) + 0ms
	if math.Abs(histSums["mcpgw.request.duration"]-wantDurSum) > 1e-6 {
		t.Errorf("histogram mcpgw.request.duration sum = %.6f, want %.6f", histSums["mcpgw.request.duration"], wantDurSum)
	}
	if got := units["mcpgw.request.duration"]; got != "s" {
		t.Errorf("histogram mcpgw.request.duration unit = %q, want %q", got, "s")
	}
}

func TestSetMeterProviderNoopDisablesMetrics(t *testing.T) {
	restoreNoopProvider(t)
	ctx := context.Background()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(ctx) })

	if err := metrics.SetMeterProvider(mp); err != nil {
		t.Fatalf("SetMeterProvider(sdk) failed: %v", err)
	}
	if !metrics.Enabled() {
		t.Fatalf("expected Enabled() == true")
	}

	if err := metrics.SetMeterProvider(noop.NewMeterProvider()); err != nil {
		t.Fatalf("SetMeterProvider(noop) failed: %v", err)
	}
	if metrics.Enabled() {
		t.Fatalf("expected Enabled() == false after noop.NewMeterProvider()")
	}

	allocs := testing.AllocsPerRun(500, func() {
		metrics.RecordRequest(ctx, "execute", false, 1, 1, 1, 1, 1000, time.Millisecond)
	})
	if allocs != 0 {
		t.Fatalf("allocs after switching to noop = %.1f, want 0", allocs)
	}

	rm := collectMetrics(t, reader)
	sums, _, _, _, _ := extractSumsAndHists(rm)
	if len(sums) != 0 {
		t.Fatalf("expected no samples collected after switching to noop, got %v", sums)
	}

	// nil MeterProvider must also fall back to noop and disable metrics.
	if err := metrics.SetMeterProvider(mp); err != nil {
		t.Fatalf("SetMeterProvider(sdk) failed: %v", err)
	}
	if err := metrics.SetMeterProvider(nil); err != nil {
		t.Fatalf("SetMeterProvider(nil) failed: %v", err)
	}
	if metrics.Enabled() {
		t.Fatalf("expected Enabled() == false after SetMeterProvider(nil)")
	}
}

func TestInitOTLPHTTPExportsOnShutdown(t *testing.T) {
	restoreNoopProvider(t)

	var (
		mu       sync.Mutex
		requests int
		bodies   [][]byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		requests++
		bodies = append(bodies, body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", srv.URL+"/v1/metrics")

	ctx := context.Background()
	shutdown, err := metrics.Init(ctx)
	if err != nil {
		t.Fatalf("Init with OTLP metrics endpoint failed: %v", err)
	}
	if !metrics.Enabled() {
		t.Fatalf("Enabled() = false when OTEL_EXPORTER_OTLP_METRICS_ENDPOINT is set, want true")
	}

	metrics.RecordRequest(ctx, "execute", false, 2, 1, 1, 1, 20000, 10*time.Millisecond)

	flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := shutdown(flushCtx); err != nil {
		t.Fatalf("shutdown OTLP exporter failed: %v", err)
	}

	mu.Lock()
	gotReqs := requests
	var combined []byte
	for _, b := range bodies {
		combined = append(combined, b...)
	}
	mu.Unlock()

	if gotReqs < 1 {
		t.Fatalf("expected >= 1 OTLP HTTP export request on shutdown, got %d", gotReqs)
	}
	if !bytes.Contains(combined, []byte("mcpgw")) {
		t.Fatalf("expected exported OTLP protobuf payload to contain service/meter name 'mcpgw'")
	}
}

func TestTelemetryStoreRecordForwardsToOTelManualReader(t *testing.T) {
	modes := []struct {
		name string
		path func(t *testing.T) string
	}{
		{
			name: "in-memory",
			path: func(t *testing.T) string { return ":memory:" },
		},
		{
			name: "file-backed",
			path: func(t *testing.T) string { return filepath.Join(t.TempDir(), "telemetry.jsonl") },
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			restoreNoopProvider(t)
			ctx := context.Background()

			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { _ = mp.Shutdown(ctx) })

			if err := metrics.SetMeterProvider(mp); err != nil {
				t.Fatalf("SetMeterProvider failed: %v", err)
			}

			store, err := telemetry.Open(tc.path(t))
			if err != nil {
				t.Fatalf("telemetry.Open failed: %v", err)
			}

			// 1. Successful execute event with cache hits, upstream calls, blob offloads, token savings.
			if err := store.Record(ctx, telemetry.Event{
				Tool:                "execute",
				WallMS:              12.5,
				UpstreamRPCs:        2,
				CacheHits:           3,
				BlobOffloads:        1,
				ClassicSchemaTokens: 23000,
				GatewaySchemaTokens: 300,
			}); err != nil {
				t.Fatalf("Record execute failed: %v", err)
			}

			// 2. Error search_tools event where GatewaySchemaTokens > ClassicSchemaTokens (clamps saved to 0).
			if err := store.Record(ctx, telemetry.Event{
				Tool:                "search_tools",
				WallMS:              4.0,
				UpstreamRPCs:        0,
				CacheHits:           0,
				BlobOffloads:        0,
				ClassicSchemaTokens: 100,
				GatewaySchemaTokens: 300,
				Error:               "upstream unreachable",
			}); err != nil {
				t.Fatalf("Record search_tools failed: %v", err)
			}

			// 3. Invalid WallMS must fail and must NOT emit OTel metrics.
			if err := store.Record(ctx, telemetry.Event{
				Tool:   "execute",
				WallMS: math.NaN(),
			}); err == nil {
				t.Fatalf("expected NaN WallMS error")
			}

			// 4. Cancelled context must fail and must NOT emit OTel metrics.
			cancelledCtx, cancel := context.WithCancel(ctx)
			cancel()
			if err := store.Record(cancelledCtx, telemetry.Event{
				Tool:   "execute",
				WallMS: 5.0,
			}); !errors.Is(err, context.Canceled) {
				t.Fatalf("Record cancelled ctx = %v, want context.Canceled", err)
			}

			// 5. Closed store must fail and must NOT emit OTel metrics.
			if err := store.Close(); err != nil {
				t.Fatalf("store.Close failed: %v", err)
			}
			if err := store.Record(ctx, telemetry.Event{
				Tool:   "execute",
				WallMS: 5.0,
			}); !errors.Is(err, telemetry.ErrStoreClosed) {
				t.Fatalf("Record after Close = %v, want ErrStoreClosed", err)
			}

			rm := collectMetrics(t, reader)
			sums, sumsByTool, histCounts, histSums, _ := extractSumsAndHists(rm)

			wantSums := map[string]int64{
				"mcpgw.requests":       2,
				"mcpgw.errors":         1,
				"mcpgw.cache.hits":     3,
				"mcpgw.blobs.offloads": 1,
				"mcpgw.tokens.saved":   22700,
				"mcpgw.upstream.calls": 2,
			}
			for name, want := range wantSums {
				if got := sums[name]; got != want {
					t.Errorf("metric %s = %d, want %d", name, got, want)
				}
			}
			if got := sumsByTool["mcpgw.requests"]["execute"]; got != 1 {
				t.Errorf("mcpgw.requests{tool=execute} = %d, want 1", got)
			}
			if got := sumsByTool["mcpgw.requests"]["search_tools"]; got != 1 {
				t.Errorf("mcpgw.requests{tool=search_tools} = %d, want 1", got)
			}
			if got := sumsByTool["mcpgw.errors"]["search_tools"]; got != 1 {
				t.Errorf("mcpgw.errors{tool=search_tools} = %d, want 1", got)
			}
			if got := histCounts["mcpgw.request.duration"]; got != 2 {
				t.Errorf("mcpgw.request.duration count = %d, want 2", got)
			}
			wantDur := 0.0165 // 12.5ms + 4.0ms
			if math.Abs(histSums["mcpgw.request.duration"]-wantDur) > 1e-6 {
				t.Errorf("mcpgw.request.duration sum = %.6f, want %.6f", histSums["mcpgw.request.duration"], wantDur)
			}
		})
	}
}

func TestRecordRequestConcurrentProviderSwapUnderRace(t *testing.T) {
	restoreNoopProvider(t)
	ctx := context.Background()

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(ctx) })

	var stop atomic.Bool
	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				metrics.RecordRequest(ctx, "execute", false, 1, 0, 1, 0, 1000, time.Millisecond)
			}
		}()
	}

	for i := range 50 {
		if i%2 == 0 {
			if err := metrics.SetMeterProvider(mp); err != nil {
				t.Fatalf("SetMeterProvider(sdk) failed: %v", err)
			}
		} else {
			if err := metrics.SetMeterProvider(noop.NewMeterProvider()); err != nil {
				t.Fatalf("SetMeterProvider(noop) failed: %v", err)
			}
		}
	}

	stop.Store(true)
	wg.Wait()
}

func BenchmarkRecordRequest_Disabled(b *testing.B) {
	_ = metrics.SetMeterProvider(noop.NewMeterProvider())
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		metrics.RecordRequest(ctx, "execute", false, 1, 0, 0, 0, 30134, 150*time.Microsecond)
	}
}
