package telemetry

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestStoreJSONLPersistenceAndSummaryWindows(t *testing.T) {
	t.Parallel()

	logPath := filepath.Join(t.TempDir(), "nested", "telemetry.jsonl")
	store, err := Open(logPath)
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", logPath, err)
	}

	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// Record 2 old events (48h ago) excluded by 24h window.
	for i := 0; i < 2; i++ {
		if err := store.Record(ctx, Event{
			Timestamp:           now.Add(-48 * time.Hour),
			Tool:                "execute",
			WallMS:              500.0,
			UpstreamRPCs:        3,
			CacheHits:           1,
			BlobOffloads:        1,
			ClassicSchemaTokens: 20000,
			GatewaySchemaTokens: 320,
		}); err != nil {
			t.Fatalf("record old event %d: %v", i, err)
		}
	}

	// Record 20 recent events with wall_ms = 1..20 for exact P50 (10) & P95 (19).
	for i := 1; i <= 20; i++ {
		tool := "execute"
		blobOffloads := 0
		if i%4 == 0 {
			tool = "search_tools"
			blobOffloads = 1
		}
		errMsg := ""
		if i == 19 || i == 20 {
			errMsg = "upstream timeout"
		}
		if err := store.Record(ctx, Event{
			Timestamp:           now.Add(-time.Duration(21-i) * time.Minute),
			Tool:                tool,
			WallMS:              float64(i),
			UpstreamRPCs:        1,
			CacheHits:           2,
			BlobOffloads:        blobOffloads,
			ClassicSchemaTokens: 23000,
			GatewaySchemaTokens: 300,
			Error:               errMsg,
		}); err != nil {
			t.Fatalf("record recent event %d: %v", i, err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from disk to prove JSONL persistence across restarts.
	reopened, err := Open(logPath)
	if err != nil {
		t.Fatalf("reopen %q: %v", logPath, err)
	}
	defer reopened.Close()

	recent, err := reopened.Summary(ctx, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("Summary(24h): %v", err)
	}
	if recent.TotalCalls != 20 || recent.TotalUpstreamRPCs != 20 || recent.CacheHits != 40 || recent.BlobOffloads != 5 {
		t.Fatalf("unexpected recent counts: %+v", recent)
	}
	if recent.ErrorCount != 2 {
		t.Fatalf("ErrorCount = %d, want 2", recent.ErrorCount)
	}
	wantSaved := int64(20 * (23000 - 300))
	if recent.TokensSaved != wantSaved {
		t.Fatalf("TokensSaved = %d, want %d", recent.TokensSaved, wantSaved)
	}
	wantPct := (float64(wantSaved) / float64(20*23000)) * 100.0
	if math.Abs(recent.TokensSavedPct-wantPct) > 0.001 {
		t.Fatalf("TokensSavedPct = %.4f, want %.4f", recent.TokensSavedPct, wantPct)
	}
	if recent.P50WallMS != 10.0 || recent.P95WallMS != 19.0 {
		t.Fatalf("P50/P95 = (%.1f, %.1f), want (10.0, 19.0)", recent.P50WallMS, recent.P95WallMS)
	}
	if math.Abs(recent.AvgWallMS-10.5) > 0.001 {
		t.Fatalf("AvgWallMS = %.3f, want 10.5", recent.AvgWallMS)
	}
	if recent.CallsByTool["execute"] != 15 || recent.CallsByTool["search_tools"] != 5 {
		t.Fatalf("CallsByTool = %v", recent.CallsByTool)
	}

	// All-time window includes all 22 events.
	allTime, err := reopened.Summary(ctx, time.Time{})
	if err != nil {
		t.Fatalf("Summary(all): %v", err)
	}
	if allTime.TotalCalls != 22 || allTime.TotalUpstreamRPCs != 26 || allTime.P50WallMS != 11.0 || allTime.P95WallMS != 500.0 {
		t.Fatalf("unexpected allTime summary: %+v", allTime)
	}

	// Future window yields empty summary.
	empty, err := reopened.Summary(ctx, now.Add(time.Hour))
	if err != nil {
		t.Fatalf("Summary(future): %v", err)
	}
	if empty.TotalCalls != 0 || empty.P50WallMS != 0 || empty.P95WallMS != 0 {
		t.Fatalf("expected zeroed summary, got %+v", empty)
	}
}

func TestStoreConcurrentWritesAndReadsUnderRace(t *testing.T) {
	t.Parallel()

	store, err := Open(filepath.Join(t.TempDir(), "concurrent.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	const writers = 12
	const perWriter = 15

	var wg sync.WaitGroup
	ctx := context.Background()

	for w := range writers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range perWriter {
				if err := store.Record(ctx, Event{
					Tool:                "execute",
					WallMS:              float64(id*perWriter + i + 1),
					UpstreamRPCs:        1,
					CacheHits:           1,
					ClassicSchemaTokens: 10000,
					GatewaySchemaTokens: 300,
				}); err != nil {
					t.Errorf("concurrent Record error: %v", err)
					return
				}
				if i%5 == 0 {
					if _, err := store.Summary(ctx, time.Time{}); err != nil {
						t.Errorf("concurrent Summary error: %v", err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()

	summary, err := store.Summary(ctx, time.Time{})
	if err != nil {
		t.Fatalf("final Summary: %v", err)
	}
	wantTotal := int64(writers * perWriter)
	if summary.TotalCalls != wantTotal {
		t.Fatalf("TotalCalls = %d, want %d", summary.TotalCalls, wantTotal)
	}
	if summary.P50WallMS != 90.0 || summary.P95WallMS != 171.0 {
		t.Fatalf("P50/P95 = (%.1f, %.1f), want (90.0, 171.0)", summary.P50WallMS, summary.P95WallMS)
	}
}

func TestStoreCloseAndCancelledContext(t *testing.T) {
	t.Parallel()

	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:): %v", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := store.Record(canceledCtx, Event{Tool: "execute"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Record cancelled ctx: got %v, want context.Canceled", err)
	}
	if _, err := store.Summary(canceledCtx, time.Time{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Summary cancelled ctx: got %v, want context.Canceled", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if err := store.Record(context.Background(), Event{Tool: "execute"}); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Record after Close: got %v, want ErrStoreClosed", err)
	}
	if _, err := store.Summary(context.Background(), time.Time{}); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Summary after Close: got %v, want ErrStoreClosed", err)
	}
}
