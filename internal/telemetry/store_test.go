package telemetry

import (
	"context"
	"errors"
	"math"
	"os"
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

func TestStorePermissionsAndRotation(t *testing.T) {
	t.Parallel()

	dir := filepath.Join(t.TempDir(), "secure-telemetry")
	logPath := filepath.Join(dir, "telemetry.jsonl")
	const maxBytes int64 = 512

	store, err := OpenWithMaxBytes(logPath, maxBytes)
	if err != nil {
		t.Fatalf("OpenWithMaxBytes: %v", err)
	}
	defer store.Close()

	// Verify 0700 parent dir and 0600 file permissions.
	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat parent dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Errorf("telemetry dir perm = %04o, want 0700", perm)
	}
	fileInfo, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat telemetry file: %v", err)
	}
	if perm := fileInfo.Mode().Perm(); perm != 0o600 {
		t.Errorf("telemetry file perm = %04o, want 0600", perm)
	}

	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// Write enough events to trigger multiple rotations (each JSON line ~160B, maxBytes = 512B).
	for i := 1; i <= 15; i++ {
		if err := store.Record(ctx, Event{
			Timestamp:           now.Add(time.Duration(i) * time.Second),
			Tool:                "execute",
			WallMS:              float64(i),
			UpstreamRPCs:        1,
			ClassicSchemaTokens: 20000,
			GatewaySchemaTokens: 300,
		}); err != nil {
			t.Fatalf("Record %d: %v", i, err)
		}
	}

	// Verify rotated .1 backup exists, active file stays bounded <= maxBytes, and both are 0600.
	backupInfo, err := os.Stat(logPath + ".1")
	if err != nil {
		t.Fatalf("expected rotated backup %s.1 to exist: %v", logPath, err)
	}
	if backupInfo.Size() == 0 || backupInfo.Size() > maxBytes {
		t.Errorf("rotated backup size = %d, want in (0, %d]", backupInfo.Size(), maxBytes)
	}
	if perm := backupInfo.Mode().Perm(); perm != 0o600 {
		t.Errorf("rotated backup perm = %04o, want 0600", perm)
	}

	activeInfo, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("stat active telemetry file after rotation: %v", err)
	}
	if activeInfo.Size() == 0 || activeInfo.Size() > maxBytes {
		t.Errorf("active file size after rotation = %d, want in (0, %d]", activeInfo.Size(), maxBytes)
	}
	if perm := activeInfo.Mode().Perm(); perm != 0o600 {
		t.Errorf("active file perm after rotation = %04o, want 0600", perm)
	}

	// Summary reads across rotated backup + active file cleanly.
	sum, err := store.Summary(ctx, time.Time{})
	if err != nil {
		t.Fatalf("Summary after rotation: %v", err)
	}
	if sum.TotalCalls == 0 || sum.TotalCalls > 15 {
		t.Fatalf("unexpected TotalCalls after rotation: %d", sum.TotalCalls)
	}
}

func TestStoreConcurrentRecordRotationAndSummaryRace(t *testing.T) {
	t.Parallel()

	logPath := filepath.Join(t.TempDir(), "race-rotate.jsonl")
	store, err := OpenWithMaxBytes(logPath, 600)
	if err != nil {
		t.Fatalf("OpenWithMaxBytes: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	var wg sync.WaitGroup

	// Concurrent writers constantly triggering rotations while readers run Summary.
	for w := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				if err := store.Record(ctx, Event{
					Tool:                "execute",
					WallMS:              float64(id*25 + i + 1),
					UpstreamRPCs:        1,
					ClassicSchemaTokens: 15000,
					GatewaySchemaTokens: 300,
				}); err != nil {
					t.Errorf("writer %d Record %d: %v", id, i, err)
					return
				}
			}
		}(w)
	}
	for r := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 20 {
				if _, err := store.Summary(ctx, time.Time{}); err != nil {
					t.Errorf("reader %d Summary %d: %v", id, i, err)
					return
				}
			}
		}(r)
	}
	wg.Wait()
}

func TestStoreLazySeedingAndIncrementalUpdatesAfterReopen(t *testing.T) {
	t.Parallel()

	logPath := filepath.Join(t.TempDir(), "lazy-seed.jsonl")
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	s1, err := Open(logPath)
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	for i := 1; i <= 10; i++ {
		if err := s1.Record(ctx, Event{
			Timestamp:           now.Add(time.Duration(i) * time.Second),
			Tool:                "execute",
			WallMS:              float64(i),
			UpstreamRPCs:        1,
			ClassicSchemaTokens: 10000,
			GatewaySchemaTokens: 300,
		}); err != nil {
			t.Fatalf("Record %d: %v", i, err)
		}
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}

	// Reopen non-empty file: record 5 MORE events BEFORE calling Summary (exercises lazy seed + flush barrier).
	s2, err := Open(logPath)
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	defer s2.Close()

	for i := 11; i <= 15; i++ {
		if err := s2.Record(ctx, Event{
			Timestamp:           now.Add(time.Duration(i) * time.Second),
			Tool:                "search_tools",
			WallMS:              float64(i),
			UpstreamRPCs:        1,
			ClassicSchemaTokens: 10000,
			GatewaySchemaTokens: 300,
		}); err != nil {
			t.Fatalf("Record post-reopen %d: %v", i, err)
		}
	}

	sum1, err := s2.Summary(ctx, time.Time{})
	if err != nil {
		t.Fatalf("Summary 1: %v", err)
	}
	if sum1.TotalCalls != 15 || sum1.CallsByTool["execute"] != 10 || sum1.CallsByTool["search_tools"] != 5 {
		t.Fatalf("unexpected summary after reopen+record: %+v", sum1)
	}
	if sum1.P50WallMS != 8.0 || sum1.P95WallMS != 15.0 {
		t.Fatalf("unexpected P50/P95: (%.1f, %.1f), want (8.0, 15.0)", sum1.P50WallMS, sum1.P95WallMS)
	}

	// Record 5 more events AFTER lazy seed to verify incremental updates with zero double-counting.
	for i := 16; i <= 20; i++ {
		if err := s2.Record(ctx, Event{
			Timestamp:           now.Add(time.Duration(i) * time.Second),
			Tool:                "execute",
			WallMS:              float64(i),
			UpstreamRPCs:        1,
			ClassicSchemaTokens: 10000,
			GatewaySchemaTokens: 300,
		}); err != nil {
			t.Fatalf("Record post-seed %d: %v", i, err)
		}
	}

	sum2, err := s2.Summary(ctx, time.Time{})
	if err != nil {
		t.Fatalf("Summary 2: %v", err)
	}
	if sum2.TotalCalls != 20 || sum2.CallsByTool["execute"] != 15 || sum2.CallsByTool["search_tools"] != 5 {
		t.Fatalf("unexpected summary after incremental update: %+v", sum2)
	}
	if sum2.P50WallMS != 10.0 || sum2.P95WallMS != 19.0 {
		t.Fatalf("unexpected P50/P95 after incremental update: (%.1f, %.1f), want (10.0, 19.0)", sum2.P50WallMS, sum2.P95WallMS)
	}
}

func TestStoreInMemoryBoundedCap(t *testing.T) {
	t.Parallel()

	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:): %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	total := maxMemoryEvents + 25
	for i := 1; i <= total; i++ {
		if err := store.Record(ctx, Event{
			Tool:                "execute",
			WallMS:              float64(i),
			ClassicSchemaTokens: 1000,
			GatewaySchemaTokens: 100,
		}); err != nil {
			t.Fatalf("Record %d: %v", i, err)
		}
	}

	if got := len(store.memEvents); got != maxMemoryEvents {
		t.Fatalf("memEvents len = %d, want capped %d", got, maxMemoryEvents)
	}
	sum, err := store.Summary(ctx, time.Time{})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.TotalCalls != maxMemoryEvents {
		t.Fatalf("TotalCalls = %d, want %d", sum.TotalCalls, maxMemoryEvents)
	}
}

func TestStoreMalformedLinesSkippedAndNoScannerAliasing(t *testing.T) {
	t.Parallel()

	logPath := filepath.Join(t.TempDir(), "mixed.jsonl")
	raw := "\n" +
		`{"timestamp":"2026-06-01T12:00:01Z","tool":"execute","wall_ms":10,"upstream_rpcs":1,"classic_schema_tokens":1000,"gateway_schema_tokens":100}` + "\n" +
		`{"timestamp":"2026-06-01T12:00:02Z","tool":"broken` + "\n" +
		`{"timestamp":"2026-06-01T12:00:03Z","tool":"search_tools","wall_ms":20,"upstream_rpcs":1,"classic_schema_tokens":1000,"gateway_schema_tokens":100}TRAILING` + "\n" +
		`{"timestamp":"2026-06-01T12:00:04Z","tool":"search_tools","wall_ms":30,"upstream_rpcs":2,"classic_schema_tokens":1000,"gateway_schema_tokens":100}` + "\n"
	if err := os.WriteFile(logPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write mixed file: %v", err)
	}

	store, err := Open(logPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	sum, err := store.Summary(context.Background(), time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if sum.TotalCalls != 2 || sum.CallsByTool["execute"] != 1 || sum.CallsByTool["search_tools"] != 1 {
		t.Fatalf("unexpected summary for mixed file: %+v", sum)
	}
}
