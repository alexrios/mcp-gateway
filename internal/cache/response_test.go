package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCanonicalArgsKeyDeterministic(t *testing.T) {
	t.Parallel()

	kNil, err := CanonicalArgsKey(nil)
	if err != nil {
		t.Fatalf("CanonicalArgsKey(nil): %v", err)
	}
	kEmpty, err := CanonicalArgsKey(map[string]any{})
	if err != nil {
		t.Fatalf("CanonicalArgsKey({}): %v", err)
	}
	if kNil != kEmpty || len(kNil) != 64 {
		t.Fatalf("nil vs empty hash mismatch: %q vs %q", kNil, kEmpty)
	}

	a := map[string]any{
		"repo":   "core-platform",
		"labels": []any{"P0", "bug"},
		"nested": map[string]any{"b": 2, "a": 1},
	}
	b := map[string]any{
		"nested": map[string]any{"a": 1, "b": 2},
		"repo":   "core-platform",
		"labels": []any{"P0", "bug"},
	}
	ka, err := CanonicalArgsKey(a)
	if err != nil {
		t.Fatalf("CanonicalArgsKey(a): %v", err)
	}
	kb, err := CanonicalArgsKey(b)
	if err != nil {
		t.Fatalf("CanonicalArgsKey(b): %v", err)
	}
	if ka != kb {
		t.Fatalf("CanonicalArgsKey not deterministic: %q vs %q", ka, kb)
	}

	c := map[string]any{"repo": "other"}
	kc, err := CanonicalArgsKey(c)
	if err != nil {
		t.Fatalf("CanonicalArgsKey(c): %v", err)
	}
	if kc == ka {
		t.Fatalf("different args produced identical hash %q", ka)
	}
}

func TestResponseCacheTTLHitExpiryAndDefensiveCopy(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	curTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		mu.Lock()
		curTime = curTime.Add(d)
		mu.Unlock()
	}

	rc := NewResponseCache(WithClock(clock))
	argsHash, err := CanonicalArgsKey(map[string]any{"repo": "core"})
	if err != nil {
		t.Fatal(err)
	}

	var fetches atomic.Int64
	fetcher := func(context.Context) (any, error) {
		n := fetches.Add(1)
		return map[string]any{
			"gen":  n,
			"meta": map[string]any{"tag": "v1"},
		}, nil
	}

	ctx := context.Background()
	v1, hit1, err := rc.EnsureLoaded(ctx, "github", "list_issues", argsHash, 30*time.Second, fetcher)
	if err != nil {
		t.Fatalf("first EnsureLoaded: %v", err)
	}
	m1 := v1.(map[string]any)
	if hit1 || fetches.Load() != 1 || m1["gen"] != int64(1) {
		t.Fatalf("unexpected first load: hit=%v fetches=%d val=%v", hit1, fetches.Load(), v1)
	}

	// Mutate caller's returned object and verify cache remains untouched.
	m1["gen"] = int64(999)
	m1["meta"].(map[string]any)["tag"] = "mutated"

	advance(10 * time.Second)
	v2, hit2, err := rc.EnsureLoaded(ctx, "github", "list_issues", argsHash, 30*time.Second, fetcher)
	if err != nil {
		t.Fatalf("second EnsureLoaded: %v", err)
	}
	m2 := v2.(map[string]any)
	if !hit2 || fetches.Load() != 1 {
		t.Fatalf("expected cache hit with 1 fetch, got hit=%v fetches=%d", hit2, fetches.Load())
	}
	if m2["gen"] != int64(1) || m2["meta"].(map[string]any)["tag"] != "v1" {
		t.Fatalf("cached value mutated by caller: %v", m2)
	}

	// Advance past TTL: must refetch.
	advance(25 * time.Second)
	v3, hit3, err := rc.EnsureLoaded(ctx, "github", "list_issues", argsHash, 30*time.Second, fetcher)
	if err != nil {
		t.Fatalf("post-expiry EnsureLoaded: %v", err)
	}
	if hit3 || fetches.Load() != 2 || v3.(map[string]any)["gen"] != int64(2) {
		t.Fatalf("expected post-TTL refetch, got hit=%v fetches=%d val=%v", hit3, fetches.Load(), v3)
	}

	stats := rc.Stats()
	if stats.Hits != 1 || stats.Misses != 2 || stats.Entries != 1 || stats.ActiveServers != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestResponseCacheSingleflightStampede(t *testing.T) {
	t.Parallel()

	rc := NewResponseCache()
	argsHash, _ := CanonicalArgsKey(map[string]any{"team": "platform"})

	var fetchCount atomic.Int64
	gate := make(chan struct{})
	fetcher := func(context.Context) (any, error) {
		fetchCount.Add(1)
		<-gate
		return map[string]any{"task_id": "LIN-1"}, nil
	}

	const goroutines = 20
	var ready sync.WaitGroup
	ready.Add(goroutines)
	var done sync.WaitGroup
	done.Add(goroutines)

	results := make([]map[string]any, goroutines)
	errs := make([]error, goroutines)

	for i := range goroutines {
		go func(id int) {
			defer done.Done()
			ready.Done()
			val, _, err := rc.EnsureLoaded(context.Background(), "linear", "list_tasks", argsHash, time.Minute, fetcher)
			if err == nil {
				m := val.(map[string]any)
				// Mutate local copy under -race to prove independent copy per caller.
				m["caller"] = id
				results[id] = m
			}
			errs[id] = err
		}(i)
	}

	ready.Wait()
	time.Sleep(25 * time.Millisecond)
	close(gate)
	done.Wait()

	if got := fetchCount.Load(); got != 1 {
		t.Fatalf("singleflight stampede failed: fetchCount = %d, want 1", got)
	}
	for i := range goroutines {
		if errs[i] != nil {
			t.Fatalf("goroutine %d failed: %v", i, errs[i])
		}
		if results[i]["task_id"] != "LIN-1" || results[i]["caller"] != i {
			t.Fatalf("goroutine %d got corrupted result: %v", i, results[i])
		}
	}
}

func TestResponseCacheInvalidateServerAndAll(t *testing.T) {
	t.Parallel()

	rc := NewResponseCache()
	ctx := context.Background()

	counts := map[string]*atomic.Int64{
		"linear:p1": {},
		"linear:p2": {},
		"github:p1": {},
		"prom:p1":   {},
	}
	makeFetcher := func(k string) func(context.Context) (any, error) {
		return func(context.Context) (any, error) {
			return counts[k].Add(1), nil
		}
	}

	h1, _ := CanonicalArgsKey(map[string]any{"p": 1})
	h2, _ := CanonicalArgsKey(map[string]any{"p": 2})

	_, _, _ = rc.EnsureLoaded(ctx, "linear", "list_tasks", h1, time.Minute, makeFetcher("linear:p1"))
	_, _, _ = rc.EnsureLoaded(ctx, "linear", "list_tasks", h2, time.Minute, makeFetcher("linear:p2"))
	_, _, _ = rc.EnsureLoaded(ctx, "github", "list_issues", h1, time.Minute, makeFetcher("github:p1"))
	_, _, _ = rc.EnsureLoaded(ctx, "prometheus", "list_alerts", h1, time.Minute, makeFetcher("prom:p1"))

	// Invalidate ONLY linear; github and prometheus must stay warm.
	evicted := rc.InvalidateServer("linear")
	if evicted != 2 {
		t.Fatalf("InvalidateServer(linear) = %d, want 2", evicted)
	}

	stats := rc.Stats()
	if stats.ActiveServers != 2 || stats.Entries != 2 || stats.Evictions != 2 {
		t.Fatalf("unexpected stats after InvalidateServer: %+v", stats)
	}

	_, hitLin1, _ := rc.EnsureLoaded(ctx, "linear", "list_tasks", h1, time.Minute, makeFetcher("linear:p1"))
	_, hitGH, _ := rc.EnsureLoaded(ctx, "github", "list_issues", h1, time.Minute, makeFetcher("github:p1"))
	_, hitProm, _ := rc.EnsureLoaded(ctx, "prometheus", "list_alerts", h1, time.Minute, makeFetcher("prom:p1"))

	if hitLin1 || counts["linear:p1"].Load() != 2 {
		t.Fatalf("expected linear miss & refetch: hit=%v count=%d", hitLin1, counts["linear:p1"].Load())
	}
	if !hitGH || counts["github:p1"].Load() != 1 {
		t.Fatalf("github should stay warm: hit=%v count=%d", hitGH, counts["github:p1"].Load())
	}
	if !hitProm || counts["prom:p1"].Load() != 1 {
		t.Fatalf("prometheus should stay warm: hit=%v count=%d", hitProm, counts["prom:p1"].Load())
	}

	// InvalidateAll evicts everything.
	evictedAll := rc.InvalidateAll()
	if evictedAll != 3 {
		t.Fatalf("InvalidateAll() = %d, want 3", evictedAll)
	}
	statsAfterAll := rc.Stats()
	if statsAfterAll.Entries != 0 || statsAfterAll.ActiveServers != 0 || statsAfterAll.Evictions != 5 {
		t.Fatalf("unexpected stats after InvalidateAll: %+v", statsAfterAll)
	}
}

func TestResponseCacheErrorAndInFlightInvalidation(t *testing.T) {
	t.Parallel()

	rc := NewResponseCache()
	h, _ := CanonicalArgsKey(nil)

	boom := errors.New("upstream unavailable")
	if _, _, err := rc.EnsureLoaded(context.Background(), "github", "list_issues", h, time.Minute, func(context.Context) (any, error) {
		return nil, boom
	}); !errors.Is(err, boom) {
		t.Fatalf("expected %v, got %v", boom, err)
	}
	if rc.Stats().Entries != 0 {
		t.Fatalf("failed fetch must not populate cache")
	}

	// Invalidation while fetch is in-flight must prevent stale storage.
	started := make(chan struct{})
	proceed := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		_, _, err := rc.EnsureLoaded(context.Background(), "linear", "list_tasks", h, time.Minute, func(context.Context) (any, error) {
			close(started)
			<-proceed
			return map[string]any{"stale": true}, nil
		})
		done <- err
	}()

	<-started
	rc.InvalidateServer("linear")
	close(proceed)
	if err := <-done; err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if rc.Stats().Entries != 0 {
		t.Fatalf("in-flight fetch invalidated mid-call must not poison cache, got entries=%d", rc.Stats().Entries)
	}
}

func TestResponseCacheMaxEntriesCapAndExpiredSweep(t *testing.T) {
	t.Parallel()

	// <= 0 falls back to DefaultMaxEntries (1000).
	defaultRC := NewResponseCache(WithMaxEntries(0))
	if defaultRC.maxEntries != DefaultMaxEntries {
		t.Fatalf("WithMaxEntries(0) maxEntries = %d, want %d", defaultRC.maxEntries, DefaultMaxEntries)
	}
	negRC := NewResponseCache(WithMaxEntries(-42))
	if negRC.maxEntries != DefaultMaxEntries {
		t.Fatalf("WithMaxEntries(-42) maxEntries = %d, want %d", negRC.maxEntries, DefaultMaxEntries)
	}

	var mu sync.Mutex
	curTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		mu.Lock()
		curTime = curTime.Add(d)
		mu.Unlock()
	}

	rc := NewResponseCache(WithClock(clock), WithMaxEntries(3))
	ctx := context.Background()

	h1, _ := CanonicalArgsKey(map[string]any{"k": 1})
	h2, _ := CanonicalArgsKey(map[string]any{"k": 2})
	h3, _ := CanonicalArgsKey(map[string]any{"k": 3})
	h4, _ := CanonicalArgsKey(map[string]any{"k": 4})
	h5, _ := CanonicalArgsKey(map[string]any{"k": 5})

	var fetches atomic.Int64
	fetch := func(label string) func(context.Context) (any, error) {
		return func(context.Context) (any, error) {
			fetches.Add(1)
			return label, nil
		}
	}

	// Fill cache to capacity (3 entries across 2 servers).
	_, _, _ = rc.EnsureLoaded(ctx, "s1", "t", h1, 10*time.Second, fetch("v1"))
	advance(time.Second)
	_, _, _ = rc.EnsureLoaded(ctx, "s1", "t", h2, 10*time.Second, fetch("v2"))
	advance(time.Second)
	_, _, _ = rc.EnsureLoaded(ctx, "s2", "t", h3, 10*time.Second, fetch("v3"))

	if st := rc.Stats(); st.Entries != 3 || st.ActiveServers != 2 {
		t.Fatalf("expected 3 entries across 2 servers, got %+v", st)
	}

	// Touch h1 (LRU promotion), so h2 becomes oldest/least-recently-used.
	_, hit1, _ := rc.EnsureLoaded(ctx, "s1", "t", h1, 10*time.Second, fetch("v1"))
	if !hit1 {
		t.Fatalf("expected cache hit for h1")
	}

	// Insert h4 -> must evict h2 and strictly maintain maxEntries=3.
	_, hit4, _ := rc.EnsureLoaded(ctx, "s2", "t", h4, 30*time.Second, fetch("v4"))
	if hit4 {
		t.Fatalf("expected miss for new key h4")
	}
	if st := rc.Stats(); st.Entries != 3 || st.Evictions != 1 {
		t.Fatalf("expected entries=3 evictions=1 after cap eviction, got %+v", st)
	}

	// Verify h1, h3, h4 are still cached while h2 was evicted.
	if _, hit, _ := rc.EnsureLoaded(ctx, "s1", "t", h1, 10*time.Second, fetch("v1")); !hit {
		t.Fatalf("expected h1 to stay cached")
	}
	if _, hit, _ := rc.EnsureLoaded(ctx, "s2", "t", h3, 10*time.Second, fetch("v3")); !hit {
		t.Fatalf("expected h3 to stay cached")
	}
	if _, hit, _ := rc.EnsureLoaded(ctx, "s2", "t", h4, 30*time.Second, fetch("v4")); !hit {
		t.Fatalf("expected h4 to stay cached")
	}

	// Advance clock past h1/h3 TTL (10s) while h4 (30s) remains fresh, then insert h5.
	// Insert must sweep expired h1 & h3 first and clean up empty server s1, without evicting fresh h4!
	advance(15 * time.Second)
	_, hit5, _ := rc.EnsureLoaded(ctx, "s3", "t", h5, 30*time.Second, fetch("v5"))
	if hit5 {
		t.Fatalf("expected miss for h5")
	}
	st := rc.Stats()
	if st.Entries != 2 || st.ActiveServers != 2 {
		t.Fatalf("expected expired entries swept leaving 2 entries (h4, h5) across 2 servers (s2, s3), got %+v", st)
	}
	if _, hit, _ := rc.EnsureLoaded(ctx, "s2", "t", h4, 30*time.Second, fetch("v4")); !hit {
		t.Fatalf("expected fresh h4 to survive expired-entry sweep")
	}
}
