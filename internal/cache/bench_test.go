package cache

import (
	"context"
	"fmt"
	"testing"
	"time"
)

var benchSinkAny any
var benchSinkStr string

func makePayload16KB() map[string]any {
	items := make([]any, 60)
	for i := range items {
		items[i] = map[string]any{
			"id":          1000 + i,
			"service":     "auth-service",
			"priority":    "P1",
			"state":       "open",
			"environment": "sa-east-1a-prod",
			"labels":      []any{"sre", "database", "latency", "tier-0"},
			"summary":     "Service latency elevated on primary cluster shard; monitor replication lag and connection pool saturation carefully.",
		}
	}
	return map[string]any{
		"repo":   "core-platform",
		"total":  len(items),
		"cursor": "eyJwYWdlIjoxLCJsaW1pdCI6NjB9",
		"items":  items,
	}
}

func makePayloadSmall() map[string]any {
	return map[string]any{
		"id":       1015,
		"repo":     "core-platform",
		"service":  "auth-service",
		"priority": "P0",
		"state":    "open",
	}
}

func BenchmarkCache_CanonicalArgsKey_Empty(b *testing.B) {
	args := map[string]any{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k, err := CanonicalArgsKey(args)
		if err != nil {
			b.Fatal(err)
		}
		benchSinkStr = k
	}
}

func BenchmarkCache_CanonicalArgsKey_Small(b *testing.B) {
	args := map[string]any{
		"repo":     "core-platform",
		"state":    "open",
		"priority": "P0",
		"limit":    25,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k, err := CanonicalArgsKey(args)
		if err != nil {
			b.Fatal(err)
		}
		benchSinkStr = k
	}
}

func BenchmarkCache_Hit_SmallPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	key, _ := CanonicalArgsKey(map[string]any{"repo": "core-platform"})
	payload := makePayloadSmall()
	_, _, err := c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
		return payload, nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, hit, err := c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
			return payload, nil
		})
		if err != nil || !hit {
			b.Fatalf("expected hit, got hit=%v err=%v", hit, err)
		}
		benchSinkAny = v
	}
}

func BenchmarkCache_Hit_16KBPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	key, _ := CanonicalArgsKey(map[string]any{"repo": "core-platform"})
	payload := makePayload16KB()
	_, _, err := c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
		return payload, nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, hit, err := c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
			return payload, nil
		})
		if err != nil || !hit {
			b.Fatalf("expected hit, got hit=%v err=%v", hit, err)
		}
		benchSinkAny = v
	}
}

func BenchmarkCache_Hit_Parallel_SmallPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	key, _ := CanonicalArgsKey(map[string]any{"repo": "core-platform"})
	payload := makePayloadSmall()
	_, _, _ = c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
		return payload, nil
	})

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v, hit, err := c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
				return payload, nil
			})
			if err != nil || !hit {
				b.Errorf("expected hit, got hit=%v err=%v", hit, err)
			}
			_ = v
		}
	})
}

func BenchmarkCache_Hit_Parallel_16KBPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	key, _ := CanonicalArgsKey(map[string]any{"repo": "core-platform"})
	payload := makePayload16KB()
	_, _, _ = c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
		return payload, nil
	})

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v, hit, err := c.EnsureLoaded(ctx, "github", "list_issues", key, time.Hour, func(context.Context) (any, error) {
				return payload, nil
			})
			if err != nil || !hit {
				b.Errorf("expected hit, got hit=%v err=%v", hit, err)
			}
			_ = v
		}
	})
}

func BenchmarkCache_MissInsert_Full1000(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache(WithMaxEntries(1000))
	payload := makePayloadSmall()
	for i := 0; i < 1000; i++ {
		srv := fmt.Sprintf("srv%d", i%10)
		k := fmt.Sprintf("seed-%04d", i)
		_, _, err := c.EnsureLoaded(ctx, srv, "list_items", k, time.Hour, func(context.Context) (any, error) {
			return payload, nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	keys := make([]string, 2048)
	for i := range keys {
		keys[i] = fmt.Sprintf("miss-%06d", i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := keys[i%len(keys)]
		// Evict-and-insert at full 1000-entry capacity.
		v, _, err := c.EnsureLoaded(ctx, "srv0", "list_items", fmt.Sprintf("%s-%d", k, i), time.Hour, func(context.Context) (any, error) {
			return payload, nil
		})
		if err != nil {
			b.Fatal(err)
		}
		benchSinkAny = v
	}
}

func BenchmarkCache_Hit_Shared_16KBPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	args := map[string]any{"repo": "core-platform"}
	payload := makePayload16KB()
	fetcher := func(context.Context) (any, error) {
		return payload, nil
	}
	_, _, err := c.EnsureLoadedShared(ctx, "github", "list_issues", args, time.Hour, fetcher)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, hit, err := c.EnsureLoadedShared(ctx, "github", "list_issues", args, time.Hour, fetcher)
		if err != nil || !hit {
			b.Fatalf("expected hit, got hit=%v err=%v", hit, err)
		}
		benchSinkAny = v
	}
}

func BenchmarkCache_Hit_Shared_Parallel_16KBPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	args := map[string]any{"repo": "core-platform"}
	payload := makePayload16KB()
	fetcher := func(context.Context) (any, error) {
		return payload, nil
	}
	_, _, err := c.EnsureLoadedShared(ctx, "github", "list_issues", args, time.Hour, fetcher)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v, hit, err := c.EnsureLoadedShared(ctx, "github", "list_issues", args, time.Hour, fetcher)
			if err != nil || !hit {
				b.Errorf("expected hit, got hit=%v err=%v", hit, err)
			}
			_ = v
		}
	})
}

func BenchmarkCache_PeekShared_16KBPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	args := map[string]any{"repo": "core-platform"}
	payload := makePayload16KB()
	_, _, err := c.EnsureLoadedShared(ctx, "github", "list_issues", args, time.Hour, func(context.Context) (any, error) {
		return payload, nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, ok := c.PeekShared("github", "list_issues", args)
		if !ok {
			b.Fatal("expected PeekShared hit")
		}
		benchSinkAny = v
	}
}

func BenchmarkCache_PeekShared_Parallel_16KBPayload(b *testing.B) {
	ctx := context.Background()
	c := NewResponseCache()
	args := map[string]any{"repo": "core-platform"}
	payload := makePayload16KB()
	_, _, err := c.EnsureLoadedShared(ctx, "github", "list_issues", args, time.Hour, func(context.Context) (any, error) {
		return payload, nil
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v, ok := c.PeekShared("github", "list_issues", args)
			if !ok {
				b.Error("expected PeekShared hit")
			}
			_ = v
		}
	})
}
