package telemetry

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

var benchSummary StatsSummary

func BenchmarkTelemetry_Record_InMemory(b *testing.B) {
	ctx := context.Background()
	st, err := Open(":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	ev := Event{
		Timestamp:           time.Now().UTC(),
		Tool:                "execute",
		WallMS:              0.15,
		UpstreamRPCs:        0,
		CacheHits:           1,
		ClassicSchemaTokens: 30600,
		GatewaySchemaTokens: 466,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := st.Record(ctx, ev); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTelemetry_Record_File(b *testing.B) {
	ctx := context.Background()
	p := filepath.Join(b.TempDir(), "telemetry.jsonl")
	st, err := OpenWithMaxBytes(p, 500<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	ev := Event{
		Timestamp:           time.Now().UTC(),
		Tool:                "execute",
		WallMS:              0.15,
		UpstreamRPCs:        0,
		CacheHits:           1,
		ClassicSchemaTokens: 30600,
		GatewaySchemaTokens: 466,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := st.Record(ctx, ev); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTelemetry_Summary_1000EventsFile(b *testing.B) {
	ctx := context.Background()
	p := filepath.Join(b.TempDir(), "telemetry.jsonl")
	st, err := OpenWithMaxBytes(p, 50<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	base := time.Now().UTC().Add(-time.Hour)
	for i := 0; i < 1000; i++ {
		if err := st.Record(ctx, Event{
			Timestamp:           base.Add(time.Duration(i) * time.Second),
			Tool:                "execute",
			WallMS:              0.1 + float64(i%50)*0.05,
			UpstreamRPCs:        i % 3,
			CacheHits:           (i + 1) % 3,
			ClassicSchemaTokens: 30600,
			GatewaySchemaTokens: 466,
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sum, err := st.Summary(ctx, time.Time{})
		if err != nil {
			b.Fatal(err)
		}
		benchSummary = sum
	}
}
