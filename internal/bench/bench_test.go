package bench_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/bench"
	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestBenchHermeticCodeModeSuite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rep, err := bench.Run(ctx, bench.Options{
		SkipLive:       true,
		WarmIterations: 5,
		ColdIterations: 2,
	})
	if err != nil {
		t.Fatalf("bench.Run failed: %v", err)
	}

	if rep.GatewayVersion != bench.DefaultGatewayVersion || bench.DefaultGatewayVersion != "0.1.0" {
		t.Fatalf("GatewayVersion = %q (default %q), want 0.1.0", rep.GatewayVersion, bench.DefaultGatewayVersion)
	}
	if rep.Schema.GatewayToolCount != 2 {
		t.Fatalf("expected 2 gateway tools, got %d", rep.Schema.GatewayToolCount)
	}
	if len(rep.Schema.ScalingCurve) != 3 {
		t.Fatalf("expected 100/300/500 scaling curve (3 points), got %d", len(rep.Schema.ScalingCurve))
	}
	if rep.Schema.ScalingCurve[2].ReductionPct < 98.0 {
		t.Fatalf("expected >=98%% schema reduction at 500 tools, got %.2f%%", rep.Schema.ScalingCurve[2].ReductionPct)
	}

	gw := rep.Execution.Gateway
	if gw.OpCount != bench.SessionQueryCount {
		t.Fatalf("expected %d operations, got %d", bench.SessionQueryCount, gw.OpCount)
	}
	if !gw.SurgicalInvalidationVerified {
		t.Fatalf("expected surgical invalidation verified=true")
	}
	if gw.ContextFirewall.RawPayloadBytes < 140_000 || gw.ContextFirewall.CompressionPct < 99.0 {
		t.Fatalf("expected >=99%% Context Firewall compression on >=140KB payload, got %+v", gw.ContextFirewall)
	}
	if gw.ParallelWave.Speedup < 1.5 {
		t.Fatalf("expected mcp.parallel wave speedup >= 1.5x, got %.2fx (par=%.2fms seq=%.2fms)",
			gw.ParallelWave.Speedup, gw.ParallelWave.ParallelMS, gw.ParallelWave.SequentialMS)
	}

	md := rep.FormatMarkdown()
	if !strings.Contains(md, "[MEASURED]") || !strings.Contains(md, "[MODELED]") {
		t.Fatalf("expected explicit [MEASURED] and [MODELED] labels in markdown report")
	}
	if !strings.Contains(md, "Context Firewall") || !strings.Contains(md, "mcp.parallel()") {
		t.Fatalf("expected Context Firewall and mcp.parallel() sections in markdown report")
	}

	raw, err := rep.FormatJSON()
	if err != nil {
		t.Fatalf("FormatJSON: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("invalid JSON report: %v", err)
	}
}

func TestBenchWithInMemoryLiveServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Build an in-memory live MCP server with a read-only zero-arg tool returning 8 KB JSON.
	newLiveTransport := func(reqCtx context.Context, name string, cfg manifest.UpstreamServer) (mcp.Transport, error) {
		srv := mcp.NewServer(&mcp.Implementation{Name: "live-mock", Version: "1.0.0"}, nil)
		srv.AddTool(&mcp.Tool{
			Name:        "list_projects",
			Description: "List all active projects in the workspace.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
			Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			items := make([]map[string]any, 40)
			for i := range items {
				items[i] = map[string]any{
					"id":   i + 1,
					"name": "project-" + strings.Repeat("x", 160),
				}
			}
			raw, _ := json.Marshal(items)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
			}, nil
		})
		ct, st := mcp.NewInMemoryTransports()
		go func() { _ = srv.Run(ctx, st) }()
		return ct, nil
	}

	m := manifest.DefaultManifest()
	m.UpstreamServers["live_demo"] = &manifest.UpstreamServer{
		Transport: "stdio",
		Mode:      "live",
		Command:   manifest.CommandList{"in-memory-live"},
	}

	rep, err := bench.Run(ctx, bench.Options{
		Manifest:              m,
		SkipLive:              false,
		WarmIterations:        5,
		ColdIterations:        2,
		ProbeTransportFactory: newLiveTransport,
		PoolTransportFactory:  newLiveTransport,
	})
	if err != nil {
		t.Fatalf("bench.Run live failed: %v", err)
	}
	if rep.ServersProbed != 1 {
		t.Fatalf("expected 1 live server probed, got %d", rep.ServersProbed)
	}
	if len(rep.Execution.LiveTools) != 1 {
		t.Fatalf("expected 1 live tool benchmarked, got %d", len(rep.Execution.LiveTools))
	}
	lt := rep.Execution.LiveTools[0]
	if lt.Error != "" {
		t.Fatalf("live tool bench error: %s", lt.Error)
	}
	if lt.RawPayloadBytes < 5000 || lt.FilteredBytes <= 0 || lt.CompressionPct < 90.0 {
		t.Fatalf("expected live Context Firewall compression >90%%, got %+v", lt)
	}
	if lt.CacheHitMeanMS <= 0 {
		t.Fatalf("expected measured live ResponseCache hit latency, got %+v", lt)
	}
}
