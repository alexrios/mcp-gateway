package sandbox

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var benchExecRes *ExecuteResult
var benchSearchRes *SearchToolsResult

func newBenchGateway(b *testing.B, extraTools int) *Gateway {
	b.Helper()
	tmp := b.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.Gateway.DaemonSocket = filepath.Join(tmp, "d.sock")

	gw, err := NewGateway(context.Background(), m)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = gw.Close() })

	if extraTools > 0 {
		verbs := []string{"list", "get", "search", "create", "update", "delete", "audit", "inspect", "describe", "fetch"}
		nouns := []string{"issues", "tasks", "alerts", "deployments", "incidents", "metrics", "logs", "pipelines", "clusters", "secrets"}
		perSrv := 25
		numSrvs := (extraTools + perSrv - 1) / perSrv
		added := 0
		for s := 0; s < numSrvs && added < extraTools; s++ {
			srv := fmt.Sprintf("extra_svc_%02d", s)
			tools := make([]*mcp.Tool, 0, perSrv)
			for t := 0; t < perSrv && added < extraTools; t++ {
				verb := verbs[t%len(verbs)]
				noun := nouns[(t/len(verbs)+s)%len(nouns)]
				tools = append(tools, &mcp.Tool{
					Name:        fmt.Sprintf("%s_%s_%02d", verb, noun, t),
					Description: fmt.Sprintf("%s %s in production cluster %s with pagination and filtering", verb, noun, srv),
					InputSchema: map[string]any{
						"type": "object",
						"properties": map[string]any{
							"namespace": map[string]any{"type": "string", "description": "Target service namespace"},
							"state":     map[string]any{"type": "string", "description": "Filter status"},
							"limit":     map[string]any{"type": "integer", "description": "Max rows"},
						},
						"required": []string{"namespace"},
					},
				})
				added++
			}
			gw.Index().UpsertServerTools(srv, tools)
		}
	}

	return gw
}

func makeRowsPayload(n int) []map[string]any {
	rows := make([]map[string]any, n)
	for i := 0; i < n; i++ {
		prio := "P2"
		if i == 0 {
			prio = "P0"
		}
		rows[i] = map[string]any{
			"id":          1000 + i,
			"service":     "auth-service",
			"priority":    prio,
			"state":       "open",
			"environment": "sa-east-1a-prod",
			"labels":      []string{"sre", "database", "latency", "tier-0"},
			"summary":     "Service latency elevated on primary cluster shard; monitor replication lag and connection pool saturation carefully.",
		}
	}
	return rows
}

func BenchmarkSandbox_NewGateway(b *testing.B) {
	ctx := context.Background()
	tmp := b.TempDir()
	baseManifest := manifest.DefaultManifest()
	baseManifest.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	baseManifest.Gateway.TelemetryPath = ":memory:"
	baseManifest.Gateway.DaemonSocket = filepath.Join(tmp, "d.sock")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		gw, err := NewGateway(ctx, baseManifest)
		if err != nil {
			b.Fatal(err)
		}
		_ = gw.Close()
	}
}

func BenchmarkSandbox_Execute_NoOp(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	req := ExecuteRequest{Code: "return 1 + 1;"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_BareExpr(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	// Bare expression without "return" triggers dual goja.Compile in compileSandboxProgram.
	req := ExecuteRequest{Code: "1 + 1"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_CacheHit_5Tools(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	req := ExecuteRequest{Code: `return mcp.github.list_issues({repo:"core-platform"}).length;`}

	// Prime cache.
	if _, err := gw.Execute(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil || res.CacheHits != 1 {
			b.Fatalf("expected 1 cache hit, got res=%+v err=%v", res, err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_CacheHit_500Tools(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 500)
	req := ExecuteRequest{Code: `return mcp.github.list_issues({repo:"core-platform"}).length;`}

	// Prime cache.
	if _, err := gw.Execute(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil || res.CacheHits != 1 {
			b.Fatalf("expected 1 cache hit, got res=%+v err=%v", res, err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_CacheHit_16KBFilter(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	rows := makeRowsPayload(60) // ~16KB JSON
	raw, _ := json.Marshal(rows)
	gw.Pool().Mock().RegisterToolHandler("github__list_issues", func(_ context.Context, _ map[string]any) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})
	req := ExecuteRequest{Code: `return mcp.github.list_issues({repo:"core-platform"}).filter(i => i.priority === "P0").map(i => i.id);`}

	if _, err := gw.Execute(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil || res.CacheHits != 1 {
			b.Fatalf("expected 1 cache hit, got res=%+v err=%v", res, err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_ContextFirewall_153KB(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	rows := makeRowsPayload(600) // ~155KB JSON
	raw, _ := json.Marshal(rows)
	gw.Pool().Mock().RegisterToolHandler("github__list_issues", func(_ context.Context, _ map[string]any) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})
	req := ExecuteRequest{Code: `const rows = mcp.github.list_issues({repo:"core-platform"}); const p0 = rows.filter(i => i.priority === "P0"); return { total: rows.length, p0_id: p0[0].id };`}

	if _, err := gw.Execute(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil || res.CacheHits != 1 {
			b.Fatalf("expected 1 cache hit, got res=%+v err=%v", res, err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_Parallel3_CacheHit(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	req := ExecuteRequest{
		Code: `const [g,l,p] = mcp.parallel([
			{call:"github.list_issues",args:{repo:"core-platform"}},
			{call:"linear.list_tasks",args:{team:"platform"}},
			{call:"prometheus.list_alerts",args:{env:"prod"}}
		]);
		return {g:g.length, l:l.length, p:p.length};`,
	}

	if _, err := gw.Execute(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil || res.CacheHits != 3 {
			b.Fatalf("expected 3 cache hits, got res=%+v err=%v", res, err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_Execute_BlobOffload_32KB(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	// Return a >16KB string (default max_output_bytes is 16384) so Context Firewall offloads to blob store (dedup path).
	bigStr := strings.Repeat("abcdefgh01234567", 2048) // 32KB
	req := ExecuteRequest{Code: fmt.Sprintf("return %q;", bigStr)}

	// Prime blob once so benchmark measures steady-state offload dedup.
	if res, err := gw.Execute(ctx, req); err != nil || !res.Offloaded {
		b.Fatalf("expected offload, got res=%+v err=%v", res, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.Execute(ctx, req)
		if err != nil || !res.Offloaded {
			b.Fatalf("expected offload, got res=%+v err=%v", res, err)
		}
		benchExecRes = res
	}
}

func BenchmarkSandbox_SearchTools_5Tools(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 0)
	req := SearchToolsRequest{Query: "github linear issues tasks", Limit: 10}

	if _, err := gw.SearchTools(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.SearchTools(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		benchSearchRes = res
	}
}

func BenchmarkSandbox_SearchTools_500Tools(b *testing.B) {
	ctx := context.Background()
	gw := newBenchGateway(b, 500)
	req := SearchToolsRequest{Query: "production alerts kubernetes", Limit: 10}

	if _, err := gw.SearchTools(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := gw.SearchTools(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		benchSearchRes = res
	}
}

var benchClassicTok, benchGwTok int

func BenchmarkSandbox_EstimateTokenFootprint_5Tools(b *testing.B) {
	gw := newBenchGateway(b, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchClassicTok, benchGwTok = gw.EstimateTokenFootprint()
	}
}

func BenchmarkSandbox_EstimateTokenFootprint_500Tools(b *testing.B) {
	gw := newBenchGateway(b, 500)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchClassicTok, benchGwTok = gw.EstimateTokenFootprint()
	}
}
