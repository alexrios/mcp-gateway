package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func setupInMemoryMCPClient(b *testing.B) (*mcp.ClientSession, *sandbox.Gateway) {
	b.Helper()
	ctx := context.Background()
	tmp := b.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.Gateway.DaemonSocket = filepath.Join(tmp, "d.sock")

	gw, err := sandbox.NewGateway(ctx, m)
	if err != nil {
		b.Fatal(err)
	}

	mcpSrv := New(gw)
	srv, cleanup := mcpSrv.NewMCPServer(ctx)
	clientTransport, serverTransport := mcp.NewInMemoryTransports()

	srvCtx, cancelSrv := context.WithCancel(ctx)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- srv.Run(srvCtx, serverTransport)
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "bench-client", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		cancelSrv()
		<-srvDone
		cleanup()
		_ = gw.Close()
		b.Fatal(err)
	}

	b.Cleanup(func() {
		_ = session.Close()
		cancelSrv()
		<-srvDone
		cleanup()
		_ = gw.Close()
	})
	return session, gw
}

func BenchmarkServer_InMemory_ToolsList(b *testing.B) {
	ctx := context.Background()
	session, _ := setupInMemoryMCPClient(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := session.ListTools(ctx, nil)
		if err != nil || len(res.Tools) != 2 {
			b.Fatalf("ListTools failed: err=%v tools=%d", err, len(res.Tools))
		}
	}
}

func BenchmarkServer_InMemory_SearchTools(b *testing.B) {
	ctx := context.Background()
	session, _ := setupInMemoryMCPClient(b)
	params := &mcp.CallToolParams{
		Name:      ToolSearchTools,
		Arguments: map[string]any{"query": "github linear issues", "limit": 10},
	}

	if _, err := session.CallTool(ctx, params); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := session.CallTool(ctx, params)
		if err != nil || res.IsError {
			b.Fatalf("search_tools failed: err=%v", err)
		}
	}
}

func BenchmarkServer_InMemory_ExecuteCacheHit(b *testing.B) {
	ctx := context.Background()
	session, _ := setupInMemoryMCPClient(b)
	params := &mcp.CallToolParams{
		Name:      ToolExecute,
		Arguments: map[string]any{"code": `return mcp.github.list_issues({repo:"core-platform"}).length;`},
	}

	if _, err := session.CallTool(ctx, params); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := session.CallTool(ctx, params)
		if err != nil || res.IsError {
			b.Fatalf("execute failed: err=%v", err)
		}
	}
}

func BenchmarkServer_InMemory_ExecuteReturn12KB(b *testing.B) {
	ctx := context.Background()
	session, gw := setupInMemoryMCPClient(b)

	// Return ~12KB JSON directly (below 16KB offload threshold) to measure double-marshaling in handleExecute!
	rows := make([]map[string]any, 45)
	for i := range rows {
		rows[i] = map[string]any{
			"id":          1000 + i,
			"service":     "auth-service",
			"priority":    "P1",
			"state":       "open",
			"environment": "sa-east-1a-prod",
			"summary":     "Service latency elevated on primary cluster shard; monitor replication lag carefully.",
		}
	}
	raw, _ := json.Marshal(rows)
	gw.Pool().Mock().RegisterToolHandler("github__list_issues", func(_ context.Context, _ map[string]any) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})

	params := &mcp.CallToolParams{
		Name:      ToolExecute,
		Arguments: map[string]any{"code": `return mcp.github.list_issues({repo:"core-platform"});`},
	}
	if _, err := session.CallTool(ctx, params); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := session.CallTool(ctx, params)
		if err != nil || res.IsError {
			b.Fatalf("execute failed: err=%v", err)
		}
	}
}
