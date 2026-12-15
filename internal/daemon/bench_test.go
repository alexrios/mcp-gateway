package daemon

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
	"github.com/coreaiutils/mcp-gateway/internal/server"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func setupUDSDaemonClient(b *testing.B) (*mcp.ClientSession, *sandbox.Gateway) {
	b.Helper()
	ctx := context.Background()
	tmp := b.TempDir()
	sockPath := filepath.Join(tmp, "d.sock")

	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.Gateway.DaemonSocket = sockPath

	gw, err := sandbox.NewGateway(ctx, m)
	if err != nil {
		b.Fatal(err)
	}
	gwSrv := server.New(gw)
	d, err := New(gwSrv, Config{
		SocketPath:    sockPath,
		ShutdownGrace: 2 * time.Second,
	})
	if err != nil {
		_ = gw.Close()
		b.Fatal(err)
	}
	if err := d.Start(ctx); err != nil {
		_ = gw.Close()
		b.Fatal(err)
	}

	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		_ = d.Shutdown(context.Background())
		_ = gw.Close()
		b.Fatal(err)
	}
	sc := &safeCloseConn{Conn: conn}

	client := mcp.NewClient(&mcp.Implementation{Name: "uds-bench-client", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.IOTransport{Reader: sc, Writer: sc}, nil)
	if err != nil {
		_ = sc.Close()
		_ = d.Shutdown(context.Background())
		_ = gw.Close()
		b.Fatal(err)
	}

	b.Cleanup(func() {
		_ = session.Close()
		_ = sc.Close()
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = d.Shutdown(shutCtx)
		_ = gw.Close()
	})
	return session, gw
}

func BenchmarkDaemon_UDS_ToolsList(b *testing.B) {
	ctx := context.Background()
	session, _ := setupUDSDaemonClient(b)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := session.ListTools(ctx, nil)
		if err != nil || len(res.Tools) != 2 {
			b.Fatalf("ListTools failed: err=%v", err)
		}
	}
}

func BenchmarkDaemon_UDS_ExecuteCacheHit(b *testing.B) {
	ctx := context.Background()
	session, _ := setupUDSDaemonClient(b)
	params := &mcp.CallToolParams{
		Name:      server.ToolExecute,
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

func BenchmarkDaemon_UDS_ExecuteReturn12KB(b *testing.B) {
	ctx := context.Background()
	session, gw := setupUDSDaemonClient(b)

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
		Name:      server.ToolExecute,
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
