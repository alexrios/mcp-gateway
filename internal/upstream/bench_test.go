package upstream

import (
	"context"
	"testing"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var (
	benchCallRes *mcp.CallToolResult
	benchEnvStr  string
)

func BenchmarkUpstream_Mock_CallTool(b *testing.B) {
	ctx := context.Background()
	pool := NewPool(map[string]manifest.UpstreamServer{
		"github": {Mode: "mock", Transport: "stdio"},
	})
	b.Cleanup(func() { _ = pool.Close() })
	args := map[string]any{"repo": "core-platform"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := pool.CallTool(ctx, "github", "list_issues", args)
		if err != nil {
			b.Fatal(err)
		}
		benchCallRes = res
	}
}

func BenchmarkUpstream_LiveInMemory_CallTool(b *testing.B) {
	ctx := context.Background()
	srv := mcp.NewServer(&mcp.Implementation{Name: "bench-live", Version: "1.0.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "echo_rows",
		Description: "Returns sample structured rows",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{
				&mcp.TextContent{Text: `[{"id":42,"server":"live"}]`},
			},
		}, nil
	})

	srvCtx, cancelSrv := context.WithCancel(ctx)
	var srvDone chan error

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"live": {Mode: "live", Transport: "stdio"},
		},
		WithTransportFactory(func(_ context.Context, _ string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			ct, st := mcp.NewInMemoryTransports()
			srvDone = make(chan error, 1)
			go func() {
				srvDone <- srv.Run(srvCtx, st)
			}()
			return ct, nil
		}),
	)
	b.Cleanup(func() {
		_ = pool.Close()
		cancelSrv()
		if srvDone != nil {
			<-srvDone
		}
	})

	// Warm persistent session.
	args := map[string]any{}
	if _, err := pool.CallTool(ctx, "live", "echo_rows", args); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := pool.CallTool(ctx, "live", "echo_rows", args)
		if err != nil {
			b.Fatal(err)
		}
		benchCallRes = res
	}
}

func BenchmarkUpstream_EnvResolve_LiteralFastPath(b *testing.B) {
	ctx := context.Background()
	var r defaultEnvResolver
	raw := "https://api.example.internal/v1/mcp"

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, err := r.ResolveString(ctx, raw)
		if err != nil {
			b.Fatal(err)
		}
		benchEnvStr = s
	}
}
