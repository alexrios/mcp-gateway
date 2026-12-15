package upstream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func intPtr(v int) *int { return &v }

type staticSecretResolver struct {
	secrets map[string]string
}

func (r staticSecretResolver) ResolveString(_ context.Context, raw string) (string, error) {
	if v, ok := r.secrets[raw]; ok {
		return v, nil
	}
	return raw, nil
}

func (r staticSecretResolver) ResolveEnv(_ context.Context, baseEnv []string, overrides map[string]string) ([]string, error) {
	out := append([]string(nil), baseEnv...)
	for k, v := range overrides {
		if resolved, ok := r.secrets[v]; ok {
			v = resolved
		}
		out = append(out, k+"="+v)
	}
	return out, nil
}

func newHermeticMCPServer(t *testing.T, serverName string) *mcp.Server {
	t.Helper()
	srv := mcp.NewServer(&mcp.Implementation{Name: serverName, Version: "1.0.0"}, nil)

	srv.AddTool(&mcp.Tool{
		Name:        "echo_rows",
		Description: "Returns sample structured rows",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"partition": map[string]any{"type": "string"},
			},
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			StructuredContent: []any{
				map[string]any{"id": 42, "server": serverName},
			},
			Content: []mcp.Content{
				&mcp.TextContent{Text: `[{"id":42,"server":"` + serverName + `"}]`},
			},
		}, nil
	})

	srv.AddResource(&mcp.Resource{
		URI:         "resource://live/spec.json",
		Name:        "spec.json",
		Description: "Live in-memory spec resource",
		MIMEType:    "application/json",
	}, func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{
				{
					URI:      req.Params.URI,
					MIMEType: "application/json",
					Text:     `{"status":"live-ok"}`,
				},
			},
		}, nil
	})

	return srv
}

func decodeMockRows(t *testing.T, res *mcp.CallToolResult) []map[string]any {
	t.Helper()
	if res == nil || len(res.Content) == 0 {
		t.Fatalf("empty CallToolResult")
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("expected *mcp.TextContent, got %T", res.Content[0])
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(tc.Text), &rows); err != nil {
		t.Fatalf("unmarshal mock rows: %v", err)
	}
	return rows
}

func TestMockFixturesListAllToolsAndResources(t *testing.T) {
	m := manifest.DefaultManifest()
	pool := NewPool(ServersFromManifest(m))
	defer func() { _ = pool.Close() }()

	if len(pool.ActiveSessions()) != 0 {
		t.Fatalf("expected 0 active sessions on NewPool, got %v", pool.ActiveSessions())
	}

	ctx := context.Background()

	// Verify ListAllTools across all 5 mock servers with proper ReadOnlyHint annotations.
	allTools, err := pool.ListAllTools(ctx)
	if err != nil {
		t.Fatalf("ListAllTools: %v", err)
	}
	if len(allTools["github"]) != 1 || allTools["github"][0].Name != "list_issues" || !allTools["github"][0].Annotations.ReadOnlyHint {
		t.Fatalf("unexpected github mock tools: %+v", allTools["github"])
	}
	if len(allTools["linear"]) != 2 || !allTools["linear"][0].Annotations.ReadOnlyHint || allTools["linear"][1].Annotations.ReadOnlyHint {
		t.Fatalf("unexpected linear mock tools: %+v", allTools["linear"])
	}
	if len(allTools["prometheus"]) != 1 || !allTools["prometheus"][0].Annotations.ReadOnlyHint {
		t.Fatalf("unexpected prometheus mock tools: %+v", allTools["prometheus"])
	}
	if len(allTools["slack"]) != 1 || allTools["slack"][0].Annotations.ReadOnlyHint {
		t.Fatalf("unexpected slack mock tools: %+v", allTools["slack"])
	}

	// Verify all 5 reference mock tools (both bare and legacy prefixed names).
	ghRes, err := pool.CallTool(ctx, "github", "list_issues", map[string]any{"repo": "payments"})
	if err != nil {
		t.Fatalf("github list_issues: %v", err)
	}
	ghRows := decodeMockRows(t, ghRes)
	if len(ghRows) != 2 || ghRows[0]["repo"] != "payments" || ghRows[0]["id"] != float64(1015) {
		t.Fatalf("unexpected github rows: %#v", ghRows)
	}

	linRes, err := pool.CallTool(ctx, "linear", "list_tasks", map[string]any{"team": "sre"})
	if err != nil {
		t.Fatalf("linear list_tasks: %v", err)
	}
	linRows := decodeMockRows(t, linRes)
	if len(linRows) != 2 || linRows[0]["team"] != "sre" || linRows[0]["task_id"] != "LIN-215" {
		t.Fatalf("unexpected linear rows: %#v", linRows)
	}

	promRes, err := pool.CallTool(ctx, "prometheus", "prometheus__list_alerts", map[string]any{"env": "staging"})
	if err != nil {
		t.Fatalf("prometheus__list_alerts: %v", err)
	}
	promRows := decodeMockRows(t, promRes)
	if len(promRows) != 2 || promRows[0]["env"] != "staging" || promRows[0]["latency_ms"] != 532.5 {
		t.Fatalf("unexpected prometheus rows: %#v", promRows)
	}

	if _, err := pool.CallTool(ctx, "linear", "update_task_status", map[string]any{"task_ids": []string{"LIN-215"}, "status": "in_progress"}); err != nil {
		t.Fatalf("linear update_task_status: %v", err)
	}
	if _, err := pool.CallTool(ctx, "slack", "post_message", map[string]any{"channel": "#sre-war-room", "text": "mitigating"}); err != nil {
		t.Fatalf("slack post_message: %v", err)
	}

	// Verify ListAllResources (3 skills + 1 OpenAPI resource) + SHA-256 verification + tamper hook.
	resources, err := pool.ListAllResources(ctx)
	if err != nil {
		t.Fatalf("ListAllResources: %v", err)
	}
	if len(resources) != 4 {
		t.Fatalf("expected 4 mock resources (3 skills + 1 OpenAPI), got %d", len(resources))
	}

	for _, r := range resources {
		raw, _, err := pool.ReadResource(ctx, r.Server, r.URI)
		if err != nil {
			t.Fatalf("ReadResource(%s): %v", r.URI, err)
		}
		sum := sha256.Sum256(raw)
		if hex.EncodeToString(sum[:]) != r.SHA256 {
			t.Fatalf("digest mismatch on fixture %s", r.URI)
		}
	}

	// Tamper hook returns altered bytes while advertised SHA256 stays original.
	pool.Mock().TamperResource("skill://sre-playbooks/auth-service/SKILL.md", []byte("corrupted"))
	tampered, _, err := pool.ReadResource(ctx, "sre_kb", "skill://sre-playbooks/auth-service/SKILL.md")
	if err != nil || string(tampered) != "corrupted" {
		t.Fatalf("expected tampered bytes, got (%q, %v)", string(tampered), err)
	}
	pool.Mock().ResetTamper("skill://sre-playbooks/auth-service/SKILL.md")

	// Error & latency hooks.
	injected := errors.New("upstream unavailable")
	pool.Mock().SetToolError("github__list_issues", injected)
	if _, err := pool.CallTool(ctx, "github", "list_issues", nil); !errors.Is(err, injected) {
		t.Fatalf("expected injected error, got %v", err)
	}
	pool.Mock().SetToolError("github__list_issues", nil)

	pool.Mock().SetToolDelay("github__list_issues", 200*time.Millisecond)
	shortCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := pool.CallTool(shortCtx, "github", "list_issues", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on delayed mock tool, got %v", err)
	}
}

func TestLiveInMemorySingleflightAndOperations(t *testing.T) {
	srv := newHermeticMCPServer(t, "live-mem")

	var connects atomic.Int64
	var srvMu sync.Mutex
	var srvSessions []*mcp.ServerSession

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"live": {
				Transport: "stdio",
				Mode:      "live",
			},
		},
		WithTransportFactory(func(ctx context.Context, name string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			connects.Add(1)
			time.Sleep(25 * time.Millisecond)
			clientT, serverT := mcp.NewInMemoryTransports()
			ss, err := srv.Connect(context.Background(), serverT, nil)
			if err != nil {
				return nil, err
			}
			srvMu.Lock()
			srvSessions = append(srvSessions, ss)
			srvMu.Unlock()
			return clientT, nil
		}),
	)
	defer func() {
		_ = pool.Close()
		srvMu.Lock()
		for _, ss := range srvSessions {
			_ = ss.Close()
		}
		srvMu.Unlock()
	}()

	// Lazy spawn: 0 connections created in NewPool!
	if connects.Load() != 0 {
		t.Fatalf("expected 0 connections before first RPC, got %d", connects.Load())
	}
	if len(pool.ActiveSessions()) != 0 {
		t.Fatalf("expected 0 active sessions before first RPC")
	}

	// 20 concurrent cold goroutines must trigger exactly 1 connection via singleflight!
	const callers = 20
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := pool.CallTool(context.Background(), "live", "live__echo_rows", map[string]any{"partition": "p1"})
			if err != nil {
				errs <- err
				return
			}
			if res == nil || len(res.Content) == 0 {
				errs <- errors.New("empty tool result")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CallTool failed: %v", err)
	}

	if got := connects.Load(); got != 1 {
		t.Fatalf("expected singleflight to establish exactly 1 session, got %d", got)
	}
	if active := pool.ActiveSessions(); len(active) != 1 || active[0] != "live" {
		t.Fatalf("expected active session [live], got %v", active)
	}

	ctx := context.Background()
	allTools, err := pool.ListAllTools(ctx)
	if err != nil || len(allTools["live"]) != 1 || allTools["live"][0].Name != "echo_rows" {
		t.Fatalf("ListAllTools: got %#v err=%v", allTools, err)
	}

	resources, err := pool.ListAllResources(ctx)
	if err != nil || len(resources) != 1 || resources[0].URI != "resource://live/spec.json" {
		t.Fatalf("ListAllResources: got %#v err=%v", resources, err)
	}

	raw, mimeType, err := pool.ReadResource(ctx, "live", "resource://live/spec.json")
	if err != nil || mimeType != "application/json" || string(raw) != `{"status":"live-ok"}` {
		t.Fatalf("ReadResource: got (%q, %q, %v)", string(raw), mimeType, err)
	}

	if _, err := pool.Ping(ctx, "live"); err != nil {
		t.Fatalf("Ping: %v", err)
	}
}

func TestLiveCrashReconnectAndIdleReaper(t *testing.T) {
	srv := newHermeticMCPServer(t, "reconnect-srv")

	var connects atomic.Int64
	var srvMu sync.Mutex
	var currentServerSess *mcp.ServerSession
	var allServerSess []*mcp.ServerSession

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"worker": {
				Transport:   "stdio",
				Mode:        "live",
				MaxRestarts: intPtr(2),
				IdleTimeout: manifest.Duration(120 * time.Millisecond),
			},
		},
		WithReaperInterval(30*time.Millisecond),
		WithTransportFactory(func(ctx context.Context, _ string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			connects.Add(1)
			clientT, serverT := mcp.NewInMemoryTransports()
			ss, err := srv.Connect(context.Background(), serverT, nil)
			if err != nil {
				return nil, err
			}
			srvMu.Lock()
			currentServerSess = ss
			allServerSess = append(allServerSess, ss)
			srvMu.Unlock()
			return clientT, nil
		}),
	)
	defer func() {
		_ = pool.Close()
		srvMu.Lock()
		for _, ss := range allServerSess {
			_ = ss.Close()
		}
		srvMu.Unlock()
	}()

	ctx := context.Background()
	if _, err := pool.CallTool(ctx, "worker", "echo_rows", nil); err != nil {
		t.Fatalf("initial CallTool: %v", err)
	}
	if connects.Load() != 1 {
		t.Fatalf("expected 1 connect, got %d", connects.Load())
	}

	// Simulate upstream crash by closing server side of the transport.
	srvMu.Lock()
	_ = currentServerSess.Close()
	srvMu.Unlock()
	time.Sleep(20 * time.Millisecond)

	// Next CallTool must automatically reconnect and succeed!
	if _, err := pool.CallTool(ctx, "worker", "echo_rows", nil); err != nil {
		t.Fatalf("CallTool after crash: %v", err)
	}
	if connects.Load() != 2 {
		t.Fatalf("expected reconnect (connects=2), got %d", connects.Load())
	}

	// Wait for background idle reaper to reap the idle session.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(pool.ActiveSessions()) == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if active := pool.ActiveSessions(); len(active) != 0 {
		t.Fatalf("expected idle reaper to close session, still active: %v", active)
	}
}

func TestStreamableHTTPBearerAuthAndUpdateServers(t *testing.T) {
	srv := newHermeticMCPServer(t, "http-srv")
	mcpHandler := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, nil)

	var seenAuth atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth.Store(r.Header.Get("Authorization"))
		if r.Header.Get("Authorization") != "Bearer top-secret-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mcpHandler.ServeHTTP(w, r)
	}))
	defer ts.Close()

	resolver := staticSecretResolver{
		secrets: map[string]string{
			"secret://opq/api_key": "top-secret-token",
		},
	}

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"remote": {
				Transport: "http",
				Mode:      "live",
				URL:       ts.URL,
				Auth: &manifest.AuthConfig{
					Type:  "bearer",
					Token: "secret://opq/api_key",
				},
			},
		},
		WithSecretResolver(resolver),
	)
	defer func() { _ = pool.Close() }()

	res, err := pool.CallTool(context.Background(), "remote", "echo_rows", nil)
	if err != nil {
		t.Fatalf("HTTP CallTool: %v", err)
	}
	if res == nil || len(res.Content) == 0 {
		t.Fatalf("expected non-empty HTTP CallTool result")
	}
	if got, _ := seenAuth.Load().(string); got != "Bearer top-secret-token" {
		t.Fatalf("expected Authorization header 'Bearer top-secret-token', got %q", got)
	}

	// UpdateServers removing "remote" should cleanly close its warm session.
	pool.UpdateServers(map[string]manifest.UpstreamServer{})
	if active := pool.ActiveSessions(); len(active) != 0 {
		t.Fatalf("expected 0 active sessions after UpdateServers removal, got %v", active)
	}
}

func TestMaxRestartsZeroDoesZeroRestarts(t *testing.T) {
	var connects atomic.Int64
	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"noretry": {
				Transport:   "stdio",
				Mode:        "live",
				MaxRestarts: intPtr(0),
			},
		},
		WithTransportFactory(func(ctx context.Context, _ string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			connects.Add(1)
			return nil, errors.New("dial failed")
		}),
	)
	defer func() { _ = pool.Close() }()

	_, err := pool.CallTool(context.Background(), "noretry", "echo_rows", nil)
	if err == nil {
		t.Fatalf("expected error when dial fails")
	}
	if got := connects.Load(); got != 1 {
		t.Fatalf("expected max_restarts=0 to attempt exactly 1 dial (0 restarts), got %d", got)
	}
}

func TestCallToolNonRetryableNeverDoubleExecutesOnCrash(t *testing.T) {
	var toolExecs atomic.Int64
	var connects atomic.Int64
	var srvMu sync.Mutex
	var currentServerConn net.Conn
	var allConns []net.Conn
	var allServerSess []*mcp.ServerSession

	srv := mcp.NewServer(&mcp.Implementation{Name: "crash-on-mutate", Version: "1.0.0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "charge_card",
		Description: "Non-idempotent mutation",
		InputSchema: map[string]any{"type": "object"},
	}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		toolExecs.Add(1)
		// Simulate abrupt upstream process crash mid-RPC by closing the server pipe immediately.
		srvMu.Lock()
		sc := currentServerConn
		srvMu.Unlock()
		if sc != nil {
			_ = sc.Close()
		}
		return nil, errors.New("server crashed mid-mutation")
	})

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"billing": {
				Transport:   "stdio",
				Mode:        "live",
				MaxRestarts: intPtr(3),
			},
		},
		WithTransportFactory(func(ctx context.Context, _ string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			connects.Add(1)
			cConn, sConn := net.Pipe()
			ss, err := srv.Connect(context.Background(), &mcp.IOTransport{Reader: sConn, Writer: sConn}, nil)
			if err != nil {
				_ = cConn.Close()
				_ = sConn.Close()
				return nil, err
			}
			srvMu.Lock()
			currentServerConn = sConn
			allConns = append(allConns, cConn, sConn)
			allServerSess = append(allServerSess, ss)
			srvMu.Unlock()
			return &mcp.IOTransport{Reader: cConn, Writer: cConn}, nil
		}),
	)
	defer func() {
		_ = pool.Close()
		srvMu.Lock()
		for _, c := range allConns {
			_ = c.Close()
		}
		for _, ss := range allServerSess {
			_ = ss.Close()
		}
		srvMu.Unlock()
	}()

	_, err := pool.CallToolWithRetry(context.Background(), "billing", "charge_card", nil, false)
	if err == nil {
		t.Fatalf("expected error from crashed non-retryable mutation")
	}
	if got := toolExecs.Load(); got != 1 {
		t.Fatalf("non-retryable mutation double-executed! execs=%d, want 1", got)
	}
	if got := connects.Load(); got != 1 {
		t.Fatalf("non-retryable mutation must not auto-reconnect & retry: connects=%d, want 1", got)
	}
}

func TestRPCHistoryBoundedRingBuffer(t *testing.T) {
	pool := NewPool(ServersFromManifest(manifest.DefaultManifest()))
	defer func() { _ = pool.Close() }()

	const total = 1250
	for i := 0; i < total; i++ {
		pool.recordRPC(fmt.Sprintf("call:%04d", i))
	}

	if got := pool.RPCCount(); got != total {
		t.Fatalf("RPCCount = %d, want %d", got, total)
	}
	hist := pool.RPCHistory()
	if len(hist) != maxRPCHistory {
		t.Fatalf("len(RPCHistory) = %d, want %d", len(hist), maxRPCHistory)
	}
	if hist[0] != "call:0250" {
		t.Fatalf("oldest retained entry = %q, want %q", hist[0], "call:0250")
	}
	if hist[len(hist)-1] != "call:1249" {
		t.Fatalf("newest retained entry = %q, want %q", hist[len(hist)-1], "call:1249")
	}
}

type replaceRedactor struct {
	secret string
}

func (r replaceRedactor) RedactString(s string) string {
	return strings.ReplaceAll(s, r.secret, "[REDACTED]")
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestUpstreamStderrSecretsRedacted(t *testing.T) {
	const leakedSecret = "ghp_0123456789abcdef0123456789abcdef"

	var logBuf lockedBuffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"leaky": {
				Transport:      "stdio",
				Mode:           "live",
				Command:        manifest.CommandList{"sh"},
				Args:           []string{"-c", "echo 'auth failed with token " + leakedSecret + "' >&2; exit 1"},
				MaxRestarts:    intPtr(0),
				StartupTimeout: manifest.Duration(5 * time.Second),
			},
		},
		WithLogger(logger),
		WithRedactor(replaceRedactor{secret: leakedSecret}),
	)
	defer func() { _ = pool.Close() }()

	_, err := pool.CallTool(context.Background(), "leaky", "echo_rows", nil)
	if err == nil {
		t.Fatalf("expected error from exiting stdio child")
	}

	logged := logBuf.String()
	if strings.Contains(logged, leakedSecret) {
		t.Fatalf("upstream stderr leaked plaintext secret into logs: %s", logged)
	}
	if !strings.Contains(logged, "[REDACTED]") {
		t.Fatalf("expected redacted upstream stderr line in logs, got: %s", logged)
	}
}

func TestSingleflightCallerCancellationDoesNotPoisonCoalescedCaller(t *testing.T) {
	srv := newHermeticMCPServer(t, "sf-detach")

	var connects atomic.Int64
	var srvMu sync.Mutex
	var srvSessions []*mcp.ServerSession
	dialStarted := make(chan struct{}, 1)

	pool := NewPool(
		map[string]manifest.UpstreamServer{
			"slow": {
				Transport:      "stdio",
				Mode:           "live",
				StartupTimeout: manifest.Duration(5 * time.Second),
			},
		},
		WithTransportFactory(func(ctx context.Context, _ string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			connects.Add(1)
			select {
			case dialStarted <- struct{}{}:
			default:
			}
			select {
			case <-time.After(80 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			clientT, serverT := mcp.NewInMemoryTransports()
			ss, err := srv.Connect(context.Background(), serverT, nil)
			if err != nil {
				return nil, err
			}
			srvMu.Lock()
			srvSessions = append(srvSessions, ss)
			srvMu.Unlock()
			return clientT, nil
		}),
	)
	defer func() {
		_ = pool.Close()
		srvMu.Lock()
		for _, ss := range srvSessions {
			_ = ss.Close()
		}
		srvMu.Unlock()
	}()

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	errA := make(chan error, 1)
	errB := make(chan error, 1)

	go func() {
		_, err := pool.CallTool(ctxA, "slow", "echo_rows", nil)
		errA <- err
	}()

	<-dialStarted

	go func() {
		res, err := pool.CallTool(context.Background(), "slow", "echo_rows", nil)
		if err == nil && (res == nil || len(res.Content) == 0) {
			err = errors.New("empty result for caller B")
		}
		errB <- err
	}()

	// Give Caller B a brief moment to join the in-flight singleflight call, then cancel Caller A.
	time.Sleep(15 * time.Millisecond)
	cancelStart := time.Now()
	cancelA()

	if err := <-errA; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Caller A to fail with context.Canceled, got: %v", err)
	}
	if elapsed := time.Since(cancelStart); elapsed > 40*time.Millisecond {
		t.Fatalf("expected Caller A to return promptly on cancel, took %s", elapsed)
	}
	if err := <-errB; err != nil {
		t.Fatalf("expected coalesced Caller B to succeed despite Caller A cancel, got: %v", err)
	}
	if got := connects.Load(); got != 1 {
		t.Fatalf("expected singleflight to dial exactly once, got %d", got)
	}
}

func TestListAllToolsAndResourcesConcurrentFanOutDeterministic(t *testing.T) {
	serverNames := []string{"s4", "s1", "s3", "s2"}
	cfgs := make(map[string]manifest.UpstreamServer, len(serverNames)+1)
	servers := make(map[string]*mcp.Server, len(serverNames))
	for _, name := range serverNames {
		cfgs[name] = manifest.UpstreamServer{Transport: "stdio", Mode: "live", MaxRestarts: intPtr(0)}
		servers[name] = newHermeticMCPServer(t, name)
	}
	cfgs["s_fail"] = manifest.UpstreamServer{Transport: "stdio", Mode: "live", MaxRestarts: intPtr(0)}

	var srvMu sync.Mutex
	var srvSessions []*mcp.ServerSession

	pool := NewPool(
		cfgs,
		WithTransportFactory(func(ctx context.Context, name string, _ manifest.UpstreamServer) (mcp.Transport, error) {
			time.Sleep(35 * time.Millisecond)
			if name == "s_fail" {
				return nil, errors.New("unreachable upstream")
			}
			clientT, serverT := mcp.NewInMemoryTransports()
			ss, err := servers[name].Connect(context.Background(), serverT, nil)
			if err != nil {
				return nil, err
			}
			srvMu.Lock()
			srvSessions = append(srvSessions, ss)
			srvMu.Unlock()
			return clientT, nil
		}),
	)
	defer func() {
		_ = pool.Close()
		srvMu.Lock()
		for _, ss := range srvSessions {
			_ = ss.Close()
		}
		srvMu.Unlock()
	}()

	start := time.Now()
	allTools, err := pool.ListAllTools(context.Background())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("ListAllTools: %v", err)
	}
	// 5 servers * 35ms sequential = 175ms; concurrent fan-out should finish well below 130ms.
	if elapsed >= 135*time.Millisecond {
		t.Fatalf("expected concurrent fan-out in ListAllTools (<135ms), took %s", elapsed)
	}
	if len(allTools) != 4 {
		t.Fatalf("expected 4 healthy servers in ListAllTools, got %d (%v)", len(allTools), allTools)
	}

	resources, err := pool.ListAllResources(context.Background())
	if err != nil {
		t.Fatalf("ListAllResources: %v", err)
	}
	wantOrder := []string{"s1", "s2", "s3", "s4"}
	if len(resources) != len(wantOrder) {
		t.Fatalf("expected %d resources, got %d: %+v", len(wantOrder), len(resources), resources)
	}
	for i, wantSrv := range wantOrder {
		if resources[i].Server != wantSrv {
			t.Fatalf("resources[%d].Server = %q, want %q (deterministic sorted order)", i, resources[i].Server, wantSrv)
		}
	}
}

func TestBuildHTTPClientWrappingAndEnvResolverFastPath(t *testing.T) {
	// Plain HTTP client without headers or auth must not wrap transport in headerAuthRoundTripper.
	plainClient, err := buildHTTPClient(context.Background(), manifest.UpstreamServer{
		Transport: "http",
		URL:       "http://127.0.0.1:8080/mcp",
	}, defaultEnvResolver{})
	if err != nil {
		t.Fatalf("buildHTTPClient plain: %v", err)
	}
	if _, wrapped := plainClient.Transport.(*headerAuthRoundTripper); wrapped {
		t.Fatalf("expected plain HTTP client without headers/auth to skip headerAuthRoundTripper wrapper")
	}

	// Bearer auth client wraps transport and pre-formats Authorization header once.
	authClient, err := buildHTTPClient(context.Background(), manifest.UpstreamServer{
		Transport: "http",
		URL:       "http://127.0.0.1:8080/mcp",
		Auth: &manifest.AuthConfig{
			Type:  "bearer",
			Token: "tok-123",
		},
	}, defaultEnvResolver{})
	if err != nil {
		t.Fatalf("buildHTTPClient bearer: %v", err)
	}
	rt, ok := authClient.Transport.(*headerAuthRoundTripper)
	if !ok {
		t.Fatalf("expected *headerAuthRoundTripper for bearer auth, got %T", authClient.Transport)
	}
	if rt.authHeader != "Bearer tok-123" {
		t.Fatalf("expected pre-formatted authHeader 'Bearer tok-123', got %q", rt.authHeader)
	}

	// defaultEnvResolver fast-path and expansion.
	t.Setenv("MCPGW_TEST_ENV_VAR", "resolved-val")
	var r defaultEnvResolver
	if got, err := r.ResolveString(context.Background(), "plain-value-no-placeholders"); err != nil || got != "plain-value-no-placeholders" {
		t.Fatalf("ResolveString plain: got (%q, %v)", got, err)
	}
	if got, err := r.ResolveString(context.Background(), "prefix-${MCPGW_TEST_ENV_VAR}-suffix"); err != nil || got != "prefix-resolved-val-suffix" {
		t.Fatalf("ResolveString env: got (%q, %v)", got, err)
	}
	if _, err := r.ResolveString(context.Background(), "secret://vault/item"); err == nil {
		t.Fatalf("expected error for secret:// URI on defaultEnvResolver")
	}
}

func TestPoolSetRedactorConcurrentAtomicSwap(t *testing.T) {
	pool := NewPool(ServersFromManifest(manifest.DefaultManifest()))
	defer func() { _ = pool.Close() }()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			if i%2 == 0 {
				pool.SetRedactor(replaceRedactor{secret: "SECRET"})
			} else {
				pool.SetRedactor(nil)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = pool.redactString("token=SECRET")
		}
	}()
	wg.Wait()

	pool.SetRedactor(replaceRedactor{secret: "SECRET"})
	if got := pool.redactString("token=SECRET"); got != "token=[REDACTED]" {
		t.Fatalf("expected redacted output, got %q", got)
	}
	pool.SetRedactor(nil)
	if got := pool.redactString("token=SECRET"); got != "token=SECRET" {
		t.Fatalf("expected unredacted output after nil redactor, got %q", got)
	}
}
