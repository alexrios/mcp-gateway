package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
	"github.com/coreaiutils/mcp-gateway/internal/server"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func newTestGateway(t *testing.T) *server.GatewayServer {
	t.Helper()
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"

	gw, err := sandbox.NewGateway(context.Background(), m)
	if err != nil {
		t.Fatalf("sandbox.NewGateway: %v", err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	return server.New(gw)
}

func connectViaShim(t *testing.T, ctx context.Context, sockPath string) (*mcp.ClientSession, *bytes.Buffer, func()) {
	t.Helper()
	return connectViaShimWithOpts(t, ctx, ConnectOptions{
		SocketPath: sockPath,
		AutoStart:  false,
	})
}

func connectViaShimWithOpts(t *testing.T, ctx context.Context, opts ConnectOptions) (*mcp.ClientSession, *bytes.Buffer, func()) {
	t.Helper()

	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()

	var stdoutCapture bytes.Buffer
	var capMu sync.Mutex
	teeOut := &lockedTeeWriter{w: s2cW, buf: &stdoutCapture, mu: &capMu}

	shimCtx, cancelShim := context.WithCancel(ctx)
	shimDone := make(chan error, 1)
	go func() {
		defer s2cW.Close()
		shimDone <- ConnectStdio(shimCtx, opts, c2sR, teeOut)
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "uds-test-client", Version: "1.0.0"}, nil)
	sess, err := client.Connect(ctx, &mcp.IOTransport{
		Reader: s2cR,
		Writer: c2sW,
	}, nil)
	if err != nil {
		cancelShim()
		_ = c2sW.Close()
		_ = s2cR.Close()
		<-shimDone
		t.Fatalf("client.Connect via shim: %v", err)
	}

	cleanup := func() {
		_ = sess.Close()
		_ = c2sW.Close()
		_ = s2cR.Close()
		cancelShim()
		<-shimDone
	}
	return sess, &stdoutCapture, cleanup
}

type lockedTeeWriter struct {
	w   io.Writer
	buf *bytes.Buffer
	mu  *sync.Mutex
}

func (l *lockedTeeWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	_, _ = l.buf.Write(p)
	l.mu.Unlock()
	return l.w.Write(p)
}

func decodeExecuteOutput(t *testing.T, res *mcp.CallToolResult) sandbox.ExecuteResult {
	t.Helper()
	if res == nil {
		t.Fatalf("nil CallToolResult")
	}
	if res.IsError {
		t.Fatalf("unexpected tool error: %+v", res.Content)
	}
	var out sandbox.ExecuteResult
	if res.StructuredContent != nil {
		raw, err := json.Marshal(res.StructuredContent)
		if err != nil {
			t.Fatalf("marshal StructuredContent: %v", err)
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("unmarshal ExecuteResult: %v", err)
		}
		return out
	}
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok && tc != nil && tc.Text != "" {
			if err := json.Unmarshal([]byte(tc.Text), &out); err != nil {
				t.Fatalf("unmarshal TextContent ExecuteResult: %v", err)
			}
			return out
		}
	}
	t.Fatalf("empty CallToolResult")
	return out
}

func TestTwoConcurrentClientsSharedUDSCache(t *testing.T) {
	gw := newTestGateway(t)

	// Keep Unix socket path short (<108 bytes).
	tmpDir, err := os.MkdirTemp("", "mcpgw-uds-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	sockPath := filepath.Join(tmpDir, "d.sock")
	pidPath := filepath.Join(tmpDir, "d.pid")
	lockPath := filepath.Join(tmpDir, "d.lock")

	// Plant a stale socket file to verify stale socket cleanup.
	if err := os.WriteFile(sockPath, []byte("stale"), 0o600); err != nil {
		t.Fatalf("plant stale socket: %v", err)
	}

	d, err := New(gw, Config{
		SocketPath: sockPath,
		LockPath:   lockPath,
		PIDPath:    pidPath,
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	// Verify 0600 permissions on primary & companion read-only sockets and PID file creation.
	info, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected socket mode 0600, got %o", perm)
	}
	roSockPath := ReadOnlySocketPath(sockPath)
	roInfo, err := os.Stat(roSockPath)
	if err != nil {
		t.Fatalf("stat companion read-only socket %q: %v", roSockPath, err)
	}
	if perm := roInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected read-only socket mode 0600, got %o", perm)
	}
	if _, err := os.Stat(pidPath); err != nil {
		t.Fatalf("expected PID file at %s: %v", pidPath, err)
	}

	// A second daemon on the same lockfile must fail with ErrAlreadyRunning.
	d2, err := New(gw, Config{
		SocketPath: sockPath,
		LockPath:   lockPath,
		PIDPath:    pidPath,
	})
	if err != nil {
		t.Fatalf("second daemon.New: %v", err)
	}
	if err := d2.Start(ctx); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("expected ErrAlreadyRunning for duplicate daemon, got %v", err)
	}

	// Connect 2 concurrent clients via ConnectStdio shim to the single shared daemon.
	sess1, outBuf1, cleanup1 := connectViaShim(t, ctx, sockPath)
	sess2, outBuf2, cleanup2 := connectViaShim(t, ctx, sockPath)

	code := `return mcp.github.list_issues({ repo: "core-platform" }).map(i => ({ id: i.id, service: i.service }));`

	// Client 1 executes -> warms shared ResponseCache.
	res1, err := sess1.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": code},
	})
	if err != nil {
		t.Fatalf("client 1 CallTool: %v", err)
	}
	e1 := decodeExecuteOutput(t, res1)
	if e1.UpstreamRPCs != 1 || e1.CacheHits != 0 {
		t.Fatalf("expected client 1 cold fetch (rpcs=1, hits=0), got rpcs=%d hits=%d", e1.UpstreamRPCs, e1.CacheHits)
	}

	// Client 2 executes the exact same script -> immediate shared ResponseCache hit (0 upstream RPCs!).
	res2, err := sess2.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": code},
	})
	if err != nil {
		t.Fatalf("client 2 CallTool: %v", err)
	}
	e2 := decodeExecuteOutput(t, res2)
	if e2.UpstreamRPCs != 0 || e2.CacheHits < 1 {
		t.Fatalf("expected client 2 shared cache hit (rpcs=0, hits>=1), got rpcs=%d hits=%d", e2.UpstreamRPCs, e2.CacheHits)
	}

	// Fire concurrent execute calls from both clients simultaneously to prove race safety.
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for i := 0; i < 2; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			r, e := sess1.CallTool(ctx, &mcp.CallToolParams{
				Name:      server.ToolExecute,
				Arguments: map[string]any{"code": code},
			})
			if e != nil || r.IsError {
				errCh <- errors.New("client 1 concurrent execute failed")
			}
		}()
		go func() {
			defer wg.Done()
			r, e := sess2.CallTool(ctx, &mcp.CallToolParams{
				Name:      server.ToolExecute,
				Arguments: map[string]any{"code": code},
			})
			if e != nil || r.IsError {
				errCh <- errors.New("client 2 concurrent execute failed")
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent UDS client error: %v", e)
	}

	cleanup1()
	cleanup2()

	// Verify shim stdout streams contain strictly valid JSON-RPC 2.0 lines.
	for idx, buf := range []*bytes.Buffer{outBuf1, outBuf2} {
		scanner := bufio.NewScanner(bytes.NewReader(buf.Bytes()))
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		lines := 0
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			lines++
			var obj map[string]any
			if err := json.Unmarshal([]byte(line), &obj); err != nil {
				t.Fatalf("client %d shim stdout non-JSON line: %q (%v)", idx+1, line, err)
			}
			if obj["jsonrpc"] != "2.0" {
				t.Fatalf("client %d shim stdout missing jsonrpc=2.0: %q", idx+1, line)
			}
		}
		if lines < 2 {
			t.Fatalf("client %d expected >= 2 JSON-RPC lines, got %d", idx+1, lines)
		}
	}

	// Clean shutdown must remove socket and PID files.
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	if err := d.Shutdown(shutCtx); err != nil {
		t.Fatalf("daemon.Shutdown: %v", err)
	}
	if _, err := os.Stat(sockPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected socket file removed after shutdown, stat err=%v", err)
	}
	if _, err := os.Stat(roSockPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected read-only socket file removed after shutdown, stat err=%v", err)
	}
	if _, err := os.Stat(pidPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected PID file removed after shutdown, stat err=%v", err)
	}
}

func TestStreamableHTTPHealthzAndMetrics(t *testing.T) {
	gw := newTestGateway(t)

	d, err := New(gw, Config{
		HTTPListen: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		if err := d.Shutdown(shutCtx); err != nil {
			t.Errorf("daemon.Shutdown: %v", err)
		}
	}()

	baseURL := "http://" + d.HTTPAddr()

	// 1. Connect via MCP StreamableClientTransport to /mcp.
	client := mcp.NewClient(&mcp.Implementation{Name: "http-test-client", Version: "1.0.0"}, nil)
	sess, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: baseURL + "/mcp",
	}, nil)
	if err != nil {
		t.Fatalf("StreamableClientTransport Connect: %v", err)
	}
	defer sess.Close()

	toolsRes, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools over Streamable HTTP: %v", err)
	}
	if len(toolsRes.Tools) != 2 {
		t.Fatalf("expected strictly 2 tools over HTTP, got %d", len(toolsRes.Tools))
	}

	callRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": `return mcp.linear.list_tasks({ team: "platform" }).map(t => t.task_id);`},
	})
	if err != nil {
		t.Fatalf("CallTool over Streamable HTTP: %v", err)
	}
	eOut := decodeExecuteOutput(t, callRes)
	if eOut.UpstreamRPCs != 1 {
		t.Fatalf("unexpected HTTP execute output: %+v", eOut)
	}

	// 2. Check GET /healthz returns strictly minimal {"status":"ok"} with no unauthenticated metadata leakage.
	healthResp, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	defer healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status=%d", healthResp.StatusCode)
	}
	var rawHealth map[string]any
	if err := json.NewDecoder(healthResp.Body).Decode(&rawHealth); err != nil {
		t.Fatalf("decode /healthz: %v", err)
	}
	if len(rawHealth) != 1 || rawHealth["status"] != "ok" {
		t.Fatalf("expected minimal /healthz {\"status\":\"ok\"}, got: %+v", rawHealth)
	}

	// 3. Check GET /metrics.
	metricsResp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", metricsResp.StatusCode)
	}
	var metrics MetricsResponse
	if err := json.NewDecoder(metricsResp.Body).Decode(&metrics); err != nil {
		t.Fatalf("decode /metrics: %v", err)
	}
	if metrics.ResponseCache.Entries < 1 || metrics.UpstreamRPCCount < 1 {
		t.Fatalf("expected warmed cache & upstream RPCs in /metrics, got %+v", metrics)
	}
	if metrics.Telemetry == nil || metrics.Telemetry.TotalCalls < 1 {
		t.Fatalf("expected telemetry summary in /metrics, got %+v", metrics.Telemetry)
	}
}

func TestHTTPBearerTokenAuth(t *testing.T) {
	gw := newTestGateway(t)

	d, err := New(gw, Config{
		HTTPListen:  "127.0.0.1:0",
		BearerToken: "super-secret-test-token",
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		if err := d.Shutdown(shutCtx); err != nil {
			t.Errorf("daemon.Shutdown: %v", err)
		}
	}()

	baseURL := "http://" + d.HTTPAddr()
	httpClient := &http.Client{Timeout: 5 * time.Second}
	defer httpClient.CloseIdleConnections()

	// /healthz remains accessible without auth.
	resp, err := httpClient.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}

	// /metrics without bearer token must return 401.
	resp, err = httpClient.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics unauth: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /metrics, got %d", resp.StatusCode)
	}

	// /metrics with valid bearer token must return 200.
	req, _ := http.NewRequest(http.MethodGet, baseURL+"/metrics", nil)
	req.Header.Set("Authorization", "Bearer super-secret-test-token")
	resp, err = httpClient.Do(req)
	if err != nil {
		t.Fatalf("GET /metrics authed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on authenticated /metrics, got %d", resp.StatusCode)
	}
}

func TestSharedDaemonReadOnlySocketIsolation(t *testing.T) {
	gw := newTestGateway(t)

	tmpDir, err := os.MkdirTemp("", "mcpgw-ro-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	sockPath := filepath.Join(tmpDir, "d.sock")
	d, err := New(gw, Config{
		SocketPath: sockPath,
	})
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		if err := d.Shutdown(shutCtx); err != nil {
			t.Errorf("daemon.Shutdown: %v", err)
		}
	}()

	// Connect RW client on primary daemon.sock and RO client (ConnectOptions{ReadOnly: true}) on daemon.ro.sock.
	rwSess, _, rwCleanup := connectViaShimWithOpts(t, ctx, ConnectOptions{
		SocketPath: sockPath,
		AutoStart:  false,
		ReadOnly:   false,
	})
	defer rwCleanup()

	roSess, _, roCleanup := connectViaShimWithOpts(t, ctx, ConnectOptions{
		SocketPath: sockPath,
		AutoStart:  false,
		ReadOnly:   true,
	})
	defer roCleanup()

	readCode := `return mcp.github.list_issues({ repo: "core-platform" }).map(i => i.id);`
	mutCode := `return mcp.slack.post_message({ channel: "#ops", text: "deploy" });`

	// 1. RW client warms shared cache.
	rwReadRes, err := rwSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": readCode},
	})
	if err != nil {
		t.Fatalf("RW read failed: %v", err)
	}
	rwReadOut := decodeExecuteOutput(t, rwReadRes)
	if rwReadOut.UpstreamRPCs != 1 || rwReadOut.CacheHits != 0 {
		t.Fatalf("expected RW cold read (rpcs=1, hits=0), got %+v", rwReadOut)
	}

	// 2. RO client connects to companion daemon.ro.sock: read succeeds AND hits shared cache!
	roReadRes, err := roSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": readCode},
	})
	if err != nil {
		t.Fatalf("RO read failed: %v", err)
	}
	roReadOut := decodeExecuteOutput(t, roReadRes)
	if roReadOut.UpstreamRPCs != 0 || roReadOut.CacheHits < 1 {
		t.Fatalf("expected RO client to hit shared warm cache (rpcs=0, hits>=1), got %+v", roReadOut)
	}

	// 3. RO client attempting mutation on shared RW daemon MUST be rejected with read-only error!
	roMutRes, roMutErr := roSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": mutCode},
	})
	mutErrMsg := ""
	if roMutErr != nil {
		mutErrMsg = roMutErr.Error()
	} else if roMutRes != nil && roMutRes.IsError {
		for _, c := range roMutRes.Content {
			if tc, ok := c.(*mcp.TextContent); ok {
				mutErrMsg += tc.Text
			}
		}
	} else {
		t.Fatalf("expected RO client mutation to be rejected, got success: %+v", roMutRes)
	}
	if !strings.Contains(strings.ToLower(mutErrMsg), "read-only") {
		t.Fatalf("expected read-only error message, got: %q", mutErrMsg)
	}

	// 4. Sibling RW client on daemon.sock still succeeds on the exact same mutation!
	rwMutRes, err := rwSess.CallTool(ctx, &mcp.CallToolParams{
		Name:      server.ToolExecute,
		Arguments: map[string]any{"code": mutCode},
	})
	if err != nil {
		t.Fatalf("RW mutation failed: %v", err)
	}
	rwMutOut := decodeExecuteOutput(t, rwMutRes)
	if rwMutOut.UpstreamRPCs != 1 {
		t.Fatalf("expected sibling RW mutation to execute (rpcs=1), got %+v", rwMutOut)
	}
}

func TestNonLoopbackHTTPBindRequiresBearerToken(t *testing.T) {
	gw := newTestGateway(t)

	for _, addr := range []string{"0.0.0.0:0", "[::]:0", ":0"} {
		if _, err := New(gw, Config{HTTPListen: addr}); !errors.Is(err, ErrInsecureHTTPBind) {
			t.Fatalf("expected ErrInsecureHTTPBind for %q without bearer token, got: %v", addr, err)
		}
	}

	// Non-loopback WITH bearer token is permitted.
	d, err := New(gw, Config{
		HTTPListen:  "0.0.0.0:0",
		BearerToken: "required-for-network-bind",
	})
	if err != nil {
		t.Fatalf("expected non-loopback HTTP bind with bearer token to succeed, got: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start with bearer token on 0.0.0.0:0: %v", err)
	}
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	if err := d.Shutdown(shutCtx); err != nil {
		t.Fatalf("daemon.Shutdown: %v", err)
	}
}

func TestWaitForDaemonReadyProgressiveBackoffAndCancel(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "mcpgw-wait-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	sockPath := filepath.Join(tmpDir, "ready.sock")
	logPath := filepath.Join(tmpDir, "d.log")

	// Start listener asynchronously after 5ms; progressive backoff (2ms -> 4ms -> ...) should connect rapidly.
	var ln net.Listener
	lnReady := make(chan error, 1)
	go func() {
		time.Sleep(5 * time.Millisecond)
		var lerr error
		ln, lerr = net.Listen("unix", sockPath)
		lnReady <- lerr
	}()

	start := time.Now()
	conn, err := waitForDaemonReady(context.Background(), sockPath, logPath, 2*time.Second, 500*time.Millisecond)
	elapsed := time.Since(start)
	if lerr := <-lnReady; lerr != nil {
		t.Fatalf("listen unix: %v", lerr)
	}
	defer ln.Close()
	if err != nil {
		t.Fatalf("waitForDaemonReady failed: %v", err)
	}
	_ = conn.Close()
	if elapsed > 200*time.Millisecond {
		t.Fatalf("expected fast progressive backoff dial, took %s", elapsed)
	}

	// Cancellation must abort waitForDaemonReady promptly.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = waitForDaemonReady(cancelCtx, filepath.Join(tmpDir, "missing.sock"), logPath, 5*time.Second, 100*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on cancelled waitForDaemonReady, got: %v", err)
	}
}

func TestFlockContextRespectsCancellation(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "spawn.lock")
	holder, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open holder: %v", err)
	}
	defer func() {
		_ = syscall.Flock(int(holder.Fd()), syscall.LOCK_UN)
		_ = holder.Close()
	}()
	if err := syscall.Flock(int(holder.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("holder flock: %v", err)
	}

	waiter, err := os.OpenFile(lockPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open waiter: %v", err)
	}
	defer waiter.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	if err := flockContext(ctx, int(waiter.Fd()), 5*time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded while lock is held, got: %v", err)
	}
}
