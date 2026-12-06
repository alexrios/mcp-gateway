package sandbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alexrios/mcp-gateway/internal/blobs"
	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/alexrios/mcp-gateway/internal/policy"
	"github.com/alexrios/mcp-gateway/internal/sandbox"
	"github.com/alexrios/mcp-gateway/internal/upstream"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func newTestGateway(t *testing.T, opts ...sandbox.Option) *sandbox.Gateway {
	t.Helper()
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.Gateway.DaemonSocket = filepath.Join(tmp, "d.sock")

	gw, err := sandbox.NewGateway(context.Background(), m, opts...)
	if err != nil {
		t.Fatalf("NewGateway failed: %v", err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	return gw
}

func TestNewGatewayLazyZeroSpawn(t *testing.T) {
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.UpstreamServers["live_never_called"] = &manifest.UpstreamServer{
		Transport: "stdio",
		Mode:      "live",
		Command:   manifest.CommandList{"/nonexistent-binary-should-not-spawn"},
	}

	var factoryCalls atomic.Int32
	gw, err := sandbox.NewGateway(context.Background(), m,
		sandbox.WithPoolOptions(upstream.WithTransportFactory(func(ctx context.Context, server string, cfg manifest.UpstreamServer) (mcp.Transport, error) {
			factoryCalls.Add(1)
			return nil, errors.New("should not spawn during NewGateway")
		})),
	)
	if err != nil {
		t.Fatalf("NewGateway should succeed lazily without spawning live servers: %v", err)
	}
	defer gw.Close()

	if factoryCalls.Load() != 0 {
		t.Fatalf("expected 0 live transport spawns during NewGateway, got %d", factoryCalls.Load())
	}
	if gw.Pool().RPCCount() != 0 {
		t.Fatalf("expected 0 upstream RPCs on startup, got %d", gw.Pool().RPCCount())
	}
	if gw.Index().Stats().Tools < 5 {
		t.Fatalf("expected mock tools bootstrapped immediately, got %+v", gw.Index().Stats())
	}
}

func TestSearchToolsAnd500ToolO1Proof(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	_, gwTokensBefore := gw.EstimateTokenFootprint()
	if gwTokensBefore < 100 || gwTokensBefore > 500 {
		t.Fatalf("expected O(1) gateway schema footprint ~150-450 tokens, got %d", gwTokensBefore)
	}

	// Register 500 synthetic tools across 10 servers.
	for s := 0; s < 10; s++ {
		srvName := fmt.Sprintf("svc_%02d", s)
		tools := make([]*mcp.Tool, 0, 50)
		for i := 0; i < 50; i++ {
			tools = append(tools, &mcp.Tool{
				Name:        fmt.Sprintf("list_records_%03d", i),
				Description: fmt.Sprintf("List operational records batch %d for service %s including billing metrics.", i, srvName),
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"org_id": map[string]any{"type": "string", "description": "Organization identifier"},
						"limit":  map[string]any{"type": "integer", "description": "Max rows"},
					},
					"required": []any{"org_id"},
				},
				Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
			})
		}
		gw.Index().UpsertServerTools(srvName, tools)
	}

	classicTokensAfter, gwTokensAfter := gw.EstimateTokenFootprint()
	if gwTokensAfter != gwTokensBefore {
		t.Fatalf("O(1) invariant broken: gateway tokens changed from %d to %d after adding 500 tools", gwTokensBefore, gwTokensAfter)
	}
	if classicTokensAfter < 10_000 {
		t.Fatalf("expected classic 500+ tool schema footprint > 10,000 tokens, got %d", classicTokensAfter)
	}

	res, err := gw.SearchTools(ctx, sandbox.SearchToolsRequest{
		Query:            "linear tasks",
		Limit:            5,
		IncludeResources: true,
	})
	if err != nil {
		t.Fatalf("SearchTools failed: %v", err)
	}
	if len(res.Tools) == 0 {
		t.Fatalf("expected matching tools for 'linear tasks'")
	}
	if res.Tools[0].Server != "linear" {
		t.Fatalf("expected top hit from server 'linear', got %+v", res.Tools[0])
	}
	if !strings.Contains(res.Tools[0].TSStub, "linear.") {
		t.Fatalf("expected compact TS stub, got %q", res.Tools[0].TSStub)
	}
	if res.IndexStats.Tools < 505 {
		t.Fatalf("expected >=505 indexed tools, got %+v", res.IndexStats)
	}
}

func TestSearchToolsIgnoresOfflineLiveServer(t *testing.T) {
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.UpstreamServers["offline_srv"] = &manifest.UpstreamServer{
		Transport: "stdio",
		Mode:      "live",
		Command:   manifest.CommandList{"offline-cmd"},
	}

	gw, err := sandbox.NewGateway(context.Background(), m,
		sandbox.WithPoolOptions(upstream.WithTransportFactory(func(ctx context.Context, server string, cfg manifest.UpstreamServer) (mcp.Transport, error) {
			return nil, errors.New("connection refused")
		})),
	)
	if err != nil {
		t.Fatalf("NewGateway failed: %v", err)
	}
	defer gw.Close()

	res, err := gw.SearchTools(context.Background(), sandbox.SearchToolsRequest{
		Query: "github issues",
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("SearchTools should succeed despite 1 offline server, got: %v", err)
	}
	if len(res.Tools) == 0 || res.Tools[0].Server != "github" {
		t.Fatalf("expected github hit despite offline server, got %+v", res.Tools)
	}
	if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], "offline_srv") {
		t.Fatalf("expected warning mentioning offline_srv, got %v", res.Warnings)
	}
}

func TestExecuteConditionalsLoopsAnd142KBFiltering(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	// Register a mock handler returning a ~142 KB JSON payload (500 verbose log records).
	gw.Pool().Mock().RegisterToolHandler("github__list_issues", func(ctx context.Context, args map[string]any) (*mcp.CallToolResult, error) {
		records := make([]map[string]any, 500)
		pad := strings.Repeat("telemetry-diagnostic-stacktrace-payload-", 6) // ~240 bytes
		for i := range records {
			prio := "P2"
			if i == 42 || i == 314 {
				prio = "P0"
			}
			records[i] = map[string]any{
				"id":       1000 + i,
				"service":  fmt.Sprintf("svc-%d", i%10),
				"priority": prio,
				"body":     fmt.Sprintf("issue-%d: %s", i, pad),
			}
		}
		raw, _ := json.Marshal(records)
		if len(raw) < 140_000 {
			t.Fatalf("expected raw payload >= 140 KB, got %d bytes", len(raw))
		}
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(raw)}},
		}, nil
	})

	// Filter 142 KB down to < 200 bytes inside the sandbox!
	res, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const issues = mcp.github.list_issues({ repo: "core-platform" });
			const p0 = [];
			for (let i = 0; i < issues.length; i++) {
				if (issues[i].priority === "P0") {
					p0.push({ id: issues[i].id, service: issues[i].service });
				}
			}
			return { total: issues.length, p0_count: p0.length, p0: p0 };
		`,
	})
	if err != nil {
		t.Fatalf("Execute failed: %v", err)
	}
	if res.Offloaded {
		t.Fatalf("expected compact filtered output not to offload")
	}

	outBytes, _ := json.Marshal(res.Result)
	if len(outBytes) >= 200 {
		t.Fatalf("expected filtered output < 200 bytes, got %d bytes: %s", len(outBytes), string(outBytes))
	}

	m := res.Result.(map[string]any)
	if fmt.Sprint(m["total"]) != "500" || fmt.Sprint(m["p0_count"]) != "2" {
		t.Fatalf("unexpected filtered result: %+v", m)
	}
}

func TestExecuteBracketNotationCallAndBareExpression(t *testing.T) {
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	m.UpstreamServers["my_custom_srv"] = &manifest.UpstreamServer{
		Transport:     "stdio",
		Mode:          "mock",
		Command:       manifest.CommandList{"mock"},
		ReadOnlyTools: []string{"fetch-data"},
	}

	gw, err := sandbox.NewGateway(context.Background(), m)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()

	gw.Pool().Mock().RegisterToolHandler("my_custom_srv__fetch-data", func(ctx context.Context, args map[string]any) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf(`{"ok":true,"q":%q}`, args["q"])}},
		}, nil
	})

	// Bracket notation + bare expression (no explicit `return`).
	res1, err := gw.Execute(context.Background(), sandbox.ExecuteRequest{
		Code: `mcp["my_custom_srv"]["fetch-data"]({ q: "hello" })`,
	})
	if err != nil {
		t.Fatalf("bracket notation execute failed: %v", err)
	}
	m1, ok := res1.Result.(map[string]any)
	if !ok || m1["q"] != "hello" {
		t.Fatalf("unexpected bracket notation result: %#v", res1.Result)
	}

	// mcp.call(server, tool, args) + object literal bare expression fallback.
	res2, err := gw.Execute(context.Background(), sandbox.ExecuteRequest{
		Code: `{ viaCall: mcp.call("my_custom_srv", "fetch-data", { q: "hello" }).ok }`,
	})
	if err != nil {
		t.Fatalf("mcp.call + object literal failed: %v", err)
	}
	m2, ok := res2.Result.(map[string]any)
	if !ok || m2["viaCall"] != true {
		t.Fatalf("unexpected mcp.call result: %#v", res2.Result)
	}
	// Identical args ("hello") should hit cache on second call!
	if res2.CacheHits != 1 || res2.UpstreamRPCs != 0 {
		t.Fatalf("expected cache hit on mcp.call, got hits=%d rpcs=%d", res2.CacheHits, res2.UpstreamRPCs)
	}
}

func TestExecuteParallelWaveConcurrencyTiming(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	// Inject 100ms delay into two independent read-only tools.
	gw.Pool().Mock().SetToolDelay("github__list_issues", 100*time.Millisecond)
	gw.Pool().Mock().SetToolDelay("linear__list_tasks", 100*time.Millisecond)

	start := time.Now()
	res, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const [issues, tasks] = mcp.parallel([
				{ server: "github", tool: "list_issues", args: { repo: "core-platform" } },
				{ call: "linear.list_tasks", args: { team: "platform" } }
			], { concurrency: 4 });
			return { issueCount: issues.length, taskCount: tasks.length };
		`,
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("mcp.parallel failed: %v", err)
	}
	if elapsed >= 170*time.Millisecond {
		t.Fatalf("expected two 100ms parallel calls to finish < 170ms, took %v", elapsed)
	}
	if res.UpstreamRPCs != 2 || res.CacheHits != 0 {
		t.Fatalf("expected 2 cold RPCs and 0 hits, got rpcs=%d hits=%d", res.UpstreamRPCs, res.CacheHits)
	}
	out := res.Result.(map[string]any)
	if fmt.Sprint(out["issueCount"]) != "2" || fmt.Sprint(out["taskCount"]) != "2" {
		t.Fatalf("unexpected parallel result: %+v", out)
	}
}

func TestExecuteCacheHitAndSurgicalPerServerInvalidation(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	// Seed an offloaded blob to verify blobs survive cache invalidation untouched.
	blobRef, err := gw.Blobs().Put("text/plain", []byte("immutable-blob-content"))
	if err != nil {
		t.Fatalf("Blobs.Put: %v", err)
	}

	// 1. Cold parallel read across github + linear.
	res1, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const [g, l] = mcp.parallel([
				{ call: "github.list_issues", args: { repo: "core-platform" } },
				{ call: "linear.list_tasks", args: { team: "platform" } }
			]);
			return { g: g.length, l: l.length };
		`,
	})
	if err != nil {
		t.Fatalf("cold read failed: %v", err)
	}
	if res1.UpstreamRPCs != 2 || res1.CacheHits != 0 {
		t.Fatalf("expected 2 cold RPCs, got rpcs=%d hits=%d", res1.UpstreamRPCs, res1.CacheHits)
	}

	// 2. Warm repeat read -> 0 upstream RPCs, 2 cache hits!
	res2, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const g = mcp.github.list_issues({ repo: "core-platform" });
			const l = mcp.linear.list_tasks({ team: "platform" });
			return { g: g.length, l: l.length };
		`,
	})
	if err != nil {
		t.Fatalf("warm read failed: %v", err)
	}
	if res2.UpstreamRPCs != 0 || res2.CacheHits != 2 {
		t.Fatalf("expected 0 RPCs & 2 cache hits, got rpcs=%d hits=%d", res2.UpstreamRPCs, res2.CacheHits)
	}

	// 3. Mutate linear -> surgically invalidates ONLY linear, preserving github cache and blobs!
	res3, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			return mcp.linear.update_task_status({
				task_ids: ["LIN-215"],
				status: "in_progress",
				team: "platform"
			});
		`,
	})
	if err != nil {
		t.Fatalf("mutation failed: %v", err)
	}
	if len(res3.InvalidatedServers) != 1 || res3.InvalidatedServers[0] != "linear" {
		t.Fatalf("expected only [linear] invalidated, got %v", res3.InvalidatedServers)
	}

	// 4. Re-read github (MUST be cache hit!) and linear (MUST be cache miss -> 1 RPC!).
	res4, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: fmt.Sprintf(`
			const g = mcp.github.list_issues({ repo: "core-platform" });
			const l = mcp.linear.list_tasks({ team: "platform" });
			const b = blobs.read(%q);
			return { g: g.length, l: l.length, blob: b };
		`, blobRef.Path),
	})
	if err != nil {
		t.Fatalf("post-invalidation read failed: %v", err)
	}
	if res4.CacheHits != 1 || res4.UpstreamRPCs != 1 {
		t.Fatalf("expected surgical invalidation (1 github cache hit + 1 linear miss RPC), got hits=%d rpcs=%d",
			res4.CacheHits, res4.UpstreamRPCs)
	}
	out4 := res4.Result.(map[string]any)
	if out4["blob"] != "immutable-blob-content" {
		t.Fatalf("expected blob preserved intact, got %v", out4["blob"])
	}
}

func TestExecuteDryRunAndGlobalReadOnly(t *testing.T) {
	// 1. dry_run=true intercepts mutations without calling upstream.
	gw := newTestGateway(t)
	ctx := context.Background()

	res, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		DryRun: true,
		Code: `
			const tasks = mcp.linear.list_tasks({ team: "platform" });
			const preview = mcp.linear.update_task_status({ task_ids: [tasks[0].task_id], status: "done" });
			return { tasks: tasks.length, preview: preview };
		`,
	})
	if err != nil {
		t.Fatalf("dry_run execute failed: %v", err)
	}
	if !res.DryRun || len(res.DryRunCalls) != 1 {
		t.Fatalf("expected 1 dry_run call, got dryRun=%v calls=%+v", res.DryRun, res.DryRunCalls)
	}
	if res.DryRunCalls[0].Server != "linear" || res.DryRunCalls[0].Tool != "update_task_status" {
		t.Fatalf("unexpected dry_run call: %+v", res.DryRunCalls[0])
	}
	// Only the read-only list_tasks should have called upstream (1 RPC, 0 mutation RPCs).
	if res.UpstreamRPCs != 1 {
		t.Fatalf("expected 1 upstream RPC (read-only only), got %d", res.UpstreamRPCs)
	}
	preview := res.Result.(map[string]any)["preview"].(map[string]any)
	if preview["dry_run"] != true {
		t.Fatalf("expected dry_run preview object, got %+v", preview)
	}

	// 2. Global read-only mode blocks non-dry-run mutations with policy.ErrReadOnlyMode.
	roGW := newTestGateway(t, sandbox.WithGlobalReadOnly(true))
	_, err = roGW.Execute(ctx, sandbox.ExecuteRequest{
		Code: `return mcp.slack.post_message({ channel: "#alerts", text: "hi" });`,
	})
	if !errors.Is(err, policy.ErrReadOnlyMode) {
		t.Fatalf("expected policy.ErrReadOnlyMode in read-only gateway, got %v", err)
	}

	// Read-only calls still succeed in global read-only mode.
	roRead, err := roGW.Execute(ctx, sandbox.ExecuteRequest{
		Code: `return mcp.github.list_issues({ repo: "core-platform" }).length;`,
	})
	if err != nil || fmt.Sprint(roRead.Result) != "2" {
		t.Fatalf("expected read-only tool to succeed under --read-only, got res=%+v err=%v", roRead, err)
	}
}

func TestExecuteHardTimeoutInterruptsInfiniteLoop(t *testing.T) {
	gw := newTestGateway(t)
	start := time.Now()
	_, err := gw.Execute(context.Background(), sandbox.ExecuteRequest{
		Code:      `while (true) {}`,
		TimeoutMS: 80,
	})
	elapsed := time.Since(start)
	if !errors.Is(err, sandbox.ErrExecutionTimeout) {
		t.Fatalf("expected ErrExecutionTimeout for while(true){}, got %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("timeout took too long to interrupt infinite loop: %v", elapsed)
	}
}

func TestExecuteContextFirewallAutoSpillAndTamperRejection(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	// Produce > 16 KB JSON return value -> triggers Context Firewall offload to blobs.Store!
	res, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const arr = [];
			for (let i = 0; i < 400; i++) {
				arr.push({ id: i, msg: "context-firewall-oversized-payload-entry-" + "x".repeat(60) });
			}
			return arr;
		`,
	})
	if err != nil {
		t.Fatalf("oversized execute failed: %v", err)
	}
	if !res.Offloaded || res.BlobOffloads != 1 {
		t.Fatalf("expected offloaded=true & blobOffloads=1, got offloaded=%v count=%d", res.Offloaded, res.BlobOffloads)
	}

	meta, ok := res.Result.(map[string]any)
	if !ok || meta["offloaded"] != true {
		t.Fatalf("expected offload metadata map, got %#v", res.Result)
	}
	blobPath, _ := meta["blob_path"].(string)
	preview, _ := meta["preview"].(string)
	if blobPath == "" || len(preview) == 0 || len(preview) > 2048 {
		t.Fatalf("unexpected offload metadata: path=%q previewLen=%d", blobPath, len(preview))
	}

	// Read back offloaded blob inside execute() via blobs.readJSON(path).
	readRes, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: fmt.Sprintf(`
			const items = blobs.readJSON(%q);
			return { count: items.length, firstId: items[0].id };
		`, blobPath),
	})
	if err != nil {
		t.Fatalf("blobs.readJSON failed: %v", err)
	}
	rm := readRes.Result.(map[string]any)
	if fmt.Sprint(rm["count"]) != "400" || fmt.Sprint(rm["firstId"]) != "0" {
		t.Fatalf("unexpected blobs.readJSON result: %+v", rm)
	}

	// Tamper with blob bytes on disk -> SHA-256 verification MUST reject with blobs.ErrDigestMismatch!
	diskPath := filepath.Join(gw.Blobs().Dir(), blobPath)
	if err := os.WriteFile(diskPath, []byte(`[{"tampered":true}]`), 0o644); err != nil {
		t.Fatalf("tamper write failed: %v", err)
	}
	_, err = gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: fmt.Sprintf(`return blobs.read(%q);`, blobPath),
	})
	if !errors.Is(err, blobs.ErrDigestMismatch) {
		t.Fatalf("expected blobs.ErrDigestMismatch after tampering, got %v", err)
	}
}

func TestExecuteBinaryContentOffloadResourcesAndConsoleIsolation(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	pngBytes := []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4}
	gw.Pool().Mock().RegisterToolHandler("github__list_issues", func(ctx context.Context, args map[string]any) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{
				&mcp.ImageContent{Data: pngBytes, MIMEType: "image/png"},
			},
		}, nil
	})

	res, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			console.log("starting inspect", { step: 1 });
			console.warn("token leak test ghp_123456789012345678901234567890");
			const img = mcp.github.list_issues({ repo: "img-test" });
			const runbook = resources.read("sre_kb", "skill://sre-playbooks/auth-service/SKILL.md");
			return {
				blob_path: img.blob_path,
				mime_type: img.mime_type,
				size_bytes: img.size_bytes,
				has_runbook: runbook.indexOf("kubectl drain") >= 0
			};
		`,
	})
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}
	if res.BlobOffloads != 1 {
		t.Fatalf("expected 1 binary blob offload, got %d", res.BlobOffloads)
	}
	out := res.Result.(map[string]any)
	if out["mime_type"] != "image/png" || out["has_runbook"] != true {
		t.Fatalf("unexpected output: %+v", out)
	}
	if len(res.Logs) != 2 {
		t.Fatalf("expected 2 captured console logs, got %v", res.Logs)
	}
	if strings.Contains(res.Logs[1], "ghp_1234567890") || !strings.Contains(res.Logs[1], "[REDACTED]") {
		t.Fatalf("expected console log secret redaction, got %q", res.Logs[1])
	}
}

func TestExecuteAsyncAwaitPromiseAllAndRejection(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()

	// 1. Sync call inside async wrapper.
	syncRes, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `const ops = mcp.github.list_issues({}); return ops;`,
	})
	if err != nil {
		t.Fatalf("sync call failed: %v", err)
	}
	syncOps, ok := syncRes.Result.([]any)
	if !ok || len(syncOps) != 2 {
		t.Fatalf("expected 2 issues from sync call, got %#v", syncRes.Result)
	}

	// 2. await call (statement form with explicit return).
	awaitRes, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `const ops = await mcp.github.list_issues({}); return ops;`,
	})
	if err != nil {
		t.Fatalf("await call failed: %v", err)
	}
	awaitOps, ok := awaitRes.Result.([]any)
	if !ok || len(awaitOps) != 2 {
		t.Fatalf("expected 2 issues from await call, got %#v", awaitRes.Result)
	}

	// 3. await Promise.all([...]) as bare expression (no explicit return).
	promiseAllRes, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `await Promise.all([mcp.github.list_issues({}), mcp.linear.list_tasks({})])`,
	})
	if err != nil {
		t.Fatalf("await Promise.all failed: %v", err)
	}
	pair, ok := promiseAllRes.Result.([]any)
	if !ok || len(pair) != 2 {
		t.Fatalf("expected 2-element array from Promise.all, got %#v", promiseAllRes.Result)
	}
	ghItems, ok1 := pair[0].([]any)
	linItems, ok2 := pair[1].([]any)
	if !ok1 || !ok2 || len(ghItems) != 2 || len(linItems) != 2 {
		t.Fatalf("unexpected Promise.all elements: %#v", pair)
	}

	// 4. await mcp.parallel([...]).
	parallelRes, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `
			const [issues, tasks] = await mcp.parallel([
				{ call: "github.list_issues", args: {} },
				{ call: "linear.list_tasks", args: {} }
			]);
			return { issueCount: issues.length, taskCount: tasks.length };
		`,
	})
	if err != nil {
		t.Fatalf("await mcp.parallel failed: %v", err)
	}
	parOut, ok := parallelRes.Result.(map[string]any)
	if !ok || fmt.Sprint(parOut["issueCount"]) != "2" || fmt.Sprint(parOut["taskCount"]) != "2" {
		t.Fatalf("unexpected await mcp.parallel result: %#v", parallelRes.Result)
	}

	// 5. Rejected error (throw new Error("boom") inside async) -> clean Go error.
	_, err = gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `await Promise.resolve(); throw new Error("boom");`,
	})
	if err == nil {
		t.Fatalf("expected error from thrown JS Error inside async")
	}
	if !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected error message to contain 'boom', got: %v", err)
	}

	// 6. Unresolved pending promise -> clear Go error.
	_, err = gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `await new Promise(() => {});`,
	})
	if err == nil {
		t.Fatalf("expected error from unresolved pending promise")
	}
	if !strings.Contains(err.Error(), "unresolved pending promise") {
		t.Fatalf("expected unresolved pending promise error, got: %v", err)
	}
}

func TestExecuteRedactsClientFacingErrors(t *testing.T) {
	gw := newTestGateway(t)
	ctx := context.Background()
	const secret = "ghp_0123456789abcdef0123456789abcdef"

	// 1. Upstream tool error leaking a secret must be redacted.
	gw.Pool().Mock().SetToolError("github__list_issues", errors.New("upstream auth failed: token="+secret))
	_, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `return mcp.github.list_issues({});`,
	})
	gw.Pool().Mock().SetToolError("github__list_issues", nil)
	if err == nil {
		t.Fatalf("expected error from failing upstream tool")
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected redacted Execute upstream error, got: %v", err)
	}

	// 2. Thrown JS error containing a secret must be redacted.
	_, err = gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: fmt.Sprintf(`throw new Error("leaked %s");`, secret),
	})
	if err == nil {
		t.Fatalf("expected error from JS throw")
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected redacted Execute JS error, got: %v", err)
	}

	// 3. SearchTools error (e.g. unknown server name embedding secret) must be redacted.
	_, err = gw.SearchTools(ctx, sandbox.SearchToolsRequest{
		Query:  "issues",
		Server: "srv-" + secret,
	})
	if err == nil {
		t.Fatalf("expected unknown server error")
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected redacted SearchTools error, got: %v", err)
	}
	if !errors.Is(err, upstream.ErrUnknownServer) {
		t.Fatalf("expected redacted error to preserve errors.Is(ErrUnknownServer), got: %v", err)
	}

	// 4. ReadResource error containing a secret must be redacted and preserve ErrUnknownResource.
	_, _, err = gw.ReadResource(ctx, "resource://missing/"+secret)
	if err == nil {
		t.Fatalf("expected ReadResource error")
	}
	if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[REDACTED]") {
		t.Fatalf("expected redacted ReadResource error, got: %v", err)
	}
	if !errors.Is(err, upstream.ErrUnknownResource) {
		t.Fatalf("expected redacted ReadResource error to preserve errors.Is(ErrUnknownResource), got: %v", err)
	}
}

func TestExecuteCallStackGuardCatchesInfiniteRecursion(t *testing.T) {
	gw := newTestGateway(t)
	_, err := gw.Execute(context.Background(), sandbox.ExecuteRequest{
		Code: `function recurse(n) { return recurse(n + 1); } return recurse(0);`,
	})
	if err == nil {
		t.Fatalf("expected stack overflow error for infinite recursion")
	}
	lower := strings.ToLower(err.Error())
	if !strings.Contains(lower, "stack") && !strings.Contains(lower, "overflow") && !strings.Contains(lower, "recursion") {
		t.Fatalf("expected call stack overflow error, got: %v", err)
	}
}

func TestExecuteMutatingToolsOverride(t *testing.T) {
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	// Override github.list_issues (which has ReadOnlyHint=true) as mutating via MutatingTools!
	m.UpstreamServers["github"].ReadOnlyTools = []string{"list_issues"}
	m.UpstreamServers["github"].MutatingTools = []string{"list_issues"}

	gw, err := sandbox.NewGateway(context.Background(), m)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()

	// Under per-call read-only enforcement, github.list_issues MUST now be blocked!
	_, err = gw.ExecuteWithReadOnly(context.Background(), sandbox.ExecuteRequest{
		Code: `return mcp.github.list_issues({ repo: "core" });`,
	}, true)
	if !errors.Is(err, policy.ErrReadOnlyMode) {
		t.Fatalf("expected policy.ErrReadOnlyMode for MutatingTools-overridden tool, got: %v", err)
	}

	// Under dry_run=true, github.list_issues MUST be intercepted without calling upstream!
	dryRes, err := gw.Execute(context.Background(), sandbox.ExecuteRequest{
		DryRun: true,
		Code:   `return mcp.github.list_issues({ repo: "core" });`,
	})
	if err != nil {
		t.Fatalf("dry_run execute failed: %v", err)
	}
	if len(dryRes.DryRunCalls) != 1 || dryRes.DryRunCalls[0].Tool != "list_issues" || dryRes.UpstreamRPCs != 0 {
		t.Fatalf("expected MutatingTools override to intercept dry_run with 0 RPCs, got %+v", dryRes)
	}
}

func TestSearchToolsOfflineServerCooldown(t *testing.T) {
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"
	zero := 0
	m.UpstreamServers["offline_srv"] = &manifest.UpstreamServer{
		Transport:   "stdio",
		Mode:        "live",
		Command:     manifest.CommandList{"offline-cmd"},
		MaxRestarts: &zero,
	}

	var dials atomic.Int32
	gw, err := sandbox.NewGateway(context.Background(), m,
		sandbox.WithOfflineCooldown(5*time.Second),
		sandbox.WithPoolOptions(upstream.WithTransportFactory(func(ctx context.Context, server string, cfg manifest.UpstreamServer) (mcp.Transport, error) {
			dials.Add(1)
			return nil, errors.New("connection refused")
		})),
	)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()

	// 1st unfiltered SearchTools: dials offline_srv once and records cooldown.
	res1, err := gw.SearchTools(context.Background(), sandbox.SearchToolsRequest{Query: "github"})
	if err != nil {
		t.Fatalf("1st SearchTools failed: %v", err)
	}
	if dials.Load() != 1 {
		t.Fatalf("expected 1 dial on 1st SearchTools, got %d", dials.Load())
	}
	if len(res1.Warnings) == 0 || !strings.Contains(res1.Warnings[0], "offline_srv") {
		t.Fatalf("expected warning for offline_srv, got %v", res1.Warnings)
	}

	// 2nd unfiltered SearchTools within cooldown: MUST do 0 dials and still report concise cached warning!
	res2, err := gw.SearchTools(context.Background(), sandbox.SearchToolsRequest{Query: "github"})
	if err != nil {
		t.Fatalf("2nd SearchTools failed: %v", err)
	}
	if dials.Load() != 1 {
		t.Fatalf("expected 0 new dials during offline cooldown (total=1), got %d", dials.Load())
	}
	if len(res2.Warnings) == 0 || !strings.Contains(res2.Warnings[0], "offline_srv") {
		t.Fatalf("expected cached offline warning on 2nd SearchTools, got %v", res2.Warnings)
	}

	// Explicit server filter clears cooldown and re-dials.
	_, err = gw.SearchTools(context.Background(), sandbox.SearchToolsRequest{Query: "*", Server: "offline_srv"})
	if err != nil {
		t.Fatalf("explicit SearchTools failed: %v", err)
	}
	if dials.Load() != 2 {
		t.Fatalf("expected explicit server SearchTools to clear cooldown and re-dial (total=2), got %d", dials.Load())
	}

	// ReloadManifest clears cooldown so next unfiltered SearchTools re-dials.
	if err := gw.ReloadManifest(context.Background(), m); err != nil {
		t.Fatalf("ReloadManifest failed: %v", err)
	}
	_, err = gw.SearchTools(context.Background(), sandbox.SearchToolsRequest{Query: "github"})
	if err != nil {
		t.Fatalf("post-reload SearchTools failed: %v", err)
	}
	if dials.Load() != 3 {
		t.Fatalf("expected ReloadManifest to clear cooldown and re-dial (total=3), got %d", dials.Load())
	}
}

func TestExecutePerCallReadOnlyEnforcement(t *testing.T) {
	gw := newTestGateway(t) // Read-write gateway.
	ctx := context.Background()

	// Per-call ForceReadOnly=true blocks mutation without affecting gateway global state.
	_, err := gw.ExecuteWithReadOnly(ctx, sandbox.ExecuteRequest{
		Code: `return mcp.slack.post_message({ channel: "#ops", text: "blocked" });`,
	}, true)
	if !errors.Is(err, policy.ErrReadOnlyMode) {
		t.Fatalf("expected policy.ErrReadOnlyMode with ForceReadOnly=true, got: %v", err)
	}

	// Per-call ForceReadOnly=true still permits read-only tools.
	roRes, err := gw.ExecuteWithReadOnly(ctx, sandbox.ExecuteRequest{
		Code: `return mcp.github.list_issues({ repo: "core" }).length;`,
	}, true)
	if err != nil || fmt.Sprint(roRes.Result) != "2" {
		t.Fatalf("expected read-only call to succeed under ForceReadOnly=true, got res=%+v err=%v", roRes, err)
	}

	// Sibling read-write request on the same gateway still succeeds!
	rwRes, err := gw.Execute(ctx, sandbox.ExecuteRequest{
		Code: `return mcp.slack.post_message({ channel: "#ops", text: "allowed" });`,
	})
	if err != nil || rwRes == nil {
		t.Fatalf("expected sibling RW mutation to succeed, got res=%+v err=%v", rwRes, err)
	}
}
