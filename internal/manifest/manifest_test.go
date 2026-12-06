package manifest

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const v35LegacyFixtureYAML = `
version: "3.5"
gateway:
  name: "v35-compat-gateway"
  vfs_mount_dir: "~/.mcp_gateway/vfs"
  sqlite_db_path: ":memory:"
  default_rpc_timeout_sec: 15.0

upstream_servers:
  github:
    transport: "stdio"
    mode: "mock"
    command: ["npx", "-y", "@modelcontextprotocol/server-github"]
    env:
      GITHUB_PERSONAL_ACCESS_TOKEN: "${GITHUB_TOKEN}"
  linear:
    transport: "http"
    mode: "mock"
    url: "https://mcp.linear.app/sse"
    bearer_token_env: "LINEAR_API_KEY"

virtual_tables:
  github_issues:
    server: "github"
    upstream_tool: "github__list_issues"
    pushdown_column: "repo"
    default_partition: "core-platform"
    ttl_seconds: 300
    columns:
      id: "INTEGER PRIMARY KEY"
      repo: "TEXT"

precompiled_views:
  v_issues_tasks: "SELECT 1"

dag_actions:
  linear__update_task_status:
    server: "linear"
    invalidates_table: "linear_tasks"
    signature: "linear__update_task_status(task_ids, status)"
`

func TestParseV35LegacyCompat(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "ghp_SHOULD_NEVER_BE_EXPANDED")

	m, err := Parse([]byte(v35LegacyFixtureYAML))
	if err != nil {
		t.Fatalf("Parse v3.5 legacy fixture failed: %v", err)
	}

	if m.Version != "3.5" {
		t.Errorf("version = %q, want 3.5", m.Version)
	}
	if got := m.Gateway.EffectiveRPCTimeout(); got != 15*time.Second {
		t.Errorf("EffectiveRPCTimeout() = %v, want 15s", got)
	}
	if m.Gateway.BlobsDir != DefaultBlobsDir {
		t.Errorf("BlobsDir = %q, want %q", m.Gateway.BlobsDir, DefaultBlobsDir)
	}
	if m.Gateway.TelemetryPath != DefaultTelemetryPath {
		t.Errorf("TelemetryPath = %q, want %q", m.Gateway.TelemetryPath, DefaultTelemetryPath)
	}
	if m.Gateway.SandboxTimeout.Duration() != DefaultSandboxTimeout {
		t.Errorf("SandboxTimeout = %v, want %v", m.Gateway.SandboxTimeout.Duration(), DefaultSandboxTimeout)
	}
	if m.Gateway.MaxOutputBytes != DefaultMaxOutputBytes {
		t.Errorf("MaxOutputBytes = %d, want %d", m.Gateway.MaxOutputBytes, DefaultMaxOutputBytes)
	}
	if m.Gateway.MaxBlobBytes != DefaultMaxBlobBytes {
		t.Errorf("MaxBlobBytes = %d, want %d", m.Gateway.MaxBlobBytes, DefaultMaxBlobBytes)
	}
	if m.Gateway.DefaultCacheTTL.Duration() != DefaultCacheTTL {
		t.Errorf("DefaultCacheTTL = %v, want %v", m.Gateway.DefaultCacheTTL.Duration(), DefaultCacheTTL)
	}

	// Raw secret placeholder must remain unexpanded.
	gh := m.UpstreamServers["github"]
	if gh.Env["GITHUB_PERSONAL_ACCESS_TOKEN"] != "${GITHUB_TOKEN}" {
		t.Errorf("secret placeholder was mutated: %q", gh.Env["GITHUB_PERSONAL_ACCESS_TOKEN"])
	}
	bin, args := gh.FullCommand()
	if bin != "npx" || !reflect.DeepEqual(args, []string{"-y", "@modelcontextprotocol/server-github"}) {
		t.Errorf("FullCommand() = (%q, %v), want (npx, [-y @modelcontextprotocol/server-github])", bin, args)
	}

	// Legacy bearer_token_env promoted by EffectiveAuth().
	linAuth := m.UpstreamServers["linear"].EffectiveAuth()
	if linAuth == nil || linAuth.Type != "bearer" || linAuth.TokenEnv != "LINEAR_API_KEY" {
		t.Errorf("EffectiveAuth() = %+v, want bearer/LINEAR_API_KEY", linAuth)
	}
}

func TestLoadWorkstationV35ManifestIfPresent(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("cannot resolve home dir")
	}
	p := filepath.Join(home, "mcp-gateway", "gateway_manifest.yaml")
	if _, err := os.Stat(p); os.IsNotExist(err) {
		t.Skipf("workstation manifest %s not present", p)
	}

	m, err := Load(p)
	if err != nil {
		t.Fatalf("Load(%s) failed: %v", p, err)
	}
	if len(m.UpstreamServers) < 5 {
		t.Errorf("expected at least 5 upstream servers, got %d", len(m.UpstreamServers))
	}
	if m.Gateway.EffectiveRPCTimeout() != 15*time.Second {
		t.Errorf("EffectiveRPCTimeout() = %v, want 15s", m.Gateway.EffectiveRPCTimeout())
	}
}

func TestV50FeaturesAndSaveRoundTrip(t *testing.T) {
	const v50YAML = `
version: "5.0"
gateway:
  name: "mcpgw-v5"
  blobs_dir: "~/.mcp_gateway/blobs"
  telemetry_path: "~/.mcp_gateway/telemetry.jsonl"
  daemon_socket: "~/.mcp_gateway/daemon.sock"
  default_rpc_timeout: "20s"
  sandbox_timeout: "45s"
  max_output_bytes: 32768
  max_blob_bytes: 20971520
  default_cache_ttl: "10m"

upstream_servers:
  github:
    transport: "stdio"
    mode: "live"
    command: "npx"
    args: ["-y", "@modelcontextprotocol/server-github"]
    env:
      GITHUB_TOKEN: "secret://opq/github_pat"
    idle_timeout: "10m"
    startup_timeout: "25s"
    max_restarts: 5
    cache_ttl: "2m"
    read_only_tools: ["custom_inspect"]
    deny_tools: ["delete_repository"]
    policy: "dry_run_only"
  opq:
    transport: "stdio"
    mode: "live"
    command: ["/usr/local/bin/opq", "mcp"]
    cache_ttl: "0s"

policy:
  read_only: false
  default_action: "allow"
  redact_patterns:
    - "ghp_[A-Za-z0-9]{36}"
`

	m, err := Parse([]byte(v50YAML))
	if err != nil {
		t.Fatalf("Parse v5.0 failed: %v", err)
	}

	if m.Version != "5.0" {
		t.Fatalf("Version = %q, want 5.0", m.Version)
	}
	if m.Gateway.SandboxTimeout.Duration() != 45*time.Second {
		t.Errorf("SandboxTimeout = %v, want 45s", m.Gateway.SandboxTimeout.Duration())
	}
	if m.Gateway.MaxOutputBytes != 32768 {
		t.Errorf("MaxOutputBytes = %d, want 32768", m.Gateway.MaxOutputBytes)
	}
	if m.Gateway.MaxBlobBytes != 20971520 {
		t.Errorf("MaxBlobBytes = %d, want 20971520", m.Gateway.MaxBlobBytes)
	}
	if m.Gateway.DefaultCacheTTL.Duration() != 10*time.Minute {
		t.Errorf("DefaultCacheTTL = %v, want 10m", m.Gateway.DefaultCacheTTL.Duration())
	}

	gh := m.UpstreamServers["github"]
	bin, args := gh.FullCommand()
	if bin != "npx" || !reflect.DeepEqual(args, []string{"-y", "@modelcontextprotocol/server-github"}) {
		t.Errorf("FullCommand() = (%q, %v)", bin, args)
	}
	if gh.Env["GITHUB_TOKEN"] != "secret://opq/github_pat" {
		t.Errorf("secret:// placeholder altered: %q", gh.Env["GITHUB_TOKEN"])
	}
	if gh.EffectiveCacheTTL(m.Gateway.DefaultCacheTTL.Duration()) != 2*time.Minute {
		t.Errorf("github EffectiveCacheTTL = %v, want 2m", gh.EffectiveCacheTTL(m.Gateway.DefaultCacheTTL.Duration()))
	}
	if !reflect.DeepEqual(gh.ReadOnlyTools, []string{"custom_inspect"}) {
		t.Errorf("ReadOnlyTools = %v", gh.ReadOnlyTools)
	}
	if !reflect.DeepEqual(gh.DenyTools, []string{"delete_repository"}) {
		t.Errorf("DenyTools = %v", gh.DenyTools)
	}
	if gh.Policy != "dry_run_only" {
		t.Errorf("Policy = %q, want dry_run_only", gh.Policy)
	}

	// Explicit cache_ttl: "0s" overrides default TTL to disable caching.
	opq := m.UpstreamServers["opq"]
	if opq.EffectiveCacheTTL(m.Gateway.DefaultCacheTTL.Duration()) != 0 {
		t.Errorf("opq EffectiveCacheTTL = %v, want 0", opq.EffectiveCacheTTL(m.Gateway.DefaultCacheTTL.Duration()))
	}

	// Save and reload round-trip preserves secrets & structure.
	outPath := filepath.Join(t.TempDir(), "sub", "manifest.yaml")
	if err := Save(outPath, m); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	rawSaved, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("ReadFile saved manifest: %v", err)
	}
	if !strings.Contains(string(rawSaved), "secret://opq/github_pat") {
		t.Errorf("saved manifest lost secret:// placeholder")
	}

	reloaded, err := Load(outPath)
	if err != nil {
		t.Fatalf("Load saved manifest failed: %v", err)
	}
	if reloaded.Gateway.Name != "mcpgw-v5" || reloaded.UpstreamServers["github"].Policy != "dry_run_only" {
		t.Errorf("reloaded manifest lost expected fields")
	}
}

func TestDefaultManifestValid(t *testing.T) {
	m := DefaultManifest()
	if m.Version != CurrentVersion {
		t.Fatalf("DefaultManifest().Version = %q, want %q", m.Version, CurrentVersion)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("DefaultManifest().Validate() failed: %v", err)
	}
	for _, srv := range []string{"github", "linear", "prometheus", "slack", "sre_kb"} {
		if _, ok := m.UpstreamServers[srv]; !ok {
			t.Errorf("DefaultManifest missing server %q", srv)
		}
	}
}

func TestValidateRejectsInvalidConfigs(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "invalid server identifier",
			yaml: `
upstream_servers:
  "bad-server;name": { transport: stdio, mode: mock }
`,
			wantErr: "invalid identifier",
		},
		{
			name: "live stdio without command",
			yaml: `
upstream_servers:
  gh:
    transport: stdio
    mode: live
`,
			wantErr: "requires non-empty command",
		},
		{
			name: "live http without url",
			yaml: `
upstream_servers:
  remote:
    transport: http
    mode: live
`,
			wantErr: "requires non-empty url",
		},
		{
			name: "unsupported server policy",
			yaml: `
upstream_servers:
  gh:
    transport: stdio
    mode: mock
    policy: yolo
`,
			wantErr: "unsupported policy",
		},
		{
			name: "negative server cache_ttl",
			yaml: `
upstream_servers:
  gh:
    transport: stdio
    mode: mock
    cache_ttl: "-5s"
`,
			wantErr: "cache_ttl must be non-negative",
		},
		{
			name: "zero sandbox_timeout",
			yaml: `
gateway:
  sandbox_timeout: "0s"
upstream_servers:
  gh: { transport: stdio, mode: mock }
`,
			wantErr: "sandbox_timeout must be positive",
		},
		{
			name: "non-positive max_output_bytes",
			yaml: `
gateway:
  max_output_bytes: 0
upstream_servers:
  gh: { transport: stdio, mode: mock }
`,
			wantErr: "max_output_bytes must be positive",
		},
		{
			name: "invalid policy.default_action",
			yaml: `
upstream_servers:
  gh: { transport: stdio, mode: mock }
policy:
  default_action: bogus
`,
			wantErr: "policy.default_action",
		},
		{
			name: "invalid redact pattern regex",
			yaml: `
upstream_servers:
  gh: { transport: stdio, mode: mock }
policy:
  redact_patterns: ["[unclosed"]
`,
			wantErr: "redact_patterns",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestWatcherHotReloadAndInvalidRejection(t *testing.T) {
	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "gateway_manifest.yaml")

	initial := DefaultManifest()
	initial.Gateway.Name = "gen-1"
	if err := Save(manifestPath, initial); err != nil {
		t.Fatalf("Save initial: %v", err)
	}

	reloadedCh := make(chan *Manifest, 4)
	var reloadCount atomic.Int32
	var logBuf syncBuffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	w, err := NewWatcher(
		manifestPath,
		func(m *Manifest) {
			reloadCount.Add(1)
			reloadedCh <- m
		},
		WithDebounce(50*time.Millisecond),
		WithLogger(logger),
	)
	if err != nil {
		t.Fatalf("NewWatcher: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)
	defer func() {
		if err := w.Close(); err != nil {
			t.Errorf("Watcher.Close: %v", err)
		}
	}()

	// Trigger two rapid valid saves; debounce should coalesce into a reload with "gen-2b".
	m2a := DefaultManifest()
	m2a.Gateway.Name = "gen-2a"
	if err := Save(manifestPath, m2a); err != nil {
		t.Fatalf("Save gen-2a: %v", err)
	}
	m2b := DefaultManifest()
	m2b.Gateway.Name = "gen-2b"
	if err := Save(manifestPath, m2b); err != nil {
		t.Fatalf("Save gen-2b: %v", err)
	}

	select {
	case got := <-reloadedCh:
		if got.Gateway.Name != "gen-2b" {
			t.Errorf("reloaded Gateway.Name = %q, want gen-2b", got.Gateway.Name)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for first hot reload; logs:\n%s", logBuf.String())
	}

	// Write an invalid manifest; callback must NOT fire and watcher must stay alive.
	if err := os.WriteFile(manifestPath, []byte("upstream_servers:\n  \"bad;srv\":\n    mode: live\n"), 0o644); err != nil {
		t.Fatalf("write invalid manifest: %v", err)
	}

	select {
	case unexpected := <-reloadedCh:
		t.Fatalf("unexpected reload callback for invalid manifest: %+v", unexpected)
	case <-time.After(250 * time.Millisecond):
		// Expected: no callback fired.
	}

	// Subsequent valid save must still reload cleanly.
	m3 := DefaultManifest()
	m3.Gateway.Name = "gen-3"
	if err := Save(manifestPath, m3); err != nil {
		t.Fatalf("Save gen-3: %v", err)
	}

	select {
	case got := <-reloadedCh:
		if got.Gateway.Name != "gen-3" {
			t.Errorf("reloaded Gateway.Name = %q, want gen-3", got.Gateway.Name)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for recovery hot reload; logs:\n%s", logBuf.String())
	}

	if !strings.Contains(logBuf.String(), "ignoring invalid manifest reload") {
		t.Errorf("expected warning log for invalid reload, got logs:\n%s", logBuf.String())
	}
}
