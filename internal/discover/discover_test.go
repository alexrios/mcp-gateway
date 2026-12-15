package discover

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/pelletier/go-toml/v2"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
)

func boolPtr(b bool) *bool { return &b }

func TestDiscoverConfigsAndSecretStripping(t *testing.T) {
	home := t.TempDir()
	projDir := t.TempDir()

	// 1. Mock ~/.claude.json (with raw secret, existing placeholder, self-gateway entry, and project server).
	claudeJSON := `{
  "numStartups": 42,
  "mcpServers": {
    "github-main": {
      "command": "npx",
      "args": ["-y", "@modelcontextprotocol/server-github"],
      "env": {
        "GITHUB_TOKEN": "ghp_super_secret_raw_token_12345",
        "EXISTING_PLACEHOLDER": "${GITHUB_ORG}",
        "OPQ_REF": "secret://opq/github_pat"
      }
    },
    "personal-hybrid-gateway": {
      "command": "mcpgw",
      "args": ["connect", "--manifest", "/tmp/m.yaml"]
    }
  },
  "projects": {
    "/home/dev/app": {
      "mcpServers": {
        "local-db": {
          "command": "python3",
          "args": ["-m", "db_mcp"],
          "env": {
            "DB_PASSWORD": "plain-db-password"
          }
        }
      }
    }
  }
}`
	if err := os.WriteFile(filepath.Join(home, ".claude.json"), []byte(claudeJSON), 0o600); err != nil {
		t.Fatalf("write .claude.json: %v", err)
	}

	// 2. Mock ~/.codex/config.toml (with bearer_token_env_var, raw header secret, and disabled server).
	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	codexTOML := `
model = "o3"
approval_policy = "on-request"

[mcp_servers.linear]
url = "https://mcp.linear.app/sse"
bearer_token_env_var = "LINEAR_API_KEY"

[mcp_servers.codex_api]
url = "https://api.example.com/mcp"
[mcp_servers.codex_api.http_headers]
Authorization = "Bearer eyJhbGciOiJIUzI1NiJ9.rawsecret"
X-Custom-Client = "codex"

[mcp_servers.disabled_srv]
command = "echo"
args = ["nope"]
enabled = false
`
	if err := os.WriteFile(filepath.Join(codexDir, "config.toml"), []byte(codexTOML), 0o600); err != nil {
		t.Fatalf("write config.toml: %v", err)
	}

	// 3. Mock ~/.cursor/mcp.json
	cursorDir := filepath.Join(home, ".cursor")
	if err := os.MkdirAll(cursorDir, 0o755); err != nil {
		t.Fatalf("mkdir .cursor: %v", err)
	}
	cursorJSON := `{
  "mcpServers": {
    "slack": {
      "command": "npx",
      "args": ["-y", "@modelcontextprotocol/server-slack"],
      "env": {
        "SLACK_BOT_TOKEN": "xoxb-secret-slack-token"
      }
    }
  }
}`
	if err := os.WriteFile(filepath.Join(cursorDir, "mcp.json"), []byte(cursorJSON), 0o600); err != nil {
		t.Fatalf("write cursor mcp.json: %v", err)
	}

	// 4. Mock project .mcp.json
	projJSON := `{
  "mcpServers": {
    "prometheus": {
      "command": "python3",
      "args": ["-m", "mcp_server_prometheus"],
      "env": {
        "PROMETHEUS_API_KEY": "prom-secret-999"
      }
    }
  }
}`
	if err := os.WriteFile(filepath.Join(projDir, ".mcp.json"), []byte(projJSON), 0o600); err != nil {
		t.Fatalf("write project .mcp.json: %v", err)
	}

	res, err := DiscoverConfigs(DiscoverOptions{
		HomeDir:    home,
		ProjectDir: projDir,
	})
	if err != nil {
		t.Fatalf("DiscoverConfigs: %v", err)
	}
	if len(res.Warnings) > 0 {
		t.Fatalf("unexpected warnings: %v", res.Warnings)
	}

	// Ensure self-gateway and disabled servers were skipped.
	if _, ok := res.Servers["personal_hybrid_gateway"]; ok {
		t.Fatalf("self gateway server should be skipped")
	}
	if _, ok := res.Servers["disabled_srv"]; ok {
		t.Fatalf("disabled codex server should be skipped")
	}

	// Check all 6 discovered servers exist with sanitized valid identifiers.
	expectedServers := []string{"github_main", "local_db", "linear", "codex_api", "slack", "prometheus"}
	for _, name := range expectedServers {
		if _, ok := res.Servers[name]; !ok {
			t.Fatalf("missing discovered server %q (got keys: %v)", name, sortedMapKeys(res.Servers))
		}
	}

	// Verify secret stripping on github_main.
	gh := res.Servers["github_main"]
	if got := gh.Server.Env["GITHUB_TOKEN"]; got != "${GITHUB_TOKEN}" {
		t.Fatalf("GITHUB_TOKEN = %q, want ${GITHUB_TOKEN}", got)
	}
	if got := gh.Server.Env["EXISTING_PLACEHOLDER"]; got != "${GITHUB_ORG}" {
		t.Fatalf("EXISTING_PLACEHOLDER = %q, want ${GITHUB_ORG} preserved", got)
	}
	if got := gh.Server.Env["OPQ_REF"]; got != "secret://opq/github_pat" {
		t.Fatalf("OPQ_REF = %q, want secret://opq/github_pat preserved", got)
	}
	if !reflect.DeepEqual(gh.SanitizedEnvKeys, []string{"GITHUB_TOKEN"}) {
		t.Fatalf("github SanitizedEnvKeys = %v, want [GITHUB_TOKEN]", gh.SanitizedEnvKeys)
	}
	if !reflect.DeepEqual(gh.DiscoveredEnvKeys, []string{"EXISTING_PLACEHOLDER", "GITHUB_TOKEN", "OPQ_REF"}) {
		t.Fatalf("github DiscoveredEnvKeys = %v", gh.DiscoveredEnvKeys)
	}

	// Verify HTTP Authorization header secret stripping on codex_api.
	capi := res.Servers["codex_api"]
	if capi.Server.Transport != "http" {
		t.Fatalf("codex_api transport = %q, want http", capi.Server.Transport)
	}
	if got := capi.Server.Headers["Authorization"]; got != "Bearer ${CODEX_API_TOKEN}" {
		t.Fatalf("codex_api Authorization = %q, want Bearer ${CODEX_API_TOKEN}", got)
	}
	if got := capi.Server.Headers["X-Custom-Client"]; got != "codex" {
		t.Fatalf("codex_api non-secret header modified: %q", got)
	}

	// Verify linear inferred SSE transport from /sse URL and kept bearer_token_env.
	lin := res.Servers["linear"]
	if lin.Server.Transport != "sse" {
		t.Fatalf("linear transport = %q, want sse", lin.Server.Transport)
	}
	if lin.Server.BearerTokenEnv != "LINEAR_API_KEY" {
		t.Fatalf("linear BearerTokenEnv = %q, want LINEAR_API_KEY", lin.Server.BearerTokenEnv)
	}

	// Verify NO raw secret substring appears anywhere in serialized discovery result.
	rawDump, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal discovery result: %v", err)
	}
	for _, secret := range []string{"ghp_super_secret_raw_token_12345", "plain-db-password", "eyJhbGciOiJIUzI1NiJ9.rawsecret", "xoxb-secret-slack-token", "prom-secret-999"} {
		if strings.Contains(string(rawDump), secret) {
			t.Fatalf("LEAKED RAW SECRET %q in discovery result!", secret)
		}
	}
}

func TestProbeServersConcurrentInMemoryAndBuildManifest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ghServer := mcp.NewServer(&mcp.Implementation{Name: "mock-gh", Version: "1.0.0"}, nil)
	ghServer.AddTool(&mcp.Tool{
		Name:        "list_issues",
		Description: "List GitHub issues",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"repo": map[string]any{"type": "string"},
			},
			"required": []any{"repo"},
		},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	ghServer.AddTool(&mcp.Tool{
		Name:        "close_issue",
		Description: "Close an issue",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: boolPtr(true)},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"repo":     map[string]any{"type": "string"},
				"issue_id": map[string]any{"type": "integer"},
			},
		},
	}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	})
	ghServer.AddResource(&mcp.Resource{
		URI:  "github://readme",
		Name: "readme",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{}, nil
	})

	servers := map[string]manifest.UpstreamServer{
		"github": {Transport: "stdio", Mode: "live", Command: manifest.CommandList{"mock-gh"}},
		"broken": {Transport: "stdio", Mode: "live", Command: manifest.CommandList{"mock-broken"}},
	}

	probed := ProbeServersWithOptions(ctx, servers, ProbeOptions{
		Timeout:     3 * time.Second,
		Concurrency: 2,
		TransportFactory: func(sctx context.Context, name string, srv manifest.UpstreamServer) (mcp.Transport, error) {
			if name == "broken" {
				return nil, errors.New("connection refused")
			}
			clientT, serverT := mcp.NewInMemoryTransports()
			go func() {
				_ = ghServer.Run(sctx, serverT)
			}()
			return clientT, nil
		},
	})

	if probed["github"] == nil || probed["github"].Error != "" {
		t.Fatalf("github probe failed: %+v", probed["github"])
	}
	if len(probed["github"].Tools) != 2 {
		t.Fatalf("github tools count = %d, want 2", len(probed["github"].Tools))
	}
	if len(probed["github"].Resources) != 1 {
		t.Fatalf("github resources count = %d, want 1", len(probed["github"].Resources))
	}
	if probed["broken"] == nil || !strings.Contains(probed["broken"].Error, "connection refused") {
		t.Fatalf("expected broken server error, got %+v", probed["broken"])
	}

	// Build manifest and assert it emits clean v1.0 upstream_servers and validates cleanly.
	disc := &DiscoveryResult{
		Servers: map[string]*DiscoveredServer{
			"github": {Name: "github", Server: servers["github"]},
		},
	}
	built := BuildManifest(disc, probed)
	if err := built.Validate(); err != nil {
		t.Fatalf("BuildManifest produced invalid manifest: %v", err)
	}
	if built.Version != manifest.CurrentVersion {
		t.Fatalf("built.Version = %q, want %q", built.Version, manifest.CurrentVersion)
	}
	if len(built.UpstreamServers) != 1 || built.UpstreamServers["github"] == nil {
		t.Fatalf("unexpected built.UpstreamServers: %+v", built.UpstreamServers)
	}
}

func TestMergeManifestNonDestructive(t *testing.T) {
	existing := manifest.DefaultManifest()
	existing.UpstreamServers["github"].Policy = "dry_run_only"
	existing.UpstreamServers["github"].CacheTTL = manifest.Duration(10 * time.Minute)

	discovered := &manifest.Manifest{
		Version: manifest.CurrentVersion,
		UpstreamServers: map[string]*manifest.UpstreamServer{
			"github": {
				Transport: "stdio",
				Mode:      "live",
				Command:   manifest.CommandList{"different-cmd"},
			},
			"jira": {
				Transport: "http",
				Mode:      "live",
				URL:       "https://mcp.jira.example.com",
			},
		},
	}

	merged, diff := MergeManifest(existing, discovered)
	if err := merged.Validate(); err != nil {
		t.Fatalf("merged manifest invalid: %v", err)
	}
	if !diff.HasChanges() {
		t.Fatalf("expected diff.HasChanges() == true")
	}
	if !reflect.DeepEqual(diff.AddedServers, []string{"jira"}) {
		t.Fatalf("AddedServers = %v, want [jira]", diff.AddedServers)
	}
	// Existing servers not present in discovered should be reported as orphaned, NOT deleted!
	if _, stillThere := merged.UpstreamServers["linear"]; !stillThere {
		t.Fatalf("existing server 'linear' must not be deleted during non-destructive merge")
	}
	if len(diff.OrphanedServers) == 0 {
		t.Fatalf("expected orphaned servers to be reported in DiffReport")
	}
	// Verify existing user customizations were preserved intact.
	if merged.UpstreamServers["github"].Mode != "mock" {
		t.Fatalf("existing github server config overwritten: got mode=%q", merged.UpstreamServers["github"].Mode)
	}
	if merged.UpstreamServers["github"].Policy != "dry_run_only" {
		t.Fatalf("existing github server policy lost: %q", merged.UpstreamServers["github"].Policy)
	}
	if merged.UpstreamServers["github"].CacheTTL.Duration() != 10*time.Minute {
		t.Fatalf("existing github CacheTTL lost: %v", merged.UpstreamServers["github"].CacheTTL.Duration())
	}
}

func TestInstallClientAllClientsAtomicBackupAndRoundTrip(t *testing.T) {
	manifestPath := "/home/alex/.mcp_gateway/gateway_manifest.yaml"

	t.Run("claude alongside + shared daemon + backup", func(t *testing.T) {
		home := t.TempDir()
		orig := "{\n  \"numStartups\": 7,\n  \"mcpServers\": {\n    \"github\": {\n      \"command\": \"npx\",\n      \"args\": [\"-y\", \"server-github\"]\n    }\n  }\n}\n"
		cfgPath := filepath.Join(home, ".claude.json")
		if err := os.WriteFile(cfgPath, []byte(orig), 0o600); err != nil {
			t.Fatalf("seed .claude.json: %v", err)
		}

		rep, err := InstallClient(InstallOptions{
			Client:       "claude",
			Mode:         InstallModeAlongside,
			SharedDaemon: true,
			BinaryPath:   "/usr/local/bin/mcpgw",
			ManifestPath: manifestPath,
			HomeDir:      home,
		})
		if err != nil {
			t.Fatalf("InstallClient(claude): %v", err)
		}
		if rep.BackupPath == "" || !strings.HasSuffix(rep.BackupPath, ".bak") {
			t.Fatalf("expected .bak BackupPath, got %q", rep.BackupPath)
		}
		bakBytes, err := os.ReadFile(rep.BackupPath)
		if err != nil {
			t.Fatalf("read backup: %v", err)
		}
		if string(bakBytes) != orig {
			t.Fatalf("backup content mismatch")
		}
		if !reflect.DeepEqual(rep.PreservedServers, []string{"github"}) {
			t.Fatalf("PreservedServers = %v, want [github]", rep.PreservedServers)
		}

		// Parse written JSON and verify both servers + unrelated top-level key exist.
		var parsed map[string]any
		written, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatalf("read written .claude.json: %v", err)
		}
		if err := json.Unmarshal(written, &parsed); err != nil {
			t.Fatalf("json.Unmarshal written .claude.json: %v", err)
		}
		if parsed["numStartups"] != float64(7) {
			t.Fatalf("unrelated key numStartups lost: %v", parsed["numStartups"])
		}
		servers := parsed["mcpServers"].(map[string]any)
		if _, ok := servers["github"]; !ok {
			t.Fatalf("alongside mode dropped existing github server")
		}
		gw := servers[DefaultGatewayServerName].(map[string]any)
		if gw["command"] != "/usr/local/bin/mcpgw" {
			t.Fatalf("gateway command = %v", gw["command"])
		}
		wantArgs := []any{"connect", "--manifest", manifestPath}
		if !reflect.DeepEqual(gw["args"], wantArgs) {
			t.Fatalf("gateway args = %v, want %v", gw["args"], wantArgs)
		}
	})

	t.Run("codex replace + standalone stdio + backup", func(t *testing.T) {
		home := t.TempDir()
		codexDir := filepath.Join(home, ".codex")
		if err := os.MkdirAll(codexDir, 0o755); err != nil {
			t.Fatalf("mkdir .codex: %v", err)
		}
		orig := "model = \"o3\"\n\n[mcp_servers.github]\ncommand = \"npx\"\nargs = [\"-y\", \"server-github\"]\n"
		cfgPath := filepath.Join(codexDir, "config.toml")
		if err := os.WriteFile(cfgPath, []byte(orig), 0o600); err != nil {
			t.Fatalf("seed config.toml: %v", err)
		}

		rep, err := InstallClient(InstallOptions{
			Client:       "codex",
			Mode:         InstallModeReplace,
			SharedDaemon: false,
			BinaryPath:   "mcpgw",
			ManifestPath: manifestPath,
			HomeDir:      home,
		})
		if err != nil {
			t.Fatalf("InstallClient(codex): %v", err)
		}
		if !strings.HasSuffix(rep.BackupPath, ".bak") {
			t.Fatalf("expected .bak backup, got %q", rep.BackupPath)
		}
		if !reflect.DeepEqual(rep.ReplacedServers, []string{"github"}) {
			t.Fatalf("ReplacedServers = %v, want [github]", rep.ReplacedServers)
		}

		var parsed map[string]any
		written, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatalf("read written config.toml: %v", err)
		}
		if err := toml.Unmarshal(written, &parsed); err != nil {
			t.Fatalf("toml.Unmarshal written config.toml: %v", err)
		}
		if parsed["model"] != "o3" {
			t.Fatalf("unrelated key model lost: %v", parsed["model"])
		}
		servers := parsed["mcp_servers"].(map[string]any)
		if _, ok := servers["github"]; ok {
			t.Fatalf("replace mode should have removed direct github server")
		}
		gw := servers[DefaultGatewayServerName].(map[string]any)
		if gw["command"] != "mcpgw" {
			t.Fatalf("gateway command = %v", gw["command"])
		}
		wantArgs := []any{"serve", "--manifest", manifestPath, "--transport", "stdio"}
		if !reflect.DeepEqual(gw["args"], wantArgs) {
			t.Fatalf("gateway args = %v, want %v", gw["args"], wantArgs)
		}
	})

	t.Run("cursor create fresh file + alongside second run with backup", func(t *testing.T) {
		home := t.TempDir()
		rep1, err := InstallClient(InstallOptions{
			Client:       "cursor",
			Mode:         InstallModeAlongside,
			SharedDaemon: true,
			ManifestPath: manifestPath,
			SocketPath:   "/tmp/mcpgw.sock",
			HomeDir:      home,
		})
		if err != nil {
			t.Fatalf("InstallClient(cursor fresh): %v", err)
		}
		if !rep1.CreatedNewFile || rep1.BackupPath != "" {
			t.Fatalf("fresh install report unexpected: %+v", rep1)
		}

		// Second install on existing file must write .bak backup cleanly.
		rep2, err := InstallClient(InstallOptions{
			Client:       "cursor",
			Mode:         InstallModeAlongside,
			SharedDaemon: true,
			ManifestPath: manifestPath,
			HomeDir:      home,
		})
		if err != nil {
			t.Fatalf("InstallClient(cursor update): %v", err)
		}
		if rep2.CreatedNewFile || !strings.HasSuffix(rep2.BackupPath, ".bak") {
			t.Fatalf("expected .bak on second cursor install: %+v", rep2)
		}

		var parsed map[string]any
		written, err := os.ReadFile(rep2.ConfigPath)
		if err != nil {
			t.Fatalf("read cursor mcp.json: %v", err)
		}
		if err := json.Unmarshal(written, &parsed); err != nil {
			t.Fatalf("json.Unmarshal cursor mcp.json: %v", err)
		}
		servers := parsed["mcpServers"].(map[string]any)
		if _, ok := servers[DefaultGatewayServerName]; !ok {
			t.Fatalf("cursor mcp.json missing %s", DefaultGatewayServerName)
		}
	})
}
