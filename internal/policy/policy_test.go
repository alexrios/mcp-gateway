package policy

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/alexrios/mcp-gateway/internal/manifest"
)

func TestEngineEvaluateTool(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		cfg            manifest.PolicyConfig
		server         string
		toolName       string
		isReadOnly     bool
		srvCfg         manifest.UpstreamServer
		globalReadOnly bool
		dryRun         bool
		wantErr        error
	}{
		{
			name:       "read-only tool allowed under default policy",
			server:     "github",
			toolName:   "list_issues",
			isReadOnly: true,
			srvCfg:     manifest.UpstreamServer{},
			wantErr:    nil,
		},
		{
			name:           "read-only tool allowed in global read-only mode",
			server:         "github",
			toolName:       "list_issues",
			isReadOnly:     true,
			srvCfg:         manifest.UpstreamServer{Policy: "dry_run_only"},
			globalReadOnly: true,
			dryRun:         false,
			wantErr:        nil,
		},
		{
			name:       "deny_tools blocks read-only tool",
			server:     "github",
			toolName:   "list_issues",
			isReadOnly: true,
			srvCfg:     manifest.UpstreamServer{DenyTools: []string{"list_issues"}},
			dryRun:     true,
			wantErr:    ErrToolDenied,
		},
		{
			name:       "deny_tools matches prefixed tool name",
			server:     "github",
			toolName:   "github__delete_repo",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{DenyTools: []string{"delete_repo"}},
			wantErr:    ErrToolDenied,
		},
		{
			name:       "server policy deny blocks read-only and mutating tools",
			server:     "slack",
			toolName:   "list_channels",
			isReadOnly: true,
			srvCfg:     manifest.UpstreamServer{Policy: "deny"},
			dryRun:     true,
			wantErr:    ErrToolDenied,
		},
		{
			name:       "mutating tool allowed by default",
			server:     "linear",
			toolName:   "update_task_status",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{Policy: "allow"},
			wantErr:    nil,
		},
		{
			name:       "dry_run_only blocks live mutation",
			server:     "slack",
			toolName:   "post_message",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{Policy: "dry_run_only"},
			dryRun:     false,
			wantErr:    ErrDryRunOnly,
		},
		{
			name:       "dry_run_only permits dry_run mutation",
			server:     "slack",
			toolName:   "post_message",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{Policy: "dry_run_only"},
			dryRun:     true,
			wantErr:    nil,
		},
		{
			name:           "global read-only flag blocks live mutation",
			server:         "linear",
			toolName:       "update_task_status",
			isReadOnly:     false,
			srvCfg:         manifest.UpstreamServer{Policy: "allow"},
			globalReadOnly: true,
			dryRun:         false,
			wantErr:        ErrReadOnlyMode,
		},
		{
			name:           "global read-only flag allows dry-run preview",
			server:         "linear",
			toolName:       "update_task_status",
			isReadOnly:     false,
			srvCfg:         manifest.UpstreamServer{Policy: "allow"},
			globalReadOnly: true,
			dryRun:         true,
			wantErr:        nil,
		},
		{
			name:       "manifest policy read_only blocks live mutation",
			cfg:        manifest.PolicyConfig{ReadOnly: true},
			server:     "linear",
			toolName:   "update_task_status",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{},
			dryRun:     false,
			wantErr:    ErrReadOnlyMode,
		},
		{
			name:       "default_action dry_run_only inherited when server policy empty",
			cfg:        manifest.PolicyConfig{DefaultAction: "dry_run_only"},
			server:     "linear",
			toolName:   "update_task_status",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{},
			dryRun:     false,
			wantErr:    ErrDryRunOnly,
		},
		{
			name:       "invalid server policy rejected",
			server:     "linear",
			toolName:   "update_task_status",
			isReadOnly: false,
			srvCfg:     manifest.UpstreamServer{Policy: "yolo"},
			wantErr:    ErrInvalidPolicy,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			eng := NewEngine(tc.cfg)
			err := eng.EvaluateTool(tc.server, tc.toolName, tc.isReadOnly, tc.srvCfg, tc.globalReadOnly, tc.dryRun)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("expected nil error, got %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error wrapping %v, got %v", tc.wantErr, err)
			}
			var ve *ViolationError
			if !errors.As(err, &ve) {
				t.Fatalf("expected *ViolationError, got %T", err)
			}
			if ve.Tool != tc.toolName || ve.Server != tc.server {
				t.Fatalf("unexpected ViolationError metadata: %+v", ve)
			}
		})
	}
}

func TestSafeJoin(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	baseDir := filepath.Join(root, "vfs")
	outsideDir := filepath.Join(root, "outside")

	if err := os.MkdirAll(filepath.Join(baseDir, "skills"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	insideFile := filepath.Join(baseDir, "skills", "runbook.md")
	if err := os.WriteFile(insideFile, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Safe internal symlink pointing inside baseDir.
	if err := os.Symlink(insideFile, filepath.Join(baseDir, "skills", "alias.md")); err != nil {
		t.Fatal(err)
	}
	// Adversarial symlinks pointing outside baseDir.
	if err := os.Symlink(outsideFile, filepath.Join(baseDir, "escape_file.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(baseDir, "escape_dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outsideDir, "future.txt"), filepath.Join(baseDir, "dangling_escape.txt")); err != nil {
		t.Fatal(err)
	}

	t.Run("valid existing file", func(t *testing.T) {
		got, err := SafeJoin(baseDir, "skills/runbook.md")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		realBase, _ := filepath.EvalSymlinks(baseDir)
		want := filepath.Join(realBase, "skills", "runbook.md")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})

	t.Run("valid non-existent nested file", func(t *testing.T) {
		got, err := SafeJoin(baseDir, "blobs/nested/new.bin")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		realBase, _ := filepath.EvalSymlinks(baseDir)
		want := filepath.Join(realBase, "blobs", "nested", "new.bin")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})

	t.Run("symlink confined within baseDir allowed", func(t *testing.T) {
		got, err := SafeJoin(baseDir, "skills/alias.md")
		if err != nil {
			t.Fatalf("unexpected error for internal symlink: %v", err)
		}
		realBase, _ := filepath.EvalSymlinks(baseDir)
		want := filepath.Join(realBase, "skills", "runbook.md")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})

	rejectCases := []struct {
		name    string
		relPath string
	}{
		{"parent traversal", "../outside/secret.txt"},
		{"nested parent traversal", "skills/../../outside/secret.txt"},
		{"inline dot-dot segment", "skills/../skills/runbook.md"},
		{"absolute unix path", "/etc/passwd"},
		{"leading backslash", `\etc\passwd`},
		{"empty relPath", ""},
		{"dot relPath", "."},
		{"nul byte", "skills/run\x00book.md"},
		{"file symlink escape", "escape_file.txt"},
		{"dir symlink escape existing leaf", "escape_dir/secret.txt"},
		{"dir symlink escape nonexistent leaf", "escape_dir/new_payload.txt"},
		{"dangling symlink escape", "dangling_escape.txt"},
	}

	for _, tc := range rejectCases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			got, err := SafeJoin(baseDir, tc.relPath)
			if !errors.Is(err, ErrPathTraversal) {
				t.Fatalf("SafeJoin(%q) = (%q, %v), want ErrPathTraversal", tc.relPath, got, err)
			}
		})
	}
}

func TestSecretResolver(t *testing.T) {
	ctx := context.Background()

	t.Run("env var from os.LookupEnv", func(t *testing.T) {
		t.Setenv("MCPGW_TEST_TOKEN", "live-env-value")
		r := NewSecretResolver()
		got, err := r.ResolveString(ctx, "Bearer ${MCPGW_TEST_TOKEN}")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "Bearer live-env-value" {
			t.Fatalf("got %q, want %q", got, "Bearer live-env-value")
		}
	})

	t.Run("single-pass env expansion prevents recursion", func(t *testing.T) {
		env := map[string]string{
			"FIRST":  "${SECOND}",
			"SECOND": "should-not-expand",
		}
		r := NewSecretResolver(WithEnvLookup(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}))
		got, err := r.ResolveString(ctx, "${FIRST}")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "${SECOND}" {
			t.Fatalf("expected non-recursive expansion %q, got %q", "${SECOND}", got)
		}
	})

	t.Run("missing env var returns ErrEnvVarNotSet", func(t *testing.T) {
		r := NewSecretResolver(WithEnvLookup(func(string) (string, bool) {
			return "", false
		}))
		_, err := r.ResolveString(ctx, "${MISSING_API_KEY}")
		if !errors.Is(err, ErrEnvVarNotSet) {
			t.Fatalf("expected ErrEnvVarNotSet, got %v", err)
		}
	})

	t.Run("secret://opq/ calls opq get <key>", func(t *testing.T) {
		var gotName string
		var gotArgs []string
		r := NewSecretResolver(WithCommandRunner(func(_ context.Context, name string, args ...string) ([]byte, error) {
			gotName = name
			gotArgs = append([]string(nil), args...)
			return []byte("super-secret-opq-value\n"), nil
		}))

		got, err := r.ResolveString(ctx, "secret://opq/github_pat")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "super-secret-opq-value" {
			t.Fatalf("got %q, want trimmed secret", got)
		}
		if gotName != "opq" || !reflect.DeepEqual(gotArgs, []string{"get", "github_pat"}) {
			t.Fatalf("unexpected command invocation: %s %v", gotName, gotArgs)
		}
	})

	t.Run("secret://opq/ rejects malformed keys and unknown providers", func(t *testing.T) {
		r := NewSecretResolver(WithCommandRunner(func(context.Context, string, ...string) ([]byte, error) {
			t.Fatal("runner should not be invoked for invalid secret ref")
			return nil, nil
		}))

		for _, raw := range []string{"secret://opq/", "secret://opq/--flag", "secret://opq/has space", "secret://vault/item"} {
			if _, err := r.ResolveString(ctx, raw); !errors.Is(err, ErrInvalidSecretRef) {
				t.Fatalf("ResolveString(%q) err = %v, want ErrInvalidSecretRef", raw, err)
			}
		}
	})

	t.Run("exec provider requires explicit opt-in", func(t *testing.T) {
		called := false
		runner := func(_ context.Context, name string, args ...string) ([]byte, error) {
			called = true
			if name != "sh" || len(args) != 2 || args[0] != "-c" {
				t.Fatalf("unexpected exec invocation: %s %v", name, args)
			}
			return []byte("from-exec\r\n"), nil
		}

		disabled := NewSecretResolver(WithCommandRunner(runner))
		if _, err := disabled.ResolveString(ctx, "exec:echo hi"); !errors.Is(err, ErrExecDisabled) {
			t.Fatalf("expected ErrExecDisabled, got %v", err)
		}
		if called {
			t.Fatal("runner must not be called when exec is disabled")
		}

		enabled := NewSecretResolver(WithCommandRunner(runner), WithAllowExec(true))
		got, err := enabled.ResolveString(ctx, "exec:echo hi")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != "from-exec" {
			t.Fatalf("got %q, want %q", got, "from-exec")
		}
	})

	t.Run("ResolveEnv merges without mutating baseEnv", func(t *testing.T) {
		envMap := map[string]string{
			"HOST_TOKEN": "tok-123",
		}
		r := NewSecretResolver(
			WithEnvLookup(func(k string) (string, bool) { v, ok := envMap[k]; return v, ok }),
			WithCommandRunner(func(_ context.Context, name string, args ...string) ([]byte, error) {
				return []byte("opq-456\n"), nil
			}),
		)

		base := []string{"PATH=/usr/bin", "EXISTING=old"}
		origBase := append([]string(nil), base...)

		resolved, err := r.ResolveEnv(ctx, base, map[string]string{
			"EXISTING":   "${HOST_TOKEN}",
			"OPQ_SECRET": "secret://opq/linear_key",
			"LITERAL":    "plain",
		})
		if err != nil {
			t.Fatalf("ResolveEnv failed: %v", err)
		}
		if !reflect.DeepEqual(base, origBase) {
			t.Fatalf("baseEnv was mutated: got %v, want %v", base, origBase)
		}
		want := []string{
			"PATH=/usr/bin",
			"EXISTING=tok-123",
			"LITERAL=plain",
			"OPQ_SECRET=opq-456",
		}
		if !reflect.DeepEqual(resolved, want) {
			t.Fatalf("ResolveEnv = %v, want %v", resolved, want)
		}
	})
}

func TestRedactor(t *testing.T) {
	t.Parallel()

	redactor, err := NewRedactor([]string{`custom_tok_[a-z0-9]{8}`})
	if err != nil {
		t.Fatalf("NewRedactor failed: %v", err)
	}

	secrets := []struct {
		name   string
		input  string
		secret string
	}{
		{"bearer", "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig", "eyJhbGciOiJIUzI1NiJ9.payload.sig"},
		{"github_pat_classic", "token ghp_1234567890abcdefghij1234567890abcd done", "ghp_1234567890abcdefghij1234567890abcd"},
		{"github_pat_fine", "github_pat_11ABCDEF0123456789_abcdef0123456789", "github_pat_11ABCDEF0123456789_abcdef0123456789"},
		{"aws_access_key", "key=AKIAIOSFODNN7EXAMPLE", "AKIAIOSFODNN7EXAMPLE"},
		{"aws_secret_key", "aws_secret_access_key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"},
		{"openai_key", "openai sk-proj-abcdefghijklmnopqrstuvwxyz0123456789", "sk-proj-abcdefghijklmnopqrstuvwxyz0123456789"},
		{"anthropic_key", "anthropic sk-ant-api03-abcdefghijklmnopqrstuvwxyz012345", "sk-ant-api03-abcdefghijklmnopqrstuvwxyz012345"},
		{"generic_password", `password="superSecret99!"`, "superSecret99!"},
		{"custom_pattern", "saw custom_tok_ab12cd34 in log", "custom_tok_ab12cd34"},
	}

	for _, tc := range secrets {
		t.Run(tc.name, func(t *testing.T) {
			out := redactor.RedactString(tc.input)
			if strings.Contains(out, tc.secret) {
				t.Fatalf("secret %q leaked in %q", tc.secret, out)
			}
			if !strings.Contains(out, RedactedPlaceholder) {
				t.Fatalf("expected placeholder %q in %q", RedactedPlaceholder, out)
			}
		})
	}

	t.Run("invalid custom pattern returns error", func(t *testing.T) {
		if _, err := NewRedactor([]string{"[unclosed"}); err == nil {
			t.Fatal("expected error for invalid regex")
		}
	})

	t.Run("RedactMap deep copies and scrubs nested secrets", func(t *testing.T) {
		input := map[string]any{
			"service":       "github",
			"password":      "hunter2",
			"authorization": "Bearer abcdef123456",
			"nested": map[string]any{
				"api_key": "short",
				"message": "failed with ghp_1234567890abcdefghij1234567890abcd",
			},
			"items": []any{
				"ok",
				"sk-ant-api03-abcdefghijklmnopqrstuvwxyz012345",
				map[string]any{"token": "xyz987"},
			},
		}

		scrubbed := redactor.RedactMap(input)

		// Input must remain untouched.
		if input["password"] != "hunter2" {
			t.Fatal("input map was mutated")
		}
		if scrubbed["service"] != "github" {
			t.Fatalf("non-sensitive field altered: %v", scrubbed["service"])
		}
		if scrubbed["password"] != RedactedPlaceholder {
			t.Fatalf("password not redacted: %v", scrubbed["password"])
		}
		if scrubbed["authorization"] != RedactedPlaceholder {
			t.Fatalf("authorization not redacted: %v", scrubbed["authorization"])
		}
		nested := scrubbed["nested"].(map[string]any)
		if nested["api_key"] != RedactedPlaceholder {
			t.Fatalf("nested api_key not redacted: %v", nested["api_key"])
		}
		if strings.Contains(nested["message"].(string), "ghp_") {
			t.Fatalf("nested message leaked token: %v", nested["message"])
		}
		items := scrubbed["items"].([]any)
		if strings.Contains(items[1].(string), "sk-ant-") {
			t.Fatalf("slice item leaked anthropic key: %v", items[1])
		}
		if items[2].(map[string]any)["token"] != RedactedPlaceholder {
			t.Fatalf("slice map token not redacted: %v", items[2])
		}
	})

	t.Run("concurrent redaction under race detector", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					out := redactor.RedactString("Bearer tok1234567890 AKIAIOSFODNN7EXAMPLE custom_tok_1234abcd")
					if strings.Contains(out, "AKIAIOSFODNN7EXAMPLE") || strings.Contains(out, "custom_tok_1234abcd") {
						t.Errorf("concurrent redaction leaked secret: %q", out)
					}
				}
			}()
		}
		wg.Wait()
	})
}
