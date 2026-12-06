package manifest

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// ValidIdentifier enforces strict identifier allowlisting for server names (safe in JS proxy namespaces).
var ValidIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// IsValidIdentifier reports whether s matches the strict identifier allowlist.
func IsValidIdentifier(s string) bool {
	return ValidIdentifier.MatchString(s)
}

// Load reads, parses, applies safe defaults to, and validates a manifest YAML file.
// Secret placeholders (${ENV}, secret://...) are preserved untouched.
func Load(path string) (*Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read manifest %q: %w", path, err)
	}
	m, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("parse manifest %q: %w", path, err)
	}
	return m, nil
}

// Parse decodes YAML bytes into a Manifest, applies safe defaults for omitted fields,
// and validates all identifiers, transport settings, policies, and bounds.
// Legacy v3.5/v4.0 SQL keys are silently ignored for seamless backward compatibility.
// Secret placeholders (${ENV}, secret://...) are preserved untouched.
func Parse(data []byte) (*Manifest, error) {
	var m Manifest
	if err := yaml.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("yaml decode: %w", err)
	}
	m.ApplyDefaults()
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return &m, nil
}

// Save validates m and atomically writes it as clean YAML to path.
// It never expands or mutates secret placeholders.
func Save(path string, m *Manifest) error {
	if m == nil {
		return errors.New("manifest is nil")
	}
	if err := m.Validate(); err != nil {
		return fmt.Errorf("validate before save: %w", err)
	}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(m); err != nil {
		_ = enc.Close()
		return fmt.Errorf("yaml encode: %w", err)
	}
	if err := enc.Close(); err != nil {
		return fmt.Errorf("yaml encoder close: %w", err)
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create manifest directory %q: %w", dir, err)
	}

	mode := os.FileMode(0o644)
	if info, err := os.Stat(path); err == nil {
		mode = info.Mode().Perm()
	}

	tmp, err := os.CreateTemp(dir, ".mcpgw-manifest-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp manifest: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp manifest: %w", err)
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp manifest: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp manifest: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename temp manifest to %q: %w", path, err)
	}
	cleanup = false
	return nil
}

// ApplyDefaults populates safe default values for omitted fields without overwriting
// explicitly provided values (including invalid ones that Validate must catch).
func (m *Manifest) ApplyDefaults() {
	if m.Version == "" {
		m.Version = CurrentVersion
	}
	if m.Gateway.Name == "" {
		m.Gateway.Name = "mcpgw"
	}
	if m.Gateway.BlobsDir == "" {
		m.Gateway.BlobsDir = DefaultBlobsDir
	}
	if m.Gateway.TelemetryPath == "" {
		m.Gateway.TelemetryPath = DefaultTelemetryPath
	}
	if m.Gateway.DaemonSocket == "" {
		m.Gateway.DaemonSocket = DefaultDaemonSocket
	}
	if !m.Gateway.rpcTimeoutSet && m.Gateway.DefaultRPCTimeout == 0 {
		m.Gateway.DefaultRPCTimeout = Duration(DefaultRPCTimeout)
	}
	if !m.Gateway.sandboxTimeoutSet && m.Gateway.SandboxTimeout == 0 {
		m.Gateway.SandboxTimeout = Duration(DefaultSandboxTimeout)
	}
	if !m.Gateway.maxOutputBytesSet && m.Gateway.MaxOutputBytes == 0 {
		m.Gateway.MaxOutputBytes = DefaultMaxOutputBytes
	}
	if !m.Gateway.maxBlobBytesSet && m.Gateway.MaxBlobBytes == 0 {
		m.Gateway.MaxBlobBytes = DefaultMaxBlobBytes
	}
	if !m.Gateway.defaultCacheTTLSet && m.Gateway.DefaultCacheTTL == 0 {
		m.Gateway.DefaultCacheTTL = Duration(DefaultCacheTTL)
	}

	if m.UpstreamServers == nil {
		m.UpstreamServers = make(map[string]*UpstreamServer)
	}
	for _, srv := range m.UpstreamServers {
		if srv == nil {
			continue
		}
		if srv.Mode == "" {
			srv.Mode = "live"
		}
		if srv.Transport == "" {
			if srv.URL != "" && len(srv.Command) == 0 {
				srv.Transport = "http"
			} else {
				srv.Transport = "stdio"
			}
		}
		if srv.IdleTimeout == 0 {
			srv.IdleTimeout = Duration(DefaultIdleTimeout)
		}
		if srv.StartupTimeout == 0 {
			srv.StartupTimeout = Duration(DefaultStartupTimeout)
		}
		if !srv.maxRestartsSet && srv.MaxRestarts == 0 {
			srv.MaxRestarts = DefaultMaxRestarts
		}
	}

	if m.Policy.DefaultAction == "" {
		m.Policy.DefaultAction = "allow"
	}
}

// Validate checks server identifiers, bounds, transport constraints, policies, and regexes.
func (m *Manifest) Validate() error {
	var errs []error

	if m.Gateway.EffectiveRPCTimeout() <= 0 {
		errs = append(errs, errors.New("gateway.default_rpc_timeout must be positive"))
	}
	if m.Gateway.SandboxTimeout.Duration() <= 0 {
		errs = append(errs, errors.New("gateway.sandbox_timeout must be positive"))
	}
	if m.Gateway.MaxOutputBytes <= 0 {
		errs = append(errs, errors.New("gateway.max_output_bytes must be positive"))
	}
	if m.Gateway.MaxBlobBytes <= 0 {
		errs = append(errs, errors.New("gateway.max_blob_bytes must be positive"))
	}
	if m.Gateway.DefaultCacheTTL.Duration() < 0 {
		errs = append(errs, errors.New("gateway.default_cache_ttl must be non-negative"))
	}

	for name, srv := range m.UpstreamServers {
		if !IsValidIdentifier(name) {
			errs = append(errs, fmt.Errorf("upstream_servers.%q: invalid identifier (must match %s)", name, ValidIdentifier.String()))
		}
		if srv == nil {
			errs = append(errs, fmt.Errorf("upstream_servers.%s: definition is nil", name))
			continue
		}
		switch srv.Transport {
		case "stdio":
			if srv.Mode == "live" && len(srv.Command) == 0 {
				errs = append(errs, fmt.Errorf("upstream_servers.%s: stdio transport requires non-empty command", name))
			}
		case "http", "sse":
			if srv.Mode == "live" && strings.TrimSpace(srv.URL) == "" {
				errs = append(errs, fmt.Errorf("upstream_servers.%s: %s transport requires non-empty url", name, srv.Transport))
			}
		default:
			errs = append(errs, fmt.Errorf("upstream_servers.%s: unsupported transport %q (want stdio, http, or sse)", name, srv.Transport))
		}
		switch srv.Mode {
		case "live", "mock":
		default:
			errs = append(errs, fmt.Errorf("upstream_servers.%s: unsupported mode %q (want live or mock)", name, srv.Mode))
		}
		if srv.IdleTimeout.Duration() < 0 {
			errs = append(errs, fmt.Errorf("upstream_servers.%s: idle_timeout must be non-negative", name))
		}
		if srv.StartupTimeout.Duration() <= 0 {
			errs = append(errs, fmt.Errorf("upstream_servers.%s: startup_timeout must be positive", name))
		}
		if srv.MaxRestarts < 0 {
			errs = append(errs, fmt.Errorf("upstream_servers.%s: max_restarts must be non-negative", name))
		}
		if srv.CacheTTL.Duration() < 0 {
			errs = append(errs, fmt.Errorf("upstream_servers.%s: cache_ttl must be non-negative", name))
		}
		switch strings.ToLower(strings.TrimSpace(srv.Policy)) {
		case "", "allow", "deny", "dry_run_only":
		default:
			errs = append(errs, fmt.Errorf("upstream_servers.%s: unsupported policy %q (want allow, deny, or dry_run_only)", name, srv.Policy))
		}
		if srv.Auth != nil {
			switch srv.Auth.Type {
			case "", "none", "bearer", "oauth2":
			default:
				errs = append(errs, fmt.Errorf("upstream_servers.%s: unsupported auth.type %q", name, srv.Auth.Type))
			}
		}
	}

	switch strings.ToLower(strings.TrimSpace(m.Policy.DefaultAction)) {
	case "", "allow", "deny", "dry_run_only":
	default:
		errs = append(errs, fmt.Errorf("policy.default_action %q must be allow, deny, or dry_run_only", m.Policy.DefaultAction))
	}

	for i, pat := range m.Policy.RedactPatterns {
		if _, err := regexp.Compile(pat); err != nil {
			errs = append(errs, fmt.Errorf("policy.redact_patterns[%d] %q: %w", i, pat, err))
		}
	}

	return errors.Join(errs...)
}
