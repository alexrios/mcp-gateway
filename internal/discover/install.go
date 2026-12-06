package discover

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

const (
	// InstallModeAlongside registers mcpgw alongside existing MCP servers.
	InstallModeAlongside = "alongside"
	// InstallModeReplace replaces direct upstream MCP servers with mcpgw.
	InstallModeReplace = "replace"
)

// InstallOptions configures atomic registration of mcpgw in a local MCP client config.
type InstallOptions struct {
	Client       string // "claude" | "codex" | "cursor"
	Mode         string // "alongside" (default) | "replace"
	SharedDaemon bool   // true -> `mcpgw connect --manifest ...`, false -> `mcpgw serve --manifest ... --transport stdio`
	BinaryPath   string // defaults to "mcpgw"
	ManifestPath string // defaults to "~/.mcp_gateway/gateway_manifest.yaml"
	SocketPath   string // optional --socket override when SharedDaemon is true
	ServerName   string // defaults to "personal-hybrid-gateway"
	HomeDir      string // defaults to os.UserHomeDir(); injectable for tests
	ConfigPath   string // optional explicit target config file path override
	DryRun       bool   // if true, computes InstallReport without modifying disk
}

// InstallReport summarizes what InstallClient updated and verified on disk.
type InstallReport struct {
	Client           string
	ConfigPath       string
	BackupPath       string
	ServerName       string
	Mode             string
	SharedDaemon     bool
	Command          string
	Args             []string
	PreservedServers []string
	ReplacedServers  []string
	CreatedNewFile   bool
}

// InstallClient atomically registers mcpgw into the target MCP client config
// ("claude", "codex", or "cursor"), creating a timestamped .bak backup of any
// existing file and validating the resulting JSON/TOML round-trips cleanly.
func InstallClient(opts InstallOptions) (InstallReport, error) {
	client := strings.ToLower(strings.TrimSpace(opts.Client))
	switch client {
	case "claude", "codex", "cursor":
	default:
		return InstallReport{}, fmt.Errorf("install: unsupported client %q (want claude, codex, or cursor)", opts.Client)
	}

	mode := strings.ToLower(strings.TrimSpace(opts.Mode))
	if mode == "" {
		mode = InstallModeAlongside
	}
	switch mode {
	case InstallModeAlongside, InstallModeReplace:
	default:
		return InstallReport{}, fmt.Errorf("install: unsupported mode %q (want alongside or replace)", opts.Mode)
	}

	home := opts.HomeDir
	if home == "" {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return InstallReport{}, fmt.Errorf("install: resolve home dir: %w", err)
		}
	}

	configPath := opts.ConfigPath
	if configPath == "" {
		switch client {
		case "claude":
			configPath = filepath.Join(home, ".claude.json")
		case "codex":
			configPath = filepath.Join(home, ".codex", "config.toml")
		case "cursor":
			configPath = filepath.Join(home, ".cursor", "mcp.json")
		}
	}

	binPath := strings.TrimSpace(opts.BinaryPath)
	if binPath == "" {
		binPath = "mcpgw"
	}

	manifestPath := strings.TrimSpace(opts.ManifestPath)
	if manifestPath == "" {
		manifestPath = filepath.Join(home, ".mcp_gateway", "gateway_manifest.yaml")
	}

	serverName := strings.TrimSpace(opts.ServerName)
	if serverName == "" {
		serverName = DefaultGatewayServerName
	}

	var args []string
	if opts.SharedDaemon {
		args = []string{"connect", "--manifest", manifestPath}
		if sock := strings.TrimSpace(opts.SocketPath); sock != "" {
			args = append(args, "--socket", sock)
		}
	} else {
		args = []string{"serve", "--manifest", manifestPath, "--transport", "stdio"}
	}

	report := InstallReport{
		Client:       client,
		ConfigPath:   configPath,
		ServerName:   serverName,
		Mode:         mode,
		SharedDaemon: opts.SharedDaemon,
		Command:      binPath,
		Args:         args,
	}

	existingBytes, err := os.ReadFile(configPath)
	var fileMode os.FileMode = 0o600
	fileExists := true
	if errors.Is(err, os.ErrNotExist) {
		fileExists = false
		report.CreatedNewFile = true
	} else if err != nil {
		return InstallReport{}, fmt.Errorf("install: read %q: %w", configPath, err)
	} else if info, serr := os.Stat(configPath); serr == nil {
		fileMode = info.Mode().Perm()
	}

	var (
		newBytes []byte
		isTOML   = client == "codex"
	)

	if isTOML {
		newBytes, err = buildUpdatedTOML(existingBytes, fileExists, serverName, mode, binPath, args, &report)
	} else {
		newBytes, err = buildUpdatedJSON(existingBytes, fileExists, serverName, mode, binPath, args, &report)
	}
	if err != nil {
		return InstallReport{}, fmt.Errorf("install %s (%s): %w", client, configPath, err)
	}

	// Validate serialized bytes parse cleanly before touching disk.
	if err := validateConfigBytes(newBytes, isTOML, serverName); err != nil {
		return InstallReport{}, fmt.Errorf("install: pre-write validation failed: %w", err)
	}

	if opts.DryRun {
		return report, nil
	}

	// Always write a timestamped .bak backup before editing an existing file.
	if fileExists {
		backupPath, err := writeBackupFile(configPath, existingBytes, fileMode)
		if err != nil {
			return InstallReport{}, fmt.Errorf("install: write backup for %q: %w", configPath, err)
		}
		report.BackupPath = backupPath
	}

	// Atomically write temp file + rename.
	if err := writeFileAtomic(configPath, newBytes, fileMode); err != nil {
		return InstallReport{}, fmt.Errorf("install: atomic write %q: %w", configPath, err)
	}

	// Re-read committed file and validate clean round-trip parsing.
	written, err := os.ReadFile(configPath)
	if err != nil {
		return InstallReport{}, fmt.Errorf("install: verify read %q: %w", configPath, err)
	}
	if err := validateConfigBytes(written, isTOML, serverName); err != nil {
		return InstallReport{}, fmt.Errorf("install: post-write validation failed: %w", err)
	}

	return report, nil
}

func buildUpdatedJSON(
	existing []byte,
	exists bool,
	serverName, mode, command string,
	args []string,
	report *InstallReport,
) ([]byte, error) {
	doc := make(map[string]any)
	if exists && len(strings.TrimSpace(string(existing))) > 0 {
		if err := json.Unmarshal(existing, &doc); err != nil {
			return nil, fmt.Errorf("parse existing json: %w", err)
		}
	}

	existingServers := make(map[string]any)
	if raw, ok := doc["mcpServers"]; ok && raw != nil {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("existing mcpServers is not a JSON object")
		}
		existingServers = m
	}

	otherNames := make([]string, 0, len(existingServers))
	for k := range existingServers {
		if k != serverName {
			otherNames = append(otherNames, k)
		}
	}
	sort.Strings(otherNames)

	nextServers := make(map[string]any)
	if mode == InstallModeAlongside {
		for k, v := range existingServers {
			nextServers[k] = v
		}
		report.PreservedServers = otherNames
	} else {
		report.ReplacedServers = otherNames
	}

	nextServers[serverName] = map[string]any{
		"command": command,
		"args":    args,
	}
	doc["mcpServers"] = nextServers

	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	out = append(out, '\n')
	return out, nil
}

func buildUpdatedTOML(
	existing []byte,
	exists bool,
	serverName, mode, command string,
	args []string,
	report *InstallReport,
) ([]byte, error) {
	doc := make(map[string]any)
	if exists && len(strings.TrimSpace(string(existing))) > 0 {
		if err := toml.Unmarshal(existing, &doc); err != nil {
			return nil, fmt.Errorf("parse existing toml: %w", err)
		}
	}

	existingServers := make(map[string]any)
	if raw, ok := doc["mcp_servers"]; ok && raw != nil {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("existing mcp_servers is not a TOML table")
		}
		existingServers = m
	}

	otherNames := make([]string, 0, len(existingServers))
	for k := range existingServers {
		if k != serverName {
			otherNames = append(otherNames, k)
		}
	}
	sort.Strings(otherNames)

	nextServers := make(map[string]any)
	if mode == InstallModeAlongside {
		for k, v := range existingServers {
			nextServers[k] = v
		}
		report.PreservedServers = otherNames
	} else {
		report.ReplacedServers = otherNames
	}

	nextServers[serverName] = map[string]any{
		"command": command,
		"args":    args,
	}
	doc["mcp_servers"] = nextServers

	out, err := toml.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("marshal toml: %w", err)
	}
	return out, nil
}

func validateConfigBytes(data []byte, isTOML bool, serverName string) error {
	var parsed map[string]any
	if isTOML {
		if err := toml.Unmarshal(data, &parsed); err != nil {
			return fmt.Errorf("toml round-trip parse: %w", err)
		}
		servers, ok := parsed["mcp_servers"].(map[string]any)
		if !ok {
			return errors.New("toml round-trip missing mcp_servers table")
		}
		if _, ok := servers[serverName]; !ok {
			return fmt.Errorf("toml round-trip missing server %q", serverName)
		}
		return nil
	}

	if err := json.Unmarshal(data, &parsed); err != nil {
		return fmt.Errorf("json round-trip parse: %w", err)
	}
	servers, ok := parsed["mcpServers"].(map[string]any)
	if !ok {
		return errors.New("json round-trip missing mcpServers object")
	}
	if _, ok := servers[serverName]; !ok {
		return fmt.Errorf("json round-trip missing server %q", serverName)
	}
	return nil
}

func writeBackupFile(configPath string, content []byte, perm os.FileMode) (string, error) {
	stamp := time.Now().UTC().Format("20060102T150405.000Z")
	backupPath := fmt.Sprintf("%s.%s.bak", configPath, stamp)
	if err := writeFileAtomic(backupPath, content, perm); err != nil {
		return "", err
	}
	return backupPath, nil
}

func writeFileAtomic(path string, content []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".mcpgw-config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(content); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp: %w", err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename temp to %q: %w", path, err)
	}
	cleanup = false
	return nil
}
