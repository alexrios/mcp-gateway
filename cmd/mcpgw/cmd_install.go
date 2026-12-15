package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/coreaiutils/mcp-gateway/internal/daemon"
	"github.com/coreaiutils/mcp-gateway/internal/discover"
)

// InstallCmd atomically registers mcpgw into local MCP client configurations with .bak backups.
type InstallCmd struct {
	Client       []string `default:"claude,codex,cursor" help:"Comma-separated target clients (claude, codex, cursor)."`
	Mode         string   `default:"alongside" enum:"alongside,replace" help:"Install alongside existing MCP servers or replace them."`
	SharedDaemon bool     `name:"shared-daemon" default:"true" negatable:"" help:"Use 'mcpgw connect' shared daemon shim instead of standalone stdio per client."`
	Manifest     string   `short:"m" default:"~/.mcp_gateway/gateway_manifest.yaml" help:"Manifest path written into client config."`
	Socket       string   `help:"Optional UDS socket override passed when --shared-daemon is enabled."`
	Binary       string   `help:"Path to mcpgw binary (defaults to current executable path)."`
	ServerName   string   `name:"server-name" default:"personal-hybrid-gateway" help:"MCP server entry key in client config."`
	DryRun       bool     `name:"dry-run" help:"Preview config changes without writing to disk."`
}

func (c *InstallCmd) Run(_ *AppContext) error {
	clients := splitCSV(c.Client)
	if len(clients) == 0 {
		return fmt.Errorf("at least one client must be specified")
	}

	manifestPath, err := daemon.ExpandPath(c.Manifest)
	if err != nil {
		return fmt.Errorf("expand manifest path: %w", err)
	}

	binPath := strings.TrimSpace(c.Binary)
	if binPath == "" {
		if exe, exeErr := os.Executable(); exeErr == nil {
			binPath = exe
		} else {
			binPath = "mcpgw"
		}
	}

	sockPath := strings.TrimSpace(c.Socket)
	if sockPath != "" {
		if expanded, expErr := daemon.ExpandPath(sockPath); expErr == nil {
			sockPath = expanded
		}
	}

	for _, client := range clients {
		rep, err := discover.InstallClient(discover.InstallOptions{
			Client:       client,
			Mode:         c.Mode,
			SharedDaemon: c.SharedDaemon,
			BinaryPath:   binPath,
			ManifestPath: manifestPath,
			SocketPath:   sockPath,
			ServerName:   c.ServerName,
			DryRun:       c.DryRun,
		})
		if err != nil {
			return err
		}

		action := "Installed"
		if c.DryRun {
			action = "Dry-run"
		}
		fmt.Printf("[%s] %s (%s)\n", action, rep.Client, rep.ConfigPath)
		fmt.Printf("  Entry   : %s -> %s %s\n", rep.ServerName, rep.Command, strings.Join(rep.Args, " "))
		fmt.Printf("  Mode    : %s (shared-daemon=%v)\n", rep.Mode, rep.SharedDaemon)
		if rep.BackupPath != "" {
			fmt.Printf("  Backup  : %s\n", rep.BackupPath)
		}
		if len(rep.PreservedServers) > 0 {
			fmt.Printf("  Kept    : %s\n", strings.Join(rep.PreservedServers, ", "))
		}
		if len(rep.ReplacedServers) > 0 {
			fmt.Printf("  Replaced: %s\n", strings.Join(rep.ReplacedServers, ", "))
		}
	}
	return nil
}
