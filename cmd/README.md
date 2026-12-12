# cmd

## Overview
Executable CLI entrypoints for `mcp-gateway`. Groups the main `mcpgw` command-line binary that wires together the gateway runtime, local daemon, config discovery/installation, diagnostics, benchmarks, and telemetry reporting.

## Subdirectories & Boundaries
- `mcpgw`: [./mcpgw/README.md](./mcpgw/README.md) - Main `mcpgw` Kong CLI binary providing `serve`, `connect`, `init`, `sync`, `install`, `doctor`, `bench`, and `stats` subcommands.
