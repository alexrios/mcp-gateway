# mcpgw — Code-Mode MCP Gateway (`v5.0.0`)

`mcpgw` is a single static Go binary (`CGO_ENABLED=0`) that collapses any number of upstream Model Context Protocol (MCP) servers behind an **O(1) 2-tool Code-Mode interface** (`search_tools` + `execute`), eliminating tool-schema prompt bloat, cold-start stalls, and oversized payload pollution in LLM context windows.

---

## First-Principles Architecture

Traditional MCP clients eagerly spawn every configured server on startup and inject every tool's full JSON Schema into every LLM turn (`O(N)` schemas × `T` turns). `mcpgw` replaces that model with five invariants:

1. **O(1) 2-Tool Surface (`search_tools` + `execute`):** Regardless of whether you connect 5 or 500 upstream tools, clients only ever see two MCP tools (~466 tokens total).
2. **Pure-Go BM25 Discovery:** `search_tools` queries an in-memory BM25 index over tool names, descriptions, and resources, returning compact TypeScript call stubs on demand without loading schemas upfront.
3. **Isolated JavaScript Sandbox (`goja`):** `execute` runs agent-written JS (supporting sync calls, `async`/`await`, `Promise.all`, loops, conditionals, and race-free `mcp.parallel([...])`) inside a fresh per-call VM with hard timeout interruption and isolated `console` capture (stdout is strictly reserved for JSON-RPC 2.0 frames).
4. **Lazy Singleflight Pool + TTL Cache with Surgical Invalidation:** Upstream `stdio` and Streamable HTTP servers are never spawned until first needed (`idle_timeout` reaps unused processes). Read-only calls hit an in-memory TTL + singleflight cache; mutating calls surgically invalidate *only* the mutated server's cache entries while preserving sibling caches and blobs.
5. **Context Firewall & Shared Local Daemon:** Oversized JSON outputs (`> max_output_bytes`, default 16 KB) and binary content (images, audio, embedded blobs) automatically spill to a content-addressed SHA-256 blob store (`~/.mcp_gateway/blobs`) with integrity verification on every read (`blobs.read` / `blobs.readJSON`). Multiple clients (Claude Code, Codex CLI, Cursor) share one warm Unix Domain Socket (UDS) daemon via `mcpgw connect`.

```
Claude Code / Codex CLI / Cursor
        │  stdio (JSON-RPC 2.0)
        ▼
  mcpgw connect  ──(auto-start UDS bridge)──▶  mcpgw serve --transport uds
                                                  ├── BM25 Tool/Resource Index
                                                  ├── Policy Engine + Secret Redactor
                                                  ├── goja JS Sandbox (async/await + mcp.parallel)
                                                  ├── TTL + Singleflight Cache (surgical invalidation)
                                                  ├── SHA-256 Blob Store (Context Firewall)
                                                  └── Lazy Upstream Pool (stdio / Streamable HTTP)
```

---

## Build & Install

```bash
make build                                            # builds static CGO_ENABLED=0 binary -> ./bin/mcpgw
install -m 0755 ./bin/mcpgw ~/.local/bin/mcpgw        # install to PATH
make test-race                                        # go test -race -count=1 ./...
make lint                                             # go vet ./...
```

---

## CLI Commands

| Command | Purpose |
| :--- | :--- |
| `mcpgw init` | Discover local MCP configs (`--from claude,codex,cursor,project`), sanitize secrets to `${ENV_VAR}`, optionally probe tools, and write a v5.0 manifest (`--out ~/.mcp_gateway/manifest.yaml`). |
| `mcpgw sync` | Non-destructively merge newly added upstream servers/tools into an existing manifest without overwriting manual overrides. |
| `mcpgw install` | Atomically register `mcpgw` into Claude Code (`~/.claude.json`), Codex CLI (`~/.codex/config.toml`), or Cursor configs with timestamped `.bak` backups (`--mode alongside\|replace`, `--shared-daemon`). |
| `mcpgw connect` | Lightweight `stdio <-> UDS` shim used by MCP clients; automatically spawns and locks the shared local daemon if not running. |
| `mcpgw serve` | Run the gateway directly over `stdio`, `uds`, or `http` (`--manifest`, `--read-only`, `--socket`, `--addr`). |
| `mcpgw doctor` | Validate manifest schema/env placeholders, run the 5-step Code-Mode MCP self-test (`--self-test`), and optionally ping live upstreams (`--live`). |
| `mcpgw bench` | Run empirical benchmarks (O(1) token footprint, startup latency, warm/cache timings, Context Firewall compression, `mcp.parallel` speedup). |
| `mcpgw stats` | Summarize accumulated JSONL telemetry (token savings, cache hit rate, blob offloads, P50/P95 latencies). |

### Quick Start

```bash
# 1. Generate a sanitized manifest from existing client configs
mcpgw init --from claude,codex --no-probe --out ~/.mcp_gateway/manifest.yaml

# 2. Validate manifest + run 5-step MCP self-test
mcpgw doctor --manifest ~/.mcp_gateway/manifest.yaml --self-test

# 3. Register shared-daemon gateway in Claude Code / Codex CLI (creates .bak backups)
mcpgw install --client claude --mode replace --shared-daemon --manifest ~/.mcp_gateway/manifest.yaml
```

---

## Manifest Format (`v5.0`)

```yaml
version: "5.0"
gateway:
  name: mcpgw
  blobs_dir: ~/.mcp_gateway/blobs
  telemetry_path: ~/.mcp_gateway/telemetry.jsonl
  daemon_socket: ~/.mcp_gateway/daemon.sock
  default_rpc_timeout: 15s
  sandbox_timeout: 30s
  max_output_bytes: 16384
  max_blob_bytes: 10485760
  default_cache_ttl: 5m0s

upstream_servers:
  blender:
    transport: stdio
    mode: live
    command: uvx
    args: ["blender-mcp"]
    idle_timeout: 5m0s
    startup_timeout: 15s
    max_restarts: 3
  stt:
    transport: http
    mode: live
    url: http://100.81.82.76:8092/mcp
    headers:
      Authorization: "Bearer ${STT_API_TOKEN}"

policy:
  default_action: allow
  # deny_servers: []
  # deny_tools: ["server.dangerous_tool"]
  # read_only_servers: ["prod_db"]
```

---

## Security, Policy & Context Firewall

- **Zero Raw Secrets on Disk:** `mcpgw init` replaces secret-like env/header values with `${VAR}` placeholders expanded only at runtime. Console logs and error surfaces pass through a secret redactor (`[REDACTED]`).
- **Policy Enforcement & Dry-Run:** Supports `--read-only` global mode, per-server `read_only` / `allow` / `deny` rules, and `execute({ dry_run: true })` which intercepts mutating tools with zero upstream RPCs while still running read-only tools.
- **Conservative Read-Only Classification:** Unadvertised or unannotated tools default to mutating so policy and dry-run guards protect them unless explicitly listed in `read_only_tools`.
- **Context Firewall & Tamper-Evident Blobs:** Any `execute` return payload exceeding `max_output_bytes` (default 16 KB) or binary tool output spills to `~/.mcp_gateway/blobs/<sha256>`. Reading a blob verifies its SHA-256 digest and rejects tampered files (`blobs.ErrDigestMismatch`).
- **Hard Sandbox Timeouts:** Runaway JS loops (`while (true) {}`) are forcibly interrupted via `vm.Interrupt` when `sandbox_timeout` expires, and unresolved promises fail fast with a clear error.
- **Local-Only Daemon Security:** UDS sockets use `0600` permissions inside user-owned `~/.mcp_gateway` with flock-serialized daemon startup.

---

## Verified Benchmarks

Measured locally on `mcpgw v5.0.0` against 5 live upstream MCP servers (`blender`, `kdenlive`, `kinocut`, `opq`, `stt`; 81 total tools in the benchmark manifest):

| Metric | Classic MCP | `mcpgw` Code-Mode | Improvement |
| :--- | ---: | ---: | ---: |
| **Schema footprint (81 tools)** | 22,566 tok/turn | **466 tok/turn** (2 tools) | **97.93% reduction** (397,800 tok saved / 18 turns) |
| **Projected 500-tool footprint** | 145,548 tok/turn | **466 tok/turn** (`O(1)`) | **99.68% reduction** |
| **Cold startup (5 live servers)** | 884.9 ms seq / 443.0 ms par | **0.33 ms** (zero-spawn) | **2,717×** vs seq / **1,360×** vs par |
| **Warm live RPC / cache hit** | 42–772 ms cold | **6.59 ms** warm / **0.74 ms** hit | Up to **322×** faster (`kdenlive`) |
| **Context Firewall (`kinocut`)** | 142,456 B raw payload | **21 B** filtered | **99.99% reduction** |
| **Context Firewall (153 KB logs)** | 153,483 B raw payload | **83 B** filtered (0.78 ms) | **99.95% reduction** (1,849×) |
| **Parallel wave (3 × 25 ms)** | 77.88 ms sequential | **25.86 ms** (`mcp.parallel`) | **3.01× speedup** |
| **Modeled 18-turn E2E session** | 49.21 s (18 turns) | **7.28 s** (4 Code-Mode turns) | **85.21% faster** (**6.76×**; 33.5% at equal turns) |

Run your own benchmark anytime (writing output outside the repo):

```bash
mcpgw bench --manifest ~/.mcp_gateway/manifest.yaml --out ~/.mcp_gateway/bench_results.json
```
