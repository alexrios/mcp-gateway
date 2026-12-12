# mcpgw — Code-Mode MCP Gateway (`v5.0.0`)

`mcpgw` is a standalone Go binary (`v5.0.0`; manifest schema `v5.0`) that sits between [Model Context Protocol (MCP)](https://modelcontextprotocol.io/) clients (Claude Code, Codex CLI, Cursor) and any number of upstream MCP servers. It replaces `O(N)` upstream tool schemas with an **O(1) 2-tool Code-Mode interface** (`search_tools` and `execute`): instead of loading every upstream tool definition into every LLM prompt, clients discover tools on demand and run short JavaScript programs that call, chain, and filter upstream tools inside a sandboxed VM.

## Architecture

Traditional ("Classic") MCP clients eagerly start every configured server at launch and inject every tool's full JSON Schema into every LLM turn (`O(N)` schemas × `T` turns). `mcpgw` replaces that model with five components:

1. **O(1) 2-Tool Surface (`search_tools` + `execute`):** Regardless of how many upstream servers or tools are configured, clients see only two MCP tools (~382 tokens / 1,525 B in `tools/list` at `bytes/4`).
2. **In-Memory Inverted BM25 Discovery:** `search_tools` runs Okapi BM25 lexical full-text ranking (keyword matching, not vector embeddings; English and PT-BR diacritic-insensitive) over an inverted postings index of lazily fetched upstream tool names, descriptions, schema fields, and optional resources, returning compact TypeScript call stubs alongside JSON Schemas.
3. **Sandboxed JavaScript Runtime ([`goja`](https://github.com/dop251/goja)):** `execute` runs agent-written JavaScript inside a fresh single-use pure-Go VM (fed by a lazy bare virgin VM reservoir with Clock-LRU bytecode caching, selective lazy globals, and Copy-on-Write cache views) with pooled wall-clock timeout interruption, captured `console` output (stdout is reserved strictly for JSON-RPC 2.0 frames), and data-race-free concurrent upstream calls via `mcp.parallel([...])` with a synchronous warm-cache fast path and serialized JS VM access.
4. **Lazy Singleflight Pool and TTL Cache:** Upstream `stdio`, [Streamable HTTP](https://modelcontextprotocol.io/specification/2025-06-18/basic/transports#streamable-http) (`http`), and Server-Sent Events (`sse`) sessions start lazily on first use (`singleflight` deduplicates concurrent starts and identical read calls) and are reaped after `idle_timeout`. Read-only tool calls use an in-memory time-to-live (TTL) cache; successful mutating calls invalidate that server's cached entries while preserving sibling servers and blobs.
5. **Context Firewall and Shared Local Daemon:** Large `execute` return values (`> max_output_bytes`, default 16 KB) and binary/embedded tool outputs spill automatically to a SHA-256 content-addressed blob store (`~/.mcp_gateway/blobs/<sha256>.<ext>`) verified on read. Multiple local clients share one background Unix Domain Socket (UDS) daemon through `mcpgw connect`.

```text
Claude Code / Codex CLI / Cursor
        │  stdio (JSON-RPC 2.0)
        ▼
  mcpgw connect  ──(auto-start UDS bridge)──▶  mcpgw serve --transport uds
                                                  ├── BM25 Tool/Resource Index
                                                  ├── Policy Engine + Secret Redactor
                                                  ├── goja JS Sandbox (mcp.call / mcp.parallel)
                                                  ├── TTL + Singleflight Cache (per-server invalidation)
                                                  ├── SHA-256 Blob Store (Context Firewall)
                                                  └── Lazy Upstream Pool (stdio / http / sse)
```

### Tradeoffs and Non-Goals

- **Client-side approval opacity:** Clients see only `search_tools` and `execute` (annotated `destructiveHint: true`), so client UIs cannot prompt or auto-approve individual upstream tools without relying on `mcpgw`'s policy layer.
- **Discovery round-trip and JS generation:** Cold sessions spend one `search_tools` turn before `execute`, and weaker models can emit invalid JavaScript.
- **MCP protocol subset:** Proxies `tools/*` and `resources/*` only (no `prompts/*`, `sampling/*`, or `roots/*`).
- **Local single-user scope:** Designed as a single-user local gateway, not a multi-tenant networked proxy.

## Prerequisites, Build and Quick Start

### Prerequisites and Platform Support

- **Go 1.27+** (per [go.mod](go.mod)) to build from source; `make` is optional.
- **POSIX OS (Linux or macOS):** Required for UDS sockets, POSIX `flock` lockfiles, and detached background daemon sessions (`Setsid`).

### Build and Install

```bash
make build                                            # builds static binary (CGO_ENABLED=0, stripped) -> ./bin/mcpgw
mkdir -p ~/.local/bin                                 # ensure target dir exists and is on PATH
install -m 0755 ./bin/mcpgw ~/.local/bin/mcpgw
make test-race                                        # go test -race -count=1 ./...
make lint                                             # go vet ./...
```

`make build`, `mise run build`, `make install`, and `mise run install` all build static stripped binaries with `CGO_ENABLED=0`, `-trimpath`, and `-ldflags="-s -w"` (`install` targets write into `GOBIN` / `GOPATH/bin`).

### Quick Start

By default, manifest-backed subcommands read and write `~/.mcp_gateway/gateway_manifest.yaml` (`stats` reads `~/.mcp_gateway/telemetry.jsonl`). If you omit `--manifest` and that default file does not exist, `serve`, `doctor`, and `bench` fall back to the built-in mock manifest (pass `--manifest mock` on `serve`, `doctor`, `bench`, or `connect` to select mock mode explicitly).

1. **Create a manifest** from existing client configs (`~/.claude.json`, `~/.codex/config.toml`, `~/.cursor/mcp.json`, `./.mcp.json`), or author `~/.mcp_gateway/gateway_manifest.yaml` from scratch using [Manifest and Policy Reference](#manifest-and-policy-reference-v50):

```bash
mcpgw init --from claude,codex --no-probe
```

`--no-probe` skips connecting to upstreams during `init`. Manifest schema `v5.0` never stores a static tool list; upstream tools are always discovered lazily at runtime on the first `search_tools` or `execute` call.

2. **Export environment variables** referenced in the manifest. `mcpgw init` replaces every non-empty literal `env` value with `${KEY}` and secret-like HTTP headers with `${SERVER_HEADER}` or `Bearer ${SERVER_TOKEN}`. Because `mcpgw connect` auto-spawns the background daemon inheriting the launching client's environment, make sure required variables are exported in the shell or GUI environment that launches your MCP client (or store them via `secret://opq/<key>`, or start `mcpgw serve --transport uds` manually from a shell where those variables are exported).

3. **Validate the manifest and run the 5-step self-test:**

```bash
mcpgw doctor --manifest ~/.mcp_gateway/gateway_manifest.yaml --self-test
```

`--self-test` runs 5 in-memory JSON-RPC checks against the built-in mock manifest (`initialize`, `tools/list`, `search_tools`, `execute` parallel + cache hit, and `execute` mutation + per-server invalidation). Add `--live` to ping the live upstreams in your manifest. Unset `${VAR}` placeholders emit `[WARN]` without failing `doctor`'s exit code.

4. **Register `mcpgw` in your MCP client(s):**

```bash
# Safe first step: add alongside existing servers (creates a timestamped .bak backup)
mcpgw install --client claude --mode alongside

# Once verified, optionally replace direct upstream entries:
mcpgw install --client claude,codex,cursor --mode replace
```

`mcpgw install` defaults to `--client claude,codex,cursor`, `--mode alongside`, `--shared-daemon` (pass `--no-shared-daemon` for standalone `stdio` per client), and `--server-name personal-hybrid-gateway`. To roll back a config change, restore the timestamped backup printed by `install`:

```bash
cp ~/.claude.json.<UTC-timestamp>.bak ~/.claude.json
```

## MCP Tool Contract (`search_tools` and `execute`)

### `search_tools`

Discovers upstream tools and (optionally) resources using BM25 keyword ranking.

- **Arguments:** `query` (required; use `"*"` to browse), `server` (optional server filter), `limit` (default `10`, max `50`), `include_resources` (default `false`).
- **Response:** `{ query, server?, tools[], resources?, warnings?, index_stats, wall_ms }`. Each tool hit includes a compact TypeScript stub (for example `github.list_issues({repo: string, state?: string}) // [read-only] ...`) and the tool's full `input_schema`. Unreachable upstreams add entries to `warnings[]` without failing discovery.

### `execute`

Runs a JavaScript program in a fresh single-use `goja` VM under `"use strict"` (zero-IIFE direct evaluation for pure bare expressions and single `return` statements, synchronous IIFE by default, or `async` IIFE when `await` is used; bare expressions return their value directly).

- **Arguments:** `code` (required), `dry_run` (optional boolean), `timeout_ms` (optional integer, defaults to `gateway.sandbox_timeout` = `30s`, capped at `300000` ms / 5 min).
- **Response:** `{ result, logs?, offloaded?, dry_run?, dry_run_calls?, upstream_rpcs, cache_hits, blob_offloads, invalidated_servers?, wall_ms }`.

Available sandbox globals (no Node/Web APIs such as `fetch`, `fs`, or `setTimeout`):

```js
// Synchronous tool call on a server namespace (valid JS identifiers only)
const issues = mcp.github.list_issues({ repo: "core-platform" });

// Dynamic dispatch (required for tool names with hyphens or computed names)
const out = mcp.call("my_server", "list-items", { limit: 20 });

// Concurrent Go-side execution (default concurrency 8, max 16; fail-fast on error)
const [a, b] = mcp.parallel(
  [
    { call: "github.list_issues", args: { repo: "core-platform" } },
    { server: "linear", tool: "list_tasks", args: { team: "platform" } }
  ],
  { concurrency: 8 }
);

// Upstream MCP resources (returns text string, or blob ref map for binary MIME types)
const doc = resources.read("sre_kb", "runbook://oncall");

// SHA-256-verified blob reads (relative <sha256>.<ext> path from blobs_dir)
const raw = blobs.read("a1b2...f0.txt");
const parsed = blobs.readJSON("c3d4...99.json");

// Isolated log capture (console.log / warn / error only; capped at 200 lines)
console.log("matched:", issues.length);
return { count: issues.length, sample: a[0] };
```

- **Concurrency note:** `mcp.<server>.<tool>()` and `mcp.call()` block synchronously on the single `goja` thread. Wrapping them in `Promise.all([...])` runs them **sequentially**; use `mcp.parallel([...])` for concurrent upstream calls.
- **`dry_run: true` behavior:** Read-only tools execute normally (live or cached). Mutating tools perform zero upstream RPCs, record an entry in `dry_run_calls[]`, and return `{ dry_run: true, server, tool, args }`. Scripts that read real return fields from a mutating call (for example `ticket.id`) will see `undefined` or throw before reaching subsequent mutations.
- **Context Firewall (two distinct mechanisms):**
  1. *In-sandbox JS filtering:* Your script filters or aggregates large upstream responses inside `goja` and returns only the small JSON summary.
  2. *Automatic blob offloading:* If the final JSON returned by `execute` exceeds `max_output_bytes` (default `16384` bytes), `mcpgw` writes it to `~/.mcp_gateway/blobs/<sha256>.<ext>` and returns `{ offloaded: true, blob_path, sha256, size_bytes, preview, hint }` with a UTF-8-safe 2,048-byte `preview`. Upstream image, audio, and all `EmbeddedResource` payloads (including text) always offload to `<sha256>.<ext>` (`{ blob_path, mime_type, sha256, size_bytes, uri? }`). Payloads exceeding `max_blob_bytes` (default 10 MiB) return an error rather than truncating. Clients can also read offloaded blobs over MCP `resources/read` via the `blob://{+path}` URI template.

## CLI Reference and Daemon Operations

Global flags on all commands: `-v`/`--verbose` (debug logs to stderr), `--version`. On `serve`, `doctor`, `bench`, and `connect`, passing `--manifest mock` loads the built-in mock manifest.

| Command | Purpose and Key Flags |
| :--- | :--- |
| `mcpgw init` | Scan local MCP configs (`--from claude,codex,cursor,project`), rewrite env/secret headers to placeholders, optionally probe upstreams (`--no-probe`, `--timeout 10s`), and write a manifest (`-o`/`--out`, default `~/.mcp_gateway/gateway_manifest.yaml`). |
| `mcpgw sync` | Merge newly discovered `upstream_servers` into an existing manifest without overwriting manual overrides or removing orphaned servers (`-m`/`--manifest`, `--from`, `--no-probe`, `--timeout 10s`, `--dry-run`). Does not write tools into the manifest. |
| `mcpgw install` | Atomically register `mcpgw` in `~/.claude.json`, `~/.codex/config.toml`, and `~/.cursor/mcp.json` with timestamped `.bak` backups (`--client claude,codex,cursor`, `--mode alongside\|replace`, `--shared-daemon` / `--no-shared-daemon`, `-m`/`--manifest`, `--socket`, `--binary`, `--server-name personal-hybrid-gateway`, `--dry-run`). |
| `mcpgw connect` | Bridge `stdio <-> UDS` and auto-start the shared daemon if unreachable (`-m`/`--manifest`, `--socket ~/.mcp_gateway/daemon.sock`, `--no-auto-start`, `--log ~/.mcp_gateway/daemon.log`, `--start-timeout 10s`, `--watch`, `--read-only`). |
| `mcpgw serve` | Run the gateway directly over `stdio`, `uds`, or `http` (`-m`/`--manifest`, `-t`/`--transport stdio\|http\|uds`, `--listen 127.0.0.1:7337`, `--socket`, `--bearer-token` / `MCPGW_BEARER_TOKEN`, `--watch`, `--read-only`). |
| `mcpgw doctor` | Validate manifest and env placeholders (`-m`/`--manifest`), run the 5-step mock self-test (`--self-test`), ping live upstreams (`--live`, `--timeout 10s`), or emit JSON (`--json`). |
| `mcpgw bench` | Run local schema, startup, cache, JS filtering, and `mcp.parallel` benchmarks (`-m`/`--manifest`, `--json <path\|->`, `--skip-live`, `--timeout 10s`, `--warm-iterations 10`, `--cold-iterations 3`). |
| `mcpgw stats` | Aggregate JSON Lines (JSONL) telemetry: call counts, upstream RPCs, `ResponseCache` hit counts (not hit rate), blob offloads, estimated token savings, and P50/P95/Avg latencies (`--path` / `--db ~/.mcp_gateway/telemetry.jsonl`, `--since 24h\|7d\|all`, `--json`). |

### HTTP Daemon and Shared UDS Lifecycle

- **HTTP endpoints (`mcpgw serve --transport http`):** Serves Streamable HTTP MCP on `/mcp`, JSON metrics on `/metrics`, and unauthenticated JSON health on `GET /healthz` (returning minimal `{"status":"ok"}`). Set `--bearer-token` or `MCPGW_BEARER_TOKEN` to require constant-time `Authorization: Bearer <token>` on `/mcp` and `/metrics`; non-loopback `--listen` addresses fail closed without a bearer token. Passing `--socket` alongside `--transport http` runs both HTTP and UDS listeners simultaneously.
- **Hot reload (`--watch`):** Watches the manifest directory via `fsnotify` (200 ms debounce) and reloads policy, redactor, and server changes without dropping unchanged upstream sessions, re-classifying cached tools from their original annotations and updated overrides. Invalid edits are logged and ignored.
- **Daemon files and manual stop:** There is no `mcpgw daemon` subcommand. The UDS daemon listens on both `~/.mcp_gateway/daemon.sock` (`0600`) and a companion read-only socket `~/.mcp_gateway/daemon.ro.sock` (`0600`, used by `mcpgw connect --read-only`), writes `~/.mcp_gateway/daemon.pid` (`0600`), holds `daemon.lock` (`LOCK_EX|LOCK_NB`), and logs stderr to `~/.mcp_gateway/daemon.log` when auto-started via `connect` (`daemon.spawn.lock` serializes concurrent auto-starts). Stop the shared daemon cleanly with:

```bash
kill "$(cat ~/.mcp_gateway/daemon.pid)"
```

## Manifest and Policy Reference (`v5.0`)

Server names under `upstream_servers` must match `^[A-Za-z_][A-Za-z0-9_]*$` so they are valid JavaScript identifiers under `mcp.<server>`.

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
  max_cache_entries: 1000
  max_blob_dir_bytes: 268435456   # 256 MiB (oldest-first pruning)
  max_telemetry_bytes: 52428800   # 50 MiB (rotates to .1)

upstream_servers:
  blender:                      # example stdio server (replace with your own MCP server)
    transport: stdio            # stdio | http (Streamable HTTP) | sse
    mode: live                  # live | mock
    command: uvx
    args: ["blender-mcp"]
    env:
      BLENDER_HOST: "${BLENDER_HOST}"
    idle_timeout: 5m0s          # idle reaper scans every 30s (stdio, http, sse)
    startup_timeout: 15s
    max_restarts: 3             # set 0 to disable crash restarts
    cache_ttl: 5m0s             # overrides default_cache_ttl; set 0s to disable cache
    policy: allow               # allow | deny | dry_run_only
    read_only_tools: ["get_scene_info"]
    mutating_tools: []          # highest-priority override forcing mutating classification
    deny_tools: ["execute_blender_code"]

  remote_api:                   # example Streamable HTTP server
    transport: http
    mode: live
    url: https://mcp.example.com/mcp
    headers:
      X-Workspace-ID: "${WORKSPACE_ID}"
    auth:                       # optional: type none | bearer | oauth2
      type: bearer              # bearer uses token / token_env (or legacy bearer_token_env)
      token: "secret://opq/remote_api_token"
      # For oauth2 client credentials: client_id, client_secret, token_url, scopes

policy:
  read_only: false              # global read-only toggle (also --read-only)
  default_action: allow         # allow | deny | dry_run_only
  redact_patterns: []           # extra regex patterns replaced with [REDACTED]
```

- **Policy precedence:** (1) `upstream_servers.<name>.deny_tools` always denies; (2) effective server policy (`upstream_servers.<name>.policy`, falling back to `policy.default_action`, then `allow`) — `deny` blocks all tools on that server; (3) read-only tools are allowed; (4) mutating tools are blocked unless `dry_run: true` when global `read_only` (`--read-only` or `policy.read_only: true`) or `dry_run_only` applies.
- **Strict YAML key validation:** Unknown keys at the top level or under `gateway:`, `policy:`, `upstream_servers.<name>:`, and `auth:` fail manifest loading closed so typos cannot silently disable policy rules. Whitelisted v3.5 legacy keys (such as `virtual_tables`, `precompiled_views`, `dag_actions`, and `vfs_mount_dir`) remain ignored for backward compatibility.
- **Secret placeholders:** Runtime resolution supports `${ENV_VAR}` (fails fast if unset), `secret://opq/<key>` (runs `opq get <key>` via the external `opq` CLI with a 10 s timeout), and an internal `exec:<cmd>` provider that is disabled by default and has no CLI/manifest opt-in flag. During `init`/`sync` live probing, unset `${ENV_VAR}` expands to `""` and `secret://opq/` is not resolved.

## Security, Trust Boundaries and Known Limitations

- **Read-only classification and overrides:** Tool classification runs in five stages: (1) manifest `mutating_tools` (highest priority; forces mutating even over upstream `ReadOnlyHint` or `read_only_tools`), (2) manifest `read_only_tools`, (3) upstream MCP `ReadOnlyHint` (trusted implicitly) and `DestructiveHint`, (4) word-boundary name heuristics (`writePrefixes` and any mutating verb token reject read-only; `query_*` is no longer auto-classified as read-only; `status`, `doctor`, `info`, and `look` require an exact match or suffix such as `_status`, avoiding false positives like `query_db` or `status_reset`), and (5) default mutating (also used for unadvertised tools). Unannotated read tools like `sql_select` still default to mutating unless listed in `read_only_tools`. Manifest `--watch` hot-reload re-classifies all indexed tools from their original annotations and updated overrides.
- **Secret placeholder scrubbing and redactor scope:** `mcpgw init` rewrites *all* non-empty literal `env` entries (including non-secret config like `LOG_LEVEL`) to `${KEY}`, so unset non-secret variables will fail at runtime unless exported. `mcpgw install` leaves `.bak` backups on disk containing original client configs. At runtime, the secret redactor (`[REDACTED]`) scrubs `console.*` logs, `search_tools` warnings, `telemetry.jsonl` error strings, forwarded upstream `stderr`, and client-facing MCP errors (`execute`, `search_tools`, and `resources/read`). Tool success return values are intentionally not redacted so scripts can inspect structured data; sensitive payloads offloaded to blobs are protected by `0600` file permissions inside `0700` directories.
- **Sandbox CPU and call-stack limits (no Go heap cap):** `goja` enforces wall-clock timeouts (`sandbox_timeout` / `timeout_ms` up to 300 s), a `256`-frame call-stack limit (`SetMaxCallStackSize(256)`), and fails fast on unresolved promises. Because the Go runtime does not enforce a per-goroutine OS heap cap, a runaway allocation inside one `execute` call can still OOM-kill the shared daemon for all connected clients.
- **Same-UID shared daemon trust boundary:** UDS socket permissions (`0600`) isolate other OS users, not other processes running under your UID. All clients connected to the shared daemon share one response cache, upstream credential pool, and blob store (`blobs.read` is not scoped per client). Per-session read-only isolation is enforced via the companion `daemon.ro.sock` (`0600`) socket: `mcpgw connect --read-only` dials `daemon.ro.sock` (auto-starting the daemon if needed) and blocks mutations for that session even when sharing a read-write daemon.
- **Filesystem permissions:** `blobs/`, `telemetry.jsonl`, manifests saved via `manifest.Save()`, `daemon.pid`, and UDS sockets are created with `0700` directories and `0600` files.
- **HTTP bind guard and authentication:** `mcpgw serve --transport http` defaults to loopback (`127.0.0.1:7337`) with no authentication unless `--bearer-token` / `MCPGW_BEARER_TOKEN` is set, and fails closed if `--listen` binds any non-loopback address without a bearer token. `GET /healthz` is unauthenticated and returns only `{"status":"ok"}`. Put TLS in front of any non-loopback HTTP deployment.
- **Per-server cache invalidation and staleness:** Mutating calls evict *all* cached entries for the mutated server. External writes performed outside `mcpgw` remain cached until `cache_ttl` expires (set `cache_ttl: 0s` on volatile servers), and mutations that time out or return `isError=true` after applying a side effect do not invalidate the cache.
- **Bounded resources, offline cooldown, and safe crash retries:** `ResponseCache` is capped at `max_cache_entries` (default `1000`, using bounded tail expiry sweeps and $O(1)$ CLOCK/Second-Chance LRU eviction at capacity), `blobs/` maintains a lazy in-memory oldest-first min-heap index pruning oldest blobs above `max_blob_dir_bytes` (default `256 MiB`), `telemetry.jsonl` writes via an async single-writer channel and rotates to `telemetry.jsonl.1` at `max_telemetry_bytes` (default `50 MiB`) with $O(1)$ incremental all-time `Summary()` reads and non-blocking windowed scans, and the upstream pool stores RPC history in a bounded `1000`-entry ring buffer (`daemon.log` itself is not rotated automatically). Upstream session crashes honor explicit `max_restarts: 0` (default `3`) and only auto-retry read-only calls; non-idempotent mutating calls evict the crashed session without replaying. Unreachable servers in unfiltered `search_tools` enter a `30s` negative-cache cooldown (bypassed by an explicit `server` filter, direct call, or `--watch` reload).

## Benchmarks

Current `mcpgw v5.0.0` exposes a strictly `O(1)` 2-tool surface of **1,525 B (~382 tokens)** in `mcpgw bench`'s `tools/list` payload and `EstimateTokenFootprint()` (`mcpgw doctor --self-test` measures **1,583 B / ~396 tokens** including serialized `tools/list` fields, at `bytes / 4`). See [docs/designs/performance-roofline-proof.md](./docs/designs/performance-roofline-proof.md) for the reproducible 53-benchmark suite (`make bench`), 10-run Mann-Whitney U before/after statistics, `mcpgw bench` comparison, and `pprof` roofline cycle-budget proof across all 9 runtime packages.

The historical live 5-server (81-tool) reference table below was collected locally against 3D modeling, video editing, CLI utility, and speech-to-text MCP servers prior to the tool-description compaction (when `tools/list` was 466 tokens):

| Metric | Provenance | Classic MCP | `mcpgw` Code-Mode | Comparison |
| :--- | :--- | :--- | :--- | :--- |
| Schema footprint (81 tools) | `[MEASURED - LIVE]` | 22,566 tok/turn | 466 tok/turn (2 tools) | 97.93% reduction (397,800 tok saved over 18 turns) |
| Projected 500-tool footprint | `[MODELED]` | 145,548 tok/turn | 466 tok/turn (`O(1)`) | 99.68% reduction (linear scaling from measured avg) |
| Cold gateway startup (5 live servers) | `[MEASURED - LIVE]` | 884.9 ms seq / 443.0 ms par | 0.33 ms (zero-spawn) | Defers upstream spawn (`42–772 ms`) to first call |
| Warm live RPC / cache hit | `[MEASURED - LIVE]` | 42–772 ms cold | 6.59 ms warm / 0.74 ms hit | Up to 322× faster (cold live call vs warm cache hit) |
| In-sandbox JS filtering (live tool) | `[MEASURED - LIVE]` | 142,456 B raw payload | 21 B JS-filtered summary | 99.99% reduction (JS filtering, not blob offload) |
| In-sandbox JS filtering (500-row logs) | `[MEASURED - MOCK]` | 153,483 B raw payload | 83 B JS-filtered (0.78 ms) | 99.95% reduction (synthetic mock payload) |
| Parallel wave (3 × 25 ms delay) | `[MEASURED - MOCK]` | 77.88 ms sequential | 25.86 ms (`mcp.parallel`) | 3.01× speedup (synthetic mock delay) |
| 18-operation end-to-end (E2E) session | `[MODELED]` | 49.21 s (18 turns) | 7.28 s (4 Code-Mode turns) | 85.21% faster (6.76×; 33.5% at equal 18 turns) |

Notes on methodology:

- Cold startup (`0.33 ms`) measures gateway initialization with zero upstreams spawned; individual upstream startup latency is deferred to the first tool call on that server.
- Both filtering rows measure agent-written JavaScript filtering inside `execute` rather than automatic `max_output_bytes` blob offloading.
- The modeled E2E session combines measured local startup, token counts, and execution timings with fixed model parameters: `25,000 tok/s` prefill throughput, `1.8 s/turn` base inference latency, 18 Classic turns vs 4 Code-Mode turns.

Run your own benchmark locally (add `--skip-live` for a hermetic mock-only run):

```bash
mcpgw bench --manifest ~/.mcp_gateway/gateway_manifest.yaml --json ~/.mcp_gateway/bench_results.json
```

## Subdirectories & System Boundaries

- **CLI Entrypoint (`cmd`)**: [./cmd/README.md](./cmd/README.md) - Kong-based `mcpgw` binary entrypoint (`serve`, `connect`, `init`, `sync`, `install`, `doctor`, `bench`, `stats`), stderr-only logging setup, signal handling, and `--watch` hot-reload wiring.
- **Core Gateway Packages (`internal`)**: [./internal/README.md](./internal/README.md) - Intermediate Blueprint rolling up all 12 internal packages (`bench`, `blobs`, `cache`, `daemon`, `discover`, `index`, `manifest`, `policy`, `sandbox`, `server`, `telemetry`, `upstream`).
- **Design Specifications (`docs/designs`)**: [./docs/designs/README.md](./docs/designs/README.md) - Index and EGM workflow guide (`/egm-brainstorm`, `/egm-draft`, `/egm-review`, `/egm-drift-report`) for technical design specifications.

## Global Invariants

- **O(1) Protocol Surface & Stdout Purity:** Client-facing MCP servers expose strictly two tools (`search_tools`, `execute`; ~382 tokens via shared `mcp.SchemaCache`, lock-free `tools/list` cache, and single-marshal tool handlers) regardless of upstream count. `slog` writes exclusively to `stderr` (initialized before CLI flag parsing), keeping `stdout` byte-pure for JSON-RPC 2.0 frames in `stdio` and `connect` modes.
- **Zero Eager Live Spawns:** Gateway initialization never spawns live upstream sessions (nor eager VM reservoir refill goroutines); upstream `stdio`/`http`/`sse` connections and tool discovery are deferred to first use via cancellation-isolated `singleflight`, with a 30s negative-cache cooldown isolating unreachable servers as warnings.
- **Strict Policy & Classification Precedence:** Tool read-only classification obeys `mutating_tools` > `read_only_tools` > MCP `ReadOnlyHint` > `DestructiveHint` > name-token heuristics > default mutating (consistently normalizing both `server__` and `server.` prefixes). Authorization obeys `deny_tools` > effective server/default policy > read-only pass > global/per-session read-only (`ForceReadOnly` / `daemon.ro.sock`) & `dry_run_only` enforcement, with CLI `--read-only` tracked separately from manifest `policy.read_only` across hot reloads.
- **No Unintended Secret Leakage or Mutation Replay:** Manifests never expand or persist raw secrets (`${ENV_VAR}` and `secret://opq/<key>` resolve only at runtime; `exec:` is disabled by default). All client-facing errors, `console.*` logs, `search_tools` warnings, telemetry errors, and forwarded upstream `stderr` pass through `policy.Redactor` (using a sound zero-false-negative prefilter and outermost `policy.RedactedError` fast-path skipping). Crashed upstream sessions auto-retry only read-only calls; mutating calls evict the dead session without replaying.
- **Sandboxed Execution & Context Firewall Integrity:** Every `execute` call runs in a fresh single-use `goja` VM (acquired from a lazily-activated bare virgin VM reservoir and discarded after one call for 100% prototype/global isolation, with a 256-frame call-stack cap, pooled wall-clock timeout cap of 300s via `vm.Interrupt`, selective lazy globals, and pure-Go race-free `mcp.parallel` capped at 16). Binary/embedded payloads and oversized JSON outputs spill to `0700`/`0600` SHA-256 blobs confined by `policy.SafeJoin` / `policy.SafeJoinCanonicalStat` (rejecting traversal and live/dangling symlinks) and verified by OOM-safe bounded SHA-256 reads.
- **Per-Server Cache Coherency & Bounded State:** `ResponseCache` coalesces concurrent read misses via cancellation-isolated `singleflight`, serves defensive deep copies (`EnsureLoaded`) or immutable shared references wrapped in Copy-on-Write `goja` views (`EnsureLoadedShared` / `PeekShared`), uses generation counters to reject stale writes across invalidations, and surgically invalidates only the mutated server on successful mutations. In-memory caches ($O(1)$ CLOCK/Second-Chance LRU), RPC history (1000 entries), blob storage (256 MiB oldest-first min-heap pruning), and telemetry logs (50 MiB `.1` rotation, 100k-event `:memory:` ring buffer) are all bounded.
- **Fail-Closed Network & Daemon Exclusivity:** Non-loopback HTTP binds fail closed without a bearer token (`ErrInsecureHTTPBind`, precomputed constant-time auth on `/mcp` and `/metrics`). Shared UDS daemons enforce single-instance exclusivity via `flock` (`daemon.lock`), serialize auto-start via cancellable progressive-backoff `daemon.spawn.lock`, and isolate read-only clients on the companion `daemon.ro.sock` socket.

## Global Side Effects

- **Local Filesystem (`~/.mcp_gateway/` & Client Configs):** Creates `0700` directories and `0600` files for manifests (`manifest.Save`), content-addressed blobs (`blobs/`, with lazy directory scanning and oldest-first eviction), async batched rotated telemetry (`telemetry.jsonl` / `.1`), and daemon runtime files (`daemon.sock`, `daemon.ro.sock`, `daemon.pid`, `daemon.lock`, `daemon.spawn.lock`, `daemon.log`). `mcpgw install` creates timestamped `.bak` backups and atomically rewrites `~/.claude.json`, `~/.codex/config.toml`, and `~/.cursor/mcp.json`.
- **Process & Subprocess Management:** Spawns lazy upstream `stdio` child processes (forwarding redacted `stderr` to `slog`), optional detached background daemon processes (`Setsid: true` via `connect`), external `opq get <key>` secret lookups (10s timeout), and temporary sandbox/mock instances during `doctor --self-test` and `bench`.
- **Network & IPC Listeners / Outbound Calls:** Binds local UDS sockets and optional TCP HTTP listeners (`/mcp`, `/metrics`, `/healthz`); initiates outbound HTTP/SSE MCP RPCs and OAuth2 client-credentials token requests to configured remote upstreams.
- **Background Goroutines, Timers & File Watchers:** Runs an idle-session reaper and bounded catalog fan-out workers in `upstream.Pool`, an async single-writer flush goroutine in file-backed `telemetry.Store`, a lazily-activated virgin VM reservoir refill goroutine, pooled timeout timers, and multi-miss `errgroup` workers in `sandbox.Gateway`, and a debounced `fsnotify` watcher when `--watch` is enabled.

## System Verification

- Run full unit tests: `go test -count=1 ./...` (or `make test`)
- Run race-detector test suite: `go test -race -count=1 ./...` (or `make test-race`)
- Run microbenchmark suite: `go test -run=^$ -bench=. -benchmem ./...` (or `make bench`)
- Run static analysis: `go vet ./...` (or `make lint`)
- Build static binary: `make build`
- Run end-to-end mock self-test: `./bin/mcpgw doctor --manifest mock --self-test`
