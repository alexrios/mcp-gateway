package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/sync/singleflight"
)

const (
	// maxRPCHistory bounds the in-memory RPC ring buffer so long-lived daemons never leak RAM.
	maxRPCHistory = 1000
)

var (
	// ErrUnknownServer is returned when an RPC targets an upstream server not present in the pool config.
	ErrUnknownServer = errors.New("upstream: unknown server")

	// ErrPoolClosed is returned when an operation is attempted on a closed Pool.
	ErrPoolClosed = errors.New("upstream: pool is closed")
)

// TransportFactory allows callers and tests to supply a custom mcp.Transport (such as
// mcp.NewInMemoryTransports) instead of spawning a subprocess or dialing HTTP/SSE.
type TransportFactory func(ctx context.Context, server string, cfg manifest.UpstreamServer) (mcp.Transport, error)

// PoolOption configures a Pool created by NewPool.
type PoolOption func(*Pool)

// WithSecretResolver configures the SecretResolver used to expand env vars and auth headers.
func WithSecretResolver(r SecretResolver) PoolOption {
	return func(p *Pool) {
		if r != nil {
			p.resolver = r
		}
	}
}

// WithLogger sets the structured logger for pool diagnostics and child stderr forwarding.
func WithLogger(l *slog.Logger) PoolOption {
	return func(p *Pool) {
		if l != nil {
			p.logger = l
		}
	}
}

// WithMockBackend injects a custom MockBackend (useful for setting tamper/delay/error hooks).
func WithMockBackend(m *MockBackend) PoolOption {
	return func(p *Pool) {
		if m != nil {
			p.mock = m
		}
	}
}

// WithRPCTimeout sets the fallback per-RPC timeout applied when ctx has no deadline.
func WithRPCTimeout(d time.Duration) PoolOption {
	return func(p *Pool) {
		if d > 0 {
			p.rpcTimeout = d
		}
	}
}

// WithTransportFactory overrides live transport creation (ideal for hermetic in-memory tests).
func WithTransportFactory(fn TransportFactory) PoolOption {
	return func(p *Pool) {
		p.transportFactory = fn
	}
}

// WithOnResourceUpdated registers a callback invoked on upstream resources/updated notifications.
func WithOnResourceUpdated(fn func(server, uri string)) PoolOption {
	return func(p *Pool) {
		p.callbacks.OnResourceUpdated = fn
	}
}

// WithOnToolListChanged registers a callback invoked on upstream tools/list_changed notifications.
func WithOnToolListChanged(fn func(server string)) PoolOption {
	return func(p *Pool) {
		p.callbacks.OnToolListChanged = fn
	}
}

// WithReaperInterval sets the background idle-reaper scan cadence.
func WithReaperInterval(d time.Duration) PoolOption {
	return func(p *Pool) {
		if d > 0 {
			p.reaperInterval = d
		}
	}
}

// WithRedactor configures an optional secret redactor applied to forwarded upstream child stderr
// lines and pool diagnostic logs.
func WithRedactor(r StringRedactor) PoolOption {
	return func(p *Pool) {
		if r != nil {
			p.redactor = r
		}
	}
}

type redactorFunc func(string) string

func (f redactorFunc) RedactString(s string) string { return f(s) }

// ToolSchemaInfo summarizes a live upstream tool's declared JSON Schema input parameters.
type ToolSchemaInfo struct {
	Known      bool
	Properties map[string]struct{}
	Required   map[string]struct{}
}

// Pool manages persistent multiplexed upstream MCP sessions (live stdio/HTTP/SSE and deterministic mock)
// with lazy spawn, per-server singleflight connection establishment, bounded crash reconnect,
// and background idle-timeout reaping.
type Pool struct {
	mu          sync.RWMutex
	servers     map[string]manifest.UpstreamServer
	sessions    map[string]*Session
	toolSchemas map[string]map[string]ToolSchemaInfo
	closed      bool

	sfGroup  singleflight.Group
	schemaSF singleflight.Group

	rpcCount    atomic.Int64
	historyMu   sync.Mutex
	rpcHistory  []string
	historyHead int
	historyLen  int

	mock             *MockBackend
	resolver         SecretResolver
	redactor         StringRedactor
	logger           *slog.Logger
	rpcTimeout       time.Duration
	transportFactory TransportFactory
	callbacks        SessionCallbacks

	reaperInterval time.Duration
	stopReaper     chan struct{}
	reaperDone     chan struct{}
	closeOnce      sync.Once
}

// NewPool creates a Pool from server configurations without spawning any upstream processes.
// Upstreams are spawned lazily on first RPC via singleflight.
func NewPool(cfg map[string]manifest.UpstreamServer, opts ...PoolOption) *Pool {
	serversCopy := make(map[string]manifest.UpstreamServer, len(cfg))
	for k, v := range cfg {
		serversCopy[k] = cloneUpstreamConfig(v)
	}

	p := &Pool{
		servers:        serversCopy,
		sessions:       make(map[string]*Session),
		toolSchemas:    make(map[string]map[string]ToolSchemaInfo),
		mock:           NewMockBackend(),
		resolver:       defaultEnvResolver{},
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		rpcTimeout:     manifest.DefaultRPCTimeout,
		reaperInterval: 30 * time.Second,
		stopReaper:     make(chan struct{}),
		reaperDone:     make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}

	go p.idleReaperLoop()
	return p
}

// ServersFromManifest converts manifest.Manifest.UpstreamServers (pointer values) into the
// value map expected by NewPool and UpdateServers.
func ServersFromManifest(m *manifest.Manifest) map[string]manifest.UpstreamServer {
	if m == nil {
		return nil
	}
	out := make(map[string]manifest.UpstreamServer, len(m.UpstreamServers))
	for name, srv := range m.UpstreamServers {
		if srv != nil {
			out[name] = cloneUpstreamConfig(*srv)
		}
	}
	return out
}

// Mock returns the underlying deterministic MockBackend for test hooks.
func (p *Pool) Mock() *MockBackend {
	return p.mock
}

// RPCCount returns the cumulative number of upstream RPCs recorded by the pool.
func (p *Pool) RPCCount() int64 {
	return p.rpcCount.Load()
}

// SetRedactor atomically updates the secret redactor applied to upstream stderr forwarding and logs.
func (p *Pool) SetRedactor(r StringRedactor) {
	p.mu.Lock()
	p.redactor = r
	p.mu.Unlock()
}

func (p *Pool) redactString(s string) string {
	p.mu.RLock()
	r := p.redactor
	p.mu.RUnlock()
	if r == nil {
		return s
	}
	return r.RedactString(s)
}

// RPCHistory returns a chronological snapshot copy of up to maxRPCHistory (1000) recent RPC calls.
func (p *Pool) RPCHistory() []string {
	p.historyMu.Lock()
	defer p.historyMu.Unlock()
	if p.historyLen == 0 {
		return nil
	}
	cp := make([]string, p.historyLen)
	first := min(p.historyLen, maxRPCHistory-p.historyHead)
	copy(cp, p.rpcHistory[p.historyHead:p.historyHead+first])
	if first < p.historyLen {
		copy(cp[first:], p.rpcHistory[:p.historyLen-first])
	}
	return cp
}

// ActiveSessions returns the sorted names of currently live, connected upstream sessions.
func (p *Pool) ActiveSessions() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var names []string
	for name, sess := range p.sessions {
		if sess != nil && sess.Alive() {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// CallTool invokes a tool on server (mock or live), establishing a persistent session lazily
// via singleflight and reconnecting with bounded exponential backoff on session crash.
func (p *Pool) CallTool(ctx context.Context, server, rawToolName string, args map[string]any) (*mcp.CallToolResult, error) {
	return p.CallToolWithRetry(ctx, server, rawToolName, args, true)
}

// CallToolWithRetry invokes a tool on server (mock or live). When retryable is false (e.g. for
// non-idempotent mutating tools), a crashed session is evicted without retrying the call so
// mutations can never double-execute.
func (p *Pool) CallToolWithRetry(ctx context.Context, server, rawToolName string, args map[string]any, retryable bool) (*mcp.CallToolResult, error) {
	cfg, err := p.serverConfig(server)
	if err != nil {
		return nil, err
	}
	p.recordRPC(fmt.Sprintf("tools/call:%s:%s", server, rawToolName))

	if isMockMode(cfg) {
		return p.mock.CallTool(ctx, server, rawToolName, args)
	}

	callCtx, cancel := p.withDefaultTimeout(ctx)
	defer cancel()

	// Strip legacy v3.5 "<server>__" namespace prefix before calling live upstream servers.
	liveToolName := stripServerPrefix(server, rawToolName)

	var result *mcp.CallToolResult
	err = p.withSessionRetry(callCtx, server, cfg, retryable, func(sess *Session) error {
		var callErr error
		result, callErr = sess.CallTool(callCtx, liveToolName, args)
		return callErr
	})
	return result, err
}

// IsMockServer reports whether server is configured in deterministic mock mode.
func (p *Pool) IsMockServer(server string) bool {
	cfg, err := p.serverConfig(server)
	if err != nil {
		return false
	}
	return isMockMode(cfg)
}

// LookupToolSchema returns the cached JSON Schema parameter metadata for a live upstream tool,
// lazily fetching tools/list once per live server via singleflight. Mock servers return (zero, false).
func (p *Pool) LookupToolSchema(ctx context.Context, server, rawToolName string) (ToolSchemaInfo, bool) {
	cfg, err := p.serverConfig(server)
	if err != nil || isMockMode(cfg) {
		return ToolSchemaInfo{}, false
	}

	liveName := stripServerPrefix(server, rawToolName)

	p.mu.RLock()
	if byTool, ok := p.toolSchemas[server]; ok {
		info, found := lookupSchemaInMap(byTool, liveName, rawToolName)
		p.mu.RUnlock()
		return info, found
	}
	p.mu.RUnlock()

	// Populate cache via singleflight (at most one tools/list per live server).
	val, err, _ := p.schemaSF.Do(server, func() (any, error) {
		p.mu.RLock()
		if byTool, ok := p.toolSchemas[server]; ok {
			p.mu.RUnlock()
			return byTool, nil
		}
		p.mu.RUnlock()

		callCtx, cancel := p.withDefaultTimeout(ctx)
		defer cancel()

		var tools []*mcp.Tool
		listErr := p.withSessionRetry(callCtx, server, cfg, true, func(sess *Session) error {
			var err error
			tools, err = sess.ListTools(callCtx)
			return err
		})
		if listErr != nil {
			return nil, listErr
		}

		byTool := parseToolSchemas(tools)
		p.mu.Lock()
		if !p.closed {
			p.toolSchemas[server] = byTool
		}
		p.mu.Unlock()
		return byTool, nil
	})
	if err != nil || val == nil {
		return ToolSchemaInfo{}, false
	}
	byTool, _ := val.(map[string]ToolSchemaInfo)
	return lookupSchemaInMap(byTool, liveName, rawToolName)
}

func stripServerPrefix(server, toolName string) string {
	prefix := server + "__"
	if strings.HasPrefix(toolName, prefix) && len(toolName) > len(prefix) {
		return toolName[len(prefix):]
	}
	return toolName
}

func lookupSchemaInMap(byTool map[string]ToolSchemaInfo, liveName, rawName string) (ToolSchemaInfo, bool) {
	if info, ok := byTool[liveName]; ok {
		return info, true
	}
	if info, ok := byTool[rawName]; ok {
		return info, true
	}
	return ToolSchemaInfo{}, false
}

func parseToolSchemas(tools []*mcp.Tool) map[string]ToolSchemaInfo {
	out := make(map[string]ToolSchemaInfo, len(tools))
	for _, t := range tools {
		if t == nil || t.Name == "" {
			continue
		}
		info := ToolSchemaInfo{
			Known:      true,
			Properties: make(map[string]struct{}),
			Required:   make(map[string]struct{}),
		}
		if t.InputSchema != nil {
			raw, err := json.Marshal(t.InputSchema)
			if err == nil {
				var parsed struct {
					Properties map[string]any `json:"properties"`
					Required   []string       `json:"required"`
				}
				if json.Unmarshal(raw, &parsed) == nil {
					for prop := range parsed.Properties {
						info.Properties[prop] = struct{}{}
					}
					for _, req := range parsed.Required {
						if req != "" {
							info.Required[req] = struct{}{}
						}
					}
				}
			}
		}
		out[t.Name] = info
	}
	return out
}

// ListTools lists tools available on server (mock or live).
func (p *Pool) ListTools(ctx context.Context, server string) ([]*mcp.Tool, error) {
	cfg, err := p.serverConfig(server)
	if err != nil {
		return nil, err
	}
	p.recordRPC(fmt.Sprintf("tools/list:%s", server))

	if isMockMode(cfg) {
		return p.mock.ListTools(server), nil
	}

	callCtx, cancel := p.withDefaultTimeout(ctx)
	defer cancel()

	var tools []*mcp.Tool
	err = p.withSessionRetry(callCtx, server, cfg, true, func(sess *Session) error {
		var listErr error
		tools, listErr = sess.ListTools(callCtx)
		return listErr
	})
	return tools, err
}

// ListResources lists resources available on server (mock or live).
func (p *Pool) ListResources(ctx context.Context, server string) ([]*mcp.Resource, error) {
	cfg, err := p.serverConfig(server)
	if err != nil {
		return nil, err
	}
	p.recordRPC(fmt.Sprintf("resources/list:%s", server))

	if isMockMode(cfg) {
		return p.mock.ListResources(server), nil
	}

	callCtx, cancel := p.withDefaultTimeout(ctx)
	defer cancel()

	var resources []*mcp.Resource
	err = p.withSessionRetry(callCtx, server, cfg, true, func(sess *Session) error {
		var listErr error
		resources, listErr = sess.ListResources(callCtx)
		return listErr
	})
	return resources, err
}

// ReadResource reads resource bytes and MIME type from server.
func (p *Pool) ReadResource(ctx context.Context, server, uri string) ([]byte, string, error) {
	cfg, err := p.serverConfig(server)
	if err != nil {
		return nil, "", err
	}
	p.recordRPC(fmt.Sprintf("resources/read:%s:%s", server, uri))

	if isMockMode(cfg) {
		return p.mock.ReadResource(ctx, server, uri)
	}

	callCtx, cancel := p.withDefaultTimeout(ctx)
	defer cancel()

	var data []byte
	var mimeType string
	err = p.withSessionRetry(callCtx, server, cfg, true, func(sess *Session) error {
		var readErr error
		data, mimeType, readErr = sess.ReadResource(callCtx, uri)
		return readErr
	})
	return data, mimeType, err
}

// ListAllTools aggregates MCP tool catalogs across all configured mock and live servers.
// Unreachable or failing live servers are logged and skipped so partial catalogs remain usable.
func (p *Pool) ListAllTools(ctx context.Context) (map[string][]*mcp.Tool, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrPoolClosed
	}
	names := make([]string, 0, len(p.servers))
	for name := range p.servers {
		names = append(names, name)
	}
	p.mu.RUnlock()

	sort.Strings(names)

	out := make(map[string][]*mcp.Tool, len(names))
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tools, err := p.ListTools(ctx, name)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			p.logger.Warn("skipping tool catalog for server", "server", name, "err", p.redactString(err.Error()))
			continue
		}
		out[name] = tools
	}
	return out, nil
}

// ListAllResources aggregates resource metadata across all configured mock and live servers.
// Live servers that do not implement resources/list are gracefully skipped.
func (p *Pool) ListAllResources(ctx context.Context) ([]ResourceMeta, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrPoolClosed
	}
	names := make([]string, 0, len(p.servers))
	cfgs := make(map[string]manifest.UpstreamServer, len(p.servers))
	for name, cfg := range p.servers {
		names = append(names, name)
		cfgs[name] = cfg
	}
	p.mu.RUnlock()

	sort.Strings(names)

	var metas []ResourceMeta
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cfg := cfgs[name]
		if isMockMode(cfg) {
			metas = append(metas, p.mock.ResourceMetas(name)...)
			continue
		}

		resources, err := p.ListResources(ctx, name)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// Many live MCP servers only expose tools and do not implement resources/list.
			p.logger.Debug("skipping live resource catalog for server", "server", name, "err", p.redactString(err.Error()))
			continue
		}
		for _, r := range resources {
			if r == nil || r.URI == "" {
				continue
			}
			rName := strings.TrimSpace(r.Name)
			if rName == "" {
				rName = r.URI
			}
			metas = append(metas, ResourceMeta{
				Server:      name,
				URI:         r.URI,
				Name:        rName,
				Description: r.Description,
				MimeType:    r.MIMEType,
				SizeBytes:   r.Size,
			})
		}
	}
	return metas, nil
}

// Ping checks liveness of an upstream server and returns the round-trip latency.
func (p *Pool) Ping(ctx context.Context, server string) (time.Duration, error) {
	cfg, err := p.serverConfig(server)
	if err != nil {
		return 0, err
	}
	p.recordRPC(fmt.Sprintf("ping:%s", server))

	if isMockMode(cfg) {
		return time.Microsecond, nil
	}

	callCtx, cancel := p.withDefaultTimeout(ctx)
	defer cancel()

	var latency time.Duration
	err = p.withSessionRetry(callCtx, server, cfg, true, func(sess *Session) error {
		var pingErr error
		latency, pingErr = sess.Ping(callCtx)
		return pingErr
	})
	return latency, err
}

// UpdateServers swaps server configurations atomically (for manifest hot-reload),
// closing active sessions for removed or reconfigured servers while keeping unchanged sessions warm.
func (p *Pool) UpdateServers(cfg map[string]manifest.UpstreamServer) {
	var toClose []*Session

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}

	next := make(map[string]manifest.UpstreamServer, len(cfg))
	for name, srv := range cfg {
		next[name] = cloneUpstreamConfig(srv)
	}

	for name, sess := range p.sessions {
		newCfg, exists := next[name]
		oldCfg := p.servers[name]
		if !exists || !sameConnectionConfig(oldCfg, newCfg) {
			delete(p.sessions, name)
			delete(p.toolSchemas, name)
			if sess != nil {
				toClose = append(toClose, sess)
			}
		}
	}
	for name := range p.toolSchemas {
		if _, exists := next[name]; !exists {
			delete(p.toolSchemas, name)
		}
	}
	p.servers = next
	p.mu.Unlock()

	for _, sess := range toClose {
		_ = sess.Close()
	}
}

// Close stops the background idle reaper and cleanly closes all persistent upstream sessions.
func (p *Pool) Close() error {
	var firstErr error
	p.closeOnce.Do(func() {
		close(p.stopReaper)
		<-p.reaperDone

		p.mu.Lock()
		p.closed = true
		sessions := make([]*Session, 0, len(p.sessions))
		for k, s := range p.sessions {
			if s != nil {
				sessions = append(sessions, s)
			}
			delete(p.sessions, k)
		}
		p.mu.Unlock()

		var wg sync.WaitGroup
		var errMu sync.Mutex
		for _, s := range sessions {
			wg.Add(1)
			go func(sess *Session) {
				defer wg.Done()
				if err := sess.Close(); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
				}
			}(s)
		}
		wg.Wait()
	})
	return firstErr
}

func (p *Pool) serverConfig(server string) (manifest.UpstreamServer, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return manifest.UpstreamServer{}, ErrPoolClosed
	}
	cfg, ok := p.servers[server]
	if !ok {
		return manifest.UpstreamServer{}, fmt.Errorf("%w: %q", ErrUnknownServer, server)
	}
	return cfg, nil
}

func (p *Pool) getOrConnect(ctx context.Context, server string) (*Session, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, ErrPoolClosed
	}
	if sess, ok := p.sessions[server]; ok && sess != nil && sess.Alive() {
		p.mu.RUnlock()
		sess.Touch()
		return sess, nil
	}
	p.mu.RUnlock()

	val, err, _ := p.sfGroup.Do(server, func() (any, error) {
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			return nil, ErrPoolClosed
		}
		if sess, ok := p.sessions[server]; ok && sess != nil && sess.Alive() {
			p.mu.RUnlock()
			sess.Touch()
			return sess, nil
		}
		cfg, ok := p.servers[server]
		p.mu.RUnlock()
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnknownServer, server)
		}

		var customTransport mcp.Transport
		if p.transportFactory != nil {
			var tfErr error
			customTransport, tfErr = p.transportFactory(ctx, server, cfg)
			if tfErr != nil {
				return nil, fmt.Errorf("upstream %q: transport factory: %w", server, tfErr)
			}
		}

		// Also invalidate cached tool schemas on tools/list_changed notifications.
		callbacks := p.callbacks
		origOnToolsChanged := callbacks.OnToolListChanged
		callbacks.OnToolListChanged = func(srvName string) {
			p.mu.Lock()
			delete(p.toolSchemas, srvName)
			p.mu.Unlock()
			if origOnToolsChanged != nil {
				origOnToolsChanged(srvName)
			}
		}

		sess, err := DialSession(ctx, server, cfg, p.resolver, p.logger, customTransport, callbacks, redactorFunc(p.redactString))
		if err != nil {
			return nil, err
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = sess.Close()
			return nil, ErrPoolClosed
		}
		old := p.sessions[server]
		p.sessions[server] = sess
		p.mu.Unlock()

		if old != nil && old != sess {
			_ = old.Close()
		}
		return sess, nil
	})
	if err != nil {
		return nil, err
	}
	return val.(*Session), nil
}

func (p *Pool) evictSession(server string, target *Session) {
	p.mu.Lock()
	cur := p.sessions[server]
	if cur == target {
		delete(p.sessions, server)
	}
	p.mu.Unlock()
	if target != nil {
		_ = target.Close()
	}
}

func (p *Pool) withSessionRetry(ctx context.Context, server string, cfg manifest.UpstreamServer, retryable bool, fn func(*Session) error) error {
	maxRestarts := cfg.EffectiveMaxRestarts()
	if maxRestarts < 0 {
		maxRestarts = 0
	}

	var lastErr error
	backoff := 25 * time.Millisecond

	for attempt := 0; attempt <= maxRestarts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		sess, err := p.getOrConnect(ctx, server)
		if err != nil {
			lastErr = err
			if !retryable || attempt == maxRestarts || ctx.Err() != nil || errors.Is(err, ErrPoolClosed) || errors.Is(err, ErrUnknownServer) {
				return err
			}
			if !sleepContext(ctx, backoff) {
				return ctx.Err()
			}
			backoff = min(backoff*2, time.Second)
			continue
		}

		err = fn(sess)
		if err == nil {
			return nil
		}
		lastErr = err

		alive := sess.Alive()
		if !alive {
			p.evictSession(server, sess)
		}

		// Only reconnect & retry when the operation is retryable AND the session itself died/dropped,
		// never for normal MCP application errors or non-idempotent mutating calls.
		if !retryable || alive || ctx.Err() != nil || attempt == maxRestarts {
			return err
		}

		p.logger.Warn("upstream session died; reconnecting",
			"server", server,
			"attempt", attempt+1,
			"max_restarts", maxRestarts,
			"err", p.redactString(err.Error()),
		)
		if !sleepContext(ctx, backoff) {
			return ctx.Err()
		}
		backoff = min(backoff*2, time.Second)
	}
	return lastErr
}

func (p *Pool) idleReaperLoop() {
	defer close(p.reaperDone)
	ticker := time.NewTicker(p.reaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopReaper:
			return
		case now := <-ticker.C:
			p.reapIdleSessions(now)
		}
	}
}

func (p *Pool) reapIdleSessions(now time.Time) {
	var expired []*Session

	p.mu.Lock()
	for name, sess := range p.sessions {
		if sess == nil {
			delete(p.sessions, name)
			continue
		}
		if !sess.Alive() {
			delete(p.sessions, name)
			expired = append(expired, sess)
			continue
		}
		cfg := p.servers[name]
		idleTimeout := cfg.IdleTimeout.Duration()
		if idleTimeout <= 0 {
			idleTimeout = manifest.DefaultIdleTimeout
		}
		if now.Sub(sess.LastUsed()) >= idleTimeout {
			p.logger.Info("reaping idle upstream session", "server", name, "idle_for", now.Sub(sess.LastUsed()))
			delete(p.sessions, name)
			expired = append(expired, sess)
		}
	}
	p.mu.Unlock()

	for _, sess := range expired {
		_ = sess.Close()
	}
}

func (p *Pool) withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline || p.rpcTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.rpcTimeout)
}

func (p *Pool) recordRPC(entry string) {
	p.rpcCount.Add(1)
	p.historyMu.Lock()
	if p.rpcHistory == nil {
		p.rpcHistory = make([]string, maxRPCHistory)
	}
	idx := (p.historyHead + p.historyLen) % maxRPCHistory
	p.rpcHistory[idx] = entry
	if p.historyLen < maxRPCHistory {
		p.historyLen++
	} else {
		p.historyHead = (p.historyHead + 1) % maxRPCHistory
	}
	p.historyMu.Unlock()
}

func isMockMode(cfg manifest.UpstreamServer) bool {
	return strings.EqualFold(strings.TrimSpace(cfg.Mode), "mock")
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func cloneUpstreamConfig(src manifest.UpstreamServer) manifest.UpstreamServer {
	cp := src
	if src.Command != nil {
		cp.Command = append(manifest.CommandList(nil), src.Command...)
	}
	if src.Args != nil {
		cp.Args = append([]string(nil), src.Args...)
	}
	if src.Env != nil {
		cp.Env = make(map[string]string, len(src.Env))
		for k, v := range src.Env {
			cp.Env[k] = v
		}
	}
	if src.Headers != nil {
		cp.Headers = make(map[string]string, len(src.Headers))
		for k, v := range src.Headers {
			cp.Headers[k] = v
		}
	}
	if src.Auth != nil {
		authCp := *src.Auth
		if src.Auth.Scopes != nil {
			authCp.Scopes = append([]string(nil), src.Auth.Scopes...)
		}
		cp.Auth = &authCp
	}
	if src.MaxRestarts != nil {
		mr := *src.MaxRestarts
		cp.MaxRestarts = &mr
	}
	if src.ReadOnlyTools != nil {
		cp.ReadOnlyTools = append([]string(nil), src.ReadOnlyTools...)
	}
	if src.MutatingTools != nil {
		cp.MutatingTools = append([]string(nil), src.MutatingTools...)
	}
	if src.DenyTools != nil {
		cp.DenyTools = append([]string(nil), src.DenyTools...)
	}
	return cp
}

func sameConnectionConfig(a, b manifest.UpstreamServer) bool {
	return a.Transport == b.Transport &&
		a.Mode == b.Mode &&
		a.URL == b.URL &&
		a.BearerTokenEnv == b.BearerTokenEnv &&
		reflect.DeepEqual(a.Command, b.Command) &&
		reflect.DeepEqual(a.Args, b.Args) &&
		reflect.DeepEqual(a.Env, b.Env) &&
		reflect.DeepEqual(a.Headers, b.Headers) &&
		reflect.DeepEqual(a.Auth, b.Auth)
}
