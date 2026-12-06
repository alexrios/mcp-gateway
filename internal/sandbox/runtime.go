package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/alexrios/mcp-gateway/internal/blobs"
	"github.com/alexrios/mcp-gateway/internal/cache"
	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/dop251/goja"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/sync/errgroup"
)

const (
	defaultParallelConcurrency = 8
	maxParallelConcurrency     = 16
	maxCapturedLogLines        = 200
	maxSandboxCallStackSize    = 256
)

var (
	// ErrExecutionTimeout is returned when a sandboxed JavaScript program exceeds its timeout.
	ErrExecutionTimeout = errors.New("sandbox: execution timeout")
	// ErrEmptyCode is returned when Execute is invoked with empty JavaScript source.
	ErrEmptyCode = errors.New("sandbox: code must not be empty")
)

var jsReservedMetaKeys = map[string]bool{
	"then":        true,
	"toJSON":      true,
	"valueOf":     true,
	"toString":    true,
	"constructor": true,
	"__proto__":   true,
	"prototype":   true,
	"inspect":     true,
	"$$typeof":    true,
}

var stmtLeadingKeywords = []string{
	"const ", "let ", "var ", "function ", "function(", "class ",
	"if ", "if(", "for ", "for(", "while ", "while(", "do ", "do{",
	"switch ", "switch(", "try ", "try{", "throw ", "return ", "return;",
}

// ExecuteWithReadOnly runs Execute with an optional per-call read-only enforcement override.
func (g *Gateway) ExecuteWithReadOnly(ctx context.Context, req ExecuteRequest, forceReadOnly bool) (*ExecuteResult, error) {
	req.ForceReadOnly = req.ForceReadOnly || forceReadOnly
	return g.Execute(ctx, req)
}

// Execute runs a JavaScript program inside a fresh, isolated goja runtime with hard timeout,
// dynamic mcp.<server>.<tool> proxies, race-free mcp.parallel(), SHA-256 blobs, resources,
// isolated console logging, and automatic Context Firewall offloading.
func (g *Gateway) Execute(ctx context.Context, req ExecuteRequest) (*ExecuteResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()

	code := strings.TrimSpace(req.Code)
	if code == "" {
		g.recordTelemetry(ctx, "execute", elapsedMS(start), 0, 0, 0, ErrEmptyCode)
		return nil, ErrEmptyCode
	}

	prog, compileErr := compileSandboxProgram(code)
	if compileErr != nil {
		outErr := g.redactError(fmt.Errorf("sandbox: compile javascript: %w", compileErr))
		g.recordTelemetry(ctx, "execute", elapsedMS(start), 0, 0, 0, outErr)
		return nil, outErr
	}

	timeout := g.effectiveSandboxTimeout(req.TimeoutMS)
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	vm := goja.New()
	vm.SetMaxCallStackSize(maxSandboxCallStackSize)
	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-execCtx.Done():
			if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
				vm.Interrupt("execution timeout")
			} else {
				vm.Interrupt("execution cancelled")
			}
		case <-done:
		}
	}()

	rt := &execRuntime{
		gw:             g,
		vm:             vm,
		ctx:            execCtx,
		dryRun:         req.DryRun,
		forceReadOnly:  req.ForceReadOnly,
		serverProxies:  make(map[string]*goja.Object),
		invalidatedSet: make(map[string]struct{}),
	}

	if err := rt.installGlobals(); err != nil {
		outErr := g.redactError(fmt.Errorf("sandbox: install globals: %w", err))
		g.recordTelemetry(ctx, "execute", elapsedMS(start), 0, 0, 0, outErr)
		return nil, outErr
	}

	val, runErr := vm.RunProgram(prog)
	if runErr != nil {
		outErr := g.redactError(formatRunError(execCtx, runErr, timeout))
		g.recordTelemetry(ctx, "execute", elapsedMS(start),
			int(rt.upstreamRPCs.Load()), int(rt.cacheHits.Load()), int(rt.blobOffloads.Load()), outErr)
		return nil, outErr
	}

	if val != nil && !goja.IsUndefined(val) && !goja.IsNull(val) {
		if promise, ok := val.Export().(*goja.Promise); ok && promise != nil {
			switch promise.State() {
			case goja.PromiseStateFulfilled:
				val = promise.Result()
			case goja.PromiseStateRejected:
				rejErr := g.redactError(formatRunError(execCtx, extractPromiseRejection(promise.Result()), timeout))
				g.recordTelemetry(ctx, "execute", elapsedMS(start),
					int(rt.upstreamRPCs.Load()), int(rt.cacheHits.Load()), int(rt.blobOffloads.Load()), rejErr)
				return nil, rejErr
			case goja.PromiseStatePending:
				pendErr := g.redactError(formatRunError(execCtx, errors.New("sandbox: unresolved pending promise"), timeout))
				g.recordTelemetry(ctx, "execute", elapsedMS(start),
					int(rt.upstreamRPCs.Load()), int(rt.cacheHits.Load()), int(rt.blobOffloads.Load()), pendErr)
				return nil, pendErr
			}
		}
	}

	exported := exportJSValue(val)
	rawJSON, err := json.Marshal(exported)
	if err != nil {
		wrapErr := g.redactError(fmt.Errorf("sandbox: marshal result to JSON: %w", err))
		g.recordTelemetry(ctx, "execute", elapsedMS(start),
			int(rt.upstreamRPCs.Load()), int(rt.cacheHits.Load()), int(rt.blobOffloads.Load()), wrapErr)
		return nil, wrapErr
	}

	maxOutput := g.effectiveMaxOutputBytes()
	var finalResult any = exported
	offloaded := false

	if len(rawJSON) > maxOutput {
		ref, putErr := g.blobs.Put("application/json", rawJSON)
		if putErr != nil {
			wrapErr := g.redactError(fmt.Errorf("sandbox: offload oversized output (%d bytes): %w", len(rawJSON), putErr))
			g.recordTelemetry(ctx, "execute", elapsedMS(start),
				int(rt.upstreamRPCs.Load()), int(rt.cacheHits.Load()), int(rt.blobOffloads.Load()), wrapErr)
			return nil, wrapErr
		}
		rt.blobOffloads.Add(1)
		offloaded = true
		finalResult = map[string]any{
			"offloaded":  true,
			"blob_path":  ref.Path,
			"sha256":     ref.SHA256,
			"size_bytes": ref.SizeBytes,
			"preview":    truncateUTF8Bytes(rawJSON, defaultOffloadPreview),
			"hint":       "Output exceeded max_output_bytes; filter/aggregate inside execute() or inspect via blobs.read(blob_path)",
		}
	}

	wallMS := elapsedMS(start)
	rpcs := int(rt.upstreamRPCs.Load())
	hits := int(rt.cacheHits.Load())
	offloads := int(rt.blobOffloads.Load())

	res := &ExecuteResult{
		Result:             finalResult,
		Logs:               rt.snapshotLogs(),
		Offloaded:          offloaded,
		DryRun:             req.DryRun,
		DryRunCalls:        rt.snapshotDryRunCalls(),
		UpstreamRPCs:       rpcs,
		CacheHits:          hits,
		BlobOffloads:       offloads,
		InvalidatedServers: rt.snapshotInvalidatedServers(),
		WallMS:             wallMS,
	}

	g.recordTelemetry(ctx, "execute", wallMS, rpcs, hits, offloads, nil)
	return res, nil
}

func (g *Gateway) effectiveMaxOutputBytes() int {
	g.mu.RLock()
	maxB := g.manifest.Gateway.MaxOutputBytes
	g.mu.RUnlock()
	if maxB <= 0 {
		return manifest.DefaultMaxOutputBytes
	}
	return maxB
}

func compileSandboxProgram(code string) (*goja.Program, error) {
	stmtSrc := "(async function(){\n\"use strict\";\n" + code + "\n})()"
	exprSrc := "(async function(){\n\"use strict\";\nreturn (\n" + code + "\n);\n})()"

	stmtProg, stmtErr := goja.Compile("execute.js", stmtSrc, false)
	if stmtErr != nil {
		// Fallback for bare expressions that fail statement parsing (e.g. object literals `{a: 1}`).
		if exprProg, exprErr := goja.Compile("execute.js", exprSrc, false); exprErr == nil {
			return exprProg, nil
		}
		return nil, stmtErr
	}

	// If the script is a single bare expression without an explicit `return` or statement keyword,
	// evaluate it with the expression wrapper so its value is returned directly instead of undefined.
	if !containsReturnKeyword(code) && !startsWithStatementKeyword(code) {
		if exprProg, exprErr := goja.Compile("execute.js", exprSrc, false); exprErr == nil {
			return exprProg, nil
		}
	}

	return stmtProg, nil
}

func containsReturnKeyword(code string) bool {
	// Quick lexical check for standalone "return" identifier.
	for i := 0; i < len(code); {
		idx := strings.Index(code[i:], "return")
		if idx < 0 {
			return false
		}
		pos := i + idx
		beforeOK := pos == 0 || !isIdentChar(code[pos-1])
		afterPos := pos + len("return")
		afterOK := afterPos >= len(code) || !isIdentChar(code[afterPos])
		if beforeOK && afterOK {
			return true
		}
		i = afterPos
	}
	return false
}

func isIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_' || b == '$'
}

func startsWithStatementKeyword(code string) bool {
	trimmed := strings.TrimSpace(code)
	for _, kw := range stmtLeadingKeywords {
		if strings.HasPrefix(trimmed, kw) {
			return true
		}
	}
	return false
}

func formatRunError(execCtx context.Context, runErr error, timeout time.Duration) error {
	var stackErr *goja.StackOverflowError
	if errors.As(runErr, &stackErr) {
		return fmt.Errorf("sandbox: call stack size exceeded (max %d): %w", maxSandboxCallStackSize, stackErr)
	}
	var interrupted *goja.InterruptedError
	if errors.As(runErr, &interrupted) {
		if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("%w after %s: %w", ErrExecutionTimeout, timeout, context.DeadlineExceeded)
		}
		if execCtx.Err() != nil {
			return fmt.Errorf("sandbox: execution cancelled: %w", execCtx.Err())
		}
		return fmt.Errorf("%w: %v", ErrExecutionTimeout, interrupted.Value())
	}
	if errors.Is(execCtx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w after %s: %w", ErrExecutionTimeout, timeout, context.DeadlineExceeded)
	}
	return runErr
}

func extractPromiseRejection(reason goja.Value) error {
	if reason == nil || goja.IsUndefined(reason) || goja.IsNull(reason) {
		return errors.New("sandbox: promise rejected")
	}
	if obj, ok := reason.(*goja.Object); ok && obj != nil {
		// Preserve wrapped Go errors produced by vm.NewGoError(err) so errors.Is works across async boundaries.
		if val := obj.Get("value"); val != nil && !goja.IsUndefined(val) && !goja.IsNull(val) {
			if goErr, ok := val.Export().(error); ok && goErr != nil {
				return goErr
			}
		}
		if str := strings.TrimSpace(obj.String()); str != "" && str != "[object Object]" {
			return errors.New(str)
		}
		if msgVal := obj.Get("message"); msgVal != nil && !goja.IsUndefined(msgVal) && !goja.IsNull(msgVal) {
			if msg := strings.TrimSpace(msgVal.String()); msg != "" {
				return errors.New(msg)
			}
		}
	}
	if exported := reason.Export(); exported != nil {
		if goErr, ok := exported.(error); ok {
			return goErr
		}
	}
	if str := strings.TrimSpace(reason.String()); str != "" {
		return errors.New(str)
	}
	return errors.New("sandbox: promise rejected")
}

type execRuntime struct {
	gw            *Gateway
	vm            *goja.Runtime
	ctx           context.Context
	dryRun        bool
	forceReadOnly bool

	// Accessed only on the single goja thread.
	serverProxies map[string]*goja.Object

	// Thread-safe counters and logs (also written by mcp.parallel goroutines).
	upstreamRPCs atomic.Int64
	cacheHits    atomic.Int64
	blobOffloads atomic.Int64

	mu             sync.Mutex
	logs           []string
	dryRunCalls    []DryRunCall
	invalidatedSet map[string]struct{}
}

func (rt *execRuntime) installGlobals() error {
	// 1. mcp global (dynamic proxy for mcp.<server>.<tool>(args), mcp.call, mcp.parallel)
	mcpObj := rt.vm.NewDynamicObject(&mcpRootProxy{rt: rt})
	if err := rt.vm.Set("mcp", mcpObj); err != nil {
		return err
	}

	// 2. blobs global (blobs.read, blobs.readJSON)
	blobsObj := rt.vm.NewObject()
	_ = blobsObj.Set("read", func(call goja.FunctionCall) goja.Value {
		if len(call.Arguments) < 1 {
			panic(rt.vm.NewTypeError("blobs.read(path) requires a blob path"))
		}
		relPath := strings.TrimSpace(call.Arguments[0].String())
		data, _, err := rt.gw.blobs.Read(relPath)
		if err != nil {
			panic(rt.vm.NewGoError(rt.gw.redactError(err)))
		}
		return rt.vm.ToValue(string(data))
	})
	_ = blobsObj.Set("readJSON", func(call goja.FunctionCall) goja.Value {
		if len(call.Arguments) < 1 {
			panic(rt.vm.NewTypeError("blobs.readJSON(path) requires a blob path"))
		}
		relPath := strings.TrimSpace(call.Arguments[0].String())
		data, _, err := rt.gw.blobs.Read(relPath)
		if err != nil {
			panic(rt.vm.NewGoError(rt.gw.redactError(err)))
		}
		var parsed any
		if err := json.Unmarshal(data, &parsed); err != nil {
			panic(rt.vm.NewGoError(rt.gw.redactError(fmt.Errorf("blobs.readJSON(%q): %w", relPath, err))))
		}
		return rt.vm.ToValue(parsed)
	})
	if err := rt.vm.Set("blobs", blobsObj); err != nil {
		return err
	}

	// 3. resources global (resources.read(server, uri))
	resObj := rt.vm.NewObject()
	_ = resObj.Set("read", func(call goja.FunctionCall) goja.Value {
		if len(call.Arguments) < 2 {
			panic(rt.vm.NewTypeError("resources.read(server, uri) requires server and uri"))
		}
		server := strings.TrimSpace(call.Arguments[0].String())
		uri := strings.TrimSpace(call.Arguments[1].String())
		data, mimeType, err := rt.gw.pool.ReadResource(rt.ctx, server, uri)
		rt.upstreamRPCs.Add(1)
		if err != nil {
			panic(rt.vm.NewGoError(rt.gw.redactError(err)))
		}
		if isBinaryMIME(mimeType, data) {
			ref, putErr := rt.gw.blobs.Put(mimeType, data)
			if putErr != nil {
				panic(rt.vm.NewGoError(rt.gw.redactError(putErr)))
			}
			rt.blobOffloads.Add(1)
			return rt.vm.ToValue(blobRefMap(ref))
		}
		return rt.vm.ToValue(string(data))
	})
	if err := rt.vm.Set("resources", resObj); err != nil {
		return err
	}

	// 4. console global (isolated log buffer — NEVER writes to os.Stdout)
	consoleObj := rt.vm.NewObject()
	_ = consoleObj.Set("log", func(call goja.FunctionCall) goja.Value {
		rt.appendLog("", call.Arguments)
		return goja.Undefined()
	})
	_ = consoleObj.Set("warn", func(call goja.FunctionCall) goja.Value {
		rt.appendLog("[WARN] ", call.Arguments)
		return goja.Undefined()
	})
	_ = consoleObj.Set("error", func(call goja.FunctionCall) goja.Value {
		rt.appendLog("[ERROR] ", call.Arguments)
		return goja.Undefined()
	})
	if err := rt.vm.Set("console", consoleObj); err != nil {
		return err
	}

	return nil
}

func (rt *execRuntime) appendLog(prefix string, args []goja.Value) {
	parts := make([]string, 0, len(args))
	for _, arg := range args {
		if arg == nil || goja.IsUndefined(arg) {
			parts = append(parts, "undefined")
			continue
		}
		if goja.IsNull(arg) {
			parts = append(parts, "null")
			continue
		}
		exported := exportJSValue(arg)
		switch v := exported.(type) {
		case string:
			parts = append(parts, v)
		case map[string]any, []any:
			if raw, err := json.Marshal(v); err == nil {
				parts = append(parts, string(raw))
			} else {
				parts = append(parts, fmt.Sprint(v))
			}
		default:
			parts = append(parts, fmt.Sprint(v))
		}
	}

	line := prefix + strings.Join(parts, " ")
	if _, _, _, redactor, err := rt.gw.serverConfig(""); err == nil && redactor != nil {
		line = redactor.RedactString(line)
	} else {
		rt.gw.mu.RLock()
		r := rt.gw.redactor
		rt.gw.mu.RUnlock()
		if r != nil {
			line = r.RedactString(line)
		}
	}

	rt.mu.Lock()
	if len(rt.logs) < maxCapturedLogLines {
		rt.logs = append(rt.logs, line)
	}
	rt.mu.Unlock()
}

func (rt *execRuntime) snapshotLogs() []string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.logs) == 0 {
		return nil
	}
	cp := make([]string, len(rt.logs))
	copy(cp, rt.logs)
	return cp
}

func (rt *execRuntime) snapshotDryRunCalls() []DryRunCall {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.dryRunCalls) == 0 {
		return nil
	}
	cp := make([]DryRunCall, len(rt.dryRunCalls))
	copy(cp, rt.dryRunCalls)
	return cp
}

func (rt *execRuntime) snapshotInvalidatedServers() []string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.invalidatedSet) == 0 {
		return nil
	}
	out := make([]string, 0, len(rt.invalidatedSet))
	for s := range rt.invalidatedSet {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// --- Dynamic `mcp` proxy implementation ---

type mcpRootProxy struct {
	rt *execRuntime
}

func (p *mcpRootProxy) Get(key string) goja.Value {
	switch key {
	case "call":
		return p.rt.vm.ToValue(func(call goja.FunctionCall) goja.Value {
			if len(call.Arguments) < 2 {
				panic(p.rt.vm.NewTypeError("mcp.call(server, tool, args?) requires server and tool"))
			}
			server := strings.TrimSpace(call.Arguments[0].String())
			tool := strings.TrimSpace(call.Arguments[1].String())
			var args map[string]any
			if len(call.Arguments) >= 3 {
				args = extractArgsMap(p.rt.vm, call.Arguments[2])
			} else {
				args = map[string]any{}
			}
			val, err := p.rt.execSingleTool(p.rt.ctx, server, tool, args)
			if err != nil {
				panic(p.rt.vm.NewGoError(err))
			}
			return p.rt.vm.ToValue(val)
		})
	case "parallel":
		return p.rt.vm.ToValue(p.rt.jsParallel)
	}

	if jsReservedMetaKeys[key] {
		return nil
	}
	if !p.rt.gw.hasServer(key) {
		return nil
	}
	if existing, ok := p.rt.serverProxies[key]; ok {
		return existing
	}
	srvObj := p.rt.vm.NewDynamicObject(&mcpServerProxy{rt: p.rt, server: key})
	p.rt.serverProxies[key] = srvObj
	return srvObj
}

func (p *mcpRootProxy) Set(_ string, _ goja.Value) bool { return false }

func (p *mcpRootProxy) Has(key string) bool {
	return key == "call" || key == "parallel" || p.rt.gw.hasServer(key)
}

func (p *mcpRootProxy) Delete(_ string) bool { return false }

func (p *mcpRootProxy) Keys() []string {
	servers := p.rt.gw.sortedServerNames()
	keys := make([]string, 0, len(servers)+2)
	keys = append(keys, "call", "parallel")
	keys = append(keys, servers...)
	return keys
}

type mcpServerProxy struct {
	rt     *execRuntime
	server string
}

func (p *mcpServerProxy) Get(tool string) goja.Value {
	if jsReservedMetaKeys[tool] {
		return nil
	}
	server := p.server
	toolName := tool
	return p.rt.vm.ToValue(func(call goja.FunctionCall) goja.Value {
		var args map[string]any
		if len(call.Arguments) >= 1 {
			args = extractArgsMap(p.rt.vm, call.Arguments[0])
		} else {
			args = map[string]any{}
		}
		val, err := p.rt.execSingleTool(p.rt.ctx, server, toolName, args)
		if err != nil {
			panic(p.rt.vm.NewGoError(err))
		}
		return p.rt.vm.ToValue(val)
	})
}

func (p *mcpServerProxy) Set(_ string, _ goja.Value) bool { return false }

func (p *mcpServerProxy) Has(key string) bool {
	return !jsReservedMetaKeys[key]
}

func (p *mcpServerProxy) Delete(_ string) bool { return false }

func (p *mcpServerProxy) Keys() []string {
	entries := p.rt.gw.index.ListServerTools(p.server)
	keys := make([]string, 0, len(entries))
	for _, e := range entries {
		keys = append(keys, e.Name)
	}
	return keys
}

// --- Parallel batch execution (100% race-free: Go goroutines never touch goja.Runtime) ---

type parallelSpec struct {
	Server string
	Tool   string
	Args   map[string]any
}

func (rt *execRuntime) jsParallel(call goja.FunctionCall) goja.Value {
	if len(call.Arguments) < 1 || call.Arguments[0] == nil || goja.IsUndefined(call.Arguments[0]) || goja.IsNull(call.Arguments[0]) {
		panic(rt.vm.NewTypeError("mcp.parallel(specs, opts?) requires an array of call specs"))
	}

	rawSpecs := exportJSValue(call.Arguments[0])
	sliceSpecs, ok := rawSpecs.([]any)
	if !ok {
		panic(rt.vm.NewTypeError("mcp.parallel(specs, opts?) first argument must be an array"))
	}

	concurrency := defaultParallelConcurrency
	if len(call.Arguments) >= 2 && call.Arguments[1] != nil && !goja.IsUndefined(call.Arguments[1]) && !goja.IsNull(call.Arguments[1]) {
		if optsMap, ok := exportJSValue(call.Arguments[1]).(map[string]any); ok {
			if rawConc, exists := optsMap["concurrency"]; exists {
				if n, ok := toInt(rawConc); ok && n > 0 {
					concurrency = n
				}
			}
		}
	}
	if concurrency > maxParallelConcurrency {
		concurrency = maxParallelConcurrency
	}

	// Extract and validate ALL call specs synchronously on the single goja thread.
	specs := make([]parallelSpec, len(sliceSpecs))
	for i, item := range sliceSpecs {
		m, ok := item.(map[string]any)
		if !ok || m == nil {
			panic(rt.vm.NewTypeError(fmt.Sprintf("mcp.parallel: spec[%d] must be an object", i)))
		}
		server, _ := m["server"].(string)
		tool, _ := m["tool"].(string)
		if strings.TrimSpace(server) == "" || strings.TrimSpace(tool) == "" {
			if callExpr, ok := m["call"].(string); ok && strings.TrimSpace(callExpr) != "" {
				s, t, splitOK := splitCallExpr(callExpr)
				if !splitOK {
					panic(rt.vm.NewTypeError(fmt.Sprintf("mcp.parallel: spec[%d].call %q must have format 'server.tool'", i, callExpr)))
				}
				server, tool = s, t
			}
		}
		server = strings.TrimSpace(server)
		tool = strings.TrimSpace(tool)
		if server == "" || tool == "" {
			panic(rt.vm.NewTypeError(fmt.Sprintf("mcp.parallel: spec[%d] requires {server, tool} or {call: 'server.tool'}", i)))
		}

		args := map[string]any{}
		if rawArgs, exists := m["args"]; exists && rawArgs != nil {
			am, ok := rawArgs.(map[string]any)
			if !ok {
				panic(rt.vm.NewTypeError(fmt.Sprintf("mcp.parallel: spec[%d].args must be an object", i)))
			}
			args = am
		}
		specs[i] = parallelSpec{Server: server, Tool: tool, Args: args}
	}

	if len(specs) == 0 {
		return rt.vm.ToValue([]any{})
	}

	// Execute all specs concurrently in pure Go (never touching rt.vm).
	results := make([]any, len(specs))
	eg, egCtx := errgroup.WithContext(rt.ctx)
	eg.SetLimit(concurrency)
	for i, sp := range specs {
		idx := i
		spec := sp
		eg.Go(func() error {
			val, err := rt.execSingleTool(egCtx, spec.Server, spec.Tool, spec.Args)
			if err != nil {
				return err
			}
			results[idx] = val
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		panic(rt.vm.NewGoError(err))
	}

	return rt.vm.ToValue(results)
}

func splitCallExpr(expr string) (server, tool string, ok bool) {
	trimmed := strings.TrimSpace(expr)
	if idx := strings.IndexByte(trimmed, '.'); idx > 0 && idx+1 < len(trimmed) {
		return strings.TrimSpace(trimmed[:idx]), strings.TrimSpace(trimmed[idx+1:]), true
	}
	if idx := strings.Index(trimmed, "__"); idx > 0 && idx+2 < len(trimmed) {
		return strings.TrimSpace(trimmed[:idx]), strings.TrimSpace(trimmed[idx+2:]), true
	}
	return "", "", false
}

// --- Core single-tool dispatch (policy -> dry_run -> cache / upstream -> unwrap -> invalidate) ---

func (rt *execRuntime) execSingleTool(ctx context.Context, server, tool string, args map[string]any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if args == nil {
		args = map[string]any{}
	}

	srvCfg, m, pol, _, err := rt.gw.serverConfig(server)
	if err != nil {
		return nil, rt.gw.redactError(err)
	}

	// Explicit server call clears any cached SearchTools offline cooldown for this server.
	rt.gw.clearOfflineCooldown(server)

	// 1. Resolve tool read-only classification (lazily indexing server once via singleflight if unknown).
	isReadOnly := rt.resolveToolReadOnly(ctx, server, tool, srvCfg)

	// 2. Enforce policy authorization (honoring both global and per-session read-only enforcement).
	effectiveReadOnly := rt.forceReadOnly || rt.gw.GlobalReadOnly()
	if err := pol.EvaluateTool(server, tool, isReadOnly, srvCfg, effectiveReadOnly, rt.dryRun); err != nil {
		return nil, rt.gw.redactError(err)
	}

	// 3. Dry-run interception for mutating tools (zero upstream RPCs).
	if rt.dryRun && !isReadOnly {
		argsCopy := cloneArgsMap(args)
		rt.mu.Lock()
		rt.dryRunCalls = append(rt.dryRunCalls, DryRunCall{
			Server: server,
			Tool:   tool,
			Args:   argsCopy,
		})
		rt.mu.Unlock()
		return map[string]any{
			"dry_run": true,
			"server":  server,
			"tool":    tool,
			"args":    argsCopy,
		}, nil
	}

	// 4. Read-only path: TTL + singleflight ResponseCache (safe to retry on crashed session reconnect).
	if isReadOnly {
		argsHash, hashErr := cache.CanonicalArgsKey(args)
		if hashErr != nil {
			return nil, rt.gw.redactError(hashErr)
		}
		ttl := srvCfg.EffectiveCacheTTL(m.Gateway.DefaultCacheTTL.Duration())
		val, hit, loadErr := rt.gw.cache.EnsureLoaded(ctx, server, tool, argsHash, ttl, func(fetchCtx context.Context) (any, error) {
			res, callErr := rt.gw.pool.CallToolWithRetry(fetchCtx, server, tool, args, true)
			if callErr != nil {
				return nil, callErr
			}
			return rt.unwrapCallToolResult(res)
		})
		if loadErr != nil {
			return nil, rt.gw.redactError(loadErr)
		}
		if hit {
			rt.cacheHits.Add(1)
		} else {
			rt.upstreamRPCs.Add(1)
		}
		return val, nil
	}

	// 5. Mutating path: NEVER auto-retry after crash (retryable=false), then surgically invalidate ONLY this server's cache.
	res, callErr := rt.gw.pool.CallToolWithRetry(ctx, server, tool, args, false)
	rt.upstreamRPCs.Add(1)
	if callErr != nil {
		return nil, rt.gw.redactError(callErr)
	}
	unwrapped, unwrapErr := rt.unwrapCallToolResult(res)
	if unwrapErr != nil {
		return nil, rt.gw.redactError(unwrapErr)
	}

	rt.gw.cache.InvalidateServer(server)
	rt.mu.Lock()
	rt.invalidatedSet[server] = struct{}{}
	rt.mu.Unlock()

	return unwrapped, nil
}

func (rt *execRuntime) resolveToolReadOnly(ctx context.Context, server, tool string, srvCfg manifest.UpstreamServer) bool {
	// Highest priority: explicit mutating_tools override always forces readOnly=false.
	if matchesToolOverride(server, tool, srvCfg.MutatingTools) {
		return false
	}
	if entry, ok := rt.gw.index.GetTool(server, tool); ok {
		return entry.ReadOnly
	}
	// Lazily fetch tools/list once for this server via singleflight.
	_ = rt.gw.ensureServerIndexed(ctx, server)
	if entry, ok := rt.gw.index.GetTool(server, tool); ok {
		return entry.ReadOnly
	}
	// Check explicit read_only_tools override even for custom/unadvertised tools.
	if matchesToolOverride(server, tool, srvCfg.ReadOnlyTools) {
		return true
	}
	// Conservative default: unknown tools are treated as mutating so policy protects them.
	return false
}

func matchesToolOverride(server, tool string, overrides []string) bool {
	norm := func(name string) string {
		s := strings.TrimSpace(name)
		prefix := server + "__"
		if len(s) > len(prefix) && strings.EqualFold(s[:len(prefix)], prefix) {
			s = s[len(prefix):]
		}
		return strings.ToLower(s)
	}
	target := norm(tool)
	if target == "" {
		return false
	}
	for _, entry := range overrides {
		if norm(entry) == target {
			return true
		}
	}
	return false
}

// --- Universal Result Unwrapping ---

func (rt *execRuntime) unwrapCallToolResult(res *mcp.CallToolResult) (any, error) {
	if res == nil {
		return nil, nil
	}
	if res.IsError {
		msg := extractToolErrorText(res)
		if msg == "" {
			msg = "upstream tool returned isError=true"
		}
		return nil, errors.New(msg)
	}

	// 1. Prefer StructuredContent when present.
	if res.StructuredContent != nil {
		return normalizeStructuredValue(res.StructuredContent), nil
	}

	if len(res.Content) == 0 {
		return nil, nil
	}

	items := make([]any, 0, len(res.Content))
	for _, c := range res.Content {
		unwrapped, err := rt.unwrapSingleContent(c)
		if err != nil {
			return nil, err
		}
		items = append(items, unwrapped)
	}
	if len(items) == 1 {
		return items[0], nil
	}
	return items, nil
}

func (rt *execRuntime) unwrapSingleContent(c mcp.Content) (any, error) {
	switch item := c.(type) {
	case *mcp.TextContent:
		if item == nil {
			return nil, nil
		}
		trimmed := strings.TrimSpace(item.Text)
		if trimmed != "" {
			var parsed any
			if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
				return parsed, nil
			}
		}
		return item.Text, nil

	case *mcp.ImageContent:
		if item == nil {
			return nil, nil
		}
		mimeType := item.MIMEType
		if mimeType == "" {
			mimeType = "application/octet-stream"
		}
		ref, err := rt.gw.blobs.Put(mimeType, item.Data)
		if err != nil {
			return nil, fmt.Errorf("offload image content: %w", err)
		}
		rt.blobOffloads.Add(1)
		return blobRefMap(ref), nil

	case *mcp.AudioContent:
		if item == nil {
			return nil, nil
		}
		mimeType := item.MIMEType
		if mimeType == "" {
			mimeType = "audio/octet-stream"
		}
		ref, err := rt.gw.blobs.Put(mimeType, item.Data)
		if err != nil {
			return nil, fmt.Errorf("offload audio content: %w", err)
		}
		rt.blobOffloads.Add(1)
		return blobRefMap(ref), nil

	case *mcp.EmbeddedResource:
		if item == nil || item.Resource == nil {
			return nil, nil
		}
		rc := item.Resource
		var data []byte
		mimeType := rc.MIMEType
		if len(rc.Blob) > 0 {
			data = rc.Blob
			if mimeType == "" {
				mimeType = "application/octet-stream"
			}
		} else {
			data = []byte(rc.Text)
			if mimeType == "" {
				mimeType = "text/plain"
			}
		}
		ref, err := rt.gw.blobs.Put(mimeType, data)
		if err != nil {
			return nil, fmt.Errorf("offload embedded resource: %w", err)
		}
		rt.blobOffloads.Add(1)
		out := blobRefMap(ref)
		if rc.URI != "" {
			out["uri"] = rc.URI
		}
		return out, nil

	default:
		// Best-effort JSON normalization for any other MCP content implementation.
		raw, err := json.Marshal(c)
		if err != nil {
			return fmt.Sprint(c), nil
		}
		var parsed any
		if json.Unmarshal(raw, &parsed) == nil {
			return parsed, nil
		}
		return string(raw), nil
	}
}

func blobRefMap(ref blobs.Ref) map[string]any {
	return map[string]any{
		"blob_path":  ref.Path,
		"mime_type":  ref.MimeType,
		"sha256":     ref.SHA256,
		"size_bytes": ref.SizeBytes,
	}
}

func extractToolErrorText(res *mcp.CallToolResult) string {
	if res == nil {
		return ""
	}
	var parts []string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok && tc != nil && strings.TrimSpace(tc.Text) != "" {
			parts = append(parts, strings.TrimSpace(tc.Text))
		}
	}
	return strings.Join(parts, "\n")
}

func normalizeStructuredValue(v any) any {
	switch val := v.(type) {
	case nil, bool, string, int, int64, float64:
		return val
	case map[string]any, []any:
		return deepNormalizeJSON(val)
	default:
		// Normalize structs / typed slices (e.g., []map[string]any) via JSON round-trip
		// so JS property names always match JSON tags cleanly.
		raw, err := json.Marshal(v)
		if err != nil {
			return v
		}
		var out any
		if err := json.Unmarshal(raw, &out); err != nil {
			return v
		}
		return out
	}
}

func deepNormalizeJSON(v any) any {
	switch val := v.(type) {
	case map[string]any:
		cp := make(map[string]any, len(val))
		for k, elem := range val {
			cp[k] = normalizeStructuredValue(elem)
		}
		return cp
	case []any:
		cp := make([]any, len(val))
		for i, elem := range val {
			cp[i] = normalizeStructuredValue(elem)
		}
		return cp
	default:
		return val
	}
}

func extractArgsMap(vm *goja.Runtime, v goja.Value) map[string]any {
	if v == nil || goja.IsUndefined(v) || goja.IsNull(v) {
		return map[string]any{}
	}
	exported := exportJSValue(v)
	m, ok := exported.(map[string]any)
	if !ok {
		panic(vm.NewTypeError("tool arguments must be an object"))
	}
	return m
}

func exportJSValue(v goja.Value) any {
	if v == nil || goja.IsUndefined(v) || goja.IsNull(v) {
		return nil
	}
	return v.Export()
}

func cloneArgsMap(args map[string]any) map[string]any {
	if len(args) == 0 {
		return map[string]any{}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		cp := make(map[string]any, len(args))
		for k, v := range args {
			cp[k] = v
		}
		return cp
	}
	var cp map[string]any
	if err := json.Unmarshal(raw, &cp); err != nil || cp == nil {
		return map[string]any{}
	}
	return cp
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case int32:
		return int(n), true
	case float64:
		return int(n), true
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i), true
		}
	}
	return 0, false
}

func isBinaryMIME(mimeType string, data []byte) bool {
	mt := strings.ToLower(strings.TrimSpace(mimeType))
	if idx := strings.IndexByte(mt, ';'); idx >= 0 {
		mt = strings.TrimSpace(mt[:idx])
	}
	if strings.HasPrefix(mt, "image/") || strings.HasPrefix(mt, "audio/") || strings.HasPrefix(mt, "video/") || mt == "application/pdf" || mt == "application/octet-stream" {
		return true
	}
	if strings.HasPrefix(mt, "text/") || mt == "application/json" || mt == "application/yaml" || mt == "application/xml" || mt == "application/javascript" {
		return false
	}
	return !utf8.Valid(data)
}

func truncateUTF8Bytes(data []byte, maxBytes int) string {
	if len(data) <= maxBytes {
		return string(data)
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(data[cut]) {
		cut--
	}
	return string(data[:cut])
}

