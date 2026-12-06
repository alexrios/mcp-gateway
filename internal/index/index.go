package index

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/alexrios/mcp-gateway/internal/manifest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	bm25K1             = 1.5
	bm25B              = 0.75
	maxStubProps       = 8
	maxStubDescRunes   = 120
	maxStubEnumDisplay = 4
)

// ToolEntry represents a single indexed upstream MCP tool with auto-classified
// read-only metadata and a compact TypeScript-style invocation stub.
type ToolEntry struct {
	Server      string         `json:"server"`
	Name        string         `json:"name"`
	FullName    string         `json:"full_name"` // "server.tool"
	Description string         `json:"description"`
	InputSchema map[string]any `json:"input_schema,omitempty"`
	ReadOnly    bool           `json:"read_only"`
	Destructive bool           `json:"destructive"`
	TSStub      string         `json:"ts_stub"`
}

// ResourceEntry represents a single indexed upstream MCP resource.
type ResourceEntry struct {
	Server      string `json:"server"`
	URI         string `json:"uri"`
	Name        string `json:"name"`
	Description string `json:"description"`
	MimeType    string `json:"mime_type,omitempty"`
}

// SearchHit is a ranked tool or resource returned by Index.Search.
type SearchHit struct {
	Kind        string         `json:"kind"` // "tool" | "resource"
	Score       float64        `json:"score"`
	Server      string         `json:"server"`
	Name        string         `json:"name"`
	FullName    string         `json:"full_name,omitempty"`
	Description string         `json:"description"`
	ReadOnly    bool           `json:"read_only,omitempty"`
	Destructive bool           `json:"destructive,omitempty"`
	TSStub      string         `json:"ts_stub,omitempty"`
	URI         string         `json:"uri,omitempty"`
	MimeType    string         `json:"mime_type,omitempty"`
	InputSchema map[string]any `json:"input_schema,omitempty"`
}

// IndexStats reports counts of indexed servers, tools, and resources.
type IndexStats struct {
	Servers   int `json:"servers"`
	Tools     int `json:"tools"`
	Resources int `json:"resources"`
}

type indexedDoc struct {
	kind     string // "tool" | "resource"
	server   string
	name     string
	tool     ToolEntry
	resource ResourceEntry
	tf       map[string]float64
	docLen   float64
}

type toolAnnotationMeta struct {
	readOnlyHint    bool
	destructiveHint bool
}

// Index is a thread-safe, zero-SQLite, pure-Go BM25 index of upstream MCP tools
// and resources with PT-BR/EN diacritic stripping and TypeScript stub generation.
type Index struct {
	mu                sync.RWMutex
	toolsByServer     map[string][]ToolEntry
	toolLookup        map[string]map[string]ToolEntry          // server -> normalized tool name -> ToolEntry
	toolAnnotations   map[string]map[string]toolAnnotationMeta // server -> normalized tool name -> raw MCP annotations
	resourcesByServer map[string][]ResourceEntry
	readOnlyOverrides map[string]map[string]struct{} // server -> normalized tool name -> force read-only
	mutatingOverrides map[string]map[string]struct{} // server -> normalized tool name -> force mutating (highest priority)

	docs   []indexedDoc
	df     map[string]int
	avgLen float64
	dirty  bool
}

// New constructs an empty thread-safe Index.
func New() *Index {
	return &Index{
		toolsByServer:     make(map[string][]ToolEntry),
		toolLookup:        make(map[string]map[string]ToolEntry),
		toolAnnotations:   make(map[string]map[string]toolAnnotationMeta),
		resourcesByServer: make(map[string][]ResourceEntry),
		readOnlyOverrides: make(map[string]map[string]struct{}),
		mutatingOverrides: make(map[string]map[string]struct{}),
		df:                make(map[string]int),
	}
}

func buildToolOverrideSet(server string, names []string) map[string]struct{} {
	if len(names) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(names))
	for _, t := range names {
		norm := normalizeToolName(server, t)
		if norm != "" {
			set[strings.ToLower(norm)] = struct{}{}
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func (idx *Index) reclassifyServerLocked(srvName string) {
	entries, ok := idx.toolsByServer[srvName]
	if !ok {
		return
	}
	roOverrides := idx.readOnlyOverrides[srvName]
	mutOverrides := idx.mutatingOverrides[srvName]
	annMap := idx.toolAnnotations[srvName]
	lookup := idx.toolLookup[srvName]
	for i := range entries {
		var meta toolAnnotationMeta
		if annMap != nil {
			meta = annMap[entries[i].Name]
		}
		ro, dest := classifyTool(entries[i].Name, meta, roOverrides, mutOverrides)
		entries[i].ReadOnly = ro
		entries[i].Destructive = dest
		entries[i].TSStub = generateTSStub(entries[i])
		if lookup != nil {
			lookup[entries[i].Name] = entries[i]
		}
	}
	idx.toolsByServer[srvName] = entries
}

// ConfigureFromManifest applies per-server read_only_tools and mutating_tools overrides
// from m and cleanly re-classifies all already-indexed tools from scratch.
func (idx *Index) ConfigureFromManifest(m *manifest.Manifest) {
	if m == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	clear(idx.readOnlyOverrides)
	clear(idx.mutatingOverrides)
	for srvName, srv := range m.UpstreamServers {
		if srv == nil {
			continue
		}
		if set := buildToolOverrideSet(srvName, srv.ReadOnlyTools); set != nil {
			idx.readOnlyOverrides[srvName] = set
		}
		if set := buildToolOverrideSet(srvName, srv.MutatingTools); set != nil {
			idx.mutatingOverrides[srvName] = set
		}
	}

	// Re-classify all already-indexed tools from their original annotations + new overrides.
	for srvName := range idx.toolsByServer {
		idx.reclassifyServerLocked(srvName)
	}
	idx.dirty = true
}

// SetServerReadOnlyTools configures explicit read-only tool overrides for server
// and re-classifies its already-indexed tools from scratch.
func (idx *Index) SetServerReadOnlyTools(server string, readOnlyTools []string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if set := buildToolOverrideSet(server, readOnlyTools); set != nil {
		idx.readOnlyOverrides[server] = set
	} else {
		delete(idx.readOnlyOverrides, server)
	}

	if _, ok := idx.toolsByServer[server]; ok {
		idx.reclassifyServerLocked(server)
		idx.dirty = true
	}
}

// SetServerMutatingTools configures explicit mutating tool overrides for server
// (highest priority, overriding annotations and heuristics) and re-classifies
// its already-indexed tools from scratch.
func (idx *Index) SetServerMutatingTools(server string, mutatingTools []string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if set := buildToolOverrideSet(server, mutatingTools); set != nil {
		idx.mutatingOverrides[server] = set
	} else {
		delete(idx.mutatingOverrides, server)
	}

	if _, ok := idx.toolsByServer[server]; ok {
		idx.reclassifyServerLocked(server)
		idx.dirty = true
	}
}

// UpsertServerTools replaces the indexed tool list for server, auto-classifying
// read-only/destructive hints and generating crisp TypeScript invocation stubs.
func (idx *Index) UpsertServerTools(server string, tools []*mcp.Tool) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	roOverrides := idx.readOnlyOverrides[server]
	mutOverrides := idx.mutatingOverrides[server]
	entries := make([]ToolEntry, 0, len(tools))
	lookup := make(map[string]ToolEntry, len(tools))
	annMap := make(map[string]toolAnnotationMeta, len(tools))

	for _, t := range tools {
		if t == nil || strings.TrimSpace(t.Name) == "" {
			continue
		}
		name := normalizeToolName(server, t.Name)
		schema := schemaToMap(t.InputSchema)
		meta := extractToolAnnotationMeta(t)
		readOnly, destructive := classifyTool(name, meta, roOverrides, mutOverrides)

		entry := ToolEntry{
			Server:      server,
			Name:        name,
			FullName:    server + "." + name,
			Description: strings.TrimSpace(t.Description),
			InputSchema: schema,
			ReadOnly:    readOnly,
			Destructive: destructive,
		}
		entry.TSStub = generateTSStub(entry)

		entries = append(entries, entry)
		lookup[name] = entry
		annMap[name] = meta
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name < entries[j].Name
	})

	if len(entries) == 0 {
		delete(idx.toolsByServer, server)
		delete(idx.toolLookup, server)
		delete(idx.toolAnnotations, server)
	} else {
		idx.toolsByServer[server] = entries
		idx.toolLookup[server] = lookup
		idx.toolAnnotations[server] = annMap
	}
	idx.dirty = true
}

// UpsertServerResources replaces the indexed resource list for server.
func (idx *Index) UpsertServerResources(server string, resources []*mcp.Resource) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	entries := make([]ResourceEntry, 0, len(resources))
	for _, r := range resources {
		if r == nil || strings.TrimSpace(r.URI) == "" {
			continue
		}
		name := strings.TrimSpace(r.Name)
		if name == "" {
			name = r.URI
		}
		entries = append(entries, ResourceEntry{
			Server:      server,
			URI:         r.URI,
			Name:        name,
			Description: strings.TrimSpace(r.Description),
			MimeType:    strings.TrimSpace(r.MIMEType),
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Name != entries[j].Name {
			return entries[i].Name < entries[j].Name
		}
		return entries[i].URI < entries[j].URI
	})

	if len(entries) == 0 {
		delete(idx.resourcesByServer, server)
	} else {
		idx.resourcesByServer[server] = entries
	}
	idx.dirty = true
}

// RemoveServer removes all indexed tools and resources belonging to server.
func (idx *Index) RemoveServer(server string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	delete(idx.toolsByServer, server)
	delete(idx.toolLookup, server)
	delete(idx.toolAnnotations, server)
	delete(idx.resourcesByServer, server)
	idx.dirty = true
}

// GetTool looks up a single tool by server and tool name (accepting both bare
// "list_issues" and legacy prefixed "github__list_issues" forms).
func (idx *Index) GetTool(server, tool string) (ToolEntry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	byTool, ok := idx.toolLookup[server]
	if !ok {
		return ToolEntry{}, false
	}
	if entry, found := byTool[tool]; found {
		return entry, true
	}
	norm := normalizeToolName(server, tool)
	if entry, found := byTool[norm]; found {
		return entry, true
	}
	return ToolEntry{}, false
}

// ListServers returns sorted server names currently represented in the index.
func (idx *Index) ListServers() []string {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	seen := make(map[string]struct{}, len(idx.toolsByServer)+len(idx.resourcesByServer))
	for s := range idx.toolsByServer {
		seen[s] = struct{}{}
	}
	for s := range idx.resourcesByServer {
		seen[s] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// ListServerTools returns a defensive copy of all indexed tools for server.
func (idx *Index) ListServerTools(server string) []ToolEntry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	src := idx.toolsByServer[server]
	if len(src) == 0 {
		return nil
	}
	out := make([]ToolEntry, len(src))
	copy(out, src)
	return out
}

// AllTools returns all indexed tools across all servers in deterministic order.
func (idx *Index) AllTools() []ToolEntry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	servers := make([]string, 0, len(idx.toolsByServer))
	for s := range idx.toolsByServer {
		servers = append(servers, s)
	}
	sort.Strings(servers)

	var out []ToolEntry
	for _, s := range servers {
		out = append(out, idx.toolsByServer[s]...)
	}
	return out
}

// AllResources returns all indexed resources across all servers in deterministic order.
func (idx *Index) AllResources() []ResourceEntry {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	servers := make([]string, 0, len(idx.resourcesByServer))
	for s := range idx.resourcesByServer {
		servers = append(servers, s)
	}
	sort.Strings(servers)

	var out []ResourceEntry
	for _, s := range servers {
		out = append(out, idx.resourcesByServer[s]...)
	}
	return out
}

// Stats returns counts of distinct indexed servers, tools, and resources.
func (idx *Index) Stats() IndexStats {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	servers := make(map[string]struct{}, len(idx.toolsByServer)+len(idx.resourcesByServer))
	toolsCount := 0
	for s, list := range idx.toolsByServer {
		if len(list) > 0 {
			servers[s] = struct{}{}
			toolsCount += len(list)
		}
	}
	resourcesCount := 0
	for s, list := range idx.resourcesByServer {
		if len(list) > 0 {
			servers[s] = struct{}{}
			resourcesCount += len(list)
		}
	}
	return IndexStats{
		Servers:   len(servers),
		Tools:     toolsCount,
		Resources: resourcesCount,
	}
}

// Search ranks indexed tools and resources using pure-Go Okapi BM25 with Unicode
// case-folding and PT-BR/EN diacritic stripping. An empty or "*" query lists top
// entries deterministically (optionally filtered by serverFilter).
func (idx *Index) Search(query, serverFilter string, limit int) []SearchHit {
	if limit <= 0 {
		limit = 10
	}

	idx.ensureBuilt()

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if len(idx.docs) == 0 {
		return nil
	}

	srvFilter := strings.ToLower(strings.TrimSpace(serverFilter))
	qTrim := strings.TrimSpace(query)

	// Browse mode: empty query or "*" returns entries in deterministic order.
	if qTrim == "" || qTrim == "*" {
		hits := make([]SearchHit, 0, min(limit, len(idx.docs)))
		for _, doc := range idx.docs {
			if srvFilter != "" && strings.ToLower(doc.server) != srvFilter {
				continue
			}
			hits = append(hits, docToSearchHit(doc, 1.0))
			if len(hits) >= limit {
				break
			}
		}
		return hits
	}

	qTokens := tokenize(qTrim)
	if len(qTokens) == 0 {
		return nil
	}
	// Deduplicate query tokens while preserving order.
	seenQ := make(map[string]struct{}, len(qTokens))
	uniqueQ := make([]string, 0, len(qTokens))
	for _, qt := range qTokens {
		if _, ok := seenQ[qt]; !ok {
			seenQ[qt] = struct{}{}
			uniqueQ = append(uniqueQ, qt)
		}
	}

	nDocs := float64(len(idx.docs))
	avgLen := idx.avgLen
	if avgLen <= 0 {
		avgLen = 1.0
	}

	var scored []SearchHit
	for _, doc := range idx.docs {
		if srvFilter != "" && strings.ToLower(doc.server) != srvFilter {
			continue
		}

		var score float64
		for _, qt := range uniqueQ {
			tf := doc.tf[qt]
			df := idx.df[qt]

			// Prefix fallback for partial/inflected tokens (e.g. "issue" -> "issues", "transcrib" -> "transcribe").
			if tf == 0 && len(qt) >= 3 {
				for term, termTF := range doc.tf {
					if strings.HasPrefix(term, qt) || (len(term) >= 4 && strings.HasPrefix(qt, term)) {
						// Discount partial prefix match slightly relative to exact match.
						if termTF*0.75 > tf {
							tf = termTF * 0.75
							if d := idx.df[term]; d > df {
								df = d
							}
						}
					}
				}
			}

			if tf <= 0 {
				continue
			}
			idf := math.Log(1.0 + (nDocs-float64(df)+0.5)/(float64(df)+0.5))
			denom := tf + bm25K1*(1.0-bm25B+bm25B*(doc.docLen/avgLen))
			score += idf * ((tf * (bm25K1 + 1.0)) / denom)
		}

		// Boost exact server or full_name substring match.
		normQ := normalizeText(qTrim)
		if strings.EqualFold(doc.server, normQ) || strings.EqualFold(doc.name, normQ) {
			score += 2.0
		} else if doc.kind == "tool" && strings.EqualFold(doc.tool.FullName, normQ) {
			score += 3.0
		}

		if score > 0 {
			scored = append(scored, docToSearchHit(doc, score))
		}
	}

	sort.Slice(scored, func(i, j int) bool {
		if scored[i].Score != scored[j].Score {
			return scored[i].Score > scored[j].Score
		}
		if scored[i].Server != scored[j].Server {
			return scored[i].Server < scored[j].Server
		}
		return scored[i].Name < scored[j].Name
	})

	if len(scored) > limit {
		scored = scored[:limit]
	}
	return scored
}

func (idx *Index) ensureBuilt() {
	idx.mu.RLock()
	dirty := idx.dirty
	idx.mu.RUnlock()
	if !dirty {
		return
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if !idx.dirty {
		return
	}

	var docs []indexedDoc
	df := make(map[string]int)
	var totalLen float64

	// Deterministic server order.
	srvSet := make(map[string]struct{}, len(idx.toolsByServer)+len(idx.resourcesByServer))
	for s := range idx.toolsByServer {
		srvSet[s] = struct{}{}
	}
	for s := range idx.resourcesByServer {
		srvSet[s] = struct{}{}
	}
	servers := make([]string, 0, len(srvSet))
	for s := range srvSet {
		servers = append(servers, s)
	}
	sort.Strings(servers)

	for _, s := range servers {
		for _, tool := range idx.toolsByServer[s] {
			tf, dLen := buildToolTermFreqs(tool)
			for tok := range tf {
				df[tok]++
			}
			totalLen += dLen
			docs = append(docs, indexedDoc{
				kind:   "tool",
				server: tool.Server,
				name:   tool.Name,
				tool:   tool,
				tf:     tf,
				docLen: dLen,
			})
		}
		for _, res := range idx.resourcesByServer[s] {
			tf, dLen := buildResourceTermFreqs(res)
			for tok := range tf {
				df[tok]++
			}
			totalLen += dLen
			docs = append(docs, indexedDoc{
				kind:     "resource",
				server:   res.Server,
				name:     res.Name,
				resource: res,
				tf:       tf,
				docLen:   dLen,
			})
		}
	}

	idx.docs = docs
	idx.df = df
	if len(docs) > 0 {
		idx.avgLen = totalLen / float64(len(docs))
	} else {
		idx.avgLen = 0
	}
	idx.dirty = false
}

func buildToolTermFreqs(t ToolEntry) (map[string]float64, float64) {
	tf := make(map[string]float64)
	addWeighted := func(s string, weight float64) {
		for _, tok := range tokenize(s) {
			tf[tok] += weight
		}
	}
	addWeighted(t.Server, 3.0)
	addWeighted(t.Name, 3.0)
	addWeighted(t.Description, 2.0)
	if t.InputSchema != nil {
		if props, ok := t.InputSchema["properties"].(map[string]any); ok {
			for propName, propVal := range props {
				addWeighted(propName, 1.0)
				if pm, ok := propVal.(map[string]any); ok {
					if desc, ok := pm["description"].(string); ok {
						addWeighted(desc, 0.5)
					}
				}
			}
		}
	}

	var docLen float64
	for _, w := range tf {
		docLen += w
	}
	return tf, docLen
}

func buildResourceTermFreqs(r ResourceEntry) (map[string]float64, float64) {
	tf := make(map[string]float64)
	addWeighted := func(s string, weight float64) {
		for _, tok := range tokenize(s) {
			tf[tok] += weight
		}
	}
	addWeighted(r.Server, 3.0)
	addWeighted(r.Name, 3.0)
	addWeighted(r.URI, 1.5)
	addWeighted(r.Description, 2.0)

	var docLen float64
	for _, w := range tf {
		docLen += w
	}
	return tf, docLen
}

func docToSearchHit(doc indexedDoc, score float64) SearchHit {
	if doc.kind == "tool" {
		t := doc.tool
		return SearchHit{
			Kind:        "tool",
			Score:       score,
			Server:      t.Server,
			Name:        t.Name,
			FullName:    t.FullName,
			Description: t.Description,
			ReadOnly:    t.ReadOnly,
			Destructive: t.Destructive,
			TSStub:      t.TSStub,
			InputSchema: t.InputSchema,
		}
	}
	r := doc.resource
	return SearchHit{
		Kind:        "resource",
		Score:       score,
		Server:      r.Server,
		Name:        r.Name,
		Description: r.Description,
		URI:         r.URI,
		MimeType:    r.MimeType,
	}
}

// BuildSearchToolsDescription returns the strictly O(1) tool description for search_tools.
// Combined with BuildExecuteDescription, total schema overhead stays fixed (~250-350 tokens)
// regardless of whether 5 or 5,000 upstream tools are indexed.
func BuildSearchToolsDescription() string {
	return "Search indexed upstream MCP tools and resources using BM25 full-text ranking (supports PT-BR/EN, diacritic-insensitive). " +
		"Returns compact TypeScript stubs (server.tool({params}) // [read-only|mutating] description) and resource URIs. " +
		"Pass query=\"*\" with an optional server filter to browse tools on a specific server. Call this first to discover tool names before running execute."
}

// BuildExecuteDescription returns the strictly O(1) tool description for execute.
// Combined with BuildSearchToolsDescription, total schema overhead stays strictly O(1).
func BuildExecuteDescription() string {
	return "Execute a sandboxed JavaScript program that calls discovered upstream MCP tools directly via mcp.<server>.<tool>(args) " +
		"and reads upstream resources via resources.read(server, uri) or cached blobs via blobs.read(path). " +
		"Chain multiple tool calls, filter/join/aggregate data in JS, and return a compact JSON result (large outputs/binaries offload automatically to blobs). " +
		"Read-only calls are TTL-cached; mutating calls automatically invalidate their server's cache. " +
		"Set dry_run: true to preview mutating calls without side effects."
}

var (
	readPrefixes = []string{
		"list_", "get_", "search_", "describe_", "audit_",
		"read_", "fetch_", "find_", "show_", "inspect_",
		"ping_", "health_", "count_", "check_", "view_",
	}
	readExactNames = map[string]bool{
		"list": true, "get": true, "search": true,
		"describe": true, "audit": true, "read": true, "fetch": true,
		"find": true, "show": true, "inspect": true, "lookup": true,
		"look": true, "status": true, "doctor": true, "info": true,
		"health": true, "ping": true, "whoami": true,
	}
	readSuffixes = []string{
		"_list", "_get", "_info", "_status", "_doctor", "_search", "_inspect", "_audit", "_health",
	}
	writePrefixes = []string{
		"create_", "update_", "delete_", "remove_", "post_", "put_",
		"patch_", "send_", "set_", "add_", "insert_", "drop_",
		"write_", "exec_", "run_", "trigger_", "publish_", "archive_",
		"close_", "merge_", "assign_", "cancel_", "revoke_", "submit_",
		"edit_", "apply_", "discard_",
	}
	mutatingVerbTokens = map[string]bool{
		"create": true, "delete": true, "remove": true, "update": true,
		"set": true, "put": true, "post": true, "write": true,
		"reset": true, "clear": true, "drop": true, "run": true,
		"exec": true, "execute": true, "apply": true, "import": true,
		"export": true, "render": true, "send": true, "trim": true,
		"merge": true, "add": true, "edit": true, "modify": true,
		"kill": true, "stop": true, "start": true, "restart": true,
		"promote": true, "drain": true,
	}
)

func extractToolAnnotationMeta(tool *mcp.Tool) toolAnnotationMeta {
	if tool == nil || tool.Annotations == nil {
		return toolAnnotationMeta{}
	}
	return toolAnnotationMeta{
		readOnlyHint:    tool.Annotations.ReadOnlyHint,
		destructiveHint: tool.Annotations.DestructiveHint != nil && *tool.Annotations.DestructiveHint,
	}
}

func extractToolNameTokens(raw string) []string {
	var tokens []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	var prevLower bool
	for _, r := range raw {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			isUpper := unicode.IsUpper(r)
			if isUpper && prevLower {
				flush()
			}
			lr := unicode.ToLower(r)
			cur.WriteRune(lr)
			prevLower = !isUpper && unicode.IsLetter(r)
		} else {
			flush()
			prevLower = false
		}
	}
	flush()
	return tokens
}

func classifyTool(normName string, meta toolAnnotationMeta, readOnlyOverrides, mutatingOverrides map[string]struct{}) (readOnly, destructive bool) {
	destructive = meta.destructiveHint
	lowerName := strings.ToLower(normName)

	// Highest priority: explicit mutating_tools override forces ReadOnly = false.
	if mutatingOverrides != nil {
		if _, ok := mutatingOverrides[lowerName]; ok {
			return false, destructive
		}
	}

	if readOnlyOverrides != nil {
		if _, ok := readOnlyOverrides[lowerName]; ok {
			return true, destructive
		}
	}

	if meta.readOnlyHint {
		return true, destructive
	}
	if destructive {
		return false, true
	}

	rawBase := normName
	if idx := strings.LastIndex(rawBase, "/"); idx >= 0 {
		rawBase = rawBase[idx+1:]
	}
	if idx := strings.LastIndex(rawBase, ":"); idx >= 0 {
		rawBase = rawBase[idx+1:]
	}

	tokens := extractToolNameTokens(rawBase)
	if len(tokens) == 0 {
		return false, destructive
	}
	for _, tok := range tokens {
		if mutatingVerbTokens[tok] {
			return false, destructive
		}
	}

	base := strings.Join(tokens, "_")
	for _, wp := range writePrefixes {
		if strings.HasPrefix(base, wp) {
			return false, destructive
		}
	}
	if readExactNames[base] {
		return true, destructive
	}
	for _, rp := range readPrefixes {
		if strings.HasPrefix(base, rp) {
			return true, destructive
		}
	}
	for _, rs := range readSuffixes {
		if strings.HasSuffix(base, rs) {
			return true, destructive
		}
	}
	return false, destructive
}

func normalizeToolName(server, raw string) string {
	s := strings.TrimSpace(raw)
	if server != "" {
		prefix := server + "__"
		if strings.HasPrefix(s, prefix) && len(s) > len(prefix) {
			s = s[len(prefix):]
		}
	}
	return s
}

func generateTSStub(entry ToolEntry) string {
	var b strings.Builder
	b.WriteString(entry.FullName)
	b.WriteByte('(')

	if entry.InputSchema != nil {
		if props, ok := entry.InputSchema["properties"].(map[string]any); ok && len(props) > 0 {
			reqSet := extractRequiredSet(entry.InputSchema)

			reqKeys := make([]string, 0, len(reqSet))
			optKeys := make([]string, 0, len(props))
			for k := range props {
				if reqSet[k] {
					reqKeys = append(reqKeys, k)
				} else {
					optKeys = append(optKeys, k)
				}
			}
			sort.Strings(reqKeys)
			sort.Strings(optKeys)
			ordered := append(reqKeys, optKeys...)

			b.WriteByte('{')
			shown := len(ordered)
			truncated := false
			if shown > maxStubProps {
				shown = maxStubProps
				truncated = true
			}
			for i := 0; i < shown; i++ {
				if i > 0 {
					b.WriteString(", ")
				}
				k := ordered[i]
				b.WriteString(k)
				if !reqSet[k] {
					b.WriteByte('?')
				}
				b.WriteString(": ")
				b.WriteString(jsonSchemaToTSType(props[k]))
			}
			if truncated {
				b.WriteString(fmt.Sprintf(", ...+%d", len(ordered)-shown))
			}
			b.WriteByte('}')
		}
	}

	b.WriteString(") // ")
	switch {
	case entry.ReadOnly:
		b.WriteString("[read-only]")
	case entry.Destructive:
		b.WriteString("[destructive]")
	default:
		b.WriteString("[mutating]")
	}

	if desc := compactDescription(entry.Description, maxStubDescRunes); desc != "" {
		b.WriteByte(' ')
		b.WriteString(desc)
	}
	return b.String()
}

func extractRequiredSet(schema map[string]any) map[string]bool {
	req := make(map[string]bool)
	switch raw := schema["required"].(type) {
	case []any:
		for _, item := range raw {
			if s, ok := item.(string); ok && s != "" {
				req[s] = true
			}
		}
	case []string:
		for _, s := range raw {
			if s != "" {
				req[s] = true
			}
		}
	}
	return req
}

func jsonSchemaToTSType(prop any) string {
	pm, ok := prop.(map[string]any)
	if !ok {
		return "any"
	}
	if enumRaw, ok := pm["enum"].([]any); ok && len(enumRaw) > 0 {
		limit := min(len(enumRaw), maxStubEnumDisplay)
		parts := make([]string, 0, limit)
		for i := 0; i < limit; i++ {
			if s, ok := enumRaw[i].(string); ok {
				parts = append(parts, fmt.Sprintf("%q", s))
			} else {
				parts = append(parts, fmt.Sprint(enumRaw[i]))
			}
		}
		res := strings.Join(parts, " | ")
		if len(enumRaw) > limit {
			res += " | ..."
		}
		return res
	}
	typ, _ := pm["type"].(string)
	switch typ {
	case "string":
		return "string"
	case "integer", "number":
		return "number"
	case "boolean":
		return "boolean"
	case "object":
		return "object"
	case "array":
		if items, ok := pm["items"]; ok {
			itemType := jsonSchemaToTSType(items)
			if strings.Contains(itemType, " ") {
				return "(" + itemType + ")[]"
			}
			return itemType + "[]"
		}
		return "any[]"
	default:
		return "any"
	}
}

func compactDescription(desc string, maxRunes int) string {
	s := strings.Join(strings.Fields(strings.TrimSpace(desc)), " ")
	if s == "" {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return strings.TrimRight(string(runes[:maxRunes-3]), " ,;:") + "..."
}

func schemaToMap(schema any) map[string]any {
	if schema == nil {
		return nil
	}
	switch v := schema.(type) {
	case map[string]any:
		return v
	case json.RawMessage:
		var m map[string]any
		if json.Unmarshal(v, &m) == nil {
			return m
		}
	case []byte:
		var m map[string]any
		if json.Unmarshal(v, &m) == nil {
			return m
		}
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil
		}
		var m map[string]any
		if json.Unmarshal(b, &m) == nil {
			return m
		}
	}
	return nil
}

// tokenize splits text into normalized lowercase ASCII-folded tokens,
// stripping PT-BR/EN diacritics (including unicode.Mn combining marks) and
// splitting camelCase / snake_case / punctuation boundaries.
func tokenize(s string) []string {
	var tokens []string
	var cur strings.Builder

	flush := func() {
		if cur.Len() > 0 {
			tok := cur.String()
			if len(tok) >= 2 || (len(tok) == 1 && tok[0] >= '0' && tok[0] <= '9') {
				tokens = append(tokens, tok)
			}
			cur.Reset()
		}
	}

	var prevLower bool
	for _, r := range s {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		isUpper := unicode.IsUpper(r)
		folded := foldRune(r)
		if (folded >= 'a' && folded <= 'z') || (folded >= '0' && folded <= '9') {
			if isUpper && prevLower {
				flush()
			}
			cur.WriteRune(folded)
			prevLower = !isUpper && folded >= 'a' && folded <= 'z'
		} else {
			flush()
			prevLower = false
		}
	}
	flush()
	return tokens
}

func normalizeText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		b.WriteRune(foldRune(r))
	}
	return b.String()
}

func foldRune(r rune) rune {
	r = unicode.ToLower(r)
	if mapped, ok := latinFoldMap[r]; ok {
		return mapped
	}
	return r
}

var latinFoldMap = map[rune]rune{
	'á': 'a', 'à': 'a', 'â': 'a', 'ã': 'a', 'ä': 'a', 'å': 'a', 'ā': 'a', 'ă': 'a', 'ą': 'a',
	'é': 'e', 'è': 'e', 'ê': 'e', 'ë': 'e', 'ē': 'e', 'ĕ': 'e', 'ė': 'e', 'ę': 'e', 'ě': 'e',
	'í': 'i', 'ì': 'i', 'î': 'i', 'ï': 'i', 'ĩ': 'i', 'ī': 'i', 'ĭ': 'i', 'į': 'i',
	'ó': 'o', 'ò': 'o', 'ô': 'o', 'õ': 'o', 'ö': 'o', 'ø': 'o', 'ō': 'o', 'ŏ': 'o', 'ő': 'o',
	'ú': 'u', 'ù': 'u', 'û': 'u', 'ü': 'u', 'ũ': 'u', 'ū': 'u', 'ŭ': 'u', 'ů': 'u', 'ű': 'u', 'ų': 'u',
	'ç': 'c', 'ć': 'c', 'ĉ': 'c', 'ċ': 'c', 'č': 'c',
	'ñ': 'n', 'ń': 'n', 'ņ': 'n', 'ň': 'n',
	'ý': 'y', 'ÿ': 'y', 'ŷ': 'y',
	'š': 's', 'ś': 's', 'ŝ': 's', 'ş': 's',
	'ž': 'z', 'ź': 'z', 'ż': 'z',
	'ř': 'r', 'ŕ': 'r', 'ŗ': 'r',
	'ł': 'l', 'ĺ': 'l', 'ļ': 'l', 'ľ': 'l',
	'đ': 'd', 'ď': 'd', 'ť': 't', 'ţ': 't', 'ğ': 'g',
}
