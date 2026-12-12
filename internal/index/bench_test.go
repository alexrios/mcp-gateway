package index

import (
	"fmt"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var benchHits []SearchHit
var benchToolEntry ToolEntry
var benchIndexStats IndexStats

func generateSyntheticTools(serverCount, toolsPerServer int) map[string][]*mcp.Tool {
	verbs := []string{"list", "get", "search", "create", "update", "delete", "audit", "inspect", "describe", "fetch"}
	nouns := []string{"issues", "tasks", "alerts", "deployments", "incidents", "metrics", "logs", "pipelines", "clusters", "secrets"}
	out := make(map[string][]*mcp.Tool, serverCount)
	for s := 0; s < serverCount; s++ {
		srv := fmt.Sprintf("svc_%02d", s)
		list := make([]*mcp.Tool, 0, toolsPerServer)
		for t := 0; t < toolsPerServer; t++ {
			verb := verbs[t%len(verbs)]
			noun := nouns[(t/len(verbs)+s)%len(nouns)]
			name := fmt.Sprintf("%s_%s_%02d", verb, noun, t)
			list = append(list, &mcp.Tool{
				Name:        name,
				Description: fmt.Sprintf("%s %s across production cluster %s with pagination, filtering and status inspection", verb, noun, srv),
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"namespace": map[string]any{"type": "string", "description": "Target Kubernetes or service namespace"},
						"state":     map[string]any{"type": "string", "description": "Filter by active, open, or blocked status"},
						"limit":     map[string]any{"type": "integer", "description": "Maximum records to return"},
					},
					"required": []string{"namespace"},
				},
			})
		}
		out[srv] = list
	}
	return out
}

func buildPopulatedIndex(serverCount, toolsPerServer int) *Index {
	idx := New()
	catalog := generateSyntheticTools(serverCount, toolsPerServer)
	for srv, tools := range catalog {
		idx.UpsertServerTools(srv, tools)
	}
	// Trigger initial build before benchmark loop.
	_ = idx.Search("issues", "", 10)
	return idx
}

func BenchmarkIndex_Search_50Tools(b *testing.B) {
	idx := buildPopulatedIndex(5, 10)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchHits = idx.Search("production alerts kubernetes", "", 10)
	}
}

func BenchmarkIndex_Search_500Tools(b *testing.B) {
	idx := buildPopulatedIndex(20, 25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchHits = idx.Search("production alerts kubernetes", "", 10)
	}
}

func BenchmarkIndex_Search_500Tools_PrefixFallback(b *testing.B) {
	idx := buildPopulatedIndex(20, 25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Tokens not matching exact keys trigger the O(terms) prefix fallback scan per doc.
		benchHits = idx.Search("depl incid kubernet", "", 10)
	}
}

func BenchmarkIndex_Build_500Tools(b *testing.B) {
	catalog := generateSyntheticTools(20, 25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := New()
		for srv, tools := range catalog {
			idx.UpsertServerTools(srv, tools)
		}
		benchHits = idx.Search("alerts", "", 10)
	}
}

func BenchmarkIndex_GetTool_500Tools(b *testing.B) {
	idx := buildPopulatedIndex(20, 25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e, ok := idx.GetTool("svc_10", "list_issues_00")
		if !ok {
			b.Fatal("tool not found")
		}
		benchToolEntry = e
	}
}

func BenchmarkIndex_Stats_500Tools(b *testing.B) {
	idx := buildPopulatedIndex(20, 25)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchIndexStats = idx.Stats()
	}
}
