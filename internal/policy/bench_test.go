package policy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
)

var benchErr error
var benchStr string
var benchMap map[string]any

func makeClean16KBString() string {
	chunk := `{"id":1015,"repo":"core-platform","service":"auth-service","priority":"P0","state":"open","comments_count":8,"body":"Customer reports database replication lag on sa-east-1a primary cluster node."}` + "\n"
	var sb strings.Builder
	for sb.Len() < 16*1024 {
		sb.WriteString(chunk)
	}
	return sb.String()[:16*1024]
}

func makeDirty16KBString() string {
	base := makeClean16KBString()
	return "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig123456 " +
		"token=ghp_1234567890abcdefghijklmnop " +
		"key=AKIAIOSFODNN7EXAMPLE " +
		base[:len(base)-120]
}

func makeMap16KB() map[string]any {
	items := make([]any, 60)
	for i := range items {
		items[i] = map[string]any{
			"id":          1000 + i,
			"service":     "auth-service",
			"priority":    "P1",
			"state":       "open",
			"environment": "sa-east-1a-prod",
			"summary":     "Service latency elevated on primary cluster shard; monitor replication lag carefully.",
		}
	}
	return map[string]any{
		"repo":   "core-platform",
		"total":  len(items),
		"cursor": "eyJwYWdlIjoxLCJsaW1pdCI6NjB9",
		"items":  items,
	}
}

func BenchmarkPolicy_EvaluateTool_AllowReadOnly(b *testing.B) {
	eng := NewEngine(manifest.PolicyConfig{DefaultAction: "allow"})
	srvCfg := manifest.UpstreamServer{Policy: "allow"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchErr = eng.EvaluateTool("github", "list_issues", true, srvCfg, false, false)
	}
}

func BenchmarkPolicy_EvaluateTool_DenyList10(b *testing.B) {
	eng := NewEngine(manifest.PolicyConfig{DefaultAction: "allow"})
	srvCfg := manifest.UpstreamServer{
		Policy: "allow",
		DenyTools: []string{
			"delete_repo", "force_push", "drop_database", "destroy_cluster",
			"revoke_key", "purge_cache", "wipe_bucket", "terminate_instance",
			"delete_user", "archive_org",
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchErr = eng.EvaluateTool("github", "list_issues", true, srvCfg, false, false)
	}
}

func BenchmarkRedact_String_Clean100B(b *testing.B) {
	r := DefaultRedactor()
	s := "sandbox: upstream call github.list_issues succeeded in 12.4ms (repo=core-platform, state=open, count=24)"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchStr = r.RedactString(s)
	}
}

func BenchmarkRedact_String_Clean16KB(b *testing.B) {
	r := DefaultRedactor()
	s := makeClean16KBString()
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchStr = r.RedactString(s)
	}
}

func BenchmarkRedact_String_Dirty16KB(b *testing.B) {
	r := DefaultRedactor()
	s := makeDirty16KBString()
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchStr = r.RedactString(s)
	}
}

func BenchmarkRedact_Map_Clean16KB(b *testing.B) {
	r := DefaultRedactor()
	m := makeMap16KB()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchMap = r.RedactMap(m)
	}
}

func BenchmarkPolicy_SafeJoin(b *testing.B) {
	base := b.TempDir()
	rel := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.json"
	if err := os.WriteFile(filepath.Join(base, rel), []byte("{}"), 0o600); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := SafeJoin(base, rel)
		if err != nil {
			b.Fatal(err)
		}
		benchStr = p
	}
}
