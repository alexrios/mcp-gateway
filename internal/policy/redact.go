package policy

import (
	"fmt"
	"regexp"
	"strings"
)

// RedactedPlaceholder replaces matched secret values in scrubbed strings and maps.
const RedactedPlaceholder = "[REDACTED]"

type redactRule struct {
	re          *regexp.Regexp
	replacement string
}

// Redactor scrubs known secret formats and user-supplied patterns from text and
// structured maps before logging or persisting telemetry. Safe for concurrent use.
type Redactor struct {
	rules []redactRule
}

var builtinRedactSpecs = []struct {
	pattern     string
	replacement string
}{
	// PEM private key blocks.
	{
		pattern:     `(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`,
		replacement: RedactedPlaceholder,
	},
	// HTTP Bearer authorization tokens.
	{
		pattern:     `(?i)\b(Bearer\s+)[A-Za-z0-9\-._~+/]+=*`,
		replacement: "${1}" + RedactedPlaceholder,
	},
	// GitHub personal access tokens & fine-grained PATs.
	{
		pattern:     `\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b`,
		replacement: RedactedPlaceholder,
	},
	{
		pattern:     `\bgithub_pat_[A-Za-z0-9_]{20,}\b`,
		replacement: RedactedPlaceholder,
	},
	// AWS Access Key IDs & Secret Access Key assignments.
	{
		pattern:     `\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b`,
		replacement: RedactedPlaceholder,
	},
	{
		pattern:     `(?i)(aws_secret_access_key\s*[:=]\s*["']?)[A-Za-z0-9/+=]{30,}(["']?)`,
		replacement: "${1}" + RedactedPlaceholder + "${2}",
	},
	// Anthropic API keys (must precede generic OpenAI sk- rule).
	{
		pattern:     `\bsk-ant-[A-Za-z0-9\-_]{16,}\b`,
		replacement: RedactedPlaceholder,
	},
	// OpenAI API keys (classic sk- and scoped sk-proj- / sk-svcacct- / sk-live-).
	{
		pattern:     `\bsk-(?:proj-|svcacct-|live-|test-)?[A-Za-z0-9\-_]{20,}\b`,
		replacement: RedactedPlaceholder,
	},
	// Slack bot/user/app tokens.
	{
		pattern:     `\bxox[baprs]-[A-Za-z0-9\-]{10,}\b`,
		replacement: RedactedPlaceholder,
	},
	// Generic key=value / key: value secret assignments.
	{
		pattern:     `(?i)((?:api[_-]?key|secret[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|password|passwd|private[_-]?key|secret)\s*[:=]\s*["']?)([^\s"',;}\]]{6,})(["']?)`,
		replacement: "${1}" + RedactedPlaceholder + "${3}",
	},
}

var sensitiveKeySubstrings = []string{
	"password",
	"passwd",
	"secret",
	"token",
	"api_key",
	"apikey",
	"authorization",
	"private_key",
	"access_key",
	"credential",
	"cookie",
}

// NewRedactor compiles built-in secret scrubbers plus any user-supplied regex patterns.
func NewRedactor(customPatterns []string) (*Redactor, error) {
	rules := make([]redactRule, 0, len(builtinRedactSpecs)+len(customPatterns))
	for _, spec := range builtinRedactSpecs {
		re, err := regexp.Compile(spec.pattern)
		if err != nil {
			return nil, fmt.Errorf("compile builtin redact pattern %q: %w", spec.pattern, err)
		}
		rules = append(rules, redactRule{re: re, replacement: spec.replacement})
	}
	for _, pat := range customPatterns {
		if strings.TrimSpace(pat) == "" {
			continue
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("compile custom redact pattern %q: %w", pat, err)
		}
		rules = append(rules, redactRule{re: re, replacement: RedactedPlaceholder})
	}
	return &Redactor{rules: rules}, nil
}

// DefaultRedactor returns a Redactor initialized with only the built-in secret patterns.
func DefaultRedactor() *Redactor {
	r, err := NewRedactor(nil)
	if err != nil {
		panic(err)
	}
	return r
}

// RedactString scrubs all matching secret patterns from s.
func (r *Redactor) RedactString(s string) string {
	if r == nil || s == "" {
		return s
	}
	out := s
	for _, rule := range r.rules {
		out = rule.re.ReplaceAllString(out, rule.replacement)
	}
	return out
}

// RedactMap returns a deep-copied map with all secret string values and sensitive
// keys scrubbed. The input map is never mutated.
func (r *Redactor) RedactMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if isSensitiveKey(k) {
			out[k] = r.redactSensitiveValue(v)
			continue
		}
		out[k] = r.redactValue(v)
	}
	return out
}

func (r *Redactor) redactSensitiveValue(v any) any {
	switch val := v.(type) {
	case nil:
		return nil
	case string:
		if val == "" {
			return ""
		}
		return RedactedPlaceholder
	case map[string]any:
		return r.RedactMap(val)
	case []any:
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = r.redactSensitiveValue(item)
		}
		return cp
	case []string:
		cp := make([]string, len(val))
		for i, item := range val {
			if item == "" {
				cp[i] = ""
			} else {
				cp[i] = RedactedPlaceholder
			}
		}
		return cp
	default:
		return RedactedPlaceholder
	}
}

func (r *Redactor) redactValue(v any) any {
	switch val := v.(type) {
	case string:
		return r.RedactString(val)
	case map[string]any:
		return r.RedactMap(val)
	case []any:
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = r.redactValue(item)
		}
		return cp
	case []string:
		cp := make([]string, len(val))
		for i, item := range val {
			cp[i] = r.RedactString(item)
		}
		return cp
	case []map[string]any:
		cp := make([]map[string]any, len(val))
		for i, item := range val {
			cp[i] = r.RedactMap(item)
		}
		return cp
	default:
		return val
	}
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	for _, sub := range sensitiveKeySubstrings {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	return false
}
