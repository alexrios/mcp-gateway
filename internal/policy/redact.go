package policy

import (
	"fmt"
	"math/bits"
	"regexp"
	"strings"
)

// RedactedPlaceholder replaces matched secret values in scrubbed strings and maps.
const RedactedPlaceholder = "[REDACTED]"

// RedactedError is implemented by errors whose message has already been scrubbed
// by a Redactor, allowing downstream layers (sandbox, server, telemetry) to skip
// redundant re-redaction passes.
type RedactedError interface {
	error
	IsRedacted() bool
}

type redactRule struct {
	re          *regexp.Regexp
	replacement string
}

// Redactor scrubs known secret formats and user-supplied patterns from text and
// structured maps before logging or persisting telemetry. Safe for concurrent use.
type Redactor struct {
	custom []redactRule
}

var builtinRedactSpecs = []struct {
	pattern     string
	replacement string
}{
	// 0: PEM private key blocks.
	{
		pattern:     `(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`,
		replacement: RedactedPlaceholder,
	},
	// 1: HTTP Bearer authorization tokens.
	{
		pattern:     `(?i)\b(Bearer\s+)[A-Za-z0-9\-._~+/]+=*`,
		replacement: "${1}" + RedactedPlaceholder,
	},
	// 2: GitHub personal access tokens (classic).
	{
		pattern:     `\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b`,
		replacement: RedactedPlaceholder,
	},
	// 3: GitHub fine-grained PATs.
	{
		pattern:     `\bgithub_pat_[A-Za-z0-9_]{20,}\b`,
		replacement: RedactedPlaceholder,
	},
	// 4: AWS Access Key IDs.
	{
		pattern:     `\b(?:AKIA|ASIA|ABIA|ACCA)[0-9A-Z]{16}\b`,
		replacement: RedactedPlaceholder,
	},
	// 5: AWS Secret Access Key assignments.
	{
		pattern:     `(?i)(aws_secret_access_key\s*[:=]\s*["']?)[A-Za-z0-9/+=]{30,}(["']?)`,
		replacement: "${1}" + RedactedPlaceholder + "${2}",
	},
	// 6: Anthropic API keys (must precede generic OpenAI sk- rule).
	{
		pattern:     `\bsk-ant-[A-Za-z0-9\-_]{16,}\b`,
		replacement: RedactedPlaceholder,
	},
	// 7: OpenAI API keys (classic sk- and scoped sk-proj- / sk-svcacct- / sk-live-).
	{
		pattern:     `\bsk-(?:proj-|svcacct-|live-|test-)?[A-Za-z0-9\-_]{20,}\b`,
		replacement: RedactedPlaceholder,
	},
	// 8: Slack bot/user/app tokens.
	{
		pattern:     `\bxox[baprs]-[A-Za-z0-9\-]{10,}\b`,
		replacement: RedactedPlaceholder,
	},
	// 9: Generic key=value / key: value secret assignments.
	{
		pattern:     `(?i)((?:api[_-]?key|secret[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|password|passwd|private[_-]?key|secret)\s*[:=]\s*["']?)([^\s"',;}\]]{6,})(["']?)`,
		replacement: "${1}" + RedactedPlaceholder + "${3}",
	},
}

// Built-in rule bitmask positions matching builtinRedactSpecs indices 0..9.
const (
	maskPEM uint16 = 1 << iota
	maskBearer
	maskGHClassic
	maskGHFine
	maskAWSKeyID
	maskAWSSecret
	maskAnthropic
	maskOpenAI
	maskSlack
	maskGenericKV
)

// Trigger byte classes for the single-pass prefilter lookup table.
const (
	trigPEM        uint8 = 1 << 0 // 'B' (inside "-----BEGIN ")
	trigBearer     uint8 = 1 << 1 // 'B', 'b' (case-insensitive "Bearer")
	trigUnderscore uint8 = 1 << 2 // '_' (inside "gh[pousr]_" and "github_pat_")
	trigAWSKeyID   uint8 = 1 << 3 // 'A' (inside "AKIA"/"ASIA"/"ABIA"/"ACCA")
	trigKV         uint8 = 1 << 4 // ':', '=' (inside AWS secret & generic KV rules)
	trigSK         uint8 = 1 << 5 // 'k' (inside "sk-" and "sk-ant-")
	trigSlack      uint8 = 1 << 6 // 'x' (inside "xox[baprs]-")
)

var triggerLUT = [256]uint8{
	'B': trigPEM | trigBearer,
	'b': trigBearer,
	'_': trigUnderscore,
	'A': trigAWSKeyID,
	':': trigKV,
	'=': trigKV,
	'k': trigSK,
	'x': trigSlack,
}

var triggerBitLUT = [256]uint8{
	'B': 1,
	'b': 1,
	'_': 1,
	'A': 1,
	':': 1,
	'=': 1,
	'k': 1,
	'x': 1,
}

// Last-byte classes immediately preceding \s*[:=] for rules 5 and 9.
// None of {y, n, t, d} fold to non-ASCII runes under Go unicode.SimpleFold.
const (
	kvClassY  uint8 = 1
	kvClassN  uint8 = 2
	kvClassT  uint8 = 3
	kvClassD  uint8 = 4
	kvClassWS uint8 = 5
)

var kvLastByteLUT = [256]uint8{
	'y':  kvClassY,
	'Y':  kvClassY,
	'n':  kvClassN,
	'N':  kvClassN,
	't':  kvClassT,
	'T':  kvClassT,
	'd':  kvClassD,
	'D':  kvClassD,
	' ':  kvClassWS,
	'\t': kvClassWS,
	'\n': kvClassWS,
	'\r': kvClassWS,
	'\f': kvClassWS,
}

var (
	builtinRules    []redactRule
	defaultRedactor *Redactor
)

func init() {
	builtinRules = make([]redactRule, len(builtinRedactSpecs))
	for i, spec := range builtinRedactSpecs {
		builtinRules[i] = redactRule{
			re:          regexp.MustCompile(spec.pattern),
			replacement: spec.replacement,
		}
	}
	defaultRedactor = &Redactor{}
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

// NewRedactor compiles user-supplied regex patterns on top of the precompiled
// built-in secret scrubbers.
func NewRedactor(customPatterns []string) (*Redactor, error) {
	if len(customPatterns) == 0 {
		return defaultRedactor, nil
	}
	var custom []redactRule
	for _, pat := range customPatterns {
		if strings.TrimSpace(pat) == "" {
			continue
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return nil, fmt.Errorf("compile custom redact pattern %q: %w", pat, err)
		}
		if custom == nil {
			custom = make([]redactRule, 0, len(customPatterns))
		}
		custom = append(custom, redactRule{re: re, replacement: RedactedPlaceholder})
	}
	if len(custom) == 0 {
		return defaultRedactor, nil
	}
	return &Redactor{custom: custom}, nil
}

// DefaultRedactor returns a shared Redactor configured with the built-in secret patterns.
func DefaultRedactor() *Redactor {
	return defaultRedactor
}

// RedactString scrubs all matching secret patterns from s.
//
// A sound single-pass byte prefilter identifies the subset of built-in patterns
// whose mandatory literal triggers appear in s, avoiding all 10 regex passes on
// clean strings with mathematically zero false negatives.
func (r *Redactor) RedactString(s string) string {
	if r == nil || s == "" {
		return s
	}
	out := s
	if mask := scanBuiltinTriggers(s); mask != 0 {
		for mask != 0 {
			idx := bits.TrailingZeros16(mask)
			rule := builtinRules[idx]
			if rule.re.MatchString(out) {
				out = rule.re.ReplaceAllString(out, rule.replacement)
			}
			mask &^= 1 << idx
		}
	}
	for _, rule := range r.custom {
		if rule.re.MatchString(out) {
			out = rule.re.ReplaceAllString(out, rule.replacement)
		}
	}
	return out
}

// scanBuiltinTriggers performs a single-pass byte scan over s and returns a
// bitmask of built-in rules (indices 0..9) that could possibly match s.
//
// Soundness proof sketch:
//   - Minimum possible match length across all 10 built-in rules is 8 bytes ("Bearer a").
//   - Under Go RE2 (?i) unicode.SimpleFold, the ONLY non-ASCII runes that fold to ASCII
//     letters are U+212A ('K' -> 'k'/'K') and U+017F ('ſ' -> 's'/'S'). All other ASCII
//     letters match strictly via ASCII case folding (b|0x20), and \s matches strictly
//     {' ', '\t', '\n', '\r', '\f'}.
//   - Every rule 0..9 has a mandatory anchor byte in triggerLUT; checkTriggerAt verifies
//     only necessary conditions (with explicit U+212A/U+017F handling in matchKeywordBack).
//   - Earlier replacements insert "[REDACTED]" (bounded by '[' and ']') and have minimum
//     match length >= 8 > 6, so no earlier replacement can synthesize a new match for a
//     later rule whose trigger was absent from the original s.
func scanBuiltinTriggers(s string) uint16 {
	n := len(s)
	if n < 8 {
		return 0
	}
	var mask uint16
	i := 0
	// Prologue: bytes 0..5 (pos < 6 cannot trigger KV rules 5/9).
	for ; i < 6; i++ {
		if b := triggerLUT[s[i]]; b != 0 {
			mask |= checkTriggerAt(s, i, b)
		}
	}
	// Main 8-byte unrolled loop: pos = i+k satisfies pos >= 6 and pos+7 <= n
	// for every byte in w, eliminating per-byte bounds checks and using a packed
	// 8-bit trigger mask with TZCNT plus inlined fast-rejects for JSON ':', 'b', '_'.
	limit := n - 14
	for ; i <= limit; i += 8 {
		w := s[i : i+8]
		m := triggerBitLUT[w[0]] |
			triggerBitLUT[w[1]]<<1 |
			triggerBitLUT[w[2]]<<2 |
			triggerBitLUT[w[3]]<<3 |
			triggerBitLUT[w[4]]<<4 |
			triggerBitLUT[w[5]]<<5 |
			triggerBitLUT[w[6]]<<6 |
			triggerBitLUT[w[7]]<<7
		for m != 0 {
			k := bits.TrailingZeros8(m)
			m &^= 1 << k
			pos := i + k
			c := w[k]
			if c == ':' {
				if kvLastByteLUT[s[pos-1]] != 0 {
					mask |= checkKVTrigger(s, pos)
				}
			} else if c == 'b' {
				if (s[pos+1] | 0x20) == 'e' {
					mask |= checkTriggerAt(s, pos, trigBearer)
				}
			} else if c == '_' {
				if s[pos-2] == 'h' || s[pos-1] == 'b' {
					mask |= checkTriggerAt(s, pos, trigUnderscore)
				}
			} else {
				mask |= checkTriggerAt(s, pos, triggerLUT[c])
			}
		}
	}
	for ; i < n; i++ {
		if b := triggerLUT[s[i]]; b != 0 {
			mask |= checkTriggerAt(s, i, b)
		}
	}
	return mask
}

func checkTriggerAt(s string, i int, trig uint8) uint16 {
	n := len(s)
	// Fast path for ':' and '=' (most common trigger in JSON payloads).
	if trig == trigKV {
		if i < 6 || i+7 > n {
			return 0
		}
		if kvLastByteLUT[s[i-1]] == 0 {
			return 0
		}
		return checkKVTrigger(s, i)
	}
	var mask uint16
	if trig&trigBearer != 0 {
		if i+8 <= n &&
			(s[i+1]|0x20) == 'e' &&
			(s[i+2]|0x20) == 'a' &&
			(s[i+3]|0x20) == 'r' &&
			(s[i+4]|0x20) == 'e' &&
			(s[i+5]|0x20) == 'r' &&
			isRegexWhitespace(s[i+6]) {
			mask |= maskBearer
		}
		if trig&trigPEM != 0 && i >= 5 && i+6 <= n && s[i-1] == '-' && s[i-5:i+6] == "-----BEGIN " {
			mask |= maskPEM
		}
		return mask
	}
	if trig == trigUnderscore {
		if i >= 3 && i+21 <= n && s[i-3] == 'g' && s[i-2] == 'h' {
			switch s[i-1] {
			case 'p', 'o', 'u', 's', 'r':
				mask |= maskGHClassic
			}
		}
		if i >= 6 && i+25 <= n && s[i-1] == 'b' && s[i-6:i+5] == "github_pat_" {
			mask |= maskGHFine
		}
		return mask
	}
	if trig == trigAWSKeyID {
		if i+20 <= n && s[i+3] == 'A' {
			if (s[i+2] == 'I' && (s[i+1] == 'K' || s[i+1] == 'S' || s[i+1] == 'B')) ||
				(s[i+1] == 'C' && s[i+2] == 'C') {
				mask |= maskAWSKeyID
			}
		}
		return mask
	}
	if trig == trigSK {
		if i >= 1 && i+22 <= n && s[i-1] == 's' && s[i+1] == '-' {
			mask |= maskOpenAI
			if s[i+2] == 'a' && s[i+3] == 'n' && s[i+4] == 't' && s[i+5] == '-' {
				mask |= maskAnthropic
			}
		}
		return mask
	}
	if trig == trigSlack {
		if i+15 <= n && s[i+1] == 'o' && s[i+2] == 'x' && s[i+4] == '-' {
			switch s[i+3] {
			case 'b', 'a', 'p', 'r', 's':
				mask |= maskSlack
			}
		}
		return mask
	}
	return mask
}

func checkKVTrigger(s string, i int) uint16 {
	j := i - 1
	c := kvLastByteLUT[s[j]]
	if c == kvClassWS {
		j--
		for j >= 5 && isRegexWhitespace(s[j]) {
			j--
		}
		if j < 5 {
			return 0
		}
		c = kvLastByteLUT[s[j]]
		if c == 0 || c == kvClassWS {
			return 0
		}
	}
	switch c {
	case kvClassY: // aws_secret_access_key, api[_-]?key, secret[_-]?key, private[_-]?key
		if s[j-1]|0x20 != 'e' {
			return 0
		}
		p, ok := matchKeywordBack(s, j-1, "k")
		if !ok {
			return 0
		}
		var mask uint16
		if i+31 <= len(s) {
			if _, ok := matchKeywordBack(s, p, "aws_secret_access_"); ok {
				mask |= maskAWSSecret
			}
		}
		q := p
		if q > 0 && (s[q-1] == '_' || s[q-1] == '-') {
			q--
		}
		if _, ok := matchKeywordBack(s, q, "api"); ok {
			return mask | maskGenericKV
		}
		if _, ok := matchKeywordBack(s, q, "secret"); ok {
			return mask | maskGenericKV
		}
		if _, ok := matchKeywordBack(s, q, "private"); ok {
			return mask | maskGenericKV
		}
		return mask
	case kvClassN: // access[_-]?token, auth[_-]?token
		if s[j-1]|0x20 != 'e' {
			return 0
		}
		p, ok := matchKeywordBack(s, j-1, "tok")
		if !ok {
			return 0
		}
		q := p
		if q > 0 && (s[q-1] == '_' || s[q-1] == '-') {
			q--
		}
		if _, ok := matchKeywordBack(s, q, "access"); ok {
			return maskGenericKV
		}
		if _, ok := matchKeywordBack(s, q, "auth"); ok {
			return maskGenericKV
		}
		return 0
	case kvClassT: // secret, client[_-]?secret
		if s[j-1]|0x20 != 'e' {
			return 0
		}
		if _, ok := matchKeywordBack(s, j-1, "secr"); ok {
			return maskGenericKV
		}
		return 0
	case kvClassD: // password, passwd
		prev := s[j-1] | 0x20
		if prev == 'r' {
			if _, ok := matchKeywordBack(s, j-1, "passwo"); ok {
				return maskGenericKV
			}
		} else if prev == 'w' {
			if _, ok := matchKeywordBack(s, j-1, "pass"); ok {
				return maskGenericKV
			}
		}
		return 0
	}
	return 0
}

// matchKeywordBack reports whether s[:end] ends with ASCII lowercase literal lit
// under Go regexp (?i) unicode.SimpleFold semantics (where only 'k' folds with
// U+212A and 's' folds with U+017F).
func matchKeywordBack(s string, end int, lit string) (int, bool) {
	p := end
	for k := len(lit) - 1; k >= 0; k-- {
		want := lit[k]
		if p <= 0 {
			return 0, false
		}
		b := s[p-1]
		if want >= 'a' && want <= 'z' {
			if b|0x20 == want {
				p--
				continue
			}
			// Non-ASCII SimpleFold equivalents in Go regexp (?i):
			// 'k' <-> U+212A (0xE2 0x84 0xAA), 's' <-> U+017F (0xC5 0xBF).
			if want == 'k' && p >= 3 && s[p-3] == 0xE2 && s[p-2] == 0x84 && s[p-1] == 0xAA {
				p -= 3
				continue
			}
			if want == 's' && p >= 2 && s[p-2] == 0xC5 && s[p-1] == 0xBF {
				p -= 2
				continue
			}
			return 0, false
		}
		if b != want {
			return 0, false
		}
		p--
	}
	return p, true
}

func isRegexWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\f'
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
		if val == nil {
			return ([]any)(nil)
		}
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = r.redactSensitiveValue(item)
		}
		return cp
	case []string:
		if val == nil {
			return ([]string)(nil)
		}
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
		if val == nil {
			return ([]any)(nil)
		}
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = r.redactValue(item)
		}
		return cp
	case []string:
		if val == nil {
			return ([]string)(nil)
		}
		cp := make([]string, len(val))
		for i, item := range val {
			cp[i] = r.RedactString(item)
		}
		return cp
	case []map[string]any:
		if val == nil {
			return ([]map[string]any)(nil)
		}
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
	n := len(key)
	if n < 5 {
		return false
	}
	for i := 0; i < n; i++ {
		b := key[i]
		if b >= 0x80 {
			return isSensitiveKeyUnicode(key)
		}
		switch b | 0x20 {
		case 't':
			if i+5 <= n && hasPrefixFoldASCII(key[i:], "token") {
				return true
			}
		case 's':
			if i+6 <= n && hasPrefixFoldASCII(key[i:], "secret") {
				return true
			}
		case 'p':
			if i+6 <= n && hasPrefixFoldASCII(key[i:], "pass") {
				if hasPrefixFoldASCII(key[i+4:], "wd") || (i+8 <= n && hasPrefixFoldASCII(key[i+4:], "word")) {
					return true
				}
			} else if i+11 <= n && hasPrefixFoldASCII(key[i:], "private_key") {
				return true
			}
		case 'a':
			if i+6 <= n {
				switch key[i+1] | 0x20 {
				case 'p':
					if hasPrefixFoldASCII(key[i:], "apikey") || (i+7 <= n && hasPrefixFoldASCII(key[i:], "api_key")) {
						return true
					}
				case 'u':
					if i+13 <= n && hasPrefixFoldASCII(key[i:], "authorization") {
						return true
					}
				case 'c':
					if i+10 <= n && hasPrefixFoldASCII(key[i:], "access_key") {
						return true
					}
				}
			}
		case 'c':
			if i+6 <= n && hasPrefixFoldASCII(key[i:], "cookie") {
				return true
			}
			if i+10 <= n && hasPrefixFoldASCII(key[i:], "credential") {
				return true
			}
		}
	}
	return false
}

func isSensitiveKeyUnicode(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	for _, sub := range sensitiveKeySubstrings {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	return false
}

// hasPrefixFoldASCII reports whether s starts with lowerLit (all lowercase ASCII
// letters or non-letter ASCII like '_') under ASCII case-insensitive comparison.
func hasPrefixFoldASCII(s, lowerLit string) bool {
	if len(s) < len(lowerLit) {
		return false
	}
	for i := 0; i < len(lowerLit); i++ {
		want := lowerLit[i]
		b := s[i]
		if want >= 'a' && want <= 'z' {
			if b|0x20 != want {
				return false
			}
		} else if b != want {
			return false
		}
	}
	return true
}
