package server

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/coreaiutils/mcp-gateway/internal/manifest"
	"github.com/coreaiutils/mcp-gateway/internal/sandbox"
)

func TestIsTextContentStripsMIMEParameters(t *testing.T) {
	// Invalid UTF-8 bytes prove text/JSON MIME matching short-circuits before utf8.Valid.
	invalidUTF8 := []byte{0xff, 0xfe, 0xfd}
	validUTF8 := []byte("plain ascii text")

	textCases := []string{
		"text/plain",
		"text/plain; charset=utf-8",
		"TEXT/HTML; charset=UTF-8",
		"application/json",
		"application/json; charset=utf-8",
		"application/problem+json; charset=utf-8",
		"application/xml; charset=iso-8859-1",
		"application/atom+xml; charset=utf-8",
		"application/yaml; charset=utf-8",
		"application/javascript; charset=utf-8",
	}
	for _, mt := range textCases {
		if !isTextContent(mt, invalidUTF8) {
			t.Errorf("isTextContent(%q, invalidUTF8) = false, want true (should match MIME without scanning UTF-8)", mt)
		}
	}

	binaryCases := []string{
		"image/png",
		"image/png; name=chart.png",
		"audio/mpeg; codecs=mp3",
		"video/mp4; codecs=avc1",
		"application/pdf; version=1.7",
		"application/octet-stream",
		"application/octet-stream; name=dump.bin",
	}
	for _, mt := range binaryCases {
		if isTextContent(mt, validUTF8) {
			t.Errorf("isTextContent(%q, validUTF8) = true, want false", mt)
		}
	}

	if !isTextContent("application/x-custom", validUTF8) {
		t.Errorf("unknown MIME with valid UTF-8 should fall back to true")
	}
	if isTextContent("application/x-custom", invalidUTF8) {
		t.Errorf("unknown MIME with invalid UTF-8 should fall back to false")
	}
}

type stubRedactedErr struct {
	msg      string
	redacted bool
}

func (e stubRedactedErr) Error() string    { return e.msg }
func (e stubRedactedErr) IsRedacted() bool { return e.redacted }

func TestRedactErrorSkipsAlreadyRedactedOnlyAtOutermostError(t *testing.T) {
	tmp := t.TempDir()
	m := manifest.DefaultManifest()
	m.Gateway.BlobsDir = filepath.Join(tmp, "blobs")
	m.Gateway.TelemetryPath = ":memory:"

	gw, err := sandbox.NewGateway(context.Background(), m)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	defer gw.Close()

	gSrv := New(gw)
	const fakeToken = "ghp_0123456789abcdef0123456789abcdef"

	// Outermost error asserts IsRedacted() == true -> skip redundant redaction pass and return same error.
	already := stubRedactedErr{msg: "sentinel " + fakeToken, redacted: true}
	got := gSrv.redactError(already)
	if got != already {
		t.Fatalf("expected already-redacted error to be returned unchanged without re-redaction, got %v", got)
	}

	// Outermost error with IsRedacted() == false -> must still be redacted.
	notRedacted := stubRedactedErr{msg: "leaked " + fakeToken, redacted: false}
	got2 := gSrv.redactError(notRedacted)
	if strings.Contains(got2.Error(), fakeToken) || !strings.Contains(got2.Error(), "[REDACTED]") {
		t.Fatalf("expected IsRedacted()==false error to be redacted, got %q", got2.Error())
	}

	// Wrapped redacted error with new outer context containing a secret -> outer text MUST still be redacted.
	wrapped := fmt.Errorf("outer %s: %w", fakeToken, already)
	got3 := gSrv.redactError(wrapped)
	if strings.Contains(got3.Error(), fakeToken) || !strings.Contains(got3.Error(), "[REDACTED]") {
		t.Fatalf("expected wrapped error with new outer text to be redacted, got %q", got3.Error())
	}

	if gSrv.redactError(nil) != nil {
		t.Fatalf("expected nil for nil error")
	}

	clean := errors.New("clean error message")
	if gSrv.redactError(clean) != clean {
		t.Fatalf("expected clean error to be returned unchanged")
	}
}
