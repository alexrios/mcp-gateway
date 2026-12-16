package manifest

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWatcherRecoversMissedEvents(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "real")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "alias")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "sub", "gateway_manifest.yaml")
	m := DefaultManifest()
	if err := Save(path, m); err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	changes := make(chan string, 4)
	w, err := NewWatcher(filepath.Join(link, "sub", filepath.Base(path)), func(next *Manifest) { changes <- next.Gateway.Name }, WithDebounce(20*time.Millisecond), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	// Simulate a lost kqueue subscription without relying on rename timing.
	if err := w.fsWatcher.Remove(w.dir); err != nil {
		t.Fatal(err)
	}
	w.Start(t.Context())
	if err := os.WriteFile(path, []byte("bad: ["), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(logs.String(), "ignoring invalid manifest reload") {
		if time.Now().After(deadline) {
			t.Fatal("missed invalid edit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	m.Gateway.Name = "recovered"
	if err := Save(path, m); err != nil {
		t.Fatal(err)
	}
	select {
	case name := <-changes:
		if name != "recovered" {
			t.Fatalf("unexpected reload %q", name)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missed replacement")
	}
	select {
	case name := <-changes:
		t.Fatalf("duplicate reload %q", name)
	case <-time.After(250 * time.Millisecond):
	}
}
