package manifest

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

const DefaultWatchDebounce = 200 * time.Millisecond

// WatchOption customizes a manifest Watcher.
type WatchOption func(*Watcher)

// WithDebounce overrides the default 200ms reload debounce window.
func WithDebounce(d time.Duration) WatchOption {
	return func(w *Watcher) {
		if d > 0 {
			w.debounce = d
		}
	}
}

// WithLogger sets the structured logger used for reload diagnostics.
func WithLogger(l *slog.Logger) WatchOption {
	return func(w *Watcher) {
		if l != nil {
			w.logger = l
		}
	}
}

// Watcher monitors a manifest YAML file for live edits (including atomic renames),
// validates each reload before invoking onReload, and logs invalid updates without crashing.
type Watcher struct {
	absPath  string
	dir      string
	debounce time.Duration
	logger   *slog.Logger
	onReload func(*Manifest)

	fsWatcher *fsnotify.Watcher
	mu        sync.Mutex
	started   bool
	closed    bool
	cancel    context.CancelFunc
	done      chan struct{}
}

// NewWatcher creates a debounced manifest watcher targeting path.
// Call Start(ctx) to begin watching and Close() to release resources.
func NewWatcher(path string, onReload func(*Manifest), opts ...WatchOption) (*Watcher, error) {
	if onReload == nil {
		return nil, fmt.Errorf("manifest watcher requires a non-nil onReload callback")
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve manifest path %q: %w", path, err)
	}
	absPath = filepath.Clean(absPath)
	dir := filepath.Dir(absPath)
	if runtime.GOOS == "darwin" {
		// kqueue can report a symlinked directory by its physical name.
		// Resolve only the parent so the manifest can still be replaced.
		dir, err = filepath.EvalSymlinks(dir)
		if err != nil {
			return nil, fmt.Errorf("resolve manifest directory: %w", err)
		}
		absPath = filepath.Join(dir, filepath.Base(absPath))
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create fsnotify watcher: %w", err)
	}
	// Watch the parent directory so atomic save (write temp + rename) stays tracked across inode swaps.
	if err := fsw.Add(dir); err != nil {
		_ = fsw.Close()
		return nil, fmt.Errorf("watch manifest directory %q: %w", dir, err)
	}

	w := &Watcher{
		absPath:   absPath,
		dir:       dir,
		debounce:  DefaultWatchDebounce,
		logger:    slog.Default(),
		onReload:  onReload,
		fsWatcher: fsw,
		done:      make(chan struct{}),
	}
	for _, opt := range opts {
		opt(w)
	}
	return w, nil
}

// Start runs the watcher event loop in a background goroutine until ctx is cancelled or Close is called.
// Calling Start more than once or after Close is a no-op.
func (w *Watcher) Start(ctx context.Context) {
	w.mu.Lock()
	if w.started || w.closed {
		w.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	w.cancel = cancel
	w.started = true
	w.mu.Unlock()

	var initial os.FileInfo
	if runtime.GOOS == "darwin" {
		initial, _ = os.Stat(w.absPath)
	}
	go w.loop(runCtx, initial)
}

// Close stops the watcher and waits for its background goroutine to exit.
func (w *Watcher) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	started := w.started
	cancel := w.cancel
	w.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	err := w.fsWatcher.Close()
	if started {
		<-w.done
	}
	return err
}

func (w *Watcher) loop(ctx context.Context, last os.FileInfo) {
	defer close(w.done)

	// Rapid atomic replacements can leave kqueue watching a retired inode.
	// Check only metadata and route missed changes through the same debounce.
	var reconcile <-chan time.Time
	if runtime.GOOS == "darwin" {
		ticker := time.NewTicker(max(100*time.Millisecond, 2*w.debounce))
		defer ticker.Stop()
		reconcile = ticker.C
	}

	var (
		timer   *time.Timer
		timerCh <-chan time.Time
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return

		case <-reconcile:
			if timerCh != nil {
				continue
			}
			current, err := os.Stat(w.absPath)
			if err != nil || (last != nil && os.SameFile(last, current) && last.Size() == current.Size() && last.ModTime().Equal(current.ModTime())) {
				continue
			}

		case event, ok := <-w.fsWatcher.Events:
			if !ok {
				return
			}
			if filepath.Clean(event.Name) != w.absPath {
				continue
			}
			if !event.Has(fsnotify.Write) && !event.Has(fsnotify.Create) && !event.Has(fsnotify.Rename) {
				continue
			}
		case <-timerCh:
			timerCh = nil
			if reconcile != nil {
				last, _ = os.Stat(w.absPath)
			}
			w.tryReload()
			continue

		case err, ok := <-w.fsWatcher.Errors:
			if !ok {
				return
			}
			w.logger.Warn("manifest watcher error", "path", w.absPath, "err", err)
			continue
		}
		if timer == nil {
			timer = time.NewTimer(w.debounce)
		} else {
			timer.Reset(w.debounce)
		}
		timerCh = timer.C
	}
}

func (w *Watcher) tryReload() {
	m, err := Load(w.absPath)
	if err != nil {
		w.logger.Warn("ignoring invalid manifest reload", "path", w.absPath, "err", err)
		return
	}
	w.logger.Info("manifest reloaded", "path", w.absPath,
		"servers", len(m.UpstreamServers))
	w.onReload(m)
}
