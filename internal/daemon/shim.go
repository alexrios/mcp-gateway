package daemon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// DefaultStartTimeout is the maximum duration ConnectStdio waits for an auto-started daemon socket.
	DefaultStartTimeout = 10 * time.Second
	// DefaultDialTimeout is the per-attempt Unix socket dial timeout.
	DefaultDialTimeout = 2 * time.Second

	bridgeBufSize   = 32 * 1024
	initPollBackoff = 2 * time.Millisecond
	maxPollBackoff  = 25 * time.Millisecond
)

var bridgeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, bridgeBufSize)
		return &b
	},
}

// ConnectOptions configures the transparent stdio <-> UDS daemon bridge used by `mcpgw connect`.
type ConnectOptions struct {
	// SocketPath is the daemon Unix domain socket (defaults to ~/.mcp_gateway/daemon.sock).
	SocketPath string
	// ManifestPath is passed via --manifest when auto-starting the background daemon.
	ManifestPath string
	// LogPath is where the auto-started background daemon writes stderr diagnostics.
	LogPath string
	// AutoStart spawns a detached `mcpgw serve --transport uds` process if the socket is unreachable.
	AutoStart bool
	// StartTimeout bounds waiting for an auto-started daemon to start accepting connections.
	StartTimeout time.Duration
	// DialTimeout bounds a single UDS dial attempt.
	DialTimeout time.Duration
	// ExecutablePath overrides os.Executable() when launching the background daemon (useful for tests).
	ExecutablePath string
	// ReadOnly connects to the daemon's companion read-only socket (daemon.ro.sock) so every
	// execute call on this session enforces read-only even when sharing a read-write daemon.
	ReadOnly bool
	// ExtraArgs appends additional CLI flags when launching the background daemon (e.g. --watch).
	ExtraArgs []string
	// Logger receives diagnostics on stderr (never stdout).
	Logger *slog.Logger
}

// ConnectStdio bridges newline-delimited JSON-RPC 2.0 traffic between stdin/stdout and the
// shared local UDS daemon with zero stdout pollution.
func ConnectStdio(ctx context.Context, opts ConnectOptions, stdin io.Reader, stdout io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdin == nil || stdout == nil {
		return errors.New("shim: stdin and stdout must be non-nil")
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	primarySockPath := strings.TrimSpace(opts.SocketPath)
	if primarySockPath == "" {
		primarySockPath = DefaultSocketPath
	}
	primarySockPath, err := ExpandPath(primarySockPath)
	if err != nil {
		return fmt.Errorf("shim: expand socket path: %w", err)
	}

	targetSockPath := primarySockPath
	if opts.ReadOnly {
		targetSockPath = ReadOnlySocketPath(primarySockPath)
	}

	dialTimeout := opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = DefaultDialTimeout
	}
	startTimeout := opts.StartTimeout
	if startTimeout <= 0 {
		startTimeout = DefaultStartTimeout
	}

	conn, err := dialUnix(ctx, targetSockPath, dialTimeout)
	if err != nil {
		if !opts.AutoStart {
			return fmt.Errorf("shim: connect to daemon socket %q: %w", targetSockPath, err)
		}
		conn, err = ensureDaemonAndDial(ctx, primarySockPath, targetSockPath, startTimeout, dialTimeout, opts, logger)
		if err != nil {
			return err
		}
	}
	defer conn.Close()

	return bridgeStdio(ctx, conn, stdin, stdout)
}

func dialUnix(ctx context.Context, sockPath string, timeout time.Duration) (*net.UnixConn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var d net.Dialer
	c, err := d.DialContext(dialCtx, "unix", sockPath)
	if err != nil {
		return nil, err
	}
	uc, ok := c.(*net.UnixConn)
	if !ok {
		_ = c.Close()
		return nil, fmt.Errorf("shim: unexpected connection type %T", c)
	}
	return uc, nil
}

func ensureDaemonAndDial(
	ctx context.Context,
	primarySockPath string,
	targetSockPath string,
	startTimeout, dialTimeout time.Duration,
	opts ConnectOptions,
	logger *slog.Logger,
) (*net.UnixConn, error) {
	sockDir := filepath.Dir(primarySockPath)
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		return nil, fmt.Errorf("shim: create socket dir %q: %w", sockDir, err)
	}

	// Coordinate concurrent auto-start attempts with an exclusive flock so only one daemon spawns.
	spawnLockPath := filepath.Join(sockDir, "daemon.spawn.lock")
	lockFile, err := os.OpenFile(spawnLockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("shim: open spawn lock %q: %w", spawnLockPath, err)
	}
	defer func() {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
	}()

	if err := flockContext(ctx, int(lockFile.Fd()), startTimeout); err != nil {
		return nil, fmt.Errorf("shim: acquire spawn lock: %w", err)
	}

	// Re-check now that we hold the lock; another shim may have finished starting the daemon.
	if conn, dialErr := dialUnix(ctx, targetSockPath, dialTimeout); dialErr == nil {
		return conn, nil
	}

	exe := strings.TrimSpace(opts.ExecutablePath)
	if exe == "" {
		exe, err = os.Executable()
		if err != nil {
			return nil, fmt.Errorf("shim: resolve current executable: %w", err)
		}
	}

	logPath := strings.TrimSpace(opts.LogPath)
	if logPath == "" {
		logPath = filepath.Join(sockDir, "daemon.log")
	} else {
		logPath, err = ExpandPath(logPath)
		if err != nil {
			return nil, fmt.Errorf("shim: expand log path: %w", err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
		return nil, fmt.Errorf("shim: create log dir: %w", err)
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("shim: open daemon log %q: %w", logPath, err)
	}

	args := []string{"serve", "--transport", "uds", "--socket", primarySockPath}
	if mp := strings.TrimSpace(opts.ManifestPath); mp != "" {
		args = append(args, "--manifest", mp)
	}
	args = append(args, opts.ExtraArgs...)

	cmd := exec.Command(exe, args...)
	cmd.Stdin = nil
	cmd.Stdout = nil // Never inherit shim stdout (Invariant 5).
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid: true,
	}

	logger.Info("auto-starting shared mcpgw daemon", "exe", exe, "socket", primarySockPath, "target_socket", targetSockPath, "log", logPath)
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("shim: launch background daemon: %w", err)
	}
	_ = logFile.Close()
	// Release child process handle so it runs detached without becoming a zombie if shim stays alive.
	go func() { _ = cmd.Wait() }()

	return waitForDaemonReady(ctx, targetSockPath, logPath, startTimeout, dialTimeout)
}

func flockContext(ctx context.Context, fd int, timeout time.Duration) error {
	err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return nil
	}
	if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
		return err
	}

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	backoff := initPollBackoff
	retryTimer := time.NewTimer(backoff)
	defer retryTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return context.DeadlineExceeded
		case <-retryTimer.C:
		}
		err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			return err
		}
		backoff = min(backoff*2, maxPollBackoff)
		retryTimer.Reset(backoff)
	}
}

func waitForDaemonReady(
	ctx context.Context,
	targetSockPath string,
	logPath string,
	startTimeout, dialTimeout time.Duration,
) (*net.UnixConn, error) {
	deadline := time.NewTimer(startTimeout)
	defer deadline.Stop()

	backoff := initPollBackoff
	var retryTimer *time.Timer
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()

	var lastErr error
	for {
		conn, dialErr := dialUnix(ctx, targetSockPath, dialTimeout)
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr

		if retryTimer == nil {
			retryTimer = time.NewTimer(backoff)
		} else {
			retryTimer.Reset(backoff)
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("shim: cancelled waiting for daemon socket %q: %w", targetSockPath, ctx.Err())
		case <-deadline.C:
			return nil, fmt.Errorf("shim: timed out after %s waiting for daemon socket %q (check %s): %w", startTimeout, targetSockPath, logPath, lastErr)
		case <-retryTimer.C:
		}
		backoff = min(backoff*2, maxPollBackoff)
	}
}

func bridgeStdio(ctx context.Context, conn *net.UnixConn, stdin io.Reader, stdout io.Writer) error {
	stopWatch := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopWatch()

	inErrCh := make(chan error, 1)
	outErrCh := make(chan error, 1)

	// stdin -> unix socket
	go func() {
		bufPtr := bridgeBufPool.Get().(*[]byte)
		defer bridgeBufPool.Put(bufPtr)
		_, err := io.CopyBuffer(conn, stdin, *bufPtr)
		// Half-close write side so the daemon finishes sending any final JSON-RPC responses.
		_ = conn.CloseWrite()
		inErrCh <- err
	}()

	// unix socket -> stdout
	go func() {
		bufPtr := bridgeBufPool.Get().(*[]byte)
		defer bridgeBufPool.Put(bufPtr)
		_, err := io.CopyBuffer(stdout, conn, *bufPtr)
		outErrCh <- err
	}()

	var outErr, inErr error
	select {
	case outErr = <-outErrCh:
		// Daemon closed our connection; close socket and see if stdin exits promptly.
		_ = conn.Close()
		drainTimer := time.NewTimer(100 * time.Millisecond)
		select {
		case inErr = <-inErrCh:
		case <-drainTimer.C:
		}
		drainTimer.Stop()
	case inErr = <-inErrCh:
		// Stdin reached EOF (or errored); wait for daemon to flush remaining responses until EOF.
		select {
		case outErr = <-outErrCh:
		case <-ctx.Done():
			_ = conn.Close()
			outErr = <-outErrCh
		}
	case <-ctx.Done():
		_ = conn.Close()
		outErr = <-outErrCh
		return ctx.Err()
	}

	if outErr != nil && !isIgnorableBridgeErr(outErr) {
		return outErr
	}
	if inErr != nil && !isIgnorableBridgeErr(inErr) {
		return inErr
	}
	return nil
}

func isIgnorableBridgeErr(err error) bool {
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, context.Canceled) {
		return true
	}
	if errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	return false
}
