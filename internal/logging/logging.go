// Package logging provides a tiny, dependency-free application logger that
// fans every record out to both the console (stderr) and a persistent file
// (log.txt) so multi-machine demos can be diagnosed after the fact.
//
// The logger is deliberately simple:
//   - it is disabled until Init is called, so unit tests stay quiet;
//   - every line is written atomically under a mutex as
//     "2006-01-02T15:04:05.000Z07:00 [LEVEL] message";
//   - the backing file is flushed with Sync after every line so even a hard
//     crash leaves a complete, readable log.txt behind.
package logging

import (
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// Level names used in every log line.
const (
	levelInfo  = "INFO"
	levelWarn  = "WARN"
	levelError = "ERROR"
)

var (
	mu      sync.Mutex
	file    *os.File
	out     io.Writer
	enabled bool
)

// Init opens (or creates) path in append mode and enables logging to both
// os.Stderr and the file. It is idempotent: a second call is a no-op.
func Init(path string) error {
	if path == "" {
		path = "log.txt"
	}

	mu.Lock()
	defer mu.Unlock()
	if enabled {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("logging: open %q: %w", path, err)
	}
	file = f
	out = io.MultiWriter(os.Stderr, f)
	enabled = true
	logLineLocked(levelInfo, "===== session started (pid=%d, log=%s) =====", os.Getpid(), path)
	return nil
}

// Close syncs and closes the log file and disables logging. It is safe to call
// more than once.
func Close() error {
	mu.Lock()
	defer mu.Unlock()
	if !enabled && file == nil {
		return nil
	}
	var err error
	if file != nil {
		_ = file.Sync()
		err = file.Close()
		file = nil
	}
	out = nil
	enabled = false
	return err
}

// Enabled reports whether a log file is currently open.
func Enabled() bool {
	mu.Lock()
	defer mu.Unlock()
	return enabled
}

// Infof logs an informational record.
func Infof(format string, args ...any) { logf(levelInfo, format, args...) }

// Warnf logs a recoverable warning.
func Warnf(format string, args ...any) { logf(levelWarn, format, args...) }

// Errorf logs an error.
func Errorf(format string, args ...any) { logf(levelError, format, args...) }

func logf(level, format string, args ...any) {
	mu.Lock()
	defer mu.Unlock()
	if !enabled {
		return
	}
	logLineLocked(level, format, args...)
}

// logLineLocked writes one formatted line and fsyncs the file. Callers must
// hold mu.
func logLineLocked(level, format string, args ...any) {
	if out == nil {
		return
	}
	msg := fmt.Sprintf(format, args...)
	line := fmt.Sprintf("%s [%s] %s\n", time.Now().Format("2006-01-02T15:04:05.000Z07:00"), level, msg)
	if _, err := out.Write([]byte(line)); err != nil {
		return
	}
	if file != nil {
		_ = file.Sync()
	}
}
