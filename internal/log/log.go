// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

// Package log wires the brclientd subsystem loggers. Pattern mirrors dcrd's
// log.go: a single slog backend writes to both stdout and a rotating file,
// and each subsystem holds its own named logger.
package log

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/decred/slog"
	"github.com/jrick/logrotate/rotator"
)

type logWriter struct{}

func (logWriter) Write(p []byte) (n int, err error) {
	os.Stdout.Write(p)
	rotatorMu.Lock()
	if logRotator != nil {
		_, _ = logRotator.Write(p)
	}
	rotatorMu.Unlock()
	return len(p), nil
}

var (
	backendLog = slog.NewBackend(logWriter{})

	rotatorMu  sync.Mutex
	logRotator *rotator.Rotator

	BRCD = backendLog.Logger("BRCD")
	LNPC = backendLog.Logger("LNPC")
	BRDB = backendLog.Logger("BRDB")
	SETP = backendLog.Logger("SETP")
	RUNT = backendLog.Logger("RUNT")

	subsysMu     sync.Mutex
	levelSet     bool
	currentLevel slog.Level
	subsystems   = map[string]slog.Logger{
		"BRCD": BRCD,
		"LNPC": LNPC,
		"BRDB": BRDB,
		"SETP": SETP,
		"RUNT": RUNT,
	}
)

// InitRotator opens the log file at logFile, creating parent directories as
// needed, and wires the rotating writer. Should be called once at startup.
func InitRotator(logFile string) error {
	if err := os.MkdirAll(filepath.Dir(logFile), 0o700); err != nil {
		return fmt.Errorf("create log directory: %w", err)
	}
	r, err := rotator.New(logFile, 10*1024, false, 3)
	if err != nil {
		return fmt.Errorf("open log rotator: %w", err)
	}
	rotatorMu.Lock()
	old := logRotator
	logRotator = r
	rotatorMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return nil
}

// CloseRotator flushes the rotator and releases the underlying file. Safe to
// call multiple times and concurrently with active loggers.
func CloseRotator() {
	rotatorMu.Lock()
	r := logRotator
	logRotator = nil
	rotatorMu.Unlock()
	if r != nil {
		_ = r.Close()
	}
}

// SetLevels sets the same level across every subsystem logger (including
// dynamic loggers created later via LoggerFn).
func SetLevels(level string) error {
	lvl, ok := slog.LevelFromString(level)
	if !ok {
		return fmt.Errorf("unknown log level %q", level)
	}
	subsysMu.Lock()
	currentLevel = lvl
	levelSet = true
	for _, l := range subsystems {
		l.SetLevel(lvl)
	}
	subsysMu.Unlock()
	return nil
}

// LoggerFn returns a slog.Logger for an arbitrary subsystem tag, registering
// it in the subsystem map the first time it's requested and applying the
// configured log level. BR's client.Config expects this shape for its Logger
// field; brclientd wires it directly.
func LoggerFn(subsys string) slog.Logger {
	subsysMu.Lock()
	defer subsysMu.Unlock()
	if l, ok := subsystems[subsys]; ok {
		return l
	}
	l := backendLog.Logger(subsys)
	if levelSet {
		l.SetLevel(currentLevel)
	}
	subsystems[subsys] = l
	return l
}
