// Copyright (c) 2015-2026 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package log

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/decred/slog"
)

func TestLoggerFnAppliesConfiguredLevel(t *testing.T) {
	t.Cleanup(func() { _ = SetLevels("info") })

	if err := SetLevels("debug"); err != nil {
		t.Fatal(err)
	}
	l := LoggerFn("DYN_DEBUG_TEST")
	if got := l.Level(); got != slog.LevelDebug {
		t.Fatalf("LoggerFn level = %v, want %v", got, slog.LevelDebug)
	}

	if err := SetLevels("error"); err != nil {
		t.Fatal(err)
	}
	if got := l.Level(); got != slog.LevelError {
		t.Fatalf("existing dynamic logger level = %v, want %v", got, slog.LevelError)
	}
	l2 := LoggerFn("DYN_ERROR_TEST")
	if got := l2.Level(); got != slog.LevelError {
		t.Fatalf("new dynamic logger level = %v, want %v", got, slog.LevelError)
	}
}

func TestLoggerFnAndRotatorConcurrentSafe(t *testing.T) {
	t.Cleanup(func() {
		CloseRotator()
		_ = SetLevels("info")
	})

	logFile := filepath.Join(t.TempDir(), "test.log")
	if err := InitRotator(logFile); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			l := LoggerFn(fmt.Sprintf("CONC_%d", id))
			l.Infof("concurrent message %d", id)
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		CloseRotator()
	}()
	wg.Wait()
}
