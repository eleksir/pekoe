// @tag logging
// @tag fuzz
package logger

import (
	"strings"
	"testing"
)

// FuzzSetLevel asserts the level parser only accepts the four documented names
// and leaves the level untouched for anything else.
//
//nolint:cyclop // one branch per accepted level name
func FuzzSetLevel(f *testing.F) {
	for _, s := range []string{"debug", "info", "warn", "error", "DEBUG", "", "trace", "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		before := currentLevel
		// The level is process-wide state; restore it so seed replay cannot
		// leak a level into the other tests in this package.
		defer func() { currentLevel = before }()
		SetLevel(s)
		switch s {
		case "debug":
			if currentLevel != LevelDebug {
				t.Fatalf("SetLevel(debug) = %d", currentLevel)
			}
		case "info":
			if currentLevel != LevelInfo {
				t.Fatalf("SetLevel(info) = %d", currentLevel)
			}
		case "warn":
			if currentLevel != LevelWarn {
				t.Fatalf("SetLevel(warn) = %d", currentLevel)
			}
		case "error":
			if currentLevel != LevelError {
				t.Fatalf("SetLevel(error) = %d", currentLevel)
			}
		default:
			if currentLevel != before {
				t.Fatalf("SetLevel(%q) changed the level from %d to %d", s, before, currentLevel)
			}
		}
	})
}

// FuzzFormatLog asserts the log line shape and that the message is preserved
// verbatim (the logger is not a sanitizer; callers own message content).
func FuzzFormatLog(f *testing.F) {
	f.Add("INFO", "event=startup")
	f.Add("", "")
	f.Add("ERR", "line1\nline2")
	f.Fuzz(func(t *testing.T, level, message string) {
		out := formatLog(level, message)
		if !strings.HasSuffix(out, message) {
			t.Fatalf("formatLog suffix lost the message: %q", out)
		}
		if !strings.Contains(out, " pekoe[") {
			t.Fatalf("formatLog is missing the process tag: %q", out)
		}
		if !strings.Contains(out, " "+level+" ") {
			t.Fatalf("formatLog is missing level %q: %q", level, out)
		}
	})
}
