// @tag server
// @tag logging
package server

import (
	"strings"
	"testing"
)

// TestLogValueSanitisesClientTokens pins the log-line renderer used for
// client-controlled tokens (command/channel/pattern/protocol byte). It must stop
// at a NUL, cap the length, and map CR/LF to spaces so a crafted token cannot
// forge log lines.
func TestLogValueSanitisesClientTokens(t *testing.T) {
	long := strings.Repeat("a", 200)
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"plain", "news", "news"},
		{"crlf injection", "x\r\n2024 Jan  1 00:00:00 ERROR pekoe: fake", "x  2024 Jan  1 00:00:00 ERROR pekoe: fake"},
		{"cr and lf to spaces", "a\rb\nc", "a b c"},
		{"nul stops rendering", "abc\x00def", "abc"},
		{"length capped", long, strings.Repeat("a", 128)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := logValue(tc.in); got != tc.want {
				t.Fatalf("logValue(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
