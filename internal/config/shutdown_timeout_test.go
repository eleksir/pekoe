// @tag config
package config

import (
	"os"
	"path/filepath"
	"testing"
)

// writeConfigFile writes body to a temporary config file.
func writeConfigFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// TestShutdownTimeoutZeroWaitsForever pins the documented meaning of 0:
// SetDefaults must not rewrite it to the 30 s default. The default is seeded by
// Load before decoding, so an absent key still gets 30.
func TestShutdownTimeoutZeroWaitsForever(t *testing.T) {
	c := Config{}
	c.SetDefaults()
	if c.ShutdownTimeout != 0 {
		t.Fatalf("SetDefaults rewrote shutdown_timeout 0 to %d; 0 means wait forever", c.ShutdownTimeout)
	}
}

// TestLoadShutdownTimeout pins the three cases Load must distinguish: an absent
// key uses the documented default, an explicit 0 waits forever, and a negative
// value is repaired to the default.
func TestLoadShutdownTimeout(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
	}{
		{"missing uses the 30 s default", `{"bind":"127.0.0.1","port":6379}`, 30},
		{"explicit zero waits forever", `{"bind":"127.0.0.1","port":6379,"shutdown_timeout":0}`, 0},
		{"negative repaired to the default", `{"bind":"127.0.0.1","port":6379,"shutdown_timeout":-5}`, 30},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeConfigFile(t, tc.body))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.ShutdownTimeout != tc.want {
				t.Fatalf("shutdown_timeout = %d, want %d", cfg.ShutdownTimeout, tc.want)
			}
		})
	}
}
