// @tag config
// @tag fuzz
package config

import (
	"encoding/json"
	"net"
	"strconv"
	"testing"
)

// FuzzConfigDecodeAndValidate feeds arbitrary JSON to the config loader pipeline
// (decode -> defaults -> validate) and asserts that every accepted config
// satisfies the invariants Validate claims.
//
// LogFile and PidFile are cleared before validation: Validate probes the log
// directory on disk, and a fuzz worker must never touch the filesystem.
//
//nolint:cyclop // validation is a flat sequence of independent field checks
func FuzzConfigDecodeAndValidate(f *testing.F) {
	seeds := []string{
		`{}`,
		`{"bind":"127.0.0.1","port":6379}`,
		`{"bind":"::1","port":1}`,
		`{"bind":"not-an-ip","port":6379}`,
		`{"bind":"0.0.0.0","port":0}`,
		`{"bind":"0.0.0.0","port":65536}`,
		`{"bind":"0.0.0.0","port":-1}`,
		`{"max_clients":-5,"max_message_bytes":0}`,
		`{"log_level":"debug"}`,
		`{"log_level":"bogus"}`,
		`{"shutdown_timeout":-1}`,
		`{"listeners":[{"bind":"127.0.0.1","port":6379,"max_clients":10}]}`,
		`{"listeners":[{"bind":"::1","port":6379,"max_clients":10}]}`,
		`{"listeners":[{"bind":"0.0.0.0","port":6379}]}`,
		`{"listeners":[{"bind":"::ffff:1.2.3.4","port":6379,"max_clients":10}]}`,
		`{"listeners":[{"bind":"10.0.0.1","port":1,"max_clients":1}]}`,
		`{"read_timeout":-1,"write_timeout":-1}`,
		`{"bind":123}`,
		`null`,
		`[]`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		var cfg Config
		if err := json.Unmarshal(data, &cfg); err != nil {
			return
		}
		cfg.LogFile = ""
		cfg.PidFile = ""
		cfg.SetDefaults()

		if err := cfg.Validate(); err != nil {
			return
		}
		if cfg.MaxMsgBytes <= 0 {
			t.Fatalf("validated config has a non-positive max_message_bytes %d", cfg.MaxMsgBytes)
		}
		if cfg.ShutdownTimeout < 0 {
			t.Fatalf("validated config has a negative shutdown timeout %d", cfg.ShutdownTimeout)
		}
		switch cfg.LogLevel {
		case "debug", "info", "warn", "error":
		default:
			t.Fatalf("validated config has an invalid log level %q", cfg.LogLevel)
		}

		// A listeners array replaces bind/port, so check each listener instead of
		// the legacy top-level fields.
		if len(cfg.Listeners) > 0 {
			for i, l := range cfg.Listeners {
				if l.Network() != "tcp4" && l.Network() != "tcp6" {
					t.Fatalf("listener %d has network %q", i, l.Network())
				}
				if net.ParseIP(l.Bind) == nil {
					t.Fatalf("listener %d has invalid bind %q", i, l.Bind)
				}
				if l.Port < 1 || l.Port > 65535 {
					t.Fatalf("listener %d has port %d", i, l.Port)
				}
				if l.MaxClients <= 0 {
					t.Fatalf("listener %d has max_clients %d", i, l.MaxClients)
				}
				host, port, err := net.SplitHostPort(l.Addr())
				if err != nil {
					t.Fatalf("listener %d Addr() %q: %v", i, l.Addr(), err)
				}
				if host != l.Bind {
					t.Fatalf("listener %d Addr() host = %q, want %q", i, host, l.Bind)
				}
				if port != strconv.Itoa(l.Port) {
					t.Fatalf("listener %d Addr() port = %q, want %d", i, port, l.Port)
				}
			}
			return
		}

		if net.ParseIP(cfg.Bind) == nil {
			t.Fatalf("validated config has an invalid bind address %q", cfg.Bind)
		}
		if cfg.Port < 1 || cfg.Port > 65535 {
			t.Fatalf("validated config has port %d", cfg.Port)
		}
		if cfg.MaxClients <= 0 {
			t.Fatalf("validated config has non-positive max_clients %d", cfg.MaxClients)
		}

		host, port, err := net.SplitHostPort(cfg.Addr())
		if err != nil {
			t.Fatalf("validated config produced an unparseable address %q: %v", cfg.Addr(), err)
		}
		if host != cfg.Bind {
			t.Fatalf("Addr() host = %q, want %q", host, cfg.Bind)
		}
		if port != strconv.Itoa(cfg.Port) {
			t.Fatalf("Addr() port = %q, want %d", port, cfg.Port)
		}
	})
}

// FuzzAddr asserts Addr never panics and brackets IPv6 literals correctly.
func FuzzAddr(f *testing.F) {
	f.Add("127.0.0.1", 6379)
	f.Add("::1", 6379)
	f.Add("", 0)
	f.Add("not-an-ip", 1)
	f.Fuzz(func(t *testing.T, bind string, port int) {
		cfg := &Config{Bind: bind, Port: port}
		addr := cfg.Addr()
		if net.ParseIP(bind) == nil {
			return
		}
		host, gotPort, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatalf("Addr() = %q is not host:port: %v", addr, err)
		}
		if host != bind {
			t.Fatalf("Addr() host = %q, want %q", host, bind)
		}
		if gotPort != strconv.Itoa(port) {
			t.Fatalf("Addr() port = %q, want %d", gotPort, port)
		}
	})
}
