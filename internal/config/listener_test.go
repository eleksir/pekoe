// @tag config
// @tag core
package config

import (
	"strings"
	"testing"
)

// TestEffectiveListenersLegacy pins the backward-compatible fallback: with no
// listeners array a single listener is derived from bind/port/max_clients, and
// its transport follows the bind family (tcp4 for IPv4, tcp6 for IPv6).
func TestEffectiveListenersLegacy(t *testing.T) {
	cases := []struct {
		name    string
		cfg     *Config
		wantNet string
	}{
		{"ipv4", &Config{Bind: "0.0.0.0", Port: 6379, MaxClients: 100}, "tcp4"},
		{"ipv4-loopback", &Config{Bind: "127.0.0.1", Port: 6380, MaxClients: 100}, "tcp4"},
		{"ipv6", &Config{Bind: "::", Port: 6379, MaxClients: 100}, "tcp6"},
		{"ipv6-loopback", &Config{Bind: "::1", Port: 6380, MaxClients: 100}, "tcp6"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.cfg.EffectiveListeners()
			if len(got) != 1 {
				t.Fatalf("EffectiveListeners len = %d, want 1", len(got))
			}
			l := got[0]
			if l.Network() != tc.wantNet || l.Bind != tc.cfg.Bind || l.Port != tc.cfg.Port || l.MaxClients != tc.cfg.MaxClients {
				t.Fatalf("legacy listener = %+v (network %s), want network=%s bind=%s port=%d max=%d",
					l, l.Network(), tc.wantNet, tc.cfg.Bind, tc.cfg.Port, tc.cfg.MaxClients)
			}
		})
	}
}

// TestEffectiveListenersExplicitAndGlobalSum pins listener precedence and the
// global cap: with a listeners array the legacy bind/port are ignored and the
// global max_clients is the sum of the per-listener caps.
func TestEffectiveListenersExplicitAndGlobalSum(t *testing.T) {
	cfg := &Config{
		Bind: "0.0.0.0", Port: 1111, MaxClients: 1, // legacy, must be ignored
		Listeners: []Listener{
			{Bind: "10.0.0.1", Port: 6379, MaxClients: 5000},
			{Bind: "::", Port: 6380, MaxClients: 3000},
		},
	}
	got := cfg.EffectiveListeners()
	if len(got) != 2 {
		t.Fatalf("EffectiveListeners len = %d, want 2", len(got))
	}
	if got[0].Bind != "10.0.0.1" || got[1].Bind != "::" {
		t.Fatalf("legacy fields leaked into listeners: %+v", got)
	}
	if sum := cfg.GlobalMaxClients(); sum != 8000 {
		t.Fatalf("GlobalMaxClients = %d, want 8000 (sum of 5000+3000)", sum)
	}
}

// TestListenerNetworkDerivation pins the transport derived from the bind family.
func TestListenerNetworkDerivation(t *testing.T) {
	cases := []struct {
		bind string
		want string
	}{
		{"0.0.0.0", "tcp4"},
		{"127.0.0.1", "tcp4"},
		{"192.168.1.1", "tcp4"},
		{"::", "tcp6"},
		{"::1", "tcp6"},
		{"2001:db8::1", "tcp6"},
	}
	for _, tc := range cases {
		if got := (Listener{Bind: tc.bind}).Network(); got != tc.want {
			t.Errorf("Network(bind=%q) = %q, want %q", tc.bind, got, tc.want)
		}
	}
}

// TestListenerAddr pins IPv6 bracketing for listener addresses.
func TestListenerAddr(t *testing.T) {
	cases := []struct {
		l    Listener
		want string
	}{
		{Listener{Bind: "127.0.0.1", Port: 6379}, "127.0.0.1:6379"},
		{Listener{Bind: "0.0.0.0", Port: 6380}, "0.0.0.0:6380"},
		{Listener{Bind: "::1", Port: 6379}, "[::1]:6379"},
		{Listener{Bind: "::", Port: 6380}, "[::]:6380"},
		{Listener{Bind: "2001:db8::1", Port: 7000}, "[2001:db8::1]:7000"},
	}
	for _, tc := range cases {
		if got := tc.l.Addr(); got != tc.want {
			t.Errorf("Addr(%+v) = %q, want %q", tc.l, got, tc.want)
		}
	}
}

// TestValidateListeners checks listener validation: the bind must be a plain
// IPv4 or IPv6 literal (the family selects the transport), IPv4-mapped literals
// are rejected, and duplicates are refused.
func TestValidateListeners(t *testing.T) {
	base := func(ls ...Listener) *Config {
		return &Config{Listeners: ls, MaxClients: 100, MaxMsgBytes: 1024, LogLevel: "info"}
	}
	cases := []struct {
		name    string
		cfg     *Config
		wantErr string
	}{
		{"valid both families", base(
			Listener{Bind: "127.0.0.1", Port: 6379, MaxClients: 10},
			Listener{Bind: "::1", Port: 6379, MaxClients: 20},
		), ""},
		{"valid wildcard pair", base(
			Listener{Bind: "0.0.0.0", Port: 6379, MaxClients: 10},
			Listener{Bind: "::", Port: 6379, MaxClients: 10},
		), ""},
		{"duplicate endpoint", base(
			Listener{Bind: "127.0.0.1", Port: 6379, MaxClients: 10},
			Listener{Bind: "127.0.0.1", Port: 6379, MaxClients: 10},
		), "duplicate listener"},
		{"ipv4-mapped rejected", base(
			Listener{Bind: "::ffff:1.2.3.4", Port: 6379, MaxClients: 10},
		), "IPv4-mapped"},
		{"empty bind", base(
			Listener{Bind: "", Port: 6379, MaxClients: 10},
		), "bind address cannot be empty"},
		{"invalid bind", base(
			Listener{Bind: "not-an-ip", Port: 6379, MaxClients: 10},
		), "bind must be a valid IP address"},
		{"bad port", base(
			Listener{Bind: "127.0.0.1", Port: 0, MaxClients: 10},
		), "port must be between"},
		{"zero cap", base(
			Listener{Bind: "127.0.0.1", Port: 6379, MaxClients: 0},
		), "max_clients must be positive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Validate() = %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestSetDefaultsListenerCap pins that a listener with no max_clients gets the
// per-listener default, so the global sum is meaningful.
func TestSetDefaultsListenerCap(t *testing.T) {
	cfg := &Config{Listeners: []Listener{
		{Bind: "127.0.0.1", Port: 6379},
		{Bind: "::1", Port: 6379, MaxClients: 7},
	}}
	cfg.SetDefaults()
	if cfg.Listeners[0].MaxClients != DefaultMaxClients {
		t.Fatalf("listener[0].MaxClients = %d, want default %d", cfg.Listeners[0].MaxClients, DefaultMaxClients)
	}
	if cfg.Listeners[1].MaxClients != 7 {
		t.Fatalf("listener[1].MaxClients = %d, want 7", cfg.Listeners[1].MaxClients)
	}
}
