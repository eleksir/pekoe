// @tag server
// @tag info
package server

import (
	"math"
	"strings"
	"testing"

	"github.com/eleksir/pekoe/internal/config"
)

// Regression tests for C8-K4: the card defines INFO maxclients as the effective
// server.maxclients — the configured value lowered to the OS fd limit by
// adjustOpenFilesLimit when necessary (model/functions/info/info.md:131;
// server.c:2696-2743). lowerToFDs is the pure formula; effectiveMaxClients is
// the platform reader/raise helper.
func TestLowerToFDs(t *testing.T) {
	cases := []struct {
		name       string
		configured int
		limit      uint64
		want       int
	}{
		{"limit fits with reserve", 10000, 10032, 10000},
		{"limit larger than needed", 100, 1048576, 100},
		{"low limit lowers the cap", 10000, 1024, 992},
		{"limit exactly reserved", 100, 32, 1},
		{"limit below reserved", 100, 10, 1},
		{"zero configured is unchanged", 0, 1024, 0},
		{"negative configured is unchanged", -5, 1024, -5},
		{"one below the required limit", 100, 131, 99},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := lowerToFDs(tc.configured, tc.limit); got != tc.want {
				t.Fatalf("lowerToFDs(%d, %d) = %d, want %d", tc.configured, tc.limit, got, tc.want)
			}
		})
	}
}

// The soft-limit raise must fall back to the pre-raise limit when it fails
// (C10-4): the effective value is computed from the current limit, not from the
// attempted limit. The old code read the mutated Rlimit and reported the
// attempted cap (10000 here) although the process only had 256 descriptors.
func TestLowerAfterRaiseKeepsCurrentOnFailure(t *testing.T) {
	cases := []struct {
		name       string
		configured int
		current    uint64
		raised     bool
		achieved   uint64
		want       int
	}{
		{"failed raise keeps the current limit", 10000, 256, false, 10032, 224},
		{"successful raise uses the achieved limit", 10000, 256, true, 10032, 10000},
		{"failed raise with a partial hard limit", 100, 131, false, 131, 99},
		{"successful partial raise", 100, 131, true, 131, 99},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := lowerAfterRaise(tc.configured, tc.current, tc.raised, tc.achieved); got != tc.want {
				t.Fatalf("lowerAfterRaise(%d, %d, %v, %d) = %d, want %d",
					tc.configured, tc.current, tc.raised, tc.achieved, got, tc.want)
			}
		})
	}
}

// The effective value is stored on the Server, is positive, and never exceeds
// the configured value; New derives it with the platform helper.
func TestServerEffectiveMaxClients(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.maxClients = effectiveMaxClients(100)
	if srv.maxClients < 1 || srv.maxClients > 100 {
		t.Fatalf("effectiveMaxClients(100) = %d, want 1..100", srv.maxClients)
	}
}

func TestNewDerivesEffectiveMaxClients(t *testing.T) {
	cfg := &config.Config{MaxClients: 100}
	srv := New(cfg, newMockHub())
	if want := effectiveMaxClients(100); srv.maxClients != want {
		t.Fatalf("New().maxClients = %d, want %d", srv.maxClients, want)
	}
}

// INFO maxclients reports the effective field, not the configured value.
func TestInfoUsesEffectiveMaxClients(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxClients = 10000
	srv.maxClients = 7
	if section := srv.infoSection("clients"); !strings.Contains(section, "maxclients:7\r\n") {
		t.Fatalf("clients section did not report the effective maxclients:\n%s", section)
	}
}

//nolint:cyclop // the invariant matrix is intentionally linear
func FuzzLowerToFDs(f *testing.F) {
	f.Add(int64(0), uint64(0))
	f.Add(int64(1), uint64(0))
	f.Add(int64(10000), uint64(1024))
	f.Add(int64(10000), uint64(10032))
	f.Add(int64(5), uint64(32))
	f.Fuzz(func(t *testing.T, conf int64, limit uint64) {
		if conf > math.MaxInt32 || conf < -math.MaxInt32 {
			return
		}
		got := lowerToFDs(int(conf), limit)
		if conf <= 0 {
			if got != int(conf) {
				t.Fatalf("lowerToFDs(%d, %d) = %d, want unchanged", conf, limit, got)
			}
			return
		}
		if got < 1 {
			t.Fatalf("lowerToFDs(%d, %d) = %d, want >= 1", conf, limit, got)
		}
		if got > int(conf) {
			t.Fatalf("lowerToFDs(%d, %d) = %d, want <= configured", conf, limit, got)
		}
		if limit >= uint64(conf)+minReservedFDs {
			if got != int(conf) {
				t.Fatalf("lowerToFDs(%d, %d) = %d, want configured", conf, limit, got)
			}
			return
		}
		want := 1
		if limit > minReservedFDs {
			want = int(limit - minReservedFDs) //nolint:gosec // limit < conf+minReservedFDs <= MaxInt32+32
		}
		if got != want {
			t.Fatalf("lowerToFDs(%d, %d) = %d, want %d", conf, limit, got, want)
		}
	})
}
