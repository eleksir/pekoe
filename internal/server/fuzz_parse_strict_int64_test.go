// @tag server
// @tag fuzz
package server

import (
	"math"
	"strconv"
	"testing"
)

// FuzzParseStrictInt64 cross-checks parseStrictInt64 against an independent
// grammar-plus-stdlib reference. The function implements Redis string2ll
// (util.c:487-551), so any disagreement changes SELECT/CLIENT/HELLO parsing.
func FuzzParseStrictInt64(f *testing.F) {
	seeds := []string{
		"0", "-1", "1", "15", "16", "-0", "+1", " 1", "1 ", "01", "00",
		"9223372036854775807", "9223372036854775808",
		"-9223372036854775808", "-9223372036854775809",
		"18446744073709551616", "", "-", "--1", "1a", "\x00", "١",
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		got, gotOK := parseStrictInt64(data)
		want, wantOK := strictIntReference(data)
		if gotOK != wantOK || (gotOK && got != want) {
			t.Fatalf("parseStrictInt64(%q) = (%d, %v), reference = (%d, %v)", data, got, gotOK, want, wantOK)
		}
	})
}

// strictIntReference validates the Redis integer grammar explicitly and then
// uses strconv for the numeric conversion and range check.
//
//nolint:cyclop // explicit grammar validation for the reference
func strictIntReference(b []byte) (int64, bool) {
	s := string(b)
	if s == "" {
		return 0, false
	}
	if s == "0" {
		return 0, true
	}
	i := 0
	if s[0] == '-' {
		i++
		if i == len(s) {
			return 0, false
		}
	}
	if s[i] < '1' || s[i] > '9' {
		return 0, false
	}
	for j := i; j < len(s); j++ {
		if s[j] < '0' || s[j] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// TestParseStrictInt64Boundaries pins the exact range boundaries so a future
// refactor cannot silently change overflow behaviour.
func TestParseStrictInt64Boundaries(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"9223372036854775807", math.MaxInt64, true},
		{"9223372036854775808", 0, false},
		{"-9223372036854775808", math.MinInt64, true},
		{"-9223372036854775809", 0, false},
	}
	for _, c := range cases {
		got, ok := parseStrictInt64([]byte(c.in))
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("parseStrictInt64(%q) = (%d, %v), want (%d, %v)", c.in, got, ok, c.want, c.ok)
		}
	}
}
