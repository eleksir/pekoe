// @tag protocol
// @tag test
package protocol

import (
	"errors"
	"testing"
)

// TestArrayCountAcceptsUpToIntMax pins E5 and the SPEC limit rule: a declared
// element count is accepted when it parses and is not greater than INT_MAX; only
// a greater count (or one that does not fit long long) is
// "invalid multibulk length" (networking.c:3306, spec.project.md:340-344).
// Immediately after the count the parser must wait for the first element.
func TestArrayCountAcceptsUpToIntMax(t *testing.T) {
	for _, count := range []string{"1048577", "2147483647"} {
		t.Run(count, func(t *testing.T) {
			_, err := parseOneStatic(t, "*"+count+"\r\n")
			var protoErr ProtocolError
			if errors.As(err, &protoErr) && protoErr.Reason == "invalid multibulk length" {
				t.Fatalf("count %s was rejected; C accepts any count <= INT_MAX and waits for the elements", count)
			}
			if err == nil {
				t.Fatalf("count %s parsed without elements", count)
			}
		})
	}
}

// TestArrayCountAboveIntMaxRejected pins the upper bound.
func TestArrayCountAboveIntMaxRejected(t *testing.T) {
	for _, count := range []string{"2147483648", "9223372036854775807"} {
		t.Run(count, func(t *testing.T) {
			_, err := parseOneStatic(t, "*"+count+"\r\n")
			var protoErr ProtocolError
			if !errors.As(err, &protoErr) || protoErr.Reason != "invalid multibulk length" {
				t.Fatalf("count %s: error = %v, want invalid multibulk length", count, err)
			}
		})
	}
}

// TestNonPositiveArrayCountsSkipped keeps the R46 rule intact after the cap change.
func TestNonPositiveArrayCountsSkipped(t *testing.T) {
	for _, raw := range []string{"*0\r\n", "*-1\r\n", "*-5000000000\r\n"} {
		v, err := parseOneStatic(t, raw)
		if err != nil {
			t.Fatalf("%q: unexpected error %v", raw, err)
		}
		if v.Kind() != KindArray || len(v.Values()) != 0 {
			t.Fatalf("%q: parsed %#v, want an empty array", raw, v)
		}
	}
}
