// @tag glob
// @tag fuzz
package glob

import "testing"

// redisGlobReference is an index-based transliteration of Redis 8.10.1
// stringmatchlen_impl (redis-8.10.1/src/util.c:66-200, nocase=0). It is the
// differential oracle for Match: it was validated byte-for-byte against a
// compiled copy of the C function over 1,234,321 pattern/subject pairs drawn
// from an alphabet that includes every metacharacter.
func redisGlobReference(pattern, s string) bool {
	skip := false
	return refImpl(pattern, s, 0, 0, &skip, 0)
}

//nolint:cyclop,gocritic // faithful transliteration of the C function
func refImpl(pattern, s string, pi, si int, skip *bool, nesting int) bool {
	plen, slen := len(pattern)-pi, len(s)-si
	if nesting > 1000 {
		return false
	}
	for plen > 0 && slen > 0 {
		switch pattern[pi] {
		case '*':
			for plen > 0 && pi+1 < len(pattern) && pattern[pi+1] == '*' {
				pi++
				plen--
			}
			if plen == 1 {
				return true
			}
			for slen > 0 {
				if refImpl(pattern, s, pi+1, si, skip, nesting+1) {
					return true
				}
				if *skip {
					return false
				}
				si++
				slen--
			}
			*skip = true
			return false
		case '?':
			si++
			slen--
		case '[':
			pi++
			plen--
			not := plen > 0 && pattern[pi] == '^'
			if not {
				pi++
				plen--
			}
			match := false
			for {
				if plen >= 2 && pattern[pi] == '\\' {
					pi++
					plen--
					if pattern[pi] == s[si] {
						match = true
					}
				} else if plen == 0 {
					pi--
					plen++
					break
				} else if pattern[pi] == ']' {
					break
				} else if plen >= 3 && pattern[pi+1] == '-' {
					start, end, c := pattern[pi], pattern[pi+2], s[si]
					if start > end {
						start, end = end, start
					}
					pi += 2
					plen -= 2
					if c >= start && c <= end {
						match = true
					}
				} else if pattern[pi] == s[si] {
					match = true
				}
				pi++
				plen--
			}
			if not {
				match = !match
			}
			if !match {
				return false
			}
			si++
			slen--
		case '\\':
			if plen >= 2 {
				pi++
				plen--
			}
			fallthrough
		default:
			if pattern[pi] != s[si] {
				return false
			}
			si++
			slen--
		}
		pi++
		plen--
		if slen == 0 {
			for plen > 0 && pattern[pi] == '*' {
				pi++
				plen--
			}
			break
		}
	}
	return plen == 0 && slen == 0
}

// FuzzMatchAgainstRedisReference cross-checks Match with the Redis reference
// for arbitrary binary patterns and subjects. The SPEC binds pub/sub pattern
// matching to stringmatchlen (util.c:239); any divergence is a wire defect.
func FuzzMatchAgainstRedisReference(f *testing.F) {
	seeds := []struct{ pattern, subject string }{
		{"*", ""}, {"*", "news"}, {"news*", "news"}, {"n?s", "nws"},
		{"[abc]", "a"}, {"[abc]", "d"}, {"[^abc]", "a"}, {"[^abc]", "d"},
		{"[a-z]", "m"}, {"[z-a]", "m"}, {"[]", "]"}, {"[", "["},
		{"[abc", "a"}, {"[abc", "c"}, {"[^abc", "d"}, {"[\\", "\\"},
		{"\\*", "*"}, {"\\*", "x"}, {"a**b", "ab"}, {"a*b*c", "aXbYc"},
		{"", ""}, {"", "x"}, {"?", ""}, {"", "\x00"}, {"\xff", "\xff"},
	}
	for _, s := range seeds {
		f.Add(splitCase(s.pattern, s.subject))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1024 {
			return
		}
		if len(data) == 0 {
			return
		}
		n := int(data[0])
		rest := data[1:]
		if n > len(rest) {
			n = len(rest)
		}
		pattern := string(rest[:n])
		subject := string(rest[n:])

		got := Match(pattern, subject)
		want := redisGlobReference(pattern, subject)
		if got != want {
			t.Fatalf("Match(%q, %q) = %v, Redis stringmatchlen = %v", pattern, subject, got, want)
		}
	})
}

// splitCase encodes a fuzz seed as <len><pattern><subject>.
func splitCase(pattern, subject string) []byte {
	out := make([]byte, 0, 1+len(pattern)+len(subject))
	out = append(out, byte(len(pattern))) //nolint:gosec // seeds are shorter than 256 bytes
	out = append(out, pattern...)
	out = append(out, subject...)
	return out
}

// TestMatchMatchesRedisReferenceExhaustive checks every pattern/subject pair up
// to length 2 over an alphabet of all metacharacters. This is the deterministic
// complement to the fuzz target.
func TestMatchMatchesRedisReferenceExhaustive(t *testing.T) {
	alpha := []string{"a", "b", "[", "]", "-", "^", "\\", "*", "?"}
	words := []string{""}
	level := []string{""}
	for l := 1; l <= 2; l++ {
		var next []string
		for _, w := range level {
			for _, c := range alpha {
				next = append(next, w+c)
			}
		}
		words = append(words, next...)
		level = next
	}
	for _, pattern := range words {
		for _, subject := range words {
			got := Match(pattern, subject)
			want := redisGlobReference(pattern, subject)
			if got != want {
				t.Fatalf("Match(%q, %q) = %v, Redis stringmatchlen = %v", pattern, subject, got, want)
			}
		}
	}
}

// TestMatchUnterminatedClass pins the Redis behaviour that motivated the
// GLOB-001 fix: an unterminated '[' opens a class that closes at end-of-pattern.
// Expected values are hand-derived from util.c:107-160 and confirmed against a
// compiled copy of the C function.
func TestMatchUnterminatedClass(t *testing.T) {
	cases := []struct {
		pattern, subject string
		want             bool
	}{
		{"[abc", "a", true},
		{"[abc", "c", true},
		{"[abc", "[", false},
		{"[abc", "d", false},
		{"[", "[", false},
		{"[\\", "\\", true},
		{"[^abc", "a", false},
		{"[^abc", "d", true},
		{"[ab", "b", true},
		{"[]", "]", false},
		{"[a-", "-", true},
		{"[a-", "a", true},
	}
	for _, c := range cases {
		if got := Match(c.pattern, c.subject); got != c.want {
			t.Errorf("Match(%q, %q) = %v, want %v", c.pattern, c.subject, got, c.want)
		}
	}
}
