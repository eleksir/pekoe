// @tag server
// @tag routing
package server

// asciiLower maps A-Z to a-z and leaves every other byte unchanged. C's
// case-insensitive command dict folds ASCII only (`dictGenCaseHashFunction` /
// `strcasecmp`, server.c:677-686); strings.ToLower would also fold Unicode code
// points and so resolve names C cannot match (C7-N3).
func asciiLower(s string) string {
	var b []byte
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			if b == nil {
				b = []byte(s)
			}
			b[i] = c + ('a' - 'A')
		}
	}
	if b == nil {
		return s
	}
	return string(b)
}

// token returns the operand of a C `strcasecmp` on an sds: the bytes up to the
// first NUL, ASCII-lowercased. C matches option and INFO-section tokens with
// strcasecmp, which stops at an embedded NUL, so "ON\x00x" is "on" (C7-N2).
// Values C compares byte-exactly (AUTH user, CLIENT KILL USER, stored names and
// prefixes) must not go through this helper; CLIENT KILL ADDR/LADDR use C
// strcmp, so they are NUL-truncated with truncateAtNUL instead (R206).
func token(b []byte) string {
	return asciiLower(truncateAtNUL(string(b)))
}
