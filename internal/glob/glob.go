// @tag glob
package glob

// Match implements Redis stringmatchlen (util.c:65-200) for pub/sub patterns:
// byte-oriented, case-sensitive, supports *, ?, [...], [^...], ranges and
// backslash escapes. It is not a regular expression matcher.
func Match(pattern, s string) bool {
	skipLongerMatches := false
	return matchImpl(pattern, s, &skipLongerMatches, 0)
}

// maxGlobNesting bounds pattern recursion, exactly as Redis does to stop
// abusive patterns (util.c:70).
const maxGlobNesting = 1000

// matchImpl walks the pattern and subject. A '*' preempts the token matcher
// because it consumes an arbitrary suffix; every other token is one byte of
// pattern and one byte of subject.
func matchImpl(pattern, s string, skipLongerMatches *bool, nesting int) bool {
	if nesting > maxGlobNesting {
		return false
	}
	p, i := 0, 0
	for p < len(pattern) && i < len(s) {
		if pattern[p] == '*' {
			return matchStar(pattern, s, p, i, skipLongerMatches, nesting)
		}
		nextP, nextI, ok := matchToken(pattern, s, p, i)
		if !ok {
			return false
		}
		p, i = nextP, nextI
		if i == len(s) {
			// The subject is exhausted: any remaining pattern is only a
			// match when it is a run of '*' (util.c:186-192).
			p = trimStars(pattern, p)
			break
		}
	}
	return p == len(pattern) && i == len(s)
}

// matchStar handles a '*' token: it collapses runs of '*', then tries every
// starting offset in the subject. It is terminal: the '*' branch either matches
// or exhausts the subject, never falls through to the next token
// (util.c:95-125).
func matchStar(pattern, s string, p, i int, skipLongerMatches *bool, nesting int) bool {
	for p+1 < len(pattern) && pattern[p+1] == '*' {
		p++
	}
	if p+1 == len(pattern) {
		return true
	}
	for i < len(s) {
		if matchImpl(pattern[p+1:], s[i:], skipLongerMatches, nesting+1) {
			return true
		}
		if *skipLongerMatches {
			return false
		}
		i++
	}
	*skipLongerMatches = true
	return false
}

// matchToken matches one non-'*' pattern token at p against s[i] and returns
// the indices to resume at. ok is false on a mismatch.
func matchToken(pattern, s string, p, i int) (nextP, nextI int, ok bool) {
	switch pattern[p] {
	case '?':
		// '?' matches any single byte.
		return p + 1, i + 1, true
	case '[':
		matched, next := matchClass(pattern, p+1, s[i])
		return next, i + 1, matched
	case '\\':
		return matchEscape(pattern, s, p, i)
	default:
		if pattern[p] != s[i] {
			return 0, 0, false
		}
		return p + 1, i + 1, true
	}
}

// matchEscape handles a backslash: a trailing backslash is a literal backslash,
// otherwise the escaped pattern byte must equal the subject byte
// (util.c:160-180).
func matchEscape(pattern, s string, p, i int) (nextP, nextI int, ok bool) {
	p++
	if p >= len(pattern) {
		if s[i] != '\\' {
			return 0, 0, false
		}
		return p, i + 1, true
	}
	if pattern[p] != s[i] {
		return 0, 0, false
	}
	return p + 1, i + 1, true
}

// matchClass matches a bracket class starting at j (just past '[') against c.
// It returns the index just past the closing ']'; for an unterminated class the
// index is the last pattern byte, because Redis runs the class to
// end-of-pattern ('[' is a class opener, never a literal byte,
// util.c:125-128).
func matchClass(pattern string, j int, c byte) (matched bool, next int) {
	negated := false
	if j < len(pattern) && pattern[j] == '^' {
		negated = true
		j++
	}
	for j < len(pattern) && pattern[j] != ']' {
		ok, following := matchClassElement(pattern, j, c)
		matched = matched || ok
		j = following
	}
	if j >= len(pattern) {
		// Unterminated class: point at the last pattern byte so the caller's
		// advance consumes the rest of the pattern like the C pointer walk.
		j = len(pattern) - 1
	}
	if negated {
		matched = !matched
	}
	return matched, j + 1
}

// matchClassElement matches the single class element at j: a backslash-escaped
// byte, a start-end range, or a literal byte. It returns the index of the next
// element.
func matchClassElement(pattern string, j int, c byte) (matched bool, next int) {
	if pattern[j] == '\\' && j+1 < len(pattern) {
		return pattern[j+1] == c, j + 2
	}
	if j+2 < len(pattern) && pattern[j+1] == '-' {
		start, end := pattern[j], pattern[j+2]
		if start > end {
			start, end = end, start
		}
		return c >= start && c <= end, j + 3
	}
	return pattern[j] == c, j + 1
}

// trimStars skips a run of '*' once the subject is exhausted.
func trimStars(pattern string, p int) int {
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p
}
