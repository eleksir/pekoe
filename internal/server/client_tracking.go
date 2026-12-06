// @tag server
// @tag client
package server

import (
	"fmt"
	"math"

	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// trackingOptions is the parsed CLIENT TRACKING option set.
type trackingOptions struct {
	bcast    bool
	optin    bool
	optout   bool
	noloop   bool
	redirect int64
	prefixes []string
}

// applyClientTracking implements CLIENT TRACKING ON|OFF and its option matrix.
// pekoe has no keyspace, so the state is only reported by CLIENT TRACKINGINFO
// and GETREDIR; no invalidation messages are ever generated.
func (s *Server) applyClientTracking(client *pubsub.Client, mode string, args [][]byte) (string, bool) {
	opts, msg, ok := s.parseTrackingOptions(args)
	if !ok {
		return msg, false
	}
	if mode == "off" {
		client.SetTracking(pubsub.TrackingState{})
		return "", true
	}
	if mode != "on" {
		return "syntax error", false
	}

	cur := client.Tracking()
	if msg, ok := checkTrackingCompatibility(cur, opts); !ok {
		return msg, false
	}
	client.SetTracking(pubsub.TrackingState{
		Enabled:  true,
		Bcast:    opts.bcast,
		Optin:    opts.optin,
		Optout:   opts.optout,
		Noloop:   opts.noloop,
		Caching:  cur.Caching,
		Redirect: opts.redirect,
		Prefixes: trackingPrefixes(cur.Prefixes, opts),
	})
	return "", true
}

// parseTrackingOptions scans the ON/OFF option list. The order of the checks is
// the source order: a dangling or duplicate REDIRECT is reported before the
// value is parsed, and flags are consumed in any order (networking.c:4714-4758).
func (s *Server) parseTrackingOptions(args [][]byte) (trackingOptions, string, bool) {
	opts := trackingOptions{}
	seenRedirect := false
	for i := 0; i < len(args); i++ {
		opt := token(args[i])
		if applyTrackingFlag(&opts, opt) {
			continue
		}
		switch opt {
		case "redirect":
			id, next, msg, ok := s.parseTrackingRedirect(args, i, seenRedirect)
			if !ok {
				return opts, msg, false
			}
			opts.redirect = id
			seenRedirect = true
			i = next
		case "prefix":
			if i+1 >= len(args) {
				return opts, "syntax error", false
			}
			opts.prefixes = append(opts.prefixes, string(args[i+1]))
			i++
		default:
			return opts, "syntax error", false
		}
	}
	return opts, "", true
}

// applyTrackingFlag sets one of the boolean options and reports whether opt was
// a flag (so the caller's switch handles REDIRECT/PREFIX/unknown).
func applyTrackingFlag(opts *trackingOptions, opt string) bool {
	switch opt {
	case "bcast":
		opts.bcast = true
	case "optin":
		opts.optin = true
	case "optout":
		opts.optout = true
	case "noloop":
		opts.noloop = true
	default:
		return false
	}
	return true
}

// parseTrackingRedirect parses `REDIRECT <id>`; it returns the index of the
// value. Bounds and duplicate checks precede the value parse, which precedes the
// existence check (networking.c:4717-4740).
func (s *Server) parseTrackingRedirect(args [][]byte, i int, seen bool) (id int64, next int, msg string, ok bool) {
	if i+1 >= len(args) {
		return 0, i, "syntax error", false
	}
	if seen {
		return 0, i, "A client can only redirect to a single other client", false
	}
	id, parsed := parseStrictInt64(args[i+1])
	if !parsed {
		return 0, i, "value is not an integer or out of range", false
	}
	if id <= 0 {
		return 0, i, "The client ID you want redirect to does not exist", false
	}
	if s.hub.GetClient(uint64(id)) == nil {
		return 0, i, "The client ID you want redirect to does not exist", false
	}
	return id, i + 1, "", true
}

// checkTrackingCompatibility runs the ON-only checks in source order:
// PREFIX requires BCAST, the BCAST mode cannot change while tracking, then the
// OPTIN/OPTOUT rules, then prefix collisions (networking.c:4761-4817).
func checkTrackingCompatibility(cur pubsub.TrackingState, opts trackingOptions) (string, bool) {
	if !opts.bcast && len(opts.prefixes) > 0 {
		return "PREFIX option requires BCAST mode to be enabled", false
	}
	if cur.Enabled && cur.Bcast != opts.bcast {
		return "You can't switch BCAST mode on/off before disabling tracking for this client, and then re-enabling it with a different mode.", false
	}
	if msg, ok := checkTrackingModeOptions(cur, opts); !ok {
		return msg, false
	}
	if opts.bcast {
		return checkPrefixCollisions(cur.Prefixes, opts.prefixes)
	}
	return "", true
}

// checkTrackingModeOptions covers the OPTIN/OPTOUT compatibility rules
// (networking.c:4784-4810).
func checkTrackingModeOptions(cur pubsub.TrackingState, opts trackingOptions) (string, bool) {
	if opts.bcast && (opts.optin || opts.optout) {
		return "OPTIN and OPTOUT are not compatible with BCAST", false
	}
	if opts.optin && opts.optout {
		return "You can't specify both OPTIN mode and OPTOUT mode", false
	}
	if (opts.optin && cur.Optout) || (opts.optout && cur.Optin) {
		return "You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then re-enabling it with a different mode.", false
	}
	return "", true
}

// trackingPrefixes retains the existing prefix set and adds the provided ones;
// BCAST with no PREFIX adds the empty prefix without a collision check
// (tracking.c:183-190).
func trackingPrefixes(existing []string, opts trackingOptions) []string {
	prefixes := append([]string(nil), existing...)
	if !opts.bcast {
		return prefixes
	}
	if len(opts.prefixes) == 0 {
		return appendUniquePrefix(prefixes, "")
	}
	for _, p := range opts.prefixes {
		prefixes = appendUniquePrefix(prefixes, p)
	}
	return prefixes
}

// checkPrefixCollisions mirrors Redis checkPrefixCollisionsOrReply
// (tracking.c:94-133): for each provided prefix, check every existing prefix,
// then every later provided prefix. An earlier provided-vs-provided collision
// therefore preempts a later existing collision. The two error texts render the
// prefixes with C `%s`, so an embedded NUL ends the rendered text (the stored
// prefix keeps its full bytes; R207b).
func checkPrefixCollisions(existing, provided []string) (string, bool) {
	for i, p := range provided {
		for _, old := range existing {
			if prefixesOverlap(p, old) {
				return fmt.Sprintf("Prefix '%s' overlaps with an existing prefix '%s'. Prefixes for a single client must not overlap.", truncateAtNUL(p), truncateAtNUL(old)), false
			}
		}
		for j := i + 1; j < len(provided); j++ {
			if prefixesOverlap(p, provided[j]) {
				return fmt.Sprintf("Prefix '%s' overlaps with another provided prefix '%s'. Prefixes for a single client must not overlap.", truncateAtNUL(p), truncateAtNUL(provided[j])), false
			}
		}
	}
	return "", true
}

// appendUniquePrefix adds p unless it is already registered, mirroring the
// radix-tree insert used by Redis (a duplicate is a no-op).
func appendUniquePrefix(prefixes []string, p string) []string {
	for _, old := range prefixes {
		if old == p {
			return prefixes
		}
	}
	return append(prefixes, p)
}

func prefixesOverlap(a, b string) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	return a[:n] == b[:n]
}

// writeClientTrackingInfo emits the RESP2 form of CLIENT TRACKINGINFO.
// Redis encodes a map of 3 pairs as a 6-element array in RESP2; flags are a
// set (array in RESP2), redirect is an integer, prefixes an array of bulks.
func writeClientTrackingInfo(client *pubsub.Client, w *ConnWriter) {
	st := client.Tracking()

	flags := make([]protocol.Value, 0, 8)
	if st.Enabled {
		flags = append(flags, protocol.NewBulkString("on"))
	} else {
		flags = append(flags, protocol.NewBulkString("off"))
	}
	if st.Bcast {
		flags = append(flags, protocol.NewBulkString("bcast"))
	}
	if st.Optin {
		flags = append(flags, protocol.NewBulkString("optin"))
		if st.Caching {
			flags = append(flags, protocol.NewBulkString("caching-yes"))
		}
	}
	if st.Optout {
		flags = append(flags, protocol.NewBulkString("optout"))
		if st.Caching {
			flags = append(flags, protocol.NewBulkString("caching-no"))
		}
	}
	if st.Noloop {
		flags = append(flags, protocol.NewBulkString("noloop"))
	}

	redirect := int64(-1)
	if st.Enabled {
		redirect = st.Redirect
	}
	prefixes := make([]protocol.Value, 0, len(st.Prefixes))
	for _, p := range st.Prefixes {
		prefixes = append(prefixes, protocol.NewBulk([]byte(p)))
	}

	w.WriteMap([]protocol.Value{
		protocol.NewBulkString("flags"), protocol.NewSet(flags),
		protocol.NewBulkString("redirect"), protocol.NewInt(redirect),
		protocol.NewBulkString("prefixes"), protocol.NewArray(prefixes),
	})
}

// parseStrictInt64 mirrors Redis string2ll (util.c:487-551): no spaces, no '+',
// no leading zeroes (except the single character "0"), no "-0".
func parseStrictInt64(b []byte) (int64, bool) {
	s := string(b)
	negative := false
	if len(s) > 0 && s[0] == '-' {
		negative = true
		s = s[1:]
	}
	if negative && s == "0" {
		return 0, false // string2ll rejects "-0"
	}
	v, ok := parseCanonicalUint(s)
	if !ok {
		return 0, false
	}
	if negative {
		if v > uint64(math.MaxInt64)+1 {
			return 0, false
		}
		if v == uint64(math.MaxInt64)+1 {
			return math.MinInt64, true
		}
		// v <= MaxInt64 here, so the negation stays in range.
		return -saturatingInt64(v), true
	}
	if v > math.MaxInt64 {
		return 0, false
	}
	return saturatingInt64(v), true
}

// parseCanonicalUint parses a canonical non-negative decimal run: a single "0"
// or a first digit 1-9 followed by digits, with a uint64 overflow guard.
func parseCanonicalUint(s string) (uint64, bool) {
	if s == "0" {
		return 0, true
	}
	if s == "" || s[0] < '1' || s[0] > '9' {
		return 0, false
	}
	var v uint64
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		d := uint64(s[i] - '0')
		if v > (math.MaxUint64-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return v, true
}
