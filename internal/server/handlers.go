// @tag server
// @tag handlers:pubsub
package server

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/eleksir/pekoe/internal/logger"
	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// handleSubscribe processes SUBSCRIBE command.
// SUBSCRIBE channel [channel ...] - Subscribe to one or more channels.
// The hub's ordered op adds the subscription and enqueues the ack as one
// atomic step with respect to fan-out, so a message for the new subscription
// never precedes its ack (target ordering rule; A4).
func (s *Server) handleSubscribe(client *pubsub.Client, channels [][]byte, writer *ConnWriter) error {
	if len(channels) == 0 {
		writer.WriteError("ERR wrong number of arguments for 'subscribe' command")
		return nil
	}

	for _, ch := range channels {
		channel := string(ch)
		newSub := s.hub.SubscribeOrdered(client, channel)
		if newSub {
			logger.Debug("client=%s event=subscribe channel=%s", client.RemoteAddr(), logValue(channel))
		}
	}
	return nil
}

// handleUnsubscribe processes UNSUBSCRIBE command.
// UNSUBSCRIBE [channel [channel ...]] - Unsubscribe from channels.
// If no channels specified, unsubscribe from all. Each named removal and its
// ack are one atomic step with respect to fan-out (target ordering rule; A4).
func (s *Server) handleUnsubscribe(client *pubsub.Client, channels [][]byte, writer *ConnWriter) error {
	if len(channels) == 0 {
		chans := client.GetChannels()
		if len(chans) == 0 {
			// Redis emits one ack with a null target and the remaining total count.
			// No registry mutation is involved, so there is no ordering hazard.
			writer.WritePush([]protocol.Value{
				protocol.NewBulkString("unsubscribe"),
				protocol.NewNull(),
				protocol.NewInt(int64(client.TotalSubscriptionCount())),
			})
			return nil
		}
		for _, ch := range chans {
			s.hub.UnsubscribeOrdered(client, ch)
		}
		return nil
	}
	for _, ch := range channels {
		channel := string(ch)
		removed := s.hub.UnsubscribeOrdered(client, channel)
		if removed {
			logger.Debug("client=%s event=unsubscribe channel=%s", client.RemoteAddr(), logValue(channel))
		}
	}
	return nil
}

// handlePublish processes PUBLISH command.
// PUBLISH channel message - Publish a message to a channel.
// The hub's ordered op snapshots deliveries, enqueues the publisher's ":n"
// reply before its own push frames (PUB-020) and enqueues every delivery
// frame as one atomic step, so one publish's frames per subscriber are
// contiguous (target ordering rule; A4).
func (s *Server) handlePublish(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	if len(args) != 2 {
		writer.WriteError("ERR wrong number of arguments for 'publish' command")
		return nil
	}

	channel := string(args[0])
	message := args[1]
	suppress := client != nil && client.ReplySuppressed()
	receivers := s.hub.PublishOrdered(client, suppress, channel, message)
	publishClient := ""
	if client != nil {
		publishClient = client.RemoteAddr()
	}
	logger.Debug("client=%s event=publish channel=%s receivers=%d", publishClient, logValue(channel), receivers)
	return nil
}

// handlePubsub processes PUBSUB subcommands for introspection.
// nolint: cyclop
func (s *Server) handlePubsub(args [][]byte, writer *ConnWriter) error {
	if len(args) == 0 {
		writer.WriteError("ERR wrong number of arguments for 'pubsub' command")
		return nil
	}

	subcmd := asciiLower(string(args[0]))
	wrongArgs := func(sub string) {
		writer.WriteError("ERR wrong number of arguments for 'pubsub|" + sub + "' command")
	}
	subcommandSyntax := func() {
		writer.WriteError("ERR unknown subcommand or wrong number of arguments for '" + string(args[0]) + "'. Try PUBSUB HELP.")
	}

	switch subcmd {
	case "numsub":
		// Bare NUMSUB is valid and replies an empty array.
		channels := args[1:]
		result := make([]protocol.Value, 0, len(channels)*2)
		for _, ch := range channels {
			channel := string(ch)
			count := s.hub.ChannelCount(channel)
			result = append(result, protocol.NewBulk(ch), protocol.NewInt(int64(count)))
		}
		writer.WriteArray(result)

	case "channels":
		if len(args) > 2 {
			subcommandSyntax()
			return nil
		}
		var channels []string
		if len(args) == 1 {
			channels = s.hub.AllChannels()
		} else {
			channels = s.hub.ChannelList(string(args[1]))
		}
		result := make([]protocol.Value, 0, len(channels))
		for _, ch := range channels {
			result = append(result, protocol.NewBulkString(ch))
		}
		writer.WriteArray(result)

	case "shardchannels":
		if len(args) > 2 {
			subcommandSyntax()
			return nil
		}
		writer.WriteArray([]protocol.Value{})

	case "shardnumsub":
		channels := args[1:]
		result := make([]protocol.Value, 0, len(channels)*2)
		for _, ch := range channels {
			result = append(result, protocol.NewBulk(ch), protocol.NewInt(0))
		}
		writer.WriteArray(result)

	case "numpat":
		if len(args) != 1 {
			wrongArgs("numpat")
			return nil
		}
		writer.WriteInt(int64(s.hub.PatternCount()))

	case "help":
		if len(args) != 1 {
			wrongArgs("help")
			return nil
		}
		writePubsubHelp(writer)

	default:
		writer.WriteError("ERR unknown subcommand '" + truncate128(string(args[0])) + "'. Try PUBSUB HELP.")
	}
	return nil
}

// handlePing processes PING command.
// PING [message] - returns PONG, the message as a bulk, or the RESP2 pub/sub
// array form ["pong", message-or-empty].
func (s *Server) handlePing(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	if len(args) > 1 {
		writer.WriteError("ERR wrong number of arguments for 'ping' command")
		return nil
	}
	if client != nil && client.IsPubsub() && client.Resp() == 2 {
		msg := []byte{}
		if len(args) == 1 {
			msg = args[0]
		}
		writer.WriteArray([]protocol.Value{
			protocol.NewBulkString("pong"),
			protocol.NewBulk(msg),
		})
		return nil
	}
	if len(args) == 1 {
		writer.WriteBulk(args[0])
		return nil
	}
	writer.WriteStatus("PONG")
	return nil
}

// handleQuit processes QUIT command.
// QUIT - Close the connection gracefully.
func (s *Server) handleQuit(client *pubsub.Client, writer *ConnWriter) error {
	writer.WriteStatus("OK")
	return ErrQuit
}

// handleClient processes CLIENT command.
// CLIENT subcommand [argument [argument ...]]
// nolint: cyclop
func (s *Server) handleClient(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	if len(args) == 0 {
		writer.WriteError("ERR wrong number of arguments for 'client' command")
		return nil
	}

	subcmd := asciiLower(string(args[0]))
	wrongArgs := func(sub string) {
		writer.WriteError("ERR wrong number of arguments for 'client|" + sub + "' command")
	}
	syntaxError := func() { writer.WriteError("ERR syntax error") }
	onOff := func(sub string) (bool, bool) {
		if len(args) != 2 {
			wrongArgs(sub)
			return false, false
		}
		switch token(args[1]) {
		case "on":
			return true, true
		case "off":
			return false, true
		default:
			syntaxError()
			return false, false
		}
	}

	switch subcmd {
	case "id":
		if len(args) != 1 {
			wrongArgs("id")
			return nil
		}
		// Client IDs are sequential and never approach MaxInt64.
		writer.WriteInt(saturatingInt64(client.ID()))

	case "setname":
		if len(args) != 2 {
			wrongArgs("setname")
			return nil
		}
		name := string(args[1])
		// Redis allows an empty name (clears the name) and has no length cap.
		if !isValidClientName(name) {
			writer.WriteError("ERR Client names cannot contain spaces, newlines or special characters.")
			return nil
		}
		client.SetName(name)
		writer.WriteStatus("OK")

	case "getname":
		if len(args) != 1 {
			wrongArgs("getname")
			return nil
		}
		name := client.GetName()
		if name == "" {
			writer.WriteNull()
		} else {
			writer.WriteBulk([]byte(name))
		}

	case "list":
		clientList, errMsg := s.buildClientList(args[1:])
		if errMsg != "" {
			writer.WriteError(errMsg)
			return nil
		}
		writer.WriteVerbatim([]byte(clientList), "txt")

	case "info":
		if len(args) != 1 {
			wrongArgs("info")
			return nil
		}
		// Redis CLIENT INFO ends with a newline; CLIENT LIST uses the same line
		// format but its own line terminator.
		writer.WriteVerbatim([]byte(client.InfoString()+"\n"), "txt")

	case "kill":
		if len(args) < 2 {
			wrongArgs("kill")
			return nil
		}
		filters := args[1:]
		count, err := s.handleClientKill(client, filters)
		if err != nil {
			writer.WriteError(err.Error())
			return nil
		}
		if len(filters) == 1 {
			writer.WriteStatus("OK")
		} else {
			writer.WriteInt(int64(count))
		}

	case "pause":
		if len(args) < 2 {
			wrongArgs("pause")
			return nil
		}
		if len(args) > 3 {
			writer.WriteError("ERR unknown subcommand or wrong number of arguments for '" + truncate128(string(args[0])) + "'. Try CLIENT HELP.")
			return nil
		}
		pauseAll := true
		if len(args) == 3 {
			switch token(args[2]) {
			case "write":
				pauseAll = false
			case "all":
				pauseAll = true
			default:
				writer.WriteError("ERR CLIENT PAUSE mode must be WRITE or ALL")
				return nil
			}
		}
		ms, ok := parseStrictInt64(args[1])
		if !ok {
			writer.WriteError("ERR timeout is not an integer or out of range")
			return nil
		}
		if ms < 0 {
			writer.WriteError("ERR timeout is negative")
			return nil
		}
		// A14: C rejects only a deadline that overflows the int64-millisecond
		// `now + tval` arithmetic (timeout.c:173-177); anything smaller is
		// accepted, even when it exceeds time.Duration's ~292-year range —
		// the internal deadline is saturated instead.
		if ms > math.MaxInt64-time.Now().UnixMilli() {
			writer.WriteError("ERR timeout is out of range")
			return nil
		}
		var d time.Duration
		if ms > maxClientPauseMillis {
			// Saturate: the millisecond deadline fits C's arithmetic but
			// exceeds time.Duration's range; the pause is effectively eternal.
			d = time.Duration(math.MaxInt64)
		} else {
			d = time.Duration(ms) * time.Millisecond
		}
		s.pauseClients(d, pauseAll)
		writer.WriteStatus("OK")

	case "unpause":
		if len(args) != 1 {
			wrongArgs("unpause")
			return nil
		}
		s.unpauseClients()
		writer.WriteStatus("OK")

	case "reply":
		// CLIENT REPLY ON|OFF|SKIP
		if len(args) != 2 {
			wrongArgs("reply")
			return nil
		}
		switch token(args[1]) {
		case "on":
			client.SetReplyMode(pubsub.ReplyOn)
			writer.WriteStatus("OK")
		case "off":
			client.SetReplyMode(pubsub.ReplyOff)
		case "skip":
			client.SetReplyMode(pubsub.ReplySkip)
		default:
			syntaxError()
		}

	case "tracking":
		if len(args) < 2 {
			wrongArgs("tracking")
			return nil
		}
		mode := token(args[1])
		if msg, ok := s.applyClientTracking(client, mode, args[2:]); !ok {
			writer.WriteError("ERR " + msg)
			return nil
		}
		writer.WriteStatus("OK")

	case "no-evict":
		on, ok := onOff("no-evict")
		if !ok {
			return nil
		}
		client.SetNoEvict(on)
		writer.WriteStatus("OK")

	case "no-touch":
		on, ok := onOff("no-touch")
		if !ok {
			return nil
		}
		client.SetNoTouch(on)
		writer.WriteStatus("OK")

	case "caching":
		if len(args) != 2 {
			wrongArgs("caching")
			return nil
		}
		st := client.Tracking()
		if !st.Enabled {
			writer.WriteError("ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled")
			return nil
		}
		switch token(args[1]) {
		case "yes":
			if !st.Optin {
				writer.WriteError("ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.")
				return nil
			}
		case "no":
			if !st.Optout {
				writer.WriteError("ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.")
				return nil
			}
		default:
			syntaxError()
			return nil
		}
		st.Caching = true
		client.SetTracking(st)
		writer.WriteStatus("OK")

	case "getredir":
		if len(args) != 1 {
			wrongArgs("getredir")
			return nil
		}
		st := client.Tracking()
		if st.Enabled {
			writer.WriteInt(st.Redirect)
		} else {
			writer.WriteInt(-1)
		}

	case "trackinginfo":
		if len(args) != 1 {
			wrongArgs("trackinginfo")
			return nil
		}
		writeClientTrackingInfo(client, writer)

	case "setinfo":
		if len(args) != 3 {
			wrongArgs("setinfo")
			return nil
		}
		attr := token(args[1])
		if attr != "lib-name" && attr != "lib-ver" {
			writer.WriteError("ERR Unrecognized option '" + truncateAtNUL(string(args[1])) + "'")
			return nil
		}
		val := string(args[2])
		if !isValidClientAttr(val) {
			writer.WriteError("ERR " + truncateAtNUL(string(args[1])) + " cannot contain spaces, newlines or special characters.")
			return nil
		}
		if attr == "lib-name" {
			client.SetLibName(val)
		} else {
			client.SetLibVer(val)
		}
		writer.WriteStatus("OK")

	case "unblock":
		if len(args) < 2 {
			wrongArgs("unblock")
			return nil
		}
		if len(args) > 3 {
			writer.WriteError("ERR unknown subcommand or wrong number of arguments for '" + truncate128(string(args[0])) + "'. Try CLIENT HELP.")
			return nil
		}
		if len(args) == 3 {
			reason := token(args[2])
			if reason != "timeout" && reason != "error" {
				writer.WriteError("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR")
				return nil
			}
		}
		if _, ok := parseStrictInt64(args[1]); !ok {
			writer.WriteError("ERR value is not an integer or out of range")
			return nil
		}
		// pekoe never blocks clients on keyspace operations.
		writer.WriteInt(0)

	case "help":
		if len(args) != 1 {
			wrongArgs("help")
			return nil
		}
		writeClientHelp(writer)

	default:
		writer.WriteError("ERR unknown subcommand '" + truncate128(string(args[0])) + "'. Try CLIENT HELP.")
	}
	return nil
}

// isValidClientName checks a CLIENT SETNAME value. Redis allows an empty name
// (which clears the current name) and validates every byte in [0x21..0x7e];
// there is no length cap.
func isValidClientName(name string) bool {
	return isValidClientAttr(name)
}

// isValidClientAttr implements Redis validateClientAttr: every byte must be
// printable ASCII excluding space ([!..~]); the empty string is valid. C walks
// a NUL-terminated string, so validation stops at the first NUL and bytes
// after it are stored unvalidated — the SPEC pins that quirk as normative
// (client-setname.md:36-41, B7).
func isValidClientAttr(value string) bool {
	if i := strings.IndexByte(value, 0); i >= 0 {
		value = value[:i]
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '!' || value[i] > '~' {
			return false
		}
	}
	return true
}

// buildClientList implements CLIENT LIST [TYPE type] [ID id ...].
// It returns the bulk payload and a Redis error message (empty on success).
func (s *Server) buildClientList(args [][]byte) (string, string) {
	clients := s.hub.GetAllClients()
	if len(args) == 0 {
		return clientListAll(clients), ""
	}
	switch token(args[0]) {
	case "type":
		return clientListByType(clients, args)
	case "id":
		return clientListByID(s.hub, args)
	default:
		return "", "ERR syntax error"
	}
}

// clientListAll renders one line per client.
func clientListAll(clients []*pubsub.Client) string {
	var b strings.Builder
	for _, c := range clients {
		b.WriteString(c.ListString())
		b.WriteByte('\n')
	}
	return b.String()
}

// clientListByType filters the list by CLIENT LIST TYPE type.
func clientListByType(clients []*pubsub.Client, args [][]byte) (string, string) {
	if len(args) != 2 {
		return "", "ERR syntax error"
	}
	wantPubsub, ok, none := clientTypeFilter(token(args[1]))
	if !ok {
		return "", "ERR Unknown client type '" + truncateAtNUL(string(args[1])) + "'"
	}
	if none {
		// pekoe has no replica/master clients; valid type, no matches.
		return "", ""
	}
	var b strings.Builder
	for _, c := range clients {
		if c.IsPubsub() == wantPubsub {
			b.WriteString(c.ListString())
			b.WriteByte('\n')
		}
	}
	return b.String(), ""
}

// clientTypeFilter maps a CLIENT LIST TYPE name to the pubsub predicate:
// ok is false for an unknown name and none for a valid type pekoe never has.
func clientTypeFilter(typeName string) (wantPubsub, ok, none bool) {
	switch typeName {
	case "normal":
		return false, true, false
	case "pubsub":
		return true, true, false
	case "master", "slave", "replica":
		return false, true, true
	default:
		return false, false, false
	}
}

// clientListByID filters the list by the CLIENT LIST ID id ... arguments.
// Unknown ids are skipped without an error, and a non-positive id matches no
// client: C's lookupClientByID takes a uint64, so a negative parsed id
// converts to a huge value (C8-K2).
func clientListByID(hub pubsubHub, args [][]byte) (string, string) {
	if len(args) < 2 {
		return "", "ERR syntax error"
	}
	var b strings.Builder
	for _, raw := range args[1:] {
		id, ok := parseStrictInt64(raw)
		if !ok {
			return "", "ERR Invalid client ID"
		}
		if id <= 0 {
			continue
		}
		c := hub.GetClient(uint64(id))
		if c == nil {
			continue
		}
		b.WriteString(c.ListString())
		b.WriteByte('\n')
	}
	return b.String(), ""
}

// handleClientKill implements CLIENT KILL in both forms:
//
//	CLIENT KILL <ip:port>                       (old form, +OK / No such client)
//	CLIENT KILL <option> <value> [<option> ...] (new form, :count)
//
// Filters are ANDed. MAXAGE is in seconds and kills clients whose age is
// greater than or equal to the threshold. The issuing client is skipped by
// default in the new form and may be killed in the old form; a self-kill is
// deferred until after the reply is flushed.
// nolint: cyclop
func (s *Server) handleClientKill(currentClient *pubsub.Client, args [][]byte) (int, error) {
	if len(args) == 0 {
		return 0, fmt.Errorf("ERR wrong number of arguments for 'client|kill' command")
	}

	oldForm := len(args) == 1
	skipMe := !oldForm
	var killID uint64
	var killAddr, killLaddr string
	var hasAddr, hasLaddr bool
	var killType string
	var killUser string
	var maxAge int64

	if oldForm {
		// C compares the old-form address with strcmp (networking.c:4533,4604),
		// so an embedded NUL ends the filter value.
		killAddr = truncateAtNUL(string(args[0]))
		hasAddr = true
	} else {
		// Parse pairs left to right so `ID ID 5` reports the ID value error (R64).
		for i := 0; i < len(args); i += 2 {
			if i+1 >= len(args) {
				return 0, fmt.Errorf("ERR syntax error")
			}
			opt := token(args[i])
			val := string(args[i+1])
			valToken := token(args[i+1])
			switch opt {
			case "id":
				id, ok := parseStrictInt64(args[i+1])
				if !ok || id <= 0 {
					return 0, fmt.Errorf("ERR client-id should be greater than 0")
				}
				killID = uint64(id)
			case "maxage":
				n, ok := parseStrictInt64(args[i+1])
				if !ok {
					return 0, fmt.Errorf("ERR maxage is not an integer or out of range")
				}
				if n <= 0 {
					return 0, fmt.Errorf("ERR maxage should be greater than 0")
				}
				maxAge = n
			case "type":
				switch valToken {
				case "normal", "master", "slave", "replica", "pubsub":
					killType = valToken
				default:
					return 0, fmt.Errorf("ERR Unknown client type '%s'", truncateAtNUL(val))
				}
			case "addr":
				// ADDR/LADDR are compared with C strcmp (networking.c:4604-4605):
				// the filter value stops at an embedded NUL.
				killAddr = truncateAtNUL(val)
				hasAddr = true
			case "laddr":
				killLaddr = truncateAtNUL(val)
				hasLaddr = true
			case "user":
				if val != "default" {
					return 0, fmt.Errorf("ERR No such user '%s'", truncateAtNUL(val))
				}
				killUser = val
			case "skipme":
				switch valToken {
				case "yes":
					skipMe = true
				case "no":
					skipMe = false
				default:
					return 0, fmt.Errorf("ERR syntax error")
				}
			default:
				return 0, fmt.Errorf("ERR syntax error")
			}
		}
	}

	now := time.Now()
	killed := 0
	for _, c := range s.hub.GetAllClients() {
		if skipMe && currentClient != nil && c.ID() == currentClient.ID() {
			continue
		}
		// An explicitly supplied empty ADDR/LADDR is a real filter value:
		// Redis compares it against a non-empty peer/local id, so it matches
		// nobody. Only an absent filter is a wildcard.
		if hasAddr && c.RemoteAddr() != killAddr {
			continue
		}
		if hasLaddr && c.LocalAddr() != killLaddr {
			continue
		}
		if killID != 0 && c.ID() != killID {
			continue
		}
		if killUser != "" && killUser != "default" {
			continue
		}
		if killType != "" && !clientMatchesType(c, killType) {
			continue
		}
		if maxAge > 0 {
			age := int64(now.Sub(c.CreatedAt()).Seconds())
			if age < maxAge {
				continue
			}
		}

		if currentClient != nil && c.ID() == currentClient.ID() {
			c.MarkCloseAfterReply()
		} else {
			// UnregisterClient removes the victim from the registry and from
			// every channel/pattern registry (and clears its own sets) in one
			// hub-lock step. A separate UnsubscribeAll before it left a window in
			// which the still-registered victim's in-flight SUBSCRIBE could
			// re-register and receive a frame (C8-K8). C frees the victim
			// synchronously (networking.c:4612-4618).
			s.hub.UnregisterClient(c)
			_ = c.CloseNow()
		}
		killed++
	}

	if oldForm && killed == 0 {
		return 0, fmt.Errorf("ERR No such client")
	}
	return killed, nil
}

// clientMatchesType maps a CLIENT KILL/LIST TYPE name to a connection.
// pekoe only has normal and pubsub connections.
func clientMatchesType(c *pubsub.Client, typeName string) bool {
	switch typeName {
	case "normal":
		return !c.IsPubsub()
	case "pubsub":
		return c.IsPubsub()
	default:
		return false // master/slave/replica do not exist in pekoe
	}
}

// handleSelect processes SELECT command.
// SELECT db - Switch to a different database (0-15).
// For pekoe (pubsub-only), this only tracks the selected DB for client compatibility.
// The database count is fixed at MaxDatabases (16, matching Redis' default
// `databases` setting); pekoe does not expose it as a config key.
func (s *Server) handleSelect(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	if len(args) != 1 {
		writer.WriteError("ERR wrong number of arguments for 'select' command")
		return nil
	}

	dbIndex64, ok := parseStrictInt64(args[0])
	if !ok {
		writer.WriteError("ERR value is not an integer or out of range")
		return nil
	}

	if dbIndex64 < math.MinInt32 || dbIndex64 > math.MaxInt32 {
		writer.WriteError("ERR value is out of range, value must between -2147483648 and 2147483647")
		return nil
	}
	if dbIndex64 < 0 || dbIndex64 >= MaxDatabases {
		writer.WriteError("ERR DB index is out of range")
		return nil
	}

	client.SetSelectedDB(int(dbIndex64))
	writer.WriteStatus("OK")
	return nil
}

// handleInfo processes INFO [section ...].
func (s *Server) handleInfo(args [][]byte, writer *ConnWriter) error {
	writer.WriteVerbatim([]byte(s.buildInfo(args)), "txt")
	return nil
}

// handlePsubscribe processes PSUBSCRIBE command.
// PSUBSCRIBE pattern [pattern ...] - Subscribe to channels matching patterns.
// Each pattern addition and its ack are one atomic step with respect to
// fan-out (target ordering rule; A4).
func (s *Server) handlePsubscribe(client *pubsub.Client, patterns [][]byte, writer *ConnWriter) error {
	if len(patterns) == 0 {
		writer.WriteError("ERR wrong number of arguments for 'psubscribe' command")
		return nil
	}

	for _, p := range patterns {
		pattern := string(p)
		newSub := s.hub.PatternSubscribeOrdered(client, pattern)
		if newSub {
			logger.Debug("client=%s event=psubscribe pattern=%s", client.RemoteAddr(), logValue(pattern))
		}
	}
	return nil
}

// handlePunsubscribe processes PUNSUBSCRIBE command.
// PUNSUBSCRIBE [pattern [pattern ...]] - Unsubscribe from patterns.
// Each named removal and its ack are one atomic step with respect to fan-out
// (target ordering rule; A4).
func (s *Server) handlePunsubscribe(client *pubsub.Client, patterns [][]byte, writer *ConnWriter) error {
	if len(patterns) == 0 {
		pats := client.GetPatterns()
		if len(pats) == 0 {
			// No registry mutation is involved, so there is no ordering hazard.
			writer.WritePush([]protocol.Value{
				protocol.NewBulkString("punsubscribe"),
				protocol.NewNull(),
				protocol.NewInt(int64(client.TotalSubscriptionCount())),
			})
			return nil
		}
		for _, pattern := range pats {
			s.hub.PatternUnsubscribeOrdered(client, pattern)
		}
		return nil
	}
	for _, p := range patterns {
		pattern := string(p)
		removed := s.hub.PatternUnsubscribeOrdered(client, pattern)
		if removed {
			logger.Debug("client=%s event=punsubscribe pattern=%s", client.RemoteAddr(), logValue(pattern))
		}
	}
	return nil
}
