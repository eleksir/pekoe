// @tag server
// @tag connection
package server

import (
	"github.com/eleksir/pekoe/internal/protocol"
	"github.com/eleksir/pekoe/internal/pubsub"
)

// redisCompatVersion is reported by HELLO and INFO so Redis clients detect the
// protocol feature level they expect. It is a compatibility constant, not the
// pekoe build version.
const redisCompatVersion = "8.10.1"

// helloOptions holds the supported HELLO option values. A nil pointer means the
// option was not supplied.
type helloOptions struct {
	username   *string
	password   *string
	clientName *string
}

// handleHello implements HELLO [<protover> [AUTH <user> <pass>] [SETNAME <name>]].
// AUTH validates the listener's credentials; a connection that is still
// unauthenticated after the option scan gets the HELLO NOAUTH error.
func (s *Server) handleHello(client *pubsub.Client, args [][]byte, writer *ConnWriter) error {
	ver, next, msg, ok := parseHelloProtoVersion(args)
	if !ok {
		writer.WriteError(msg)
		return nil
	}
	opts, msg, ok := parseHelloOptions(args, next)
	if !ok {
		writer.WriteError(msg)
		return nil
	}

	if opts.username != nil && opts.password != nil {
		// Credentials are checked only after the option scan (networking.c:4986-4998).
		// addAuthErrReply writes nothing while replies are pending (acl.c:1494-1495):
		// the WRONGPASS frame is dropped, not deferred (hello.md:66-70, B9).
		if !client.Authenticate(*opts.username, *opts.password) {
			if client.HasPendingOutput() {
				return nil
			}
			writer.WriteError("WRONGPASS invalid username-password pair or user is disabled.")
			return nil
		}
	}

	// HELLO is CMD_NO_AUTH, but its handler requires authentication after the
	// optional AUTH option (networking.c:5000-5007).
	if !client.Authenticated() {
		writer.WriteError("NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time")
		return nil
	}

	if opts.clientName != nil {
		client.SetName(*opts.clientName)
	}
	resp := client.Resp()
	if ver != 0 {
		// The version is installed together with the map enqueue (finishCommandReply)
		// so a concurrent publish cannot encode for the new mode before this reply
		// announces the switch (P-c12-1).
		writer.SetResp(ver)
		writer.SetPendingResp(ver)
		resp = ver
	}

	writer.WriteMap([]protocol.Value{
		protocol.NewBulkString("server"), protocol.NewBulkString("redis"),
		protocol.NewBulkString("version"), protocol.NewBulkString(redisCompatVersion),
		protocol.NewBulkString("proto"), protocol.NewInt(int64(resp)),
		protocol.NewBulkString("id"), protocol.NewInt(saturatingInt64(client.ID())),
		protocol.NewBulkString("mode"), protocol.NewBulkString("standalone"),
		protocol.NewBulkString("role"), protocol.NewBulkString("master"),
		protocol.NewBulkString("modules"), protocol.NewArray([]protocol.Value{}),
	})
	return nil
}

// parseHelloProtoVersion parses the optional leading protocol version and
// returns the index of the first option token.
func parseHelloProtoVersion(args [][]byte) (ver, next int, msg string, ok bool) {
	if len(args) == 0 {
		return 0, 0, "", true
	}
	n, parsed := parseStrictInt64(args[0])
	if !parsed {
		return 0, 0, "ERR Protocol version is not an integer or out of range", false
	}
	if n < 2 || n > 3 {
		return 0, 0, "NOPROTO unsupported protocol version", false
	}
	return int(n), 1, "", true
}

// parseHelloOptions scans the AUTH and SETNAME option pairs in order. The first
// malformed or unknown option is reported with the canonical HELLO syntax error.
func parseHelloOptions(args [][]byte, start int) (helloOptions, string, bool) {
	var opts helloOptions
	for i := start; i < len(args); i++ {
		switch token(args[i]) {
		case "auth":
			if i+2 >= len(args) {
				return opts, helloSyntaxError(args, i), false
			}
			u, p := string(args[i+1]), string(args[i+2])
			opts.username, opts.password = &u, &p
			i += 2
		case "setname":
			if i+1 >= len(args) {
				return opts, helloSyntaxError(args, i), false
			}
			name := string(args[i+1])
			if !isValidClientName(name) {
				return opts, "ERR Client names cannot contain spaces, newlines or special characters.", false
			}
			opts.clientName = &name
			i++
		default:
			return opts, helloSyntaxError(args, i), false
		}
	}
	return opts, "", true
}

// helloSyntaxError builds the canonical HELLO option syntax error for the token
// at args[i].
func helloSyntaxError(args [][]byte, i int) string {
	return "ERR Syntax error in HELLO option '" + truncateAtNUL(string(args[i])) + "'"
}
