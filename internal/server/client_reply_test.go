// @tag server
// @tag client
package server

import (
	"bufio"
	"io"
	"strconv"
	"strings"
	"testing"
)

// respCommand encodes one RESP2 command array. Tests here drive handleConn
// directly so CLIENT REPLY silencing is exercised on the wire.
func respCommand(args ...string) string {
	var b strings.Builder
	b.WriteString("*")
	b.WriteString(strconv.Itoa(len(args)))
	b.WriteString("\r\n")
	for _, arg := range args {
		b.WriteString("$")
		b.WriteString(strconv.Itoa(len(arg)))
		b.WriteString("\r\n")
		b.WriteString(arg)
		b.WriteString("\r\n")
	}
	return b.String()
}

func firstWireLine(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	return line
}

// CLIENT REPLY OFF/SKIP must suppress ordinary errors even when the command is
// one of the subscribe family. Push frames remain exempt.
func TestReplySilencingSuppressesSubscribeErrors(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		want    string
	}{
		{
			name:    "OFF suppresses subscribe arity error",
			payload: respCommand("CLIENT", "REPLY", "OFF") + respCommand("SUBSCRIBE") + respCommand("RESET"),
			want:    "+RESET\r\n",
		},
		{
			name:    "SKIP suppresses subscribe arity error",
			payload: respCommand("CLIENT", "REPLY", "SKIP") + respCommand("SUBSCRIBE") + respCommand("PING"),
			want:    "+PONG\r\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newRealHubServer(t)
			srv.cfg.MaxMsgBytes = 1024
			conn, done := startHandleConn(t, srv)
			defer func() { _ = conn.Close() }()
			go func() { _, _ = conn.Write([]byte(tc.payload)) }()

			if got := firstWireLine(t, bufio.NewReader(conn)); got != tc.want {
				t.Fatalf("first reply = %q, want %q", got, tc.want)
			}
			_ = conn.Close()
			<-done
		})
	}
}

// A successful subscribe is pure push frames, so its acks still bypass REPLY OFF.
func TestReplyOffDeliversSubscribeAck(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, done := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	// RESET is whitelisted in RESP2 pub/sub mode and re-enables replies, so it
	// can observe both the still-delivered ack and the suppressed state.
	payload := respCommand("CLIENT", "REPLY", "OFF") +
		respCommand("SUBSCRIBE", "news") +
		respCommand("RESET")
	want := "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n+RESET\r\n"
	go func() { _, _ = conn.Write([]byte(payload)) }()

	got := make([]byte, len(want))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("read ack: %v", err)
	}
	if string(got) != want {
		t.Fatalf("ack = %q, want %q", got, want)
	}
	_ = conn.Close()
	<-done
}
