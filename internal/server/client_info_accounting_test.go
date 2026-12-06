// @tag server
// @tag client
// @tag test
package server

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// clientInfoField returns one field value from a CLIENT INFO/LIST line.
func clientInfoField(t *testing.T, line, key string) string {
	t.Helper()
	for _, part := range strings.Fields(line) {
		if strings.HasPrefix(part, key+"=") {
			return strings.TrimPrefix(part, key+"=")
		}
	}
	t.Fatalf("field %q missing from %q", key, line)
	return ""
}

// TestClientInfoLiveAccounting pins E4: the per-connection fields the field table
// declares live (model/functions/client/client-info.md § Field values) must be
// derived, not compiled constants.
//
//nolint:cyclop // one assertion per field
func TestClientInfoLiveAccounting(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1 << 20
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	// PING round trip first, so the connection has read and written bytes and
	// processed one command.
	if out, _ := sendFrame(t, conn, "ping"); out != "+PONG\r\n" {
		t.Fatalf("PING reply = %q", out)
	}
	// Pipeline CLIENT INFO with a trailing partial frame: the reader still holds
	// unparsed bytes, so qbuf must be non-zero at reply time.
	if _, err := conn.Write([]byte(rankArgv("client", "info") + "$")); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read CLIENT INFO: %v", err)
	}
	payload := string(buf[:n])
	// Strip the RESP bulk header and the trailing newline.
	if i := strings.Index(payload, "\r\n"); i >= 0 {
		payload = payload[i+2:]
	}
	line, _, _ := strings.Cut(payload, "\n")
	t.Logf("CLIENT INFO: %s", line)

	if got := clientInfoField(t, line, "tot-cmds"); got == "0" {
		t.Errorf("tot-cmds = 0 after two commands")
	} else if _, err := strconv.ParseInt(got, 10, 64); err != nil {
		t.Errorf("tot-cmds %q is not an integer", got)
	}
	if got := clientInfoField(t, line, "read-events"); got == "0" {
		t.Errorf("read-events = 0 after two reads")
	}
	if got := clientInfoField(t, line, "tot-net-in"); got == "0" {
		t.Errorf("tot-net-in = 0 after reads")
	}
	if got := clientInfoField(t, line, "tot-net-out"); got == "0" {
		t.Errorf("tot-net-out = 0 after the PING reply")
	}
	if got := clientInfoField(t, line, "qbuf"); got == "0" {
		t.Errorf("qbuf = 0 although the reader holds an unparsed partial frame")
	}
	if got := clientInfoField(t, line, "qbuf-free"); got == "0" {
		t.Errorf("qbuf-free = 0 with the read buffer partly free")
	}
	// argv-mem covers the two arguments of CLIENT INFO ("client" + "info" = 10).
	if got := clientInfoField(t, line, "argv-mem"); got != "10" {
		t.Errorf("argv-mem = %q, want 10 (len(client)+len(info))", got)
	}
	if got := clientInfoField(t, line, "avg-pipeline-len-cnt"); got == "0" {
		t.Errorf("avg-pipeline-len-cnt = 0 after a completed burst")
	}
	if got := clientInfoField(t, line, "avg-pipeline-len-sum"); got == "0" {
		t.Errorf("avg-pipeline-len-sum = 0 after a completed burst")
	}
}

// TestClientInfoFieldsRemainInSpecOrder keeps the field order pinned.
func TestClientInfoFieldsRemainInSpecOrder(t *testing.T) {
	srv, _ := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1024
	conn, _ := startHandleConn(t, srv)
	defer func() { _ = conn.Close() }()

	if _, err := conn.Write([]byte(rankArgv("client", "info"))); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 4096)
	n, _ := conn.Read(buf)
	payload := string(buf[:n])
	if i := strings.Index(payload, "\r\n"); i >= 0 {
		payload = payload[i+2:]
	}
	line, _, _ := strings.Cut(payload, "\n")

	want := []string{
		"id", "addr", "laddr", "fd", "name", "age", "idle", "flags", "db", "sub", "psub",
		"ssub", "multi", "watch", "qbuf", "qbuf-free", "argv-mem", "multi-mem", "rbs", "rbp",
		"obl", "oll", "omem", "omem-shared", "omem-unshared", "tot-mem", "events", "cmd",
		"user", "redir", "resp", "lib-name", "lib-ver", "io-thread", "tot-net-in",
		"tot-net-out", "tot-cmds", "read-events", "avg-pipeline-len-sum", "avg-pipeline-len-cnt",
	}
	parts := strings.Fields(line)
	if len(parts) != len(want) {
		t.Fatalf("%d fields, want %d: %q", len(parts), len(want), line)
	}
	for i, name := range want {
		if got, _, _ := strings.Cut(parts[i], "="); got != name {
			t.Fatalf("field %d = %q, want %q", i, got, name)
		}
	}
}

// TestClientInfoIdleArgvMemReset pins C8-K7: C frees a command's argv and resets
// all_argv_len_sum when the command finishes (networking.c:172,3027), so an idle
// client's CLIENT INFO/LIST line reports argv-mem=0. pekoe must not keep the
// last command's argument bytes (and an inflated tot-mem) between commands.
func TestClientInfoIdleArgvMemReset(t *testing.T) {
	srv, hub := newRealHubServer(t)
	srv.cfg.MaxMsgBytes = 1 << 20
	conn, done := startHandleConn(t, srv)

	if out, _ := sendFrame(t, conn, "ping"); out != "+PONG\r\n" {
		t.Fatalf("PING reply = %q", out)
	}

	clients := hub.GetAllClients()
	if len(clients) != 1 {
		t.Fatalf("registered clients = %d, want 1", len(clients))
	}
	line := clients[0].InfoString()
	if got := clientInfoField(t, line, "argv-mem"); got != "0" {
		t.Errorf("idle argv-mem = %q, want 0 after the command completed", got)
	}

	_ = conn.Close()
	<-done
}
