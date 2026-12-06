package compatibility

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestGoRedisClientFamily covers the CLIENT command family end-to-end through
// a real go-redis connection (T4): ID, SETNAME/GETNAME, INFO, LIST, HELP and
// the NO-EVICT/NO-TOUCH stubs, on a live socket rather than a mock connection.
//
// nolint: cyclop
func TestGoRedisClientFamily(t *testing.T) {
	ts := startTestServer(t)
	defer ts.Close()

	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: ts.Addr()})
	defer func() { _ = rdb.Close() }()

	// CLIENT ID
	id, err := rdb.Do(ctx, "CLIENT", "ID").Int64()
	if err != nil {
		t.Fatalf("CLIENT ID: %v", err)
	}
	if id <= 0 {
		t.Fatalf("CLIENT ID = %d, want a positive id", id)
	}
	idPrefix := "id=" + strconv.FormatInt(id, 10)

	t.Run("SetNameGetName", func(t *testing.T) {
		if err := rdb.Do(ctx, "CLIENT", "SETNAME", "compat-test").Err(); err != nil {
			t.Fatalf("CLIENT SETNAME: %v", err)
		}
		name, err := rdb.Do(ctx, "CLIENT", "GETNAME").Result()
		if err != nil {
			t.Fatalf("CLIENT GETNAME: %v", err)
		}
		if name != "compat-test" {
			t.Fatalf("CLIENT GETNAME = %q, want %q", name, "compat-test")
		}
	})

	t.Run("NoEvictNoTouch", func(t *testing.T) {
		for _, arg := range []string{"NO-EVICT", "NO-TOUCH"} {
			if err := rdb.Do(ctx, "CLIENT", arg, "ON").Err(); err != nil {
				t.Fatalf("CLIENT %s ON: %v", arg, err)
			}
		}
	})

	t.Run("InfoLine", func(t *testing.T) {
		info, err := rdb.Do(ctx, "CLIENT", "INFO").Result()
		if err != nil {
			t.Fatalf("CLIENT INFO: %v", err)
		}
		infoStr, _ := info.(string)
		if !strings.Contains(infoStr, idPrefix+" ") {
			t.Fatalf("CLIENT INFO missing %s: %q", idPrefix, infoStr)
		}
		if !strings.Contains(infoStr, "name=compat-test ") {
			t.Fatalf("CLIENT INFO missing the set name: %q", infoStr)
		}
		if !strings.Contains(infoStr, "cmd=client|info ") {
			t.Fatalf("CLIENT INFO cmd = %q, want client|info", infoStr)
		}
		fdField := fieldFromLine(t, infoStr, "fd")
		if fdField == "" || fdField == "-1" {
			t.Fatalf("CLIENT INFO fd = %q, want a real descriptor on a live socket", infoStr)
		}
	})

	t.Run("ListContainsIssuer", func(t *testing.T) {
		list, err := rdb.Do(ctx, "CLIENT", "LIST").Result()
		if err != nil {
			t.Fatalf("CLIENT LIST: %v", err)
		}
		listStr, _ := list.(string)
		if !strings.Contains(listStr, idPrefix+" ") || !strings.Contains(listStr, "name=compat-test ") {
			t.Fatalf("CLIENT LIST missing the issuer line: %q", listStr)
		}
	})

	t.Run("HelpArray", func(t *testing.T) {
		help, err := rdb.Do(ctx, "CLIENT", "HELP").Result()
		if err != nil {
			t.Fatalf("CLIENT HELP: %v", err)
		}
		helpArr, ok := help.([]interface{})
		if !ok {
			t.Fatalf("CLIENT HELP = %T, want an array", help)
		}
		if len(helpArr) != 58 {
			t.Fatalf("CLIENT HELP has %d elements, want 58", len(helpArr))
		}
		first, _ := helpArr[0].(string)
		if first != "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:" {
			t.Fatalf("CLIENT HELP first element = %q", first)
		}
	})
}

// fieldFromLine extracts the value of "key=value" from a CLIENT INFO/LIST line.
func fieldFromLine(t *testing.T, line, key string) string {
	t.Helper()
	for _, f := range strings.Fields(line) {
		if k, v, ok := strings.Cut(f, "="); ok && k == key {
			return v
		}
	}
	return ""
}
