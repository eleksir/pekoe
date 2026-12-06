package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

func TestParseSimpleString(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"+OK\r\n", "OK"},
		{"+PONG\r\n", "PONG"},
		{"+\r\n", ""},
	}

	for _, tt := range tests {
		reader := bufio.NewReader(bytes.NewReader([]byte(tt.input)))
		val, err := Parse(reader)
		if err != nil {
			t.Errorf("Parse(%q) error: %v", tt.input, err)
			continue
		}
		if val.Kind() != KindStatus {
			t.Errorf("Parse(%q) got kind %d, want Status", tt.input, val.Kind())
			continue
		}
		if val.Text() != tt.expected {
			t.Errorf("Parse(%q) = %q, want %q", tt.input, val.Text(), tt.expected)
		}
	}
}

func TestParseError(t *testing.T) {
	input := "-ERR unknown command\r\n"
	reader := bufio.NewReader(bytes.NewReader([]byte(input)))
	val, err := Parse(reader)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if val.Kind() != KindError {
		t.Fatalf("got kind %d, want Error", val.Kind())
	}
	if val.Text() != "ERR unknown command" {
		t.Errorf("got %q, want 'ERR unknown command'", val.Text())
	}
}

func TestParseInteger(t *testing.T) {
	tests := []struct {
		input    string
		expected int64
	}{
		{":0\r\n", 0},
		{":12345\r\n", 12345},
		{":-100\r\n", -100},
	}

	for _, tt := range tests {
		reader := bufio.NewReader(bytes.NewReader([]byte(tt.input)))
		val, err := Parse(reader)
		if err != nil {
			t.Errorf("Parse(%q) error: %v", tt.input, err)
			continue
		}
		if val.Kind() != KindInt {
			t.Errorf("Parse(%q) got kind %d, want Int", tt.input, val.Kind())
			continue
		}
		if val.Int64() != tt.expected {
			t.Errorf("Parse(%q) = %d, want %d", tt.input, val.Int64(), tt.expected)
		}
	}
}

func TestParseBulkString(t *testing.T) {
	tests := []struct {
		input    string
		expected []byte
	}{
		{"$5\r\nhello\r\n", []byte("hello")},
		{"$0\r\n\r\n", []byte("")},
		// A top-level `$-1` is not a command array and reports `expected '*'`
		// (G3); the null bulk element inside a command array is covered by the
		// server-level framing tests.
	}

	for _, tt := range tests {
		reader := bufio.NewReader(bytes.NewReader([]byte(tt.input)))
		val, err := Parse(reader)
		if err != nil {
			t.Errorf("Parse(%q) error: %v", tt.input, err)
			continue
		}
		if val.Kind() != KindBulk {
			t.Errorf("Parse(%q) got kind %d, want Bulk", tt.input, val.Kind())
			continue
		}
		if string(val.Bytes()) != string(tt.expected) {
			t.Errorf("Parse(%q) = %q, want %q", tt.input, string(val.Bytes()), string(tt.expected))
		}
	}
}

func TestParseArray(t *testing.T) {
	input := "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
	reader := bufio.NewReader(bytes.NewReader([]byte(input)))
	val, err := Parse(reader)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if val.Kind() != KindArray {
		t.Fatalf("got kind %d, want Array", val.Kind())
	}
	if len(val.Values()) != 2 {
		t.Errorf("array length = %d, want 2", len(val.Values()))
	}
}

func TestParseEmptyArray(t *testing.T) {
	input := "*0\r\n"
	reader := bufio.NewReader(bytes.NewReader([]byte(input)))
	val, err := Parse(reader)
	if err != nil {
		t.Fatalf("Parse error: %v", err)
	}
	if val.Kind() != KindArray {
		t.Fatalf("got kind %d, want Array", val.Kind())
	}
	if len(val.Values()) != 0 {
		t.Errorf("array length = %d, want 0", len(val.Values()))
	}
}

func TestMakeStatus(t *testing.T) {
	result := MakeStatus("OK")
	expected := "+OK\r\n"
	if string(result) != expected {
		t.Errorf("MakeStatus() = %q, want %q", string(result), expected)
	}
}

func TestMakeInt(t *testing.T) {
	result := MakeInt(42)
	expected := ":42\r\n"
	if string(result) != expected {
		t.Errorf("MakeInt() = %q, want %q", string(result), expected)
	}
}

func TestMakeBulk(t *testing.T) {
	tests := []struct {
		input    []byte
		expected string
	}{
		{[]byte("hello"), "$5\r\nhello\r\n"},
		{[]byte(""), "$0\r\n\r\n"},
		{nil, "$-1\r\n"},
	}

	for _, tt := range tests {
		result := MakeBulk(tt.input)
		if string(result) != tt.expected {
			t.Errorf("MakeBulk(%q) = %q, want %q", tt.input, string(result), tt.expected)
		}
	}
}

func TestMakeMultiBulk(t *testing.T) {
	result := MakeMultiBulk([]Value{NewBulkString("message"), NewBulkString("mychannel"), NewBulkString("hello")})
	if len(result) == 0 {
		t.Error("MakeMultiBulk returned empty")
	}
}

func TestToBytes(t *testing.T) {
	tests := []struct {
		input    Value
		expected string
	}{
		{NewNull(), "$-1\r\n"},
		{NewStatus("OK"), "+OK\r\n"},
		{NewInt(42), ":42\r\n"},
		{NewError("ERR"), "-ERR\r\n"},
		{NewBulkString("test"), "$4\r\ntest\r\n"},
	}

	for _, tt := range tests {
		result := ToBytes(tt.input)
		if string(result) != tt.expected {
			t.Errorf("ToBytes(%v) = %q, want %q", tt.input, string(result), tt.expected)
		}
	}
}
