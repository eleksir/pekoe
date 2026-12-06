// @tag protocol
// @tag core
package protocol

// Kind identifies the RESP type carried by a Value.
type Kind uint8

const (
	// KindNull is the null value ($-1 in RESP2, _ in RESP3). It is the zero Value.
	KindNull Kind = iota
	// KindBulk is a binary-safe bulk string.
	KindBulk
	// KindInt is an integer.
	KindInt
	// KindStatus is a simple status string.
	KindStatus
	// KindError is an error reply.
	KindError
	// KindArray is an array.
	KindArray
	// KindSet is a RESP3 set (encoded as an array in RESP2).
	KindSet
)

// Value is one RESP value. It is a tagged union: Kind selects which field is
// meaningful. The zero Value is the null value.
//
// Value is not comparable because it holds slices; compare with Kind and the
// accessors instead of ==. A Value must be built with a New* constructor (or be
// the zero value); the fields are private so Kind and its payload stay in sync.
type Value struct {
	kind Kind
	bulk []byte  // KindBulk payload
	num  int64   // KindInt
	text string  // KindStatus, KindError
	arr  []Value // KindArray, KindSet
}

// NewNull returns the null value ($-1 in RESP2, _ in RESP3).
func NewNull() Value { return Value{} }

// NewBulk returns a bulk string value with a binary payload. A nil payload is
// the null bulk (encoded as $-1), matching MakeBulk.
func NewBulk(data []byte) Value { return Value{kind: KindBulk, bulk: data} }

// NewBulkString returns a bulk string value from a string payload.
func NewBulkString(s string) Value { return Value{kind: KindBulk, bulk: []byte(s)} }

// NewInt returns an integer value.
func NewInt(n int64) Value { return Value{kind: KindInt, num: n} }

// NewStatus returns a simple status value.
func NewStatus(s string) Value { return Value{kind: KindStatus, text: s} }

// NewError returns an error value. CR and LF in the message are mapped to spaces
// when it is encoded (see MakeError).
func NewError(msg string) Value { return Value{kind: KindError, text: msg} }

// NewArray returns an array value.
func NewArray(values []Value) Value { return Value{kind: KindArray, arr: values} }

// NewSet returns a RESP3 set value (encoded as an array in RESP2).
func NewSet(values []Value) Value { return Value{kind: KindSet, arr: values} }

// Kind returns the RESP type of v.
func (v Value) Kind() Kind { return v.kind }

// IsNull reports whether v is the null value.
func (v Value) IsNull() bool { return v.kind == KindNull }

// Bytes returns the payload of a bulk value; nil for any other kind.
func (v Value) Bytes() []byte { return v.bulk }

// Int64 returns the number of an integer value; 0 for any other kind.
func (v Value) Int64() int64 { return v.num }

// Text returns the string of a status or error value; "" for any other kind.
func (v Value) Text() string { return v.text }

// Values returns the elements of an array or set value; nil for any other kind.
func (v Value) Values() []Value { return v.arr }
