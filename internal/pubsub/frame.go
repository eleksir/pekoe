// @tag pubsub
// @tag framing
package pubsub

import "github.com/eleksir/pekoe/internal/protocol"

// The builders here encode the three fixed-shape pub/sub notification frames
// directly into one sized buffer. The previous implementation built a
// []protocol.Value per frame; because that slice escapes through the encoder,
// it was the largest allocation on the publish path (about 62% of objects in
// the fan-out profile). A direct builder removes it and keeps the wire bytes
// identical.

// buildChannelMessageFrame encodes a "message" notification: the literal
// "message", the channel and the payload, as a RESP2 array or a RESP3 push.
func buildChannelMessageFrame(resp int, channel string, message []byte) []byte {
	prefix := byte('*')
	if resp == 3 {
		prefix = '>'
	}
	n := 1 + protocol.IntLen(3) + 2
	n += protocol.BulkLen(len("message")) + protocol.BulkLen(len(channel)) + protocol.BulkLen(len(message))

	b := make([]byte, 0, n)
	b = protocol.AppendAggregateHeader(b, prefix, 3)
	b = protocol.AppendBulkString(b, "message")
	b = protocol.AppendBulkString(b, channel)
	return protocol.AppendBulk(b, message)
}

// buildPatternMessageFrame encodes a "pmessage" notification: the literal
// "pmessage", the pattern, the channel and the payload.
func buildPatternMessageFrame(resp int, pattern, channel string, message []byte) []byte {
	prefix := byte('*')
	if resp == 3 {
		prefix = '>'
	}
	n := 1 + protocol.IntLen(4) + 2
	n += protocol.BulkLen(len("pmessage")) + protocol.BulkLen(len(pattern)) +
		protocol.BulkLen(len(channel)) + protocol.BulkLen(len(message))

	b := make([]byte, 0, n)
	b = protocol.AppendAggregateHeader(b, prefix, 4)
	b = protocol.AppendBulkString(b, "pmessage")
	b = protocol.AppendBulkString(b, pattern)
	b = protocol.AppendBulkString(b, channel)
	return protocol.AppendBulk(b, message)
}

// buildPubsubAckFrame encodes a subscribe-family acknowledgement: the action,
// the channel or pattern, and the running subscription count.
func buildPubsubAckFrame(resp int, action, target string, count int) []byte {
	prefix := byte('*')
	if resp == 3 {
		prefix = '>'
	}
	n := 1 + protocol.IntLen(3) + 2
	n += protocol.BulkLen(len(action)) + protocol.BulkLen(len(target)) + protocol.IntLen(int64(count))

	b := make([]byte, 0, n)
	b = protocol.AppendAggregateHeader(b, prefix, 3)
	b = protocol.AppendBulkString(b, action)
	b = protocol.AppendBulkString(b, target)
	return protocol.AppendInt(b, int64(count))
}
