// @tag server
// @tag pubsub
package server

import "github.com/eleksir/pekoe/internal/protocol"

// pubsubHelpLines mirrors pubsub.c:635-648. addReplyHelp adds the header, HELP
// and footer; the total reply is 14 simple strings.
var pubsubHelpLines = []string{
	"CHANNELS [<pattern>]",
	"    Return the currently active channels matching a <pattern> (default: '*').",
	"NUMPAT",
	"    Return number of subscriptions to patterns.",
	"NUMSUB [<channel> ...]",
	"    Return the number of subscribers for the specified channels, excluding",
	"    pattern subscriptions(default: no channels).",
	"SHARDCHANNELS [<pattern>]",
	"    Return the currently active shard level channels matching a <pattern> (default: '*').",
	"SHARDNUMSUB [<shardchannel> ...]",
	"    Return the number of subscribers for the specified shard level channel(s)",
}

func writePubsubHelp(w *ConnWriter) {
	values := make([]protocol.Value, 0, len(pubsubHelpLines)+3)
	values = append(values, protocol.NewStatus("PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"))
	for _, line := range pubsubHelpLines {
		values = append(values, protocol.NewStatus(line))
	}
	values = append(values, protocol.NewStatus("HELP"), protocol.NewStatus("    Print this help."))
	w.WriteArray(values)
}
