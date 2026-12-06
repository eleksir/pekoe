// @tag server
// @tag routing
package server

// commandSpec describes command arity: positive = exact argc, negative =
// minimum argc (Redis command table convention).
type commandSpec struct {
	arity int
	subs  map[string]int
}

// commandTable is the centralized command registry used for existence, arity
// and pub/sub gate decisions.
var commandTable = map[string]commandSpec{
	"subscribe":    {arity: -2},
	"unsubscribe":  {arity: -1},
	"psubscribe":   {arity: -2},
	"punsubscribe": {arity: -1},
	"publish":      {arity: 3},
	"pubsub": {arity: -2, subs: map[string]int{
		"help": 2, "channels": -2, "numsub": -2, "numpat": 2,
		"shardchannels": -2, "shardnumsub": -2,
	}},
	"ping":   {arity: -1},
	"auth":   {arity: -2},
	"hello":  {arity: -1},
	"reset":  {arity: 1},
	"quit":   {arity: -1},
	"select": {arity: 2},
	"info":   {arity: -1},
	"client": {arity: -2, subs: map[string]int{
		"id": 2, "setname": 3, "getname": 2, "list": -2, "info": 2, "kill": -3,
		"reply": 3, "pause": -3, "unpause": 2, "tracking": -3, "no-evict": 3,
		"no-touch": 3, "caching": 3, "help": 2, "unblock": -3, "getredir": 2,
		"trackinginfo": 2, "setinfo": 4,
	}},
}

// arityOK applies Redis arity rules.
func arityOK(arity, argc int) bool {
	if arity > 0 {
		return argc == arity
	}
	return argc >= -arity
}
