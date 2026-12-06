# Pekoe - Redis Pub/Sub Server

Pekoe is a lightweight, Redis-compatible Pub/Sub message broker written in Go using only the standard library. It provides core Redis pub/sub functionality — including multi-endpoint listeners, per-listener password authentication, and TLS transport encryption — without the complexity of a full Redis implementation.

## What is Pub/Sub?

Pub/Sub (Publish/Subscribe) is a messaging pattern where:

- **Publishers** send messages to channels
- **Subscribers** receive messages from channels they subscribed to
- The publisher doesn't know who (if anyone) receives the message

```
Publisher                  Channel              Subscribers
    |                          |                     |
    |--- "hello" to "news" --->|                     |
    |                          |--- "hello" -------->| Client A
    |                          |--- "hello" -------->| Client B
    |                          |--- "hello" -------->| Client C
```

## Quick Start

### Build

```bash
# Build the binary
make

# Or manually
go build -o pekoe ./cmd/pekoe
```

### Run

```bash
# Start the server (config is auto-detected, see Configuration section)
pekoe

# Or specify a config file explicitly
pekoe --config /path/to/config.json

# Show version
pekoe --version
```

### Connect with Redis Client

Use any Redis client to connect. Here are some examples:

**Using redis-cli:**
```bash
redis-cli -p 6379
> SUBSCRIBE news
Reading messages... (press Ctrl-C to exit)
1) "subscribe"
2) "news"
3) (integer) 1

# In another terminal, publish a message:
redis-cli -p 6379 PUBLISH news "Hello World"
```

**Using Python (redis-py):**
```python
import redis

r = redis.Redis(port=6379)

# Subscribe to a channel
p = r.pubsub()
p.subscribe('news')

# In another client, publish
r.publish('news', 'Hello World')

# Receive the message
print(p.get_message())  # {'type': 'message', 'channel': 'news', 'data': 'Hello World'}
```

**Using Go (go-redis):**
```go
package main

import (
    "context"
    "fmt"
    "time"
    
    "github.com/redis/go-redis/v9"
)

func main() {
    ctx := context.Background()
    
    // Publisher
    pub := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    pub.Publish(ctx, "news", "Hello from Go!")
    
    // Subscriber
    sub := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    ps := sub.Subscribe(ctx, "news")
    defer ps.Close()
    
    ch := ps.Channel()
    msg := <-ch
    fmt.Printf("Received: %s\n", msg.Payload)
}
```

## Configuration

Copy `config_example.json` to your config location and edit:

```json
{
  "bind": "0.0.0.0",
  "port": 6379,
  "max_clients": 10000,
  "read_timeout": 0,
  "write_timeout": 0,
  "max_message_bytes": 536870912,
  "log_level": "info"
}
```

### Config File Lookup

When no `--config` flag is given, pekoe searches for a config file automatically:

**Linux:**
- Regular user: `~/.pekoe.json`, then `/etc/pekoe/config.json`
- Root user: `/etc/pekoe/config.json` only

**macOS and BSD:**
- `~/.pekoe.json`, then `/usr/local/etc/pekoe/config.json`

**Windows:**
- `--config` flag is required, no default lookup

On Linux, macOS, and BSD, if `--config` is given the specified file is used directly.

### Configuration Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `bind` | string | `"0.0.0.0"` | IP address to bind to (single-listener fallback) |
| `port` | int | `6379` | Port number (1-65535; single-listener fallback) |
| `max_clients` | int | `10000` | Max concurrent connections (global = sum of listener caps when `listeners` is set) |
| `listeners` | array | — | List of `ip:port` endpoints instead of `bind`/`port`; see Multiple Listeners |
| `read_timeout` | int | `0` | Read timeout in seconds (0 = no timeout) |
| `write_timeout` | int | `0` | Write timeout in seconds (0 = no timeout) |
| `max_message_bytes` | int | `536870912` | Max message size in bytes (512MB) |
| `log_level` | string | `"info"` | Logging level: debug, info, warn, error |
| `log_file` | string | `""` | Log file path (empty = stdout only) |
| `pid_file` | string | `""` | PID file path (empty = no PID file) |
| `shutdown_timeout` | int | `30` | Graceful shutdown timeout in seconds (0 = wait forever) |

If no config file is found, pekoe exits with an error (`--config` is mandatory on Windows); keys omitted from an existing file use the defaults above.

### Multiple Listeners

By default pekoe listens on one `bind:port`. To serve several endpoints at once, use a
`listeners` array instead of `bind`/`port` (when `listeners` is present, the legacy fields are
ignored):

```json
{
  "listeners": [
    { "bind": "0.0.0.0", "port": 6379, "max_clients": 10000 },
    { "bind": "::",      "port": 6379, "max_clients": 5000 }
  ]
}
```

- The bind address family selects the transport: an IPv4 literal (`0.0.0.0`, `127.0.0.1`) binds
  an IPv4-only socket, an IPv6 literal (`::`, `::1`) an IPv6-only socket. There is no implicit
  dual-stack, so `0.0.0.0:<port>` and `[::]:<port>` can share one port. An IPv4-mapped literal
  (`::ffff:a.b.c.d`) is rejected as ambiguous.
- `max_clients` is per listener. `INFO maxclients` and the global admission limit are the sum of
  all listener caps, then lowered to the OS file-descriptor limit.
- All listeners share one pubsub hub, so a message published on any listener reaches subscribers
  on every listener.
- One listener failing to bind aborts startup with nothing partially bound; shutdown closes all
  listeners.
- Each listener can carry its own `user`/`password` (authentication) and `encryption` block (TLS);
  see Authentication and Encryption below.

See `config_listeners_example.json` (plaintext + auth) and `config_encryption_example.json`
(auth + TLS) for complete files.

### Authentication

Set `password` on a listener to require `AUTH` before any other command (except `AUTH`, `HELLO`,
`QUIT` and `RESET`). `user` is optional: a password without a user authenticates the Redis
"default" user, and a user without a password is rejected at startup.

```json
{ "bind": "0.0.0.0", "port": 6380, "max_clients": 5000, "user": "default", "password": "change-me" }
```

- `AUTH <password>` and `AUTH <user> <password>` are both accepted; the 2-argument form always
  targets `default`.
- On a listener with no password configured, `AUTH <password>` returns the "no password configured"
  error; a wrong credential returns `WRONGPASS`.
- Authentication is one credential per listener; there is no multi-user ACL.

### Encryption

An `encryption` block on a listener enables TLS for that listener's accepted sockets.

```json
{
  "bind": "0.0.0.0", "port": 6380, "max_clients": 5000,
  "user": "default", "password": "change-me",
  "encryption": {
    "cert": "/etc/pekoe/server-cert.pem",
    "key": "/etc/pekoe/server-key.pem",
    "ca": "/etc/pekoe/clients-ca.pem",
    "protocol": "tls-1.3"
  }
}
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `cert` | string | — | Server certificate PEM (required) |
| `key` | string | — | Server private key PEM (required) |
| `ca` | string | `""` | CA bundle; requires and verifies a client certificate |
| `clients` | array | `[]` | Exact client certificate PEMs to pin (mutually exclusive with `ca`) |
| `protocol` | string | `"tls-1.3"` | `tls-1.2` or `tls-1.3` |
| `ciphers` | array | `[]` | Go `TLS_*` cipher names; ignored under TLS 1.3 (fixed suites) |
| `insecure` | bool | `false` | Accept an expired/not-yet-active server certificate (warns) |
| `client_insecure` | bool | `false` | Accept expired/not-yet-active client certificates (CA still required) |

- With neither `ca` nor `clients`, no client certificate is required.
- The private key must be mode `0600`; certificates, CA and pinned files must not be group/other
  writable (checked at startup on non-Windows).
- `max_clients` admission is applied to the raw socket before the TLS handshake.

See `config_encryption_example.json` for a complete file.

## Supported Commands

### SUBSCRIBE

Subscribe to one or more channels. The server sends a confirmation message for each channel.

```bash
# Subscribe to a single channel
SUBSCRIBE news

# Subscribe to multiple channels
SUBSCRIBE news sports weather
```

**Response:**
```
1) "subscribe"     # message type
2) "news"         # channel name
3) (integer) 1    # total subscriptions
```

### UNSUBSCRIBE

Unsubscribe from channels. If no channel is specified, unsubscribe from all.

```bash
# Unsubscribe from specific channel
UNSUBSCRIBE news

# Unsubscribe from all channels
UNSUBSCRIBE

# Unsubscribe from specific channels
UNSUBSCRIBE news sports
```

### PSUBSCRIBE

Subscribe to channels matching a pattern. Supports wildcards:
- `*` matches any sequence of characters
- `?` matches any single character

```bash
# Subscribe to all channels starting with "news"
PSUBSCRIBE news*

# Subscribe to multiple patterns
PSUBSCRIBE news.* sports.*
```

**Response:**
```
1) "psubscribe"
2) "news.*"
3) (integer) 1
```

### PUNSUBSCRIBE

Unsubscribe from patterns. If no pattern is specified, unsubscribe from all.

```bash
# Unsubscribe from all patterns
PUNSUBSCRIBE

# Unsubscribe from specific pattern
PUNSUBSCRIBE news.*
```

### PUBLISH

Publish a message to a channel. Returns the number of delivery attempts: a client subscribed
to the channel and by a matching pattern receives two frames and counts twice.

```bash
PUBLISH news "Hello World"
# Returns: (integer) 5  (5 subscribers received the message)
```

### PING

Check server connectivity. Returns PONG or the optional message.

```bash
PING
# Returns: +PONG

PING hello
# Returns: "hello"     (bulk string; +PONG is only for a bare PING)
```

### AUTH

Authenticate on a password-protected listener. Two forms are accepted:

```bash
AUTH change-me               # authenticates the "default" user
AUTH default change-me       # explicit username
```

Returns `+OK` on success. On a listener without a password, `AUTH <password>` returns an error
stating no password is configured; wrong credentials return `WRONGPASS`. Until authenticated, any
other command returns `NOAUTH Authentication required.` (`HELLO ... AUTH` also authenticates.)

### HELLO

Protocol negotiation and metadata (`HELLO [2|3 [AUTH default <pass>] [SETNAME <name>]]`).
Returns the server map (`server`, `version`, `proto`, `id`, `mode`, `role`, `modules`);
`HELLO 3` switches the connection to RESP3.

### RESET

Restores a newly-connected client state (subscriptions, name, db, RESP2, tracking) and
replies `+RESET`. Client library metadata (`lib-name`/`lib-ver`) is retained.

### QUIT

Replies `+OK` and closes the connection.

### SELECT

Switch to a different database (0-15). In Pekoe this is a no-op since there's no persistent data, but it maintains client compatibility.

```bash
SELECT 5
# Returns: +OK
```

### INFO

Returns comprehensive server information in Redis-compatible format.

```bash
INFO
# Returns: # Server\r\nredis_version:...\r\n...
```

Returns sections: Server, Clients, Memory, Persistence, Stats, Replication, Threads, CPU,
Hotkeys, Modules, Errorstats, Cluster, Keyspace, Keysizes (default). `INFO all`/`everything`
adds Commandstats and Latencystats; `INFO debug` is explicit-only.

### PUBSUB

Introspection commands for monitoring:

**NUMSUB** - Get subscriber count for channels:
```bash
PUBSUB NUMSUB news sports
# Returns: 1) "news" 2) (integer) 3  3) "sports" 4) (integer) 5
```

**CHANNELS** - List all active channels, optionally filtered by pattern:
```bash
PUBSUB CHANNELS
# Returns: 1) "news" 2) "sports" 3) "weather"

PUBSUB CHANNELS news*
# Returns: 1) "news" 2) "news.sports"
```

**NUMPAT** - Count of pattern subscriptions:
```bash
PUBSUB NUMPAT
# Returns: (integer) 3
```

**HELP** - Get help on pubsub commands:
```bash
PUBSUB HELP
```

### CLIENT

CLIENT command provides connection introspection and control:

```bash
CLIENT ID           # Returns unique connection ID
CLIENT SETNAME x    # Set connection name (any printable bytes except space; empty clears)
CLIENT GETNAME      # Get connection name (null when unset)
CLIENT LIST         # List all connected clients (also TYPE / ID filters)
CLIENT INFO         # Get information about this connection
CLIENT KILL ID id   # Close connections (old address form, filters, MAXAGE)
CLIENT PAUSE 1000   # Postpone commands for 1000 ms (ALL, or WRITE for PUBLISH only)
CLIENT UNPAUSE      # Clear the pause
CLIENT REPLY OFF    # Reply mode ON|OFF|SKIP (push frames bypass silencing)
CLIENT TRACKING ON  # Tracking state (BCAST/OPTIN/OPTOUT/NOLOOP/PREFIX/REDIRECT)
CLIENT TRACKINGINFO # Report the tracking state
CLIENT GETREDIR     # Tracking redirect id (-1 when tracking is off)
CLIENT CACHING YES  # One-shot caching flag for the next command
CLIENT NO-EVICT ON  # Set the no-evict flag
CLIENT NO-TOUCH ON  # Set the no-touch flag
CLIENT UNBLOCK 1    # Always 0 (pekoe never blocks on keys)
CLIENT SETINFO LIB-NAME x # Client library metadata shown in CLIENT INFO/LIST
CLIENT HELP         # Subcommand help
```

The commands are real state (not compatibility no-ops): `CLIENT PAUSE` gates dispatch,
`CLIENT TRACKING`/`CACHING` validate options and are reported by `TRACKINGINFO`, and
`NO-EVICT`/`NO-TOUCH` appear in the `flags` field. There is no keyspace, so tracking never
emits invalidation messages.

**CLIENT INFO/LIST line (field order):**
```
id= addr= laddr= fd= name= age= idle= flags= db= sub= psub= ssub= multi= watch= qbuf=
qbuf-free= argv-mem= multi-mem= rbs= rbp= obl= oll= omem= omem-shared= omem-unshared=
tot-mem= events= cmd= user= redir= resp= lib-name= lib-ver= io-thread= tot-net-in=
tot-net-out= tot-cmds= read-events= avg-pipeline-len-sum= avg-pipeline-len-cnt=
```
`cmd` is the last resolved command fullname, or `NULL` after an unknown command/subcommand.

## Client Library Compatibility

Pekoe has been tested with multiple Redis client libraries:

| Library | Language | Status |
|---------|----------|--------|
| [go-redis/v9](https://github.com/redis/go-redis) | Go | Fully compatible |
| [rueidis](https://github.com/redis/rueidis) | Go | Compatible (use `DisableCache: true`) |
| [redigo](https://github.com/gomodule/redigo) | Go | Fully compatible |

### Go-redis Example

```go
import "github.com/redis/go-redis/v9"

client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
ps := client.Subscribe(ctx, "channel")
```

### Rueidis Example

```go
import "github.com/redis/rueidis"

client, _ := rueidis.NewClient(rueidis.ClientOption{
    InitAddress:  []string{"localhost:6379"},
    DisableCache: true,  // Required for pekoe
})
```

### Redigo Example

```go
import "github.com/gomodule/redigo/redis"

conn, _ := redis.Dial("tcp", "localhost:6379")
conn.Send("SUBSCRIBE", "channel")
```

## Architecture

```
pekoe/
├── cmd/pekoe/       # Entry point
├── internal/        # Internal packages
│ │   ├── config/      # Configuration loading, listeners, and validation
│ │   ├── logger/      # Timestamp-based logging with level filtering
│ │   ├── protocol/    # RESP2/RESP3 protocol parsing and serialization
│ │   ├── pubsub/      # Pub/Sub core (Hub, Client)
│ │   ├── server/      # TCP server, connection handling, command routing
│ │   │   ├── server.go     # Server lifecycle, listeners, connection handling
│ │   │   ├── handlers.go   # Command handlers (subscribe, publish, client, etc.)
│ │   │   ├── auth.go       # AUTH command
│ │   │   ├── encryption.go # Per-listener TLS setup and client auth
│ │   │   ├── conn.go       # RESP connection reader/writer
│ │   │   └── signals*.go   # Platform-specific signal handling
│ │   └── compatibility/  # Client library compatibility tests
├── contrib/         # Contribution files (init scripts, etc.)
├── Makefile         # Build automation
├── config_example.json            # Example configuration
├── config_listeners_example.json  # Multi-listener (with auth) example
├── config_encryption_example.json # Auth + TLS example
└── README.md        # This file
```

### Key Components

**Hub (pubsub/hub.go)**
- Maintains channel-to-subscribers mapping
- Maintains pattern subscriptions
- Handles message broadcasting to both regular and pattern subscribers

**Client (pubsub/client.go)**
- Represents a connected subscriber
- Tracks which channels/patterns they're subscribed to
- Sends messages to the client

**Server (server/server.go, server/handlers.go)**
- Listens on TCP socket
- Parses Redis protocol commands
- Routes commands to appropriate handlers in handlers.go
- Enforces pubsub mode for RESP2 connections (only pubsub commands allowed when subscribed);
  RESP3 has no such restriction (Redis networking.c:4739)
- Supports CLIENT command for compatibility

**Protocol (protocol/protocol.go)**
- Parses RESP (Redis Serialization Protocol)
- Serializes responses back to clients

**Logger (logger/logger.go)**
- Structured logging with timestamp, level prefix, and key=value fields
- Level filtering (debug, info, warn, error)
- Configurable output (stdout or file) via config file

## Testing

```bash
# Run all tests with race detection
make test

# Or directly with go
go test -v -race ./...

# Run compatibility tests only
go test -v ./internal/compatibility/...

# Run specific test
go test -v -run TestGoRedisBasicSubscribe ./internal/compatibility/...
```

### Compatibility Tests

The compatibility test suite validates pekoe against multiple Redis client libraries:

- **go-redis tests**: 28 tests (the pub/sub suite plus `TestGoRedisClientFamily`)
- **rueidis tests**: 9 tests covering connectivity, publish, unicode messages
- **redigo tests**: 19 tests covering raw protocol interactions

Test coverage includes:
- Basic SUBSCRIBE/PUBLISH/UNSUBSCRIBE
- Pattern PSUBSCRIBE/PUNSUBSCRIBE with wildcards
- Multiple channel/pattern subscriptions
- PUBSUB NUMSUB, CHANNELS, NUMPAT, SHARDCHANNELS, SHARDNUMSUB, HELP commands
- PING command (with and without message)
- SELECT database switching (for client compatibility)
- INFO server information
- CLIENT ID, SETNAME, GETNAME, LIST, INFO, KILL, PAUSE, REPLY commands
- Binary-safe messages
- Empty and long messages
- Unicode content
- Concurrent operations
- Special characters in channel names
- Mixed channel and pattern subscriptions

## Logging

Pekoe logs in a structured key=value format with timestamp and log level prefix.

**Log format:**
```
YYYY Mmm dd hh:mm:ss LEVEL pekoe[pid]: key=value key=value ...
```

**Example:**
```
2024 Apr  2 14:30:15 INFO pekoe[12345]: event=startup listeners=1 max_clients=10000
2024 Apr  2 14:30:15 INFO pekoe[12345]: event=listener_started network=tcp4 addr=0.0.0.0:6379 max_clients=10000 auth=false encryption=false
2024 Apr  2 14:30:20 INFO pekoe[12345]: client=192.168.1.100:54321 event=connected client_id=7
2024 Apr  2 14:30:20 DEBUG pekoe[12345]: client=192.168.1.100:54321 command=subscribe args=1
2024 Apr  2 14:30:20 DEBUG pekoe[12345]: client=192.168.1.100:54321 event=subscribe channel=news
2024 Apr  2 14:30:25 DEBUG pekoe[12345]: client=192.168.1.100:54321 error=unknown_command command=invalidcmd
```

**Log levels:**

| Level | Description |
|-------|-------------|
| `debug` | All messages including DEBUG |
| `info` | INFO and above (default) |
| `warn` | WARN, ERROR, CRITICAL |
| `error` | ERROR, CRITICAL only |

**Events logged:**

| Event | Level | Description |
|-------|-------|-------------|
| `event=startup` | INFO | Server started |
| `event=listener_started` | INFO | A listener is bound and accepting |
| `event=encryption_configured` | INFO | A listener's TLS configuration is ready |
| `event=encryption_ciphers_ignored` | WARN | Cipher list ignored because TLS 1.3 fixes the suites |
| `event=encryption_certificate_insecure` | WARN | Expired/not-yet-active certificate accepted because `insecure` is set |
| `event=encryption_handshake_failed` | DEBUG | TLS handshake failed for an accepted connection |
| `event=connected` | INFO | Client connected |
| `event=disconnected` | INFO | Client disconnected (`reason=eof` or `reason=transport`) |
| `event=subscribe` | DEBUG | Client subscribed to channel |
| `event=unsubscribe` | DEBUG | Client unsubscribed from channel |
| `event=psubscribe` | DEBUG | Client subscribed to pattern |
| `event=punsubscribe` | DEBUG | Client unsubscribed from pattern |
| `event=publish` | DEBUG | Message published |
| `event=quit` | INFO | Client sent QUIT |
| `event=max_clients_reached` | DEBUG | Connection rejected (max clients) |
| `event=output_buffer_limit` | WARN | Client closed for exceeding the pub/sub output-buffer limit |
| `event=security_attack` | WARN | Cross-protocol (POST/Host:) probe detected (rate-limited) |
| `event=accept_temporary` | WARN | Accept error (transient, retrying; rate-limited) |
| `event=accept_error` | ERROR | Accept error (fatal; the listener's accept loop stops) |
| `event=listener_close_error` | ERROR | Error closing a listener |
| `event=log_reopened` | INFO | Log file reopened (after SIGUSR1/SIGHUP) |
| `event=sighup_ignored` | INFO | SIGHUP received (reload not implemented) |
| `event=shutdown` | INFO | Shutdown signal received |
| `event=shutdown_timeout` | WARN | Shutdown wait timed out; forcing exit |
| `event=shutdown_complete` | INFO | Server stopped |
| `error=unknown_command` | DEBUG | Unknown command received |
| `error=protocol` | ERROR | Protocol (framing) error |
| `error=processing` | ERROR | Error processing command |
| `error=flush` | ERROR | Error flushing response |
| `error=log_reopen_error` | ERROR | Failed to reopen log file |

### Log Rotation

Pekoe supports log re-opening via signals for log rotation. Configure a PID file to enable easy signal sending.

**Configuration example:**
```json
{
  "log_file": "/var/log/pekoe.log",
  "pid_file": "/var/run/pekoe.pid"
}
```

**Events logged:**
- `event=pid_file_created` - PID file created on startup (INFO)
- `event=pid_file_removed` - PID file removed on shutdown (INFO)
- `event=pid_file_error` - Error creating PID file, non-fatal (ERROR)
- `event=pid_file_remove_error` - Error removing PID file on shutdown (ERROR)

**Unix/Linux:**
```bash
# Move the current log file
mv /var/log/pekoe.log /var/log/pekoe.log.1

# Send SIGUSR1 to reopen the log file
kill -USR1 $(cat /var/run/pekoe.pid)
```

**Windows:**
```powershell
# On Windows, SIGHUP is used for log rotation since SIGUSR1 is not available
# Send SIGHUP to reopen the log file
# Note: Signal handling on Windows requires appropriate tools
```

**Example logrotate configuration:**
```
/var/log/pekoe.log {
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    postrotate
        kill -USR1 $(cat /var/run/pekoe.pid 2>/dev/null) 2>/dev/null || true
    endscript
}
```

## Why Pekoe?

1. **Minimal dependencies** - Uses only Go standard library
2. **Focused** - Pub/sub only; no data or keyspace commands
3. **Redis compatible** - Use existing Redis clients
4. **High performance** - Fine-grained locking for concurrent operations
5. **Pattern subscriptions** - Support for PSUBSCRIBE/PUNSUBSCRIBE
6. **Easy to understand** - Clean, well-documented code
7. **Tested** - Comprehensive compatibility tests with multiple client libraries

## Use Cases

- **Real-time notifications** - Push updates to connected clients
- **Chat systems** - Message distribution between users
- **Live updates** - Stock prices, sports scores, news feeds
- **Microservices** - Service-to-service messaging
- **Load balancing** - Distribute work across workers

## Error Handling

Pekoe handles errors gracefully:

- **Protocol errors** - Returns ERR message, closes connection
- **Client disconnection** - Automatically cleans up subscriptions
- **No subscribers** - PUBLISH to a channel with no subscribers returns 0
- **Invalid commands** - Returns unknown command error
- **Case-insensitive commands** - Commands are case-insensitive per Redis spec

## Platform Support

Primary platform is **Linux (amd64)**. Pekoe is proven to work on **Alpine Linux 3.16 x86_64**.

Cross-compilation targets (via `make build-all`):
- linux/amd64, linux/arm64
- darwin/amd64, darwin/arm64
- freebsd/amd64
- windows/amd64

## Building

```bash
# Clone the repository
git clone https://github.com/eleksir/pekoe.git
cd pekoe

# Build the binary
make

# Run tests with race detection
make test

# Run linters
make lint

# Cross-compile for all platforms
make build-all

# Install to /usr/local/bin (requires root)
make install
```

### Makefile Targets

| Target | Description |
|--------|-------------|
| `make` | Clean and build (default) |
| `make build` | Build the binary |
| `make test` | Run tests with race detection |
| `make fuzz` | Run every fuzz target for `FUZZTIME` (default 10s) |
| `make fuzz-long` | Run every fuzz target for 2m each |
| `make clean` | Remove built binaries |
| `make build-all` | Cross-compile for all platforms |
| `make lint` | Run linters (`go vet`, `golangci-lint` if available) |
| `make install` | Build and install to `/usr/local/bin/` |
| `make help` | Show available targets |

### Installation

```bash
# Install to /usr/local/bin (requires root)
make install

# Or manually
cp pekoe /usr/local/bin/

# Create config directory and copy default config
mkdir -p /etc/pekoe
cp config_example.json /etc/pekoe/config.json
```

### Run

```bash
# Start with auto-detected config
./pekoe

# Start with explicit config file
./pekoe --config /path/to/config.json
```

### Alpine Linux Init Script

For Alpine Linux, copy the OpenRC runscript from `contrib/pekoe.openrc`:

```bash
cp contrib/pekoe.openrc /etc/init.d/pekoe
chmod +x /etc/init.d/pekoe
rc-update add pekoe default
```

## Limitations

- No persistence (messages are not stored)
- No clustering or replication
- No data/keyspace commands — pub/sub, connection and introspection commands only
- No multi-user ACL: authentication is a single credential per listener
- No client-side caching invalidation (there is no keyspace to invalidate)

These keep Pekoe simple and focused on pub/sub messaging.