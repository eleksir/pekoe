// @tag config
// @tag core
package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// Listener is one TCP listen endpoint. Its transport is stated by the bind
// address family: an IPv4 literal binds an IPv4-only socket (tcp4) and an IPv6
// literal an IPv6-only socket (tcp6), so ipv4:<port> and ipv6:<port> can share a
// port and there is no implicit dual-stack. Each listener carries its own
// MaxClients cap.
//
// User/Password enable per-listener authentication; both are optional, and a
// password without a user implies the Redis "default" username. Encryption is
// the listener's optional transport-encryption block (absent = plaintext).
type Listener struct {
	Bind       string      `json:"bind"`
	Port       int         `json:"port"`
	MaxClients int         `json:"max_clients"`
	User       string      `json:"user,omitempty"`
	Password   string      `json:"password,omitempty"`
	Encryption *Encryption `json:"encryption,omitempty"`
}

// Default auth username used when only a password is configured. It matches
// Redis' implicit default user; the 2-argument AUTH form always targets it.
const DefaultAuthUser = "default"

// Encryption protocol identifiers accepted by the `protocol` option.
const (
	EncryptionProtocolTLS12   = "tls-1.2"
	EncryptionProtocolTLS13   = "tls-1.3"
	DefaultEncryptionProtocol = EncryptionProtocolTLS13
)

// Encryption is one listener's transport-encryption settings. Its presence
// enables encryption; Cert and Key are then required. CA and Clients are two
// mutually exclusive ways to require a client certificate: a CA verifies a
// signed chain, Clients pins an exact certificate. Insecure relaxes the
// server-certificate validity check at startup; ClientInsecure relaxes the
// client-certificate validity check at handshake time.
type Encryption struct {
	Cert           string   `json:"cert"`
	Key            string   `json:"key"`
	CA             string   `json:"ca,omitempty"`
	Clients        []string `json:"clients,omitempty"`
	Protocol       string   `json:"protocol,omitempty"`
	Ciphers        []string `json:"ciphers,omitempty"`
	Insecure       bool     `json:"insecure,omitempty"`
	ClientInsecure bool     `json:"client_insecure,omitempty"`
}

// AuthEnabled reports whether this listener requires authentication.
func (l Listener) AuthEnabled() bool { return l.Password != "" }

// AuthUser returns the username a connection must present. A password-only
// listener uses the Redis default username.
func (l Listener) AuthUser() string {
	if l.User != "" {
		return l.User
	}
	return DefaultAuthUser
}

// applyDefaults fills the protocol and implicit-username defaults for one
// listener. It is called from Config.SetDefaults.
func (l *Listener) applyDefaults() {
	if l.Password != "" && l.User == "" {
		l.User = DefaultAuthUser
	}
	if l.Encryption != nil && l.Encryption.Protocol == "" {
		l.Encryption.Protocol = DefaultEncryptionProtocol
	}
}

// Network returns the explicit transport derived from the bind address family:
// tcp6 for an IPv6 literal (it contains ':'), tcp4 otherwise. It is never the
// ambiguous "tcp", so an IPv4 and an IPv6 listener on the same port do not
// collide through implicit dual-stack.
func (l Listener) Network() string { return networkForBind(l.Bind) }

// Addr returns the listener's host:port, bracketing IPv6 literals so the port
// separator stays unambiguous.
func (l Listener) Addr() string {
	if strings.Contains(l.Bind, ":") {
		return "[" + l.Bind + "]:" + strconv.Itoa(l.Port)
	}
	return l.Bind + ":" + strconv.Itoa(l.Port)
}

// networkForBind picks the explicit transport for a bind literal: tcp6 for an
// IPv6 literal (it contains ':'), tcp4 otherwise.
func networkForBind(bind string) string {
	if strings.Contains(bind, ":") {
		return "tcp6"
	}
	return "tcp4"
}

// EffectiveListeners returns the configured listeners, or a single listener
// built from the legacy bind/port/max_clients fields when no listeners array is
// given. The copy keeps callers from mutating the config.
func (c *Config) EffectiveListeners() []Listener {
	if len(c.Listeners) > 0 {
		out := make([]Listener, len(c.Listeners))
		copy(out, c.Listeners)
		return out
	}
	return []Listener{{Bind: c.Bind, Port: c.Port, MaxClients: c.MaxClients}}
}

// GlobalMaxClients is the single global client ceiling: the sum of every
// listener's max_clients. The server lowers it to the OS descriptor limit for
// INFO maxclients and global admission.
func (c *Config) GlobalMaxClients() int {
	total := 0
	for _, l := range c.EffectiveListeners() {
		total += l.MaxClients
	}
	return total
}

// validateListeners checks every listener and rejects duplicate endpoints. It is
// called instead of validateNetwork when a listeners array is present.
func (c *Config) validateListeners() error {
	seen := make(map[string]bool, len(c.Listeners))
	for i, l := range c.Listeners {
		if err := l.validate(); err != nil {
			return fmt.Errorf("listeners[%d]: %w", i, err)
		}
		key := l.Network() + "|" + l.Bind + "|" + strconv.Itoa(l.Port)
		if seen[key] {
			return fmt.Errorf("listeners[%d]: duplicate listener %s %s", i, l.Network(), l.Addr())
		}
		seen[key] = true
	}
	return nil
}

// validate checks one listener's bind address, port, cap, credentials and
// encryption block.
func (l Listener) validate() error {
	if err := l.validateBind(); err != nil {
		return err
	}
	if l.Port < 1 || l.Port > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}
	if l.MaxClients <= 0 {
		return fmt.Errorf("max_clients must be positive")
	}
	// A username with no secret would enable a login nobody can complete.
	if l.User != "" && l.Password == "" {
		return fmt.Errorf("user requires password")
	}
	if l.Encryption != nil {
		if err := l.Encryption.validate(); err != nil {
			return err
		}
	}
	return nil
}

// validate checks the encryption block schema. File loading and certificate
// checks happen when the listener is bound, because they need the filesystem
// and the TLS library.
func (e *Encryption) validate() error {
	if e.Cert == "" {
		return fmt.Errorf("encryption.cert is required")
	}
	if e.Key == "" {
		return fmt.Errorf("encryption.key is required")
	}
	if e.CA != "" && len(e.Clients) > 0 {
		return fmt.Errorf("encryption.ca and encryption.clients are mutually exclusive")
	}
	switch e.Protocol {
	case "", EncryptionProtocolTLS12, EncryptionProtocolTLS13:
	default:
		return fmt.Errorf("encryption.protocol must be %q or %q, got %q", EncryptionProtocolTLS12, EncryptionProtocolTLS13, e.Protocol)
	}
	return nil
}

// validateBind requires a plain IPv4 or IPv6 literal. The family states the
// transport, so an IPv4 literal binds IPv4-only and an IPv6 literal IPv6-only;
// an IPv4-mapped IPv6 literal is rejected because it is not a clear family
// choice.
func (l Listener) validateBind() error {
	if l.Bind == "" {
		return fmt.Errorf("bind address cannot be empty")
	}
	ip := net.ParseIP(l.Bind)
	if ip == nil {
		return fmt.Errorf("bind must be a valid IP address, got %q", l.Bind)
	}
	if ip.To4() != nil && strings.Contains(l.Bind, ":") {
		return fmt.Errorf("bind %q is an IPv4-mapped IPv6 literal; use a plain IPv4 or IPv6 address", l.Bind)
	}
	return nil
}
