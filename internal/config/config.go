// @tag config
// @tag core
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/eleksir/pekoe/internal/logger"
)

// Constants for default values - chosen to be production-ready defaults
const (
	DefaultBind            = "0.0.0.0"
	DefaultPort            = 6379
	DefaultMaxClients      = 10000
	DefaultReadTimeout     = 0                 // 0 means no timeout (blocking I/O)
	DefaultWriteTimeout    = 0                 // 0 means no timeout
	DefaultMaxMsgBytes     = 512 * 1024 * 1024 // 512 MB - allows large messages
	DefaultLogLevel        = "info"
	DefaultLogFile         = "" // empty = stdout only
	DefaultPidFile         = "" // empty = no PID file created
	DefaultShutdownTimeout = 30 // 30 seconds grace period for shutdown
)

type Config struct {
	Bind       string `json:"bind"`
	Port       int    `json:"port"`
	MaxClients int    `json:"max_clients"`

	// Listeners, when non-empty, replaces Bind/Port as the listen set: one
	// entry per ip:port with its own client cap; the global max_clients is their
	// sum (see GlobalMaxClients). Bind/Port remain the single-listener fallback.
	Listeners []Listener `json:"listeners"`

	ReadTimeout     int    `json:"read_timeout"`  // in seconds, 0 = no timeout
	WriteTimeout    int    `json:"write_timeout"` // in seconds, 0 = no timeout
	MaxMsgBytes     int    `json:"max_message_bytes"`
	LogLevel        string `json:"log_level"`
	LogFile         string `json:"log_file"`         // empty = stdout only
	PidFile         string `json:"pid_file"`         // empty = no PID file
	ShutdownTimeout int    `json:"shutdown_timeout"` // seconds; 0 = wait forever; Load seeds the 30 s default

	// Path is the resolved config file the values were loaded from; empty
	// when no file was used. Not serialized: it is runtime provenance for
	// INFO config_file (ENV).
	Path string `json:"-"`
}

// SetDefaults applies sensible defaults when config values are missing or invalid.
// This ensures the server can start even with incomplete configuration.
// nolint: cyclop
func (c *Config) SetDefaults() {
	if c.Bind == "" {
		c.Bind = DefaultBind
	}
	if c.Port <= 0 || c.Port > 65535 {
		c.Port = DefaultPort
	}
	if c.MaxClients <= 0 {
		c.MaxClients = DefaultMaxClients
	}
	if c.ReadTimeout < 0 {
		c.ReadTimeout = 0
	}
	if c.WriteTimeout < 0 {
		c.WriteTimeout = 0
	}
	if c.MaxMsgBytes <= 0 {
		c.MaxMsgBytes = DefaultMaxMsgBytes
	}
	if c.LogLevel == "" {
		c.LogLevel = DefaultLogLevel
	}
	if c.LogFile == "" {
		c.LogFile = DefaultLogFile
	}
	if c.PidFile == "" {
		c.PidFile = DefaultPidFile
	}
	if c.ShutdownTimeout < 0 {
		c.ShutdownTimeout = DefaultShutdownTimeout
	}
	// Each listener defaults its own cap; the global cap is their sum, so an
	// absent per-listener value must not contribute 0. The same pass fills the
	// implicit auth username and the default encryption protocol.
	for i := range c.Listeners {
		if c.Listeners[i].MaxClients <= 0 {
			c.Listeners[i].MaxClients = DefaultMaxClients
		}
		c.Listeners[i].applyDefaults()
	}
}

// Validate checks that all configuration values are within acceptable bounds.
// Returns an error if validation fails, which should prevent server startup.
func (c *Config) Validate() error {
	if len(c.Listeners) > 0 {
		if err := c.validateListeners(); err != nil {
			return err
		}
	} else if err := c.validateNetwork(); err != nil {
		return err
	}
	if err := c.validateLimits(); err != nil {
		return err
	}
	if err := c.validateLogging(); err != nil {
		return err
	}
	if c.ShutdownTimeout < 0 {
		return fmt.Errorf("shutdown_timeout must be non-negative")
	}
	return nil
}

// validateNetwork checks the bind address and port.
func (c *Config) validateNetwork() error {
	if c.Bind == "" {
		return fmt.Errorf("bind address cannot be empty")
	}
	if net.ParseIP(c.Bind) == nil {
		return fmt.Errorf("bind must be a valid IP address (e.g. 0.0.0.0, ::, ::1, 192.168.1.1)")
	}
	if c.Port <= 0 || c.Port > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}
	return nil
}

// validateLimits checks the client/message limits.
func (c *Config) validateLimits() error {
	if c.MaxClients <= 0 {
		return fmt.Errorf("max_clients must be positive")
	}
	if c.MaxMsgBytes <= 0 {
		return fmt.Errorf("max_message_bytes must be positive")
	}
	return nil
}

// validateLogging checks the log level and the log-file directory.
func (c *Config) validateLogging() error {
	validLevels := map[string]bool{
		"debug": true,
		"info":  true,
		"warn":  true,
		"error": true,
	}
	if !validLevels[c.LogLevel] {
		return fmt.Errorf("invalid log_level: %s (must be debug, info, warn, or error)", c.LogLevel)
	}
	if c.LogFile != "" {
		dir := filepath.Dir(c.LogFile)
		if err := testWriteDir(dir); err != nil {
			return fmt.Errorf("log_file: %w", err)
		}
	}
	return nil
}

// testWriteDir checks if a directory is writable by trying to create a temp file
func testWriteDir(dir string) error {
	// If directory doesn't exist, check parent
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		parent := filepath.Dir(dir)
		if parent == dir {
			return fmt.Errorf("directory does not exist: %s", dir)
		}
		return testWriteDir(parent)
	}
	// Directory exists - try to create a temp file
	tmp, err := os.CreateTemp(dir, ".pekoe_test_")
	if err != nil {
		return fmt.Errorf("directory not writable: %s", dir)
	}
	_ = tmp.Close()
	_ = os.Remove(tmp.Name())
	return nil
}

// ReadTimeoutDuration converts the config's read timeout (in seconds) to a Duration.
// Zero means no timeout, allowing the server to block on reads indefinitely.
func (c *Config) ReadTimeoutDuration() time.Duration {
	if c.ReadTimeout == 0 {
		return 0
	}
	return time.Duration(c.ReadTimeout) * time.Second
}

// WriteTimeoutDuration converts the config's write timeout (in seconds) to a Duration.
func (c *Config) WriteTimeoutDuration() time.Duration {
	if c.WriteTimeout == 0 {
		return 0
	}
	return time.Duration(c.WriteTimeout) * time.Second
}

// Load reads and parses the configuration from a JSON file.
// It applies defaults for missing/invalid values and validates the final config.
func Load(path string) (*Config, error) {
	//nolint: gosec
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}
	// Seed the documented defaults before decoding so an absent key keeps its
	// default while an explicit 0 remains the documented "wait forever" value.
	// Decoding over a zero Config would make an absent key indistinguishable
	// from an explicit 0; SetDefaults alone cannot seed shutdown_timeout
	// because its zero value is itself valid.
	cfg := Config{ShutdownTimeout: DefaultShutdownTimeout}
	cfg.SetDefaults()
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}
	// Record the resolved source file for INFO config_file.
	cfg.Path = path

	// Repair invalid explicit values; valid values (including 0) are kept.
	cfg.SetDefaults()

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config validation failed: %w", err)
	}

	logger.SetLevel(cfg.LogLevel)

	if cfg.LogFile != "" {
		if err := logger.SetOutput(cfg.LogFile); err != nil {
			return nil, fmt.Errorf("failed to set log file: %w", err)
		}
	}

	return &cfg, nil
}

// Addr returns the bind address in host:port format for use in net.Listen.
// IPv6 addresses are wrapped in brackets: [::]:6379. An IPv4-mapped IPv6
// literal (for example ::ffff:0.0.0.0) also contains ':' and must be
// bracketed even though its To4() is non-nil: without brackets the port
// separator is ambiguous and the address cannot be parsed.
func (c *Config) Addr() string {
	if strings.Contains(c.Bind, ":") {
		// IPv6 literal — wrap in brackets
		return "[" + c.Bind + "]:" + strconv.Itoa(c.Port)
	}
	return c.Bind + ":" + strconv.Itoa(c.Port)
}

// String returns a JSON representation of the config for debugging.
func (c *Config) String() string {
	b, _ := json.MarshalIndent(c, "", "  ")
	return string(b)
}
