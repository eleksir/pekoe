//go:build windows

// @tag config
// @tag platform:windows
package config

// DefaultConfigPaths returns no default paths for Windows.
// On Windows the --config flag is required.
func DefaultConfigPaths() []string {
	return nil
}
