// @tag server
// @tag encryption
package server

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/eleksir/pekoe/internal/config"
	"github.com/eleksir/pekoe/internal/logger"
)

// encryptionHandshakeTimeout bounds one encrypted handshake so a stalled peer
// cannot hold an admitted connection slot indefinitely.
const encryptionHandshakeTimeout = 10 * time.Second

// buildEncryption validates one listener's encryption block and returns the
// TLS configuration for its accepted sockets. Every failure is a startup error:
// the listener must not start with a certificate/key that cannot be used.
func buildEncryption(cfg *config.Encryption) (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}
	if err := checkEncryptionFileModes(cfg); err != nil {
		return nil, err
	}
	cert, leaf, err := loadServerCertificate(cfg)
	if err != nil {
		return nil, err
	}
	minVersion, maxVersion, err := encryptionVersions(cfg.Protocol)
	if err != nil {
		return nil, err
	}
	tc := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   minVersion,
		MaxVersion:   maxVersion,
		// Session caching is intentionally not implemented. Disabling tickets
		// also prevents a resumed session from bypassing a custom client
		// certificate verifier (gosec G123).
		SessionTicketsDisabled: true,
	}
	if err := applyCipherSuites(cfg, tc, maxVersion); err != nil {
		return nil, err
	}
	if err := applyClientAuth(cfg, tc); err != nil {
		return nil, err
	}
	logger.Info("event=encryption_configured cert=%s subject=%q protocol=%s client_auth=%s",
		cfg.Cert, leaf.Subject.String(), cfg.Protocol, encryptionClientAuthMode(cfg))
	return tc, nil
}

// loadServerCertificate reads and validates the server certificate/key pair.
func loadServerCertificate(cfg *config.Encryption) (tls.Certificate, *x509.Certificate, error) {
	// Paths come from the operator's configuration, not from client input.
	certPEM, err := os.ReadFile(cfg.Cert) //nolint:gosec // operator-configured path
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("failed to read certificate %s: %w", cfg.Cert, err)
	}
	keyPEM, err := os.ReadFile(cfg.Key) //nolint:gosec // operator-configured path
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("failed to read private key %s: %w", cfg.Key, err)
	}
	if keyLooksEncrypted(keyPEM) {
		return tls.Certificate{}, nil, fmt.Errorf("private key %s requires a password, which is unsupported", cfg.Key)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("failed to load certificate/key pair (%s, %s): %w", cfg.Cert, cfg.Key, err)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("failed to parse server certificate %s: %w", cfg.Cert, err)
	}
	cert.Leaf = leaf
	if err := checkServerCertificateValidity(cfg, leaf); err != nil {
		return tls.Certificate{}, nil, err
	}
	return cert, leaf, nil
}

// applyCipherSuites maps the configured Go cipher names onto the TLS config.
// TLS 1.3 suites are fixed by the protocol, so a list is ignored there.
func applyCipherSuites(cfg *config.Encryption, tc *tls.Config, maxVersion uint16) error {
	if len(cfg.Ciphers) == 0 {
		return nil
	}
	if maxVersion == tls.VersionTLS13 {
		logger.Warn("event=encryption_ciphers_ignored protocol=%s reason=%q", cfg.Protocol, "Go cannot configure TLS 1.3 cipher suites")
		return nil
	}
	ids, err := cipherSuiteIDs(cfg.Ciphers)
	if err != nil {
		return err
	}
	tc.CipherSuites = ids
	return nil
}

// encryptionClientAuthMode names the client-certificate policy for logs.
func encryptionClientAuthMode(cfg *config.Encryption) string {
	switch {
	case cfg.CA != "":
		if cfg.ClientInsecure {
			return "ca+insecure-time"
		}
		return "ca"
	case len(cfg.Clients) > 0:
		return "pinned-clients"
	default:
		return "none"
	}
}

// applyClientAuth configures certificate verification according to the
// ca/clients/insecure options.
func applyClientAuth(cfg *config.Encryption, tc *tls.Config) error {
	switch {
	case cfg.CA != "":
		roots, err := loadCertPool(cfg.CA)
		if err != nil {
			return err
		}
		tc.ClientCAs = roots
		if cfg.ClientInsecure {
			// Require a certificate but verify it ourselves so expiry and
			// not-yet-active windows can be ignored while the CA still anchors
			// trust.
			tc.ClientAuth = tls.RequireAnyClientCert
			tc.VerifyPeerCertificate = verifyClientInsecure(roots) //nolint:gosec // session tickets are disabled in buildEncryption
		} else {
			tc.ClientAuth = tls.RequireAndVerifyClientCert
		}
	case len(cfg.Clients) > 0:
		pins, err := loadPinnedCertificates(cfg.Clients)
		if err != nil {
			return err
		}
		tc.ClientAuth = tls.RequireAnyClientCert
		tc.VerifyPeerCertificate = verifyPinnedCertificates(pins) //nolint:gosec // session tickets are disabled in buildEncryption
	default:
		tc.ClientAuth = tls.NoClientCert
	}
	return nil
}

// encryptionVersions maps the protocol token to a fixed TLS version range.
func encryptionVersions(protocol string) (minVersion, maxVersion uint16, err error) {
	switch protocol {
	case "", config.EncryptionProtocolTLS13:
		return tls.VersionTLS13, tls.VersionTLS13, nil
	case config.EncryptionProtocolTLS12:
		return tls.VersionTLS12, tls.VersionTLS12, nil
	default:
		return 0, 0, fmt.Errorf("unknown encryption protocol %q", protocol)
	}
}

// checkServerCertificateValidity enforces the server certificate's validity
// window at startup. "insecure" turns the rejection into a warning and lets the
// listener start, as requested.
func checkServerCertificateValidity(cfg *config.Encryption, leaf *x509.Certificate) error {
	now := time.Now()
	var msg string
	switch {
	case now.Before(leaf.NotBefore):
		msg = fmt.Sprintf("server certificate %s is not yet active, activation date is %s",
			cfg.Cert, leaf.NotBefore.UTC().Format(time.RFC3339))
	case now.After(leaf.NotAfter):
		msg = fmt.Sprintf("server certificate %s is expired, expiration date is %s",
			cfg.Cert, leaf.NotAfter.UTC().Format(time.RFC3339))
	default:
		return nil
	}
	if cfg.Insecure {
		logger.Warn("event=encryption_certificate_insecure %s", msg)
		return nil
	}
	return errors.New(msg)
}

// checkEncryptionFileModes rejects insecure file permissions. The private key
// must be 0600 (no group/other access); certificates may be readable but must
// not be group/other writable. Windows has no POSIX mode bits, so the check is
// skipped there.
func checkEncryptionFileModes(cfg *config.Encryption) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	if err := checkFileMode(cfg.Key, true); err != nil {
		return err
	}
	for _, path := range append([]string{cfg.Cert, cfg.CA}, cfg.Clients...) {
		if path == "" {
			continue
		}
		if err := checkFileMode(path, false); err != nil {
			return err
		}
	}
	return nil
}

// checkFileMode stats path and enforces the permission rule. strict requires
// no group/other bits at all (private key); otherwise only group/other write is
// rejected.
func checkFileMode(path string, strict bool) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("cannot stat %s: %w", path, err)
	}
	mode := info.Mode().Perm()
	if strict {
		if mode&0o077 != 0 {
			return fmt.Errorf("file %s has insecure permissions %04o; private keys must be 0600 (no group or other access)", path, mode)
		}
		return nil
	}
	if mode&0o022 != 0 {
		return fmt.Errorf("file %s has insecure permissions %04o; group or other write is not allowed", path, mode)
	}
	return nil
}

// keyLooksEncrypted reports whether the PEM key is password-protected. Go's
// standard library cannot decrypt either PKCS#8 "ENCRYPTED PRIVATE KEY" or the
// legacy "Proc-Type: 4,ENCRYPTED" form.
func keyLooksEncrypted(pemBytes []byte) bool {
	for {
		block, rest := pem.Decode(pemBytes)
		if block == nil {
			return false
		}
		if strings.Contains(block.Type, "ENCRYPTED") {
			return true
		}
		if strings.Contains(block.Headers["Proc-Type"], "ENCRYPTED") {
			return true
		}
		pemBytes = rest
	}
}

// loadCertPool reads a PEM CA bundle used to verify client certificates.
func loadCertPool(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path) //nolint:gosec // operator-configured path
	if err != nil {
		return nil, fmt.Errorf("failed to read ca %s: %w", path, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("ca %s contains no usable certificate", path)
	}
	return pool, nil
}

// loadPinnedCertificates reads each listed client certificate and returns its
// DER bytes, which are compared byte-for-byte with the presented leaf.
func loadPinnedCertificates(paths []string) ([][]byte, error) {
	out := make([][]byte, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path) //nolint:gosec // operator-configured path
		if err != nil {
			return nil, fmt.Errorf("failed to read client certificate %s: %w", path, err)
		}
		block, _ := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("client certificate %s is not a PEM CERTIFICATE", path)
		}
		out = append(out, block.Bytes)
	}
	return out, nil
}

// verifyPinnedCertificates matches the presented leaf against the configured
// client certificates by DER equality.
func verifyPinnedCertificates(pins [][]byte) func([][]byte, [][]*x509.Certificate) error {
	return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return errors.New("client certificate required")
		}
		for _, pin := range pins {
			if bytes.Equal(pin, rawCerts[0]) {
				return nil
			}
		}
		return errors.New("client certificate is not in the configured clients list")
	}
}

// verifyClientInsecure verifies the client chain against the configured CA but
// ignores the certificate validity window: an expired or not-yet-active client
// certificate is accepted. Trust still comes from the CA pool.
func verifyClientInsecure(roots *x509.CertPool) func([][]byte, [][]*x509.Certificate) error {
	return func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		if len(rawCerts) == 0 {
			return errors.New("client certificate required")
		}
		leaf, err := x509.ParseCertificate(rawCerts[0])
		if err != nil {
			return fmt.Errorf("parse client certificate: %w", err)
		}
		intermediates := x509.NewCertPool()
		for _, raw := range rawCerts[1:] {
			c, err := x509.ParseCertificate(raw)
			if err != nil {
				return fmt.Errorf("parse client intermediate certificate: %w", err)
			}
			intermediates.AddCert(c)
		}
		// Pick an instant inside the leaf's validity window so an expired or
		// not-yet-active window does not fail the chain check.
		at := time.Now()
		if at.Before(leaf.NotBefore) {
			at = leaf.NotBefore.Add(time.Second)
		}
		if at.After(leaf.NotAfter) {
			at = leaf.NotAfter.Add(-time.Second)
		}
		_, err = leaf.Verify(x509.VerifyOptions{
			Roots:         roots,
			Intermediates: intermediates,
			CurrentTime:   at,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
		})
		if err != nil {
			return fmt.Errorf("client certificate verification failed: %w", err)
		}
		return nil
	}
}

// cipherSuiteIDs maps Go TLS_* cipher-suite names to their numeric identifiers.
func cipherSuiteIDs(names []string) ([]uint16, error) {
	known := make(map[string]uint16)
	for _, suite := range tls.CipherSuites() {
		known[suite.Name] = suite.ID
	}
	for _, suite := range tls.InsecureCipherSuites() {
		known[suite.Name] = suite.ID
	}
	out := make([]uint16, 0, len(names))
	for _, name := range names {
		id, ok := known[name]
		if !ok {
			return nil, fmt.Errorf("unknown cipher suite %q (use a Go TLS_* name)", name)
		}
		out = append(out, id)
	}
	return out, nil
}

// performHandshake runs the server side of the TLS handshake on an accepted
// socket. The caller has already applied admission, matching Redis' order.
func performHandshake(conn net.Conn, cfg *tls.Config) (net.Conn, error) {
	tlsConn := tls.Server(conn, cfg)
	_ = tlsConn.SetDeadline(time.Now().Add(encryptionHandshakeTimeout))
	if err := tlsConn.Handshake(); err != nil {
		return nil, err
	}
	_ = tlsConn.SetDeadline(time.Time{})
	return tlsConn, nil
}
