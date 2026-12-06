// @tag server
// @tag encryption
package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eleksir/pekoe/internal/config"
)

// writeTestCert creates a self-signed certificate/key pair valid in the given
// window. The private key is written 0600; the certificate uses certMode.
func writeTestCert(t *testing.T, notBefore, notAfter time.Time, certMode os.FileMode) (certPath, keyPath string) {
	t.Helper()
	dir := t.TempDir()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "pekoe-test"},
		DNSNames:              []string{"pekoe-test"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), certMode); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	if err := os.Chmod(keyPath, 0o600); err != nil {
		t.Fatalf("chmod key: %v", err)
	}
	return certPath, keyPath
}

func TestBuildEncryptionDefaults(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	tc, err := buildEncryption(&config.Encryption{Cert: cert, Key: key})
	if err != nil {
		t.Fatalf("buildEncryption: %v", err)
	}
	if tc.MinVersion != tls.VersionTLS13 || tc.MaxVersion != tls.VersionTLS13 {
		t.Fatalf("versions = %x..%x, want TLS 1.3", tc.MinVersion, tc.MaxVersion)
	}
	if tc.ClientAuth != tls.NoClientCert {
		t.Fatalf("ClientAuth = %v, want NoClientCert", tc.ClientAuth)
	}
	if len(tc.Certificates) != 1 {
		t.Fatalf("certificates = %d, want 1", len(tc.Certificates))
	}
}

func TestBuildEncryptionTLS12(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	tc, err := buildEncryption(&config.Encryption{Cert: cert, Key: key, Protocol: config.EncryptionProtocolTLS12})
	if err != nil {
		t.Fatalf("buildEncryption: %v", err)
	}
	if tc.MinVersion != tls.VersionTLS12 || tc.MaxVersion != tls.VersionTLS12 {
		t.Fatalf("versions = %x..%x, want TLS 1.2", tc.MinVersion, tc.MaxVersion)
	}
}

func TestBuildEncryptionExpiredRejected(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-48*time.Hour), time.Now().Add(-24*time.Hour), 0o600)
	_, err := buildEncryption(&config.Encryption{Cert: cert, Key: key})
	if err == nil || !strings.Contains(err.Error(), "is expired, expiration date is") {
		t.Fatalf("err = %v, want the expired-certificate error", err)
	}
}

func TestBuildEncryptionExpiredInsecure(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-48*time.Hour), time.Now().Add(-24*time.Hour), 0o600)
	if _, err := buildEncryption(&config.Encryption{Cert: cert, Key: key, Insecure: true}); err != nil {
		t.Fatalf("insecure buildEncryption: %v", err)
	}
}

func TestBuildEncryptionNotYetActive(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(24*time.Hour), time.Now().Add(48*time.Hour), 0o600)
	_, err := buildEncryption(&config.Encryption{Cert: cert, Key: key})
	if err == nil || !strings.Contains(err.Error(), "is not yet active, activation date is") {
		t.Fatalf("err = %v, want the not-yet-active error", err)
	}
	if _, err := buildEncryption(&config.Encryption{Cert: cert, Key: key, Insecure: true}); err != nil {
		t.Fatalf("insecure buildEncryption: %v", err)
	}
}

func TestBuildEncryptionKeyPermissions(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	if err := os.Chmod(key, 0o644); err != nil { //nolint:gosec // intentionally insecure to test the rejection
		t.Fatalf("chmod: %v", err)
	}
	_, err := buildEncryption(&config.Encryption{Cert: cert, Key: key})
	if err == nil || !strings.Contains(err.Error(), "0600") {
		t.Fatalf("err = %v, want the key-permission error", err)
	}
}

func TestBuildEncryptionEncryptedKey(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, []byte("placeholder"), 0o600); err != nil {
		t.Fatal(err)
	}
	enc := pem.EncodeToMemory(&pem.Block{Type: "ENCRYPTED PRIVATE KEY", Bytes: []byte("x")})
	if err := os.WriteFile(keyPath, enc, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := buildEncryption(&config.Encryption{Cert: certPath, Key: keyPath})
	if err == nil || !strings.Contains(err.Error(), "requires a password, which is unsupported") {
		t.Fatalf("err = %v, want the encrypted-key error", err)
	}
}

func TestBuildEncryptionUnknownCipher(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	_, err := buildEncryption(&config.Encryption{
		Cert: cert, Key: key, Protocol: config.EncryptionProtocolTLS12,
		Ciphers: []string{"BOGUS"},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown cipher suite") {
		t.Fatalf("err = %v, want the unknown-cipher error", err)
	}
}

func TestBuildEncryptionCiphersIgnoredForTLS13(t *testing.T) {
	cert, key := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	if _, err := buildEncryption(&config.Encryption{
		Cert: cert, Key: key, Protocol: config.EncryptionProtocolTLS13,
		Ciphers: []string{"TLS_AES_128_GCM_SHA256"},
	}); err != nil {
		t.Fatalf("buildEncryption: %v", err)
	}
}

func TestBuildEncryptionPinnedClients(t *testing.T) {
	serverCert, serverKey := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	clientCert, _ := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	tc, err := buildEncryption(&config.Encryption{Cert: serverCert, Key: serverKey, Clients: []string{clientCert}})
	if err != nil {
		t.Fatalf("buildEncryption: %v", err)
	}
	if tc.ClientAuth != tls.RequireAnyClientCert || tc.VerifyPeerCertificate == nil {
		t.Fatalf("pinned-clients config = auth %v verify %v", tc.ClientAuth, tc.VerifyPeerCertificate != nil)
	}
}

func TestBuildEncryptionCA(t *testing.T) {
	serverCert, serverKey := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	caCert, _ := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	tc, err := buildEncryption(&config.Encryption{Cert: serverCert, Key: serverKey, CA: caCert})
	if err != nil {
		t.Fatalf("buildEncryption: %v", err)
	}
	if tc.ClientAuth != tls.RequireAndVerifyClientCert || tc.ClientCAs == nil {
		t.Fatalf("ca config = auth %v roots %v", tc.ClientAuth, tc.ClientCAs != nil)
	}
}

// TestEncryptionHandshake runs one real handshake through performHandshake and
// checks a RESP frame flows over the encrypted connection.
func TestEncryptionHandshake(t *testing.T) {
	certPath, keyPath := writeTestCert(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), 0o600)
	tc, err := buildEncryption(&config.Encryption{Cert: certPath, Key: keyPath, Protocol: config.EncryptionProtocolTLS13})
	if err != nil {
		t.Fatalf("buildEncryption: %v", err)
	}

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		tconn, err := performHandshake(conn, tc)
		if err != nil {
			_ = conn.Close()
			return
		}
		_, _ = tconn.Write([]byte("+PONG\r\n"))
		_ = tconn.Close()
	}()

	certPEM, err := os.ReadFile(certPath) //nolint:gosec // test fixture path
	if err != nil {
		t.Fatalf("read cert: %v", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(certPEM) {
		t.Fatal("append cert")
	}
	clientCfg := &tls.Config{
		RootCAs:    roots,
		ServerName: "pekoe-test",
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
	}
	conn, err := tls.Dial("tcp4", ln.Addr().String(), clientCfg)
	if err != nil {
		t.Fatalf("tls.Dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 7)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := string(buf[:n]); got != "+PONG\r\n" {
		t.Fatalf("payload = %q", got)
	}
	<-done
}
