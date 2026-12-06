package config

import "testing"

// TestListenerAuthDefaults pins the password-only shorthand: a listener with a
// password but no user authenticates the Redis default username.
func TestListenerAuthDefaults(t *testing.T) {
	cfg := &Config{Listeners: []Listener{{
		Bind: "127.0.0.1", Port: 7000, MaxClients: 10, Password: "secret",
	}}}
	cfg.SetDefaults()
	l := cfg.Listeners[0]
	if l.User != DefaultAuthUser {
		t.Fatalf("user = %q, want %q", l.User, DefaultAuthUser)
	}
	if !l.AuthEnabled() {
		t.Fatal("AuthEnabled() = false, want true")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
}

// TestListenerUserRequiresPassword rejects a username that no client could ever
// authenticate against.
func TestListenerUserRequiresPassword(t *testing.T) {
	cfg := &Config{Listeners: []Listener{{
		Bind: "127.0.0.1", Port: 7000, MaxClients: 10, User: "alice",
	}}}
	cfg.SetDefaults()
	if err := cfg.Validate(); err == nil {
		t.Fatal("Validate() = nil, want an error for user without password")
	}
}

// TestEncryptionProtocolDefault pins the default protocol.
func TestEncryptionProtocolDefault(t *testing.T) {
	cfg := &Config{Listeners: []Listener{{
		Bind: "127.0.0.1", Port: 7000, MaxClients: 10,
		Encryption: &Encryption{Cert: "cert.pem", Key: "key.pem"},
	}}}
	cfg.SetDefaults()
	if got := cfg.Listeners[0].Encryption.Protocol; got != EncryptionProtocolTLS13 {
		t.Fatalf("protocol = %q, want %q", got, EncryptionProtocolTLS13)
	}
}

// TestEncryptionValidation pins the encryption-block schema rules.
func TestEncryptionValidation(t *testing.T) {
	tests := []struct {
		name    string
		enc     Encryption
		wantErr bool
	}{
		{"ok", Encryption{Cert: "cert.pem", Key: "key.pem"}, false},
		{"tls-1.2", Encryption{Cert: "cert.pem", Key: "key.pem", Protocol: EncryptionProtocolTLS12}, false},
		{"missing cert", Encryption{Key: "key.pem"}, true},
		{"missing key", Encryption{Cert: "cert.pem"}, true},
		{"ca and clients", Encryption{Cert: "c", Key: "k", CA: "ca.pem", Clients: []string{"a.pem"}}, true},
		{"bad protocol", Encryption{Cert: "c", Key: "k", Protocol: "tls-9"}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			enc := tc.enc
			cfg := &Config{Listeners: []Listener{{
				Bind: "127.0.0.1", Port: 7000, MaxClients: 10, Encryption: &enc,
			}}}
			cfg.SetDefaults()
			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
