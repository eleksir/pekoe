package pubsub

import "testing"

// TestClientAuthNopass pins the accept-time state of a listener without
// credentials and the C nopass credential rule.
func TestClientAuthNopass(t *testing.T) {
	c := NewMockClient()
	defer func() { _ = c.Close() }()

	if c.AuthRequired() {
		t.Fatal("AuthRequired() = true for a nopass client")
	}
	if !c.Authenticated() {
		t.Fatal("Authenticated() = false for a nopass client")
	}
	if !c.Authenticate("default", "anything") {
		t.Fatal("AUTH default on nopass rejected")
	}
	if c.Authenticate("other", "x") {
		t.Fatal("AUTH other on nopass accepted")
	}
}

// TestClientAuthConfigured pins the configured-credential rules, including the
// rule that a failed AUTH does not deauthenticate an authenticated connection.
func TestClientAuthConfigured(t *testing.T) {
	c := NewMockClient()
	defer func() { _ = c.Close() }()
	c.ConfigureAuth("alice", "secret")

	if !c.AuthRequired() {
		t.Fatal("AuthRequired() = false after ConfigureAuth with a password")
	}
	if c.Authenticated() {
		t.Fatal("Authenticated() = true before AUTH")
	}
	if c.AuthUser() != "alice" {
		t.Fatalf("AuthUser() = %q, want alice", c.AuthUser())
	}
	if c.Authenticate("alice", "bad") {
		t.Fatal("wrong password accepted")
	}
	if c.Authenticated() {
		t.Fatal("failed AUTH marked the client authenticated")
	}
	if !c.Authenticate("alice", "secret") {
		t.Fatal("correct password rejected")
	}
	if !c.Authenticated() {
		t.Fatal("successful AUTH did not mark the client authenticated")
	}
	// A later failure must not deauthenticate.
	if c.Authenticate("alice", "bad") {
		t.Fatal("wrong password accepted after authentication")
	}
	if !c.Authenticated() {
		t.Fatal("failed re-AUTH deauthenticated the client")
	}
}

// TestClientResetAuth pins RESET's authentication transition.
func TestClientResetAuth(t *testing.T) {
	c := NewMockClient()
	defer func() { _ = c.Close() }()
	c.ConfigureAuth("default", "secret")
	if !c.Authenticate("default", "secret") {
		t.Fatal("AUTH failed")
	}
	c.ResetAuth()
	if !c.AuthRequired() {
		t.Fatal("RESET left a password-protected client authenticated")
	}

	nopass := NewMockClient()
	defer func() { _ = nopass.Close() }()
	nopass.ResetAuth()
	if nopass.AuthRequired() {
		t.Fatal("RESET made a nopass client require authentication")
	}
}
