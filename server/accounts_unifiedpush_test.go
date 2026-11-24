// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ecdh"
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	webpush "github.com/SherClockHolmes/webpush-go"
)

// generate_subscription_keys returns a valid (auth, p256dh) pair for tests.
// auth is 16 random bytes; p256dh is the public half of an ephemeral P-256
// keypair in uncompressed form. Both base64url-encoded, matching the
// format webpush-go expects.
func generate_subscription_keys(t *testing.T) (auth, p256dh string) {
	t.Helper()
	auth_bytes := make([]byte, 16)
	if _, err := rand.Read(auth_bytes); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	priv, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ecdh.GenerateKey: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(auth_bytes),
		base64.RawURLEncoding.EncodeToString(priv.PublicKey().Bytes())
}

// TestUnifiedPushProviderRegistered verifies the unifiedpush provider entry
// is in the providers slice with the right capability and flow.
func TestUnifiedPushProviderRegistered(t *testing.T) {
	p := provider_get("unifiedpush")
	if p == nil {
		t.Fatal("unifiedpush provider not registered")
	}
	if p.Type != "unifiedpush" {
		t.Errorf("Type = %q, want %q", p.Type, "unifiedpush")
	}
	has_notify := false
	for _, c := range p.Capabilities {
		if c == "notify" {
			has_notify = true
		}
	}
	if !has_notify {
		t.Error("unifiedpush provider should have notify capability")
	}
	if p.Flow != "browser" {
		t.Errorf("Flow = %q, want %q (distributor-driven, no manual form)", p.Flow, "browser")
	}
	if p.Verify {
		t.Error("unifiedpush provider should not require verification")
	}
}

// TestUnifiedPushProviderHasNotifyCapability cross-checks via the helper used
// by the dispatch code in api_account_notify.
func TestUnifiedPushProviderHasNotifyCapability(t *testing.T) {
	if !provider_has_capability("unifiedpush", "notify") {
		t.Error("unifiedpush should be reported as having notify capability")
	}
}

// TestUnifiedPushDeliverLocalFastPath verifies that a path-only endpoint
// (the form synthesised by function_push_register for the Mochi-distributor
// case) doesn't trigger an HTTP self-call. We point a sentinel httptest
// server at a URL that should NOT be hit, and assert it stays untouched.
func TestUnifiedPushDeliverLocalFastPath(t *testing.T) {
	private_endpoints_allowed(t)
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	user := &User{UID: "u1"}
	data := map[string]any{
		// Path-only endpoint — local fast-path should fire
		"endpoint": "/notifications/-/push/inbound/abc123",
	}

	ok, _ := account_deliver_unifiedpush(user, "42", data, "Title", "Body", "", "tag", "", "")
	if !ok {
		t.Error("account_deliver_unifiedpush returned false for local fast-path; want true")
	}
	if got := atomic.LoadInt32(&hits); got != 0 {
		t.Errorf("local fast-path triggered %d HTTP request(s); want 0", got)
	}
}

// TestUnifiedPushDeliverRemote verifies that an absolute endpoint URL
// (third-party distributor like ntfy.sh) routes via RFC 8030 Web Push.
func TestUnifiedPushDeliverRemote(t *testing.T) {
	private_endpoints_allowed(t)
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		// 201 Created = success per RFC 8030
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	setup_vapid(t)
	auth, p256dh := generate_subscription_keys(t)

	user := &User{UID: "u1"}
	data := map[string]any{
		"endpoint": server.URL + "/push/abc",
		"auth":     auth,
		"p256dh":   p256dh,
	}

	ok, _ := account_deliver_unifiedpush(user, "42", data, "Title", "Body", "", "tag", "", "")
	if !ok {
		t.Errorf("account_deliver_unifiedpush returned false for remote endpoint; want true")
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Errorf("remote endpoint POSTed %d time(s); want 1", got)
	}
}

// TestUnifiedPushDeliverRemoteGone verifies that 410 Gone (the standard
// "subscription dead" response from RFC 8030 push services) returns false,
// so the caller's outer loop drops the account row.
func TestUnifiedPushDeliverRemoteGone(t *testing.T) {
	private_endpoints_allowed(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusGone)
	}))
	defer server.Close()

	setup_vapid(t)
	auth, p256dh := generate_subscription_keys(t)

	user := &User{UID: "u1"}
	data := map[string]any{
		"endpoint": server.URL + "/push/abc",
		"auth":     auth,
		"p256dh":   p256dh,
	}

	if ok, _ := account_deliver_unifiedpush(user, "42", data, "T", "B", "", "tag", "", ""); ok {
		t.Error("delivery should fail when push service returns 410 Gone")
	}
}

// TestWebPushGoneRetires: a push service that says the subscription is gone
// (404 or 410) retires the account, for UnifiedPush and browsers alike, and a
// browser's subscription is retired too when its push service refuses this
// server's key (403) or it was stored without its keys. Any other failure is
// retried. Unretired, a dead subscription was retried five times for every
// notification and then mailed the administrator.
func TestWebPushGoneRetires(t *testing.T) {
	private_endpoints_allowed(t)
	setup_vapid(t)
	auth, p256dh := generate_subscription_keys(t)
	for _, c := range []struct {
		status      int
		unifiedpush bool
		browser     bool
	}{
		{http.StatusNotFound, true, true},
		{http.StatusGone, true, true},
		{http.StatusForbidden, false, true},
		{http.StatusUnauthorized, false, false},
		{http.StatusInternalServerError, false, false},
		{http.StatusTooManyRequests, false, false},
		{http.StatusRequestEntityTooLarge, false, false},
		{http.StatusCreated, false, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(c.status)
		}))
		data := map[string]any{"endpoint": server.URL + "/push/abc", "auth": auth, "p256dh": p256dh}

		ok, retire := account_deliver_unifiedpush(&User{UID: "u1"}, "42", data, "T", "B", "", "tag", "", "")
		if ok != (c.status == http.StatusCreated) || retire != c.unifiedpush {
			t.Errorf("UnifiedPush answered %d: success %v, retire %v; want success %v, retire %v", c.status, ok, retire, c.status == http.StatusCreated, c.unifiedpush)
		}
		ok, retire = account_deliver_browser(data, "T", "B", "", "tag", "")
		if ok != (c.status == http.StatusCreated) || retire != c.browser {
			t.Errorf("browser push answered %d: success %v, retire %v; want success %v, retire %v", c.status, ok, retire, c.status == http.StatusCreated, c.browser)
		}
		server.Close()
	}

	for _, bad := range []struct{ auth, p256dh string }{
		{"not base64!", p256dh},
		{auth, "not base64!"},
		{auth, "BAECAwQ"},
	} {
		data := map[string]any{"endpoint": "https://push.example/abc", "auth": bad.auth, "p256dh": bad.p256dh}
		if ok, retire := account_deliver_browser(data, "T", "B", "", "tag", ""); ok || !retire {
			t.Errorf("a browser subscription with keys %q, %q no push can be encrypted to: success %v, retire %v; want it retired", bad.auth, bad.p256dh, ok, retire)
		}
	}

	for _, missing := range []string{"endpoint", "auth", "p256dh"} {
		data := map[string]any{"endpoint": "https://push.example/abc", "auth": auth, "p256dh": p256dh}
		delete(data, missing)
		if ok, retire := account_deliver_browser(data, "T", "B", "", "tag", ""); ok || !retire {
			t.Errorf("a browser subscription stored without its %s: success %v, retire %v; want it retired, as it can never deliver", missing, ok, retire)
		}
	}
}

// setup_vapid injects a test VAPID keypair into the package globals and
// consumes webpush_once so the lazy initialiser doesn't later try to
// write through to a non-existent settings DB. Restored on test cleanup.
func setup_vapid(t *testing.T) {
	t.Helper()
	priv, pub, err := webpush.GenerateVAPIDKeys()
	if err != nil {
		t.Fatalf("GenerateVAPIDKeys: %v", err)
	}
	orig_pub, orig_priv := webpush_public, webpush_private
	webpush_public, webpush_private = pub, priv
	webpush_once.Do(func() {}) // mark consumed
	t.Cleanup(func() { webpush_public, webpush_private = orig_pub, orig_priv })
}

// TestUnifiedPushDeliverEmptyEndpoint guards against silent success when an
// account row is missing its endpoint.
func TestUnifiedPushDeliverEmptyEndpoint(t *testing.T) {
	user := &User{UID: "u1"}
	data := map[string]any{} // no endpoint
	if ok, _ := account_deliver_unifiedpush(user, "42", data, "T", "B", "", "tag", "", ""); ok {
		t.Error("delivery should fail when endpoint is empty")
	}
}

// The deliver function must POST to the endpoint stored on the account, not a
// rewritten or default URL.
func TestUnifiedPushDeliverRoutesToStoredEndpoint(t *testing.T) {
	private_endpoints_allowed(t)
	expected_host := ""
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Capture the host so the test can assert the request landed at our
		// sentinel and not some default.
		if expected_host == "" {
			expected_host = r.Host
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	setup_vapid(t)
	auth, p256dh := generate_subscription_keys(t)

	user := &User{UID: "u1"}
	data := map[string]any{
		"endpoint": server.URL + "/some/path",
		"auth":     auth,
		"p256dh":   p256dh,
	}

	if ok, _ := account_deliver_unifiedpush(user, "42", data, "T", "B", "", "tag", "", ""); !ok {
		t.Fatal("delivery failed")
	}
	if expected_host == "" {
		t.Fatal("sentinel server received no requests")
	}
	// Strip the http:// off server.URL to extract the host:port for comparison.
	want_host := server.URL[len("http://"):]
	if expected_host != want_host {
		t.Errorf("delivered to host %q, want %q", expected_host, want_host)
	}
}

// TestAccountsHasLastDeliveredColumn verifies the schema migration that
// added the TTL-sweep column. Mirrors the existing
// TestDBUserCreatesAccountsWithDefault pattern.
func TestAccountsHasLastDeliveredColumn(t *testing.T) {
	tmp_dir := test_data_directory(t)

	os.MkdirAll(filepath.Join(tmp_dir, "users", "42"), 0755)
	user := &User{UID: "u42"}
	db := db_user(user, "user")

	has, err := db.exists(
		"select 1 from pragma_table_info('accounts') where name='last_delivered'",
	)
	if err != nil {
		t.Fatalf("pragma_table_info query failed: %v", err)
	}
	if !has {
		t.Error("accounts table should have last_delivered column")
	}

	// Clean up from the databases cache so subsequent tests don't reuse
	path := filepath.Join(tmp_dir, "users", "42", "user.db")
	databases_lock.Lock()
	delete(databases, path)
	databases_lock.Unlock()
	db.internal.Close()
	db.starlark.Close()
}
