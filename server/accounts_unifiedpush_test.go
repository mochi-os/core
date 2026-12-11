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
	"strings"
	"sync/atomic"
	"testing"

	webpush "github.com/SherClockHolmes/webpush-go"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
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

	ok, _, _ := account_deliver_unifiedpush(user, "42", data, "Title", "Body", "", "tag", "", "")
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

	ok, _, _ := account_deliver_unifiedpush(user, "42", data, "Title", "Body", "", "tag", "", "")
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

	if ok, _, _ := account_deliver_unifiedpush(user, "42", data, "T", "B", "", "tag", "", ""); ok {
		t.Error("delivery should fail when push service returns 410 Gone")
	}
}

// TestWebPushGoneRetires: a push service that says the subscription is gone
// (404 or 410), or refuses this server's key (403), retires the account, and
// so does a subscription stored without its keys or with keys no push can be
// encrypted to - for UnifiedPush and browsers alike, one sender behind both;
// the UnifiedPush copy had drifted and retried all of these for ever. A 413 is
// this push refused, its subscription kept. Any other failure is retried.
func TestWebPushGoneRetires(t *testing.T) {
	private_endpoints_allowed(t)
	setup_vapid(t)
	auth, p256dh := generate_subscription_keys(t)
	unifiedpush := func(data map[string]any) (bool, bool, bool) {
		return account_deliver_unifiedpush(&User{UID: "u1"}, "42", data, "T", "B", "", "tag", "", "")
	}
	browser := func(data map[string]any) (bool, bool, bool) {
		return account_deliver_browser(data, "T", "B", "", "tag", "")
	}
	for _, c := range []struct {
		status  int
		retire  bool
		refused bool
	}{
		{http.StatusNotFound, true, false},
		{http.StatusGone, true, false},
		{http.StatusForbidden, true, false},
		{http.StatusUnauthorized, false, false},
		{http.StatusInternalServerError, false, false},
		{http.StatusTooManyRequests, false, false},
		{http.StatusRequestEntityTooLarge, false, true},
		{http.StatusCreated, false, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(c.status)
		}))
		data := map[string]any{"endpoint": server.URL + "/push/abc", "auth": auth, "p256dh": p256dh}
		for name, deliver := range map[string]func(map[string]any) (bool, bool, bool){"UnifiedPush": unifiedpush, "browser push": browser} {
			ok, retire, refused := deliver(data)
			if ok != (c.status == http.StatusCreated) || retire != c.retire || refused != c.refused {
				t.Errorf("%s answered %d: success %v, retire %v, refused %v; want success %v, retire %v, refused %v", name, c.status, ok, retire, refused, c.status == http.StatusCreated, c.retire, c.refused)
			}
		}
		server.Close()
	}

	for name, deliver := range map[string]func(map[string]any) (bool, bool, bool){"UnifiedPush": unifiedpush, "browser push": browser} {
		for _, bad := range []struct{ auth, p256dh string }{
			{"not base64!", p256dh},
			{auth, "not base64!"},
			{auth, "BAECAwQ"},
		} {
			data := map[string]any{"endpoint": "https://push.example/abc", "auth": bad.auth, "p256dh": bad.p256dh}
			if ok, retire, _ := deliver(data); ok || !retire {
				t.Errorf("a %s subscription with keys %q, %q no push can be encrypted to: success %v, retire %v; want it retired", name, bad.auth, bad.p256dh, ok, retire)
			}
		}
		for _, missing := range []string{"auth", "p256dh"} {
			data := map[string]any{"endpoint": "https://push.example/abc", "auth": auth, "p256dh": p256dh}
			delete(data, missing)
			if ok, retire, _ := deliver(data); ok || !retire {
				t.Errorf("a %s subscription stored without its %s: success %v, retire %v; want it retired, as it can never deliver", name, missing, ok, retire)
			}
		}
	}
	data := map[string]any{"auth": auth, "p256dh": p256dh}
	if ok, retire, _ := browser(data); ok || !retire {
		t.Errorf("a browser subscription stored without its endpoint: success %v, retire %v; want it retired", ok, retire)
	}
}

// TestWebPushSignsWithAContact: every server signed its pushes with the
// unreachable mailto:webpush@localhost, which a push service may refuse - and
// a 403 retires the subscription. The contact is the administrator's address;
// with none, a subscription made on a domain the server serves is signed for
// https on that domain, its test push included, and the placeholder is left
// only to one tied to no domain served, no domain being the server's own.
func TestWebPushSignsWithAContact(t *testing.T) {
	create_domains_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('push.example', 1, 1, 1), ('unserved.example', 0, 1, 1)")
	saved := webpush_subject
	t.Cleanup(func() { webpush_subject = saved })
	// An address is given bare: the library writes the "mailto:" itself.
	webpush_subject = webpush_contact()
	if webpush_subject != "" {
		t.Errorf("with no administrator, the contact is %q", webpush_subject)
	}
	for host, want := range map[string]string{"push.example": "https://push.example", "Push.Example.": "https://push.example", "unserved.example": "webpush@localhost", "": "webpush@localhost"} {
		if got := webpush_signer(host); got != want {
			t.Errorf("THE POINT: with no administrator, a subscription made on %q is signed for %q, want %q", host, got, want)
		}
	}
	t.Setenv("MOCHI_EMAIL_ADMIN", "operator@mochi.example")
	if webpush_subject = webpush_contact(); webpush_signer("push.example") != "operator@mochi.example" {
		t.Errorf("THE POINT: with an administrator, the contact is %q, want their address", webpush_signer("push.example"))
	}
	t.Setenv("MOCHI_EMAIL_ADMIN", "not an address")
	if got := webpush_contact(); got != "" {
		t.Errorf("an administrator setting that is no address gave the contact %q", got)
	}

	// What a push service is sent: the VAPID token's subject claim.
	private_endpoints_allowed(t)
	setup_vapid(t)
	t.Setenv("MOCHI_EMAIL_ADMIN", "operator@mochi.example")
	webpush_subject = webpush_contact()
	auth, p256dh := generate_subscription_keys(t)
	var header string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()
	data := map[string]any{"endpoint": server.URL + "/push/abc", "auth": auth, "p256dh": p256dh}
	if ok, _, _ := account_deliver_browser(data, "T", "B", "", "tag", ""); !ok {
		t.Fatal("CONTROL: the push was not delivered")
	}
	token := strings.TrimPrefix(strings.SplitN(header, ",", 2)[0], "vapid t=")
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("no VAPID token in %q", header)
	}
	claims, _ := base64.RawURLEncoding.DecodeString(parts[1])
	if !strings.Contains(string(claims), `"sub":"mailto:operator@mochi.example"`) {
		t.Errorf("THE POINT: the push was signed with the claims %s, not the server's contact", claims)
	}

	// With no administrator, a subscription made on a domain served is
	// signed for that domain.
	webpush_subject = ""
	data["host"] = "push.example"
	if ok, _, _ := account_deliver_browser(data, "T", "B", "", "tag", ""); !ok {
		t.Fatal("CONTROL: the push was not delivered")
	}
	parts = strings.Split(strings.TrimPrefix(strings.SplitN(header, ",", 2)[0], "vapid t="), ".")
	if len(parts) != 3 {
		t.Fatalf("no VAPID token in %q", header)
	}
	claims, _ = base64.RawURLEncoding.DecodeString(parts[1])
	if !strings.Contains(string(claims), `"sub":"https://push.example"`) {
		t.Errorf("THE POINT: the push was signed with the claims %s, not the subscription's domain", claims)
	}

	// The test push a user sends from their settings is signed the same way.
	header = ""
	if result := account_test_webpush("browser", data, "en", "Phone"); !result.Success {
		t.Fatalf("CONTROL: the test push was not delivered: %s", result.Message)
	}
	parts = strings.Split(strings.TrimPrefix(strings.SplitN(header, ",", 2)[0], "vapid t="), ".")
	if len(parts) != 3 {
		t.Fatalf("no VAPID token in %q", header)
	}
	claims, _ = base64.RawURLEncoding.DecodeString(parts[1])
	if !strings.Contains(string(claims), `"sub":"https://push.example"`) {
		t.Errorf("THE POINT: the test push was signed with the claims %s, not the subscription's domain", claims)
	}
}

// TestWebPushSubscriptionKeepsItsDomain: a browser's subscription, and a
// UnifiedPush distributor's, keeps the domain it was made on where the server
// serves it, which its pushes are signed for; one made by no request, or on
// a host the server does not serve, keeps none.
func TestWebPushSubscriptionKeepsItsDomain(t *testing.T) {
	user := push_test_setup(t, "http://127.0.0.1:1")
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('push.example', 1, 1, 1)")
	permission_grant(user, "notifier", "accounts/write")
	auth, p256dh := generate_subscription_keys(t)
	add := func(kind string, host string, endpoint string) map[string]any {
		t.Helper()
		thread := &sl.Thread{Name: "test"}
		thread.SetLocal("user", user)
		thread.SetLocal("app", &App{id: "notifier"})
		if host != "" {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "https://"+host+"/notifications/-/subscribe", nil)
			thread.SetLocal("action", &Action{web: c})
		}
		added, err := api_account_add(thread, sl.NewBuiltin("mochi.account.add", api_account_add), sl.Tuple{sl.String(kind)}, []sl.Tuple{
			{sl.String("endpoint"), sl.String(endpoint)},
			{sl.String("auth"), sl.String(auth)},
			{sl.String("p256dh"), sl.String(p256dh)},
		})
		if err != nil {
			t.Fatalf("mochi.account.add(%s): %v", kind, err)
		}
		id, _ := sl_decode_map(added)["id"].(string)
		row, _ := db_user(user, "user").row("select data from accounts where id=?", id)
		var data map[string]any
		json_decode([]byte(row_string(row, "data")), &data)
		return data
	}
	for _, c := range []struct {
		kind, host, endpoint, want string
	}{
		{"browser", "push.example:443", "https://push.service.example/a", "push.example"},
		{"unifiedpush", "push.example", "https://distributor.example/b", "push.example"},
		{"browser", "unserved.example", "https://push.service.example/c", ""},
		{"browser", "", "https://push.service.example/d", ""},
	} {
		data := add(c.kind, c.host, c.endpoint)
		if host, _ := data["host"].(string); host != c.want {
			t.Errorf("THE POINT: a %s subscription made on %q keeps the domain %q, want %q", c.kind, c.host, host, c.want)
		}
	}
}

// TestWebPushRefusesAPayloadPastOneRecord: a payload larger than one record
// holds is refused by the library before anything is sent, every time; it is
// this push that can never go, not the subscription, so it is neither retried
// nor retired.
func TestWebPushRefusesAPayloadPastOneRecord(t *testing.T) {
	private_endpoints_allowed(t)
	setup_vapid(t)
	auth, p256dh := generate_subscription_keys(t)
	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()
	data := map[string]any{"endpoint": server.URL + "/push/abc", "auth": auth, "p256dh": p256dh}
	ok, retire, refused := account_deliver_browser(data, "T", strings.Repeat("<>", 2500), "", "tag", "")
	if ok || retire || !refused {
		t.Errorf("an oversized browser push: success %v, retire %v, refused %v; want it refused alone", ok, retire, refused)
	}
	if atomic.LoadInt32(&hits) != 0 {
		t.Error("an oversized push reached the push service")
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
	orig_pub, orig_priv, orig_subject := webpush_public, webpush_private, webpush_subject
	webpush_public, webpush_private, webpush_subject = pub, priv, webpush_contact()
	webpush_once.Do(func() {}) // mark consumed
	t.Cleanup(func() { webpush_public, webpush_private, webpush_subject = orig_pub, orig_priv, orig_subject })
}

// TestUnifiedPushDeliverEmptyEndpoint guards against silent success when an
// account row is missing its endpoint.
func TestUnifiedPushDeliverEmptyEndpoint(t *testing.T) {
	user := &User{UID: "u1"}
	data := map[string]any{} // no endpoint
	if ok, _, _ := account_deliver_unifiedpush(user, "42", data, "T", "B", "", "tag", "", ""); ok {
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

	if ok, _, _ := account_deliver_unifiedpush(user, "42", data, "T", "B", "", "tag", "", ""); !ok {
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
