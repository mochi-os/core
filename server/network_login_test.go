// Mochi server: Signing in with an account on another network - tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pquerna/otp/totp"
	sl "go.starlark.net/starlark"
	"golang.org/x/crypto/bcrypt"
)

// network_login_env is the linked-account environment with the tables a
// login touches: the identities that sign in and the record of logins.
func network_login_env(t *testing.T) *User {
	t.Helper()
	alice := create_linked_test_env(t)
	db_open("db/users.db").exec("create table if not exists oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	db_open("db/sessions.db").exec("create table if not exists logins (user text primary key, last integer not null)")
	db_open("db/sessions.db").exec("create table if not exists partial (id text primary key, user text not null, completed text not null default '', remaining text not null, expires integer not null)")
	db_open("db/sessions.db").exec("create table if not exists failures (user text primary key, count integer not null default 0, updated integer not null)")
	db_open("db/sessions.db").exec("create table if not exists lockouts (user text primary key, count integer not null default 0, trips integer not null default 0, expires integer not null default 0, updated integer not null)")
	db_open("db/sessions.db").exec("create table if not exists codes (code text not null, username text not null, expires integer not null, primary key (code, username))")
	setting_set("signup_enabled", "true")
	gin.SetMode(gin.TestMode)
	return alice
}

// network_login_begin_request posts to the begin endpoint as the login page
// does and returns the recorder.
func network_login_begin_request(provider string, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/oauth/"+provider+"/begin", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Params = gin.Params{{Key: "provider", Value: provider}}
	web_oauth_begin(c)
	return w
}

// TestNetworkLoginBeginIsAStrangers: the server a sign-in names is the
// visitor's choice, with no user signed in, so what the protocol asks of it
// is a stranger's request, on the budget for the requests strangers cause,
// never on the budget the server's own requests to the host draw on.
func TestNetworkLoginBeginIsAStrangers(t *testing.T) {
	network_login_env(t)
	fake := create_mastodon_fake(t)
	saved_host, saved_provoked := rate_limit_host, rate_limit_provoked
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	t.Cleanup(func() { rate_limit_host, rate_limit_provoked = saved_host, saved_provoked })
	// A registration is made with no account, under the host's key alone
	// (linked.request).
	address, _ := url.Parse(fake.server.URL)
	if !rate_limit_host.allow(strings.ToLower(address.Hostname()) + "|") {
		t.Fatal("CONTROL: the server's own budget for the host was spent before the test spent it")
	}
	if w := network_login_begin_request("mastodon", `{"server":"`+fake_host(fake.server)+`"}`); w.Code != http.StatusOK {
		t.Errorf("THE POINT: a sign-in begun with the server's own budget for the host spent = %d %s", w.Code, w.Body.String())
	}
	fake.lock.Lock()
	registrations := fake.registrations
	fake.lock.Unlock()
	if registrations != 1 {
		t.Errorf("CONTROL: the sign-in registered %d times at the server, want once", registrations)
	}
}

// network_login_callback drives the callback with the cookies the browser
// holds and returns the recorder.
func network_login_callback(provider string, query string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://example.com/_/auth/oauth/"+provider+"/callback?"+query, nil)
	for _, cookie := range cookies {
		c.Request.AddCookie(cookie)
	}
	c.Params = gin.Params{{Key: "provider", Value: provider}}
	web_oauth_callback(c)
	return w
}

// cookie_named finds a cookie a response set, or nil.
func cookie_named(w *httptest.ResponseRecorder, name string) *http.Cookie {
	for _, cookie := range w.Result().Cookies() {
		if cookie.Name == name {
			return cookie
		}
	}
	return nil
}

// TestNetworkLoginMastodon: the login page begins a sign-in with a Mastodon
// account by naming the server, the consent is the server's, and the callback
// is bound to the browser. An identity nobody holds yet waits on an email: the
// browser goes to the login page with a pending cookie, and the login that
// follows joins the identity to the user it proves, as a linked account and
// as a way to sign in. The same account then signs that user straight in.
// With sign-up closed a new identity is refused.
func TestNetworkLoginMastodon(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)

	// The methods list offers Mastodon; Bluesky only asked over HTTPS by a
	// domain the server serves, which publishes its client document.
	offered := func(address string) map[string]bool {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", address, nil)
		web_auth_methods(c)
		var methods struct {
			OAuth map[string]bool `json:"oauth"`
		}
		json.Unmarshal(w.Body.Bytes(), &methods)
		return methods.OAuth
	}
	if methods := offered("http://example.com/_/auth/methods"); !methods["mastodon"] || methods["bluesky"] {
		t.Errorf("THE POINT: the methods asked over plain HTTP = %v, want Mastodon and not Bluesky", methods)
	}
	if methods := offered("https://example.com/_/auth/methods"); !methods["mastodon"] || !methods["bluesky"] {
		t.Errorf("THE POINT: the methods asked over HTTPS by a served domain = %v, want both", methods)
	}

	join := false
	begin := func() (string, *http.Cookie) {
		w := network_login_begin_request("mastodon", `{"server":"`+host+`","target":"/feeds/","join":`+strconv.FormatBool(join)+`}`)
		if w.Code != http.StatusOK {
			t.Fatalf("begin: %d %s", w.Code, w.Body.String())
		}
		var answer struct {
			URL string `json:"url"`
		}
		json.Unmarshal(w.Body.Bytes(), &answer)
		consent, err := url.Parse(answer.URL)
		if err != nil || consent.Host != host || consent.Path != "/oauth/authorize" {
			t.Fatalf("consent = %q", answer.URL)
		}
		q := consent.Query()
		if q.Get("client_id") != fake.client || q.Get("state") == "" || q.Get("code_challenge_method") != "S256" {
			t.Fatalf("consent query = %v", q)
		}
		fake.lock.Lock()
		fake.challenge = q.Get("code_challenge")
		fake.lock.Unlock()
		binding := cookie_named(w, oauth_binding_cookie)
		if binding == nil {
			t.Fatal("begin set no binding cookie")
		}
		return q.Get("state"), binding
	}

	// A callback in a browser without the binding is refused.
	state, _ := begin()
	if r := network_login_callback("mastodon", "state="+state+"&code=code-1"); !strings.Contains(r.Header().Get("Location"), "oauth_error=state_invalid") {
		t.Errorf("callback without the binding: %q", r.Header().Get("Location"))
	}

	// A new identity waits on an email address.
	state, binding := begin()
	r := network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/login/?network=mastodon" {
		t.Fatalf("callback for a new identity: %d %q", r.Code, r.Header().Get("Location"))
	}
	pending := cookie_named(r, network_login_cookie)
	if pending == nil || pending.Value == "" {
		t.Fatal("no pending cookie")
	}
	if has, _ := db_open("db/users.db").exists("select 1 from oauth where provider='mastodon'"); has {
		t.Error("an identity was recorded before any login")
	}
	if len(accounts_network(alice, "mastodon")) != 0 {
		t.Error("an account was linked before any login")
	}

	// With sign-up closed the identity still waits, for an existing user's
	// login to join it; only making a new user is refused, by sign-up.
	setting_set("signup_enabled", "false")
	state, binding = begin()
	r = network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/login/?network=mastodon" || cookie_named(r, network_login_cookie) == nil {
		t.Fatalf("THE POINT: callback with sign-up closed: %d %q", r.Code, r.Header().Get("Location"))
	}
	pending = cookie_named(r, network_login_cookie)
	setting_set("signup_enabled", "true")

	// A login that does not ask to join it leaves the identity alone and
	// clears the cookie.
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(pending)
	auth_establish_session(c, alice)
	if has, _ := db_open("db/users.db").exists("select 1 from oauth where provider='mastodon'"); has {
		t.Fatal("THE POINT: a login that did not ask joined the browser's pending identity")
	}
	if cleared := cookie_named(w, network_login_cookie); cleared == nil || cleared.Value != "" {
		t.Error("the pending cookie was not cleared by a login that did not ask")
	}

	// The login that follows, asking, joins the identity to the user it proves.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(pending)
	c.Set("network_login_join", true)
	auth_establish_session(c, alice)
	row, _ := db_open("db/users.db").row("select user, subject, email, verified from oauth where provider='mastodon'")
	if row == nil || row_string(row, "user") != alice.UID || row_string(row, "subject") != fake.server.URL+"/@alice" || row_string(row, "email") != alice.Username || row_int(row, "verified") != 1 {
		t.Fatalf("identity after the login = %v", row)
	}
	linked := accounts_network(alice, "mastodon")
	if len(linked) != 1 || account_data(linked[0])["token"] != "mtok" || linked[0]["identifier"] != "@alice@"+host {
		t.Fatalf("linked account after the login = %v", linked)
	}
	if cleared := cookie_named(w, network_login_cookie); cleared == nil || cleared.Value != "" {
		t.Error("the pending cookie was not cleared")
	}
	if left, _ := db_open("db/sessions.db").exists("select 1 from ceremonies where type='network_login' and user='' and id=?", pending.Value); left {
		t.Error("the pending identity was not spent")
	}
	// Presenting the spent cookie again changes nothing.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(pending)
	c.Set("network_login_join", true)
	auth_establish_session(c, alice)
	if n, _ := db_open("db/users.db").row("select count(*) as n from oauth"); row_int(n, "n") != 1 {
		t.Errorf("identities after a replayed cookie = %v", n)
	}

	// The account now signs alice in. Her required factors still apply as
	// MFA: with email required the browser goes on to the codes page.
	state, binding = begin()
	r = network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/login/codes?redirect=%2Ffeeds%2F" {
		t.Fatalf("callback for a known identity with email required: %d %q", r.Code, r.Header().Get("Location"))
	}
	// With no other factor required she is signed straight in, to the target.
	db_open("db/users.db").exec("update users set methods='oauth' where uid=?", alice.UID)
	state, binding = begin()
	r = network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/feeds/" {
		t.Fatalf("callback for a known identity: %d %q", r.Code, r.Header().Get("Location"))
	}
	if session := cookie_named(r, "session"); session == nil || session.Value == "" {
		t.Error("the sign-in set no session")
	}
	if len(accounts_network(alice, "mastodon")) != 1 {
		t.Error("the sign-in made a second linked account")
	}

	// A provider's sign-in joins the browser's pending identity only when
	// the page began it asking to, carried through the round trip.
	waiting := func(subject string) *http.Cookie {
		id := network_login_keep(map[string]any{"kind": "bluesky", "subject": subject, "profile": linked_profile{ID: subject, Address: "trip.example", Name: "Trip"}, "data": map[string]any{"token": "t"}})
		return &http.Cookie{Name: network_login_cookie, Value: id}
	}
	held := func(subject string) bool {
		has, _ := db_open("db/users.db").exists("select 1 from oauth where provider='bluesky' and subject=? and user=?", subject, alice.UID)
		return has
	}
	state, binding = begin()
	network_login_callback("mastodon", "state="+state+"&code=code-1", binding, waiting("did:plc:unasked"))
	if held("did:plc:unasked") {
		t.Error("THE POINT: a provider's sign-in the page did not ask to join joined the browser's pending identity")
	}
	join = true
	state, binding = begin()
	network_login_callback("mastodon", "state="+state+"&code=code-1", binding, waiting("did:plc:asked"))
	if !held("did:plc:asked") {
		t.Error("THE POINT: a provider's sign-in the page asked to join did not join the browser's pending identity")
	}
	join = false
	fake.lock.Lock()
	registrations := fake.registrations
	fake.lock.Unlock()
	if registrations != 1 {
		t.Errorf("%d registrations on the server, want 1", registrations)
	}

	// A link is not begun here.
	if w := network_login_begin_request("mastodon", `{"server":"`+host+`","link":true}`); w.Code != http.StatusNotFound {
		t.Errorf("begin as a link: %d", w.Code)
	}
}

// TestNetworkLoginRefusesAHostTheServerDoesNotServe: a Mastodon server
// registers whatever redirect it is handed, so a sign-in begun anonymously
// with a forged Host would send the code of whoever approved its consent to
// the host named, and replace the server's registration that sign-ins under
// way complete with. On a host the server does not serve the methods list
// offers no Mastodon sign-in, and the begin is refused with nothing
// registered, no ceremony stored and the registration left as it was; a link
// and a step-up begun from such a host are refused too, and no ceremony with
// no callback is stored.
func TestNetworkLoginRefusesAHostTheServerDoesNotServe(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	clients := func() []map[string]any {
		rows, _ := db_open("db/networks.db").rows("select id, redirect from clients where host=? and network='mastodon'", host)
		return rows
	}
	ceremonies := func() int {
		rows, _ := db_open("db/sessions.db").rows("select 1 from ceremonies where type='oauth'")
		return len(rows)
	}
	registrations := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.registrations
	}

	// A sign-in under way on a domain the server serves.
	if w := network_login_begin_request("mastodon", `{"server":"`+host+`"}`); w.Code != http.StatusOK {
		t.Fatalf("begin on a served domain: %d %s", w.Code, w.Body.String())
	}
	before := clients()
	if len(before) != 1 || row_string(before[0], "redirect") != "http://example.com/_/auth/oauth/mastodon/callback" {
		t.Fatalf("registration = %v", before)
	}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://evil.example/_/auth/oauth/mastodon/begin", strings.NewReader(`{"server":"`+host+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Params = gin.Params{{Key: "provider", Value: "mastodon"}}
	web_oauth_begin(c)
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "unknown_provider") {
		t.Errorf("THE POINT: a sign-in begun with a forged Host: %d %s, want 404 unknown_provider", w.Code, w.Body.String())
	}
	if n := registrations(); n != 1 {
		t.Errorf("THE POINT: %d registrations after a begin with a forged Host, want the 1 before it", n)
	}
	if after := clients(); len(after) != 1 || row_string(after[0], "id") != row_string(before[0], "id") || row_string(after[0], "redirect") != row_string(before[0], "redirect") {
		t.Errorf("THE POINT: the registration after a begin with a forged Host = %v, want %v", after, before)
	}
	if n := ceremonies(); n != 1 {
		t.Errorf("%d ceremonies after a begin with a forged Host, want the 1 before it", n)
	}

	offered := func(address string) bool {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", address, nil)
		web_auth_methods(c)
		var methods struct {
			OAuth map[string]bool `json:"oauth"`
		}
		json.Unmarshal(w.Body.Bytes(), &methods)
		return methods.OAuth["mastodon"]
	}
	if offered("http://evil.example/_/auth/methods") {
		t.Error("THE POINT: the methods list offers a Mastodon sign-in on a host the server does not serve")
	}
	if !offered("http://example.com/_/auth/methods") {
		t.Error("the methods list offers no Mastodon sign-in on a served domain")
	}

	fn := sl.NewBuiltin("test", nil)
	if _, err := api_account_link(linked_thread_at(alice, "https://evil.example/settings/-/networks/link"), fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")); !refused(err, "errors.unknown_provider", "") {
		t.Errorf("THE POINT: a link begun from a host the server does not serve: %v, want unknown_provider", err)
	}
	if n := registrations(); n != 1 {
		t.Errorf("THE POINT: %d registrations after a link from a host the server does not serve, want 1", n)
	}

	// A step-up through a linked Mastodon sign-in, asked from such a host.
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', ?, ?, 1, 'Alice', ?)", alice.UID, fake.server.URL+"/@alice", alice.Username, now())
	evil := func() *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "http://evil.example/settings/-/user/account/oauth/verify/begin", nil)
		return c
	}
	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", alice)
	thread.SetLocal("session", session_hash(login_create(alice.UID, "", "", "")))
	thread.SetLocal("action", &Action{web: evil()})
	verify := sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin)
	if _, err := api_user_oauth_verify_begin(thread, verify, sl.Tuple{sl.String("mastodon"), sl.String(oauth_challenge(random_alphanumeric(64)))}, nil); !refused(err, "errors.unknown_provider", "") {
		t.Errorf("THE POINT: a step-up begun from a host the server does not serve: %v, want unknown_provider", err)
	}
	if n := registrations(); n != 1 {
		t.Errorf("THE POINT: %d registrations after a step-up from a host the server does not serve, want 1", n)
	}

	// Every builtin refuses a network provider on such a host before it
	// stores a ceremony, so the last guard, on storing one with no callback,
	// is asked directly.
	state, st := oauth_ceremony_prepare(evil(), "mastodon", alice.UID, "/settings/networks", "account", "", "", "")
	if st.Redirect != "" {
		t.Fatalf("a Mastodon ceremony prepared on a host the server does not serve returns to %q", st.Redirect)
	}
	st.Consent = "http://" + host + "/oauth/authorize"
	if _, _, err := oauth_ceremony_begin(evil(), oauth_providers()["mastodon"], "mastodon", alice.UID, state, st); !refused(err, "errors.unknown_provider", "") {
		t.Errorf("THE POINT: a ceremony with no callback began: %v, want unknown_provider", err)
	}
	if n := ceremonies(); n != 1 {
		t.Errorf("THE POINT: %d ceremonies after the refusals on a host the server does not serve, want the 1 before them", n)
	}
}

// TestNetworkLinkIsNoSignIn: a Mastodon or Bluesky account linked in Settings
// lets Mochi act on it and is no way to sign in: the link's consent is not the
// user's consent for the remote account, its server's operator or whoever
// later takes it over to act on Mochi (review #539). The first sign-in with a
// linked account is therefore a new identity, waiting on an email address, and
// the login that proves the user joins it then, renewing the one linked
// account. An identity another user signs in with stays theirs.
func TestNetworkLinkIsNoSignIn(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	subject := fake.server.URL + "/@alice"
	users := db_open("db/users.db")

	linked_store(alice, "mastodon", &linked_profile{ID: subject, Address: "@alice@" + host, Name: "Alice", Server: host}, map[string]any{"token": "mtok"})
	if held, _ := users.exists("select 1 from oauth where provider='mastodon'"); held {
		t.Fatal("THE POINT: a Mastodon link made a way to sign in")
	}
	linked_store(alice, "bluesky", &linked_profile{ID: "did:plc:alice", Address: "alice.bsky.social", Name: "Alice"}, map[string]any{"token": "btok"})
	if held, _ := users.exists("select 1 from oauth where provider='bluesky'"); held {
		t.Error("THE POINT: a Bluesky link made a way to sign in")
	}
	linked_store(alice, "lemmy", &linked_profile{ID: "https://lemmy.example/u/alice", Address: "@alice@lemmy.example", Name: "Alice"}, map[string]any{"token": "ltok"})
	if held, _ := users.exists("select 1 from oauth where provider='lemmy'"); held {
		t.Error("a linked Lemmy account became a way to sign in")
	}

	begin := func() (string, *http.Cookie) {
		t.Helper()
		w := network_login_begin_request("mastodon", `{"server":"`+host+`","target":"/feeds/"}`)
		if w.Code != http.StatusOK {
			t.Fatalf("begin: %d %s", w.Code, w.Body.String())
		}
		var answer struct {
			URL string `json:"url"`
		}
		json.Unmarshal(w.Body.Bytes(), &answer)
		consent, err := url.Parse(answer.URL)
		if err != nil {
			t.Fatalf("consent = %q", answer.URL)
		}
		fake.lock.Lock()
		fake.challenge = consent.Query().Get("code_challenge")
		fake.lock.Unlock()
		return consent.Query().Get("state"), cookie_named(w, oauth_binding_cookie)
	}

	// The first sign-in with the linked account waits on an email address.
	state, binding := begin()
	r := network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/login/?network=mastodon" {
		t.Fatalf("THE POINT: the first sign-in after the link: %d %q", r.Code, r.Header().Get("Location"))
	}
	pending := cookie_named(r, network_login_cookie)
	if pending == nil || pending.Value == "" {
		t.Fatal("no pending cookie")
	}

	// The login that proves alice joins the identity, to the account
	// already linked rather than a second one.
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(pending)
	c.Set("network_login_join", true)
	auth_establish_session(c, alice)
	row, _ := users.row("select user, email, verified from oauth where provider='mastodon' and subject=?", subject)
	if row == nil || row_string(row, "user") != alice.UID || row_string(row, "email") != alice.Username || row_int(row, "verified") != 1 {
		t.Fatalf("identity after the login = %v", row)
	}
	if linked := accounts_network(alice, "mastodon"); len(linked) != 1 {
		t.Errorf("linked Mastodon accounts after the login = %d", len(linked))
	}

	// From then on the account signs her in.
	users.exec("update users set methods='oauth' where uid=?", alice.UID)
	state, binding = begin()
	r = network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/feeds/" {
		t.Fatalf("a sign-in once joined: %d %q", r.Code, r.Header().Get("Location"))
	}

	// An identity another user signs in with stays theirs.
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('someone', 'mastodon', 'https://elsewhere.example/@bob', 'bob@example.com', 1, 'Bob', 1)")
	linked_store(alice, "mastodon", &linked_profile{ID: "https://elsewhere.example/@bob", Address: "@bob@elsewhere.example", Name: "Bob"}, map[string]any{"token": "mtok"})
	if row, _ := users.row("select user from oauth where provider='mastodon' and subject='https://elsewhere.example/@bob'"); row_string(row, "user") != "someone" {
		t.Errorf("another user's identity moved: %v", row)
	}
}

// TestNetworkLoginForeignAccount: a server that names an account on another
// server as the one signing in is refused, as the address is the identity a
// sign-in is known by: it would otherwise sign in as whoever holds that
// account's sign-in here. A link through such a server is refused too, and
// makes no way to sign in.
func TestNetworkLoginForeignAccount(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	users := db_open("db/users.db")
	users.exec("update users set methods='oauth' where uid=?", alice.UID)
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', 'https://mastodon.example/@alice', ?, 1, 'Alice', 1)", alice.UID, alice.Username)
	fake.lock.Lock()
	fake.address = "https://mastodon.example/@alice"
	fake.lock.Unlock()

	w := network_login_begin_request("mastodon", `{"server":"`+host+`","target":"/feeds/"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("begin: %d %s", w.Code, w.Body.String())
	}
	var answer struct {
		URL string `json:"url"`
	}
	json.Unmarshal(w.Body.Bytes(), &answer)
	consent, err := url.Parse(answer.URL)
	if err != nil {
		t.Fatalf("consent = %q", answer.URL)
	}
	fake.lock.Lock()
	fake.challenge = consent.Query().Get("code_challenge")
	fake.lock.Unlock()
	r := network_login_callback("mastodon", "state="+consent.Query().Get("state")+"&code=code-1", cookie_named(w, oauth_binding_cookie))
	if !strings.Contains(r.Header().Get("Location"), "oauth_error=provider_error") {
		t.Errorf("THE POINT: a server naming another server's account signed in: %d %q", r.Code, r.Header().Get("Location"))
	}
	if session := cookie_named(r, "session"); session != nil && session.Value != "" {
		t.Error("THE POINT: the sign-in set a session")
	}
	if len(accounts_network(alice, "mastodon")) != 0 {
		t.Error("the sign-in linked the server's account")
	}

	// A link through the server is refused as well.
	if _, err := mastodon_profile(context.Background(), &linked{user: alice, kind: "mastodon", data: map[string]any{"server": host, "token": "mtok"}}); err == nil {
		t.Error("THE POINT: a link read another server's account as the server's own")
	}
	if n, _ := users.row("select count(*) as n from oauth"); row_int(n, "n") != 1 {
		t.Errorf("identities after the refusals = %v, want 1", n)
	}
}

// TestNetworkLoginRace: two users proving logins for one identity at once,
// each with a pending sign-in of it, leave it one user's way to sign in and
// that user's linked account alone; the other is joined to nothing, and an
// identity another user already holds joins nobody.
func TestNetworkLoginRace(t *testing.T) {
	alice := network_login_env(t)
	root := user_by_uid("u-root")
	pending := func(subject string) string {
		id := random_alphanumeric(32)
		data := map[string]any{"kind": "bluesky", "subject": subject, "profile": linked_profile{ID: subject, Address: "racer.example", Name: "Racer", Server: "pds.example"}, "data": map[string]any{"token": "t"}}
		db_open("db/sessions.db").exec("insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'network_login', '', ?, ?, ?)", id, []byte(id), json_encode(data), now()+network_login_lifetime)
		return id
	}
	apply := func(user *User, id string) (failure any) {
		defer func() { failure = recover() }()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/login", nil)
		c.Request.AddCookie(&http.Cookie{Name: network_login_cookie, Value: id})
		c.Set("network_login_join", true)
		network_login_apply(c, user)
		return nil
	}
	linked := func(user *User, subject string) bool {
		for _, row := range accounts_network(user, "bluesky") {
			if data, _ := row["data"].(map[string]any); data["id"] == subject {
				return true
			}
		}
		return false
	}
	users := db_open("db/users.db")
	for round := range 20 {
		subject := fmt.Sprintf("did:plc:race%d", round)
		ids := []string{pending(subject), pending(subject)}
		var group sync.WaitGroup
		failures := make([]any, 2)
		start := make(chan struct{})
		for i, user := range []*User{alice, root} {
			group.Go(func() {
				<-start
				failures[i] = apply(user, ids[i])
			})
		}
		close(start)
		group.Wait()
		if failures[0] != nil || failures[1] != nil {
			t.Fatalf("THE POINT: round %d: a racing login failed: %v", round, failures)
		}
		holder, _ := users.row("select user from oauth where provider='bluesky' and subject=?", subject)
		if holder == nil {
			t.Fatalf("round %d: neither login made the identity a way to sign in", round)
		}
		a, b := linked(alice, subject), linked(root, subject)
		if a == b || (a && row_string(holder, "user") != alice.UID) || (b && row_string(holder, "user") != root.UID) {
			t.Fatalf("THE POINT: round %d: alice linked %v, root linked %v, the sign-in is %s's", round, a, b, row_string(holder, "user"))
		}
	}

	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-root', 'bluesky', 'did:plc:roots', 'root@example.com', 1, 'Root', 1)")
	if failure := apply(alice, pending("did:plc:roots")); failure != nil {
		t.Fatal(failure)
	}
	if linked(alice, "did:plc:roots") {
		t.Error("an identity root signs in with was linked to alice")
	}
}

// TestLinkedStoreOnce: two links of one account for one user at once, as two
// logins applying the same identity are, make one row.
func TestLinkedStoreOnce(t *testing.T) {
	alice := network_login_env(t)
	for round := range 20 {
		subject := fmt.Sprintf("did:plc:twice%d", round)
		var group sync.WaitGroup
		start := make(chan struct{})
		for range 2 {
			group.Go(func() {
				<-start
				linked_store(alice, "bluesky", &linked_profile{ID: subject, Address: "twice.example", Name: "Twice", Server: "pds.example"}, map[string]any{"token": "t"})
			})
		}
		close(start)
		group.Wait()
		rows := 0
		for _, row := range accounts_network(alice, "bluesky") {
			if data, _ := row["data"].(map[string]any); data["id"] == subject {
				rows++
			}
		}
		if rows != 1 {
			t.Fatalf("THE POINT: round %d: two links of one account at once made %d rows", round, rows)
		}
	}
}

// TestSchema24SignsInLinkedAccounts: an install at schema 23 has its linked
// Mastodon and Bluesky accounts made ways to sign in, once, by db_upgrade_24. A
// hosted account, an account on another network and an identity another user
// signs in with are left alone, as is a Mastodon account whose address is not
// on the server it was linked at, and a user with no user.db gains none.
func TestSchema24SignsInLinkedAccounts(t *testing.T) {
	directory := test_bare_directory(t)
	settings := db_open("db/settings.db")
	settings.exec("create table settings ( name text not null primary key, value text not null )")
	settings.exec("insert into settings ( name, value ) values ( 'schema', '23' )")
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null)")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	users.exec("insert into users (uid, username) values ('u1', 'alice@example.com'), ('u2', 'bob@example.com'), ('u3', 'carol@example.com')")
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u2', 'mastodon', 'https://example.social/@bob', 'bob@example.com', 1, 'Bob', 1)")
	if err := os.MkdirAll(filepath.Join(directory, "users", "u1"), 0755); err != nil {
		t.Fatal(err)
	}
	accounts := db_open("users/u1/user.db")
	accounts.exec("create table accounts (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null)")
	for _, account := range [][]string{
		{"a1", "mastodon", "Alice", `{"id":"https://example.social/@alice","name":"Alice","server":"example.social"}`},
		{"a2", "bluesky", "Alice", `{"id":"did:plc:alice","name":""}`},
		{"a3", "bluesky", "Hosted", `{"id":"did:plc:hosted","hosted":true}`},
		{"a4", "lemmy", "Alice", `{"id":"https://lemmy.example/u/alice"}`},
		{"a5", "mastodon", "Bob", `{"id":"https://example.social/@bob","server":"example.social"}`},
		{"a7", "mastodon", "Carol", `{"id":"https://example.social/@carol","server":"evil.example"}`},
		{"a6", "mastodon", "Empty", `{}`},
	} {
		accounts.exec("insert into accounts (id, type, label, data, created) values (?, ?, ?, ?, 1)", account[0], account[1], account[2], account[3])
	}
	// No handle holds it when the walk reaches it, which the walk must close.
	db_purge_prefix(filepath.Join("users", "u1"))

	db_upgrade()

	if schema := atoi(setting_get("schema", ""), 0); schema != schema_version {
		t.Fatalf("schema after the upgrade is %d, want %d", schema, schema_version)
	}
	row, _ := users.row("select user, email, verified, name from oauth where provider='mastodon' and subject='https://example.social/@alice'")
	if row == nil || row_string(row, "user") != "u1" || row_string(row, "email") != "alice@example.com" || row_int(row, "verified") != 1 || row_string(row, "name") != "Alice" {
		t.Errorf("THE POINT: the linked Mastodon account is no way to sign in: %v", row)
	}
	if row, _ := users.row("select user, name from oauth where provider='bluesky' and subject='did:plc:alice'"); row == nil || row_string(row, "user") != "u1" || row_string(row, "name") != "Alice" {
		t.Errorf("THE POINT: the linked Bluesky account is no way to sign in, named by its label: %v", row)
	}
	if held, _ := users.exists("select 1 from oauth where subject='did:plc:hosted'"); held {
		t.Error("a hosted account became a way to sign in")
	}
	if held, _ := users.exists("select 1 from oauth where provider='lemmy'"); held {
		t.Error("a Lemmy account became a way to sign in")
	}
	if held, _ := users.exists("select 1 from oauth where subject='https://example.social/@carol'"); held {
		t.Error("THE POINT: a Mastodon account naming another server's address became a way to sign in")
	}
	if row, _ := users.row("select user from oauth where subject='https://example.social/@bob'"); row_string(row, "user") != "u2" {
		t.Errorf("THE POINT: another user's identity moved: %v", row)
	}
	if n, _ := users.row("select count(*) as n from oauth"); row_int(n, "n") != 3 {
		t.Errorf("identities after the upgrade = %v, want 3", n)
	}
	if file_exists(filepath.Join(directory, "users", "u3", "user.db")) {
		t.Error("the upgrade made a user.db for a user who had none")
	}
	if db_cached(filepath.Join(directory, "users", "u1", "user.db")) {
		t.Error("the upgrade left a user.db it opened itself open")
	}
}

// TestTokenListByKind: the Sessions page lists a user's sign-ins and minted
// passwords from every app under the sessions permission, each with its
// client and account named, and revokes one under the same permission.
func TestTokenListByKind(t *testing.T) {
	alice := create_linked_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists accesses (hash text primary key, user text not null, used integer not null)")
	db_open("db/users.db").exec("create table if not exists tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	db_open("db/networks.db").exec("insert into applications (id, secret, name, website, redirects, scopes, network, created) values ('cl-1', '', 'Ivory', 'https://ivory.example', '[]', 'read write', 'fediverse', 1)")
	users := db_open("db/users.db")
	users.exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device) values ('h-signin', ?, '', 'Ivory', '[\"read\",\"write\"]', '', '', 10, 0, 'signin', 'cl-1', 'f1', 'fediverse', '', '', 'phone')", alice.UID)
	users.exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind, account, network) values ('h-password', ?, 'settings', 'Laptop', '[]', '', '', 20, 0, 'password', 'f1', 'fediverse')", alice.UID)
	users.exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires) values ('h-plain', ?, 'app1', 'DAV', '[\"dav\"]', '', '', 30, 0)", alice.UID)

	app := create_external_app("app1")
	thread := create_test_thread(alice, app)
	list := sl.NewBuiltin("mochi.token.list", api_token_list)
	remove := sl.NewBuiltin("mochi.token.delete", api_token_delete)
	listed := func(kwargs []sl.Tuple) []any {
		value, err := api_token_list(thread, list, nil, kwargs)
		if err != nil {
			t.Fatal(err)
		}
		return sl_decode(value).([]any)
	}
	if _, err := api_token_list(thread, list, nil, linked_kwargs("kind", "signin")); err == nil {
		t.Error("the sign-ins were listed without user/sessions/read")
	}
	permission_grant(alice, app.id, "user/sessions/read")
	signins := listed(linked_kwargs("kind", "signin"))
	if len(signins) != 1 {
		t.Fatalf("sign-ins = %v", signins)
	}
	signin := signins[0].(map[string]any)
	client, _ := signin["client"].(map[string]any)
	if signin["hash"] != "h-signin" || client["name"] != "Ivory" || client["website"] != "https://ivory.example" || signin["address"] != "@alice@example.com" || signin["device"] != "phone" {
		t.Errorf("sign-in = %v", signin)
	}
	passwords := listed(linked_kwargs("kind", "password"))
	if len(passwords) != 1 || passwords[0].(map[string]any)["name"] != "Laptop" {
		t.Errorf("passwords = %v", passwords)
	}
	if _, err := api_token_list(thread, list, nil, linked_kwargs("kind", "dav")); err == nil {
		t.Error("an unknown kind was accepted")
	}
	// The app's own list is unchanged by the kinds.
	if own := listed(nil); len(own) != 1 || own[0].(map[string]any)["hash"] != "h-plain" {
		t.Errorf("own tokens = %v", own)
	}

	// Revoking a sign-in takes user/sessions/write; a plain token of another
	// app is still refused.
	if _, err := api_token_delete(thread, remove, sl.Tuple{sl.String("h-signin")}, nil); err == nil {
		t.Error("a sign-in was revoked without user/sessions/write")
	}
	permission_grant(alice, app.id, "user/sessions/write")
	if _, err := api_token_delete(thread, remove, sl.Tuple{sl.String("h-signin")}, nil); err != nil {
		t.Errorf("revoking a sign-in: %v", err)
	}
	if has, _ := users.exists("select 1 from tokens where hash='h-signin'"); has {
		t.Error("the sign-in was not revoked")
	}
	if _, err := api_token_delete(thread, remove, sl.Tuple{sl.String("h-password")}, nil); err != nil {
		t.Errorf("revoking a password: %v", err)
	}
	users.exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires) values ('h-other', ?, 'other', 'Other', '[]', '', '', 40, 0)", alice.UID)

	// #992: every app's tokens are listed with their app under the sessions
	// permission, and revoked under the one that revokes sessions; an app
	// with neither reaches no other app's token.
	every := []sl.Tuple{{sl.String("all"), sl.True}}
	all := listed(every)
	hashes := map[string]string{}
	for _, row := range all {
		token := row.(map[string]any)
		application, _ := token["app"].(map[string]any)
		hashes[token["hash"].(string)], _ = application["id"].(string)
	}
	if len(all) != 2 || hashes["h-plain"] != "app1" || hashes["h-other"] != "other" {
		t.Errorf("THE POINT: every app's tokens = %v, want h-plain of app1 and h-other of other, and no sign-in or password", all)
	}
	stranger := create_test_thread(alice, create_external_app("app2"))
	if _, err := api_token_list(stranger, list, nil, every); err == nil {
		t.Error("THE POINT: every app's tokens were listed without user/sessions/read")
	}
	if _, err := api_token_delete(stranger, remove, sl.Tuple{sl.String("h-other")}, nil); err == nil {
		t.Error("THE POINT: another app's plain token was revoked without user/sessions/write")
	}
	if _, err := api_token_delete(thread, remove, sl.Tuple{sl.String("h-other")}, nil); err != nil {
		t.Errorf("THE POINT: the Sessions page could not revoke another app's token it lists: %v", err)
	}
	if has, _ := users.exists("select 1 from tokens where hash='h-other'"); has {
		t.Error("THE POINT: another app's token was not revoked")
	}
}

// TestNetworkLinkAsksNoStepUp: a Mastodon link, like every other network's,
// asks for no step-up proof, as a link alone is no way to sign in
// (TestNetworkLinkIsNoSignIn): it goes straight to the account's server.
// Bluesky's app-password link is pinned the same way in TestBlueskyPassword.
func TestNetworkLinkAsksNoStepUp(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("mochi.account.link", api_account_link)
	begun := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("mastodon")}, linked_kwargs("server", host, "target", "/settings/networks")))
	if url, _ := begun["url"].(string); url == "" {
		t.Errorf("THE POINT: a Mastodon link without a step-up did not begin: %v", begun)
	}
	fake.lock.Lock()
	registrations := fake.registrations
	fake.lock.Unlock()
	if registrations != 1 {
		t.Errorf("THE POINT: a Mastodon link without a step-up registered %d times with the account's server", registrations)
	}
}

// TestNetworkStepUpMastodon: a Mastodon account linked as a way to sign in
// confirms its user's identity. verify.begin sends the browser to the consent
// on the account's own server, and the callback, bound to the user who began
// it, stores a proof only for an account that user linked: a refused consent
// or another account on the server stores none.
func TestNetworkStepUpMastodon(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	sessions.exec("create table if not exists verifications (oauth integer not null, user text not null, last integer not null, primary key (oauth, user))")
	sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	// The browser whose session begins every step-up here, and another live
	// session of the same user.
	browser := &http.Cookie{Name: "session", Value: login_create(alice.UID, "", "", "")}
	stranger := &http.Cookie{Name: "session", Value: login_create(alice.UID, "", "", "")}
	began := session_hash(browser.Value)

	begin := func(challenge string) (string, error) {
		thread := &sl.Thread{}
		thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
		thread.SetLocal("user", alice)
		thread.SetLocal("session", began)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/settings/-/user/account/oauth/verify/begin", nil)
		thread.SetLocal("action", &Action{web: c})
		fn := sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin)
		v, err := api_user_oauth_verify_begin(thread, fn, sl.Tuple{sl.String("mastodon"), sl.String(challenge)}, nil)
		if err != nil {
			return "", err
		}
		answer, _, _ := v.(*sl.Dict).Get(sl.String("url"))
		consent, err := url.Parse(string(answer.(sl.String)))
		if err != nil || consent.Host != host || consent.Path != "/oauth/authorize" {
			t.Fatalf("consent = %v", answer)
		}
		q := consent.Query()
		fake.lock.Lock()
		fake.challenge = q.Get("code_challenge")
		fake.lock.Unlock()
		return q.Get("state"), nil
	}
	proved := func(challenge string) bool {
		found, _ := sessions.exists("select 1 from ceremonies where challenge=? and type='reauthentication_oauth' and user=?", []byte(challenge), alice.UID)
		return found
	}
	exchanged := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.exchanges
	}
	address := func(name string) {
		fake.lock.Lock()
		fake.address = fake.server.URL + "/@" + name
		fake.lock.Unlock()
	}
	revoked := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.revokes
	}
	challenge := func() string { return oauth_challenge(random_alphanumeric(64)) }

	// An account the user never linked begins nothing.
	if _, err := begin(challenge()); err == nil {
		t.Error("a step-up through an unlinked Mastodon account began")
	}
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', ?, ?, 1, 'Alice', ?)", alice.UID, fake.server.URL+"/@alice", alice.Username, now())
	// Another domain's registration on the server, read before the one the
	// step-up makes (its redirect sorts first): the token is revoked with the
	// registration it was issued to.
	db_open("db/networks.db").exec("insert into clients (host, network, redirect, id, secret, created) values (?, 'mastodon', 'http://another.example/_/auth/oauth/mastodon/callback', 'cid-other', 'sec-other', 1)", host)

	// The linked account consents on its own server, and its consent, finished
	// in the browser whose session began the step-up, proves the user there.
	first := challenge()
	state, err := begin(first)
	if err != nil {
		t.Fatalf("THE POINT: the step-up through the linked Mastodon account did not begin: %v", err)
	}
	r := network_login_callback("mastodon", "state="+state+"&code=code-1", browser)
	if r.Code != http.StatusOK || !strings.Contains(r.Body.String(), "mochi-oauth-done") {
		t.Fatalf("callback: %d %q", r.Code, r.Body.String())
	}
	if !proved(first) {
		t.Error("THE POINT: the linked Mastodon account's consent stored no proof")
	}
	accrued := func(session string) bool {
		found, _ := sessions.exists("select 1 from reauthentication where user=? and session=? and methods like '%oauth%'", alice.UID, session)
		return found
	}
	if !accrued(began) || accrued(session_hash(stranger.Value)) {
		t.Errorf("the factor accrued in the beginning session %v, in another %v", accrued(began), accrued(session_hash(stranger.Value)))
	}
	// The step-up keeps nothing, so the token its exchange minted is revoked.
	if revoked() != 1 {
		t.Errorf("THE POINT: %d tokens revoked after a step-up, want 1", revoked())
	}

	// A refused consent proves nothing.
	declined := challenge()
	state, _ = begin(declined)
	fake.lock.Lock()
	exchanges := fake.exchanges
	fake.lock.Unlock()
	network_login_callback("mastodon", "state="+state+"&error=access_denied", browser)
	if proved(declined) {
		t.Error("a refused consent stored a proof")
	}
	fake.lock.Lock()
	if fake.exchanges != exchanges {
		t.Error("a refused consent still asked the server for a token")
	}
	fake.lock.Unlock()

	// Another account on the same server proves nothing, nor one another user
	// signs in with; in both the exchange ran, so it is the account refused.
	address("mallory")
	other := challenge()
	state, _ = begin(other)
	before := exchanged()
	network_login_callback("mastodon", "state="+state+"&code=code-1", browser)
	if proved(other) || exchanged() != before+1 {
		t.Errorf("an account the user did not link: proved %v, exchanges %d -> %d", proved(other), before, exchanged())
	}
	if revoked() != 2 {
		t.Errorf("%d tokens revoked after a refused account's step-up, want 2", revoked())
	}
	db_open("db/users.db").exec("insert into users (uid, username) values ('u-bob', 'bob@example.com')")
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-bob', 'mastodon', ?, 'bob@example.com', 1, 'Bob', ?)", fake.server.URL+"/@bob", now())
	address("bob")
	bobs := challenge()
	state, _ = begin(bobs)
	before = exchanged()
	network_login_callback("mastodon", "state="+state+"&code=code-1", browser)
	if proved(bobs) || exchanged() != before+1 {
		t.Errorf("another user's account: proved %v, exchanges %d -> %d", proved(bobs), before, exchanged())
	}

	// A user who turned signing in this way off proves nothing by it.
	address("alice")
	db_open("db/users.db").exec("update users set disabled='oauth' where uid=?", alice.UID)
	off := challenge()
	state, _ = begin(off)
	network_login_callback("mastodon", "state="+state+"&code=code-1", browser)
	if proved(off) {
		t.Error("a user with the method turned off stored a proof")
	}
	db_open("db/users.db").exec("update users set disabled='' where uid=?", alice.UID)

	// The linked account's consent finished in a browser holding another of
	// the user's sessions, or none, proves nothing to the session that began
	// the step-up: a stolen session could have begun it.
	for _, browser := range []struct {
		name    string
		cookies []*http.Cookie
	}{{"another of the user's sessions", []*http.Cookie{stranger}}, {"no session", nil}} {
		elsewhere := challenge()
		state, _ = begin(elsewhere)
		before = exchanged()
		network_login_callback("mastodon", "state="+state+"&code=code-1", browser.cookies...)
		if exchanged() != before+1 {
			t.Fatalf("the consent finished elsewhere was not exchanged: %d -> %d", before, exchanged())
		}
		if proved(elsewhere) {
			t.Errorf("THE POINT: a consent finished in a browser holding %s proved the beginning session", browser.name)
		}
	}

	// The identity list says which identities can confirm the user, so the
	// step-up offers only those; with sign-in through other providers off
	// server-wide none can, and a begin is refused in the user's words.
	verifies := func() any {
		thread := &sl.Thread{}
		thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
		thread.SetLocal("user", alice)
		v, err := api_user_oauth_list(thread, sl.NewBuiltin("mochi.user.oauth.list", api_user_oauth_list), nil, nil)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		list, _ := v.(sl.Indexable)
		for i := 0; list != nil && i < list.Len(); i++ {
			row, _ := list.Index(i).(*sl.Dict)
			if provider, _, _ := row.Get(sl.String("provider")); provider == sl.String("mastodon") {
				verify, _, _ := row.Get(sl.String("verify"))
				return verify
			}
		}
		return nil
	}
	if verifies() != sl.True {
		t.Errorf("THE POINT: the linked Mastodon account lists verify %v, want true", verifies())
	}
	setting_set("auth_oauth", "disabled")
	if verifies() != sl.False {
		t.Errorf("THE POINT: with sign-in through other providers off, the account lists verify %v, want false", verifies())
	}
	if _, err := begin(challenge()); !refused(err, "errors.unknown_provider", "") {
		t.Errorf("a step-up with sign-in through other providers off = %v", err)
	}
	setting_set("auth_oauth", "")

	// A server that cannot be reached is a translated refusal with its reason,
	// not a failure the administrator is mailed about.
	mailed := warn_mails(t)
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', 'http://127.0.0.1:1/@alice', ?, 1, 'Alice', ?)", alice.UID, alice.Username, now())
	_, err = begin(challenge())
	if !refused(err, "errors.login_failed", "connection refused") || !strings.Contains(err.Error(), "Could not sign in with Mastodon: ") {
		t.Errorf("THE POINT: a step-up through an unreachable server = %v, want the network and the reason", err)
	}
	if mail := mailed(); mail != "" {
		t.Errorf("a step-up through an unreachable server mailed the administrator: %s", mail)
	}
	// The limiter's refusal stays its own, for the wait it names.
	saved := rate_limit_host
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	begin(challenge())
	_, err = begin(challenge())
	rate_limit_host = saved
	var limit *RateLimitError
	if !errors.As(err, &limit) {
		t.Errorf("a step-up over the limit = %v, want the limiter's refusal", err)
	}
}

// warn_mails sets an administrator, whose address no mail is sent to, and
// answers a function giving the warnings mailed to them since it was last
// called.
func warn_mails(t *testing.T) func() string {
	t.Helper()
	t.Setenv("MOCHI_EMAIL_ADMIN", "admin@mochi.test")
	taken := func() map[string]warn_email_record {
		warn_email_mutex.Lock()
		defer warn_email_mutex.Unlock()
		held := warn_email_state
		warn_email_state = map[string]warn_email_record{}
		return held
	}
	saved := taken()
	t.Cleanup(func() {
		warn_email_mutex.Lock()
		warn_email_state = saved
		warn_email_mutex.Unlock()
	})
	return func() string {
		return strings.Join(slices.Sorted(maps.Keys(taken())), "; ")
	}
}

// TestNetworkLoginFailureNamesTheServer: a sign-in that cannot begin with the
// server or handle a visitor typed says which one and why, in their language,
// and is logged by name without mailing the administrator, who can do nothing
// about a stranger's typing error. A fault of this server's own mails them.
func TestNetworkLoginFailureNamesTheServer(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	mailed := warn_mails(t)
	output := capture_log(t)
	resolver := bluesky_lookup
	bluesky_lookup = func(ctx context.Context, name string) ([]string, error) { return nil, fmt.Errorf("no DNS in tests") }
	t.Cleanup(func() { bluesky_lookup = resolver })

	// A web server that is no Mastodon, and holds no Bluesky handle.
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) }))
	t.Cleanup(other.Close)
	host := fake_host(other)

	begin := func(provider string, field string, value string, language string) (*httptest.ResponseRecorder, string) {
		t.Helper()
		output.Reset()
		body, _ := json.Marshal(map[string]string{field: value})
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "https://example.com/_/auth/oauth/"+provider+"/begin", strings.NewReader(string(body)))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Accept-Language", language)
		c.Params = gin.Params{{Key: "provider", Value: provider}}
		web_oauth_begin(c)
		var answer struct {
			Message string `json:"message"`
		}
		json.Unmarshal(w.Body.Bytes(), &answer)
		return w, answer.Message
	}

	long := strings.Repeat("é", 300)
	for _, c := range []struct {
		name, provider, field, value, language string
		message, logged                        string
	}{
		{"a server that is no Mastodon", "mastodon", "server", "https://" + host + "/@alice", "en",
			"Could not sign in with " + host + ": the server did not register Mochi: the server answered 404: Not Found",
			"Signing in with a mastodon account (" + host + "): the server did not register Mochi: the server answered 404: Not Found"},
		{"the same in German", "mastodon", "server", host, "de",
			"Die Anmeldung mit " + host + " ist fehlgeschlagen: the server did not register Mochi: the server answered 404: Not Found",
			"(" + host + ")"},
		{"a server that cannot be reached", "mastodon", "server", "127.0.0.1:1", "en",
			"Could not sign in with 127.0.0.1:1: dial tcp 127.0.0.1:1: connect: connection refused",
			"(127.0.0.1:1): Post "},
		{"no server's name, over two lines", "mastodon", "server", " my server\nforged ", "en",
			"Could not sign in with my server\nforged: invalid server",
			`(my server\nforged): invalid server`},
		{"a name longer than any host", "mastodon", "server", long, "en",
			"Could not sign in with " + long[:252] + ": invalid server",
			"(" + long[:252] + "): invalid server"},
		{"a handle nobody holds", "bluesky", "handle", "@" + host, "en",
			"Could not sign in with " + host + ": the handle " + host + " does not resolve: ",
			"Signing in with a bluesky account (" + host + "): the handle " + host + " does not resolve: "},
	} {
		w, message := begin(c.provider, c.field, c.value, c.language)
		if w.Code != http.StatusBadGateway || !strings.HasPrefix(message, c.message) {
			t.Errorf("THE POINT: %s: %d %q, want 502 %q", c.name, w.Code, message, c.message)
		}
		if !strings.Contains(output.String(), c.logged) {
			t.Errorf("THE POINT: %s logged %q, want %q", c.name, output.String(), c.logged)
		}
		if mail := mailed(); mail != "" {
			t.Errorf("THE POINT: %s mailed the administrator: %s", c.name, mail)
		}
	}

	// The visitor's own share of requests spent is the limiter's answer.
	provoked := rate_limit_provoked
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	begin("mastodon", "server", host, "en")
	w, _ := begin("mastodon", "server", host, "en")
	rate_limit_provoked = provoked
	if mail := mailed(); w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), "rate_limit_exceeded") || mail != "" {
		t.Errorf("a sign-in over the limit = %d %s, mailed %q, want 429 and no mail", w.Code, w.Body.String(), mail)
	}

	// A consent the server then refuses, or that names no registration, is
	// the server's doing whichever of the three it was for.
	st := &oauth_state{Server: host, Redirect: "https://example.com/_/auth/oauth/mastodon/callback", Client: "none", Target: "/"}
	for _, c := range []struct {
		name   string
		finish func(c *gin.Context)
		logged string
	}{
		{"a sign-in", func(c *gin.Context) { linked_login(c, "mastodon", st, "code") }, "Signing in with a mastodon account (" + host + "): "},
		{"a link", func(c *gin.Context) { linked_callback(c, "mastodon", st, alice.UID, "code") }, "Linking a mastodon account (" + host + "): "},
		{"a step-up", func(c *gin.Context) { linked_reauthenticate(c, "mastodon", st, alice.UID, "code", "") }, "Step-up with a mastodon account (" + host + "): "},
	} {
		output.Reset()
		returned, _ := gin.CreateTestContext(httptest.NewRecorder())
		returned.Request = httptest.NewRequest("GET", "https://example.com/_/auth/oauth/mastodon/callback", nil)
		c.finish(returned)
		if !strings.Contains(output.String(), c.logged) {
			t.Errorf("%s that failed at the callback logged %q, want %q", c.name, output.String(), c.logged)
		}
		if mail := mailed(); mail != "" {
			t.Errorf("THE POINT: %s that failed at the callback mailed the administrator: %s", c.name, mail)
		}
	}

	// This server's own database failing is the administrator's to mend.
	db_open("db/networks.db").exec("drop table clients")
	w, message := begin("mastodon", "server", host, "en")
	if w.Code != http.StatusBadGateway || !strings.Contains(message, "no such table") {
		t.Errorf("a sign-in with no registrations table = %d %q, want the reason", w.Code, message)
	}
	if mail := mailed(); !strings.Contains(mail, "%s a %s account") {
		t.Errorf("THE POINT: a fault of this server's own mailed the administrator %q, want the sign-in's", mail)
	}
}

// network_login_mobile_begin begins a native app's sign-in with the fake's
// Mastodon account, for the app holding verifier, and answers the ceremony's
// state and the nonce the app's return carries.
func network_login_mobile_begin(t *testing.T, fake *mastodon_fake, verifier string) (string, string) {
	t.Helper()
	w := network_login_begin_request("mastodon", `{"server":"`+fake_host(fake.server)+`","mode":"mobile","scheme":"mochi","challenge":"`+oauth_challenge(verifier)+`"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("a native app's begin: %d %s", w.Code, w.Body.String())
	}
	var answer struct {
		URL   string `json:"url"`
		Nonce string `json:"nonce"`
	}
	json.Unmarshal(w.Body.Bytes(), &answer)
	consent, err := url.Parse(answer.URL)
	if err != nil || consent.Host != fake_host(fake.server) || consent.Path != "/oauth/authorize" || consent.Query().Get("state") == "" || answer.Nonce == "" {
		t.Fatalf("a native app's begin answered %s", w.Body.String())
	}
	if cookie_named(w, oauth_binding_cookie) != nil {
		t.Error("a native app's begin set the browser's binding cookie")
	}
	fake.lock.Lock()
	fake.challenge = consent.Query().Get("code_challenge")
	fake.lock.Unlock()
	return consent.Query().Get("state"), answer.Nonce
}

// network_login_mobile_return reads the deep link a native app's refused
// sign-in sent the app back on; nil, and the test failed, for anything else.
func network_login_mobile_return(t *testing.T, w *httptest.ResponseRecorder) url.Values {
	t.Helper()
	location, err := url.Parse(w.Header().Get("Location"))
	if err != nil || w.Code != http.StatusFound || location.Scheme != "mochi" || location.Opaque != "oauth-return" {
		t.Errorf("THE POINT: the refusal went to %d %q, want the app's mochi:oauth-return", w.Code, w.Header().Get("Location"))
		return nil
	}
	return location.Query()
}

// network_login_mobile_token runs a native app's sign-in with the fake's
// account through its callback, page and exchange, and answers the exchange's
// body for an identity nobody holds, and the app's verifier, which the token
// is bound to.
func network_login_mobile_token(t *testing.T, fake *mastodon_fake) (int, string, string, string) {
	t.Helper()
	verifier := random_alphanumeric(64)
	state, _ := network_login_mobile_begin(t, fake, verifier)
	code := oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, network_login_callback("mastodon", "state="+state+"&code=code-1"))))
	w := oauth_exchange_request(code, verifier, "")
	var answer struct {
		Pending bool   `json:"pending"`
		Network string `json:"network"`
		Token   string `json:"token"`
	}
	json.Unmarshal(w.Body.Bytes(), &answer)
	if !answer.Pending {
		answer.Network = ""
	}
	return w.Code, answer.Network, answer.Token, verifier
}

// network_login_post drives a login completion handler with a JSON body, as
// the Android client posts it.
func network_login_post(handler gin.HandlerFunc, path string, body map[string]any, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	encoded, _ := json.Marshal(body)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com"+path, strings.NewReader(string(encoded)))
	c.Request.Header.Set("Content-Type", "application/json")
	for _, cookie := range cookies {
		c.Request.AddCookie(cookie)
	}
	handler(c)
	return w
}

// network_login_verify signs username in by an emailed code, the login
// carrying network and its proof as a native app's does.
func network_login_verify(username string, network string, proof string) *httptest.ResponseRecorder {
	code := random_alphanumeric(16)
	db_open("db/sessions.db").exec("insert into codes (code, username, expires) values (?, ?, ?)", code, username, now()+600)
	return network_login_post(web_login_verify, "/_/auth/verify", map[string]any{"code": code, "network": network, "proof": proof})
}

// TestNetworkLoginMobileNewIdentity: a native app signs in with a Mastodon
// account nobody holds yet. The callback's browser proves nothing about the
// app, so it keeps no pending identity and carries none in a URL: it shows the
// page naming the account, whose button sends the app a one-time exchange
// code. Only the exchange with the app's verifier keeps the identity, answering
// its token, and the login that carries the token joins it to the user it
// proves, once.
func TestNetworkLoginMobileNewIdentity(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	sessions := db_open("db/sessions.db")
	users := db_open("db/users.db")
	waiting := func() int {
		rows, _ := sessions.rows("select 1 from ceremonies where type='network_login' and user=''")
		return len(rows)
	}

	verifier := random_alphanumeric(64)
	state, nonce := network_login_mobile_begin(t, fake, verifier)
	page := network_login_callback("mastodon", "state="+state+"&code=code-1")
	value := oauth_confirm_page(t, page)
	if !strings.Contains(page.Body.String(), "Continue to the Mochi app as @alice@"+host) {
		t.Errorf("the page does not name the account: %s", page.Body.String())
	}
	if cookie_named(page, network_login_cookie) != nil || waiting() != 0 {
		t.Fatal("THE POINT: the callback kept a pending identity before the app proved itself")
	}
	confirmed := oauth_confirm_request(value)
	code := oauth_confirm_code(t, confirmed)
	location, _ := url.Parse(confirmed.Header().Get("Location"))
	if location.Query().Get("nonce") != nonce {
		t.Errorf("the return carries nonce %q, want the begin's %q", location.Query().Get("nonce"), nonce)
	}
	if waiting() != 0 {
		t.Fatal("THE POINT: the return to the app kept a pending identity, whose id its URL could carry")
	}

	// Another app's verifier is answered nothing, and spends the code.
	if r := oauth_exchange_request(code, random_alphanumeric(64), ""); r.Code != http.StatusUnauthorized || strings.Contains(r.Body.String(), "token") || waiting() != 0 {
		t.Fatalf("THE POINT: an exchange with another verifier: %d %s, %d waiting", r.Code, r.Body.String(), waiting())
	}
	if r := oauth_exchange_request(code, verifier, ""); r.Code != http.StatusNotFound || waiting() != 0 {
		t.Errorf("a spent exchange code: %d %s", r.Code, r.Body.String())
	}

	// The app that began it is answered the token, and nobody is signed in.
	state, _ = network_login_mobile_begin(t, fake, verifier)
	code = oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, network_login_callback("mastodon", "state="+state+"&code=code-1"))))
	r := oauth_exchange_request(code, verifier, "")
	var answer struct {
		Pending bool   `json:"pending"`
		Network string `json:"network"`
		Token   string `json:"token"`
	}
	json.Unmarshal(r.Body.Bytes(), &answer)
	if r.Code != http.StatusOK || !answer.Pending || answer.Network != "mastodon" || len(answer.Token) != 32 {
		t.Fatalf("THE POINT: the app's exchange for a new identity: %d %s", r.Code, r.Body.String())
	}
	if session := cookie_named(r, "session"); session != nil || strings.Contains(r.Body.String(), "has_identity") {
		t.Error("THE POINT: the exchange for a new identity signed someone in")
	}
	if held, _ := sessions.exists("select 1 from ceremonies where type='network_login' and id=? and expires<=?", answer.Token, now()+network_login_lifetime); !held || waiting() != 1 {
		t.Fatalf("the token names no pending identity that ends within %d seconds (%d waiting)", network_login_lifetime, waiting())
	}
	if has, _ := users.exists("select 1 from oauth where provider='mastodon'"); has {
		t.Error("an identity was recorded before any login")
	}

	// CONTROL: a login without the token joins nothing.
	if w := network_login_verify(alice.Username, "", ""); w.Code != http.StatusOK {
		t.Fatalf("a login without the token: %d %s", w.Code, w.Body.String())
	}
	if has, _ := users.exists("select 1 from oauth where provider='mastodon'"); has || waiting() != 1 {
		t.Fatal("a login without the token joined the identity")
	}

	// The login carrying it, with the app's verifier, joins the identity to
	// the user it proves.
	if w := network_login_verify(alice.Username, answer.Token, verifier); w.Code != http.StatusOK {
		t.Fatalf("the login carrying the token: %d %s", w.Code, w.Body.String())
	}
	row, _ := users.row("select user, subject, email, verified from oauth where provider='mastodon'")
	if row == nil || row_string(row, "user") != alice.UID || row_string(row, "subject") != fake.server.URL+"/@alice" || row_string(row, "email") != alice.Username || row_int(row, "verified") != 1 {
		t.Fatalf("THE POINT: the identity after the login carrying the token = %v", row)
	}
	linked := accounts_network(alice, "mastodon")
	if len(linked) != 1 || account_data(linked[0])["token"] != "mtok" || linked[0]["identifier"] != "@alice@"+host {
		t.Fatalf("THE POINT: the linked account after the login = %v", linked)
	}
	if waiting() != 0 {
		t.Error("the pending identity was not spent")
	}

	// Spent: the token carried again, by another user's login, joins nothing,
	// even once alice no longer holds the identity.
	users.exec("delete from oauth")
	root := user_by_uid("u-root")
	if w := network_login_verify(root.Username, answer.Token, verifier); w.Code != http.StatusOK {
		t.Fatalf("root's login: %d %s", w.Code, w.Body.String())
	}
	if has, _ := users.exists("select 1 from oauth"); has || len(accounts_network(root, "mastodon")) != 0 {
		t.Errorf("THE POINT: a spent token joined the identity again, root linked %d", len(accounts_network(root, "mastodon")))
	}

	// A token past its lifetime joins nothing.
	users.exec("delete from oauth")
	status, network, token, proof := network_login_mobile_token(t, fake)
	if status != http.StatusOK || network != "mastodon" {
		t.Fatalf("a second new identity's exchange: %d %q", status, network)
	}
	sessions.exec("update ceremonies set expires=? where id=?", now()-1, token)
	network_login_verify(alice.Username, token, proof)
	if has, _ := users.exists("select 1 from oauth where provider='mastodon'"); has {
		t.Error("THE POINT: a token past its lifetime joined the identity")
	}
}

// TestNetworkLoginMobileKnownIdentity: a Mastodon account that signs a user
// in signs them in to a native app as an ordinary provider's does: the page
// names the user, the exchange with the app's verifier asks for the factors
// the user still requires or makes the session, and the linked account's
// credential is refreshed. A pending identity the app holds rides on the
// exchange's login and joins the user.
func TestNetworkLoginMobileKnownIdentity(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	fake := create_mastodon_fake(t)
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	subject := fake.server.URL + "/@alice"
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', ?, ?, 1, 'Alice', 1)", alice.UID, subject, alice.Username)
	signed := func() int {
		rows, _ := sessions.rows("select 1 from sessions where user=?", alice.UID)
		return len(rows)
	}

	// With the emailed code required, the exchange answers the partial.
	verifier := random_alphanumeric(64)
	state, _ := network_login_mobile_begin(t, fake, verifier)
	page := network_login_callback("mastodon", "state="+state+"&code=code-1")
	value := oauth_confirm_page(t, page)
	if !strings.Contains(page.Body.String(), "Continue to the Mochi app as Alice") {
		t.Errorf("the page does not name the user: %s", page.Body.String())
	}
	if signed() != 0 {
		t.Fatal("the callback made a session before the app exchanged")
	}
	w := oauth_exchange_request(oauth_confirm_code(t, oauth_confirm_request(value)), verifier, "")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"remaining":["email"]`) || signed() != 0 {
		t.Fatalf("THE POINT: the exchange with the emailed code required: %d %s, %d sessions", w.Code, w.Body.String(), signed())
	}
	if linked := accounts_network(alice, "mastodon"); len(linked) != 1 || account_data(linked[0])["token"] != "mtok" {
		t.Fatalf("the sign-in did not refresh the linked account: %v", linked)
	}

	// With nothing else required the exchange signs her in, and a pending
	// Bluesky identity the app carries joins her.
	users.exec("update users set methods='oauth' where uid=?", alice.UID)
	earlier := random_alphanumeric(64)
	carried := network_login_bound_keep("did:plc:carried", earlier)
	state, _ = network_login_mobile_begin(t, fake, verifier)
	code := oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, network_login_callback("mastodon", "state="+state+"&code=code-1"))))
	w = network_login_post(web_oauth_exchange, "/_/auth/oauth/exchange", map[string]any{"code": code, "verifier": verifier, "network": carried, "proof": earlier})
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"has_identity":true`) || signed() != 1 {
		t.Fatalf("THE POINT: the exchange for a known identity: %d %s, %d sessions", w.Code, w.Body.String(), signed())
	}
	if session := cookie_named(w, "session"); session == nil || session.Value == "" {
		t.Error("the exchange set no session cookie")
	}
	if len(accounts_network(alice, "mastodon")) != 1 {
		t.Error("the sign-in made a second linked account")
	}
	if holder, _ := users.row("select user from oauth where provider='bluesky' and subject='did:plc:carried'"); row_string(holder, "user") != alice.UID {
		t.Errorf("THE POINT: the identity the exchange carried was not joined: %v", holder)
	}
}

// TestNetworkLoginWithoutIdentity: a Mastodon account signs in an account
// whose signup was abandoned at the name step, which has no identity yet, as
// it signs in any other: the browser is signed in and sent to the identity
// step, and a native app's exchange answers has_identity false, or with the
// emailed code required the partial the code step then completes. A suspended
// account is told it is suspended, in the browser and in the app.
func TestNetworkLoginWithoutIdentity(t *testing.T) {
	network_login_env(t)
	load_core_labels()
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	bob, reason := user_create("bob@example.com")
	if bob == nil {
		t.Fatalf("user_create: %s", reason)
	}
	// The fake's Mastodon account is the one bob signed up with.
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', ?, ?, 1, 'Bob', 1)", bob.UID, fake.server.URL+"/@alice", bob.Username)
	if user_by_uid(bob.UID) != nil {
		t.Fatal("CONTROL: the account has an identity, so nothing here is about one without")
	}
	signed := func() int {
		rows, _ := sessions.rows("select 1 from sessions where user=?", bob.UID)
		return len(rows)
	}
	begin := func() (string, *http.Cookie) {
		t.Helper()
		w := network_login_begin_request("mastodon", `{"server":"`+host+`"}`)
		var answer struct {
			URL string `json:"url"`
		}
		json.Unmarshal(w.Body.Bytes(), &answer)
		consent, err := url.Parse(answer.URL)
		binding := cookie_named(w, oauth_binding_cookie)
		if w.Code != http.StatusOK || err != nil || consent.Query().Get("state") == "" || binding == nil {
			t.Fatalf("begin: %d %s", w.Code, w.Body.String())
		}
		fake.lock.Lock()
		fake.challenge = consent.Query().Get("code_challenge")
		fake.lock.Unlock()
		return consent.Query().Get("state"), binding
	}
	mobile := func(verifier string) *httptest.ResponseRecorder {
		t.Helper()
		state, _ := network_login_mobile_begin(t, fake, verifier)
		return network_login_callback("mastodon", "state="+state+"&code=code-1")
	}

	state, binding := begin()
	r := network_login_callback("mastodon", "state="+state+"&code=code-1", binding)
	if r.Code != http.StatusFound || r.Header().Get("Location") != "/login/identity" || signed() != 1 {
		t.Fatalf("THE POINT: the sign-in: %d %q with %d sessions, want the identity step signed in", r.Code, r.Header().Get("Location"), signed())
	}
	if session := cookie_named(r, "session"); session == nil || session.Value == "" {
		t.Error("the sign-in set no session cookie")
	}
	if linked := accounts_network(bob, "mastodon"); len(linked) != 1 || account_data(linked[0])["token"] != "mtok" {
		t.Errorf("THE POINT: the sign-in did not keep the linked account: %v", linked)
	}

	verifier := random_alphanumeric(64)
	page := mobile(verifier)
	value := oauth_confirm_page(t, page)
	if !strings.Contains(page.Body.String(), "Continue to the Mochi app as bob@example.com") {
		t.Errorf("the page does not name the account by its address: %s", page.Body.String())
	}
	w := oauth_exchange_request(oauth_confirm_code(t, oauth_confirm_request(value)), verifier, "")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"has_identity":false`) || signed() != 2 {
		t.Fatalf("THE POINT: the app's exchange: %d %s with %d sessions, want has_identity false signed in", w.Code, w.Body.String(), signed())
	}

	setting_set("auth_email", "required")
	w = oauth_exchange_request(oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, mobile(verifier)))), verifier, "")
	var partial struct {
		Partial   string   `json:"partial"`
		Remaining []string `json:"remaining"`
	}
	json.Unmarshal(w.Body.Bytes(), &partial)
	if w.Code != http.StatusOK || partial.Partial == "" || len(partial.Remaining) != 1 || partial.Remaining[0] != "email" || signed() != 2 {
		t.Fatalf("the app's exchange with the emailed code required: %d %s with %d sessions", w.Code, w.Body.String(), signed())
	}
	code := random_alphanumeric(16)
	sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, bob.Username, now()+600)
	mfa := network_login_post(web_auth_mfa, "/_/auth/methods", map[string]any{"partial": partial.Partial, "email_code": code})
	if mfa.Code != http.StatusOK || !strings.Contains(mfa.Body.String(), `"has_identity":false`) || signed() != 3 {
		t.Fatalf("THE POINT: the code step: %d %s with %d sessions, want has_identity false signed in", mfa.Code, mfa.Body.String(), signed())
	}

	users.exec("update users set suspended=1 where uid=?", bob.UID)
	state, binding = begin()
	if r := network_login_callback("mastodon", "state="+state+"&code=code-1", binding); !strings.Contains(r.Header().Get("Location"), "oauth_error=suspended") {
		t.Errorf("THE POINT: a suspended account's sign-in went to %q, want the suspension", r.Header().Get("Location"))
	}
	if back := network_login_mobile_return(t, mobile(random_alphanumeric(64))); back != nil && back.Get("error") != "suspended" {
		t.Errorf("THE POINT: a suspended account's app sign-in was sent back with %v, want the suspension", back)
	}
	if signed() != 3 {
		t.Errorf("a suspended account was signed in: %d sessions", signed())
	}
}

// TestNetworkLoginMobileRefusals: every refusal of a native app's sign-in
// goes back to the app's scheme with the ceremony's nonce, as an ordinary
// provider's does, not to the web login page in the browser the consent ran
// in; and the begin takes a native app's scheme and challenge as the other
// providers' does.
func TestNetworkLoginMobileRefusals(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	users := db_open("db/users.db")

	for _, refused := range []struct {
		body string
		code int
		key  string
	}{
		{`{"server":"` + host + `","mode":"mobile","scheme":"https","challenge":"` + strings.Repeat("c", 43) + `"}`, http.StatusBadRequest, "invalid_scheme"},
		{`{"server":"` + host + `","mode":"mobile","scheme":"mochi","challenge":"short"}`, http.StatusBadRequest, "invalid_challenge"},
		{`{"mode":"mobile","scheme":"mochi","challenge":"` + strings.Repeat("c", 43) + `"}`, http.StatusBadRequest, "invalid_request"},
		{`{"server":"` + host + `","mode":"mobile","scheme":"mochi","challenge":"` + strings.Repeat("c", 43) + `","link":true}`, http.StatusNotFound, "unknown_provider"},
	} {
		if w := network_login_begin_request("mastodon", refused.body); w.Code != refused.code || !strings.Contains(w.Body.String(), refused.key) {
			t.Errorf("THE POINT: begin %s: %d %s, want %d %s", refused.body, w.Code, w.Body.String(), refused.code, refused.key)
		}
	}

	refusal := func(query func(state string) string, want string) {
		t.Helper()
		state, nonce := network_login_mobile_begin(t, fake, random_alphanumeric(64))
		back := network_login_mobile_return(t, network_login_callback("mastodon", query(state)))
		if back != nil && (back.Get("error") != want || back.Get("nonce") != nonce || back.Get("code") != "") {
			t.Errorf("THE POINT: the app was sent back with %v, want error %q and the nonce", back, want)
		}
	}
	// The consent refused, and a code the server does not take.
	refusal(func(state string) string { return "state=" + state + "&error=access_denied" }, "access_denied")
	refusal(func(state string) string { return "state=" + state + "&code=code-2" }, "provider_error")

	// A known identity's user who turned sign-in through other providers off,
	// and one who is suspended.
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', ?, ?, 1, 'Alice', 1)", alice.UID, fake.server.URL+"/@alice", alice.Username)
	users.exec("update users set disabled='oauth' where uid=?", alice.UID)
	refusal(func(state string) string { return "state=" + state + "&code=code-1" }, "oauth_disallowed")
	users.exec("update users set disabled='', suspended=1 where uid=?", alice.UID)
	refusal(func(state string) string { return "state=" + state + "&code=code-1" }, "suspended")
	if rows, _ := db_open("db/sessions.db").rows("select 1 from ceremonies where type in ('oauth_confirm', 'oauth_exchange', 'network_login')"); len(rows) != 0 {
		t.Errorf("the refusals left %d pages, exchanges or pending identities", len(rows))
	}
}

// TestNetworkLoginMobileSignupClosed: with sign-up closed a native app's new
// identity still waits on a login, for an existing user to add; a login that
// would make a new user with it is refused by sign-up and joins nothing, and
// the identity waits on.
func TestNetworkLoginMobileSignupClosed(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	users := db_open("db/users.db")
	setting_set("signup_enabled", "false")

	status, network, token, proof := network_login_mobile_token(t, fake)
	if status != http.StatusOK || network != "mastodon" || token == "" {
		t.Fatalf("the exchange with sign-up closed: %d %q", status, network)
	}
	w := network_login_verify("new@example.com", token, proof)
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "signup_disabled") {
		t.Fatalf("THE POINT: a new user's login with sign-up closed: %d %s", w.Code, w.Body.String())
	}
	if user_by_username("new@example.com") != nil {
		t.Fatal("THE POINT: the login made a user with sign-up closed")
	}
	if has, _ := users.exists("select 1 from oauth where provider='mastodon'"); has {
		t.Fatal("THE POINT: the refused login joined the identity")
	}
	// The identity still waits, and an existing user's login adds it.
	if w := network_login_verify(alice.Username, token, proof); w.Code != http.StatusOK {
		t.Fatalf("alice's login: %d %s", w.Code, w.Body.String())
	}
	if holder, _ := users.row("select user from oauth where provider='mastodon'"); row_string(holder, "user") != alice.UID {
		t.Errorf("alice's login did not join the waiting identity: %v", holder)
	}
}

// network_login_bound_keep keeps a pending Bluesky identity for subject bound
// to the challenge of verifier, as a native app's exchange keeps it, and
// answers its token.
func network_login_bound_keep(subject string, verifier string) string {
	return network_login_keep(map[string]any{"kind": "bluesky", "subject": subject, "profile": linked_profile{ID: subject, Address: "bound.example", Name: "Bound"}, "data": map[string]any{"token": "t"}, "challenge": oauth_challenge(verifier)})
}

// TestNetworkLoginMobileBoundToken: a native app's exchange, which names
// nothing but its code and verifier, is answered a token bound to the
// challenge the verifier proved. A login carrying the token alone, or beside
// another verifier, is refused and leaves the identity waiting; the token set
// as a browser's cookie joins nothing and leaves it waiting too; beside the
// verifier it joins the user the login proves. A browser's own pending
// identity, which has no verifier, joins by its cookie.
func TestNetworkLoginMobileBoundToken(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	fake := create_mastodon_fake(t)
	users := db_open("db/users.db")
	waiting := func(token string) bool {
		held, _ := db_open("db/sessions.db").exists("select 1 from ceremonies where type='network_login' and user='' and id=?", token)
		return held
	}
	joined := func() bool {
		holder, _ := users.row("select user from oauth where provider='mastodon'")
		return row_string(holder, "user") == alice.UID
	}
	attempt := func(token string, proof string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
		code := random_alphanumeric(16)
		db_open("db/sessions.db").exec("insert into codes (code, username, expires) values (?, ?, ?)", code, alice.Username, now()+600)
		body := map[string]any{"code": code}
		if token != "" {
			body["network"] = token
			body["proof"] = proof
		}
		// A browser's login page asks to join the identity its cookie names.
		if len(cookies) > 0 {
			body["join"] = true
		}
		return network_login_post(web_login_verify, "/_/auth/verify", body, cookies...)
	}
	login := func(token string, proof string, cookies ...*http.Cookie) {
		t.Helper()
		if w := attempt(token, proof, cookies...); w.Code != http.StatusOK {
			t.Fatalf("CONTROL: the login: %d %s", w.Code, w.Body.String())
		}
	}

	verifier := random_alphanumeric(64)
	state, _ := network_login_mobile_begin(t, fake, verifier)
	code := oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, network_login_callback("mastodon", "state="+state+"&code=code-1"))))
	w := oauth_exchange_request(code, verifier, "")
	var answer struct {
		Pending bool   `json:"pending"`
		Network string `json:"network"`
		Token   string `json:"token"`
	}
	json.Unmarshal(w.Body.Bytes(), &answer)
	if w.Code != http.StatusOK || !answer.Pending || answer.Network != "mastodon" || answer.Token == "" {
		t.Fatalf("the exchange: %d %s", w.Code, w.Body.String())
	}

	network_login_proof_refused(t, attempt(answer.Token, ""), "Mastodon")
	if joined() || !waiting(answer.Token) {
		t.Fatalf("THE POINT: the bound token presented alone: joined %v, waiting %v", joined(), waiting(answer.Token))
	}
	network_login_proof_refused(t, attempt(answer.Token, random_alphanumeric(64)), "Mastodon")
	if joined() || !waiting(answer.Token) {
		t.Fatalf("THE POINT: the bound token beside another verifier: joined %v, waiting %v", joined(), waiting(answer.Token))
	}
	login("", "", &http.Cookie{Name: network_login_cookie, Value: answer.Token})
	if joined() || !waiting(answer.Token) {
		t.Fatalf("THE POINT: the bound token set as a browser's cookie: joined %v, waiting %v", joined(), waiting(answer.Token))
	}
	login(answer.Token, verifier)
	if !joined() || waiting(answer.Token) {
		t.Fatalf("THE POINT: the bound token beside its verifier: joined %v, waiting %v", joined(), waiting(answer.Token))
	}

	// CONTROL: a browser's own pending identity, kept as the callback keeps
	// it, with no challenge, joins by its cookie alone.
	users.exec("delete from oauth")
	browser := network_login_keep(map[string]any{"kind": "mastodon", "subject": fake.server.URL + "/@alice", "profile": linked_profile{ID: fake.server.URL + "/@alice", Address: "@alice@" + fake_host(fake.server), Name: "Alice"}, "data": map[string]any{"token": "mtok"}, "target": ""})
	login("", "", &http.Cookie{Name: network_login_cookie, Value: browser})
	if !joined() || waiting(browser) {
		t.Errorf("THE POINT: a browser's pending identity by its cookie: joined %v, waiting %v", joined(), waiting(browser))
	}
}

// TestNetworkLoginExchangeKeepsNoUnboundToken: an exchange with no challenge
// to bind the identity to keeps nothing, rather than a token good alone.
func TestNetworkLoginExchangeKeepsNoUnboundToken(t *testing.T) {
	network_login_env(t)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/oauth/exchange", nil)
	network_login_exchange(c, map[string]any{"kind": "bluesky", "subject": "did:plc:unbound", "profile": linked_profile{ID: "did:plc:unbound"}, "data": map[string]any{"token": "t"}}, "")
	kept, _ := db_open("db/sessions.db").exists("select 1 from ceremonies where type='network_login'")
	if w.Code != http.StatusInternalServerError || kept || strings.Contains(w.Body.String(), "token") {
		t.Errorf("THE POINT: an exchange with no challenge: %d %s, kept %v", w.Code, w.Body.String(), kept)
	}
}

// network_login_proof_refused fails the test unless w refuses a login whose
// bound token came without its proof, saying in English to update the app to
// finish signing in with the account on network.
func network_login_proof_refused(t *testing.T, w *httptest.ResponseRecorder, network string) {
	t.Helper()
	var answer struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	json.Unmarshal(w.Body.Bytes(), &answer)
	want := "Update the app to finish signing in with your " + network + " account."
	if w.Code != http.StatusForbidden || answer.Error != "app_update_required" || answer.Message != want {
		t.Errorf("THE POINT: a login carrying a bound token without its proof: %d %s, want 403 app_update_required %q", w.Code, w.Body.String(), want)
	}
}

// network_login_proof_waiting reports whether the pending identity token
// names is still waiting.
func network_login_proof_waiting(token string) bool {
	held, _ := db_open("db/sessions.db").exists("select 1 from ceremonies where type='network_login' and user='' and id=?", token)
	return held
}

// TestNetworkLoginProofCarriedByEveryLogin: whichever factor the login that
// follows completes with - an emailed code, the authenticator, a recovery
// code, the factor a partial login still asked for, or another provider's
// exchange - a login carrying a bound token without its proof, or beside
// another verifier, is refused before anyone is signed in, saying to update
// the app, and the identity waits on; beside its proof it joins.
func TestNetworkLoginProofCarriedByEveryLogin(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	signed := func() int {
		rows, _ := sessions.rows("select 1 from sessions where user=?", alice.UID)
		return len(rows)
	}
	users.exec("create table if not exists totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	users.exec("create table if not exists recovery (id integer primary key, user text not null, hash text not null, created integer not null default 0)")
	users.exec("update users set methods='' where uid=?", alice.UID)
	users.exec("insert into totp (user, secret, verified, created) values (?, 'JBSWY3DPEHPK3PXP', 1, 1)", alice.UID)

	for _, login := range []struct {
		name string
		run  func(token string, proof string) *httptest.ResponseRecorder
	}{
		{"emailed code", func(token string, proof string) *httptest.ResponseRecorder {
			code := random_alphanumeric(16)
			sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, alice.Username, now()+600)
			return network_login_post(web_login_verify, "/_/auth/verify", map[string]any{"code": code, "network": token, "proof": proof})
		}},
		{"authenticator", func(token string, proof string) *httptest.ResponseRecorder {
			users.exec("update totp set used=0 where user=?", alice.UID)
			code, _ := totp.GenerateCode("JBSWY3DPEHPK3PXP", time.Unix(now(), 0))
			return network_login_post(web_auth_totp, "/_/auth/totp", map[string]any{"email": alice.Username, "code": code, "network": token, "proof": proof})
		}},
		{"recovery code", func(token string, proof string) *httptest.ResponseRecorder {
			hash, _ := bcrypt.GenerateFromPassword([]byte("RECOVERY1"), bcrypt.DefaultCost)
			users.exec("insert into recovery (user, hash, created) values (?, ?, 1)", alice.UID, string(hash))
			return network_login_post(web_recovery_login, "/_/auth/recovery", map[string]any{"username": alice.Username, "code": "RECOVERY1", "network": token, "proof": proof})
		}},
		{"partial login", func(token string, proof string) *httptest.ResponseRecorder {
			partial := random_alphanumeric(32)
			partial_create(sessions, partial, alice.UID, "passkey", "email", now()+300)
			code := random_alphanumeric(16)
			sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, alice.Username, now()+600)
			return network_login_post(web_auth_mfa, "/_/auth/methods", map[string]any{"partial": partial, "email_code": code, "network": token, "proof": proof})
		}},
		{"exchange", func(token string, proof string) *httptest.ResponseRecorder {
			verifier := random_alphanumeric(64)
			code, _ := oauth_mobile_store(oauth_challenge(verifier), map[string]any{"login": alice.UID})
			return network_login_post(web_oauth_exchange, "/_/auth/oauth/exchange", map[string]any{"code": code, "verifier": verifier, "network": token, "proof": proof})
		}},
	} {
		t.Run(login.name, func(t *testing.T) {
			subject := "did:plc:bound" + strings.ReplaceAll(login.name, " ", "")
			verifier := random_alphanumeric(64)
			token := network_login_bound_keep(subject, verifier)
			holder := func() string {
				row, _ := users.row("select user from oauth where provider='bluesky' and subject=?", subject)
				return row_string(row, "user")
			}
			for _, wrong := range []string{"", random_alphanumeric(64)} {
				before := signed()
				network_login_proof_refused(t, login.run(token, wrong), "Bluesky")
				if signed() != before {
					t.Errorf("THE POINT: the login by %s with proof %q signed alice in", login.name, wrong)
				}
				if holder() != "" {
					t.Fatalf("THE POINT: the login by %s joined the bound token with proof %q", login.name, wrong)
				}
				if !network_login_proof_waiting(token) {
					t.Fatalf("THE POINT: the login by %s with proof %q spent the identity", login.name, wrong)
				}
			}
			before := signed()
			if w := login.run(token, verifier); w.Code != http.StatusOK || strings.Contains(w.Body.String(), `"mfa"`) || signed() != before+1 {
				t.Fatalf("CONTROL: the login by %s with the proof: %d %s, %d sessions after %d", login.name, w.Code, w.Body.String(), signed(), before)
			}
			if holder() != alice.UID || network_login_proof_waiting(token) {
				t.Errorf("THE POINT: the login by %s did not join the bound token beside its proof", login.name)
			}
		})
	}
}

// TestNetworkLoginProofRefusedBeforeSignup: a login by an emailed code for an
// address with no account, carrying a bound token without its proof or beside
// another verifier, is refused before the code is spent or the account made,
// and the identity waits on; beside its proof the account is made and the
// identity joins it. A carried token naming nothing, or a pending identity
// bound to no challenge, is no reason to refuse.
func TestNetworkLoginProofRefusedBeforeSignup(t *testing.T) {
	network_login_env(t)
	load_core_labels()
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	account := func(address string) string {
		row, _ := users.row("select uid from users where username=?", address)
		return row_string(row, "uid")
	}
	holder := func(subject string) string {
		row, _ := users.row("select user from oauth where provider='bluesky' and subject=?", subject)
		return row_string(row, "user")
	}
	signup := func(address string, token string, proof string) (*httptest.ResponseRecorder, string) {
		code := random_alphanumeric(16)
		sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, address, now()+600)
		return network_login_post(web_login_verify, "/_/auth/verify", map[string]any{"code": code, "network": token, "proof": proof}), code
	}

	verifier := random_alphanumeric(64)
	token := network_login_bound_keep("did:plc:signup", verifier)
	for _, wrong := range []string{"", random_alphanumeric(64)} {
		w, code := signup("new@example.com", token, wrong)
		network_login_proof_refused(t, w, "Bluesky")
		if account("new@example.com") != "" {
			t.Fatalf("THE POINT: the refused login with proof %q made the account", wrong)
		}
		if kept, _ := sessions.exists("select 1 from codes where code=?", code); !kept {
			t.Errorf("THE POINT: the refused login with proof %q spent the emailed code", wrong)
		}
		if holder("did:plc:signup") != "" || !network_login_proof_waiting(token) {
			t.Fatalf("THE POINT: the refused login with proof %q joined or spent the identity", wrong)
		}
	}
	if w, _ := signup("new@example.com", token, verifier); w.Code != http.StatusOK || account("new@example.com") == "" {
		t.Fatalf("CONTROL: the login with the proof: %d %s", w.Code, w.Body.String())
	}
	if holder("did:plc:signup") != account("new@example.com") || network_login_proof_waiting(token) {
		t.Errorf("THE POINT: the login with the proof did not join the identity to the account it made: %q", holder("did:plc:signup"))
	}

	// CONTROL: a token naming nothing signs up as a login without one does.
	if w, _ := signup("unknown@example.com", random_alphanumeric(32), ""); w.Code != http.StatusOK || account("unknown@example.com") == "" {
		t.Errorf("CONTROL: a login carrying a token naming nothing: %d %s", w.Code, w.Body.String())
	}
	// CONTROL: an identity bound to no challenge joins with no proof.
	unbound := network_login_keep(map[string]any{"kind": "bluesky", "subject": "did:plc:unbound", "profile": linked_profile{ID: "did:plc:unbound", Address: "unbound.example", Name: "Unbound"}, "data": map[string]any{"token": "t"}})
	if w, _ := signup("unbound@example.com", unbound, ""); w.Code != http.StatusOK || account("unbound@example.com") == "" {
		t.Fatalf("CONTROL: a login carrying an unbound identity: %d %s", w.Code, w.Body.String())
	}
	if holder("did:plc:unbound") != account("unbound@example.com") {
		t.Errorf("CONTROL: the unbound identity did not join: %q", holder("did:plc:unbound"))
	}
}

// TestNetworkLoginProofCarriedByPasskey: a passkey sign-in carrying a bound
// token without its proof, or beside another verifier, is refused before
// anyone is signed in, and the identity waits on; beside its proof it joins,
// as every other login does.
func TestNetworkLoginProofCarriedByPasskey(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey := passkey_test_kept(t, thread)
	users := db_open("db/users.db")
	users.exec("update users set methods='passkey' where uid='u-passkey'")
	signin := func(token string, proof string) *httptest.ResponseRecorder {
		t.Helper()
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", passkey_test_site+"/_/auth/passkey/begin", nil)
		web_passkey_login_begin(c)
		var begun struct {
			Ceremony string `json:"ceremony"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &begun); err != nil || begun.Ceremony == "" {
			t.Fatalf("sign-in did not begin: %d %s", recorder.Code, recorder.Body.String())
		}
		assertion := passkey_test_assertion(t, passkey, passkey_test_challenge(t, begun.Ceremony), passkey_test_android, "mochi.example", "u-passkey")
		assertion["ceremony"] = begun.Ceremony
		assertion["network"] = token
		assertion["proof"] = proof
		body, _ := json.Marshal(assertion)
		recorder = httptest.NewRecorder()
		c, _ = gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", passkey_test_site+"/_/auth/passkey/finish", strings.NewReader(string(body)))
		web_passkey_login_finish(c)
		return recorder
	}
	holder := func() string {
		row, _ := users.row("select user from oauth where provider='bluesky' and subject='did:plc:boundpasskey'")
		return row_string(row, "user")
	}

	signed := func() int {
		rows, _ := db_open("db/sessions.db").rows("select 1 from sessions where user='u-passkey'")
		return len(rows)
	}

	verifier := random_alphanumeric(64)
	token := network_login_bound_keep("did:plc:boundpasskey", verifier)
	for _, wrong := range []string{"", random_alphanumeric(64)} {
		before := signed()
		network_login_proof_refused(t, signin(token, wrong), "Bluesky")
		if signed() != before {
			t.Errorf("THE POINT: the passkey sign-in with proof %q signed the user in", wrong)
		}
		if holder() != "" || !network_login_proof_waiting(token) {
			t.Fatalf("THE POINT: the passkey sign-in with proof %q joined or spent the bound token", wrong)
		}
	}
	before := signed()
	if w := signin(token, verifier); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "has_identity") || signed() != before+1 {
		t.Fatalf("CONTROL: the passkey sign-in with the proof: %d %s, %d sessions after %d", w.Code, w.Body.String(), signed(), before)
	}
	if holder() != "u-passkey" || network_login_proof_waiting(token) {
		t.Error("THE POINT: the passkey sign-in did not join the bound token beside its proof")
	}
}

// TestNetworkLoginAnswersJoined: a login carrying a pending network identity
// that joins nobody - past its lifetime, already spent, or held by another
// user - still signs the user in, and its answer says joined false, so a
// native app can tell them the account was not added; one that joins answers
// joined true and the account is linked; one carrying none answers no joined
// at all. An emailed code's login and the exchange answer alike, and so does
// a browser's login by its cookie.
func TestNetworkLoginAnswersJoined(t *testing.T) {
	alice := network_login_env(t)
	load_core_labels()
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	signed := func() int {
		rows, _ := sessions.rows("select 1 from sessions where user=?", alice.UID)
		return len(rows)
	}
	holder := func(subject string) string {
		row, _ := users.row("select user from oauth where provider='bluesky' and subject=?", subject)
		return row_string(row, "user")
	}
	linked := func(subject string) bool {
		for _, row := range accounts_network(alice, "bluesky") {
			if data, _ := row["data"].(map[string]any); data["id"] == subject {
				return true
			}
		}
		return false
	}
	// answer fails the test unless w signed alice in, one session more than
	// before, and answers its joined key and whether it has one.
	answer := func(t *testing.T, w *httptest.ResponseRecorder, before int) (any, bool) {
		t.Helper()
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusOK || body["has_identity"] != true || signed() != before+1 {
			t.Fatalf("THE POINT: the login did not sign alice in: %d %s, %d sessions after %d", w.Code, w.Body.String(), signed(), before)
		}
		joined, present := body["joined"]
		return joined, present
	}

	for _, login := range []struct {
		name string
		run  func(body map[string]any, cookies ...*http.Cookie) *httptest.ResponseRecorder
	}{
		{"emailed code", func(body map[string]any, cookies ...*http.Cookie) *httptest.ResponseRecorder {
			code := random_alphanumeric(16)
			sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, alice.Username, now()+600)
			body["code"] = code
			return network_login_post(web_login_verify, "/_/auth/verify", body, cookies...)
		}},
		{"exchange", func(body map[string]any, cookies ...*http.Cookie) *httptest.ResponseRecorder {
			verifier := random_alphanumeric(64)
			code, _ := oauth_mobile_store(oauth_challenge(verifier), map[string]any{"login": alice.UID})
			body["code"] = code
			body["verifier"] = verifier
			return network_login_post(web_oauth_exchange, "/_/auth/oauth/exchange", body, cookies...)
		}},
	} {
		t.Run(login.name, func(t *testing.T) {
			name := strings.ReplaceAll(login.name, " ", "")
			verifier := random_alphanumeric(64)
			carrying := func(token string) map[string]any {
				return map[string]any{"network": token, "proof": verifier}
			}

			// None carried: no joined.
			before := signed()
			if joined, present := answer(t, login.run(map[string]any{}), before); present {
				t.Errorf("THE POINT: the login by %s carrying no identity answered joined %v", login.name, joined)
			}

			// Past its lifetime: signed in, not joined.
			expired := "did:plc:expired" + name
			token := network_login_bound_keep(expired, verifier)
			sessions.exec("update ceremonies set expires=? where id=?", now()-1, token)
			before = signed()
			if joined, present := answer(t, login.run(carrying(token)), before); !present || joined != false {
				t.Errorf("THE POINT: the login by %s carrying an expired identity answered joined %v (present %v), want false", login.name, joined, present)
			}
			if holder(expired) != "" || linked(expired) {
				t.Errorf("the login by %s joined an expired identity", login.name)
			}

			// Waiting: joined, and the account linked.
			live := "did:plc:live" + name
			token = network_login_bound_keep(live, verifier)
			before = signed()
			if joined, present := answer(t, login.run(carrying(token)), before); !present || joined != true {
				t.Errorf("THE POINT: the login by %s carrying a waiting identity answered joined %v (present %v), want true", login.name, joined, present)
			}
			if holder(live) != alice.UID || !linked(live) {
				t.Errorf("THE POINT: the login by %s did not join the waiting identity: held by %q, linked %v", login.name, holder(live), linked(live))
			}

			// Spent by that login, and carried again by the same user, as a
			// login whose answer was lost is sent again: joined, as it was.
			before = signed()
			if joined, present := answer(t, login.run(carrying(token)), before); !present || joined != true {
				t.Errorf("THE POINT: the login by %s carrying an identity it joined already answered joined %v (present %v), want true", login.name, joined, present)
			}

			// Held by another user: signed in, not joined, and left theirs.
			held := "did:plc:held" + name
			users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-root', 'bluesky', ?, 'root@example.com', 1, 'Root', 1)", held)
			token = network_login_bound_keep(held, verifier)
			before = signed()
			if joined, present := answer(t, login.run(carrying(token)), before); !present || joined != false {
				t.Errorf("THE POINT: the login by %s carrying another user's identity answered joined %v (present %v), want false", login.name, joined, present)
			}
			if holder(held) != "u-root" || linked(held) {
				t.Errorf("the login by %s took another user's identity: held by %q, linked %v", login.name, holder(held), linked(held))
			}
		})
	}

	// A browser's login, its pending identity named by its cookie.
	browser := func(subject string) *http.Cookie {
		id := network_login_keep(map[string]any{"kind": "bluesky", "subject": subject, "profile": linked_profile{ID: subject, Address: "browser.example", Name: "Browser"}, "data": map[string]any{"token": "t"}})
		return &http.Cookie{Name: network_login_cookie, Value: id}
	}
	code := func() map[string]any {
		code := random_alphanumeric(16)
		sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, alice.Username, now()+600)
		return map[string]any{"code": code, "join": true}
	}
	before := signed()
	if joined, present := answer(t, network_login_post(web_login_verify, "/_/auth/verify", code(), browser("did:plc:browserlive")), before); !present || joined != true || holder("did:plc:browserlive") != alice.UID {
		t.Errorf("THE POINT: a browser's login by its cookie answered joined %v (present %v), want true", joined, present)
	}
	cookie := browser("did:plc:browserexpired")
	sessions.exec("update ceremonies set expires=? where id=?", now()-1, cookie.Value)
	before = signed()
	if joined, present := answer(t, network_login_post(web_login_verify, "/_/auth/verify", code(), cookie), before); !present || joined != false || holder("did:plc:browserexpired") != "" {
		t.Errorf("THE POINT: a browser's login by an expired cookie answered joined %v (present %v), want false", joined, present)
	}

	// A browser's login that does not ask joins nothing: the identity its
	// cookie names stays unheld, the cookie is cleared, and the answer says
	// nothing of it.
	cookie = browser("did:plc:browserunasked")
	unasked := code()
	delete(unasked, "join")
	before = signed()
	w := network_login_post(web_login_verify, "/_/auth/verify", unasked, cookie)
	if joined, present := answer(t, w, before); present || holder("did:plc:browserunasked") != "" {
		t.Errorf("THE POINT: a browser's login that did not ask joined its cookie's identity: joined %v (present %v), held by %q", joined, present, holder("did:plc:browserunasked"))
	}
	if cleared := cookie_named(w, network_login_cookie); cleared == nil || cleared.Value != "" {
		t.Error("a login that did not ask left the pending cookie")
	}

	// The owner is told of the identity that joined.
	deadline := time.Now().Add(5 * time.Second)
	for !email_already_delivered(alice, alice.Username, "network:bluesky:did:plc:browserlive") {
		if time.Now().After(deadline) {
			t.Fatal("THE POINT: the owner was not mailed when an identity joined their account")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestNetworkLoginNamesNetwork: a login's answer names the network of the
// pending identity it carried where the identity was read, joined or not, so
// a browser whose cookie a later sign-in in another tab replaced can tell the
// account its own tab held was not the one joined; an identity gone names
// none, and a login carrying none says nothing. Each login asks to join, as
// the login page's do while it shows the notice: one that does not joins and
// reports nothing (TestNetworkLoginAnswersJoined).
func TestNetworkLoginNamesNetwork(t *testing.T) {
	alice := network_login_env(t)
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	browser := func(subject string) *http.Cookie {
		id := network_login_keep(map[string]any{"kind": "bluesky", "subject": subject, "profile": linked_profile{ID: subject, Address: "named.example", Name: "Named"}, "data": map[string]any{"token": "t"}})
		return &http.Cookie{Name: network_login_cookie, Value: id}
	}
	login := func(cookies ...*http.Cookie) map[string]any {
		code := random_alphanumeric(16)
		sessions.exec("insert into codes (code, username, expires) values (?, ?, ?)", code, alice.Username, now()+600)
		w := network_login_post(web_login_verify, "/_/auth/verify", map[string]any{"code": code, "join": true}, cookies...)
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusOK {
			t.Fatalf("CONTROL: the login = %d %s", w.Code, w.Body.String())
		}
		return body
	}

	if body := login(); body["network"] != nil {
		t.Errorf("THE POINT: a login carrying nothing named network %v", body["network"])
	}
	if body := login(browser("did:plc:namedlive")); body["joined"] != true || body["network"] != "bluesky" {
		t.Errorf("THE POINT: a joined identity answered joined %v network %v, want true bluesky", body["joined"], body["network"])
	}
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-root', 'bluesky', 'did:plc:namedheld', 'root@example.com', 1, 'Root', 1)")
	if body := login(browser("did:plc:namedheld")); body["joined"] != false || body["network"] != "bluesky" {
		t.Errorf("THE POINT: another user's identity answered joined %v network %v, want false bluesky", body["joined"], body["network"])
	}
	expired := browser("did:plc:namedexpired")
	sessions.exec("update ceremonies set expires=? where id=?", now()-1, expired.Value)
	if body := login(expired); body["joined"] != false || body["network"] != nil {
		t.Errorf("THE POINT: an expired identity answered joined %v network %v, want false and none", body["joined"], body["network"])
	}

	// A login carrying two, a browser's cookie and an app's token, of which
	// one did not join: the answer names that one, whichever came last.
	users.exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-root', 'bluesky', 'did:plc:namedboth', 'root@example.com', 1, 'Root', 1)")
	cookie := browser("did:plc:namedboth")
	verifier := "verifier-named-both-0123456789abcdefghijklmnop"
	token := network_login_keep(map[string]any{"kind": "mastodon", "subject": "https://both.example/@both", "profile": linked_profile{ID: "https://both.example/@both", Address: "@both@both.example", Name: "Both"}, "data": map[string]any{"token": "t"}, "challenge": oauth_challenge(verifier)})
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(cookie)
	c.Set("network_login_join", true)
	c.Set("network_login", token)
	c.Set("network_login_proof", verifier)
	network_login_apply(c, alice)
	if row, _ := sessions.row("select user from ceremonies where id=?", token); row == nil || row_string(row, "user") != alice.UID {
		t.Fatal("CONTROL: the token's identity did not join")
	}
	if joined, _ := c.Get("network_login_joined"); joined != false || c.GetString("network_login_network") != "bluesky" {
		t.Errorf("THE POINT: a login whose cookie's identity did not join and whose token's did was answered joined %v network %q, want false bluesky", joined, c.GetString("network_login_network"))
	}
}

// TestNetworkLoginRedirect: a browser's login made by redirect, with no
// answer to say what became of a pending identity it carried, goes by the
// login page with its target and the identity's network, as missed where it
// was not joined ("network" where its network was not read) and as joined
// where it was, for the page to compare with the network its tab held; one
// that carried nothing goes straight to its target, and one for a user with
// no identity yet leaves the target to the login page, which sends them to
// choose one at the login app's identity step.
func TestNetworkLoginRedirect(t *testing.T) {
	alice := network_login_env(t)
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-root', 'bluesky', 'did:plc:redirectheld', 'root@example.com', 1, 'Root', 1)")
	browser := func(subject string) *http.Cookie {
		id := network_login_keep(map[string]any{"kind": "bluesky", "subject": subject, "profile": linked_profile{ID: subject, Address: "redirect.example", Name: "Redirect"}, "data": map[string]any{"token": "t"}})
		return &http.Cookie{Name: network_login_cookie, Value: id}
	}
	// A provider sign-in begun with join, as the login page begins each one
	// while it shows the notice (web_oauth_begin), joins the cookie's identity.
	login := func(join bool, user *User, target string, cookies ...*http.Cookie) string {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "http://example.com/_/auth/oauth/google/callback", nil)
		for _, cookie := range cookies {
			c.Request.AddCookie(cookie)
		}
		if join {
			c.Set("network_login_join", true)
		}
		auth_redirect_login(c, user, target)
		if w.Code != http.StatusFound {
			t.Fatalf("CONTROL: the login answered %d", w.Code)
		}
		return w.Header().Get("Location")
	}
	redirect := func(user *User, target string, cookies ...*http.Cookie) string {
		return login(true, user, target, cookies...)
	}

	if to := redirect(alice, "/feeds/"); to != "/feeds/" {
		t.Errorf("THE POINT: a login carrying nothing went to %q", to)
	}
	// One begun without join joins nothing and goes straight to its target,
	// the cookie's identity left unheld.
	if to := login(false, alice, "/feeds/", browser("did:plc:redirectunasked")); to != "/feeds/" {
		t.Errorf("THE POINT: a login that did not ask went to %q, want /feeds/", to)
	}
	if row, _ := db_open("db/users.db").row("select user from oauth where provider='bluesky' and subject='did:plc:redirectunasked'"); row != nil {
		t.Errorf("THE POINT: a login that did not ask joined its cookie's identity to %v", row["user"])
	}
	want := app_login_route("") + "?joined=bluesky&redirect=" + url.QueryEscape("/feeds/")
	if to := redirect(alice, "/feeds/", browser("did:plc:redirectlive")); to != want {
		t.Errorf("THE POINT: a login that joined its identity went to %q, want %q", to, want)
	}
	want = app_login_route("") + "?missed=bluesky&redirect=" + url.QueryEscape("/feeds/")
	if to := redirect(alice, "/feeds/", browser("did:plc:redirectheld")); to != want {
		t.Errorf("THE POINT: a login that did not join its identity went to %q, want %q", to, want)
	}
	if to := redirect(alice, app_login_route("identity"), browser("did:plc:redirectheld")); to != app_login_route("")+"?missed=bluesky" {
		t.Errorf("THE POINT: a login for the identity step that did not join its identity went to %q", to)
	}
	expired := browser("did:plc:redirectexpired")
	db_open("db/sessions.db").exec("update ceremonies set expires=? where id=?", now()-1, expired.Value)
	want = app_login_route("") + "?missed=network&redirect=" + url.QueryEscape("/feeds/")
	if to := redirect(alice, "/feeds/", expired); to != want {
		t.Errorf("THE POINT: a login whose identity had lapsed went to %q, want %q", to, want)
	}
	// A user with no identity yet goes to the login app's identity step,
	// wherever the login app is.
	setting_set("login_app", "signin")
	bob, reason := user_create("bob@example.com")
	if bob == nil {
		t.Fatalf("CONTROL: user_create: %s", reason)
	}
	if to := redirect(bob, ""); to != "/signin/identity" {
		t.Errorf("THE POINT: a user with no identity went to %q, want /signin/identity", to)
	}
}

// TestNetworkLoginCookieOutlivesIdentity: the browser keeps the cookie naming
// a pending identity past the identity's own lifetime, so a login made after
// the identity lapsed still carries it and is answered that it was not
// joined; the identity's own lifetime decides whether it joins.
func TestNetworkLoginCookieOutlivesIdentity(t *testing.T) {
	network_login_env(t)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://example.com/_/auth/oauth/bluesky/callback", nil)
	network_login_set(c, "pending")
	var age int
	for _, cookie := range w.Result().Cookies() {
		if strings.HasSuffix(cookie.Name, network_login_cookie) && cookie.Value == "pending" {
			age = cookie.MaxAge
		}
	}
	if age != network_login_lifetime+network_login_grace {
		t.Errorf("THE POINT: the cookie lives %d seconds, want the identity's %d and the grace's %d", age, network_login_lifetime, network_login_grace)
	}
}

// TestNetworkLoginJoinedAgain: a login whose answer its client never heard,
// sent again carrying the same identity, is answered joined, as the identity
// is the same user's already; another user carrying it is not, and what is
// kept of the joined identity holds no credential.
func TestNetworkLoginJoinedAgain(t *testing.T) {
	alice := network_login_env(t)
	sessions := db_open("db/sessions.db")
	id := network_login_keep(map[string]any{"kind": "bluesky", "subject": "did:plc:again", "profile": linked_profile{ID: "did:plc:again", Address: "again.example", Name: "Again"}, "data": map[string]any{"token": "secret"}})
	if joined, network := network_login_join(alice, id, ""); !joined || network != "bluesky" {
		t.Fatalf("CONTROL: the first login joined %v %q", joined, network)
	}
	if joined, network := network_login_join(alice, id, ""); !joined || network != "bluesky" {
		t.Errorf("THE POINT: the same user's login sent again was answered joined %v %q, want true bluesky", joined, network)
	}
	other := &User{UID: "u-other", Username: "other@example.com"}
	if joined, _ := network_login_join(other, id, ""); joined {
		t.Error("THE POINT: another user carrying the joined identity was answered joined")
	}
	row, _ := sessions.row("select data from ceremonies where id=?", id)
	if strings.Contains(row_string(row, "data"), "secret") {
		t.Errorf("THE POINT: what is kept of the joined identity holds its credential: %s", row_string(row, "data"))
	}

	// The record lasts as the cookie naming the identity does: a login sent
	// again after the identity's own lifetime, within the cookie's, is
	// answered joined still.
	sessions.exec("update ceremonies set expires=expires-? where id=?", network_login_lifetime, id)
	if joined, network := network_login_join(alice, id, ""); !joined || network != "bluesky" {
		t.Errorf("THE POINT: the same user's login sent again past the identity's lifetime was answered joined %v %q, want true bluesky", joined, network)
	}

	// An identity claimed by a login that never joined it (one that failed
	// between the claim and the join) is no record of a join.
	claimed := network_login_keep(map[string]any{"kind": "bluesky", "subject": "did:plc:claimedonly", "profile": linked_profile{ID: "did:plc:claimedonly", Address: "claimed.example", Name: "Claimed"}, "data": map[string]any{"token": "t"}})
	sessions.exec("update ceremonies set user=?, data=? where id=?", alice.UID, json_encode(map[string]any{"kind": "bluesky"}), claimed)
	if joined, _ := network_login_join(alice, claimed, ""); joined {
		t.Error("THE POINT: an identity claimed but never joined was answered joined")
	}

	// One another user holds joins nobody, and is not the claimer's when
	// carried again.
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values ('u-root', 'bluesky', 'did:plc:heldagain', 'root@example.com', 1, 'Root', 1)")
	held := network_login_keep(map[string]any{"kind": "bluesky", "subject": "did:plc:heldagain", "profile": linked_profile{ID: "did:plc:heldagain", Address: "held.example", Name: "Held"}, "data": map[string]any{"token": "t"}})
	if joined, _ := network_login_join(alice, held, ""); joined {
		t.Fatal("CONTROL: another user's identity joined")
	}
	if joined, _ := network_login_join(alice, held, ""); joined {
		t.Error("THE POINT: another user's identity, carried again, was answered joined")
	}
}
