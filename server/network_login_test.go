// Mochi server: Signing in with an account on another network - tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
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

	// The methods list offers Mastodon; Bluesky only with a configured domain.
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://example.com/_/auth/methods", nil)
	web_auth_methods(c)
	var methods struct {
		OAuth map[string]bool `json:"oauth"`
	}
	json.Unmarshal(w.Body.Bytes(), &methods)
	if !methods.OAuth["mastodon"] {
		t.Error("the methods do not offer Mastodon")
	}
	if methods.OAuth["bluesky"] != (bluesky_client_base() != "") {
		t.Errorf("bluesky offered = %v with client base %q", methods.OAuth["bluesky"], bluesky_client_base())
	}

	begin := func() (string, *http.Cookie) {
		w := network_login_begin_request("mastodon", `{"server":"`+host+`","target":"/feeds/"}`)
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

	// The login that follows joins the identity to the user it proves.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(pending)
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
	if left, _ := db_open("db/sessions.db").exists("select 1 from ceremonies where type='network_login' and id=?", pending.Value); left {
		t.Error("the pending identity was not spent")
	}
	// Presenting the spent cookie again changes nothing.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/verify", nil)
	c.Request.AddCookie(pending)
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
	fake.lock.Lock()
	registrations := fake.registrations
	fake.lock.Unlock()
	if registrations != 1 {
		t.Errorf("%d registrations on the server, want 1", registrations)
	}

	// Without the development switch the provider is unknown to the sign-in.
	networks_development = false
	if w := network_login_begin_request("mastodon", `{"server":"`+host+`"}`); w.Code != http.StatusNotFound {
		t.Errorf("begin with the switch off: %d", w.Code)
	}
	networks_development = true
	// A link or a native sign-in is not begun here.
	if w := network_login_begin_request("mastodon", `{"server":"`+host+`","link":true}`); w.Code != http.StatusNotFound {
		t.Errorf("begin as a link: %d", w.Code)
	}
	if w := network_login_begin_request("mastodon", `{"server":"`+host+`","mode":"mobile","scheme":"mochi","challenge":"`+strings.Repeat("c", 43)+`"}`); w.Code != http.StatusNotFound {
		t.Errorf("begin as a native app: %d", w.Code)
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
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	sessions.exec("create table if not exists verifications (oauth integer not null, user text not null, last integer not null, primary key (oauth, user))")
	sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', primary key (user, code))")
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	// The browser whose session begins every step-up here, and another live
	// session of the same user.
	browser := &http.Cookie{Name: "session", Value: login_create(alice.UID, "", "")}
	stranger := &http.Cookie{Name: "session", Value: login_create(alice.UID, "", "")}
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

	// A server that cannot be reached is a translated refusal, not a failure
	// the administrator is mailed about.
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, 'mastodon', 'http://127.0.0.1:1/@alice', ?, 1, 'Alice', ?)", alice.UID, alice.Username, now())
	if _, err := begin(challenge()); !refused(err, "errors.provider_unavailable", "") {
		t.Errorf("a step-up through an unreachable server = %v", err)
	}
}
