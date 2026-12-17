// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atcrypto"
	atrepo "github.com/bluesky-social/indigo/atproto/repo"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// An xrpc_feeds fake stands in for the feeds app: it records each write it
// is told of.
type xrpc_feeds struct {
	lock    sync.Mutex
	written []Map
}

func (f *xrpc_feeds) call(s *xrpc_session, a *App, function string, args Map) (any, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if function == "atproto/written" {
		f.written = append(f.written, args)
	}
	return map[string]any{}, nil
}

// last is the last write the fake was told of.
func (f *xrpc_feeds) last(t *testing.T) Map {
	t.Helper()
	f.lock.Lock()
	defer f.lock.Unlock()
	if len(f.written) == 0 {
		t.Fatal("no write was mirrored")
	}
	return f.written[len(f.written)-1]
}

// count is how many writes the fake was told of.
func (f *xrpc_feeds) count() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return len(f.written)
}

// create_xrpc_test_env is alice with her hosted Bluesky account b1, its
// identity and repository, the home feed "feed1", the sign-in tables, the
// fake feeds app, and the fake index.
func create_xrpc_test_env(t *testing.T) (*User, *xrpc_feeds, *appview_fake, *plc_fake) {
	t.Helper()
	alice, view, plc := create_appview_test_env(t)
	users := db_open("db/users.db")
	users.exec("create table if not exists tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	db_open("db/sessions.db").exec("create table if not exists accesses (hash text primary key not null, user text not null, used integer not null default 0)")
	row := account_hosted_get(alice, "b1")
	data := account_data(row)
	data["home"] = "feed1"
	db_user(alice, "user").account_set("b1", map[string]any{"data": json_encode(data)})

	fake := &xrpc_feeds{}
	saved_caller, saved_notify := xrpc_caller, xrpc_notify
	xrpc_caller = fake.call
	// Two apps declare the function, as a development copy of feeds beside
	// the installed one does; one of them keeps the posts.
	apps_lock.Lock()
	apps["feeds1"] = &App{id: "feeds1", internal: &AppVersion{Services: []string{"feeds"}, Functions: map[string]AppFunction{"atproto/written": {Function: "function_atproto_written"}}}}
	apps["feeds2"] = &App{id: "feeds2", internal: &AppVersion{Services: []string{"feeds"}, Functions: map[string]AppFunction{"atproto/written": {Function: "function_atproto_written"}}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		xrpc_caller, xrpc_notify = saved_caller, saved_notify
		apps_lock.Lock()
		delete(apps, "feeds1")
		delete(apps, "feeds2")
		apps_lock.Unlock()
	})
	return alice, fake, view, plc
}

// xrpc_call drives one request to the data server at example.com, with a
// bearer token where one is given, and decodes the JSON answer.
func xrpc_call(t *testing.T, method string, name string, token string, body any, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	var reader *bytes.Reader
	switch b := body.(type) {
	case nil:
		reader = bytes.NewReader(nil)
	case []byte:
		reader = bytes.NewReader(b)
	default:
		reader = bytes.NewReader([]byte(json_encode(b)))
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(method, "https://example.com/xrpc/"+name, reader)
	c.Request.Host = "example.com"
	if _, raw := body.([]byte); !raw && body != nil {
		c.Request.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		c.Request.Header.Set("Authorization", "Bearer "+token)
	}
	for key, value := range headers {
		if key == "Host" {
			c.Request.Host = value
			continue
		}
		c.Request.Header.Set(key, value)
	}
	if !atproto_route(c) {
		t.Fatalf("%s %s was not answered", method, name)
	}
	var answer map[string]any
	json.Unmarshal(w.Body.Bytes(), &answer)
	return w, answer
}

// xrpc_signin signs alice's account in the old way, with a minted password.
func xrpc_signin(t *testing.T, alice *User) (string, string) {
	t.Helper()
	password := password_mint(alice, "b1", "bluesky", "Phone")
	w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": password}, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("createSession = %d %s", w.Code, w.Body.String())
	}
	access, _ := answer["accessJwt"].(string)
	refresh, _ := answer["refreshJwt"].(string)
	return access, refresh
}

// xrpc_grant gives alice's account b1 a sign-in holding scopes: an OAuth
// client's, where one is named, else one made with no password.
func xrpc_grant(t *testing.T, alice *User, client string, scopes ...string) string {
	t.Helper()
	token := "mochi-" + uid()
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, created, kind, client, account, network) values (?, ?, '', 'Client', ?, ?, ?, ?, 'b1', 'bluesky')", token_hash(token), alice.UID, json_encode(scopes), now(), token_signin, client)
	return token
}

// xrpc_client is the OAuth client the grants in these tests are made to.
const xrpc_client = "https://app.example/client-metadata.json"

// xrpc_claims decodes a JWT's claims.
func xrpc_claims(t *testing.T, token string) map[string]any {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token %q is not a JWT", token)
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]any
	if err := json.Unmarshal(data, &claims); err != nil {
		t.Fatal(err)
	}
	return claims
}

// TestXrpcPasswordRevoked: revoking the minted password a Bluesky app signed
// in with ends its session, renewed or not: neither the access token nor the
// refresh token works, and the password signs in no more. A session made with
// the account's other password goes on.
func TestXrpcPasswordRevoked(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	phone := password_mint(alice, "b1", "bluesky", "Phone")
	tablet := password_mint(alice, "b1", "bluesky", "Tablet")
	session := func(password string) (string, string) {
		t.Helper()
		w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": password}, nil)
		if w.Code != http.StatusOK {
			t.Fatalf("createSession = %d %s", w.Code, w.Body.String())
		}
		return answer["accessJwt"].(string), answer["refreshJwt"].(string)
	}
	_, refresh := session(phone)
	w, answer := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("refreshSession = %d %s", w.Code, w.Body.String())
	}
	access, refresh := answer["accessJwt"].(string), answer["refreshJwt"].(string)
	other, _ := session(tablet)

	token_delete(token_hash(phone))
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code == http.StatusOK {
		t.Error("THE POINT: a renewed session outlived the password it was made with")
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil); w.Code == http.StatusOK {
		t.Error("THE POINT: the session's refresh token renewed it after its password was revoked")
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": phone}, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("the revoked password signed in: %d", w.Code)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", other, nil, nil); w.Code != http.StatusOK {
		t.Errorf("the other password's session ended: %d", w.Code)
	}

	// A session whose password went while it was being renewed renews no
	// more, and leaves nothing behind.
	_, stale := session(tablet)
	db_open("db/users.db").exec("update tokens set password='gone' where refresh=?", token_hash(stale))
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.refreshSession", stale, nil, nil); w.Code == http.StatusOK {
		t.Error("THE POINT: a session renewed under a password revoked meanwhile")
	}
	users := db_open("db/users.db")
	if n := users.integer("select count(*) from tokens where password='gone'"); n != 0 {
		t.Errorf("THE POINT: %d sessions outlived the password revoked while they were renewed", n)
	}

	// Revoked after the sign-in read the password and before it was written.
	racing := password_mint(alice, "b1", "bluesky", "Racing")
	saved := password_read
	password_read = func(hash string) { token_delete(hash) }
	t.Cleanup(func() { password_read = saved })
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": racing}, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: a session whose password was revoked while it was made = %d", w.Code)
	}
	if n := users.integer("select count(*) from tokens where password=?", token_hash(racing)); n != 0 {
		t.Errorf("THE POINT: %d sessions outlived the password revoked while they were made", n)
	}
}

// TestXrpcResolveHandleElsewhere: a handle elsewhere is resolved for an app
// signed in to an account here, and kept, so asking again reaches the network
// no more, after a failure too. Nothing else reaches the network: a token
// that does not verify is refused, a request without one is told the handle
// is not found, as is a string not shaped as a handle and a handle on a
// domain the account's user blocks. A handle here is answered to anyone.
func TestXrpcResolveHandleElsewhere(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	db_user(alice, "user").exec("insert into blocks (domain, created) values ('blocked.example', 1)")
	bob := "did:plc:" + strings.Repeat("b", 24)
	saved := resolve_fetch
	var fetches []string
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if !strings.HasSuffix(address, "/.well-known/atproto-did") {
			return saved(ctx, address, accept)
		}
		fetches = append(fetches, address)
		if address == network_scheme+"bob.remote.example/.well-known/atproto-did" || address == network_scheme+"blocked.example/.well-known/atproto-did" {
			return []byte(bob), nil
		}
		if address == network_scheme+"busy.remote.example/.well-known/atproto-did" {
			return nil, &resolve_refusal{Status: http.StatusServiceUnavailable}
		}
		return nil, &resolve_refusal{Status: http.StatusNotFound}
	}
	t.Cleanup(func() { resolve_fetch = saved })
	ask := func(handle string, token string) (int, map[string]any) {
		w, answer := xrpc_call(t, "GET", "com.atproto.identity.resolveHandle?handle="+url.QueryEscape(handle), token, nil, nil)
		return w.Code, answer
	}

	if code, answer := ask("bob.remote.example", ""); code != http.StatusBadRequest || answer["error"] != "HandleNotFound" {
		t.Errorf("a handle elsewhere without a token = %d %v", code, answer)
	}
	if code, answer := ask("bob.remote.example", "junk"); code != http.StatusUnauthorized || answer["error"] != "InvalidToken" {
		t.Errorf("THE POINT: a handle elsewhere with a token that does not verify = %d %v", code, answer)
	}
	if len(fetches) != 0 {
		t.Fatalf("THE POINT: requests not signed in reached the network: %v", fetches)
	}
	for round := 1; round <= 2; round++ {
		if code, answer := ask("bob.remote.example", access); code != http.StatusOK || answer["did"] != bob {
			t.Errorf("round %d: a handle elsewhere for a signed-in app = %d %v", round, code, answer)
		}
	}
	if len(fetches) != 1 {
		t.Errorf("THE POINT: asked twice, the handle was fetched %d times, want once", len(fetches))
	}
	for round := 1; round <= 2; round++ {
		if code, answer := ask("nobody.remote.example", access); code != http.StatusBadRequest || answer["error"] != "HandleNotFound" {
			t.Errorf("round %d: a handle that does not resolve = %d %v", round, code, answer)
		}
	}
	if len(fetches) != 2 {
		t.Errorf("THE POINT: a failed handle asked twice made %d fetches in all, want 2: %v", len(fetches), fetches)
	}
	if code, _ := ask("busy.remote.example", access); code != http.StatusBadRequest {
		t.Errorf("a handle whose server is busy = %d", code)
	}
	if entry := resolve_handles["busy.remote.example"]; entry.expires.After(time.Now().Add(resolve_cache_transient)) {
		t.Errorf("THE POINT: a failure that may pass is kept until %v, past the transient minute", entry.expires)
	}
	fetches = fetches[:2]
	for _, handle := range []string{"bob.remote.example/any/path?x=", "bob@remote.example", "blocked.example"} {
		if code, answer := ask(handle, access); code != http.StatusBadRequest || answer["error"] != "HandleNotFound" {
			t.Errorf("%q = %d %v", handle, code, answer)
		}
	}
	if len(fetches) != 2 {
		t.Errorf("THE POINT: a malformed or blocked handle reached the network: %v", fetches)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	if code, answer := ask("alice.example.com", ""); code != http.StatusOK || answer["did"] != did {
		t.Errorf("a handle here without a token = %d %v", code, answer)
	}
}

// TestXrpcDomainsApart: a session is taken only at its account's data
// server: through another host the server answers for, its token is refused
// as one never given, expired or not, and it is neither renewed nor ended
// there.
func TestXrpcDomainsApart(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, refresh := xrpc_signin(t, alice)
	elsewhere := map[string]string{"Host": "other.example"}
	if w, answer := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("the session at its data server = %d %v", w.Code, answer)
	}
	unknown, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", "made.up.token", nil, elsewhere)
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, elsewhere); w.Code != http.StatusUnauthorized || w.Body.String() != unknown.Body.String() {
		t.Errorf("THE POINT: the session through another host = %d %s, as one never given: %s", w.Code, w.Body.String(), unknown.Body.String())
	}
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, elsewhere); w.Code != http.StatusBadRequest || answer["error"] != "ExpiredToken" {
		t.Errorf("THE POINT: renewing through another host = %d %v", w.Code, answer)
	}
	w, renewed := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("THE POINT: renewing at the data server, after another host refused it = %d %v", w.Code, renewed)
	}
	access = renewed["accessJwt"].(string)
	xrpc_call(t, "POST", "com.atproto.server.deleteSession", access, nil, elsewhere)
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code != http.StatusOK {
		t.Errorf("THE POINT: ending the session through another host ended it: %d", w.Code)
	}
	db_open("db/users.db").exec("update tokens set expires=? where hash=?", now()-1, token_hash(access))
	if _, answer := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); answer["error"] != "ExpiredToken" {
		t.Fatalf("an expired session at its data server = %v", answer)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, elsewhere); w.Code != http.StatusUnauthorized || w.Body.String() != unknown.Body.String() {
		t.Errorf("THE POINT: an expired session through another host = %d %s", w.Code, w.Body.String())
	}

	// With the data server set elsewhere for development, the account is
	// reached there, and not on its own domain.
	saved := atproto_endpoint_override
	atproto_endpoint_override = "http://localhost:8081/"
	t.Cleanup(func() { atproto_endpoint_override = saved })
	development := map[string]string{"Host": "localhost:8081"}
	password := password_mint(alice, "b1", "bluesky", "Development")
	w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": password}, development)
	if w.Code != http.StatusOK {
		t.Fatalf("THE POINT: signing in at the development data server = %d %v", w.Code, answer)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", answer["accessJwt"].(string), nil, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: the session on the account's own domain, its data server set elsewhere = %d", w.Code)
	}
}

// TestXrpcSession: an app signs in with the account's handle and a minted
// password, and is given tokens a client reads as JWTs naming the account
// and when they expire; the access token reads the session, a wrong password
// is refused, refreshing ends the old tokens and gives new ones, and deleting
// the session ends it.
func TestXrpcSession(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))

	if w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": "mochi-wrong"}, nil); w.Code != http.StatusUnauthorized || answer["error"] != "AuthenticationRequired" {
		t.Errorf("a wrong password = %d %v", w.Code, answer)
	}
	access, refresh := xrpc_signin(t, alice)
	claims := xrpc_claims(t, access)
	if claims["sub"] != did || claims["scope"] != "com.atproto.access" || claims["aud"] != "did:web:example.com" {
		t.Errorf("access claims = %v", claims)
	}
	if exp, _ := claims["exp"].(float64); int64(exp) <= now() || int64(exp) > now()+xrpc_access_lifetime {
		t.Errorf("access exp = %v", claims["exp"])
	}
	if xrpc_claims(t, refresh)["scope"] != "com.atproto.refresh" {
		t.Error("the refresh token is not one")
	}
	// Through another of the server's hosts the account is not one to sign
	// in to, as with a wrong password, so the two hosts do not show they are
	// served together.
	other := password_mint(alice, "b1", "bluesky", "Other")
	if looked := sought(func() {
		if w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": other}, map[string]string{"Host": "other.example"}); w.Code != http.StatusUnauthorized || answer["error"] != "AuthenticationRequired" {
			t.Errorf("THE POINT: createSession through another host = %d %v", w.Code, answer)
		}
	}); looked != 0 {
		t.Errorf("THE POINT: a handle on another domain was looked up %d times before it was refused", looked)
	}
	if looked := sought(func() {
		xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": other + "x"}, nil)
	}); looked == 0 {
		t.Error("CONTROL: a handle on the account's domain was not looked up")
	}

	w, answer := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil)
	if w.Code != http.StatusOK || answer["did"] != did || answer["handle"] != "alice.example.com" || answer["active"] != true {
		t.Fatalf("getSession = %d %v", w.Code, answer)
	}
	document, _ := answer["didDoc"].(map[string]any)
	if document == nil || document["id"] != did {
		t.Errorf("didDoc = %v", answer["didDoc"])
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", refresh, nil, nil); w.Code == http.StatusOK {
		t.Error("the refresh token reads the session")
	}

	w, answer = xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("refreshSession = %d %s", w.Code, w.Body.String())
	}
	renewed, _ := answer["accessJwt"].(string)
	again, _ := answer["refreshJwt"].(string)
	if renewed == "" || renewed == access || again == refresh {
		t.Fatalf("refreshSession answered %v", answer)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code == http.StatusOK {
		t.Error("the old access token outlived the refresh")
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil); w.Code == http.StatusOK {
		t.Error("the old refresh token refreshed again")
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", renewed, nil, nil); w.Code != http.StatusOK {
		t.Errorf("the renewed token = %d", w.Code)
	}

	// An expired token is told apart from one never given.
	db_open("db/users.db").exec("update tokens set expires=? where hash=?", now()-1, token_hash(renewed))
	if w, answer := xrpc_call(t, "GET", "com.atproto.server.getSession", renewed, nil, nil); w.Code != http.StatusBadRequest || answer["error"] != "ExpiredToken" {
		t.Errorf("an expired token = %d %v", w.Code, answer)
	}
	db_open("db/users.db").exec("update tokens set expires=? where hash=?", now()+60, token_hash(renewed))

	// A handle is kept for good, and the app is told so, not sent to Mochi.
	if w, answer := xrpc_call(t, "POST", "com.atproto.identity.updateHandle", renewed, map[string]any{"handle": "other.example.com"}, nil); w.Code != http.StatusBadRequest || answer["message"] != "A handle on this server cannot be changed" {
		t.Errorf("THE POINT: a handle change = %d %v", w.Code, answer)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deleteSession", again, nil, nil); w.Code != http.StatusOK {
		t.Errorf("deleteSession = %d", w.Code)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", renewed, nil, nil); w.Code == http.StatusOK {
		t.Error("the session outlived its deletion")
	}

	// A handle on a domain the user runs signs in as one on the server's.
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('own.example', 'sky', ?, 'handle', 1)", alice.UID)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b9', 'bluesky', '', 'sky.own.example', ?, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "sky", "domain": "own.example", "did": "did:plc:skyskyskyskyskyskyskysky"}))
	password := password_mint(alice, "b9", "bluesky", "Tablet")
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "sky.own.example", "password": password}, map[string]string{"Host": "own.example"}); w.Code != http.StatusOK || answer["did"] != "did:plc:skyskyskyskyskyskyskysky" {
		t.Errorf("signing in on the user's own domain = %d %v", w.Code, answer)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": password}, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("one account's password signed in to another: %d", w.Code)
	}
}

// TestXrpcRecords: an app writes, changes and deletes records of any type in
// the account's repository, each in a commit relays can verify, and each told
// to the feeds app with the record (a deleted one's last content); a write
// to another repository, a record of the wrong type, a stale swap or a
// token that may not write is refused; applyWrites makes several writes in
// one commit; a follow record keeps the following row the apps read.
func TestXrpcRecords(t *testing.T) {
	alice, feeds, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)

	post := map[string]any{"$type": "app.bsky.feed.post", "text": "From an app", "createdAt": "2026-10-20T00:00:00Z"}
	w, answer := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "record": post}, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("createRecord = %d %s", w.Code, w.Body.String())
	}
	uri, _ := answer["uri"].(string)
	rkey := uri[strings.LastIndex(uri, "/")+1:]
	if !strings.HasPrefix(uri, "at://"+did+"/app.bsky.feed.post/") || answer["cid"] == "" {
		t.Fatalf("createRecord answered %v", answer)
	}
	if id, record := repository_record(alice, "b1", "app.bsky.feed.post", rkey); id != answer["cid"] || record["text"] != "From an app" {
		t.Errorf("the record held = %s %v", id, record)
	}
	commit := atproto_commit_event(t)
	if len(commit.Ops) != 1 || commit.Ops[0].Action != "create" || commit.Ops[0].Path != "app.bsky.feed.post/"+rkey {
		t.Errorf("commit ops = %+v", commit.Ops)
	}
	told := feeds.last(t)
	if told["action"] != "create" || told["collection"] != "app.bsky.feed.post" || told["rkey"] != rkey || told["uri"] != uri || told["home"] != "feed1" || told["account"] != "b1" {
		t.Errorf("mirrored = %v", told)
	}
	if feeds.count() != 1 {
		t.Errorf("the record was mirrored %d times, want once", feeds.count())
	}
	if record, _ := told["record"].(map[string]any); record["text"] != "From an app" {
		t.Errorf("mirrored record = %v", told["record"])
	}

	// A record of any type is kept, and one that is not the collection's
	// type is refused.
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "com.example.note", "record": map[string]any{"body": "Anything"}}, nil); w.Code != http.StatusOK {
		t.Errorf("a record of another type = %d %s", w.Code, w.Body.String())
	}
	before := feeds.count()
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "record": map[string]any{"$type": "app.bsky.feed.like"}}, nil); w.Code != http.StatusBadRequest {
		t.Errorf("a record of the wrong type = %d", w.Code)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": "did:plc:bobbobbobbobbobbobbobbob", "collection": "app.bsky.feed.post", "record": post}, nil); w.Code != http.StatusBadRequest {
		t.Errorf("a write to another repository = %d", w.Code)
	}
	if feeds.count() != before {
		t.Error("a refused write was mirrored")
	}

	// A token that may only read cannot write.
	reader := "mochi-" + uid()
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, created, kind, account, network) values (?, ?, '', 'Reader', ?, ?, ?, 'b1', 'bluesky')", token_hash(reader), alice.UID, json_encode([]string{"atproto"}), now(), token_signin)
	if w, answer := xrpc_call(t, "POST", "com.atproto.repo.createRecord", reader, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "record": post}, nil); w.Code != http.StatusForbidden || answer["error"] != "InsufficientScope" {
		t.Errorf("a read-only token wrote: %d %v", w.Code, answer)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", reader, nil, nil); w.Code != http.StatusOK {
		t.Errorf("a read-only token cannot read: %d", w.Code)
	}

	// Changing the record: a stale swap is refused, the right one writes.
	changed := map[string]any{"$type": "app.bsky.feed.post", "text": "Changed in the app", "createdAt": "2026-10-20T00:00:00Z"}
	if w, answer := xrpc_call(t, "POST", "com.atproto.repo.putRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": rkey, "record": changed, "swapRecord": "bafystale"}, nil); w.Code != http.StatusBadRequest || answer["error"] != "InvalidSwap" {
		t.Errorf("a stale swap = %d %v", w.Code, answer)
	}
	cid, _ := repository_record(alice, "b1", "app.bsky.feed.post", rkey)
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.putRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": rkey, "record": changed, "swapRecord": cid}, nil); w.Code != http.StatusOK {
		t.Fatalf("putRecord = %d %s", w.Code, w.Body.String())
	}
	if _, record := repository_record(alice, "b1", "app.bsky.feed.post", rkey); record["text"] != "Changed in the app" {
		t.Errorf("the changed record = %v", record)
	}
	if commit := atproto_commit_event(t); len(commit.Ops) != 1 || commit.Ops[0].Action != "update" {
		t.Errorf("update commit ops = %+v", commit.Ops)
	}
	if told := feeds.last(t); told["action"] != "update" || told["uri"] != uri {
		t.Errorf("mirrored update = %v", told)
	}

	// Deleting it tells the feeds app what the record said.
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.deleteRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": rkey}, nil); w.Code != http.StatusOK {
		t.Fatalf("deleteRecord = %d %s", w.Code, w.Body.String())
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", rkey); id != "" {
		t.Error("the deleted record is still held")
	}
	if commit := atproto_commit_event(t); len(commit.Ops) != 1 || commit.Ops[0].Action != "delete" {
		t.Errorf("delete commit ops = %+v", commit.Ops)
	}
	told = feeds.last(t)
	if record, _ := told["record"].(map[string]any); told["action"] != "delete" || record["text"] != "Changed in the app" {
		t.Errorf("mirrored delete = %v", told)
	}
	before = feeds.count()
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.deleteRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": rkey}, nil); w.Code != http.StatusOK || feeds.count() != before {
		t.Errorf("deleting it again = %d, mirrored %d", w.Code, feeds.count()-before)
	}

	// Several writes in one commit.
	events := len(stream_events(t, 0))
	w, answer = xrpc_call(t, "POST", "com.atproto.repo.applyWrites", access, map[string]any{"repo": did, "writes": []any{
		map[string]any{"$type": "com.atproto.repo.applyWrites#create", "collection": "app.bsky.feed.post", "value": map[string]any{"text": "First", "createdAt": "2026-10-20T00:00:00Z"}},
		map[string]any{"$type": "com.atproto.repo.applyWrites#create", "collection": "app.bsky.graph.follow", "rkey": "3follow", "value": map[string]any{"subject": "did:plc:bobbobbobbobbobbobbobbob", "createdAt": "2026-10-20T00:00:00Z"}},
	}}, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("applyWrites = %d %s", w.Code, w.Body.String())
	}
	if results, _ := answer["results"].([]any); len(results) != 2 || answer["commit"] == nil {
		t.Errorf("applyWrites answered %v", answer)
	}
	if after := len(stream_events(t, 0)); after != events+1 {
		t.Errorf("%d events for one applyWrites, want 1", after-events)
	}
	if commit := atproto_commit_event(t); len(commit.Ops) != 2 {
		t.Errorf("applyWrites commit ops = %+v", commit.Ops)
	}
	if told := feeds.last(t); told["collection"] != "app.bsky.graph.follow" {
		t.Errorf("the follow was not mirrored: %v", told)
	}
	following := func() map[string]any {
		row, _ := db_user(alice, "user").row("select * from following where account='b1' and actor='did:plc:bobbobbobbobbobbobbobbob'")
		return row
	}
	if row := following(); row == nil || row_string(row, "activity") != "at://"+did+"/app.bsky.graph.follow/3follow" || row_int(row, "accepted") == 0 {
		t.Errorf("following after the follow record = %v", row)
	}
	// Following again through Mochi finds the app's record and writes none,
	// giving a record without its row the row.
	db_user(alice, "user").exec("delete from following where account='b1'")
	if uri, err := atproto_follow(context.Background(), alice, account_hosted_get(alice, "b1"), "did:plc:bobbobbobbobbobbobbobbob"); err != nil || uri != "at://"+did+"/app.bsky.graph.follow/3follow" {
		t.Errorf("following again = %q %v", uri, err)
	}
	if items, _ := repository_records(alice, "b1", "app.bsky.graph.follow", 10, "", false); len(items) != 1 {
		t.Errorf("%d follow records after following again, want 1", len(items))
	}
	if row := following(); row == nil {
		t.Error("following again left the record without its row")
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.deleteRecord", access, map[string]any{"repo": did, "collection": "app.bsky.graph.follow", "rkey": "3follow"}, nil); w.Code != http.StatusOK {
		t.Fatalf("deleting the follow = %d", w.Code)
	}
	if row := following(); row != nil {
		t.Errorf("following after the follow was deleted = %v", row)
	}
	// The profile the app writes, whose pinned post is the post's pin.
	pin := map[string]any{"uri": "at://" + did + "/app.bsky.feed.post/3pinned", "cid": "bafyreigwtffq5rlqskq6f4xx2t5vakrwrcytiffms7krlk53yxh4gcjok4"}
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.putRecord", access, map[string]any{"repo": did, "collection": "app.bsky.actor.profile", "rkey": "self", "record": map[string]any{"$type": "app.bsky.actor.profile", "displayName": "Alice", "pinnedPost": pin}}, nil); w.Code != http.StatusOK {
		t.Fatalf("writing the profile = %d %s", w.Code, w.Body.String())
	}
	if told := feeds.last(t); told["collection"] != "app.bsky.actor.profile" || told["action"] != "update" || json_encode(told["record"].(map[string]any)["pinnedPost"]) != json_encode(pin) {
		t.Errorf("THE POINT: the profile was not mirrored with its pinned post: %v", told)
	}
}

// TestXrpcUpload: a blob an app uploads is kept for the account and answered
// as a record names it; a post naming it is told to the feeds app with the
// image's bytes and description.
func TestXrpcUpload(t *testing.T) {
	alice, feeds, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	image := []byte("\x89PNG\r\n\x1a\n not really an image")
	w, answer := xrpc_call(t, "POST", "com.atproto.repo.uploadBlob", access, image, map[string]string{"Content-Type": "image/png"})
	if w.Code != http.StatusOK {
		t.Fatalf("uploadBlob = %d %s", w.Code, w.Body.String())
	}
	blob, _ := answer["blob"].(map[string]any)
	id := bluesky_blob_cid(blob)
	if blob["$type"] != "blob" || blob["mimeType"] != "image/png" || id == "" {
		t.Fatalf("blob = %v", answer["blob"])
	}
	if kind, data, ok := repository_blob(alice, "b1", id); !ok || kind != "image/png" || !bytes.Equal(data, image) {
		t.Error("the blob is not kept")
	}
	post := map[string]any{"$type": "app.bsky.feed.post", "text": "A picture", "createdAt": "2026-10-20T00:00:00Z", "embed": map[string]any{"$type": "app.bsky.embed.images", "images": []any{map[string]any{"alt": "A bird", "image": blob}}}}
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "record": post}, nil); w.Code != http.StatusOK {
		t.Fatalf("createRecord = %d %s", w.Code, w.Body.String())
	}
	media, _ := feeds.last(t)["media"].([]any)
	if len(media) != 1 {
		t.Fatalf("media = %v", feeds.last(t)["media"])
	}
	item, _ := media[0].(map[string]any)
	if data, _ := item["data"].([]byte); item["description"] != "A bird" || item["type"] != "image/png" || !bytes.Equal(data, image) || item["name"] != id+".png" {
		t.Errorf("media item = %v", item)
	}

	// An OAuth client uploads under a blob: scope for the type it declares,
	// never under a repo: scope; one that declares none needs blob:*/*.
	images := xrpc_grant(t, alice, xrpc_client, "atproto", "blob:image/*")
	records := xrpc_grant(t, alice, xrpc_client, "atproto", "repo:*")
	for _, c := range []struct {
		name    string
		token   string
		kind    string
		allowed bool
	}{
		{"an image under blob:image/*", images, "image/png", true},
		{"a video under blob:image/*", images, "video/mp4", false},
		{"no declared type under blob:image/*", images, "", false},
		{"an image under repo:*", records, "image/png", false},
	} {
		headers := map[string]string{}
		if c.kind != "" {
			headers["Content-Type"] = c.kind
		}
		w, answer := xrpc_call(t, "POST", "com.atproto.repo.uploadBlob", c.token, image, headers)
		if c.allowed && w.Code != http.StatusOK {
			t.Errorf("%s = %d %v", c.name, w.Code, answer)
		}
		if !c.allowed && (w.Code != http.StatusForbidden || answer["error"] != "InsufficientScope") {
			t.Errorf("THE POINT: %s = %d %v", c.name, w.Code, answer)
		}
	}
}

// TestXrpcBlobsCited: the blobs an account's records name are kept as each
// record is written, replaced and deleted, and checkAccountStatus counts them
// and listMissingBlobs pages the ones not held from that alone, so their
// answers stand with the records' blocks gone. networks_upgrade_5 keeps them
// for the records held before it; a repository that came without them has
// them filled as it is first asked of; and they go with the repository.
func TestXrpcBlobsCited(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	blob := func(name string) (string, map[string]any) {
		id := repository_cid(cid_raw, []byte(name)).String()
		return id, map[string]any{"$type": "blob", "ref": map[string]any{"$link": id}, "mimeType": "image/png", "size": 10}
	}
	a, first := blob("first")
	b, second := blob("second")
	_, third := blob("third")
	_, fourth := blob("fourth")
	post := func(text string, blobs ...map[string]any) map[string]any {
		record := map[string]any{"$type": "app.bsky.feed.post", "text": text, "createdAt": "2026-12-14T00:00:00Z"}
		var images []any
		for _, blob := range blobs {
			images = append(images, map[string]any{"alt": text, "image": blob})
		}
		if len(images) > 0 {
			record["embed"] = map[string]any{"$type": "app.bsky.embed.images", "images": images}
		}
		return record
	}
	put := func(rkey string, record map[string]any) {
		t.Helper()
		if w, _ := xrpc_call(t, "POST", "com.atproto.repo.putRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": rkey, "record": record}, nil); w.Code != http.StatusOK {
			t.Fatalf("putRecord %s = %d %s", rkey, w.Code, w.Body.String())
		}
	}
	put("3one", post("one", first, second))
	put("3two", post("two", second))
	put("3three", post("three", third))
	put("3three", post("three, the picture taken out"))
	put("3four", post("four", fourth))
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.deleteRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": "3four"}, nil); w.Code != http.StatusOK {
		t.Fatalf("deleteRecord = %d %s", w.Code, w.Body.String())
	}
	expected := func() any {
		t.Helper()
		w, status := xrpc_call(t, "GET", "com.atproto.server.checkAccountStatus", access, nil, nil)
		if w.Code != http.StatusOK {
			t.Fatalf("checkAccountStatus = %d %s", w.Code, w.Body.String())
		}
		return status["expectedBlobs"]
	}
	// The missing blobs a page of one at a time, each as its id and the
	// path of the record naming it.
	missing := func() []string {
		t.Helper()
		var out []string
		cursor := ""
		for range 10 {
			w, answer := xrpc_call(t, "GET", "com.atproto.repo.listMissingBlobs?limit=1&cursor="+url.QueryEscape(cursor), access, nil, nil)
			if w.Code != http.StatusOK {
				t.Fatalf("listMissingBlobs = %d %s", w.Code, w.Body.String())
			}
			blobs, _ := answer["blobs"].([]any)
			for _, item := range blobs {
				entry := item.(map[string]any)
				out = append(out, fmt.Sprint(entry["cid"])+" "+strings.TrimPrefix(fmt.Sprint(entry["recordUri"]), "at://"+did+"/"))
			}
			next, _ := answer["cursor"].(string)
			if next == "" {
				return out
			}
			cursor = next
		}
		t.Fatal("listMissingBlobs did not end")
		return nil
	}
	sorted := []string{a + " app.bsky.feed.post/3one", b + " app.bsky.feed.post/3one"}
	if b < a {
		sorted[0], sorted[1] = sorted[1], sorted[0]
	}
	if n := expected(); n != float64(2) {
		t.Errorf("THE POINT: the blobs the records name now = %v, want 2", n)
	}
	if got := missing(); !slices.Equal(got, sorted) {
		t.Errorf("THE POINT: the missing blobs = %v, want %v", got, sorted)
	}
	db := repository_database(alice)
	defer db.close()
	db.exec("insert into blobs (account, cid, created) values ('b1', ?, ?)", a, now())
	if got := missing(); len(got) != 1 || got[0] != b+" app.bsky.feed.post/3one" {
		t.Errorf("THE POINT: the missing blobs once one is held = %v", got)
	}
	db.exec("delete from blobs where account='b1' and cid=?", a)

	// The records held before the step have their blobs kept by it.
	db.exec("delete from citations where account='b1'")
	db.exec("update repositories set cited=0")
	if err := networks_upgrade_5(db); err != nil {
		t.Fatal(err)
	}
	if n := db.integer("select count(distinct blob) from citations where account='b1'"); n != 2 || db.integer("select count(*) from repositories where cited=0") != 0 {
		t.Errorf("THE POINT: networks_upgrade_5 kept %d blobs, want 2, or left a repository uncited", n)
	}

	// A repository that came without them has them filled as it is asked.
	db.exec("delete from citations where account='b1'")
	db.exec("update repositories set cited=0 where account='b1'")
	if n := expected(); n != float64(2) {
		t.Errorf("THE POINT: a repository without its blobs kept counted %v, want 2", n)
	}
	if db.integer("select cited from repositories where account='b1'") != 1 {
		t.Error("THE POINT: a repository filled is not marked cited")
	}

	// The records themselves are not read to answer.
	db.exec("delete from blocks where account='b1' and cid in (select cid from records where account='b1')")
	if n := expected(); n != float64(2) {
		t.Errorf("THE POINT: with the records' blocks gone the blobs counted = %v, want 2", n)
	}
	if got := missing(); !slices.Equal(got, sorted) {
		t.Errorf("THE POINT: with the records' blocks gone the missing blobs = %v, want %v", got, sorted)
	}

	repository_delete(alice, "b1")
	if n := db.integer("select count(*) from citations where account='b1'"); n != 0 {
		t.Errorf("THE POINT: %d blobs kept for a repository removed", n)
	}
}

// TestXrpcBlobsUnreadable: listMissingBlobs and checkAccountStatus answer
// InternalError when what they read cannot be read, whether the citations are
// whole or the citations themselves, never an answer missing what could not be
// read as though it were the whole.
func TestXrpcBlobsUnreadable(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	id := repository_cid(cid_raw, []byte("first")).String()
	record := map[string]any{"$type": "app.bsky.feed.post", "text": "one", "createdAt": "2026-12-14T00:00:00Z", "embed": map[string]any{"$type": "app.bsky.embed.images", "images": []any{map[string]any{"alt": "one", "image": map[string]any{"$type": "blob", "ref": map[string]any{"$link": id}, "mimeType": "image/png", "size": 10}}}}}
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.putRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "rkey": "3one", "record": record}, nil); w.Code != http.StatusOK {
		t.Fatalf("putRecord = %d %s", w.Code, w.Body.String())
	}
	answers := func(when string, want int) {
		t.Helper()
		for _, method := range []string{"com.atproto.repo.listMissingBlobs", "com.atproto.server.checkAccountStatus"} {
			w, answer := xrpc_call(t, "GET", method, access, nil, nil)
			if w.Code != want || (want != http.StatusOK && answer["error"] != "InternalError") {
				t.Errorf("THE POINT: %s, %s = %d %v, want %d", when, method, w.Code, answer, want)
			}
		}
	}
	answers("CONTROL: with everything readable", http.StatusOK)

	db := repository_database(alice)
	defer db.close()
	// Whether the citations are whole cannot be read.
	db.exec("alter table repositories drop column cited")
	answers("with the citations' wholeness unreadable", http.StatusInternalServerError)
	db.exec("alter table repositories add column cited integer not null default 1")
	answers("CONTROL: with the wholeness readable again", http.StatusOK)

	// The citations themselves cannot be read.
	db.exec("alter table citations rename to unreadable")
	answers("with the citations unreadable", http.StatusInternalServerError)
}

// TestXrpcForward: the methods of the network an app asks for go to the
// index, or the service the app names, with a token signed by the account's
// key for the service and the method, and the answer comes back; an unknown
// service is refused; preferences are kept here.
func TestXrpcForward(t *testing.T) {
	alice, _, view, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)

	w, answer := xrpc_call(t, "GET", "app.bsky.feed.getTimeline?limit=5", access, nil, nil)
	if w.Code != http.StatusOK || view.refused != 0 {
		t.Fatalf("getTimeline = %d %s (refused %d)", w.Code, w.Body.String(), view.refused)
	}
	if feed, _ := answer["feed"].([]any); len(feed) != 1 {
		t.Errorf("timeline = %v", answer)
	}
	view.lock.Lock()
	last := view.calls[len(view.calls)-1]
	view.lock.Unlock()
	if last["method"] != "app.bsky.feed.getTimeline" || last["query"] != "limit=5" {
		t.Errorf("forwarded = %v", last)
	}
	if w, _ := xrpc_call(t, "GET", "app.bsky.feed.getTimeline", "", nil, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("an anonymous forward = %d", w.Code)
	}

	// Named with the proxy header.
	if w, _ := xrpc_call(t, "POST", "app.bsky.graph.muteActor", access, map[string]any{"actor": "did:plc:bobbobbobbobbobbobbobbob"}, map[string]string{"Atproto-Proxy": "did:web:api.bsky.app#bsky_appview"}); w.Code != http.StatusOK {
		t.Errorf("muteActor through the proxy header = %d %s", w.Code, w.Body.String())
	}
	before := len(view.calls)
	if w, _ := xrpc_call(t, "GET", "app.bsky.feed.getTimeline", access, nil, map[string]string{"Atproto-Proxy": "did:plc:nobodynobodynobodynobody#bsky_appview"}); w.Code != http.StatusBadRequest || len(view.calls) != before {
		t.Errorf("an unknown service = %d", w.Code)
	}
	if w, _ := xrpc_call(t, "GET", "app.bsky.feed.getTimeline", access, nil, map[string]string{"Atproto-Proxy": "did:web:api.bsky.app"}); w.Code != http.StatusBadRequest {
		t.Errorf("a proxy naming no service = %d", w.Code)
	}

	// Preferences are the account's own, kept here.
	if w, answer := xrpc_call(t, "GET", "app.bsky.actor.getPreferences", access, nil, nil); w.Code != http.StatusOK || len(answer["preferences"].([]any)) != 0 {
		t.Errorf("getPreferences before = %d %v", w.Code, answer)
	}
	preferences := []any{map[string]any{"$type": "app.bsky.actor.defs#adultContentPref", "enabled": false}}
	if w, _ := xrpc_call(t, "POST", "app.bsky.actor.putPreferences", access, map[string]any{"preferences": preferences}, nil); w.Code != http.StatusOK {
		t.Fatalf("putPreferences = %d", w.Code)
	}
	before = len(view.calls)
	w, answer = xrpc_call(t, "GET", "app.bsky.actor.getPreferences", access, nil, nil)
	if list, _ := answer["preferences"].([]any); w.Code != http.StatusOK || len(list) != 1 || len(view.calls) != before {
		t.Errorf("getPreferences after = %d %v", w.Code, answer)
	}
}

// TestXrpcForwardScope: nothing is forwarded as the account on a sign-in
// alone, read or written; the index's methods go with transition:generic or
// the rpc: scope naming the method and the service; the chat service's go
// with transition:chat.bsky only, never with transition:generic; the
// account's preferences, kept here, are read and written with generic too.
// What a refused request asked never reaches the service.
func TestXrpcForwardScope(t *testing.T) {
	alice, _, view, _ := create_xrpc_test_env(t)
	signin := xrpc_grant(t, alice, xrpc_client, "atproto")
	generic := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic")
	chat := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:chat.bsky")
	granular := xrpc_grant(t, alice, xrpc_client, "atproto", "rpc:app.bsky.feed.getTimeline?aud=did:web:api.bsky.app%23bsky_appview")
	// The chat service is the fake index here, reached by its name.
	direct := map[string]string{"Atproto-Proxy": "did:web:api.bsky.app#bsky_chat"}
	calls := func() int {
		view.lock.Lock()
		defer view.lock.Unlock()
		return len(view.calls)
	}
	for _, c := range []struct {
		name    string
		token   string
		method  string
		path    string
		headers map[string]string
		allowed bool
	}{
		{"a read on a sign-in alone", signin, "GET", "app.bsky.feed.getTimeline", nil, false},
		{"a write on a sign-in alone", signin, "POST", "app.bsky.graph.muteActor", nil, false},
		{"chat on a sign-in alone", signin, "GET", "chat.bsky.convo.listConvos", direct, false},
		{"a read with generic", generic, "GET", "app.bsky.feed.getTimeline", nil, true},
		{"a write with generic", generic, "POST", "app.bsky.graph.muteActor", nil, true},
		{"chat with generic", generic, "GET", "chat.bsky.convo.listConvos", direct, false},
		{"chat with chat", chat, "GET", "chat.bsky.convo.listConvos", direct, true},
		{"the index with chat", chat, "GET", "app.bsky.feed.getTimeline", nil, false},
		{"the method an rpc: scope names", granular, "GET", "app.bsky.feed.getTimeline", nil, true},
		{"another method than an rpc: scope names", granular, "GET", "app.bsky.feed.getFeed", nil, false},
		{"the method an rpc: scope names, at another service", granular, "GET", "app.bsky.feed.getTimeline", map[string]string{"Atproto-Proxy": "did:web:api.bsky.app#other"}, false},
	} {
		var body any
		if c.method == "POST" {
			body = map[string]any{"actor": "did:plc:bobbobbobbobbobbobbobbob"}
		}
		before := calls()
		w, answer := xrpc_call(t, c.method, c.path, c.token, body, c.headers)
		forwarded := calls() > before
		if c.allowed && (w.Code == http.StatusForbidden || !forwarded) {
			t.Errorf("%s = %d %v, forwarded %v", c.name, w.Code, answer, forwarded)
		}
		if !c.allowed && (w.Code != http.StatusForbidden || answer["error"] != "InsufficientScope" || forwarded) {
			t.Errorf("THE POINT: %s = %d %v, forwarded %v", c.name, w.Code, answer, forwarded)
		}
	}
	for _, c := range []struct {
		name    string
		token   string
		allowed bool
	}{
		{"sign-in alone", signin, false},
		{"generic", generic, true},
		{"chat", chat, false},
	} {
		if w, _ := xrpc_call(t, "GET", "app.bsky.actor.getPreferences", c.token, nil, nil); (w.Code == http.StatusOK) != c.allowed {
			t.Errorf("THE POINT: getPreferences with %s = %d", c.name, w.Code)
		}
		if w, _ := xrpc_call(t, "POST", "app.bsky.actor.putPreferences", c.token, map[string]any{"preferences": []any{}}, nil); (w.Code == http.StatusOK) != c.allowed {
			t.Errorf("putPreferences with %s = %d", c.name, w.Code)
		}
	}
}

// TestXrpcForwardServed: whatever type the service names for its answer, it
// is served from this server's origin as bytes that never run here: no
// sniffing, a sandbox, a download.
func TestXrpcForwardServed(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	w, _ := xrpc_call(t, "GET", "app.bsky.unspecced.getPage", access, nil, nil)
	if w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("CONTROL: the page = %d %q", w.Code, w.Header().Get("Content-Type"))
	}
	if !strings.Contains(w.Header().Get("Content-Security-Policy"), "sandbox") || w.Header().Get("X-Content-Type-Options") != "nosniff" || !strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment") {
		t.Errorf("THE POINT: a document the service answered is served as %v", w.Header())
	}
	if w, _ := xrpc_call(t, "GET", "app.bsky.feed.getTimeline", access, nil, nil); w.Code != http.StatusOK || w.Header().Get("Content-Type") != "application/json" {
		t.Errorf("CONTROL: the timeline = %d %q", w.Code, w.Header().Get("Content-Type"))
	}
}

// TestXrpcServiceAuth: a token for another service is signed by the
// account's key, names the account, the service and the method, and lasts
// a minute or up to an hour where asked; longer, past or unreadable is
// refused, as is a token for no method.
func TestXrpcServiceAuth(t *testing.T) {
	alice, _, view, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	w, answer := xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud=did:web:other.example&lxm=com.atproto.server.createAccount", access, nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("getServiceAuth = %d %s", w.Code, w.Body.String())
	}
	token, _ := answer["token"].(string)
	claims := xrpc_claims(t, token)
	if claims["iss"] != view.did || claims["aud"] != "did:web:other.example" || claims["lxm"] != "com.atproto.server.createAccount" {
		t.Errorf("claims = %v", claims)
	}
	if exp, _ := claims["exp"].(float64); int64(exp) <= now() || int64(exp) > now()+appview_token_lifetime {
		t.Errorf("a token asked for no time lasts until %v", claims["exp"])
	}
	parts := strings.Split(token, ".")
	signature, _ := base64.RawURLEncoding.DecodeString(parts[2])
	public, _ := atcrypto.ParsePublicDIDKey(view.key)
	if err := public.HashAndVerify([]byte(parts[0]+"."+parts[1]), signature); err != nil {
		t.Errorf("the token does not verify: %v", err)
	}
	exp := now() + 1800
	w, answer = xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud=did:web:other.example&lxm=app.bsky.feed.getTimeline&exp="+strconv.FormatInt(exp, 10), access, nil, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("a half-hour token = %d %s", w.Code, w.Body.String())
	}
	if claims := xrpc_claims(t, answer["token"].(string)); int64(claims["exp"].(float64)) != exp || claims["lxm"] != "app.bsky.feed.getTimeline" {
		t.Errorf("a half-hour token = %v", claims)
	}
	for _, c := range []struct {
		name string
		exp  string
	}{
		{"two hours", strconv.FormatInt(now()+7200, 10)},
		{"in the past", strconv.FormatInt(now()-60, 10)},
		{"unreadable", "soon"},
	} {
		if w, answer := xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud=did:web:other.example&lxm=app.bsky.feed.getTimeline&exp="+c.exp, access, nil, nil); w.Code != http.StatusBadRequest || answer["error"] != "BadExpiration" {
			t.Errorf("THE POINT: an expiry %s = %d %v", c.name, w.Code, answer)
		}
	}
	if w, answer := xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud=did:web:other.example", access, nil, nil); w.Code != http.StatusBadRequest || answer["token"] != nil {
		t.Errorf("THE POINT: a token for no method = %d %v", w.Code, answer)
	}
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud=other.example&lxm=app.bsky.feed.getTimeline", access, nil, nil); w.Code != http.StatusBadRequest {
		t.Errorf("an audience that is not a DID = %d", w.Code)
	}
}

// TestXrpcServiceAuthScope: a token for another service stands for what its
// holder may then do as the account, so a session gets one only within its
// own grant: the index's methods with transition:generic or the rpc: scope
// naming the method and service, the chat service's with
// transition:chat.bsky, and making an account elsewhere or changing the
// identity with a session made with a minted password alone, never an OAuth
// client's whatever it holds. A sign-in alone gets none.
func TestXrpcServiceAuthScope(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	password, _ := xrpc_signin(t, alice)
	signin := xrpc_grant(t, alice, xrpc_client, "atproto")
	generic := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic")
	chat := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:chat.bsky")
	everything := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic", "transition:chat.bsky")
	granular := xrpc_grant(t, alice, xrpc_client, "atproto", "rpc:app.bsky.feed.getTimeline?aud=did:web:api.bsky.app%23bsky_appview")
	messages := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic", "rpc:chat.bsky.convo.getMessages?aud=did:web:api.bsky.chat")
	ask := func(token string, audience string, method string) int {
		t.Helper()
		w, answer := xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud="+url.QueryEscape(audience)+"&lxm="+method, token, nil, nil)
		if w.Code == http.StatusOK && answer["token"] == nil {
			t.Fatalf("answered no token: %v", answer)
		}
		return w.Code
	}
	for _, c := range []struct {
		name     string
		token    string
		audience string
		method   string
		want     int
	}{
		{"index, sign-in alone", signin, "did:web:api.bsky.app", "app.bsky.feed.getTimeline", http.StatusForbidden},
		{"index, generic", generic, "did:web:api.bsky.app", "app.bsky.feed.getTimeline", http.StatusOK},
		{"index, the rpc: scope naming it", granular, "did:web:api.bsky.app#bsky_appview", "app.bsky.feed.getTimeline", http.StatusOK},
		{"index, an rpc: scope naming another method", granular, "did:web:api.bsky.app#bsky_appview", "app.bsky.feed.getFeed", http.StatusForbidden},
		{"chat, generic", generic, "did:web:api.bsky.chat", "chat.bsky.convo.getMessages", http.StatusForbidden},
		{"the chat service, generic", generic, "did:web:api.bsky.chat", "app.bsky.feed.getTimeline", http.StatusForbidden},
		{"chat, chat", chat, "did:web:api.bsky.chat", "chat.bsky.convo.getMessages", http.StatusOK},
		{"index, chat", chat, "did:web:api.bsky.app", "app.bsky.feed.getTimeline", http.StatusForbidden},
		{"chat, the rpc: scope naming it", messages, "did:web:api.bsky.chat", "chat.bsky.convo.getMessages", http.StatusOK},
		{"chat, an rpc: scope naming another chat method", messages, "did:web:api.bsky.chat", "chat.bsky.convo.sendMessage", http.StatusForbidden},
		{"a new account elsewhere, OAuth", everything, "did:web:other.example", "com.atproto.server.createAccount", http.StatusForbidden},
		{"the identity, OAuth", everything, "did:plc:ewvi7nxzyoun6zhxrhs64oiz", "com.atproto.identity.submitPlcOperation", http.StatusForbidden},
		{"a new account elsewhere, a minted password", password, "did:web:other.example", "com.atproto.server.createAccount", http.StatusOK},
		{"the identity, a minted password", password, "did:plc:ewvi7nxzyoun6zhxrhs64oiz", "com.atproto.identity.submitPlcOperation", http.StatusOK},
		{"chat, a minted password", password, "did:web:api.bsky.chat", "chat.bsky.convo.getMessages", http.StatusOK},
	} {
		if got := ask(c.token, c.audience, c.method); got != c.want {
			t.Errorf("THE POINT: %s = %d, want %d", c.name, got, c.want)
		}
	}
}

// TestXrpcMoveOut: moving the account away - the code is sent to the user as
// a notification, the change of identity is signed with this server's
// rotation key only with that code, and the directory takes it; deactivated,
// the account's repository answers as deactivated and publishes nothing.
func TestXrpcMoveOut(t *testing.T) {
	alice, _, view, plc := create_xrpc_test_env(t)
	did := view.did
	access, _ := xrpc_signin(t, alice)
	var sent []Map
	xrpc_notify = func(user *User, args Map) error {
		sent = append(sent, args)
		return nil
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.identity.requestPlcOperationSignature", access, nil, nil); w.Code != http.StatusOK || len(sent) != 1 {
		t.Fatalf("requestPlcOperationSignature = %d, %d sent", w.Code, len(sent))
	}
	event, _ := sent[0]["event"].(string)
	code := strings.TrimPrefix(event, "identity:")
	if len(code) != 11 || code[5] != '-' || sent[0]["topic"] != "bluesky/identity" || sent[0]["object"] != "b1" || sent[0]["title"] == "" || sent[0]["body"] == "" {
		t.Fatalf("notification = %v", sent[0])
	}

	// The other server's recommended identity.
	other, _ := atcrypto.GeneratePrivateKeyK256()
	public, _ := other.PublicKey()
	change := map[string]any{
		"rotationKeys":        []string{public.DIDKey()},
		"verificationMethods": map[string]any{"atproto": public.DIDKey()},
		"services":            map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": "https://other.example"}},
		"alsoKnownAs":         []string{"at://alice.other.example"},
	}
	wrong := map[string]any{"token": "AAAAA-AAAAA"}
	for key, value := range change {
		wrong[key] = value
	}
	if w, answer := xrpc_call(t, "POST", "com.atproto.identity.signPlcOperation", access, wrong, nil); w.Code != http.StatusBadRequest || answer["error"] != "InvalidToken" {
		t.Errorf("signing with a wrong code = %d %v", w.Code, answer)
	}
	change["token"] = code
	w, answer := xrpc_call(t, "POST", "com.atproto.identity.signPlcOperation", access, change, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("signPlcOperation = %d %s", w.Code, w.Body.String())
	}
	op, _ := answer["operation"].(map[string]any)
	if err := plc_submit(context.Background(), did, op); err != nil {
		t.Fatalf("the directory refused the signed change: %v", err)
	}
	if last := plc.last(did); object_strings(last["rotationKeys"])[0] != public.DIDKey() {
		t.Errorf("the directory's last operation = %v", last)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.identity.signPlcOperation", access, change, nil); w.Code != http.StatusBadRequest {
		t.Error("the code signed a second change")
	}

	// Deactivated, the repository is no longer the account's live one.
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("deactivateAccount = %d", w.Code)
	}
	all := stream_events(t, 0)
	if event := all[len(all)-1].RepoAccount; event == nil || event.Active || event.Status == nil || *event.Status != "deactivated" {
		t.Errorf("the last event = %+v", all[len(all)-1])
	}
	if _, status := atproto_json(t, "/xrpc/com.atproto.sync.getRepoStatus?did="+did); status["active"] != false || status["status"] != "deactivated" {
		t.Errorf("getRepoStatus = %v", status)
	}
	if w, answer := atproto_json(t, "/xrpc/com.atproto.sync.getRepo?did="+did); w.Code != http.StatusBadRequest || answer["error"] != "RepoDeactivated" {
		t.Errorf("getRepo = %d %v", w.Code, answer)
	}
	row := account_hosted_get(alice, "b1")
	if _, err := atproto_create(context.Background(), alice, row, map[string]any{"text": "After moving"}, "", false); err == nil {
		t.Error("a deactivated account published")
	}
	if w, answer := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "app.bsky.feed.post", "record": map[string]any{"text": "After moving"}}, nil); w.Code != http.StatusBadRequest || answer["error"] != "AccountDeactivated" {
		t.Errorf("an app wrote to a deactivated account: %d %v", w.Code, answer)
	}
	if w, answer := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); answer["active"] != false || answer["status"] != "deactivated" {
		t.Errorf("getSession of the deactivated account = %d %v", w.Code, answer)
	}

	// Removed here once it has moved, the account leaves its identity to the
	// other server: no tombstone, which the directory would refuse anyway.
	moved := plc.last(did)
	atproto_account_remove(alice, "b1")
	if last := plc.last(did); last["type"] != "plc_operation" || last["sig"] != moved["sig"] {
		t.Errorf("THE POINT: the moved identity is left as it is: %v", last)
	}
	if plc.refused != 0 {
		t.Errorf("THE POINT: removing the moved account sent the directory %d changes it refused", plc.refused)
	}
}

// TestXrpcIdentityManagement: changing the account's identity - asking for
// the code, signing a change, sending one to the directory - is the
// account's own business: a session made with a minted password does it,
// an OAuth client's does not, whatever it holds, nor one made with no
// password. Asking for the code again while it lasts sends nothing and keeps
// the code; one that could not be sent is not kept; once it has expired a
// new one is sent.
func TestXrpcIdentityManagement(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	password, _ := xrpc_signin(t, alice)
	oauth := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic", "transition:chat.bsky")
	bare := xrpc_grant(t, alice, "", "atproto", "transition:generic", "transition:chat.bsky")
	var sent []Map
	failing := false
	xrpc_notify = func(user *User, args Map) error {
		if failing {
			return fmt.Errorf("no destination")
		}
		sent = append(sent, args)
		return nil
	}
	for _, token := range []string{oauth, bare} {
		for _, method := range []string{"com.atproto.identity.requestPlcOperationSignature", "com.atproto.identity.signPlcOperation", "com.atproto.identity.submitPlcOperation"} {
			if w, answer := xrpc_call(t, "POST", method, token, map[string]any{}, nil); w.Code != http.StatusForbidden || answer["error"] != "InsufficientScope" {
				t.Errorf("THE POINT: %s by a session not made with a minted password = %d %v", method, w.Code, answer)
			}
		}
	}
	if len(sent) != 0 {
		t.Fatalf("THE POINT: refused requests sent %d codes", len(sent))
	}

	code := func(i int) string {
		t.Helper()
		event, _ := sent[i]["event"].(string)
		return strings.TrimPrefix(event, "identity:")
	}
	request := func() int {
		t.Helper()
		w, _ := xrpc_call(t, "POST", "com.atproto.identity.requestPlcOperationSignature", password, nil, nil)
		return w.Code
	}
	if status := request(); status != http.StatusOK || len(sent) != 1 {
		t.Fatalf("CONTROL: the first request = %d, %d sent", status, len(sent))
	}
	first := code(0)
	for range 3 {
		if status := request(); status != http.StatusOK {
			t.Errorf("asking again = %d", status)
		}
	}
	if len(sent) != 1 {
		t.Errorf("THE POINT: asked four times, %d codes were sent", len(sent))
	}
	if held := mastodon_snapshot_get(alice, "plc", "b1"); mastodon_string(held, "code") != first {
		t.Errorf("THE POINT: asking again replaced the code the user was sent: %v", held)
	}

	// Expired, a new one is sent.
	mastodon_snapshot(alice, "plc", "b1", map[string]any{"code": first, "expires": now() - 1})
	if status := request(); status != http.StatusOK || len(sent) != 2 || code(1) == first {
		t.Errorf("after the code expired = %d, %d sent", status, len(sent))
	}

	// A code that could not be sent is not kept, so the next request sends.
	mastodon_snapshot(alice, "plc", "b1", map[string]any{"code": code(1), "expires": now() - 1})
	failing = true
	if status := request(); status != http.StatusBadRequest {
		t.Errorf("a code that could not be sent = %d", status)
	}
	failing = false
	if status := request(); status != http.StatusOK || len(sent) != 3 {
		t.Errorf("THE POINT: after a code could not be sent = %d, %d sent", status, len(sent))
	}
}

// TestXrpcTakedown: an account the owner has taken down is stopped: its
// apps' sessions are refused, a new one is not made, a refresh renews
// nothing, and nothing is done as the account - a token minted, a method
// forwarded, a blob kept, an identity change signed or sent. Restored, the
// same sessions go on.
func TestXrpcTakedown(t *testing.T) {
	alice, _, view, _ := create_xrpc_test_env(t)
	access, refresh := xrpc_signin(t, alice)
	password := password_mint(alice, "b1", "bluesky", "Tablet")
	oauth := xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic")
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: getSession = %d", w.Code)
	}
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	down := func(name string, w *httptest.ResponseRecorder, answer map[string]any) {
		t.Helper()
		if w.Code != http.StatusUnauthorized || answer["error"] != "AccountTakedown" {
			t.Errorf("THE POINT: %s of an account taken down = %d %v", name, w.Code, answer)
		}
	}
	for _, token := range []string{access, oauth} {
		w, answer := xrpc_call(t, "GET", "com.atproto.server.getSession", token, nil, nil)
		down("getSession", w, answer)
	}
	w, answer := xrpc_call(t, "POST", "com.atproto.server.createSession", "", map[string]any{"identifier": "alice.example.com", "password": password}, nil)
	down("createSession", w, answer)
	w, answer = xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil)
	down("refreshSession", w, answer)
	w, answer = xrpc_call(t, "GET", "com.atproto.server.getServiceAuth?aud=did:web:other.example&lxm=app.bsky.feed.getTimeline", access, nil, nil)
	down("getServiceAuth", w, answer)
	before := len(view.calls)
	w, answer = xrpc_call(t, "GET", "app.bsky.feed.getTimeline", access, nil, nil)
	down("a forward", w, answer)
	if len(view.calls) != before {
		t.Error("THE POINT: a forward of an account taken down reached the index")
	}
	// An app's request through the account is refused as its clients' are.
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_request(thread, fn, sl.Tuple{sl.String("b1"), sl.String("POST"), sl.String("app.bsky.graph.muteActor")}, []sl.Tuple{{sl.String("body"), object_dict("actor", "did:plc:bobbobbobbobbobbobbobbob")}}); !refused(err, "errors.account_taken_down", "") {
		t.Errorf("THE POINT: an app's request through an account taken down: %v", err)
	}
	if len(view.calls) != before {
		t.Error("THE POINT: an app's request through an account taken down reached the index")
	}
	image := []byte("\x89PNG\r\n\x1a\n taken down")
	w, answer = xrpc_call(t, "POST", "com.atproto.repo.uploadBlob", access, image, map[string]string{"Content-Type": "image/png"})
	down("uploadBlob", w, answer)
	if blobs, err := db_user_brief(alice, "networks").row("select count(*) as n from blobs where account='b1'"); err != nil || row_int(blobs, "n") != 0 {
		t.Errorf("THE POINT: %d blobs kept for an account taken down (%v)", row_int(blobs, "n"), err)
	}
	for _, method := range []string{"com.atproto.identity.signPlcOperation", "com.atproto.identity.submitPlcOperation"} {
		w, answer = xrpc_call(t, "POST", method, access, map[string]any{}, nil)
		down(method, w, answer)
	}
	if n := db_open("db/users.db").integer("select count(*) from tokens where refresh=?", token_hash(refresh)); n != 1 {
		t.Errorf("the session was ended by the takedown, not stopped: %d rows", n)
	}

	atproto_takedown(alice, account_hosted_get(alice, "b1"), false)
	if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code != http.StatusOK {
		t.Errorf("restored, the session = %d", w.Code)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil); w.Code != http.StatusOK {
		t.Errorf("restored, the refresh = %d", w.Code)
	}
}

// TestXrpcDescribeServer: the identifier this server describes itself by is
// the one a token for it must name: did:web on a domain of its own the
// request asks under, never on a host it does not serve, which is answered
// the error, no domain being the server's own; with the endpoint set for
// development, the endpoint's host, its port written as did:web writes one.
func TestXrpcDescribeServer(t *testing.T) {
	create_xrpc_test_env(t)
	endpoint := atproto_endpoint_override
	t.Cleanup(func() { atproto_endpoint_override = endpoint })
	describe := func(host string) map[string]any {
		t.Helper()
		var answer map[string]any
		json.Unmarshal(atproto_request(t, host, "/xrpc/com.atproto.server.describeServer").Body.Bytes(), &answer)
		return answer
	}
	if answer := describe("example.com"); answer["did"] != "did:web:example.com" || answer["did"] != xrpc_server_did("example.com") {
		t.Errorf("CONTROL: describeServer = %v", answer)
	}
	if answer := describe("elsewhere.example"); answer["did"] != nil || answer["error"] != "InvalidRequest" {
		t.Errorf("THE POINT: describeServer under a host this server does not serve = %v", answer)
	}
	atproto_endpoint_override = "http://localhost:8081/"
	if did := xrpc_server_did("example.com"); did != "did:web:localhost%3A8081" {
		t.Errorf("the identifier at a development endpoint = %q", did)
	}
}

// TestXrpcMoveIn: an account arrives from another server - here root's c1,
// standing in for it - into alice's account made ready for it: the moving
// app proves the identity with a token the old server signed, imports the
// repository, uploads the blobs it names, has the old server sign the change
// of identity this server recommends, submits it, and activates the account,
// which is refused until the identity names this server and its key.
func TestXrpcMoveIn(t *testing.T) {
	alice, _, _, plc := create_xrpc_test_env(t)
	ctx := context.Background()
	root := user_by_uid("u-root")

	// The old server's account, with a post naming an image.
	if _, err := handle_reserve(root, "example.com", "carol", "handle"); err != nil {
		t.Fatal(err)
	}
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('c1', 'bluesky', '', 'carol.example.com', '{\"hosted\":true,\"handle\":\"carol\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(root, "c1", "bluesky"); err != nil {
		t.Fatal(err)
	}
	actor_register(root, "c1", "bluesky", "example.com", "carol")
	if err := atproto_account_create(ctx, root, "c1"); err != nil {
		t.Fatal(err)
	}
	old := account_hosted_get(root, "c1")
	did := atproto_did(old)
	image := []byte("\x89PNG\r\n\x1a\n carried across")
	uploaded, err := atproto_upload(root, old, image, "image/png")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := atproto_create(ctx, root, old, map[string]any{"text": "Before moving", "embed": map[string]any{"$type": "app.bsky.embed.images", "images": []any{map[string]any{"alt": "", "image": uploaded["data"]}}}}, "", false); err != nil {
		t.Fatal(err)
	}
	archive := atproto_request(t, "example.com", "/xrpc/com.atproto.sync.getRepo?did="+did).Body.Bytes()
	authorization, err := atproto_token(root, old, "did:web:example.com", "com.atproto.server.createAccount", now()+60)
	if err != nil {
		t.Fatal(err)
	}
	// Tokens the old server signed for another service, and for this one
	// but no method.
	elsewhere, _ := atproto_token(root, old, "did:web:other.example", "com.atproto.server.createAccount", now()+60)
	unbound, _ := atproto_token(root, old, "did:web:example.com", "", now()+60)
	// From here the old server is elsewhere.
	networks_database().exec("delete from identities where did=?", did)

	// Alice makes her account ready in Settings, on a second handle.
	saved := setting_effective("handles")
	setting_set("handles", "2")
	t.Cleanup(func() { setting_set("handles", saved) })
	if _, err := handle_reserve(alice, "example.com", "arrival", "handle"); err != nil {
		t.Fatal(err)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	value, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("arrival")}, {sl.String("domain"), sl.String("example.com")}, {sl.String("arriving"), sl.String("true")}})
	if err != nil {
		t.Fatal(err)
	}
	ready := sl_decode_map(value)
	id, _ := ready["id"].(string)
	if row := account_hosted_get(alice, id); row == nil || atproto_did(row) != "" || !atproto_deactivated(row) {
		t.Fatalf("the ready account = %v", row)
	}
	password := password_mint(alice, id, "bluesky", "Moving")

	body := map[string]any{"handle": "arrival.example.com", "did": did, "password": password}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createAccount", "", body, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("createAccount with no token from the old server = %d", w.Code)
	}
	// A token naming the identity but signed by a key it does not name.
	encode := func(v map[string]any) string { return base64.RawURLEncoding.EncodeToString([]byte(json_encode(v))) }
	unsigned := encode(map[string]any{"typ": "JWT", "alg": "ES256"}) + "." + encode(map[string]any{"iss": did, "aud": "did:web:example.com", "exp": now() + 60, "iat": now(), "jti": uid(), "lxm": "com.atproto.server.createAccount"})
	signature, err := key_sign_p256(keypair_get(alice, "b1", key_signing).Private, []byte(unsigned))
	if err != nil {
		t.Fatal(err)
	}
	forged := unsigned + "." + base64.RawURLEncoding.EncodeToString(signature)
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createAccount", forged, body, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("createAccount with a token another identity signed = %d", w.Code)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createAccount", authorization, map[string]any{"handle": "arrival.example.com", "did": did, "password": "mochi-wrong"}, nil); w.Code != http.StatusBadRequest {
		t.Errorf("createAccount with a wrong password = %d", w.Code)
	}
	// The service a token is for is this server as the account's data
	// server; under another host the account is not one to arrive at, as
	// one unknown there.
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.createAccount", elsewhere, body, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: createAccount with a token for another service = %d %v", w.Code, answer)
	}
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.createAccount", elsewhere, body, map[string]string{"Host": "other.example"}); w.Code != http.StatusBadRequest || answer["error"] != "InvalidInviteCode" {
		t.Errorf("THE POINT: createAccount sent under another host = %d %v", w.Code, answer)
	}
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.createAccount", unbound, body, nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: createAccount with a token for no method = %d %v", w.Code, answer)
	}
	if row := account_hosted_get(alice, id); atproto_did(row) != "" {
		t.Fatalf("a refused token took the identity: %v", row)
	}
	// An account not waiting for one keeps its own identity.
	live := password_mint(alice, "b1", "bluesky", "Live")
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createAccount", authorization, map[string]any{"handle": "alice.example.com", "did": did, "password": live}, nil); w.Code != http.StatusBadRequest || atproto_did(account_hosted_get(alice, "b1")) == did {
		t.Errorf("createAccount took over an account not waiting for one: %d", w.Code)
	}
	w, answer := xrpc_call(t, "POST", "com.atproto.server.createAccount", authorization, body, nil)
	if w.Code != http.StatusOK || answer["did"] != did {
		t.Fatalf("createAccount = %d %s", w.Code, w.Body.String())
	}
	access, _ := answer["accessJwt"].(string)
	if made := xrpc_token(access); made == nil || made.Password != token_hash(password) {
		t.Errorf("the arrival's session does not end with the password it was made with: %+v", made)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.createAccount", authorization, body, nil); w.Code == http.StatusOK {
		t.Error("the account arrived twice")
	}

	// The repository, then the blobs it names; nothing of the import goes
	// out while the account is deactivated.
	quiet := len(stream_events(t, 0))
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.importRepo", access, archive, map[string]string{"Content-Type": "application/vnd.ipld.car"}); w.Code != http.StatusOK {
		t.Fatalf("importRepo = %d %s", w.Code, w.Body.String())
	}
	if after := len(stream_events(t, 0)); after != quiet {
		t.Errorf("THE POINT: importing into a deactivated account sent %d events", after-quiet)
	}
	if r := repository_get(alice, id); r == nil || r.head == "" {
		t.Errorf("the import made no commit: %v", r)
	}
	if items, _ := repository_records(alice, id, "app.bsky.feed.post", 10, "", false); len(items) != 1 || items[0]["value"].(map[string]any)["text"] != "Before moving" {
		t.Errorf("the imported posts = %v", items)
	}
	if _, profile := repository_record(alice, id, "app.bsky.actor.profile", "self"); profile == nil {
		t.Error("the imported profile is missing")
	}
	w, answer = xrpc_call(t, "GET", "com.atproto.repo.listMissingBlobs", access, nil, nil)
	if blobs, _ := answer["blobs"].([]any); w.Code != http.StatusOK || len(blobs) != 1 || blobs[0].(map[string]any)["cid"] != uploaded["id"] {
		t.Fatalf("listMissingBlobs = %d %v", w.Code, answer)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.uploadBlob", access, image, map[string]string{"Content-Type": "image/png"}); w.Code != http.StatusOK {
		t.Fatalf("uploadBlob = %d %s", w.Code, w.Body.String())
	}
	if _, answer := xrpc_call(t, "GET", "com.atproto.repo.listMissingBlobs", access, nil, nil); len(answer["blobs"].([]any)) != 0 {
		t.Errorf("missing after the upload = %v", answer)
	}
	_, status := xrpc_call(t, "GET", "com.atproto.server.checkAccountStatus", access, nil, nil)
	if status["activated"] != false || status["importedBlobs"] != float64(1) || status["expectedBlobs"] != float64(1) || status["indexedRecords"] == float64(0) {
		t.Errorf("checkAccountStatus = %v", status)
	}

	// Not yet: the identity names the old server's key.
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusBadRequest {
		t.Errorf("activating before the identity moved = %d", w.Code)
	}
	_, recommended := xrpc_call(t, "GET", "com.atproto.identity.getRecommendedDidCredentials", access, nil, nil)
	signing := keypair_get(alice, id, key_signing)
	methods, _ := recommended["verificationMethods"].(map[string]any)
	if methods["atproto"] != signing.Public || len(object_strings(recommended["rotationKeys"])) == 0 {
		t.Fatalf("recommended = %v", recommended)
	}

	// The old server signs the change; the moving app submits it here.
	_, previous, err := plc_last(ctx, did)
	if err != nil {
		t.Fatal(err)
	}
	_, private, _ := plc_keys(root, "c1")
	op := map[string]any{"type": "plc_operation", "prev": previous, "rotationKeys": recommended["rotationKeys"], "verificationMethods": recommended["verificationMethods"], "alsoKnownAs": recommended["alsoKnownAs"], "services": recommended["services"]}
	if err := plc_sign(op, private); err != nil {
		t.Fatal(err)
	}
	stranger := map[string]any{"type": "plc_operation", "prev": previous, "rotationKeys": recommended["rotationKeys"], "verificationMethods": map[string]any{"atproto": "did:key:zQ3shunBKsXixLxKtC5qeSG9E4J5RkGN57im31pcTzbNQnm5w"}, "alsoKnownAs": recommended["alsoKnownAs"], "services": recommended["services"]}
	plc_sign(stranger, private)
	if w, _ := xrpc_call(t, "POST", "com.atproto.identity.submitPlcOperation", access, map[string]any{"operation": stranger}, nil); w.Code != http.StatusBadRequest {
		t.Errorf("submitting a change that names another key = %d", w.Code)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.identity.submitPlcOperation", access, map[string]any{"operation": op}, nil); w.Code != http.StatusOK {
		t.Fatalf("submitPlcOperation = %d %s", w.Code, w.Body.String())
	}
	if methods, _ := plc.last(did)["verificationMethods"].(map[string]any); methods["atproto"] != signing.Public {
		t.Error("the directory did not take the change")
	}

	events := len(stream_events(t, 0))
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("activateAccount = %d %s", w.Code, w.Body.String())
	}
	row := account_hosted_get(alice, id)
	if atproto_deactivated(row) || atproto_did(row) != did {
		t.Errorf("the arrived account = %v", row)
	}
	// The import went to no relay; activating tells them once, with a #sync
	// of the commit signed here.
	all := stream_events(t, 0)
	if len(all) != events+3 || all[events].RepoIdentity == nil || all[events+1].RepoAccount == nil || !all[events+1].RepoAccount.Active || all[events+2].RepoSync == nil {
		t.Fatalf("%d events on activating", len(all)-events)
	}
	synced := all[events+2].RepoSync
	commit, _, err := atrepo.LoadCommitFromCAR(ctx, bytes.NewReader(synced.Blocks))
	if err != nil {
		t.Fatal(err)
	}
	public, _ := atcrypto.ParsePublicDIDKey(signing.Public)
	if commit.DID != did || commit.Rev != synced.Rev || commit.VerifySignature(public) != nil {
		t.Errorf("THE POINT: the #sync on activating = %+v", commit)
	}
	if r := repository_get(alice, id); r == nil || r.rev != synced.Rev {
		t.Errorf("the #sync's revision is not the repository's: %v", r)
	}
	if _, status := atproto_json(t, "/xrpc/com.atproto.sync.getRepoStatus?did="+did); status["active"] != true {
		t.Errorf("getRepoStatus = %v", status)
	}
	if user, account, _ := atproto_identity(did); user == nil || row_string(account, "id") != id {
		t.Error("the identity is not registered to the arrived account")
	}

	// Moved on at the directory itself while this server's copy of the
	// identity still names it here: activating reads the directory as it
	// stands, and refuses.
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("deactivateAccount = %d", w.Code)
	}
	if _, _, err := plc_last(ctx, did); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) {
		log := f.logs[did]
		previous, _ := plc_cid(log[len(log)-1])
		away := map[string]any{}
		for key, value := range log[len(log)-1] {
			away[key] = value
		}
		away["prev"] = previous
		away["verificationMethods"] = map[string]any{"atproto": "did:key:zQ3shunBKsXixLxKtC5qeSG9E4J5RkGN57im31pcTzbNQnm5w"}
		f.logs[did] = append(log, away)
	})
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusBadRequest || !atproto_deactivated(account_hosted_get(alice, id)) {
		t.Errorf("THE POINT: activating an account whose identity the directory now names elsewhere = %d %v", w.Code, answer)
	}
}

// TestXrpcAccountLevel: taking the account off the network or back on, and
// importing a repository into it, need the account itself - a session made
// with a password the user minted - and no OAuth client's grant, however
// wide; a refused request changes nothing.
func TestXrpcAccountLevel(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	for name, token := range map[string]string{
		"transition:generic": xrpc_grant(t, alice, xrpc_client, "atproto", "transition:generic"),
		"repo:*":             xrpc_grant(t, alice, xrpc_client, "atproto", "repo:*"),
	} {
		for _, method := range []string{"com.atproto.server.deactivateAccount", "com.atproto.server.activateAccount", "com.atproto.repo.importRepo"} {
			if w, answer := xrpc_call(t, "POST", method, token, nil, map[string]string{"Content-Type": "application/vnd.ipld.car"}); w.Code != http.StatusForbidden || answer["error"] != "InsufficientScope" {
				t.Errorf("THE POINT: %s with a client's %s grant = %d %v", method, name, w.Code, answer)
			}
		}
	}
	if atproto_deactivated(account_hosted_get(alice, "b1")) {
		t.Error("THE POINT: a client's grant took the account off the network")
	}
	access, _ := xrpc_signin(t, alice)
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK || !atproto_deactivated(account_hosted_get(alice, "b1")) {
		t.Errorf("deactivateAccount with the account's own session = %d", w.Code)
	}
}

// TestXrpcHome: a hosted fediverse or Bluesky account's home feed is set,
// shown with the account and cleared; another account has none, and an
// identifier that is not a feed's is refused.
func TestXrpcHome(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	permission_grant(alice, "app2", "account:*")
	update := func(id string, home string) error {
		_, err := api_account_update(thread, fn, sl.Tuple{sl.String(id)}, []sl.Tuple{{sl.String("home"), sl.String(home)}})
		return err
	}
	shown := func(id string) any {
		row, _ := db_user(alice, "user").row("select id, type, label, identifier, data, created, verified, enabled, \"default\", device from accounts where id=?", id)
		return account_present(alice, row)["home"]
	}
	feed := "1" + strings.Repeat("a", 49)
	if err := update("b1", feed); err != nil {
		t.Fatal(err)
	}
	if shown("b1") != feed {
		t.Errorf("home shown = %v", shown("b1"))
	}
	if err := update("b1", "not a feed"); err == nil {
		t.Error("an identifier that is not a feed's was taken")
	}
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	if err := update("x1", feed); err == nil {
		t.Error("an XMPP account was given a home feed")
	}
	if shown("x1") != nil {
		t.Errorf("an XMPP account shows a home feed: %v", shown("x1"))
	}
	if err := update("b1", ""); err != nil {
		t.Fatal(err)
	}
	if shown("b1") != "" {
		t.Errorf("home after clearing = %v", shown("b1"))
	}
}

// TestXRPCPasswordLimited: a password an app tries, to sign in or to take an
// account arriving, counts against the sign-in limit per address and domain
// when it is wrong, and a right one gives back its own try without forgiving
// the wrong ones.
func TestXRPCPasswordLimited(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	saved := rate_limit_login
	rate_limit_login = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 300}
	t.Cleanup(func() { rate_limit_login = saved })
	password := password_mint(alice, "b1", "bluesky", "Phone")
	for _, c := range []struct {
		name   string
		body   func(string) map[string]any
		wrong  int
		passed int
	}{
		{"com.atproto.server.createSession", func(given string) map[string]any {
			return map[string]any{"identifier": "alice.example.com", "password": given}
		}, http.StatusUnauthorized, http.StatusOK},
		// Alice's account is waiting for none to arrive, which a right
		// password is told once it has passed.
		{"com.atproto.server.createAccount", func(given string) map[string]any {
			return map[string]any{"handle": "alice.example.com", "did": "did:plc:arriving", "password": given}
		}, http.StatusBadRequest, http.StatusBadRequest},
	} {
		rate_limit_login.reset(rate_limit_password_key("192.0.2.1", "example.com"))
		try := func(given string) (int, map[string]any) {
			t.Helper()
			w, answer := xrpc_call(t, "POST", c.name, "", c.body(given), nil)
			return w.Code, answer
		}
		for range 2 {
			if status, answer := try("mochi-wrong"); status != c.wrong {
				t.Fatalf("CONTROL: %s with a wrong password = %d %v", c.name, status, answer)
			}
		}
		if status, answer := try(password); status != http.StatusTooManyRequests || answer["error"] != "RateLimitExceeded" {
			t.Errorf("THE POINT: %s past the limit = %d %v", c.name, status, answer)
		}
		rate_limit_login.reset(rate_limit_password_key("192.0.2.1", "example.com"))
		try("mochi-wrong")
		if status, answer := try(password); status != c.passed || answer["error"] == "RateLimitExceeded" || answer["error"] == "InvalidInviteCode" {
			t.Fatalf("CONTROL: %s with the right password = %d %v", c.name, status, answer)
		}
		if status, answer := try("mochi-wrong"); status != c.wrong {
			t.Errorf("THE POINT: a right password to %s was charged as a wrong one: %d %v", c.name, status, answer)
		}
		if status, answer := try("mochi-wrong"); status != http.StatusTooManyRequests {
			t.Errorf("THE POINT: a right password to %s forgave the wrong one before it: %d %v", c.name, status, answer)
		}
	}
}

// xrpc_test_standing is the last #account event on the stream, or nil.
func xrpc_test_standing(t *testing.T) *comatproto.SyncSubscribeRepos_Account {
	t.Helper()
	all := stream_events(t, 0)
	for i := len(all) - 1; i >= 0; i-- {
		if all[i].RepoAccount != nil {
			return all[i].RepoAccount
		}
	}
	return nil
}

// TestXrpcActivationTakedown: a takedown made while activateAccount waits on
// the directory stands: the activation, reading the account again under the
// repository's writer, is refused and changes nothing, and the last word the
// relays have is the takedown's.
func TestXrpcActivationTakedown(t *testing.T) {
	alice, _, _, plc := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: deactivateAccount = %d", w.Code)
	}
	plc.lock.Lock()
	done := make(chan int, 1)
	go func() {
		code, _, _ := repository_test_xrpc("POST", "com.atproto.server.activateAccount", access, nil)
		done <- code
	}()
	// The activation has read the account and waits on the directory.
	time.Sleep(300 * time.Millisecond)
	atproto_takedown(alice, account_hosted_get(alice, "b1"), true)
	plc.lock.Unlock()
	code := <-done
	row := account_hosted_get(alice, "b1")
	if code != http.StatusBadRequest {
		t.Errorf("THE POINT: an activation the takedown overtook = %d", code)
	}
	if !atproto_down(row) || !atproto_deactivated(row) {
		t.Errorf("THE POINT: after the activation the account is taken down %v and deactivated %v", atproto_down(row), atproto_deactivated(row))
	}
	if standing := xrpc_test_standing(t); standing == nil || standing.Active || standing.Status == nil || *standing.Status != "takendown" {
		t.Errorf("THE POINT: the relays' last word on the account = %+v", standing)
	}
}

// TestXrpcActivationAgain: asking for the state the account is in already
// changes nothing and tells the relays nothing, asked one after another or at
// once, and reads nothing from the directory; a change past the account's
// share of the relay's budget is refused with nothing changed or sent.
func TestXrpcActivationAgain(t *testing.T) {
	alice, _, _, plc := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	events := len(stream_events(t, 0))
	plc.set(func(f *plc_fake) { f.reads = 0 })
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Errorf("activating an active account = %d", w.Code)
	}
	plc.lock.Lock()
	reads := plc.reads
	plc.lock.Unlock()
	if after := len(stream_events(t, 0)); after != events || reads != 0 {
		t.Errorf("THE POINT: activating an active account sent %d events and read the directory %d times", after-events, reads)
	}

	// Two at once, both reading the account active before either takes the
	// writer.
	release := repository_lock(alice, "b1")
	var wg sync.WaitGroup
	codes := make(chan int, 2)
	for range 2 {
		wg.Go(func() {
			code, _, _ := repository_test_xrpc("POST", "com.atproto.server.deactivateAccount", access, nil)
			codes <- code
		})
	}
	time.Sleep(300 * time.Millisecond)
	release()
	wg.Wait()
	close(codes)
	for code := range codes {
		if code != http.StatusOK {
			t.Errorf("deactivateAccount at once = %d", code)
		}
	}
	for range 3 {
		if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK {
			t.Errorf("deactivating a deactivated account = %d", w.Code)
		}
	}
	if after := len(stream_events(t, 0)); after != events+1 {
		t.Errorf("THE POINT: five deactivations sent %d events, want one", after-events)
	}

	// Past the account's share of the budget.
	did := atproto_did(account_hosted_get(alice, "b1"))
	spent, _ := atproto_budget_spent(did)
	atproto_budget_hour = 2 * spent
	before := len(stream_events(t, 0))
	if w, answer := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusTooManyRequests || answer["error"] != "RateLimitExceeded" {
		t.Errorf("THE POINT: an activation past the account's share = %d %v", w.Code, answer)
	}
	if !atproto_deactivated(account_hosted_get(alice, "b1")) || len(stream_events(t, 0)) != before {
		t.Error("THE POINT: an activation refused by the budget changed the account or told the relays")
	}
	atproto_budget_hour = 1500
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusOK || atproto_deactivated(account_hosted_get(alice, "b1")) {
		t.Errorf("CONTROL: activating with the budget free = %d", w.Code)
	}
}

// TestXrpcActivationPastServerBudget: with the server's relay budget spent by
// other accounts, an account arriving from another server is still activated
// the first time, its events told, as a takedown's are, held by its own share
// alone; every other change of status is held to the server's budget too, so
// toggling an account cannot spend past it.
func TestXrpcActivationPastServerBudget(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	did := atproto_did(account_hosted_get(alice, "b1"))
	other := "did:plc:" + strings.Repeat("o", 24)
	spent, _ := atproto_budget_spent(did)
	for range spent + 20 {
		stream_append(other, "example.com", "#account", map[string]any{"did": other, "active": true})
	}
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if _, refused := atproto_budget_reserve(did, "example.com", 1, false, false); refused == nil {
		t.Fatal("CONTROL: the server's budget is not spent")
	}
	set := func(changes map[string]any) {
		t.Helper()
		if err := db_user_brief(alice, "user").account_data_set("b1", changes); err != nil {
			t.Fatal(err)
		}
	}
	call := func(method string) int {
		w, _ := xrpc_call(t, "POST", method, access, nil, nil)
		return w.Code
	}

	before := stream_last()
	if code := call("com.atproto.server.deactivateAccount"); code != http.StatusOK || !atproto_deactivated(account_hosted_get(alice, "b1")) || stream_last() == before {
		t.Errorf("THE POINT: a deactivation with the server's budget spent by others = %d, the account kept from leaving", code)
	}

	// An account arriving afresh: its identifier has sent nothing here.
	networks_database().exec("delete from firehose where did=?", did)
	used, _ = atproto_budget_used("example.com")
	atproto_budget_hour = used
	set(map[string]any{"deactivated": true, "arriving": true})
	before = stream_last()
	if code := call("com.atproto.server.activateAccount"); code != http.StatusOK || atproto_deactivated(account_hosted_get(alice, "b1")) || stream_last() == before {
		t.Errorf("THE POINT: an arriving account's first activation with the server's budget spent = %d, the account left dark", code)
	}

	// Removed and added again, arriving once more within the day.
	set(map[string]any{"deactivated": true, "arriving": true})
	before = stream_last()
	if code := call("com.atproto.server.activateAccount"); code != http.StatusTooManyRequests || !atproto_deactivated(account_hosted_get(alice, "b1")) || stream_last() != before {
		t.Errorf("THE POINT: an arriving account's second first activation with the server's budget spent = %d, and went past it", code)
	}

	set(map[string]any{"deactivated": true, "arriving": nil})
	before = stream_last()
	if code := call("com.atproto.server.activateAccount"); code != http.StatusTooManyRequests || !atproto_deactivated(account_hosted_get(alice, "b1")) || stream_last() != before {
		t.Errorf("THE POINT: an activation of an account arrived already, with the server's budget spent = %d, and went past it", code)
	}
}

// TestXrpcBudgetByHost: the relay's budget is each host's. A burst of events
// told through another host, the oldest of the hour, and more reserved there,
// leave a client's write going within what its account's host has left, and
// the rate-limit headers a change past it is refused with as they were; an
// event of its own host counts.
func TestXrpcBudgetByHost(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	did := atproto_did(account_hosted_get(alice, "b1"))
	saved := atproto_budget_share
	atproto_budget_share = 1
	t.Cleanup(func() { atproto_budget_share = saved })
	other, neighbour := "did:plc:"+strings.Repeat("o", 24), "did:plc:"+strings.Repeat("n", 24)
	// The events of the account's host in the hour, counted here apart from
	// the budget's own count.
	own := func() int64 {
		return networks_database().integer64("select count(*) from firehose where host='example.com' and created>?", now()-3600)
	}
	for range 20 {
		stream_append(other, "other.example", "#account", map[string]any{"did": other, "active": true})
	}
	networks_database().exec("update firehose set created=created-3000 where host='other.example'")
	// Events reserved at the other host for commits under way.
	release, refusal := atproto_budget_reserve(other, "other.example", 20, false, false)
	if refusal != nil {
		t.Fatalf("CONTROL: the other host's reservation was refused: %v", refusal)
	}

	// Room for one commit at the account's host.
	atproto_budget_hour = own() + 1
	if w, _ := xrpc_call(t, "POST", "com.atproto.repo.createRecord", access, map[string]any{"repo": did, "collection": "com.example.note", "record": map[string]any{"body": "Within its host's budget"}}, nil); w.Code != http.StatusOK {
		t.Errorf("THE POINT: a write within its host's budget, another host's spent and reserved past it = %d %s", w.Code, w.Body.String())
	}
	release()

	// An activation, three events, where the account's host has room for two.
	atproto_budget_hour = 1500
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("deactivateAccount = %d %s", w.Code, w.Body.String())
	}
	refused := func() (*httptest.ResponseRecorder, int64) {
		t.Helper()
		w, _ := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil)
		oldest := networks_database().integer64("select min(created) from firehose where host='example.com' and created>?", now()-3600)
		return w, oldest + 3600
	}
	atproto_budget_hour = own() + 2
	w, reset := refused()
	if w.Code != http.StatusTooManyRequests || w.Header().Get("RateLimit-Remaining") != "2" || w.Header().Get("RateLimit-Reset") != strconv.FormatInt(reset, 10) {
		t.Errorf("THE POINT: an activation past its host's budget, another host's spent past it = %d, remaining %q reset %q, want 429, 2 and %d", w.Code, w.Header().Get("RateLimit-Remaining"), w.Header().Get("RateLimit-Reset"), reset)
	}
	stream_append(neighbour, "example.com", "#account", map[string]any{"did": neighbour, "active": true})
	if w, _ := refused(); w.Code != http.StatusTooManyRequests || w.Header().Get("RateLimit-Remaining") != "1" {
		t.Errorf("CONTROL: an event of the account's own host left the activation = %d, remaining %q, want 429 and 1", w.Code, w.Header().Get("RateLimit-Remaining"))
	}
}

// TestAtprotoAccountEventsBudgeted: with the server's relay budget spent by
// others, a new account is made all the same, the relays told of it later
// rather than past the budget; a removal tells them past it, held to the
// account's share, and with that share spent too still removes the account,
// its tombstone telling them.
func TestAtprotoAccountEventsBudgeted(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	other := "did:plc:" + strings.Repeat("o", 24)
	for range 40 {
		stream_append(other, "example.com", "#account", map[string]any{"did": other, "active": true})
	}
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	told := func(did string, kind string) bool {
		n := networks_database().integer("select count(*) from firehose where did=? and kind=?", did, kind)
		return n > 0
	}

	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatalf("THE POINT: a new account with the server's budget spent = %v", err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	if did == "" || repository_get(alice, "b1") == nil {
		t.Fatal("THE POINT: the new account was not made")
	}
	if told(did, "#identity") || told(did, "#account") {
		t.Error("THE POINT: the new account's events went past the server's budget")
	}

	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if restore_test_deleted(t, did) != 1 {
		t.Error("THE POINT: a removal with the server's budget spent by others did not tell the relays the account is deleted")
	}

	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b2', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	if err := keypairs_create(alice, "b2", "bluesky"); err != nil {
		t.Fatal(err)
	}
	atproto_budget_hour = 1500
	if err := atproto_account_create(ctx, alice, "b2"); err != nil {
		t.Fatal(err)
	}
	second := atproto_did(account_hosted_get(alice, "b2"))
	if !told(second, "#identity") {
		t.Error("CONTROL: a new account within the budget was not announced")
	}
	saved := atproto_budget_share
	atproto_budget_share = 0
	t.Cleanup(func() { atproto_budget_share = saved })
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b2")}, nil); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b2") != nil {
		t.Error("THE POINT: a removal with the account's share spent was refused")
	}
	if kind, _ := plc.last(second)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("THE POINT: the identity of an account removed with its share spent was not ended: %v", kind)
	}
	if restore_test_deleted(t, second) != 1 {
		t.Error("THE POINT: a removal with the account's share spent did not tell the relays the account is deleted")
	}
}

// TestXrpcDeactivateCommitsWaiting: what waits for the budget when the
// account is deactivated is committed then, going to no relay, so the
// repository holds every write: nothing is left for the drain, which passes
// a deactivated account by, or dropped with the account.
func TestXrpcDeactivateCommitsWaiting(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, _ := xrpc_signin(t, alice)
	did := atproto_did(account_hosted_get(alice, "b1"))
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if repository_test_write(t, alice, "b1", "3waits", "Waits", true) {
		t.Fatal("CONTROL: a sourced write went with the budget spent")
	}
	atproto_budget_hour = 1500
	if repository_test_waiting(alice, "b1") != 1 {
		t.Fatal("CONTROL: the write does not wait")
	}
	events := len(stream_events(t, 0))
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.deactivateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("deactivateAccount = %d %s", w.Code, w.Body.String())
	}
	if n := repository_test_waiting(alice, "b1"); n != 0 {
		t.Errorf("THE POINT: %d writes still wait on a deactivated account", n)
	}
	all := stream_events(t, 0)
	if len(all) != events+1 || all[events].RepoAccount == nil {
		t.Errorf("THE POINT: deactivating sent %d events, want the #account alone", len(all)-events)
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.activateAccount", access, nil, nil); w.Code != http.StatusOK {
		t.Fatalf("activateAccount = %d %s", w.Code, w.Body.String())
	}
	_, repo, _ := repository_test_archive(t, did)
	if _, _, err := repo.GetRecordBytes(context.Background(), syntax.NSID("app.bsky.feed.post"), syntax.RecordKey("3waits")); err != nil {
		t.Errorf("THE POINT: the write that waited is not in the repository: %v", err)
	}
}

// TestXrpcQuietUserWritesNothing: a Bluesky app's session of a user closing
// their account, which the closing leaves in place, is refused as one never
// given, a write and a renewal alike, and what waits for the budget is not
// committed by the drain; once the closing is cancelled the session goes on
// and what waited is committed.
func TestXrpcQuietUserWritesNothing(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, refresh := xrpc_signin(t, alice)
	did := atproto_did(account_hosted_get(alice, "b1"))
	ctx := context.Background()
	users := db_open("db/users.db")
	// The test's users table predates the purge timestamp a closing sets.
	if found, _ := users.exists("select 1 from pragma_table_info('users') where name='purge'"); !found {
		users.exec("alter table users add column purge integer not null default 0")
	}
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, alice.UID)
		xmpp_shown_lock.Unlock()
	})
	used, _ := atproto_budget_used("example.com")
	atproto_budget_hour = used
	if repository_test_write(t, alice, "b1", "3waits", "Waits", true) {
		t.Fatal("CONTROL: a sourced write went with the budget spent")
	}
	atproto_budget_hour = 1500
	if repository_test_waiting(alice, "b1") != 1 {
		t.Fatal("CONTROL: the write does not wait")
	}
	write := func(token string, body string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		return xrpc_call(t, "POST", "com.atproto.repo.createRecord", token, map[string]any{"repo": did, "collection": "com.example.note", "record": map[string]any{"body": body}}, nil)
	}

	users.exec("update users set status='closing', purge=? where uid=?", now()+3600, alice.UID)
	sequence := stream_last()
	here, _ := write(access, "While closing")
	absent, _ := write("mochi-"+uid(), "While closing")
	if here.Code == http.StatusOK || here.Code != absent.Code || here.Body.String() != absent.Body.String() {
		t.Errorf("THE POINT: a closing user's app wrote = %d %s, a token never given = %d %s", here.Code, here.Body.String(), absent.Code, absent.Body.String())
	}
	here, _ = xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil)
	absent, _ = xrpc_call(t, "POST", "com.atproto.server.refreshSession", "mochi-"+uid(), nil, nil)
	if here.Code == http.StatusOK || here.Code != absent.Code || here.Body.String() != absent.Body.String() {
		t.Errorf("THE POINT: a closing user's app renewed its session = %d %s, a token never given = %d %s", here.Code, here.Body.String(), absent.Code, absent.Body.String())
	}
	if made := atproto_drain(ctx); made != 0 || repository_test_waiting(alice, "b1") != 1 {
		t.Errorf("THE POINT: the drain made %d commits for a closing user, %d writes still waiting, want none made and 1", made, repository_test_waiting(alice, "b1"))
	}
	if last := stream_last(); last != sequence {
		t.Errorf("THE POINT: %d events went out for a closing user", last-sequence)
	}

	if refusal := closure_cancel(alice.UID); refusal != nil {
		t.Fatalf("CONTROL: the cancel was refused: %v", refusal.Key)
	}
	if made := atproto_drain(ctx); made != 1 || repository_test_waiting(alice, "b1") != 0 {
		t.Errorf("THE POINT: the drain made %d commits once the closing was cancelled, %d writes still waiting, want 1 and none", made, repository_test_waiting(alice, "b1"))
	}
	if w, _ := write(access, "Back"); w.Code != http.StatusOK {
		t.Errorf("CONTROL: the app's write once the closing was cancelled = %d %s", w.Code, w.Body.String())
	}
	if w, _ := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil); w.Code != http.StatusOK {
		t.Errorf("THE POINT: the renewal refused while closing ended the session: %d %s", w.Code, w.Body.String())
	}
}

// TestXrpcSuspendedSessionKept: a Bluesky app's session of a suspended user
// is refused renewal as one never given, and kept, for the app to go on with
// once the suspension is lifted: a suspension longer than the refresh token
// lasts unused counts nothing toward it, at the renewal or in the sweep. An
// active user's session rested as long is ended.
func TestXrpcSuspendedSessionKept(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	users, sessions := db_open("db/users.db"), db_open("db/sessions.db")
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, alice.UID)
		xmpp_shown_lock.Unlock()
	})
	kept := func(refresh string) bool {
		found, _ := users.exists("select 1 from tokens where refresh=?", token_hash(refresh))
		return found
	}
	renew := func(refresh string) *httptest.ResponseRecorder {
		t.Helper()
		w, _ := xrpc_call(t, "POST", "com.atproto.server.refreshSession", refresh, nil, nil)
		return w
	}
	long := now() - xrpc_refresh_lifetime - 86400
	// A session rested past its life: its access token's life long past, and
	// unused since. A suspended user's rest is held as it was when the
	// suspension began (tokens_lapsed), however long it lasts.
	age := func(access string) {
		users.exec("update tokens set created=?, expires=? where hash=?", long, long+xrpc_access_lifetime, token_hash(access))
		if !user_suspended(alice.UID) {
			sessions.exec("update accesses set used=? where hash=?", long, token_hash(access))
		}
	}
	access, refresh := xrpc_signin(t, alice)

	user_suspend(alice.UID)
	here, absent := renew(refresh), renew("mochi-"+uid())
	if here.Code == http.StatusOK || here.Code != absent.Code || here.Body.String() != absent.Body.String() || !kept(refresh) {
		t.Errorf("THE POINT: a suspended user's app renewed = %d %s, a token never given = %d %s, kept %v", here.Code, here.Body.String(), absent.Code, absent.Body.String(), kept(refresh))
	}
	age(access)
	if w := renew(refresh); w.Code == http.StatusOK || !kept(refresh) {
		t.Errorf("THE POINT: a suspended user's session rested past its life renewed = %d, kept %v", w.Code, kept(refresh))
	}
	tokens_sweep()
	if !kept(refresh) {
		t.Error("THE POINT: the sweep ended a suspended user's session")
	}
	user_activate(alice.UID)
	tokens_sweep()
	if !kept(refresh) {
		t.Error("THE POINT: the sweep ended a session kept through a long suspension")
	}
	if w := renew(refresh); w.Code != http.StatusOK {
		t.Errorf("THE POINT: a session kept through a long suspension did not renew once it was lifted: %d %s", w.Code, w.Body.String())
	}

	access, refresh = xrpc_signin(t, alice)
	age(access)
	if w := renew(refresh); w.Code == http.StatusOK || kept(refresh) {
		t.Errorf("CONTROL: an active user's session rested past its life = %d, kept %v", w.Code, kept(refresh))
	}
}

// TestXrpcImportActivated: an import that waited for the repository's writer
// while the account was activated is refused under it, writing nothing.
func TestXrpcImportActivated(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	access, _ := xrpc_signin(t, alice)
	db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": true})
	_, record, _, err := repository_encode(repository_test_post("Imported late"))
	if err != nil {
		t.Fatal(err)
	}
	archive := repository_test_car(t, did, map[string][]byte{"app.bsky.feed.post/3late": record}, "")
	release := repository_lock(alice, "b1")
	done := make(chan int, 1)
	go func() {
		code, _, _ := repository_test_xrpc("POST", "com.atproto.repo.importRepo", access, archive)
		done <- code
	}()
	// Past its checks of the account, the import waits for the writer.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, busy := xrpc_importing.Load(alice.UID + "/b1"); busy {
			break
		}
		if time.Now().After(deadline) {
			release()
			t.Fatal("CONTROL: the import did not start")
		}
	}
	time.Sleep(100 * time.Millisecond)
	db_user_brief(alice, "user").account_data_set("b1", map[string]any{"deactivated": nil})
	release()
	if code := <-done; code != http.StatusBadRequest {
		t.Errorf("THE POINT: an import into an account activated meanwhile = %d", code)
	}
	if id, _ := repository_record(alice, "b1", "app.bsky.feed.post", "3late"); id != "" {
		t.Error("THE POINT: the import into an active account wrote its records")
	}
}

// TestAccountDataAtOnce: a writer of one key of an account's data -
// mochi.account.update setting its home feed, or its labellers - that read
// the account before another writer changed another key, and wrote after it,
// keeps the other's change.
func TestAccountDataAtOnce(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	defer db.close()
	feed := "1" + strings.Repeat("b", 49)
	labeler := "did:plc:" + strings.Repeat("c", 24)
	for _, c := range []struct {
		key   string
		value sl.Value
		other string
		given any
	}{
		{"home", sl.String(feed), "labelers", []string{labeler}},
		{"labelers", sl.NewList([]sl.Value{sl.String(labeler)}), "home", feed},
	} {
		if err := db.account_data_set("b1", map[string]any{"home": nil, "labelers": nil}); err != nil {
			t.Fatal(err)
		}
		// The other writer holds the database; the update reads the
		// account and waits for it to write.
		tx, err := db.internal.BeginTx(context.Background(), db_transaction_options)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := api_account_update(thread, fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String(c.key), c.value}})
			done <- err
		}()
		time.Sleep(300 * time.Millisecond)
		if _, err := tx.Exec("update accounts set data=json_set(data, ?, json(?)) where id='b1'", "$."+c.other, json_encode(c.given)); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		data := account_data(account_hosted_get(alice, "b1"))
		if fmt.Sprint(data["home"]) != feed || fmt.Sprint(data["labelers"]) != "["+labeler+"]" {
			t.Errorf("THE POINT: setting %s while %s was changed left %v", c.key, c.other, data)
		}
	}
}

// TestAccountModelAtOnce: mochi.account.update's model is an AI account's
// alone - a hosted Bluesky account's is refused, its data as it was - and on
// an AI account writes that key alone, so another key changed after the update
// read the account is kept; the identifier names the model, or the default.
func TestAccountModelAtOnce(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	defer db.close()
	update := func(id string, model string) error {
		_, err := api_account_update(thread, fn, sl.Tuple{sl.String(id)}, []sl.Tuple{{sl.String("model"), sl.String(model)}})
		return err
	}

	before := account_data(account_hosted_get(alice, "b1"))
	if err := update("b1", "anything"); err == nil {
		t.Error("THE POINT: a hosted Bluesky account took a model")
	}
	if after := account_data(account_hosted_get(alice, "b1")); after["model"] != nil || json_encode(after) != json_encode(before) {
		t.Errorf("THE POINT: the Bluesky account's data after a model = %v, was %v", after, before)
	}

	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('a1', 'claude', '', 'default', '{\"api_key\":\"secret\"}', 1, 1)")
	// The other writer holds the database; the update reads the account and
	// waits for it to write.
	tx, err := db.internal.BeginTx(context.Background(), db_transaction_options)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- update("a1", "claude-test") }()
	time.Sleep(300 * time.Millisecond)
	if _, err := tx.Exec("update accounts set data=json_set(data, '$.api_key', 'rotated') where id='a1'"); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	row, _ := db.row("select identifier, data from accounts where id='a1'")
	data := account_data(row)
	if data["model"] != "claude-test" || data["api_key"] != "rotated" || row_string(row, "identifier") != "claude-test" {
		t.Errorf("THE POINT: setting the model while the key was changed left %v, identifier %q", data, row_string(row, "identifier"))
	}
	if err := update("a1", ""); err != nil {
		t.Fatal(err)
	}
	row, _ = db.row("select identifier, data from accounts where id='a1'")
	if data := account_data(row); data["model"] != nil || data["api_key"] != "rotated" || row_string(row, "identifier") != "default" {
		t.Errorf("the model cleared left %v, identifier %q", data, row_string(row, "identifier"))
	}
}

// TestAccountSetColumns: a change of one column of an account writes that
// column alone, so a change another writer makes to the data meanwhile is
// not written back over; a change of keys of the data leaves its other keys.
func TestAccountSetColumns(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	db := db_user(alice, "user")
	defer db.close()
	db.exec("create trigger accounts_data_guard before update of data on accounts begin select raise(abort, 'the data was written'); end")
	func() {
		defer func() {
			if failure := recover(); failure != nil {
				t.Errorf("THE POINT: changing the label wrote the data: %v", failure)
			}
		}()
		db.account_set("b1", map[string]any{"label": "Renamed"})
	}()
	db.exec("drop trigger accounts_data_guard")
	if row := account_hosted_get(alice, "b1"); row_string(row, "label") != "Renamed" {
		t.Errorf("the label = %q", row_string(row, "label"))
	}
	before := account_data(account_hosted_get(alice, "b1"))
	if err := db.account_data_set("b1", map[string]any{"home": nil, "labelers": []string{"did:plc:labeler"}}); err != nil {
		t.Fatal(err)
	}
	after := account_data(account_hosted_get(alice, "b1"))
	if _, held := after["home"]; held || fmt.Sprint(after["labelers"]) != "[did:plc:labeler]" {
		t.Errorf("THE POINT: the keys changed = %v", after)
	}
	for key, value := range before {
		if key != "home" && fmt.Sprint(after[key]) != fmt.Sprint(value) {
			t.Errorf("THE POINT: %s changed from %v to %v", key, value, after[key])
		}
	}
}

// xrpc_renew drives a refresh of an old-style session by its refresh token
// at example.com, from any goroutine: a panic in it, as a write that fails
// raises, answers 500 as the server's recovery does.
func xrpc_renew(refresh string) (*httptest.ResponseRecorder, map[string]any) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "https://example.com/xrpc/com.atproto.server.refreshSession", nil)
	c.Request.Host = "example.com"
	c.Request.Header.Set("Authorization", "Bearer "+refresh)
	panicked := func() (failed bool) {
		defer func() {
			if recover() != nil {
				failed = true
			}
		}()
		atproto_route(c)
		return false
	}()
	if panicked {
		w = httptest.NewRecorder()
		w.WriteHeader(http.StatusInternalServerError)
	}
	var answer map[string]any
	json.Unmarshal(w.Body.Bytes(), &answer)
	return w, answer
}

// TestXrpcRefreshRedeemedOnce: an old-style session's refresh token redeemed
// twice at once, as an app retrying a request it took for lost does, renews
// the session once: the redeem that ends the old session first mints, the
// other is refused, and one session is left.
func TestXrpcRefreshRedeemedOnce(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	_, refresh := xrpc_signin(t, alice)
	sessions := func() int {
		return db_open("db/users.db").integer("select count(*) from tokens where user=? and account='b1' and kind=? and network='bluesky'", alice.UID, token_signin)
	}
	if n := sessions(); n != 1 {
		t.Fatalf("CONTROL: %d sessions after signing in", n)
	}
	// Each redeem waits, once past its reading of the session, for the other
	// to be past its own.
	saved := xrpc_refreshing
	t.Cleanup(func() { xrpc_refreshing = saved })
	var lock sync.Mutex
	arrived := 0
	both := make(chan struct{})
	xrpc_refreshing = func() {
		lock.Lock()
		arrived++
		if arrived == 2 {
			close(both)
		}
		lock.Unlock()
		select {
		case <-both:
		case <-time.After(5 * time.Second):
		}
	}
	statuses := make(chan int, 2)
	for range 2 {
		go func() {
			w, _ := xrpc_renew(refresh)
			statuses <- w.Code
		}()
	}
	var answered []int
	for range 2 {
		select {
		case status := <-statuses:
			answered = append(answered, status)
		case <-time.After(20 * time.Second):
			t.Fatal("CONTROL: a redeem did not end")
		}
	}
	lock.Lock()
	reached := arrived
	lock.Unlock()
	if reached != 2 {
		t.Fatalf("CONTROL: %d redeems reached the ending of the session, want 2", reached)
	}
	slices.Sort(answered)
	if !slices.Equal(answered, []int{http.StatusOK, http.StatusBadRequest}) {
		t.Errorf("THE POINT: a refresh token redeemed twice at once answered %v, want one renewal and one refusal", answered)
	}
	if n := sessions(); n != 1 {
		t.Errorf("THE POINT: %d sessions after a refresh token was redeemed twice at once, want 1", n)
	}
}

// TestXrpcRefreshFailed: a refresh of an old-style session whose read of the
// refresh token, of where its account is reached, of its user, of its account
// or of when it was last used fails in the database, or whose ending of the
// old session fails, as a write held up past its busy timeout does, is asked
// to come back rather than told its session has expired: the session is
// kept, and the next refresh renews it. A refresh token that is not there is
// refused as before.
func TestXrpcRefreshFailed(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	access, refresh := xrpc_signin(t, alice)
	users, networks, sessions, own := db_open("db/users.db"), networks_database(), db_open("db/sessions.db"), db_user(alice, "user")
	defer own.close()
	// Made longer ago than a refresh token lasts unused, and used since, so a
	// rest judged from when it was made ends it.
	users.exec("update tokens set created=? where refresh=?", now()-xrpc_refresh_lifetime-86400, token_hash(refresh))
	kept := func() bool {
		found, _ := users.exists("select 1 from tokens where refresh=? and kind=?", token_hash(refresh), token_signin)
		return found
	}
	asked := func(what string, w *httptest.ResponseRecorder, answer map[string]any) {
		t.Helper()
		if w.Code != http.StatusServiceUnavailable || answer["error"] != "NotEnoughResources" || w.Header().Get("Retry-After") == "" {
			t.Errorf("THE POINT: a refresh whose %s failed answered %d %v, Retry-After %q, want asked to come back", what, w.Code, answer, w.Header().Get("Retry-After"))
		}
		if !kept() {
			t.Errorf("THE POINT: the session is gone after a refresh whose %s failed", what)
		}
		if w, _ := xrpc_call(t, "GET", "com.atproto.server.getSession", access, nil, nil); w.Code != http.StatusOK {
			t.Errorf("THE POINT: the session's access token after a refresh whose %s failed = %d", what, w.Code)
		}
	}
	// Each read fails as one of a table it cannot find does, the table put
	// back once the refresh has been asked.
	for _, failing := range []struct {
		what  string
		db    *DB
		table string
	}{
		{"read of the refresh token", users, "tokens"},
		{"read of where the account is reached", networks, "actors"},
		{"read of the user", users, "users"},
		{"read of the account", own, "accounts"},
		{"read of when it was last used", sessions, "accesses"},
	} {
		restore := signin_test_failing(failing.db, failing.table)
		w, answer := xrpc_renew(refresh)
		restore()
		asked(failing.what, w, answer)
	}
	users.exec("create trigger busy before delete on tokens begin select raise(abort, 'database is locked'); end")
	t.Cleanup(func() { users.exec("drop trigger if exists busy") })
	w, answer := xrpc_renew(refresh)
	asked("ending of the session", w, answer)
	users.exec("drop trigger busy")

	if w, answer := xrpc_renew("mochi-" + uid()); w.Code != http.StatusBadRequest || answer["error"] != "ExpiredToken" {
		t.Errorf("CONTROL: a refresh token that is not there answered %d %v", w.Code, answer)
	}
	if w, answer := xrpc_renew(refresh); w.Code != http.StatusOK || answer["refreshJwt"] == nil {
		t.Errorf("THE POINT: a refresh once the database answers again: %d %v", w.Code, answer)
	}
}
