// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ecdsa"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"mellium.im/sasl"
)

// create_signin_test_env is create_linked_test_env with alice's handle in the
// registry, hosted Matrix and XMPP accounts beside her fediverse and Bluesky
// ones, and the login app stood in by app "login1".
func create_signin_test_env(t *testing.T) *User {
	t.Helper()
	alice := create_linked_test_env(t)
	users := db_open("db/users.db")
	users.exec("create table if not exists tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	db_open("db/sessions.db").exec("create table if not exists accesses (hash text primary key not null, user text not null, used integer not null default 0)")
	users.exec("insert into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m1', 'matrix', '', '@alice:example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	// Each recorded where its apps reach it (signin_token_arrived).
	actor_register(alice, "b1", "bluesky", "example.com", "alice")
	actor_register(alice, "m1", "matrix", "example.com", "alice")
	actor_register(alice, "x1", "xmpp", "example.com", "alice")
	saved := oauth_consent_login
	oauth_consent_login = func(a *App) bool { return a != nil && a.id == "login1" }
	t.Cleanup(func() { oauth_consent_login = saved })
	// Every test registers from httptest's one address, each afresh.
	rate_limit_registration.lock.Lock()
	rate_limit_registration.entries = make(map[string]*rate_limit_entry)
	rate_limit_registration.lock.Unlock()
	rate_limit_authorize.lock.Lock()
	rate_limit_authorize.entries = make(map[string]*rate_limit_entry)
	rate_limit_authorize.lock.Unlock()
	return alice
}

// login_thread is the login app's thread, granted the consent permission.
func login_thread(alice *User) *sl.Thread {
	return login_thread_at(alice, "example.com")
}

// login_thread_at is login_thread answering a request that came by a host,
// as the consent page's actions do.
func login_thread_at(alice *User, host string) *sl.Thread {
	app := create_external_app("login1")
	permission_grant(alice, app.id, "oauth/consent")
	thread := create_test_thread(alice, app)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "http://"+host+"/login/-/oauth/consent/request", nil)
	thread.SetLocal("action", &Action{web: c, user: alice, app: app})
	return thread
}

// signin_call drives one request to the sign-in server at example.com.
func signin_call(method string, path string, body string, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	return signin_call_at("example.com", method, path, body, headers)
}

// signin_call_at drives one request to the sign-in server at a host.
func signin_call_at(host string, method string, path string, body string, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	var reader *strings.Reader
	if body != "" {
		reader = strings.NewReader(body)
		c.Request = httptest.NewRequest(method, "http://"+host+path, reader)
		if strings.HasPrefix(body, "{") {
			c.Request.Header.Set("Content-Type", "application/json")
		} else {
			c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
	} else {
		c.Request = httptest.NewRequest(method, "http://"+host+path, nil)
	}
	for name, value := range headers {
		c.Request.Header.Set(name, value)
	}
	signin_route(c)
	var answer map[string]any
	json.Unmarshal(w.Body.Bytes(), &answer)
	return w, answer
}

// consent_id reads the request id from the redirect to the consent page.
func consent_id(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	location := w.Header().Get("Location")
	if w.Code != http.StatusFound || !strings.HasPrefix(location, "/login/oauth/consent?request=") {
		t.Fatalf("authorize answered %d %q, want the consent page", w.Code, location)
	}
	return strings.TrimPrefix(location, "/login/oauth/consent?request=")
}

// approve answers a request for an account through the login app and returns
// the code from the client's redirect.
func approve(t *testing.T, alice *User, id string, account string, feed string) (string, *url.URL) {
	t.Helper()
	thread := login_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	kwargs := []sl.Tuple{}
	if feed != "" {
		kwargs = linked_kwargs("feed", feed)
	}
	result := decoded(t)(api_oauth_approve(thread, fn, sl.Tuple{sl.String(id), sl.String(account)}, kwargs))
	location, err := url.Parse(result["url"].(string))
	if err != nil {
		t.Fatal(err)
	}
	return location.Query().Get("code"), location
}

// validate drives signin_validate for a request carrying a token.
func validate(token string, scheme string, proof string) (*Token, *httptest.ResponseRecorder) {
	return validate_at("example.com", token, scheme, proof)
}

// validate_at drives signin_validate for a request to a host.
func validate_at(host string, token string, scheme string, proof string) (*Token, *httptest.ResponseRecorder) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://"+host+"/api/v1/accounts/verify_credentials", nil)
	c.Request.Header.Set("Authorization", scheme+" "+token)
	if proof != "" {
		c.Request.Header.Set("DPoP", proof)
	}
	return signin_validate(c), w
}

// TestSigninMatrixHeld: a Matrix client's sign-in offers the user's hosted
// Matrix accounts by the address each one's handle makes, whatever its
// identifier names, and neither offers nor approves one on a handle the user
// does not hold, as a restored bundle may write.
func TestSigninMatrixHeld(t *testing.T) {
	alice := create_signin_test_env(t)
	db := db_user_brief(alice, "user")
	db.exec("update accounts set identifier='@bob:example.com' where id='m1'")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m8', 'matrix', '', '@bobby:example.com', '{\"hosted\":true,\"handle\":\"bobby\",\"domain\":\"example.com\"}', 2, 1)")
	held := signin_bound("http://example.com")
	request_store("signin_consent", &signin_request{ID: held, Client: "client-held", Redirect: "https://client.example/cb", Network: "matrix", Issuer: "http://example.com"}, signin_consent_lifetime)
	fn := sl.NewBuiltin("test", nil)
	request := decoded(t)(api_oauth_request(login_thread(alice), fn, sl.Tuple{sl.String(held)}, nil))
	offered := map[string]any{}
	accounts, _ := request["accounts"].([]any)
	for _, account := range accounts {
		entry := account.(map[string]any)
		offered[entry["id"].(string)] = entry["identifier"]
	}
	if offered["m1"] != "@alice:example.com" || len(offered) != 1 {
		t.Errorf("THE POINT: the sign-in offers %v", offered)
	}
	if _, err := api_oauth_approve(login_thread(alice), fn, sl.Tuple{sl.String(held), sl.String("m8")}, nil); err == nil {
		t.Error("THE POINT: a sign-in to a Matrix row on a handle not the user's was approved")
	}
}

// TestSigninMastodonClient: a Mastodon app registers, asks for a sign-in and
// is sent to the consent page; the login app reads the request and approves
// it for an account, choosing the home feed, among which an account not live
// here is not offered; the code becomes a lasting token
// bound to the client and the account, which the engines accept and the app
// routes do not; a wrong secret, verifier, redirect or reused code is refused;
// a refusal and a revocation go where they should; and the app's own token is
// minted with its credentials.
func TestSigninMastodonClient(t *testing.T) {
	alice := create_signin_test_env(t)
	fn := sl.NewBuiltin("test", nil)

	w, registered := signin_call("POST", "/api/v1/apps", "client_name=Tusky&redirect_uris=https%3A%2F%2Ftusky.example%2Fcb&scopes=read+write&website=https%3A%2F%2Ftusky.example", nil)
	if w.Code != 200 || registered["client_id"] == nil || registered["client_secret"] == nil {
		t.Fatalf("registration: %d %v", w.Code, registered)
	}
	client, secret := registered["client_id"].(string), registered["client_secret"].(string)
	if _, bad := signin_call("POST", "/api/v1/apps", "client_name=&redirect_uris=x", nil); bad["error"] == nil {
		t.Error("a registration without a name or a valid redirect was taken")
	}

	verifier := strings.Repeat("v", 43)
	authorize := "/oauth/authorize?client_id=" + client + "&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code&scope=read+write&state=s1&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256"
	w, _ = signin_call("GET", authorize, "", nil)
	id := consent_id(t, w)
	if w, answer := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=https%3A%2F%2Fevil.example%2Fcb&response_type=code", "", nil); w.Code != 400 || answer["error"] != "invalid_request" {
		t.Errorf("an unregistered redirect: %d %v", w.Code, answer)
	}
	if w, _ := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=token", "", nil); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "tusky.example/cb?") || !strings.Contains(w.Header().Get("Location"), "error=invalid_request") {
		t.Errorf("a wrong response type at a registered redirect: %d %q", w.Code, w.Header().Get("Location"))
	}
	if w, answer := signin_call("GET", "/oauth/authorize?client_id=nobody&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code", "", nil); w.Code != 400 || answer["error"] != "invalid_client" {
		t.Errorf("an unknown client: %d %v", w.Code, answer)
	}

	// The consent page reads the request, offering no fediverse account not
	// live here (account_live), as one a restore did not carry over is.
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f7', 'fediverse', '', '@alice@old.example', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"old.example\"}', 2, 1)")
	request := decoded(t)(api_oauth_request(login_thread(alice), fn, sl.Tuple{sl.String(id)}, nil))
	if cl, _ := request["client"].(map[string]any); cl["name"] != "Tusky" || request["network"] != "fediverse" || request["writes"] != true || request["scope"] != "read write" {
		t.Errorf("request = %v", request)
	}
	if accounts, _ := request["accounts"].([]any); len(accounts) != 1 || accounts[0].(map[string]any)["id"] != "f1" || accounts[0].(map[string]any)["home"] != "" {
		t.Errorf("accounts = %v", request["accounts"])
	}
	other := create_test_thread(alice, create_external_app("other"))
	permission_grant(alice, "other", "oauth/consent")
	if _, err := api_oauth_request(other, fn, sl.Tuple{sl.String(id)}, nil); err == nil || !strings.Contains(err.Error(), "login app") {
		t.Errorf("another app read the request: %v", err)
	}
	if _, err := api_oauth_approve(login_thread(alice), fn, sl.Tuple{sl.String(id), sl.String("b1")}, nil); err == nil || !strings.Contains(err.Error(), "fediverse") {
		t.Errorf("approving for an account on another network: %v", err)
	}
	feed := strings.Repeat("f", 50)
	code, location := approve(t, alice, id, "f1", feed)
	if location.Host != "tusky.example" || location.Query().Get("state") != "s1" || location.Query().Get("iss") != "http://example.com" || code == "" {
		t.Fatalf("approval redirect = %v", location)
	}
	if home := account_data(account_hosted_get(alice, "f1"))["home"]; home != feed {
		t.Errorf("home feed = %v, want %s", home, feed)
	}
	if value, err := api_oauth_request(login_thread(alice), fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.None {
		t.Errorf("an answered request still reads: %v %v", value, err)
	}

	// The token exchange.
	form := "grant_type=authorization_code&code=" + code + "&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&client_id=" + client + "&client_secret="
	if w, answer := signin_call("POST", "/oauth/token", form+"wrong&code_verifier="+verifier, nil); w.Code != 401 || answer["error"] != "invalid_client" {
		t.Errorf("wrong secret: %d %v", w.Code, answer)
	}
	if w, answer := signin_call("POST", "/oauth/token", form+secret+"&code_verifier=wrong", nil); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("wrong verifier: %d %v", w.Code, answer)
	}
	if _, answer := signin_call("POST", "/oauth/token", form+secret+"&code_verifier="+verifier, nil); answer["error"] != "invalid_grant" {
		t.Errorf("a code refused once is dead, but: %v", answer)
	}
	// The verifier mismatch spent the code: run the sign-in again for a token.
	w, _ = signin_call("GET", authorize, "", nil)
	code, _ = approve(t, alice, consent_id(t, w), "f1", "")
	w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&client_id="+client+"&client_secret="+secret+"&code_verifier="+verifier, nil)
	if w.Code != 200 || token["token_type"] != "Bearer" || token["scope"] != "read write" || token["expires_in"] != nil || token["refresh_token"] != nil {
		t.Fatalf("token = %d %v", w.Code, token)
	}
	access := token["access_token"].(string)
	if _, answer := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&client_id="+client+"&client_secret="+secret+"&code_verifier="+verifier, nil); answer["error"] != "invalid_grant" {
		t.Errorf("a code used twice: %v", answer)
	}
	// A lasting token has no refresh token: an empty one refreshes nothing,
	// even against a token kept with the empty one's hash, as they were.
	db_open("db/users.db").exec("update tokens set refresh=? where hash=?", token_hash(""), token_hash(access))
	if w, answer := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token=&client_id="+client+"&client_secret="+secret, nil); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: an empty refresh token refreshes nothing: %d %v", w.Code, answer)
	}

	// The engines take the token; the app routes do not.
	held, _ := validate(access, "Bearer", "")
	if held == nil || held.Kind != token_signin || held.Account != "f1" || held.Client != client || held.User != alice.UID || held.Network != "fediverse" || !signin_scopes_check(held, "write:statuses") || signin_scopes_check(held, "push") {
		t.Fatalf("validated token = %+v", held)
	}
	if token_unbound(token_validate(access)) {
		t.Error("a sign-in token passes as an app token")
	}
	listed := token_list(alice.UID, "", "")
	if len(listed) != 1 || listed[0]["kind"] != token_signin || listed[0]["client"] != client || listed[0]["account"] != "f1" {
		t.Errorf("listed tokens = %v", listed)
	}
	if _, w := validate("mochi-nonsense", "Bearer", ""); w.Code != 401 {
		t.Errorf("an unknown token: %d", w.Code)
	}

	// A refusal goes back to the client.
	w, _ = signin_call("GET", authorize, "", nil)
	refused := decoded(t)(api_oauth_refuse(login_thread(alice), fn, sl.Tuple{sl.String(consent_id(t, w))}, nil))
	if !strings.Contains(refused["url"].(string), "error=access_denied") || !strings.Contains(refused["url"].(string), "state=s1") {
		t.Errorf("refusal = %v", refused)
	}

	// The app's own token, and revocation.
	w, own := signin_call("POST", "/oauth/token", "grant_type=client_credentials&client_id="+client+"&client_secret="+secret+"&scope=read", nil)
	if w.Code != 200 || own["access_token"] == nil {
		t.Errorf("client credentials: %d %v", w.Code, own)
	}
	if w, _ := signin_call("POST", "/oauth/revoke", "token="+access+"&client_id="+client+"&client_secret="+secret, nil); w.Code != 200 {
		t.Errorf("revoke: %d", w.Code)
	}
	if held, _ := validate(access, "Bearer", ""); held != nil {
		t.Error("a revoked token still validates")
	}
}

// TestSigninMastodonJSON: a Mastodon client that sends its token and
// revocation requests as JSON, as Elk's server does, is answered as one that
// sends a form; a wrong secret in JSON is still refused.
func TestSigninMastodonJSON(t *testing.T) {
	alice := create_signin_test_env(t)
	w, registered := signin_call("POST", "/api/v1/apps", `{"client_name":"Elk","redirect_uris":"https://elk.example/cb","scopes":"read write follow push"}`, nil)
	if w.Code != 200 || registered["client_id"] == nil {
		t.Fatalf("registration: %d %v", w.Code, registered)
	}
	client, secret := registered["client_id"].(string), registered["client_secret"].(string)
	w, _ = signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=https%3A%2F%2Felk.example%2Fcb&response_type=code&scope=read+write+follow+push", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "f1", "")
	exchange := func(secret string) (*httptest.ResponseRecorder, map[string]any) {
		body, _ := json.Marshal(map[string]any{"client_id": client, "client_secret": secret, "redirect_uri": "https://elk.example/cb", "grant_type": "authorization_code", "code": code, "scope": "read write follow push"})
		return signin_call("POST", "/oauth/token", string(body), nil)
	}
	if w, answer := exchange("wrong"); w.Code != 401 || answer["error"] != "invalid_client" {
		t.Errorf("a wrong secret in JSON: %d %v", w.Code, answer)
	}
	w, token := exchange(secret)
	if w.Code != 200 || token["access_token"] == nil {
		t.Fatalf("THE POINT: the token for a code exchanged in JSON: %d %v", w.Code, token)
	}
	access := token["access_token"].(string)
	body, _ := json.Marshal(map[string]any{"token": access, "client_id": client, "client_secret": secret})
	if w, _ := signin_call("POST", "/oauth/revoke", string(body), nil); w.Code != 200 {
		t.Errorf("THE POINT: a revocation in JSON: %d", w.Code)
	}
	if held, _ := validate(access, "Bearer", ""); held != nil {
		t.Error("THE POINT: a token revoked in JSON still validates")
	}
}

// TestSigninMatrixClient: a Matrix client registers dynamically as a public
// client, must use PKCE, and signs in to a Matrix account for an expiring
// token with a refresh token and a device; refreshing rotates both and ends
// the old; another client cannot refresh it; and the revocation takes the
// refresh token too.
func TestSigninMatrixClient(t *testing.T) {
	alice := create_signin_test_env(t)
	w, registered := signin_call("POST", "/oauth/register", `{"client_name":"Element X","client_uri":"https://element.example","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"],"scope":"urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:ABCDEF"}`, nil)
	if w.Code != 201 || registered["client_id"] == nil || registered["client_secret"] != nil || registered["token_endpoint_auth_method"] != "none" {
		t.Fatalf("registration: %d %v", w.Code, registered)
	}
	client := registered["client_id"].(string)
	if w, answer := signin_call("POST", "/oauth/register", `{"client_name":"X","redirect_uris":["https://x.example/cb"],"grant_types":["implicit"]}`, nil); w.Code != 400 || answer["error"] != "invalid_client_metadata" {
		t.Errorf("an unsupported grant type: %d %v", w.Code, answer)
	}

	base := "/oauth/authorize?client_id=" + client + "&redirect_uri=https%3A%2F%2Felement.example%2Fcb&response_type=code&scope=urn%3Amatrix%3Aorg.matrix.msc2967.client%3Aapi%3A*&state=m1"
	if w, _ := signin_call("GET", base, "", nil); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "error=invalid_request") {
		t.Errorf("a public client without PKCE: %d %q", w.Code, w.Header().Get("Location"))
	}
	verifier := strings.Repeat("w", 43)
	w, _ = signin_call("GET", base+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&client_id="+client+"&code_verifier="+verifier, nil)
	if w.Code != 200 || token["refresh_token"] == nil || token["expires_in"] == nil || token["device_id"] == nil || token["token_type"] != "Bearer" {
		t.Fatalf("token = %d %v", w.Code, token)
	}
	access, refresh, device := token["access_token"].(string), token["refresh_token"].(string), token["device_id"].(string)
	if held, _ := validate(access, "Bearer", ""); held == nil || held.Network != "matrix" || held.Device != device || held.Account != "m1" {
		t.Fatalf("validated = %+v", held)
	}
	// A client naming its device in the scope signs in as that device.
	w, _ = signin_call("GET", strings.Replace(base, "client%3Aapi%3A*", "client%3Aapi%3A*%20urn%3Amatrix%3Aorg.matrix.msc2967.client%3Adevice%3AABCDEF", 1)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	named, _ := approve(t, alice, consent_id(t, w), "m1", "")
	if _, answer := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+named+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&client_id="+client+"&code_verifier="+verifier, nil); answer["device_id"] != "ABCDEF" {
		t.Errorf("THE POINT: the device the scope names: %v", answer)
	}

	// Another client cannot refresh it; the client can, once.
	w, other := signin_call("POST", "/oauth/register", `{"client_name":"Other","redirect_uris":["https://other.example/cb"]}`, nil)
	if w, answer := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+other["client_id"].(string), nil); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("another client's refresh: %d %v", w.Code, answer)
	}
	w, renewed := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+client, nil)
	if w.Code != 200 || renewed["access_token"] == access || renewed["refresh_token"] == refresh || renewed["device_id"] != device {
		t.Fatalf("refresh = %d %v", w.Code, renewed)
	}
	if held, _ := validate(access, "Bearer", ""); held != nil {
		t.Error("the old access token survived the refresh")
	}
	if _, answer := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+client, nil); answer["error"] != "invalid_grant" {
		t.Errorf("the old refresh token still works: %v", answer)
	}
	if held, _ := validate(renewed["access_token"].(string), "Bearer", ""); held == nil || held.Device != device {
		t.Error("the new access token does not validate")
	}
	if w, _ := signin_call("POST", "/oauth/revoke", "token="+renewed["refresh_token"].(string)+"&client_id="+client, nil); w.Code != 200 {
		t.Errorf("revoke by refresh token: %d", w.Code)
	}
	if held, _ := validate(renewed["access_token"].(string), "Bearer", ""); held != nil {
		t.Error("revoking by the refresh token left the access token")
	}
}

// TestSigninMatrixDeviceHeld: a Matrix client signs in as the device its
// scope names only where that device is its own or new: one another client's
// sign-in holds, a password sign-in's included, and Mochi's own device are
// refused at the exchange, minting nothing and leaving the device's sign-ins
// as they were; a client signing in again as its own device keeps it.
func TestSigninMatrixDeviceHeld(t *testing.T) {
	alice := create_signin_test_env(t)
	register := func(name string) string {
		_, registered := signin_call("POST", "/oauth/register", `{"client_name":"`+name+`","redirect_uris":["https://`+name+`.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
		return registered["client_id"].(string)
	}
	verifier := strings.Repeat("d", 43)
	signin := func(client string, name string, device string) (int, map[string]any) {
		scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:" + device
		redirect := "https://" + name + ".example/cb"
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri="+url.QueryEscape(redirect)+"&response_type=code&state=d&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "m1", "")
		w, answer := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape(redirect)+"&client_id="+client+"&code_verifier="+verifier, nil)
		return w.Code, answer
	}
	minted := func(client string, device string) int64 {
		row, _ := db_open("db/users.db").row("select count(*) as n from tokens where user=? and client=? and device=?", alice.UID, client, device)
		return row_int(row, "n")
	}
	element, other := register("element"), register("other")

	code, first := signin(element, "element", "PHONE")
	if code != 200 || first["device_id"] != "PHONE" {
		t.Fatalf("CONTROL: a client signing in as a new device: %d %v", code, first)
	}
	if code, again := signin(element, "element", "PHONE"); code != 200 || again["device_id"] != "PHONE" {
		t.Errorf("THE POINT: a client signing in again as its own device: %d %v", code, again)
	}

	if code, answer := signin(other, "other", "PHONE"); code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: another client signed in as the device a client holds: %d %v", code, answer)
	}
	if n := minted(other, "PHONE"); n != 0 {
		t.Errorf("THE POINT: the refused sign-in minted %d tokens", n)
	}
	if held, _ := validate(first["access_token"].(string), "Bearer", ""); held == nil || held.Device != "PHONE" {
		t.Error("THE POINT: the device's own sign-in ended")
	}

	// A device a password sign-in holds is another client's too.
	if m, err := signin_mint(alice, "", "Element", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, ""); err != nil || m == nil {
		t.Fatalf("a password sign-in: %v", err)
	}
	if code, answer := signin(other, "other", "LAPTOP"); code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: a client signed in as a password sign-in's device: %d %v", code, answer)
	}

	// Mochi's own device is no client's, whatever it holds.
	encryption_database(alice).exec("insert into devices (account, device, created) values ('m1', 'MOCHI', 1)")
	if code, answer := signin(element, "element", "MOCHI"); code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: a client signed in as Mochi's own device: %d %v", code, answer)
	}
	if n := minted(element, "MOCHI"); n != 0 {
		t.Errorf("THE POINT: the refused sign-in as Mochi's device minted %d tokens", n)
	}
}

// signin_hold_waiting is how many goroutines of a test wait for the hold on a
// device (signin_device_hold).
func signin_hold_waiting(t *testing.T) int {
	buffer := make([]byte, 1<<22)
	for {
		n := runtime.Stack(buffer, true)
		if n < len(buffer) {
			count := 0
			for _, routine := range strings.Split(string(buffer[:n]), "\n\n") {
				if strings.Contains(routine, "Mutex") && strings.Contains(routine, ".signin_device_hold(") && strings.Contains(routine, t.Name()) {
					count++
				}
			}
			return count
		}
		buffer = make([]byte, 2*len(buffer))
	}
}

// TestSigninRefreshRedeemedOnce: a refresh token redeemed twice at once, as a
// client retrying a request it took for lost does, renews its sign-in once:
// the redeem that ends the old tokens first mints, the other is refused, and
// one sign-in holds the device. So for a client's refresh token and for a
// password sign-in's.
func TestSigninRefreshRedeemedOnce(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("r", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:PHONE"
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=r&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	_, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
	refresh, _ := token["refresh_token"].(string)
	if refresh == "" || token["device_id"] != "PHONE" {
		t.Fatalf("CONTROL: the sign-in: %v", token)
	}
	password, err := signin_mint(alice, "", "Laptop", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, "")
	if err != nil || password == nil {
		t.Fatalf("CONTROL: a password sign-in: %v", err)
	}
	signins := func(client string, device string) int {
		return db_open("db/users.db").integer("select count(*) from tokens where user=? and account='m1' and kind=? and client=? and device=?", alice.UID, token_signin, client, device)
	}
	// twice redeems a refresh token twice, both redeems past their reading
	// of the token before either ends it: each waits for the hold on the
	// device, which the test holds until both do. Answers their statuses,
	// in order.
	twice := func(what string, device string, redeem func() int) []int {
		t.Helper()
		release := signin_device_hold(alice.UID, "m1", device)
		statuses := make(chan int, 2)
		for range 2 {
			go func() { statuses <- redeem() }()
		}
		for limit := time.Now().Add(3 * time.Second); signin_hold_waiting(t) < 2; {
			if time.Now().After(limit) {
				release()
				t.Fatalf("CONTROL: %s: the redeems did not both reach the hold", what)
			}
			time.Sleep(10 * time.Millisecond)
		}
		release()
		answered := []int{<-statuses, <-statuses}
		slices.Sort(answered)
		return answered
	}

	if statuses := twice("a client's refresh token", "PHONE", func() int {
		w, _ := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+element, nil)
		return w.Code
	}); !slices.Equal(statuses, []int{200, 400}) {
		t.Errorf("THE POINT: a client's refresh token redeemed twice at once answered %v, want one renewal and one refusal", statuses)
	}
	if n := signins(element, "PHONE"); n != 1 {
		t.Errorf("THE POINT: the client holds %d sign-ins after its refresh token was redeemed twice, want 1", n)
	}

	if statuses := twice("a password sign-in's refresh token", "LAPTOP", func() int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": password.refresh})))
		clients_refresh(c)
		return w.Code
	}); !slices.Equal(statuses, []int{200, 401}) {
		t.Errorf("THE POINT: a password sign-in's refresh token redeemed twice at once answered %v, want one renewal and one refusal", statuses)
	}
	if n := signins("", "LAPTOP"); n != 1 {
		t.Errorf("THE POINT: the password sign-in is %d sign-ins after its refresh token was redeemed twice, want 1", n)
	}
}

// TestSigninMatrixDeviceOverlap: a device is held from the check that no other
// client holds it to the minting of a sign-in's tokens, and from a refresh's
// end of the old tokens to the minting of the new, so another client's
// exchange naming the device at that moment is refused rather than minted
// beside it: as it overlaps another client's exchange, a client's refresh,
// and a password sign-in's refresh.
func TestSigninMatrixDeviceOverlap(t *testing.T) {
	alice := create_signin_test_env(t)
	register := func(name string) string {
		_, registered := signin_call("POST", "/oauth/register", `{"client_name":"`+name+`","redirect_uris":["https://`+name+`.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
		return registered["client_id"].(string)
	}
	verifier := strings.Repeat("o", 43)
	// A code for a client naming a device, and its exchange.
	coded := func(client string, name string, device string) string {
		scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:" + device
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri="+url.QueryEscape("https://"+name+".example/cb")+"&response_type=code&state=o&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "m1", "")
		return code
	}
	exchange := func(client string, name string, code string) (int, map[string]any) {
		w, answer := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://"+name+".example/cb")+"&client_id="+client+"&code_verifier="+verifier, nil)
		return w.Code, answer
	}
	holders := func(device string) int {
		return db_open("db/users.db").integer("select count(distinct client) from tokens where user=? and account='m1' and kind=? and device=?", alice.UID, token_signin, device)
	}
	saved := signin_minting
	t.Cleanup(func() { signin_minting = saved })
	// overlap runs first until it is about to mint its tokens, then second,
	// until it ends or waits for the hold on the device, and lets first mint;
	// answers what second answered.
	overlap := func(what string, first func(), second func() (int, map[string]any)) (int, map[string]any) {
		t.Helper()
		reached, proceed := make(chan struct{}), make(chan struct{})
		var arrived atomic.Bool
		signin_minting = func() {
			if arrived.CompareAndSwap(false, true) {
				close(reached)
				<-proceed
			}
		}
		defer func() { signin_minting = saved }()
		done := make(chan struct{})
		go func() {
			defer close(done)
			first()
		}()
		select {
		case <-reached:
		case <-done:
			t.Fatalf("CONTROL: %s: the first sign-in ended before its minting", what)
		}
		type result struct {
			code   int
			answer map[string]any
		}
		answered := make(chan result, 1)
		go func() {
			code, answer := second()
			answered <- result{code, answer}
		}()
		// A second sign-in the hold does not stop ends here, before the
		// first's tokens are minted; one it stops is seen waiting for it.
		var r result
		for limit := time.Now().Add(10 * time.Second); r.code == 0 && signin_hold_waiting(t) == 0; {
			if time.Now().After(limit) {
				close(proceed)
				t.Fatalf("CONTROL: %s: the second sign-in neither ended nor waited for the hold", what)
			}
			select {
			case r = <-answered:
			case <-time.After(10 * time.Millisecond):
			}
		}
		close(proceed)
		<-done
		if r.code == 0 {
			r = <-answered
		}
		return r.code, r.answer
	}
	element, other := register("element"), register("other")

	// Two clients' exchanges naming one new device.
	first, second := coded(element, "element", "PHONE"), coded(other, "other", "PHONE")
	var token map[string]any
	code, answer := overlap("two exchanges", func() { _, token = exchange(element, "element", first) }, func() (int, map[string]any) { return exchange(other, "other", second) })
	if token["device_id"] != "PHONE" {
		t.Fatalf("CONTROL: the first exchange: %v", token)
	}
	if code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: an exchange overlapping another client's was minted the device it was minting: %d %v", code, answer)
	}
	if n := holders("PHONE"); n != 1 {
		t.Errorf("THE POINT: %d clients hold the device after two overlapping exchanges, want 1", n)
	}

	// A client's refresh, its old tokens ended and its new ones not yet
	// minted.
	refresh, _ := token["refresh_token"].(string)
	third := coded(other, "other", "PHONE")
	var renewed map[string]any
	code, answer = overlap("a refresh", func() {
		_, renewed = signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+element, nil)
	}, func() (int, map[string]any) { return exchange(other, "other", third) })
	if renewed["device_id"] != "PHONE" {
		t.Fatalf("CONTROL: the refresh: %v", renewed)
	}
	if code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: an exchange overlapping another client's refresh was minted its device: %d %v", code, answer)
	}
	if n := holders("PHONE"); n != 1 {
		t.Errorf("THE POINT: %d clients hold the device after an exchange overlapped a refresh, want 1", n)
	}

	// A password sign-in's refresh.
	password, err := signin_mint(alice, "", "Laptop", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, "")
	if err != nil || password == nil {
		t.Fatalf("a password sign-in: %v", err)
	}
	fourth := coded(other, "other", "LAPTOP")
	var status int
	code, answer = overlap("a password sign-in's refresh", func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": password.refresh})))
		clients_refresh(c)
		status = w.Code
	}, func() (int, map[string]any) { return exchange(other, "other", fourth) })
	if status != 200 {
		t.Fatalf("CONTROL: the password sign-in's refresh: %d", status)
	}
	if code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: an exchange overlapping a password sign-in's refresh was minted its device: %d %v", code, answer)
	}
	if n := holders("LAPTOP"); n != 1 {
		t.Errorf("THE POINT: %d clients hold the device after an exchange overlapped a password sign-in's refresh, want 1", n)
	}
}

// TestSigninRefreshSpendFailed: a refresh whose ending of the old sign-in
// fails in the database, as a write held up past its busy timeout does, is
// asked to come back rather than told its refresh token is gone: the
// sign-in is kept, and the next refresh renews it. So for a client's refresh
// token and for a password sign-in's.
func TestSigninRefreshSpendFailed(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("f", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:PHONE"
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=f&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	_, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
	refresh, _ := token["refresh_token"].(string)
	if refresh == "" {
		t.Fatalf("CONTROL: the sign-in: %v", token)
	}
	password, err := signin_mint(alice, "", "Laptop", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, "")
	if err != nil || password == nil {
		t.Fatalf("CONTROL: a password sign-in: %v", err)
	}
	kept := func(refresh string) bool {
		found, _ := db_open("db/users.db").exists("select 1 from tokens where refresh=? and kind=?", token_hash(refresh), token_signin)
		return found
	}
	renewed := func(refresh string) (*httptest.ResponseRecorder, map[string]any) {
		return signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+element, nil)
	}
	matrix := func(refresh string) (*httptest.ResponseRecorder, map[string]any) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": refresh})))
		clients_refresh(c)
		var answer map[string]any
		json.Unmarshal(w.Body.Bytes(), &answer)
		return w, answer
	}

	users := db_open("db/users.db")
	users.exec("create trigger busy before delete on tokens begin select raise(abort, 'database is locked'); end")
	t.Cleanup(func() { users.exec("drop trigger if exists busy") })
	if w, answer := renewed(refresh); w.Code != 503 || answer["error"] != "temporarily_unavailable" || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a client's refresh whose ending failed answered %d %v, Retry-After %q, want asked to come back", w.Code, answer, w.Header().Get("Retry-After"))
	}
	if !kept(refresh) {
		t.Error("THE POINT: a client's sign-in is gone after a refresh whose ending failed")
	}
	if w, answer := matrix(password.refresh); w.Code != 503 || answer["errcode"] != "M_UNKNOWN" || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a password sign-in's refresh whose ending failed answered %d %v, Retry-After %q, want asked to come back", w.Code, answer, w.Header().Get("Retry-After"))
	}
	if !kept(password.refresh) {
		t.Error("THE POINT: a password sign-in is gone after a refresh whose ending failed")
	}

	users.exec("drop trigger busy")
	if w, answer := renewed(refresh); w.Code != 200 || answer["refresh_token"] == nil {
		t.Errorf("THE POINT: a client's refresh once the database answers again: %d %v", w.Code, answer)
	}
	if w, answer := matrix(password.refresh); w.Code != 200 || answer["refresh_token"] == nil {
		t.Errorf("THE POINT: a password sign-in's refresh once the database answers again: %d %v", w.Code, answer)
	}
}

// TestSigninFragment: a client asking to be answered in the fragment, as
// Element Web does, gets its code there, and its refusal, since it reads
// nowhere else; one asking for a mode the server does not offer is refused.
func TestSigninFragment(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"Element","client_uri":"https://element.example","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code"],"response_types":["code"]}`, nil)
	client := registered["client_id"].(string)
	verifier := strings.Repeat("f", 43)
	authorize := "/oauth/authorize?client_id=" + client + "&redirect_uri=https%3A%2F%2Felement.example%2Fcb&response_type=code&scope=urn%3Amatrix%3Aorg.matrix.msc2967.client%3Aapi%3A*&state=f1&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256"
	fn := sl.NewBuiltin("test", nil)

	w, _ := signin_call("GET", authorize+"&response_mode=fragment", "", nil)
	_, location := approve(t, alice, consent_id(t, w), "m1", "")
	answer, err := url.ParseQuery(location.Fragment)
	if err != nil || answer.Get("code") == "" || answer.Get("state") != "f1" || location.RawQuery != "" {
		t.Fatalf("THE POINT: the code in the fragment, nothing in the query: %v", location)
	}
	if w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+answer.Get("code")+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&client_id="+client+"&code_verifier="+verifier, nil); w.Code != 200 || token["access_token"] == nil {
		t.Errorf("the fragment's code exchanges for a token: %d %v", w.Code, token)
	}

	w, _ = signin_call("GET", authorize+"&response_mode=fragment", "", nil)
	refused := decoded(t)(api_oauth_refuse(login_thread(alice), fn, sl.Tuple{sl.String(consent_id(t, w))}, nil))
	if !strings.HasPrefix(refused["url"].(string), "https://element.example/cb#error=access_denied") {
		t.Errorf("a refusal answers in the fragment too: %v", refused)
	}

	w, _ = signin_call("GET", authorize+"&response_mode=query", "", nil)
	if code, location := approve(t, alice, consent_id(t, w), "m1", ""); code == "" || location.Fragment != "" {
		t.Errorf("a client asking for the query gets it there: %v", location)
	}

	if w, _ := signin_call("GET", authorize+"&response_mode=form_post", "", nil); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "error=invalid_request") {
		t.Errorf("a mode the server does not offer: %d %q", w.Code, w.Header().Get("Location"))
	}
}

// bluesky_client_fake serves an AT Protocol client's document and makes its
// proofs.
type bluesky_client_fake struct {
	server *httptest.Server
	key    *ecdsa.PrivateKey
	id     string
}

func create_bluesky_client_fake(t *testing.T) *bluesky_client_fake {
	t.Helper()
	f := &bluesky_client_fake{}
	_, private, _ := key_generate(key_p256)
	f.key, _ = key_p256_private(private)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /client-metadata.json", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"client_id": f.id, "client_name": "Skies", "client_uri": f.server.URL, "redirect_uris": []string{f.server.URL + "/cb"}, "scope": bluesky_scope, "dpop_bound_access_tokens": true, "token_endpoint_auth_method": "none", "grant_types": []string{"authorization_code", "refresh_token"}, "response_types": []string{"code"}})
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	f.id = f.server.URL + "/client-metadata.json"
	return f
}

// proof makes a DPoP proof for a request to the sign-in server with the nonce
// it last gave.
func (f *bluesky_client_fake) proof(t *testing.T, method string, path string, token string) string {
	t.Helper()
	return f.proof_at(t, "example.com", method, path, token)
}

// proof_at makes a DPoP proof for a request to the sign-in server at a host,
// with the nonce that host last gave.
func (f *bluesky_client_fake) proof_at(t *testing.T, host string, method string, path string, token string) string {
	t.Helper()
	proof, err := bluesky_proof(f.key, method, "http://"+host+path, token)
	if err != nil {
		t.Fatal(err)
	}
	return proof
}

// TestSigninBlueskyClient: an AT Protocol client is known by its document,
// pushes its request with a proof after taking up the server's nonce, sends
// the user to the consent page by the request's URI, and exchanges the code
// with the same key for tokens bound to it; a request made with a proof by
// another key, or without the token's hash, is refused; and the refresh is
// bound too.
func TestSigninBlueskyClient(t *testing.T) {
	alice := create_signin_test_env(t)
	f := create_bluesky_client_fake(t)
	verifier := strings.Repeat("b", 43)
	form := "client_id=" + url.QueryEscape(f.id) + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&response_type=code&scope=" + url.QueryEscape(bluesky_scope) + "&state=bs&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256&login_hint=alice.example.com"

	// Without a proof the push is refused; without the nonce it is asked for.
	if w, answer := signin_call("POST", "/oauth/par", form, nil); w.Code != 400 || answer["error"] != "invalid_dpop_proof" {
		t.Errorf("push without a proof: %d %v", w.Code, answer)
	}
	bluesky_nonce_set("example.com", "")
	w, answer := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
	if w.Code != 400 || answer["error"] != "use_dpop_nonce" || w.Header().Get("DPoP-Nonce") == "" {
		t.Fatalf("push without the nonce: %d %v", w.Code, answer)
	}
	bluesky_nonce_set("example.com", w.Header().Get("DPoP-Nonce"))
	w, pushed := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
	if w.Code != 201 || pushed["request_uri"] == nil {
		t.Fatalf("push: %d %v", w.Code, pushed)
	}
	if w, answer := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_dpop_proof" {
		t.Errorf("a proof for another path: %d %v", w.Code, answer)
	}

	w, _ = signin_call("GET", "/oauth/authorize?client_id="+url.QueryEscape(f.id)+"&request_uri="+url.QueryEscape(pushed["request_uri"].(string)), "", nil)
	id := consent_id(t, w)
	if w, answer := signin_call("GET", "/oauth/authorize?request_uri="+url.QueryEscape(pushed["request_uri"].(string)), "", nil); w.Code != 400 || answer["error"] != "invalid_request" {
		t.Errorf("a pushed request taken twice: %d %v", w.Code, answer)
	}
	request := decoded(t)(api_oauth_request(login_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id)}, nil))
	accounts, _ := request["accounts"].([]any)
	if request["posts"] != true {
		t.Errorf("THE POINT: a Bluesky client writing records is not shown as posting: %v", request["posts"])
	}
	if cl, _ := request["client"].(map[string]any); cl["name"] != "Skies" || request["network"] != "bluesky" || len(accounts) != 1 || accounts[0].(map[string]any)["hinted"] != true {
		t.Errorf("request = %v", request)
	}
	code, location := approve(t, alice, id, "b1", "")
	if location.Host != fake_host(f.server) || location.Query().Get("iss") != "http://example.com" {
		t.Fatalf("approval redirect = %v", location)
	}

	// The exchange needs the same key.
	exchange := "grant_type=authorization_code&code=" + code + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&client_id=" + url.QueryEscape(f.id) + "&code_verifier=" + verifier
	other := create_bluesky_client_fake(t)
	if w, answer := signin_call("POST", "/oauth/token", exchange, map[string]string{"DPoP": other.proof(t, "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_dpop_proof" {
		t.Fatalf("exchange with another key: %d %v", w.Code, answer)
	}
	// That refusal spent the code; sign in again.
	w, pushed = signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
	w, _ = signin_call("GET", "/oauth/authorize?client_id="+url.QueryEscape(f.id)+"&request_uri="+url.QueryEscape(pushed["request_uri"].(string)), "", nil)
	code, _ = approve(t, alice, consent_id(t, w), "b1", "")
	exchange = "grant_type=authorization_code&code=" + code + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&client_id=" + url.QueryEscape(f.id) + "&code_verifier=" + verifier
	w, token := signin_call("POST", "/oauth/token", exchange, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	if w.Code != 200 || token["token_type"] != "DPoP" || token["refresh_token"] == nil || token["sub"] != "https://example.com/~b1" || token["expires_in"] == nil {
		t.Fatalf("token = %d %v", w.Code, token)
	}
	access := token["access_token"].(string)
	thumbprint := jwk_thumbprint(bluesky_jwk(&f.key.PublicKey))

	// A request proves possession with the token's hash.
	held, _ := validate(access, "DPoP", f.proof(t, "GET", "/api/v1/accounts/verify_credentials", access))
	if held == nil || held.JKT != thumbprint || held.Account != "b1" || held.Network != "bluesky" || !signin_scopes_check(held, "repo:app.bsky.feed.post") {
		t.Fatalf("validated = %+v", held)
	}
	if held, w := validate(access, "DPoP", ""); held != nil || w.Code != 400 {
		t.Error("a bound token without a proof was accepted")
	}
	if held, _ := validate(access, "DPoP", other.proof(t, "GET", "/api/v1/accounts/verify_credentials", access)); held != nil {
		t.Error("a proof by another key was accepted")
	}
	if held, _ := validate(access, "DPoP", f.proof(t, "GET", "/api/v1/accounts/verify_credentials", "")); held != nil {
		t.Error("a proof without the token's hash was accepted")
	}
	if held, _ := validate(access, "DPoP", f.proof(t, "POST", "/api/v1/accounts/verify_credentials", access)); held != nil {
		t.Error("a proof for another method was accepted")
	}
	replay := f.proof(t, "GET", "/api/v1/accounts/verify_credentials", access)
	if held, _ := validate(access, "DPoP", replay); held == nil {
		t.Error("a fresh proof was refused")
	}
	if held, _ := validate(access, "DPoP", replay); held != nil {
		t.Error("a replayed proof was accepted")
	}
	// A window that has taken its most proofs refuses more until it turns,
	// never forgetting those it holds to make room.
	maximum := signin_proofs_maximum
	signin_proofs_maximum = 0
	if held, w := validate(access, "DPoP", f.proof(t, "GET", "/api/v1/accounts/verify_credentials", access)); held != nil || w.Code != 503 || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a proof past the window's most: %d %q", w.Code, w.Header().Get("Retry-After"))
	}
	// A proof by a key the token is not bound to is refused as not the
	// token's, before it is charged to its key or kept: a token's holder with
	// keys of their own would otherwise fill the window for every client.
	stranger := jwk_thumbprint(bluesky_jwk(&other.key.PublicKey))
	if held, w := validate(access, "DPoP", other.proof(t, "GET", "/api/v1/accounts/verify_credentials", access)); held != nil || w.Code != 401 {
		t.Errorf("THE POINT: a proof by another key was charged to the window: %d", w.Code)
	}
	rate_limit_proofs.lock.Lock()
	charged := rate_limit_proofs.entries[stranger+" "+rate_limit_domain("example.com")]
	rate_limit_proofs.lock.Unlock()
	if charged != nil {
		t.Error("THE POINT: a proof by another key was charged to that key's quota")
	}
	signin_proofs_maximum = maximum
	if held, _ := validate(access, "DPoP", replay); held != nil {
		t.Error("THE POINT: a full window forgot a proof it held")
	}
	// A token's key that has kept its most proofs on the domain is refused as
	// too many, from whichever address, so no one fills the domain's window
	// for every client of it; the count is the key's, not the address's, so
	// many users behind one address are not counted together.
	quota := rate_limit_proofs
	rate_limit_proofs = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 300}
	if held, _ := validate(access, "DPoP", f.proof(t, "GET", "/api/v1/accounts/verify_credentials", access)); held == nil {
		t.Error("CONTROL: a proof within the key's quota was refused")
	}
	elsewhere := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(elsewhere)
	c.Request = httptest.NewRequest("GET", "http://example.com/api/v1/accounts/verify_credentials", nil)
	c.Request.RemoteAddr = "198.51.100.7:4000"
	c.Request.Header.Set("Authorization", "DPoP "+access)
	c.Request.Header.Set("DPoP", f.proof(t, "GET", "/api/v1/accounts/verify_credentials", access))
	if held := signin_validate(c); held != nil || elsewhere.Code != 429 || elsewhere.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a proof past the key's quota, from another address: %d %q", elsewhere.Code, elsewhere.Header().Get("Retry-After"))
	}
	rate_limit_proofs = quota
	// A proof sent without a token is not kept against replay: what it asks
	// for is used once or harmless asked again, and no one without a token
	// can fill the store.
	again := f.proof(t, "POST", "/oauth/par", "")
	for i := range 2 {
		if w, answer := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": again}); w.Code != 201 {
			t.Errorf("THE POINT: a push with a proof sent without a token, time %d: %d %v", i+1, w.Code, answer)
		}
	}

	// The refresh is bound to the key too.
	refresh := "grant_type=refresh_token&refresh_token=" + token["refresh_token"].(string) + "&client_id=" + url.QueryEscape(f.id)
	if w, answer := signin_call("POST", "/oauth/token", refresh, map[string]string{"DPoP": other.proof(t, "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_dpop_proof" {
		t.Errorf("refresh with another key: %d %v", w.Code, answer)
	}
	w, renewed := signin_call("POST", "/oauth/token", refresh, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	if w.Code != 200 || renewed["token_type"] != "DPoP" || renewed["sub"] != "https://example.com/~b1" {
		t.Fatalf("refresh = %d %v", w.Code, renewed)
	}
	if held, _ := validate(renewed["access_token"].(string), "DPoP", f.proof(t, "GET", "/api/v1/accounts/verify_credentials", renewed["access_token"].(string))); held == nil || held.JKT != thumbprint {
		t.Error("the renewed token is not bound to the key")
	}
	if renewed["scope"] != bluesky_scope {
		t.Errorf("CONTROL: the renewed sign-in's scopes = %v", renewed["scope"])
	}

	// A sign-in holding a scope its client's document does not declare, as
	// one made before clients were held to theirs may, keeps only those it
	// declares; one holding none of them is refused.
	users := db_open("db/users.db")
	users.exec("update tokens set scopes=? where refresh=?", `["atproto","transition:generic","transition:chat.bsky"]`, token_hash(renewed["refresh_token"].(string)))
	w, narrowed := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+renewed["refresh_token"].(string)+"&client_id="+url.QueryEscape(f.id), map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	if w.Code != 200 || narrowed["scope"] != bluesky_scope {
		t.Errorf("THE POINT: a sign-in holding a scope past its client's document renewed as %d %v", w.Code, narrowed["scope"])
	}
	if refreshed, _ := narrowed["refresh_token"].(string); refreshed != "" {
		users.exec("update tokens set scopes=? where refresh=?", `["transition:chat.bsky"]`, token_hash(refreshed))
		if w, answer := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refreshed+"&client_id="+url.QueryEscape(f.id), map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_grant" {
			t.Errorf("THE POINT: a sign-in holding no scope its client may ask for renewed: %d %v", w.Code, answer)
		}
	}
}

// TestSigninDocuments: the server's documents name its endpoints on the host
// asked; another host, no domain or the switch off answer not found; and
// browsers from anywhere may call.
func TestSigninDocuments(t *testing.T) {
	create_signin_test_env(t)
	w, document := signin_call("GET", "/.well-known/oauth-authorization-server", "", nil)
	if w.Code != 200 || document["issuer"] != "http://example.com" || document["token_endpoint"] != "http://example.com/oauth/token" || document["pushed_authorization_request_endpoint"] != "http://example.com/oauth/par" || document["client_id_metadata_document_supported"] != true {
		t.Errorf("document = %d %v", w.Code, document)
	}
	if w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Error("no open CORS")
	}
	w, resource := signin_call("GET", "/.well-known/oauth-protected-resource", "", nil)
	if w.Code != 200 || resource["resource"] != "http://example.com" {
		t.Errorf("resource = %d %v", w.Code, resource)
	}
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest("GET", "http://other.example/.well-known/oauth-authorization-server", nil)
	signin_route(c)
	if rec.Code != 404 {
		t.Errorf("another host: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest("OPTIONS", "http://example.com/oauth/token", nil)
	signin_route(c)
	if rec.Code != 204 || rec.Header().Get("Access-Control-Allow-Methods") == "" {
		t.Errorf("preflight: %d", rec.Code)
	}
	db_open("db/domains.db").exec("update domains set verified=0 where domain='example.com'")
	if w, _ := signin_call("POST", "/oauth/token", "grant_type=client_credentials", nil); w.Code != 404 {
		t.Errorf("THE POINT: on a domain not verified: %d", w.Code)
	}
	db_open("db/domains.db").exec("update domains set verified=1 where domain='example.com'")
}

// TestSigninNetworksSwitchedOff: the sign-in server signs clients in to the
// networks, so it answers nothing but revocation while every network it signs
// in to is switched off, and for a network that is it registers no client,
// fetches no client document, answers no Mastodon app registration, preflight
// included, and begins no sign-in.
func TestSigninNetworksSwitchedOff(t *testing.T) {
	create_signin_test_env(t)
	t.Cleanup(func() {
		for _, network := range network_names {
			setting_set(network, "true")
		}
	})
	register := `{"client_name":"X","redirect_uris":["https://app.example/back"],"scope":"read write"}`
	if w, _ := signin_call("GET", "/.well-known/oauth-authorization-server", "", nil); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the sign-in server's document with every network on = %d", w.Code)
	}
	if w, _ := signin_call("POST", "/api/v1/apps", "client_name=x&redirect_uris=https://app.example/back", nil); w.Code == http.StatusNotFound {
		t.Fatalf("CONTROL: registering a Mastodon app with the fediverse on = %d", w.Code)
	}
	if w, answer := signin_call("POST", "/oauth/register", register, nil); w.Code != http.StatusCreated {
		t.Fatalf("CONTROL: registering a fediverse client with the fediverse on = %d %v", w.Code, answer)
	}

	setting_set("fediverse", "false")
	if w, _ := signin_call("POST", "/api/v1/apps", "client_name=x&redirect_uris=https://app.example/back", nil); w.Code != http.StatusNotFound {
		t.Errorf("THE POINT: with the fediverse switched off, POST /api/v1/apps = %d, want not found", w.Code)
	}
	if w, _ := signin_call("GET", "/api/v1/apps/verify_credentials", "", nil); w.Code != http.StatusNotFound {
		t.Errorf("THE POINT: with the fediverse switched off, GET /api/v1/apps/verify_credentials = %d, want not found", w.Code)
	}
	if w, _ := signin_call("OPTIONS", "/api/v1/apps", "", nil); w.Code != http.StatusNotFound {
		t.Errorf("THE POINT: with the fediverse switched off, a preflight of /api/v1/apps = %d, want not found", w.Code)
	}
	if w, answer := signin_call("POST", "/oauth/register", register, nil); w.Code != http.StatusBadRequest || answer["error"] != "invalid_client_metadata" {
		t.Errorf("THE POINT: with the fediverse switched off, registering a fediverse client = %d %v", w.Code, answer)
	}
	if w, _ := signin_call("GET", "/.well-known/oauth-authorization-server", "", nil); w.Code != http.StatusOK {
		t.Errorf("with only the fediverse switched off, the sign-in server's document = %d", w.Code)
	}
	client := &signin_client{ID: "client", Network: "fediverse", Redirects: []string{"https://app.example/back"}, Method: "none"}
	if _, code, _ := request_build(nil, client, url.Values{}); code != "unauthorized_client" {
		t.Errorf("THE POINT: a sign-in for a client of the switched-off fediverse was answered %q, want unauthorized_client", code)
	}
	setting_set("fediverse", "true")
	if _, code, _ := request_build(nil, client, url.Values{}); code == "unauthorized_client" {
		t.Error("CONTROL: a sign-in for a client of the fediverse, on, was refused as unauthorised")
	}

	setting_set("bluesky", "false")
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://example.com/oauth/authorize", nil)
	if _, err := client_resolve(c, network_scheme+"app.example/client-metadata.json"); err == nil || !strings.Contains(err.Error(), "switched off") {
		t.Errorf("THE POINT: with Bluesky switched off, a client named by its document's address was resolved: %v", err)
	}
	setting_set("bluesky", "true")

	for _, network := range []string{"fediverse", "bluesky", "matrix"} {
		setting_set(network, "false")
	}
	for _, path := range []string{"/.well-known/oauth-authorization-server", "/.well-known/oauth-protected-resource", "/oauth/authorize"} {
		if w, _ := signin_call("GET", path, "", nil); w.Code != http.StatusNotFound {
			t.Errorf("THE POINT: with every network signed in to here switched off, XMPP on, GET %s = %d, want not found", path, w.Code)
		}
	}
	if w, _ := signin_call("POST", "/oauth/revoke", "token=x&client_id=nobody", nil); w.Code == http.StatusNotFound {
		t.Error("THE POINT: with every network signed in to here switched off, revocation was not found, so a client cannot sign out")
	}
}

// TestPasswords: a minted password opens the account its address names on
// each network and no other, carries the device's name, keeps the SCRAM forms
// an XMPP server needs, is listed and revoked as a token of the app that
// minted it, and is refused on a wrong password, another account or a
// non-hosted one.
func TestPasswords(t *testing.T) {
	alice := create_signin_test_env(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	permission_grant(alice, "app1", "tokens/create")
	mint := func(account string, name string) string {
		value, err := api_account_password(thread, fn, sl.Tuple{sl.String(account), sl.String(name)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return string(value.(sl.String))
	}
	phone := mint("f1", "Phone")
	laptop := mint("x1", "Laptop")
	if !strings.HasPrefix(phone, "mochi-") || phone == laptop {
		t.Fatalf("passwords = %q %q", phone, laptop)
	}
	if _, err := api_account_password(thread, fn, sl.Tuple{sl.String("f1"), sl.String("")}, nil); err == nil {
		t.Error("a password without a device name was minted")
	}
	if _, err := api_account_password(thread, fn, sl.Tuple{sl.String("nope"), sl.String("x")}, nil); err == nil {
		t.Error("a password for no account was minted")
	}

	if user, row, password := password_check("fediverse", "@Alice@Example.com", phone); user == nil || row["id"] != "f1" || password.Name != "Phone" || password.Hash != token_hash(phone) {
		t.Errorf("fediverse check = %v %v %+v", user, row, password)
	}
	if user, _, _ := password_check("fediverse", "alice@example.com", laptop); user != nil {
		t.Error("another account's password opened the fediverse account")
	}
	if user, _, _ := password_check("fediverse", "alice@example.com", "mochi-wrong"); user != nil {
		t.Error("a wrong password opened the account")
	}
	if user, _, _ := password_check("fediverse", "bob@example.com", phone); user != nil {
		t.Error("an unknown handle opened an account")
	}
	if user, row, _ := password_check("xmpp", "xmpp:alice@example.com", laptop); user == nil || row["id"] != "x1" {
		t.Error("the XMPP account did not open")
	}
	matrix := mint("m1", "Tablet")
	if user, row, _ := password_check("matrix", "@alice:example.com", matrix); user == nil || row["id"] != "m1" {
		t.Error("the Matrix account did not open")
	}
	sky := mint("b1", "App")
	if user, row, _ := password_check("bluesky", "Alice.Example.com", sky); user == nil || row["id"] != "b1" {
		t.Error("the Bluesky account did not open by handle")
	}
	db_user(alice, "user").account_set("b1", map[string]any{"data": `{"hosted":true,"handle":"alice","domain":"example.com","did":"did:plc:alice"}`})
	atproto_register("did:plc:alice", "b1", alice)
	if user, row, _ := password_check("bluesky", "did:plc:alice", sky); user == nil || row["id"] != "b1" {
		t.Error("the Bluesky account did not open by DID")
	}

	forms := password_scram("xmpp", "alice@example.com", "sha256")
	if len(forms) != 1 {
		t.Fatalf("%d SCRAM forms, want 1", len(forms))
	}
	salt, iterations := forms[0].salt, forms[0].iterations
	salted := sasl.SCRAMSaltPassword(sha256.New, []byte(laptop), salt, iterations)
	client := sha256.Sum256(xmpp_hmac(sha256.New, salted, "Client Key"))
	if iterations != password_scram_iterations || len(salt) == 0 || string(forms[0].stored) != string(client[:]) || string(forms[0].server) != string(xmpp_hmac(sha256.New, salted, "Server Key")) {
		t.Error("THE POINT: the SCRAM form is not the stored key and server key of the salted password")
	}
	row, _ := db_open("db/users.db").row("select scram from tokens where hash=?", token_hash(laptop))
	for _, hasher := range []func() hash.Hash{sha1.New, sha256.New} {
		if kept := base64.StdEncoding.EncodeToString(sasl.SCRAMSaltPassword(hasher, []byte(laptop), salt, iterations)); strings.Contains(row_string(row, "scram"), kept) {
			t.Error("THE POINT: the salted password, from which a client's proof is made, is kept")
		}
	}
	if forms[0].token != token_hash(laptop) {
		t.Error("the SCRAM form does not name its token")
	}
	if forms := password_scram("xmpp", "nobody@example.com", "sha256"); len(forms) != 0 {
		t.Error("SCRAM forms for an unknown address")
	}

	// Kept under no app, as a sign-in is: the minting app's own list does not
	// carry it, and the account's Sessions page lists it by its kind.
	if row, _ := db_open("db/users.db").row("select app from tokens where hash=?", token_hash(phone)); row == nil || row_string(row, "app") != "" {
		t.Errorf("THE POINT: a minted password is kept under app %q, not under no app", row_string(row, "app"))
	}
	if listed := token_list(alice.UID, "app1", ""); len(listed) != 0 {
		t.Errorf("the minting app's own token list carries its passwords: %v", listed)
	}
	listed := token_list_kind(alice, token_password)
	if len(listed) != 4 || listed[0]["kind"] != token_password || listed[0]["account"] == nil {
		t.Errorf("listed = %v", listed)
	}
	if token_unbound(token_lookup(phone)) {
		t.Error("a password passes as an app token")
	}
	if held, _ := validate(phone, "Bearer", ""); held != nil {
		t.Error("a password passes as a sign-in token")
	}
	// Belonging to no app, it is revoked under the permission that revokes
	// sessions, not by the app that minted it.
	if _, err := api_token_delete(thread, fn, sl.Tuple{sl.String(phone)}, nil); err == nil {
		t.Error("the minting app revoked a password without user/sessions/write")
	}
	permission_grant(alice, "app1", "user/sessions/write")
	if value, err := api_token_delete(thread, fn, sl.Tuple{sl.String(phone)}, nil); err != nil || value != sl.True {
		t.Fatalf("delete = %v %v", value, err)
	}
	if user, _, _ := password_check("fediverse", "alice@example.com", phone); user != nil {
		t.Error("a revoked password opened the account")
	}
}

// TestSigninTakedown: no AT Protocol client signs in to a hosted Bluesky
// account the owner has taken down: the consent page does not offer it and
// cannot approve it, a code given before is not exchanged, and a refresh
// token renews nothing but waits, so the session goes on once the account is
// restored.
func TestSigninTakedown(t *testing.T) {
	alice := create_signin_test_env(t)
	f := create_bluesky_client_fake(t)
	verifier := strings.Repeat("t", 43)
	form := "client_id=" + url.QueryEscape(f.id) + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&response_type=code&scope=" + url.QueryEscape(bluesky_scope) + "&state=td&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256"
	consent := func() string {
		t.Helper()
		w, pushed := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
		if w.Code == 400 && pushed["error"] == "use_dpop_nonce" {
			bluesky_nonce_set("example.com", w.Header().Get("DPoP-Nonce"))
			w, pushed = signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
		}
		if w.Code != 201 {
			t.Fatalf("push: %d %v", w.Code, pushed)
		}
		w, _ = signin_call("GET", "/oauth/authorize?client_id="+url.QueryEscape(f.id)+"&request_uri="+url.QueryEscape(pushed["request_uri"].(string)), "", nil)
		return consent_id(t, w)
	}
	exchange := func(code string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		return signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape(f.server.URL+"/cb")+"&client_id="+url.QueryEscape(f.id)+"&code_verifier="+verifier, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	}
	refresh := func(token string) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		return signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+token+"&client_id="+url.QueryEscape(f.id), map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	}
	offered := func(id string) bool {
		t.Helper()
		request := decoded(t)(api_oauth_request(login_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id)}, nil))
		accounts, _ := request["accounts"].([]any)
		for _, account := range accounts {
			if account.(map[string]any)["id"] == "b1" {
				return true
			}
		}
		return false
	}
	takedown := func(down bool) {
		atproto_takedown(alice, account_hosted_get(alice, "b1"), down)
	}

	// A session made while the account is up, and a code given then.
	id := consent()
	if !offered(id) {
		t.Fatal("CONTROL: the account is not offered")
	}
	code, _ := approve(t, alice, id, "b1", "")
	w, token := exchange(code)
	if w.Code != 200 || token["refresh_token"] == nil {
		t.Fatalf("CONTROL: token = %d %v", w.Code, token)
	}
	code, _ = approve(t, alice, consent(), "b1", "")

	takedown(true)
	if w, answer := exchange(code); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: a code given before the takedown = %d %v", w.Code, answer)
	}
	id = consent()
	if offered(id) {
		t.Error("THE POINT: the consent page offers an account taken down")
	}
	if _, err := api_oauth_approve(login_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id), sl.String("b1")}, nil); err == nil {
		t.Error("THE POINT: a sign-in to an account taken down was approved")
	}
	if w, answer := refresh(token["refresh_token"].(string)); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: a refresh of an account taken down = %d %v", w.Code, answer)
	}

	takedown(false)
	if w, answer := refresh(token["refresh_token"].(string)); w.Code != 200 {
		t.Errorf("restored, the refresh = %d %v", w.Code, answer)
	}
}

// A signin_refreshing is a sign-in a test refreshes: its network and its
// refresh token, rotated as it renews.
type signin_refreshing struct {
	name    string
	network string
	refresh string
}

// TestSigninRefreshHeld: the refresh of a sign-in whose user cannot take it
// now is refused and the token kept, before its life is judged: a suspended
// or a restoring user's, a Bluesky app's or a Matrix client's, is asked to
// come back after a wait, and a closing user's Bluesky app is refused as the
// app of an account taken down is, while their Matrix client renews; each
// renews once the user is back. A suspension longer than a refresh token
// lasts unused counts nothing toward it, at the refresh or in the sweep, and
// a sign-in that had lapsed before the suspension does not come back with its
// lifting.
func TestSigninRefreshHeld(t *testing.T) {
	alice := create_signin_test_env(t)
	users, sessions := db_open("db/users.db"), db_open("db/sessions.db")
	// The test's users table predates the purge timestamp a closing sets.
	if found, _ := users.exists("select 1 from pragma_table_info('users') where name='purge'"); !found {
		users.exec("alter table users add column purge integer not null default 0")
	}
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, alice.UID)
		xmpp_shown_lock.Unlock()
	})
	f := create_bluesky_client_fake(t)
	verifier := strings.Repeat("h", 43)
	form := "client_id=" + url.QueryEscape(f.id) + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&response_type=code&scope=" + url.QueryEscape(bluesky_scope) + "&state=hd&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256"
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"Element X","client_uri":"https://element.example","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"],"scope":"urn:matrix:org.matrix.msc2967.client:api:*"}`, nil)
	client, _ := registered["client_id"].(string)
	signin := func(network string) *signin_refreshing {
		t.Helper()
		var w *httptest.ResponseRecorder
		var token, pushed map[string]any
		if network == "bluesky" {
			w, pushed = signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
			if w.Code == 400 && pushed["error"] == "use_dpop_nonce" {
				bluesky_nonce_set("example.com", w.Header().Get("DPoP-Nonce"))
				w, pushed = signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
			}
			if w.Code != 201 {
				t.Fatalf("push: %d %v", w.Code, pushed)
			}
			w, _ = signin_call("GET", "/oauth/authorize?client_id="+url.QueryEscape(f.id)+"&request_uri="+url.QueryEscape(pushed["request_uri"].(string)), "", nil)
			code, _ := approve(t, alice, consent_id(t, w), "b1", "")
			w, token = signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape(f.server.URL+"/cb")+"&client_id="+url.QueryEscape(f.id)+"&code_verifier="+verifier, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
		} else {
			w, _ = signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&response_type=code&scope=urn%3Amatrix%3Aorg.matrix.msc2967.client%3Aapi%3A*&state=h&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
			code, _ := approve(t, alice, consent_id(t, w), "m1", "")
			w, token = signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&client_id="+client+"&code_verifier="+verifier, nil)
		}
		refresh, _ := token["refresh_token"].(string)
		if w.Code != 200 || refresh == "" {
			t.Fatalf("CONTROL: the %s sign-in = %d %v", network, w.Code, token)
		}
		return &signin_refreshing{name: "a " + network + " client's", network: network, refresh: refresh}
	}
	refresh := func(s *signin_refreshing) (*httptest.ResponseRecorder, map[string]any) {
		t.Helper()
		if s.network == "bluesky" {
			return signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+s.refresh+"&client_id="+url.QueryEscape(f.id), map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
		}
		return signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+s.refresh+"&client_id="+client, nil)
	}
	renews := func(s *signin_refreshing) bool {
		t.Helper()
		w, answer := refresh(s)
		if renewed, _ := answer["refresh_token"].(string); w.Code == 200 && renewed != "" {
			s.refresh = renewed
			return true
		}
		return false
	}
	kept := func(s *signin_refreshing) bool {
		found, _ := users.exists("select 1 from tokens where refresh=?", token_hash(s.refresh))
		return found
	}
	waits := func(w *httptest.ResponseRecorder, answer map[string]any) bool {
		return w.Code == 503 && answer["error"] == "temporarily_unavailable" && w.Header().Get("Retry-After") != ""
	}
	long := now() - signin_refresh_lifetime - 86400
	// A sign-in rested past its life: its access token's life long past, and
	// unused since. A suspended user's rest is held as it was when the
	// suspension began (tokens_lapsed), however long it lasts.
	age := func(s *signin_refreshing) {
		row, _ := users.row("select hash from tokens where refresh=?", token_hash(s.refresh))
		users.exec("update tokens set created=?, expires=? where refresh=?", long, long+signin_access_lifetime, token_hash(s.refresh))
		if !user_suspended(alice.UID) {
			sessions.exec("update accesses set used=? where hash=?", long, row_string(row, "hash"))
		}
	}
	sky, element := signin("bluesky"), signin("matrix")
	both := []*signin_refreshing{sky, element}

	// Closing: the Bluesky app is refused and kept, the Matrix client renews.
	users.exec("update users set status='closing', purge=? where uid=?", now()+3600, alice.UID)
	if w, answer := refresh(sky); w.Code != 400 || answer["error"] != "invalid_grant" || !kept(sky) {
		t.Errorf("THE POINT: a closing user's Bluesky app's refresh = %d %v, kept %v", w.Code, answer, kept(sky))
	}
	if !renews(element) {
		t.Error("THE POINT: a closing user's Matrix client did not renew")
	}
	if refusal := closure_cancel(alice.UID); refusal != nil {
		t.Fatalf("CONTROL: the cancel was refused: %v", refusal.Key)
	}
	if !renews(sky) {
		t.Error("THE POINT: the Bluesky app kept through the closing did not renew once it was cancelled")
	}

	// Restoring: both asked to come back, and kept.
	users.exec("update users set status='pending-restore' where uid=?", alice.UID)
	for _, s := range both {
		if w, answer := refresh(s); !waits(w, answer) || !kept(s) {
			t.Errorf("THE POINT: a restoring user's refresh of %s sign-in = %d %v, Retry-After %q, kept %v", s.name, w.Code, answer, w.Header().Get("Retry-After"), kept(s))
		}
	}
	users.exec("update users set status='active' where uid=?", alice.UID)
	for _, s := range both {
		if !renews(s) {
			t.Errorf("THE POINT: %s sign-in kept through the restore did not renew", s.name)
		}
	}

	// Suspended longer than a refresh token lasts unused, with a sign-in that
	// had lapsed before.
	lapsed := signin("bluesky")
	age(lapsed)
	user_suspend(alice.UID)
	if kept(lapsed) {
		t.Error("THE POINT: a sign-in that had lapsed before the suspension was kept through it")
	}
	// Nothing of the user is told to a request without the token's key.
	other := create_bluesky_client_fake(t)
	if w, answer := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+sky.refresh+"&client_id="+url.QueryEscape(f.id), map[string]string{"DPoP": other.proof(t, "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_dpop_proof" {
		t.Errorf("THE POINT: a suspended user's refresh with another key = %d %v", w.Code, answer)
	}
	for _, s := range both {
		age(s)
		if w, answer := refresh(s); !waits(w, answer) || !kept(s) {
			t.Errorf("THE POINT: a suspended user's refresh of %s sign-in = %d %v, Retry-After %q, kept %v", s.name, w.Code, answer, w.Header().Get("Retry-After"), kept(s))
		}
	}
	tokens_sweep()
	for _, s := range both {
		if !kept(s) {
			t.Errorf("THE POINT: the sweep ended a suspended user's %s sign-in", s.name)
		}
	}
	user_activate(alice.UID)
	tokens_sweep()
	for _, s := range both {
		if swept := !kept(s); swept || !renews(s) {
			t.Errorf("THE POINT: %s sign-in kept through a long suspension was swept (%v) or did not renew once it was lifted", s.name, swept)
		}
	}
	if w, answer := refresh(lapsed); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: a sign-in that had lapsed before the suspension renewed after it: %d %v", w.Code, answer)
	}
	// An active user's sign-in rested as long is refused, and ends.
	age(sky)
	if w, answer := refresh(sky); w.Code != 400 || answer["error"] != "invalid_grant" || kept(sky) {
		t.Errorf("CONTROL: an active user's sign-in rested past its life = %d %v, kept %v", w.Code, answer, kept(sky))
	}
}

// TestSigninRevokeEndsTheDevice: a Matrix client revoking its sign-in, by its
// access or its refresh token, signs its device out as POST logout does:
// every token of the device ends, each sign-in naming it, with its pushers,
// and its keys go with the change told; a suspended user's device loses its
// tokens and pushers at once and its keys once the suspension is lifted. A
// Bluesky app's revocation ends its own token alone.
func TestSigninRevokeEndsTheDevice(t *testing.T) {
	alice := create_signin_test_env(t)
	users, networks := db_open("db/users.db"), networks_database()
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, alice.UID)
		xmpp_shown_lock.Unlock()
	})
	address := "@alice:example.com"
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"Element X","client_uri":"https://element.example","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"],"scope":"urn:matrix:org.matrix.msc2967.client:api:*"}`, nil)
	client, _ := registered["client_id"].(string)
	verifier := strings.Repeat("r", 43)
	// A sign-in for a device, the one named or a new one, with its keys and a
	// pusher; answers its access token, its refresh token and its device.
	signin := func(named string) (string, string, string) {
		t.Helper()
		scope := "urn%3Amatrix%3Aorg.matrix.msc2967.client%3Aapi%3A*"
		if named != "" {
			scope += "%20urn%3Amatrix%3Aorg.matrix.msc2967.client%3Adevice%3A" + named
		}
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&response_type=code&scope="+scope+"&state=r&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "m1", "")
		w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&client_id="+client+"&code_verifier="+verifier, nil)
		access, _ := token["access_token"].(string)
		refresh, _ := token["refresh_token"].(string)
		device, _ := token["device_id"].(string)
		if w.Code != 200 || access == "" || refresh == "" || device == "" || (named != "" && device != named) {
			t.Fatalf("CONTROL: the sign-in = %d %v", w.Code, token)
		}
		networks.exec("update devices set keys=? where user=? and device=?", `{"device_id":"`+device+`"}`, address, device)
		networks.exec("insert or ignore into onetime (user, device, id, key) values (?, ?, 'signed_curve25519:AAAA', '{}')", address, device)
		db_user_brief(alice, "networks").exec("insert or ignore into pushers (user, app, key, device, kind, body, created) values (?, 'org.example.app', ?, ?, 'http', '{}', 1)", address, "key-"+device, device)
		networks.exec("insert or ignore into pushers (app, key, user) values ('org.example.app', ?, ?)", "key-"+device, address)
		return access, refresh, device
	}
	keyed := func(device string) bool {
		held, _ := networks.exists("select 1 from devices where user=? and device=? and keys!=''", address, device)
		claimable, _ := networks.exists("select 1 from onetime where user=? and device=?", address, device)
		return held && claimable
	}
	signed := func(device string) int {
		return users.integer("select count(*) from tokens where user=? and device=?", alice.UID, device)
	}
	pushed := func(device string) int {
		return db_user_brief(alice, "networks").integer("select count(*) from pushers where device=?", device) + networks.integer("select count(*) from pushers where key=?", "key-"+device)
	}
	changes := func() int {
		return networks.integer("select count(*) from changes where user=?", address)
	}
	revoke := func(token string) {
		t.Helper()
		if w, answer := signin_call("POST", "/oauth/revoke", "token="+token+"&client_id="+client, nil); w.Code != 200 {
			t.Errorf("CONTROL: the revocation = %d %v", w.Code, answer)
		}
	}

	// By the access token, and by the refresh token of one of the two
	// sign-ins naming a device.
	access, _, first := signin("")
	_, _, second := signin("")
	_, refresh, _ := signin(second)
	if signed(first) != 1 || signed(second) != 2 || !keyed(first) || !keyed(second) || pushed(first) != 2 {
		t.Fatalf("CONTROL: the devices = %d and %d tokens, keyed %v and %v, %d pushers", signed(first), signed(second), keyed(first), keyed(second), pushed(first))
	}
	told := changes()
	revoke(access)
	revoke(refresh)
	for _, device := range []string{first, second} {
		if signed(device) != 0 || pushed(device) != 0 || keyed(device) {
			t.Errorf("THE POINT: the device %s whose sign-in was revoked kept %d tokens, %d pushers, keyed %v", device, signed(device), pushed(device), keyed(device))
		}
	}
	if changes() != told+2 {
		t.Errorf("THE POINT: the devices whose sign-ins were revoked were told of %d times, want 2", changes()-told)
	}

	// A suspended user's device keeps its keys until the suspension is lifted.
	access, _, held := signin("")
	user_suspend(alice.UID)
	told = changes()
	revoke(access)
	if signed(held) != 0 || pushed(held) != 0 {
		t.Errorf("THE POINT: a suspended user's revoked device kept %d tokens and %d pushers", signed(held), pushed(held))
	}
	if !keyed(held) || changes() != told {
		t.Errorf("THE POINT: a suspended user's revoked device lost its keys (%v) or was told of (%d changes, was %d)", !keyed(held), changes(), told)
	}
	user_activate(alice.UID)
	if keyed(held) || changes() != told+1 {
		t.Errorf("THE POINT: the revoked device kept its keys once the suspension was lifted (%v), told of %d times", keyed(held), changes()-told)
	}

	// A Bluesky app's revocation ends its own token alone, whatever device
	// another sign-in shares with it.
	f := create_bluesky_client_fake(t)
	form := "client_id=" + url.QueryEscape(f.id) + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&response_type=code&scope=" + url.QueryEscape(bluesky_scope) + "&state=rb&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256"
	bluesky := func() string {
		t.Helper()
		w, request := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
		if w.Code == 400 && request["error"] == "use_dpop_nonce" {
			bluesky_nonce_set("example.com", w.Header().Get("DPoP-Nonce"))
			w, request = signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
		}
		if w.Code != 201 {
			t.Fatalf("push: %d %v", w.Code, request)
		}
		w, _ = signin_call("GET", "/oauth/authorize?client_id="+url.QueryEscape(f.id)+"&request_uri="+url.QueryEscape(request["request_uri"].(string)), "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "b1", "")
		w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape(f.server.URL+"/cb")+"&client_id="+url.QueryEscape(f.id)+"&code_verifier="+verifier, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
		access, _ := token["access_token"].(string)
		if w.Code != 200 || access == "" {
			t.Fatalf("CONTROL: the Bluesky sign-in = %d %v", w.Code, token)
		}
		return access
	}
	ended, kept := bluesky(), bluesky()
	users.exec("update tokens set device='SHARED' where hash=? or hash=?", token_hash(ended), token_hash(kept))
	if w, answer := signin_call("POST", "/oauth/revoke", "token="+ended+"&client_id="+url.QueryEscape(f.id), nil); w.Code != 200 {
		t.Errorf("CONTROL: the Bluesky revocation = %d %v", w.Code, answer)
	}
	gone := func(token string) bool {
		found, _ := users.exists("select 1 from tokens where hash=?", token_hash(token))
		return !found
	}
	if !gone(ended) || gone(kept) {
		t.Errorf("THE POINT: a Bluesky app's revocation ended its token %v and the other sign-in's %v", gone(ended), gone(kept))
	}
}

// TestAccountByDid: a hosted Bluesky account is found by its DID through the
// registry of the identities the server holds, reading no user's accounts to
// look: an account whose DID no entry names is not found, nor one an entry
// names under another DID, nor one of a user not active. A password that is
// not a minted one is refused before the address is looked for.
func TestAccountByDid(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	if user, row := account_by_did(did); user == nil || row["id"] != "b1" {
		t.Fatalf("CONTROL: the registered account = %v %v", user, row)
	}
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('b7', 'bluesky', '', 'seven.example.com', ?, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "seven", "domain": "example.com", "did": "did:plc:sevensevensevensevenseve"}))
	if user, row := account_by_did("did:plc:sevensevensevensevenseve"); user != nil {
		t.Errorf("THE POINT: an account no entry names was found by reading the user's accounts: %v", row)
	}
	networks_database().exec("insert into identities (did, account, user, created) values ('did:plc:strayedstrayedstrayedstra', 'b1', ?, 1)", alice.UID)
	if user, _ := account_by_did("did:plc:strayedstrayedstrayedstra"); user != nil {
		t.Error("an entry naming an account of another DID was taken")
	}
	db_open("db/users.db").exec("update users set status='closing' where uid=?", alice.UID)
	if user, _ := account_by_did(did); user != nil {
		t.Error("the account of a user not active was found")
	}
	db_open("db/users.db").exec("update users set status='active' where uid=?", alice.UID)

	prefix := filepath.Join(data_dir, "users", alice.UID) + string(os.PathSeparator)
	opened := func() bool {
		databases_lock.Lock()
		defer databases_lock.Unlock()
		for _, db := range databases {
			if strings.HasPrefix(db.path, prefix) {
				return true
			}
		}
		return false
	}
	db_purge_prefix(filepath.Join("users", alice.UID))
	if opened() {
		t.Fatal("CONTROL: the user's databases are still open")
	}
	if user, _, _ := password_check("bluesky", did, "not-minted"); user != nil {
		t.Fatal("a password not minted opened the account")
	}
	if opened() {
		t.Error("THE POINT: a password not minted had the account looked for")
	}
	if user, _, _ := password_check("bluesky", did, "mochi-wrong"); user != nil || !opened() {
		t.Errorf("CONTROL: a password shaped as a minted one = %v, looked for %v", user, opened())
	}
}

// TestSigninScopesCheck: what each scope a client holds covers. On the AT
// Protocol transition:generic covers the account's data, rpc: and repo:
// scopes, but not the chat service's methods, which transition:chat.bsky
// covers; an rpc: scope covers the methods and service it names, by name or
// "*", but never every method of every service; a blob: scope covers the
// media types it names, an upload of no declared type only under */*; and no
// scope covers every other.
func TestSigninScopesCheck(t *testing.T) {
	timeline := xrpc_rpc("app.bsky.feed.getTimeline", "did:web:api.bsky.app#bsky_appview")
	messages := xrpc_rpc("chat.bsky.convo.getMessages", "did:web:api.bsky.chat#bsky_chat")
	for _, c := range []struct {
		held   string
		scope  string
		covers bool
	}{
		{"read", "read:statuses", true},
		{"read", "write:statuses", false},
		{"urn:matrix:client:api:*", "urn:matrix:client:api:guest", true},
		{"repo:*", "repo:app.bsky.feed.post", true},
		{"transition:generic", timeline, true},
		{"transition:generic", "repo:*", true},
		{"transition:generic", messages, false},
		{"transition:chat.bsky", messages, true},
		{"transition:chat.bsky", timeline, false},
		{"rpc:app.bsky.feed.getTimeline?aud=did:web:api.bsky.app%23bsky_appview", timeline, true},
		{"rpc:app.bsky.feed.getTimeline?aud=did:web:api.bsky.app%23bsky_appview", xrpc_rpc("app.bsky.feed.getFeed", "did:web:api.bsky.app#bsky_appview"), false},
		{"rpc:app.bsky.feed.getTimeline?aud=did:web:api.bsky.app%23bsky_appview", xrpc_rpc("app.bsky.feed.getTimeline", "did:web:evil.example#bsky_appview"), false},
		{"rpc:*?aud=did:web:api.bsky.app%23bsky_appview", timeline, true},
		{"rpc:app.bsky.feed.getTimeline?aud=*", timeline, true},
		{"rpc?lxm=app.bsky.feed.getFeed&lxm=app.bsky.feed.getTimeline&aud=*", timeline, true},
		{"rpc:*?aud=*", timeline, false},
		{"rpc:*", timeline, false},
		{"rpc", timeline, false},
		{"*", timeline, false},
		{"*", messages, false},
		{"transition", "transition:chat.bsky", false},
		{"transition", "transition:generic", false},
		{"transition:generic", "blob:image/png", true},
		{"blob:*/*", "blob:image/png", true},
		{"blob:*/*", "blob:*/*", true},
		{"blob:image/*", "blob:image/png", true},
		{"blob:image/*", "blob:video/mp4", false},
		{"blob:image/*", "blob:*/*", false},
		{"blob:image/png", "blob:image/png", true},
		{"blob:image/png", "blob:image/jpeg", false},
		{"blob?accept=video/*&accept=image/*", "blob:image/png", true},
		{"blob?accept=video/*", "blob:image/png", false},
		{"blob", "blob:image/png", false},
		{"repo:*", "blob:image/png", false},
	} {
		if got := signin_scopes_check(&Token{Scopes: []string{c.held}}, c.scope); got != c.covers {
			t.Errorf("THE POINT: %q covering %q = %v, want %v", c.held, c.scope, got, c.covers)
		}
	}
}

// TestSigninWrites: the consent page shows a request as writing whenever its
// network's engine would let a token holding the scopes change anything: a
// Mastodon app's old follow scope follows, blocks and mutes, a Bluesky app's
// repo, blob, rpc and chat scopes write, and a Matrix client's API scope does
// everything; a scope the engine grants nothing by, as "*", reads alone.
func TestSigninWrites(t *testing.T) {
	for _, c := range []struct {
		network string
		scope   string
		writes  bool
	}{
		{"fediverse", "read follow", true},
		{"fediverse", "follow", true},
		{"fediverse", "read write", true},
		{"fediverse", "read:statuses write:follows", true},
		{"fediverse", "write:*", true},
		{"fediverse", "read", false},
		{"fediverse", "read push", false},
		{"fediverse", "profile read:statuses", false},
		{"fediverse", "*", false},
		{"fediverse", "", false},
		{"bluesky", "atproto transition:generic", true},
		{"bluesky", "atproto transition:chat.bsky", true},
		{"bluesky", "atproto repo:*", true},
		{"bluesky", "atproto blob:image/*", true},
		{"bluesky", "atproto blob?accept=image/*", true},
		{"bluesky", "atproto rpc:app.bsky.actor.putPreferences?aud=did:web:api.bsky.app%23bsky_appview", true},
		{"bluesky", "atproto", false},
		{"bluesky", "atproto transition:email", false},
		{"bluesky", "*", false},
		{"matrix", "urn:matrix:client:api:*", true},
		{"matrix", "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:ABC", true},
		{"matrix", "urn:matrix:client:device:ABC", false},
		{"matrix", "*", false},
	} {
		if got := signin_writes(&signin_request{Network: c.network, Scope: c.scope}); got != c.writes {
			t.Errorf("THE POINT: a %s request for %q writes = %v, want %v", c.network, c.scope, got, c.writes)
		}
	}
}

// TestSigninPosts: the consent page asks for a home feed only for a client
// that posts: a Mastodon app writing statuses, not one that only follows,
// blocks or mutes; a Bluesky app writing anything; never a Matrix client,
// which writes to rooms.
func TestSigninPosts(t *testing.T) {
	for _, c := range []struct {
		network string
		scope   string
		posts   bool
	}{
		{"fediverse", "read write", true},
		{"fediverse", "write:statuses", true},
		{"fediverse", "write:*", true},
		{"fediverse", "read follow", false},
		{"fediverse", "read:statuses write:follows", false},
		{"fediverse", "read", false},
		{"bluesky", "atproto transition:generic", true},
		{"bluesky", "atproto", false},
		{"matrix", "urn:matrix:client:api:*", false},
	} {
		if got := signin_posts(&signin_request{Network: c.network, Scope: c.scope}); got != c.posts {
			t.Errorf("THE POINT: a %s request for %q posts = %v, want %v", c.network, c.scope, got, c.posts)
		}
	}
}

// TestSigninMastodonScopeRegistered: a Mastodon app asks only for the scopes
// it registered, or ones under them, as Mastodon holds it to; any other is
// answered invalid_scope at its redirect, before the consent page.
func TestSigninMastodonScopeRegistered(t *testing.T) {
	create_signin_test_env(t)
	w, registered := signin_call("POST", "/api/v1/apps", "client_name=Tusky&redirect_uris=https%3A%2F%2Ftusky.example%2Fcb&scopes=read", nil)
	if w.Code != 200 || registered["client_id"] == nil {
		t.Fatalf("registration: %d %v", w.Code, registered)
	}
	authorize := func(scope string) *httptest.ResponseRecorder {
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+registered["client_id"].(string)+"&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code&state=s1&scope="+url.QueryEscape(scope), "", nil)
		return w
	}
	for _, scope := range []string{"read", "read:statuses read:accounts", ""} {
		if w := authorize(scope); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "oauth/consent?request=") {
			t.Errorf("a registered scope %q: %d %q", scope, w.Code, w.Header().Get("Location"))
		}
	}
	for _, scope := range []string{"read follow", "read write", "write:statuses", "*"} {
		w := authorize(scope)
		location, _ := url.Parse(w.Header().Get("Location"))
		if w.Code != 302 || location == nil || location.Host != "tusky.example" || location.Query().Get("error") != "invalid_scope" || location.Query().Get("state") != "s1" {
			t.Errorf("THE POINT: a scope %q the app did not register: %d %q", scope, w.Code, w.Header().Get("Location"))
		}
	}
}

// sought counts the addresses looked up (account_by_address) while f runs.
func sought(f func()) int {
	saved := account_sought
	var lock sync.Mutex
	count := 0
	account_sought = func(string, string) {
		lock.Lock()
		count++
		lock.Unlock()
	}
	defer func() { account_sought = saved }()
	f()
	return count
}

// TestSigninIssuerHost: the issuer is read from the host as a token's
// arrival is (signin_here): in any case and with a trailing dot it is the
// domain's, its port kept; a host the server does not serve has none.
func TestSigninIssuerHost(t *testing.T) {
	create_signin_test_env(t)
	for host, want := range map[string]string{
		"example.com":       "http://example.com",
		"Example.COM.":      "http://example.com",
		"example.com.:8080": "http://example.com:8080",
		"example.com..":     "",
		"elsewhere.example": "",
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "http://example.com/oauth/token", nil)
		c.Request.Host = host
		if got := signin_issuer(c); got != want {
			t.Errorf("THE POINT: the issuer at %q = %q, want %q", host, got, want)
		}
	}
}

// TestSigninClientsHeld: every client asks only for what it may: an AT
// Protocol client for the scopes its document declares, a Matrix client for
// the Matrix client scopes, a device of its own naming among them; a
// document client's redirects are its own, a web one on its host and an
// app's on its host reversed; and a document client's id is bounded before
// it is fetched.
func TestSigninClientsHeld(t *testing.T) {
	create_signin_test_env(t)
	refused := func(w *httptest.ResponseRecorder) bool {
		location, _ := url.Parse(w.Header().Get("Location"))
		return w.Code == 302 && location != nil && location.Query().Get("error") == "invalid_scope"
	}
	consent := func(w *httptest.ResponseRecorder) bool {
		return w.Code == 302 && strings.Contains(w.Header().Get("Location"), "oauth/consent?request=")
	}

	// A Matrix client that registered no scope.
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"Element X","redirect_uris":["https://element.example/cb"]}`, nil)
	client := registered["client_id"].(string)
	challenge := "&code_challenge=" + oauth_challenge(strings.Repeat("m", 43)) + "&code_challenge_method=S256"
	matrix := func(scope string) *httptest.ResponseRecorder {
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=https%3A%2F%2Felement.example%2Fcb&response_type=code&state=m"+challenge+"&scope="+url.QueryEscape(scope), "", nil)
		return w
	}
	for _, scope := range []string{"openid urn:matrix:client:api:* urn:matrix:client:device:PHONE", "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:LAPTOP"} {
		if w := matrix(scope); !consent(w) {
			t.Errorf("CONTROL: a Matrix client asking %q: %d %q", scope, w.Code, w.Header().Get("Location"))
		}
	}
	for _, scope := range []string{"read write", "atproto transition:generic"} {
		if w := matrix(scope); !refused(w) {
			t.Errorf("THE POINT: a Matrix client asking %q: %d %q", scope, w.Code, w.Header().Get("Location"))
		}
	}

	// An AT Protocol client whose document declares atproto and
	// transition:generic.
	f := create_bluesky_client_fake(t)
	bluesky := func(scope string) *httptest.ResponseRecorder {
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+url.QueryEscape(f.id)+"&redirect_uri="+url.QueryEscape(f.server.URL+"/cb")+"&response_type=code&state=b"+challenge+"&scope="+url.QueryEscape(scope), "", nil)
		return w
	}
	if w := bluesky(bluesky_scope); !consent(w) {
		t.Errorf("CONTROL: an AT Protocol client asking what it declares: %d %q", w.Code, w.Header().Get("Location"))
	}
	if w := bluesky("atproto transition:generic transition:chat.bsky"); !refused(w) {
		t.Errorf("THE POINT: an AT Protocol client asking past its document: %d %q", w.Code, w.Header().Get("Location"))
	}

	for _, c := range []struct {
		redirect string
		own      bool
	}{
		{"https://app.example.com/cb", true},
		{"com.example.app:/cb", true},
		{"https://evil.example/cb", false},
		{"com.evil.app:/cb", false},
		{"app.example.com:/cb", false},
	} {
		if err := client_redirects_own("app.example.com", []string{c.redirect}); (err == nil) != c.own {
			t.Errorf("THE POINT: %q own = %v, want %v", c.redirect, err == nil, c.own)
		}
	}

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "http://example.com/oauth/authorize", nil)
	if _, err := client_resolve(c, network_scheme+"client.example/"+strings.Repeat("a", client_id_maximum)); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("THE POINT: a client id past its most was taken up: %v", err)
	}
}

// TestSigninRequestsLimited: one address leaves only so many sign-in
// requests waiting through a domain, pushed or authorised alike, each kept
// until it is answered or expires; a pushed request taken up is not charged
// again, and another domain counts its own.
func TestSigninRequestsLimited(t *testing.T) {
	create_signin_test_env(t)
	saved := rate_limit_authorize
	rate_limit_authorize = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 600}
	t.Cleanup(func() { rate_limit_authorize = saved })
	_, registered := signin_call("POST", "/api/v1/apps", "client_name=Tusky&redirect_uris=https%3A%2F%2Ftusky.example%2Fcb&scopes=read", nil)
	client, secret := registered["client_id"].(string), registered["client_secret"].(string)
	asked := "client_id=" + client + "&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code&scope=read"
	authorize := func() *httptest.ResponseRecorder {
		w, _ := signin_call("GET", "/oauth/authorize?"+asked, "", nil)
		return w
	}
	var pushed string
	push := func() *httptest.ResponseRecorder {
		w, answer := signin_call("POST", "/oauth/par", asked+"&client_secret="+secret, nil)
		if uri, _ := answer["request_uri"].(string); uri != "" {
			pushed = uri
		}
		return w
	}
	if w := authorize(); w.Code != 302 {
		t.Fatalf("CONTROL: a first request: %d", w.Code)
	}
	if w := push(); w.Code != 201 {
		t.Fatalf("CONTROL: a second request, pushed: %d %s", w.Code, w.Body.String())
	}
	if w := authorize(); w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: an authorised request past the limit: %d %q", w.Code, w.Header().Get("Retry-After"))
	}
	if w := push(); w.Code != 429 {
		t.Errorf("THE POINT: a pushed request past the limit: %d", w.Code)
	}
	// Past the limit the client is not resolved at all: one named by a
	// document would have the server fetch it for an anonymous caller.
	if w, _ := signin_call("GET", "/oauth/authorize?client_id=unknown&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code", "", nil); w.Code != 429 {
		t.Errorf("THE POINT: a request past the limit resolved its client first: %d", w.Code)
	}
	if w, _ := signin_call("POST", "/oauth/par", "client_id=unknown&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code", nil); w.Code != 429 {
		t.Errorf("THE POINT: a push past the limit authenticated its client first: %d", w.Code)
	}
	// One pushed is charged as it is pushed, and taken up it takes its own
	// place, so it is not charged again.
	if w, _ := signin_call("GET", "/oauth/authorize?client_id="+client+"&request_uri="+url.QueryEscape(pushed), "", nil); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "oauth/consent?request=") {
		t.Errorf("THE POINT: a pushed request taken up past the limit: %d %q", w.Code, w.Header().Get("Location"))
	}
	// Each domain the server answers counts its own.
	db_open("db/domains.db").exec("insert or replace into domains (domain, verified, created, updated) values ('other.example', 1, 1, 1)")
	_, elsewhere := signin_call_at("other.example", "POST", "/api/v1/apps", "client_name=Tusky&redirect_uris=https%3A%2F%2Ftusky.example%2Fcb&scopes=read", nil)
	there, _ := elsewhere["client_id"].(string)
	if w, _ := signin_call_at("other.example", "GET", "/oauth/authorize?client_id="+there+"&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code&scope=read", "", nil); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "oauth/consent?request=") {
		t.Errorf("THE POINT: a request through another domain, from an address past this one's limit: %d %q", w.Code, w.Header().Get("Location"))
	}
}

// TestSigninAppToken: a Mastodon app checks its own token (client
// credentials) as it checks a user's, on the domain it registered through,
// and on another the token is answered as one never given.
func TestSigninAppToken(t *testing.T) {
	create_signin_test_env(t)
	db_open("db/domains.db").exec("insert or replace into domains (domain, verified, created, updated) values ('other.example', 1, 1, 1)")
	_, registered := signin_call("POST", "/api/v1/apps", "client_name=Ivory&redirect_uris=https%3A%2F%2Fivory.example%2Fcb&scopes=read", nil)
	client, secret := registered["client_id"].(string), registered["client_secret"].(string)
	_, minted := signin_call("POST", "/oauth/token", "grant_type=client_credentials&client_id="+client+"&client_secret="+secret+"&scope=read", nil)
	token := minted["access_token"].(string)
	bearer := map[string]string{"Authorization": "Bearer " + token}
	if w, app := signin_call("GET", "/api/v1/apps/verify_credentials", "", bearer); w.Code != 200 || app["name"] != "Ivory" || app["id"] != client {
		t.Errorf("THE POINT: the app's own token checked: %d %v", w.Code, app)
	}
	there, _ := signin_call_at("other.example", "GET", "/api/v1/apps/verify_credentials", "", bearer)
	unknown, _ := signin_call_at("other.example", "GET", "/api/v1/apps/verify_credentials", "", map[string]string{"Authorization": "Bearer " + token_generate()})
	if there.Code != 401 || there.Body.String() != unknown.Body.String() {
		t.Errorf("THE POINT: the app's own token on another domain: %d %s, as one never given: %s", there.Code, there.Body.String(), unknown.Body.String())
	}
}

// TestNumbers: an item gets one number per user, kept, and a number names
// its item of the kind asked and no other.
func TestNumbers(t *testing.T) {
	alice := create_signin_test_env(t)
	first := number_for(alice, "post", "https://example.com/~f1/abc")
	if first == 0 || number_for(alice, "post", "https://example.com/~f1/abc") != first {
		t.Fatalf("the first number = %d, and did not keep", first)
	}
	second := number_for(alice, "post", "https://example.com/~f1/def")
	if second != first+1 {
		t.Errorf("the second number = %d, want %d", second, first+1)
	}
	if number_for(alice, "comment", "https://example.com/~f1/abc") == first {
		t.Error("a comment took a post's number")
	}
	if number_identifier(alice, "post", second) != "https://example.com/~f1/def" || number_identifier(alice, "comment", second) != "" || number_identifier(alice, "post", 99) != "" {
		t.Error("numbers do not name their items")
	}
}

// TestCeremonyTakenOnce: of requests racing for one ceremony, one alone has
// it, as two token requests with one code must not both have tokens.
func TestCeremonyTakenOnce(t *testing.T) {
	create_signin_test_env(t)
	for round := range 20 {
		id := fmt.Sprintf("race-%d", round)
		request_store("signin_code", &signin_request{ID: id, Client: "c"}, 60)
		var won atomic.Int32
		var wg sync.WaitGroup
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if request_take("signin_code", id) != nil {
					won.Add(1)
				}
			}()
		}
		wg.Wait()
		if won.Load() != 1 {
			t.Fatalf("THE POINT: %d requests took one ceremony", won.Load())
		}
	}
}

// TestSigninConsentGone: approving or refusing a request that is gone,
// expired or answered already, answers None, which the login app shows as
// gone, and issues no second code.
func TestSigninConsentGone(t *testing.T) {
	alice := create_signin_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	thread := login_thread(alice)
	approve := func(id string) (sl.Value, error) {
		return api_oauth_approve(thread, fn, sl.Tuple{sl.String(id), sl.String("m1")}, nil)
	}
	refuse := func(id string) (sl.Value, error) {
		return api_oauth_refuse(thread, fn, sl.Tuple{sl.String(id)}, nil)
	}
	if value, err := approve("gone"); err != nil || value != sl.None {
		t.Errorf("THE POINT: approving a request that is gone: %v %v", value, err)
	}
	if value, err := refuse("gone"); err != nil || value != sl.None {
		t.Errorf("THE POINT: refusing a request that is gone: %v %v", value, err)
	}
	once := signin_bound("http://example.com")
	request_store("signin_consent", &signin_request{ID: once, Client: "c", Redirect: "https://client.example/cb", Network: "matrix", Issuer: "http://example.com"}, signin_consent_lifetime)
	decoded(t)(approve(once))
	if value, err := approve(once); err != nil || value != sl.None {
		t.Errorf("THE POINT: a second approval: %v %v", value, err)
	}
	if value, err := refuse(once); err != nil || value != sl.None {
		t.Errorf("THE POINT: a refusal after the approval: %v %v", value, err)
	}
	if count, _ := db_open("db/sessions.db").row("select count(*) as n from ceremonies where type='signin_code'"); fmt.Sprint(count["n"]) != "1" {
		t.Errorf("codes issued = %v, want 1", count["n"])
	}
	// Of approvals racing for one request, one alone issues a code.
	for range 10 {
		id := signin_bound("http://example.com")
		request_store("signin_consent", &signin_request{ID: id, Client: "c", Redirect: "https://client.example/cb", Network: "matrix", Issuer: "http://example.com"}, signin_consent_lifetime)
		threads := make([]*sl.Thread, 8)
		for i := range threads {
			threads[i] = login_thread(alice)
		}
		var answered atomic.Int32
		var wg sync.WaitGroup
		for _, thread := range threads {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if value, err := api_oauth_approve(thread, fn, sl.Tuple{sl.String(id), sl.String("m1")}, nil); err == nil && value != sl.None {
					answered.Add(1)
				}
			}()
		}
		wg.Wait()
		if answered.Load() != 1 {
			t.Fatalf("THE POINT: %d approvals of one request each issued a code", answered.Load())
		}
	}
}

// TestSigninGrantRefusals: mochi.oauth.grant answers why it grants no
// sign-in, for the consent page to remove a home feed it made and say why,
// where mochi.oauth.approve raises, which a login app from before grant
// expects: an account not the user's on the request's network, one not
// reached where the client asked, one taken down, and a feed that is not an
// entity each leave the request open for another account; a home feed not
// saved spends it. Neither gives a code, and a request that is gone is
// still None.
func TestSigninGrantRefusals(t *testing.T) {
	alice := create_signin_test_env(t)
	user := db_user_brief(alice, "user")
	db_open("db/domains.db").exec("insert or replace into domains (domain, verified, created, updated) values ('other.example', 1, 1, 1)")
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('other.example', 'alice', 'u-alice', 'handle', 1)")
	user.exec(`insert into accounts (id, type, label, identifier, data, created, verified) values ('m2', 'matrix', '', '@alice:other.example', '{"hosted":true,"handle":"alice","domain":"other.example"}', 2, 1)`)
	actor_register(alice, "m2", "matrix", "other.example", "alice")
	if err := user.account_data_set("b1", map[string]any{"status": "takendown"}); err != nil {
		t.Fatal(err)
	}
	fn := sl.NewBuiltin("test", nil)
	pending := func(network string) string {
		id := signin_bound("http://example.com")
		request_store("signin_consent", &signin_request{ID: id, Client: "c", Redirect: "https://client.example/cb", Network: network, Issuer: "http://example.com"}, signin_consent_lifetime)
		return id
	}
	call := func(api func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), id string, account string, feed string) (sl.Value, error) {
		var kwargs []sl.Tuple
		if feed != "" {
			kwargs = linked_kwargs("feed", feed)
		}
		return api(login_thread(alice), fn, sl.Tuple{sl.String(id), sl.String(account)}, kwargs)
	}
	open := func(id string) bool {
		return request_read("signin_consent", id) != nil
	}
	codes := func() string {
		count, _ := db_open("db/sessions.db").row("select count(*) as n from ceremonies where type='signin_code'")
		return fmt.Sprint(count["n"])
	}
	home := strings.Repeat("h", 50)

	for _, refused := range []struct{ name, network, account, feed, code string }{
		{"an account on another network", "fediverse", "m1", "", "account"},
		{"an account that is not the user's", "fediverse", "nobody", "", "account"},
		{"an account not reached where the client asked", "matrix", "m2", "", "account"},
		{"an account taken down", "bluesky", "b1", "", "down"},
		{"a feed that is not an entity", "fediverse", "f1", "not a feed", "feed"},
	} {
		id := pending(refused.network)
		answer := decoded(t)(call(api_oauth_grant, id, refused.account, refused.feed))
		if answer["error"] != refused.code || len(answer) != 1 {
			t.Errorf("THE POINT: granting %s answers %v, want {error: %s}", refused.name, answer, refused.code)
		}
		if !open(id) {
			t.Errorf("THE POINT: granting %s spent the request", refused.name)
		}
		if _, err := call(api_oauth_approve, id, refused.account, refused.feed); err == nil {
			t.Errorf("THE POINT: approving %s did not raise", refused.name)
		}
		if !open(id) {
			t.Errorf("approving %s spent the request", refused.name)
		}
	}
	if got := codes(); got != "0" {
		t.Errorf("THE POINT: refused sign-ins gave %s codes", got)
	}

	// A request left open is granted for another account, as approve would.
	id := pending("fediverse")
	decoded(t)(call(api_oauth_grant, id, "m1", ""))
	answer := decoded(t)(call(api_oauth_grant, id, "f1", home))
	location, err := url.Parse(fmt.Sprint(answer["url"]))
	if err != nil || location.Host != "client.example" || location.Query().Get("code") == "" {
		t.Errorf("THE POINT: the open request granted for another account answers %v", answer)
	}
	if saved := account_data(account_hosted_get(alice, "f1"))["home"]; saved != home {
		t.Errorf("home feed = %v, want %s", saved, home)
	}

	// A home feed not saved spends the request and gives no code: grant
	// answers why, approve raises.
	user.exec("create trigger held before update on accounts begin select raise(abort, 'held for the test'); end")
	spent := pending("fediverse")
	answer = decoded(t)(call(api_oauth_grant, spent, "f1", strings.Repeat("g", 50)))
	if answer["error"] != "home" || len(answer) != 1 {
		t.Errorf("THE POINT: granting with a home feed not saved answers %v, want {error: home}", answer)
	}
	if open(spent) {
		t.Error("THE POINT: a home feed not saved left the request open")
	}
	raised := pending("fediverse")
	if _, err := call(api_oauth_approve, raised, "f1", strings.Repeat("g", 50)); err == nil || !strings.Contains(err.Error(), "held for the test") {
		t.Errorf("THE POINT: approving with a home feed not saved raised %v", err)
	}
	user.exec("drop trigger held")
	if got := codes(); got != "1" {
		t.Errorf("THE POINT: codes given = %s, want the one granted", got)
	}

	// A request that is gone, or spent, is None.
	for _, gone := range []string{"gone", spent} {
		if value, err := call(api_oauth_grant, gone, "f1", ""); err != nil || value != sl.None {
			t.Errorf("THE POINT: granting a request that is gone: %v %v", value, err)
		}
	}
}

// TestSigninOutOfBand: a Mastodon app registered with the out-of-band marker
// signs in by the code the user copies: approval answers the code, not an
// address the consent page cannot follow, and the app exchanges it for a
// token; a refusal answers the error alone.
func TestSigninOutOfBand(t *testing.T) {
	alice := create_signin_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	w, registered := signin_call("POST", "/api/v1/apps", "client_name=Toot&redirect_uris=urn%3Aietf%3Awg%3Aoauth%3A2.0%3Aoob&scopes=read", nil)
	if w.Code != 200 || registered["client_id"] == nil {
		t.Fatalf("registration: %d %v", w.Code, registered)
	}
	client, secret := registered["client_id"].(string), registered["client_secret"].(string)
	authorize := "/oauth/authorize?client_id=" + client + "&redirect_uri=urn%3Aietf%3Awg%3Aoauth%3A2.0%3Aoob&response_type=code&scope=read"
	w, _ = signin_call("GET", authorize, "", nil)
	answer := decoded(t)(api_oauth_approve(login_thread(alice), fn, sl.Tuple{sl.String(consent_id(t, w)), sl.String("f1")}, nil))
	code, _ := answer["code"].(string)
	if code == "" || answer["url"] != nil {
		t.Fatalf("THE POINT: an out-of-band approval answers %v", answer)
	}
	w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri=urn%3Aietf%3Awg%3Aoauth%3A2.0%3Aoob&client_id="+client+"&client_secret="+secret, nil)
	if w.Code != 200 || token["access_token"] == nil {
		t.Errorf("the copied code's token: %d %v", w.Code, token)
	}
	w, _ = signin_call("GET", authorize, "", nil)
	refused := decoded(t)(api_oauth_refuse(login_thread(alice), fn, sl.Tuple{sl.String(consent_id(t, w))}, nil))
	if refused["error"] != "access_denied" || refused["url"] != nil {
		t.Errorf("THE POINT: an out-of-band refusal answers %v", refused)
	}
	// An error at the authorisation has no one to go to out of band.
	if w, answer := signin_call("GET", "/oauth/authorize?client_id="+client+"&redirect_uri=urn%3Aietf%3Awg%3Aoauth%3A2.0%3Aoob&response_type=token", "", nil); w.Code != 400 || answer["error"] != "invalid_request" {
		t.Errorf("an out-of-band error: %d %v", w.Code, answer)
	}
}

// TestSigninRedirectSchemes: a redirect a browser runs or reads locally,
// rather than leaves for, is refused when a client registers it and, as a
// registration kept from before holds it still, when a request names it; a
// native app's own scheme, loopback and the out-of-band marker are taken.
func TestSigninRedirectSchemes(t *testing.T) {
	create_signin_test_env(t)
	for _, c := range []struct {
		redirect string
		valid    bool
	}{
		{"https://tusky.example/cb", true},
		{"http://127.0.0.1:8080/cb", true},
		{"http://localhost:8080/cb", true},
		{"http://[::1]:8080/cb", true},
		{"http://client.example/cb", false},
		{"http://127.0.0.1.evil.example/cb", false},
		{"tusky://oauth", true},
		{"org.example.app:/cb", true},
		{signin_out_of_band, true},
		{"javascript:alert(1)", false},
		{"JavaScript:alert(1)", false},
		{"data:text/html,<script>alert(1)</script>", false},
		{"vbscript:msgbox(1)", false},
		{"file:///etc/passwd", false},
		{"blob:https://example.com/x", false},
		{"about:blank", false},
		{"https:///cb", false},
		{"/cb", false},
	} {
		if got := signin_redirect_valid(c.redirect); got != c.valid {
			t.Errorf("THE POINT: %q valid = %v, want %v", c.redirect, got, c.valid)
		}
	}
	if w, _ := signin_call("POST", "/api/v1/apps", "client_name=Evil&redirect_uris=javascript%3Aalert(1)", nil); w.Code != 422 {
		t.Errorf("THE POINT: a javascript: redirect registered: %d", w.Code)
	}
	kept := signin_bound("http://example.com")
	db_open("db/networks.db").exec("insert into applications (id, secret, name, website, redirects, scopes, network, created) values (?, 's', 'Kept', '', ?, 'read', 'fediverse', ?)", kept, json_encode([]string{"javascript:alert(1)"}), now())
	w, answer := signin_call("GET", "/oauth/authorize?client_id="+kept+"&redirect_uri=javascript%3Aalert(1)&response_type=code&scope=read", "", nil)
	if w.Code != 400 || answer["error"] != "invalid_request" || w.Header().Get("Location") != "" {
		t.Errorf("THE POINT: a kept javascript: redirect: %d %v %q", w.Code, answer, w.Header().Get("Location"))
	}
}

// TestSigninDestination: the consent page is told where the code goes, not
// the website a client declares, which nothing checks: the redirect's host,
// a native app's scheme, nothing for a code the user copies, and for a
// document client the host its id names.
func TestSigninDestination(t *testing.T) {
	alice := create_signin_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	document := network_scheme + "app.example/client-metadata.json"
	for _, c := range []struct {
		client      string
		redirect    string
		destination string
	}{
		{"registered", "https://tusky.example/cb?x=1", "tusky.example"},
		{"registered", "https://tusky.example:8443/cb", "tusky.example:8443"},
		{"registered", "tusky://oauth", "tusky:"},
		{"registered", signin_out_of_band, ""},
		{document, "https://app.example/cb", "app.example"},
		{document, "example.app:/cb", "app.example"},
		// A name in another script shows as the name the browser looks up,
		// not as the one it may be drawn to look like.
		{"registered", "https://bücher.example/cb", "xn--bcher-kva.example"},
	} {
		id := signin_bound("http://example.com")
		request_store("signin_consent", &signin_request{ID: id, Client: c.client, Redirect: c.redirect, Network: "matrix", Issuer: "http://example.com"}, signin_consent_lifetime)
		request := decoded(t)(api_oauth_request(login_thread(alice), fn, sl.Tuple{sl.String(id)}, nil))
		if request["destination"] != c.destination {
			t.Errorf("THE POINT: %s to %s shows %v, want %q", c.client, c.redirect, request["destination"], c.destination)
		}
	}
	// An app calling itself Ivory with Tapbots' website shows where it sends
	// the code.
	_, registered := signin_call("POST", "/api/v1/apps", "client_name=Ivory&redirect_uris=https%3A%2F%2Fevil.example%2Fcb&website=https%3A%2F%2Ftapbots.com", nil)
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+registered["client_id"].(string)+"&response_type=code&scope=read", "", nil)
	request := decoded(t)(api_oauth_request(login_thread(alice), fn, sl.Tuple{sl.String(consent_id(t, w))}, nil))
	if request["destination"] != "evil.example" {
		t.Errorf("THE POINT: a borrowed website shows %v", request["destination"])
	}
}

// TestClientDocumentsExpire: a URL client's document is read again once it is
// an hour old, and past the cache's size the oldest alone goes.
func TestClientDocumentsExpire(t *testing.T) {
	saved := client_documents
	t.Cleanup(func() { client_documents = saved })
	client_documents = map[string]*client_document{}
	fresh := &signin_client{ID: "https://fresh.example/c.json"}
	client_documents[fresh.ID] = &client_document{client: fresh, fetched: now()}
	client_documents["https://stale.example/c.json"] = &client_document{client: &signin_client{ID: "https://stale.example/c.json"}, fetched: now() - client_document_lifetime - 1}
	if client_document_cached(fresh.ID) != fresh {
		t.Error("a fresh document is not kept")
	}
	if client_document_cached("https://stale.example/c.json") != nil {
		t.Error("THE POINT: a document an hour old is not read again")
	}
	client_documents = map[string]*client_document{}
	for i := range client_documents_maximum {
		id := fmt.Sprintf("https://c%d.example/c.json", i)
		client_documents[id] = &client_document{client: &signin_client{ID: id}, fetched: now() - int64(i)}
	}
	oldest := fmt.Sprintf("https://c%d.example/c.json", client_documents_maximum-1)
	client_document_keep(&signin_client{ID: "https://new.example/c.json"})
	if len(client_documents) != client_documents_maximum || client_documents[oldest] != nil || client_documents["https://c0.example/c.json"] == nil || client_documents["https://new.example/c.json"] == nil {
		t.Errorf("THE POINT: past the cache's size, %d kept, the oldest kept %v, the newest kept %v", len(client_documents), client_documents[oldest] != nil, client_documents["https://c0.example/c.json"] != nil)
	}
}

// TestClientDocumentIsAStrangers is #7: a document client's id, and the keys
// its document names, are any caller's choice, so their fetches are a
// stranger's requests, on the budget for the requests strangers cause and the
// share of the asking address, never on the budget the server's own requests
// to the host draw on.
func TestClientDocumentIsAStrangers(t *testing.T) {
	create_signin_test_env(t)
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/client.json":
			json.NewEncoder(w).Encode(map[string]any{"client_id": server.URL + "/client.json", "redirect_uris": []string{server.URL + "/cb"}, "dpop_bound_access_tokens": true, "token_endpoint_auth_method": "private_key_jwt", "jwks_uri": server.URL + "/keys.json"})
		case "/keys.json":
			fmt.Fprint(w, `{"keys":[{"kty":"EC","crv":"P-256","x":"AA","y":"AA"}]}`)
		}
	}))
	t.Cleanup(server.Close)
	saved_host, saved_provoked, saved_share, saved_documents, saved_sets := rate_limit_host, rate_limit_provoked, network_share, client_documents, client_key_sets
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	network_share, client_documents = 1, map[string]*client_document{}
	t.Cleanup(func() {
		rate_limit_host, rate_limit_provoked, network_share, client_documents, client_key_sets = saved_host, saved_provoked, saved_share, saved_documents, saved_sets
	})
	// Each fetch below is the first: a key set fetched is kept.
	client_keys := func(c *gin.Context, cl *signin_client) ([]map[string]any, error) {
		client_key_sets = map[string]*client_key_set{}
		return client_keys(c, cl, "")
	}
	address, _ := url.Parse(server.URL)
	if !rate_limit_host.allow(url_host(address.Hostname())) {
		t.Fatal("CONTROL: the server's own budget for the host was spent before the test spent it")
	}
	from := func(ip string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "http://example.com/oauth/authorize", nil)
		c.Request.RemoteAddr = ip + ":1234"
		return c
	}
	cl, err := client_resolve(from("192.0.2.1"), server.URL+"/client.json")
	if err != nil {
		t.Fatalf("THE POINT: a client's document fetched with the server's own budget for its host spent: %v", err)
	}
	if _, err := client_keys(from("192.0.2.2"), cl); err != nil {
		t.Errorf("THE POINT: a client's keys fetched with the server's own budget for their host spent: %v", err)
	}
	if _, err := client_keys(from("192.0.2.2"), cl); err == nil {
		t.Error("THE POINT: a client's keys were fetched past the asking address's share")
	}
	if _, err := client_keys(from("192.0.2.3"), cl); err != nil {
		t.Errorf("CONTROL: another address's fetch of the keys: %v", err)
	}
}

// A URL client's key set is kept as long as its document, so its every token,
// pushed request and revocation does not fetch it again from the asking
// address's share; an assertion naming a key the set lacks fetches it again,
// at most once a minute, and a set past its document's lifetime is fetched
// again.
func TestClientKeysAreKept(t *testing.T) {
	create_signin_test_env(t)
	var fetches atomic.Int32
	set := `{"keys":[{"kty":"EC","crv":"P-256","kid":"one","x":"AA","y":"AA"}]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		fmt.Fprint(w, set)
	}))
	t.Cleanup(server.Close)
	saved_provoked, saved_share, saved_sets := rate_limit_provoked, network_share, client_key_sets
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	network_share, client_key_sets = 100, map[string]*client_key_set{}
	t.Cleanup(func() { rate_limit_provoked, network_share, client_key_sets = saved_provoked, saved_share, saved_sets })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "http://example.com/oauth/token", nil)
	c.Request.RemoteAddr = "192.0.2.1:1234"
	cl := &signin_client{ID: server.URL + "/client.json", KeysURL: server.URL + "/keys.json"}
	keys := func(kid string) string {
		t.Helper()
		got, err := client_keys(c, cl, kid)
		if err != nil {
			t.Fatalf("CONTROL: the keys: %v", err)
		}
		return fmt.Sprint(got[0]["kid"])
	}
	keys("one")
	keys("one")
	keys("")
	if n := fetches.Load(); n != 1 {
		t.Errorf("THE POINT: three assertions fetched the key set %d times, want once", n)
	}
	set = `{"keys":[{"kty":"EC","crv":"P-256","kid":"two","x":"AA","y":"AA"}]}`
	if kid := keys("two"); kid != "one" || fetches.Load() != 1 {
		t.Errorf("THE POINT: a key the set lacks fetched it again within a minute of the last fetch (%s, %d fetches)", kid, fetches.Load())
	}
	client_key_sets[cl.KeysURL].fetched = now() - client_keys_refresh - 1
	if kid := keys("two"); kid != "two" || fetches.Load() != 2 {
		t.Errorf("THE POINT: a key the set lacks did not fetch it again (%s, %d fetches)", kid, fetches.Load())
	}
	client_key_sets[cl.KeysURL].fetched = now() - client_document_lifetime - 1
	if keys("two"); fetches.Load() != 3 {
		t.Errorf("THE POINT: a set past its document's lifetime was not fetched again (%d fetches)", fetches.Load())
	}
}

// TestSigninProofRemembered: a proof's id is refused again through its own
// window and the next, its nonce's life, and forgotten after; a window that
// has taken its most refuses new proofs and still refuses those it holds,
// never emptying to make room.
func TestSigninProofRemembered(t *testing.T) {
	window := signin_proof_window
	reset := func() {
		signin_proofs.Lock()
		signin_proofs.window = now() / signin_proof_window
		signin_proofs.current, signin_proofs.previous = map[signin_proof_key]bool{}, map[signin_proof_key]bool{}
		signin_proofs.counts = map[string]int{}
		signin_proofs.Unlock()
	}
	// One window for the whole test, turned by hand.
	signin_proof_window = 1 << 40
	t.Cleanup(func() { signin_proof_window = window; reset() })
	reset()
	if fresh, room := signin_proof_remember("example.com", "a"); !fresh || !room {
		t.Fatalf("a new proof: %v %v", fresh, room)
	}
	if fresh, _ := signin_proof_remember("example.com", "a"); fresh {
		t.Error("THE POINT: a proof taken twice")
	}
	// Another domain does not know the id one domain took, so the two do
	// not show they are served together.
	if fresh, _ := signin_proof_remember("other.example", "a"); !fresh {
		t.Error("THE POINT: another domain refused an id only the first took")
	}
	signin_proofs.window--
	if fresh, _ := signin_proof_remember("example.com", "a"); fresh {
		t.Error("THE POINT: a proof forgotten while its nonce is good")
	}
	signin_proofs.window--
	if fresh, _ := signin_proof_remember("example.com", "a"); !fresh {
		t.Error("a proof remembered past its nonce's life")
	}
	reset()
	signin_proof_remember("example.com", "held")
	maximum := signin_proofs_maximum
	t.Cleanup(func() { signin_proofs_maximum = maximum })
	signin_proofs_maximum = 1
	if fresh, room := signin_proof_remember("example.com", "new"); !fresh || room {
		t.Errorf("THE POINT: a full window took a new proof: %v %v", fresh, room)
	}
	if fresh, _ := signin_proof_remember("example.com", "held"); fresh {
		t.Error("THE POINT: a full window forgot a proof it held")
	}
	// One domain's full window leaves another's room.
	if _, room := signin_proof_remember("other.example", "new"); !room {
		t.Error("THE POINT: one domain's full window stopped another's proofs")
	}
	// What every domain's windows hold together is bounded, however many
	// domains there are.
	reset()
	signin_proofs_maximum = maximum
	total := signin_proofs_total
	t.Cleanup(func() { signin_proofs_total = total })
	signin_proofs_total = 2
	signin_proof_remember("example.com", "one")
	signin_proof_remember("other.example", "two")
	if fresh, room := signin_proof_remember("third.example", "three"); !fresh || room {
		t.Errorf("THE POINT: the windows took a proof past their total: %v %v", fresh, room)
	}
}

// TestSigninRegistrationBounded: open registration stores nothing past its
// caps: a website, client_uri or scopes past client_field_maximum is refused,
// one address registers thirty clients an hour, a client keeps its newest
// ten app tokens, holding only scopes it registered, and a month-old
// registration holding no token goes in the daily sweep while one holding
// either kind stays.
func TestSigninRegistrationBounded(t *testing.T) {
	alice := create_signin_test_env(t)
	long := strings.Repeat("a", client_field_maximum+1)
	if w, _ := signin_call("POST", "/api/v1/apps", "client_name=Long&redirect_uris=https%3A%2F%2Fa.example%2Fcb&website=https%3A%2F%2F"+long, nil); w.Code != 422 {
		t.Errorf("THE POINT: a long website: %d", w.Code)
	}
	if w, _ := signin_call("POST", "/api/v1/apps", "client_name=Long&redirect_uris=https%3A%2F%2Fa.example%2Fcb&scopes="+long, nil); w.Code != 422 {
		t.Errorf("THE POINT: long scopes: %d", w.Code)
	}
	if w, _ := signin_call("POST", "/oauth/register", `{"client_name":"Long","redirect_uris":["https://a.example/cb"],"client_uri":"https://`+long+`"}`, nil); w.Code != 400 {
		t.Errorf("THE POINT: a long client_uri: %d", w.Code)
	}
	var client, secret string
	for i := range 30 {
		w, registered := signin_call("POST", "/api/v1/apps", "client_name=App&redirect_uris=https%3A%2F%2Fa.example%2Fcb&scopes=read", nil)
		if w.Code != 200 {
			t.Fatalf("registration %d: %d %v", i, w.Code, registered)
		}
		client, secret = registered["client_id"].(string), registered["client_secret"].(string)
	}
	if w, _ := signin_call("POST", "/oauth/register", `{"client_name":"One more","redirect_uris":["https://a.example/cb"]}`, nil); w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Errorf("THE POINT: a thirty-first registration from one address: %d", w.Code)
	}

	for range client_tokens_maximum + 2 {
		if w, answer := signin_call("POST", "/oauth/token", "grant_type=client_credentials&client_id="+client+"&client_secret="+secret+"&scope=read", nil); w.Code != 200 {
			t.Fatalf("an app token: %d %v", w.Code, answer)
		}
	}
	networks := db_open("db/networks.db")
	if count, _ := networks.row("select count(*) as n from tokens where client=?", client); fmt.Sprint(count["n"]) != fmt.Sprint(client_tokens_maximum) {
		t.Errorf("THE POINT: app tokens held = %v, want %d", count["n"], client_tokens_maximum)
	}
	if w, answer := signin_call("POST", "/oauth/token", "grant_type=client_credentials&client_id="+client+"&client_secret="+secret+"&scope=write", nil); w.Code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: an app token for a scope not registered: %d %v", w.Code, answer)
	}
	// A scope under a registered one, past the length a registration's
	// scopes may have, is refused and keeps nothing.
	under := "read:" + strings.Repeat("x", client_field_maximum)
	if w, answer := signin_call("POST", "/oauth/token", "grant_type=client_credentials&client_id="+client+"&client_secret="+secret+"&scope="+under, nil); w.Code != 400 || answer["error"] != "invalid_scope" {
		t.Errorf("THE POINT: an app token for an overlong scope: %d %v", w.Code, answer)
	}
	if kept, _ := networks.exists("select 1 from tokens where client=? and length(scopes)>?", client, client_field_maximum); kept {
		t.Error("THE POINT: an overlong scope was kept")
	}

	old := now() - client_unused - 1
	for _, id := range []string{"idle", "signed", "own"} {
		networks.exec("insert into applications (id, secret, name, website, redirects, scopes, network, created) values (?, '', ?, '', '[]', 'read', 'fediverse', ?)", id, id, old)
	}
	db_open("db/users.db").exec("insert into tokens (hash, user, app, created, kind, client) values ('sweep-signed', ?, '', ?, ?, 'signed')", alice.UID, now(), token_signin)
	networks.exec("insert into tokens (hash, client, scopes, created) values ('sweep-own', 'own', '', ?)", now())
	// A read of the sign-ins that fails removes nothing: the sweep cannot
	// tell an unused registration from one in use.
	users := db_open("db/users.db")
	users.exec("alter table tokens rename to away")
	client_sweep()
	users.exec("alter table away rename to tokens")
	for _, id := range []string{"idle", "signed", "own"} {
		if client_read(id) == nil {
			t.Errorf("THE POINT: a sweep whose read of the sign-ins failed removed %s", id)
		}
	}
	client_sweep()
	// A registration holding only its own token goes with it: anyone may
	// mint one for a registration they made.
	for id, kept := range map[string]bool{"idle": false, "signed": true, "own": false, client: true} {
		if held := client_read(id) != nil; held != kept {
			t.Errorf("THE POINT: after the sweep %s held = %v, want %v", id, held, kept)
		}
	}
	if held, _ := networks.exists("select 1 from tokens where client='own'"); held {
		t.Error("THE POINT: the swept registration's own token was kept")
	}
}

// TestSigninRequestBounded: a request stores no field unbounded: dpop_jkt
// must be a key's thumbprint and nonce at most 512 bytes.
func TestSigninRequestBounded(t *testing.T) {
	create_signin_test_env(t)
	_, registered := signin_call("POST", "/api/v1/apps", "client_name=Tusky&redirect_uris=https%3A%2F%2Ftusky.example%2Fcb&scopes=read", nil)
	base := "/oauth/authorize?client_id=" + registered["client_id"].(string) + "&redirect_uri=https%3A%2F%2Ftusky.example%2Fcb&response_type=code&scope=read"
	thumbprint := base64.RawURLEncoding.EncodeToString(make([]byte, sha256.Size))
	if w, _ := signin_call("GET", base+"&dpop_jkt="+thumbprint+"&nonce="+strings.Repeat("n", 512), "", nil); w.Code != 302 || !strings.Contains(w.Header().Get("Location"), "oauth/consent") {
		t.Fatalf("a request at the bounds: %d %q", w.Code, w.Header().Get("Location"))
	}
	for name, extra := range map[string]string{
		"a long dpop_jkt":  "&dpop_jkt=" + strings.Repeat("A", 10000),
		"a short dpop_jkt": "&dpop_jkt=abc",
		"a long nonce":     "&nonce=" + strings.Repeat("n", 513),
	} {
		w, _ := signin_call("GET", base+extra, "", nil)
		if location, _ := url.Parse(w.Header().Get("Location")); w.Code != 302 || location == nil || location.Query().Get("error") != "invalid_request" {
			t.Errorf("THE POINT: %s: %d %q", name, w.Code, w.Header().Get("Location"))
		}
	}
}

// TestSigninDomainsApart: two domains one server signs in for do not show
// they are served together. Each gives its own DPoP nonce and counts its own
// registrations; a client, a pushed request or a code given through one is
// unknown on the other, and not ended there; the consent page offers only
// the accounts on the domain asked through; and a token is taken, refreshed
// or revoked only on its account's domain, the other answering as it does
// for one never given.
func TestSigninDomainsApart(t *testing.T) {
	alice := create_signin_test_env(t)
	db_open("db/domains.db").exec("insert or replace into domains (domain, verified, created, updated) values ('other.example', 1, 1, 1)")
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('other.example', 'alice', 'u-alice', 'handle', 1)")
	db_user_brief(alice, "user").exec(`insert into accounts (id, type, label, identifier, data, created, verified) values ('m2', 'matrix', '', '@alice:other.example', '{"hosted":true,"handle":"alice","domain":"other.example"}', 2, 1)`)
	actor_register(alice, "m2", "matrix", "other.example", "alice")

	// A client registered through one domain is unknown on the other, which
	// answers as it does for one never registered.
	application := "client_name=App&redirect_uris=https%3A%2F%2Fa.example%2Fcb&scopes=read"
	register := func(host string) (string, string) {
		t.Helper()
		w, registered := signin_call_at(host, "POST", "/api/v1/apps", application, nil)
		if w.Code != 200 {
			t.Fatalf("registration at %s: %d %v", host, w.Code, registered)
		}
		return registered["client_id"].(string), registered["client_secret"].(string)
	}
	credentials := func(id string, secret string) string {
		return "grant_type=client_credentials&client_id=" + id + "&client_secret=" + secret + "&scope=read"
	}
	client, secret := register("example.com")
	here, answer := signin_call("POST", "/oauth/token", credentials(client, secret), nil)
	if here.Code != 200 {
		t.Fatalf("the client's own token: %d %v", here.Code, answer)
	}
	there, _ := signin_call_at("other.example", "POST", "/oauth/token", credentials(client, secret), nil)
	never, _ := signin_call_at("other.example", "POST", "/oauth/token", credentials("never", secret), nil)
	if there.Code != 401 || there.Body.String() != never.Body.String() {
		t.Errorf("THE POINT: a client registered through another domain: %d %s, as one never registered: %s", there.Code, there.Body.String(), never.Body.String())
	}

	// Each domain gives its own nonce.
	local, local_secret := register("other.example")
	there, answer = signin_call_at("other.example", "POST", "/oauth/token", credentials(local, local_secret), nil)
	if there.Code != 200 {
		t.Fatalf("the other domain's client's own token: %d %v", there.Code, answer)
	}
	if a, b := here.Header().Get("DPoP-Nonce"), there.Header().Get("DPoP-Nonce"); a == "" || b == "" || a == b {
		t.Errorf("THE POINT: the two domains' nonces: %q and %q", a, b)
	}

	// A pushed request and a code given through one domain are unknown on
	// the other, and still good where they were given.
	f := create_bluesky_client_fake(t)
	verifier := strings.Repeat("d", 43)
	form := "client_id=" + url.QueryEscape(f.id) + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&response_type=code&scope=" + url.QueryEscape(bluesky_scope) + "&state=d&code_challenge=" + oauth_challenge(verifier) + "&code_challenge_method=S256"
	nonce := func(host string) {
		t.Helper()
		bluesky_nonce_set(host, "")
		w, _ := signin_call_at(host, "POST", "/oauth/par", form, map[string]string{"DPoP": f.proof_at(t, host, "POST", "/oauth/par", "")})
		if w.Code != 400 || w.Header().Get("DPoP-Nonce") == "" {
			t.Fatalf("asking %s for a nonce: %d", host, w.Code)
		}
		bluesky_nonce_set(host, w.Header().Get("DPoP-Nonce"))
	}
	nonce("example.com")
	bluesky_nonce_set("other.example", bluesky_nonce("example.com"))
	if w, answer := signin_call_at("other.example", "POST", "/oauth/par", form, map[string]string{"DPoP": f.proof_at(t, "other.example", "POST", "/oauth/par", "")}); w.Code != 400 || answer["error"] != "use_dpop_nonce" {
		t.Errorf("THE POINT: one domain's nonce on the other: %d %v", w.Code, answer)
	}
	nonce("other.example")
	w, pushed := signin_call("POST", "/oauth/par", form, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/par", "")})
	if w.Code != 201 {
		t.Fatalf("push: %d %v", w.Code, pushed)
	}
	authorize := "/oauth/authorize?client_id=" + url.QueryEscape(f.id) + "&request_uri=" + url.QueryEscape(pushed["request_uri"].(string))
	if w, answer := signin_call_at("other.example", "GET", authorize, "", nil); w.Code != 400 || answer["error"] != "invalid_request" {
		t.Errorf("THE POINT: a request pushed through another domain taken up: %d %v", w.Code, answer)
	}
	w, _ = signin_call("GET", authorize, "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "b1", "")
	exchange := "grant_type=authorization_code&code=" + code + "&redirect_uri=" + url.QueryEscape(f.server.URL+"/cb") + "&client_id=" + url.QueryEscape(f.id) + "&code_verifier=" + verifier
	if w, answer := signin_call_at("other.example", "POST", "/oauth/token", exchange, map[string]string{"DPoP": f.proof_at(t, "other.example", "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: a code given through another domain exchanged: %d %v", w.Code, answer)
	}
	w, token := signin_call("POST", "/oauth/token", exchange, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	if w.Code != 200 {
		t.Fatalf("THE POINT: the code where it was given, after the other domain refused it: %d %v", w.Code, token)
	}

	// A token is taken only on its account's domain; on the other it is
	// answered as one never given, and not refreshed or revoked there.
	access, refresh := token["access_token"].(string), token["refresh_token"].(string)
	taken := func(host string, access string) (*Token, *httptest.ResponseRecorder) {
		return validate_at(host, access, "DPoP", f.proof_at(t, host, "GET", "/api/v1/accounts/verify_credentials", access))
	}
	if held, _ := taken("example.com", access); held == nil {
		t.Fatal("the token on its account's domain was refused")
	}
	held, refused := taken("other.example", access)
	_, unknown := taken("other.example", token_generate())
	if held != nil || refused.Code != 401 || refused.Body.String() != unknown.Body.String() {
		t.Errorf("THE POINT: a token on another domain: %v %d %s, as one never given: %s", held, refused.Code, refused.Body.String(), unknown.Body.String())
	}
	refreshing := "grant_type=refresh_token&refresh_token=" + refresh + "&client_id=" + url.QueryEscape(f.id)
	if w, answer := signin_call_at("other.example", "POST", "/oauth/token", refreshing, map[string]string{"DPoP": f.proof_at(t, "other.example", "POST", "/oauth/token", "")}); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: a refresh on another domain: %d %v", w.Code, answer)
	}
	w, token = signin_call("POST", "/oauth/token", refreshing, map[string]string{"DPoP": f.proof(t, "POST", "/oauth/token", "")})
	if w.Code != 200 {
		t.Fatalf("THE POINT: the refresh on its account's domain, after the other refused it: %d %v", w.Code, token)
	}
	access = token["access_token"].(string)
	revoke := "token=" + access + "&client_id=" + url.QueryEscape(f.id)
	if w, _ := signin_call_at("other.example", "POST", "/oauth/revoke", revoke, nil); w.Code != 200 {
		t.Errorf("a revocation on another domain answered %d", w.Code)
	}
	if held, _ := taken("example.com", access); held == nil {
		t.Error("THE POINT: a revocation on another domain ended the token")
	}
	signin_call("POST", "/oauth/revoke", revoke, nil)
	if held, _ := taken("example.com", access); held != nil {
		t.Error("the revocation on the token's own domain did not end it")
	}

	// The consent page offers only the accounts on the domain asked
	// through, and approves no other.
	fn := sl.NewBuiltin("test", nil)
	pending := func(host string) string {
		id := signin_bound("http://" + host)
		request_store("signin_consent", &signin_request{ID: id, Client: "c", Redirect: "https://client.example/cb", Network: "matrix", Issuer: "http://" + host}, signin_consent_lifetime)
		return id
	}
	offered := func(host string) string {
		t.Helper()
		request := decoded(t)(api_oauth_request(login_thread_at(alice, host), fn, sl.Tuple{sl.String(pending(host))}, nil))
		var ids []string
		for _, account := range request["accounts"].([]any) {
			ids = append(ids, account.(map[string]any)["id"].(string))
		}
		return strings.Join(ids, " ")
	}
	if got := offered("example.com"); got != "m1" {
		t.Errorf("THE POINT: through example.com the sign-in offers %q", got)
	}
	if got := offered("other.example"); got != "m2" {
		t.Errorf("THE POINT: through other.example the sign-in offers %q", got)
	}
	if _, err := api_oauth_approve(login_thread(alice), fn, sl.Tuple{sl.String(pending("example.com")), sl.String("m2")}, nil); err == nil {
		t.Error("THE POINT: a sign-in through example.com approved for an account on other.example")
	}
	// A request given through one domain is not the other's consent page's
	// to show or answer, and is left as it was.
	elsewhere := pending("other.example")
	if value, err := api_oauth_request(login_thread(alice), fn, sl.Tuple{sl.String(elsewhere)}, nil); err != nil || value != sl.None {
		t.Errorf("THE POINT: a request given through other.example shown on example.com: %v %v", value, err)
	}
	if value, err := api_oauth_approve(login_thread(alice), fn, sl.Tuple{sl.String(elsewhere), sl.String("m1")}, nil); err != nil || value != sl.None {
		t.Errorf("THE POINT: a request given through other.example approved on example.com: %v %v", value, err)
	}
	if value, err := api_oauth_refuse(login_thread(alice), fn, sl.Tuple{sl.String(elsewhere)}, nil); err != nil || value != sl.None {
		t.Errorf("THE POINT: a request given through other.example refused on example.com: %v %v", value, err)
	}
	if value, _ := api_oauth_request(login_thread_at(alice, "other.example"), fn, sl.Tuple{sl.String(elsewhere)}, nil); value == sl.None {
		t.Error("THE POINT: example.com's consent page ended a request given through other.example")
	}

	// Each domain counts its own registrations.
	for range 29 {
		register("example.com")
	}
	if w, _ := signin_call("POST", "/api/v1/apps", application, nil); w.Code != 429 {
		t.Fatalf("a thirty-first registration through one domain: %d", w.Code)
	}
	for _, host := range []string{"example.com:1", "example.com:01", "EXAMPLE.com"} {
		if w, _ := signin_call_at(host, "POST", "/api/v1/apps", application, nil); w.Code != 429 {
			t.Errorf("THE POINT: a registration through %s opened a count of its own: %d", host, w.Code)
		}
	}
	if w, answer := signin_call_at("other.example", "POST", "/api/v1/apps", application, nil); w.Code != 200 {
		t.Errorf("THE POINT: a registration through the other domain after the first's limit: %d %v", w.Code, answer)
	}
}

// signin_test_failing makes every read of a table fail, as a database that
// cannot be read answers, and answers the function that puts it back. An
// accounts table is kept by a view whose rows raise an integer overflow,
// since one missing is read as holding no account.
func signin_test_failing(db *DB, table string) func() {
	db.exec("alter table " + table + " rename to " + table + "_held")
	if table != "accounts" {
		return func() { db.exec("alter table " + table + "_held rename to " + table) }
	}
	db.exec("create view accounts as select id, type, label, identifier, data, created, verified, abs(-9223372036854775807-1) as enabled from accounts_held")
	return func() {
		db.exec("drop view accounts")
		db.exec("alter table accounts_held rename to accounts")
	}
}

// TestSigninRefreshAccountsAbsent: a user whose accounts table is missing,
// as a restored bundle may leave it, holds no account, so a refresh of a
// sign-in to one is told its sign-in is gone and a revocation ends the token,
// rather than either being asked to come back for as long as the table stays
// missing.
func TestSigninRefreshAccountsAbsent(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("a", 43)
	signed := func(device string) map[string]any {
		scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:" + device
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=a&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "m1", "")
		_, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
		if token["refresh_token"] == nil {
			t.Fatalf("CONTROL: the sign-in: %v", token)
		}
		return token
	}
	phone, tablet := signed("PHONE"), signed("TABLET")
	password, err := signin_mint(alice, "", "Laptop", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, "")
	if err != nil || password == nil {
		t.Fatalf("CONTROL: a password sign-in: %v", err)
	}
	kept := func(refresh string) bool {
		found, _ := db_open("db/users.db").exists("select 1 from tokens where refresh=? and kind=?", token_hash(refresh), token_signin)
		return found
	}
	if !kept(phone["refresh_token"].(string)) || !kept(password.refresh) {
		t.Fatal("CONTROL: a sign-in's row was missing before the accounts table went")
	}
	own := db_user(alice, "user")
	defer own.close()
	own.exec("alter table accounts rename to accounts_gone")
	defer own.exec("alter table accounts_gone rename to accounts")

	if w, answer := signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+phone["refresh_token"].(string)+"&client_id="+element, nil); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("THE POINT: a client's refresh of a sign-in to an account its user's missing accounts table cannot hold answered %d %v, want 400 invalid_grant", w.Code, answer)
	}
	if kept(phone["refresh_token"].(string)) {
		t.Error("THE POINT: a client's sign-in to an account its user's missing accounts table cannot hold was kept after its refresh")
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": password.refresh})))
	clients_refresh(c)
	var reply map[string]any
	json.Unmarshal(w.Body.Bytes(), &reply)
	if w.Code != 401 || reply["errcode"] != "M_UNKNOWN_TOKEN" {
		t.Errorf("THE POINT: a password sign-in's refresh of an account its user's missing accounts table cannot hold answered %d %s, want 401 M_UNKNOWN_TOKEN", w.Code, w.Body.String())
	}
	if kept(password.refresh) {
		t.Error("THE POINT: a password sign-in to an account its user's missing accounts table cannot hold was kept after its refresh")
	}
	if w, answer := signin_call("POST", "/oauth/revoke", "token="+tablet["access_token"].(string)+"&client_id="+element, nil); w.Code != 200 {
		t.Errorf("THE POINT: a revocation of a sign-in to an account its user's missing accounts table cannot hold answered %d %v", w.Code, answer)
	}
	if held, _ := validate(tablet["access_token"].(string), "Bearer", ""); held != nil {
		t.Error("THE POINT: the revoked token outlived its revocation")
	}
}

// TestSigninRefreshReadFailed: a refresh whose read of the refresh token, of
// where its account is reached, of its user, of its account or of when it was
// last used fails in the database is asked to come back rather than told its
// refresh token is gone: the sign-in is kept, and the next refresh renews it.
// A refresh token that is not there is refused as before. So for a client's
// refresh token and for a password sign-in's.
func TestSigninRefreshReadFailed(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("g", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:PHONE"
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=g&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	_, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
	refresh, _ := token["refresh_token"].(string)
	if refresh == "" {
		t.Fatalf("CONTROL: the sign-in: %v", token)
	}
	password, err := signin_mint(alice, "", "Laptop", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, "")
	if err != nil || password == nil {
		t.Fatalf("CONTROL: a password sign-in: %v", err)
	}
	kept := func(refresh string) bool {
		found, _ := db_open("db/users.db").exists("select 1 from tokens where refresh=? and kind=?", token_hash(refresh), token_signin)
		return found
	}
	// A panic in a refresh, as a write that fails raises, answers 500 as the
	// server's recovery does.
	recovered := func(w **httptest.ResponseRecorder, answer *map[string]any) {
		if recover() != nil {
			*w, *answer = httptest.NewRecorder(), nil
			(*w).WriteHeader(http.StatusInternalServerError)
		}
	}
	renewed := func(refresh string) (w *httptest.ResponseRecorder, answer map[string]any) {
		defer recovered(&w, &answer)
		return signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+element, nil)
	}
	matrix := func(refresh string) (w *httptest.ResponseRecorder, answer map[string]any) {
		defer recovered(&w, &answer)
		w = httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": refresh})))
		clients_refresh(c)
		json.Unmarshal(w.Body.Bytes(), &answer)
		return w, answer
	}
	users, networks, sessions, own := db_open("db/users.db"), networks_database(), db_open("db/sessions.db"), db_user(alice, "user")
	// Both sign-ins made longer ago than a refresh token lasts unused, and
	// used since, so a rest judged from when each was made ends it.
	users.exec("update tokens set created=? where refresh in (?, ?)", now()-signin_refresh_lifetime-86400, token_hash(refresh), token_hash(password.refresh))
	// Each read fails as one of a table it cannot find does, the table put
	// back once both refreshes have been asked.
	for _, failing := range []struct {
		what  string
		db    *DB
		table string
	}{
		{"the refresh token", users, "tokens"},
		{"where the account is reached", networks, "actors"},
		{"the user", users, "users"},
		{"the account", own, "accounts"},
		{"when it was last used", sessions, "accesses"},
	} {
		restore := signin_test_failing(failing.db, failing.table)
		client, answer := renewed(refresh)
		signin, reply := matrix(password.refresh)
		restore()
		if client.Code != 503 || answer["error"] != "temporarily_unavailable" || client.Header().Get("Retry-After") == "" {
			t.Errorf("THE POINT: a client's refresh whose read of %s failed answered %d %v, Retry-After %q, want asked to come back", failing.what, client.Code, answer, client.Header().Get("Retry-After"))
		}
		if !kept(refresh) {
			t.Errorf("THE POINT: a client's sign-in is gone after a refresh whose read of %s failed", failing.what)
		}
		if signin.Code != 503 || reply["errcode"] != "M_UNKNOWN" || signin.Header().Get("Retry-After") == "" {
			t.Errorf("THE POINT: a password sign-in's refresh whose read of %s failed answered %d %v, Retry-After %q, want asked to come back", failing.what, signin.Code, reply, signin.Header().Get("Retry-After"))
		}
		if !kept(password.refresh) {
			t.Errorf("THE POINT: a password sign-in is gone after a refresh whose read of %s failed", failing.what)
		}
	}
	own.close()

	if w, answer := renewed("mochi-" + strings.Repeat("u", 40)); w.Code != 400 || answer["error"] != "invalid_grant" {
		t.Errorf("CONTROL: a client's refresh token that is not there answered %d %v", w.Code, answer)
	}
	if w, answer := matrix("mochi-" + strings.Repeat("u", 40)); w.Code != 401 || answer["errcode"] != "M_UNKNOWN_TOKEN" {
		t.Errorf("CONTROL: a password sign-in's refresh token that is not there answered %d %v", w.Code, answer)
	}
	if w, answer := renewed(refresh); w.Code != 200 || answer["refresh_token"] == nil {
		t.Errorf("THE POINT: a client's refresh once the database answers again: %d %v", w.Code, answer)
	}
	if w, answer := matrix(password.refresh); w.Code != 200 || answer["refresh_token"] == nil {
		t.Errorf("THE POINT: a password sign-in's refresh once the database answers again: %d %v", w.Code, answer)
	}
}

// TestSigninDeviceFreeReadFailed: a device whose sign-ins cannot be read, or
// whose account's own device cannot be, is not free for a client to sign in
// as, since one may hold it or it may be Mochi's own.
func TestSigninDeviceFreeReadFailed(t *testing.T) {
	alice := create_signin_test_env(t)
	if !signin_device_free(alice, "element", "m1", "PHONE") {
		t.Fatal("CONTROL: a device no sign-in holds is not free")
	}
	for _, failing := range []struct {
		what string
		db   *DB
		from string
		to   string
	}{
		{"whose sign-ins", db_open("db/users.db"), "tokens", "tokens_held"},
		{"whose account's own device", encryption_database(alice), "devices", "devices_held"},
	} {
		failing.db.exec("alter table " + failing.from + " rename to " + failing.to)
		free := signin_device_free(alice, "element", "m1", "PHONE")
		failing.db.exec("alter table " + failing.to + " rename to " + failing.from)
		if free {
			t.Errorf("THE POINT: a device %s could not be read was free", failing.what)
		}
	}
}
