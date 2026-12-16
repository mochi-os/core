// Mochi server: which credentials open which doors.
//
// A password minted for another network's client, or that client's sign-in,
// is a token of another kind and opens no app action, DAV or git route and no
// /_/identity. A token minted for a purpose - the asset token a page puts in
// an image address - is honoured only where a caller judges the purpose; the
// core routes that verify a bearer refuse it. And an account with no identity
// yet is sent to name one before any page renders.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// A password minted for a hosted account, sent as a bearer to the app that
// minted it, runs none of its actions: it is the credential a third-party
// client holds for one account on one network.
func TestMintedPasswordOpensNoAppRoute(t *testing.T) {
	app, _, victim, _ := web_bearer_two_users(t)
	user := &User{UID: "bearer-user"}
	password := password_mint(user, "account-1", "fediverse", "Phone")
	if password == "" {
		t.Fatal("could not mint a password")
	}
	// A sign-in by another network's client, stored against the app as well,
	// so only its kind tells it apart.
	signin := token_generate()
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind) values (?, 'bearer-user', ?, 'client', '[]', '', '', ?, 0, ?)", token_hash(signin), app.id, now(), token_signin)

	// Control: the app's own token opens the action, DAV and git, and reads
	// /_/identity.
	if status, body := web_bearer_target(t, app, "", "Bearer "+victim["api"], "GET", "-/private"); status != http.StatusOK || !strings.Contains(body, `"signed":true`) {
		t.Fatalf("control: the app's own token got %d %s", status, body)
	}
	if dav_token_user(victim["api"], app, &AppAction{}) == nil {
		t.Fatal("control: the app's own token did not open its DAV route")
	}
	if git_basic(t, app, victim["api"]) == nil {
		t.Fatal("control: the app's own token did not open git")
	}
	if code, _ := identity_request(t, "", "Bearer "+victim["api"]); code != http.StatusOK {
		t.Fatalf("control: the app's own token read /_/identity with %d", code)
	}

	for name, token := range map[string]string{"minted password": password, "sign-in": signin} {
		if status, body := web_bearer_target(t, app, "", "Bearer "+token, "GET", "-/private"); status != http.StatusUnauthorized {
			t.Errorf("THE POINT: a %s as the bearer got %d %s, want 401", name, status, body)
		}
		if status, body := web_bearer_target(t, app, "", "", "GET", "-/private?token="+token); status != http.StatusUnauthorized {
			t.Errorf("THE POINT: a %s in the URL got %d %s, want 401", name, status, body)
		}
		if _, body := web_bearer_target(t, app, "", "Bearer "+token, "GET", "-/open"); !strings.Contains(body, `"signed":false`) {
			t.Errorf("THE POINT: a public action ran as the user a %s names: %s", name, body)
		}
		if dav_token_user(token, app, &AppAction{}) != nil {
			t.Errorf("THE POINT: a %s opened the app's DAV route", name)
		}
		if git_basic(t, app, token) != nil {
			t.Errorf("THE POINT: a %s opened git", name)
		}
		if code, _ := identity_request(t, "", "Bearer "+token); code != http.StatusUnauthorized {
			t.Errorf("THE POINT: a %s read /_/identity with %d", name, code)
		}
	}
	// The engine that accepts it still reads it.
	if token_lookup(password) == nil {
		t.Error("a minted password is no longer a token at all")
	}
}

// mochi.token.user, scope and validate answer for the calling app's own
// token, and for no token of another kind even stored under the app: an app
// holding a minted password's or a sign-in's plaintext learns nothing of it.
// Inspecting records no use.
func TestTokenIntrospectionRefusesOtherKinds(t *testing.T) {
	app, _, victim, _ := web_bearer_two_users(t)
	others := map[string]string{"minted password": token_generate(), "sign-in": token_generate()}
	for name, token := range others {
		kind := token_password
		if name == "sign-in" {
			kind = token_signin
		}
		db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind) values (?, 'bearer-user', ?, 'other', '[]', '', '', ?, 0, ?)", token_hash(token), app.id, now(), kind)
	}
	thread := &sl.Thread{}
	thread.SetLocal("app", app)
	introspect := func(token string) (sl.Value, sl.Value, sl.Value) {
		t.Helper()
		user, err := api_token_user(thread, sl.NewBuiltin("mochi.token.user", nil), sl.Tuple{sl.String(token)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		scope, err := api_token_scope(thread, sl.NewBuiltin("mochi.token.scope", nil), sl.Tuple{sl.String(token), sl.String("anything")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		validate, err := api_token_validate(thread, sl.NewBuiltin("mochi.token.validate", nil), sl.Tuple{sl.String(token)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return user, scope, validate
	}

	if user, scope, validate := introspect(victim["api"]); user != sl.String("bearer-user") || scope != sl.True || validate == sl.None {
		t.Fatalf("CONTROL: the app's own token introspects as %v, %v, %v", user, scope, validate)
	}
	for name, token := range others {
		if user, scope, validate := introspect(token); user != sl.None || scope != sl.False || validate != sl.None {
			t.Errorf("THE POINT: a %s stored under the app introspects as %v, %v, %v; want None, False, None", name, user, scope, validate)
		}
	}
	if used := token_useds("bearer-user")[token_hash(victim["api"])]; used != 0 {
		t.Errorf("inspecting the app's token recorded a use at %d", used)
	}
}

// A minted password is kept under no app, as a sign-in is: the minting app's
// own list does not show it, and the account's Sessions page lists it and
// revokes it under the permission that revokes sessions.
func TestMintedPasswordIsKeptUnderNoApp(t *testing.T) {
	app, _, _, _ := web_bearer_two_users(t)
	user := &User{UID: "bearer-user"}
	password := password_mint(user, "account-1", "fediverse", "Phone")
	hash := token_hash(password)
	if row, _ := db_open("db/users.db").row("select app from tokens where hash=?", hash); row == nil || as_string(row["app"]) != "" {
		t.Fatalf("THE POINT: a minted password is stored under app %v, want none", row)
	}
	listed := func(rows []map[string]any) bool {
		for _, row := range rows {
			if row["hash"] == hash {
				return true
			}
		}
		return false
	}
	if listed(token_list(user.UID, app.id, "")) {
		t.Error("THE POINT: the password is among the app's own tokens")
	}
	if !listed(token_list_kind(user, token_password)) {
		t.Fatal("THE POINT: the account's Sessions page does not list the password")
	}

	thread := &sl.Thread{}
	thread.SetLocal("user", user)
	thread.SetLocal("app", app)
	db := db_user(user, "user")
	db.permissions_setup()
	db.permissions_upsert(app.id, "user/sessions/write", "", 1)
	db.close()
	if deleted, err := api_token_delete(thread, sl.NewBuiltin("mochi.token.delete", nil), sl.Tuple{sl.String(hash)}, nil); err != nil || deleted != sl.True {
		t.Errorf("THE POINT: the Sessions page could not revoke the password: %v %v", deleted, err)
	}
	if found, _ := db_open("db/users.db").exists("select 1 from tokens where hash=?", hash); found {
		t.Error("the revoked password is still held")
	}
}

// git_basic authenticates a git request carrying token as its password.
func git_basic(t *testing.T, app *App, token string) *User {
	t.Helper()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/bearertest/repository/info/refs", nil)
	c.Request.SetBasicAuth("none", token)
	return git_authenticate(c, app, nil)
}

// TestGitTokenBoundToItsRepository is #464's core half: the clone token a
// repository's page mints was valid for every repository its user may reach,
// so the one pasted into one project's CI cloned and pushed all the others. A
// token minted for one repository opens that one, by id or fingerprint, and
// no other; one bound to no entity still opens every repository.
func TestGitTokenBoundToItsRepository(t *testing.T) {
	app, _, _, _ := web_bearer_two_users(t)
	user := &User{UID: "bearer-user"}
	repository := &Entity{ID: "repository-one", Fingerprint: fingerprint("repository-one")}
	other := &Entity{ID: "repository-two", Fingerprint: fingerprint("repository-two")}
	authenticate := func(token string, e *Entity) *User {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/repositories/repository/git/info/refs", nil)
		c.Request.SetBasicAuth("none", token)
		return git_authenticate(c, app, e)
	}

	bound := token_create(user.UID, app.id, "clone", []string{"git"}, now()+3600, ":repository/git/*path", repository.ID)
	if authenticate(bound, repository) == nil {
		t.Fatal("CONTROL: a token was refused for the repository it was minted for")
	}
	if authenticate(bound, &Entity{ID: "other-spelling", Fingerprint: repository.ID}) == nil {
		t.Error("a token was refused for its repository named by the other identifier")
	}
	if authenticate(bound, other) != nil {
		t.Error("THE POINT: a token minted for one repository opened another")
	}
	if authenticate(bound, nil) != nil {
		t.Error("a token minted for one repository opened a request naming none")
	}

	unbound := token_create(user.UID, app.id, "clone", []string{"git"}, 0, ":repository/git/*path", "")
	if authenticate(unbound, other) == nil {
		t.Error("a token bound to no repository no longer opens every repository")
	}

	expired := token_create(user.UID, app.id, "clone", []string{"git"}, now()-1, ":repository/git/*path", repository.ID)
	if authenticate(expired, repository) != nil {
		t.Error("an expired clone token still opened its repository")
	}
}

// The asset token is honoured only where a caller reads its purpose: every
// core route that verifies a bearer refuses it, and no session is credited
// to it.
func TestCoreRoutesRefuseAnAssetToken(t *testing.T) {
	app, _, session := web_bearer_env(t)
	stored := session_hash(session)
	asset := auth_create_asset_token("bearer-user", stored, app.id)
	ordinary := auth_create_app_token("bearer-user", stored, app.id)
	if asset == "" || ordinary == "" {
		t.Fatal("could not mint the tokens")
	}

	if uid, _, err := jwt_verify(ordinary); err != nil || uid != "bearer-user" {
		t.Fatalf("control: an app token verifies as %q: %v", uid, err)
	}
	if _, _, err := jwt_verify(asset); err == nil {
		t.Error("THE POINT: jwt_verify accepted an asset token")
	}
	if claims, err := jwt_verify_claims(asset); err != nil || claims.Purpose != token_purpose_asset {
		t.Errorf("the purpose-judging form no longer reads an asset token: %v", err)
	}

	if code, _ := identity_request(t, "", "Bearer "+ordinary); code != http.StatusOK {
		t.Fatalf("control: an app token read /_/identity with %d", code)
	}
	if code, _ := identity_request(t, "", "Bearer "+asset); code != http.StatusUnauthorized {
		t.Errorf("THE POINT: an asset token read /_/identity with %d", code)
	}

	identity := func(token string) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/_/identity", strings.NewReader(`{"name":"Someone"}`))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Authorization", "Bearer "+token)
		web_login_identity(c)
		return w.Code
	}
	// The account has its identity, so a caller it accepts is told so.
	if code := identity(ordinary); code != http.StatusConflict {
		t.Fatalf("control: an app token creating an identity got %d", code)
	}
	if code := identity(asset); code != http.StatusUnauthorized {
		t.Errorf("THE POINT: an asset token creating an identity got %d", code)
	}

	held := func(token string) (string, string) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/", nil)
		c.Request.Header.Set("Authorization", "Bearer "+token)
		return web_session(c), web_session_held(c, &User{UID: "bearer-user"})
	}
	if session, owned := held(ordinary); session != stored || owned != stored {
		t.Fatalf("control: an app token's session is %q and %q, want %q", session, owned, stored)
	}
	if session, owned := held(asset); session != "" || owned != "" {
		t.Errorf("THE POINT: an asset token is credited with the session %q and %q", session, owned)
	}

	exchange := func(token string) (int, string) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/_/auth/oauth/exchange", nil)
		c.Request.Header.Set("Authorization", "Bearer "+token)
		oauth_exchange_link(c, map[string]any{"user": "bearer-user", "provider": "github", "profile": map[string]any{"subject": ""}})
		return w.Code, w.Body.String()
	}
	// Past the bearer, a profile with no subject is a server error.
	if code, body := exchange(ordinary); code != http.StatusInternalServerError {
		t.Fatalf("control: an app token at a link's exchange got %d %s", code, body)
	}
	if code, body := exchange(asset); code != http.StatusForbidden || !strings.Contains(body, "link_user_mismatch") {
		t.Errorf("THE POINT: an asset token at a link's exchange got %d %s", code, body)
	}
}

// Beginning a link from the settings frame proves the user with its bearer,
// which an asset token is not.
func TestOauthLinkBeginRefusesAnAssetToken(t *testing.T) {
	oauth_binding_setup(t)
	session := session_hash(login_create("u-link", "", "", ""))
	begin := func(token string) (int, string) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/_/auth/oauth/github/begin", strings.NewReader(`{"link":true}`))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Authorization", "Bearer "+token)
		c.Params = gin.Params{{Key: "provider", Value: "github"}}
		web_oauth_begin(c)
		return w.Code, w.Body.String()
	}
	// The user proved, a link still needs a step-up.
	if code, body := begin(auth_create_app_token("u-link", session, "settings")); code != http.StatusForbidden || !strings.Contains(body, "reauthentication_required") {
		t.Fatalf("control: an app token began a link with %d %s", code, body)
	}
	if code, body := begin(auth_create_asset_token("u-link", session, "settings")); code != http.StatusUnauthorized {
		t.Errorf("THE POINT: an asset token began a link with %d %s", code, body)
	}
}

// mochi.token.validate and a.token answer when the token was last used, which
// lives in sessions.db's accesses.
func TestTokenValidateAnswersTheLastUse(t *testing.T) {
	app, _, victim, _ := web_bearer_two_users(t)
	thread := &sl.Thread{}
	thread.SetLocal("app", app)
	fn := sl.NewBuiltin("mochi.token.validate", api_token_validate)
	used := func() int64 {
		t.Helper()
		value, err := api_token_validate(thread, fn, sl.Tuple{sl.String(victim["api"])}, nil)
		if err != nil {
			t.Fatal(err)
		}
		answer, ok := value.(*sl.Dict)
		if !ok {
			t.Fatalf("mochi.token.validate answered %v", value)
		}
		field, _, _ := answer.Get(sl.String("used"))
		number, ok := field.(sl.Int)
		if !ok {
			t.Fatalf("mochi.token.validate's used is %v", field)
		}
		seconds, _ := number.Int64()
		return seconds
	}
	if got := used(); got != 0 {
		t.Errorf("a token never used was last used at %d", got)
	}
	if token_validate(victim["api"]) == nil {
		t.Fatal("control: the app's own token does not validate")
	}
	recorded := token_useds("bearer-user")[token_hash(victim["api"])]
	if recorded == 0 {
		t.Fatal("control: the use was not recorded")
	}
	if got := used(); got != recorded {
		t.Errorf("THE POINT: mochi.token.validate answers %d, want the recorded use %d", got, recorded)
	}

	// The action's own token: the request is a use of it.
	_, body := web_bearer_target(t, token_used_app(t), "", "Bearer "+victim["api"], "GET", "-/used")
	var answer struct {
		Used int64 `json:"used"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		t.Fatalf("a.token answered %s", body)
	}
	if recorded := token_useds("bearer-user")[token_hash(victim["api"])]; recorded == 0 || answer.Used != recorded {
		t.Errorf("THE POINT: a.token answered %d, want the recorded use %d", answer.Used, recorded)
	}
}

// token_used_app is the bearer tests' app with one action, answering when the
// token it was called with was last used.
func token_used_app(t *testing.T) *App {
	t.Helper()
	star := filepath.Join(t.TempDir(), "used.star")
	if err := os.WriteFile(star, []byte("def action_used(a):\n    return {\"used\": a.token[\"used\"] if a.token else 0}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	av := &AppVersion{Version: "1.0", Execute: []string{star}, Actions: map[string]AppAction{
		"-/used": {Function: "action_used", Read: true},
	}}
	av.Architecture.Engine = "starlark"
	app := &App{id: "bearertest", internal: av}
	av.app = app
	return app
}

// An account with no identity yet loads no page but the one that names it:
// served outside the shell, any app's page would run beside its session
// cookie. The login app, whose pages and core routes make the identity,
// stays reachable, and no app's token is minted for the account meanwhile.
func TestAccountWithNoIdentityIsSentToName(t *testing.T) {
	r, session, _ := session_request_env(t)
	db_open("db/users.db").exec("delete from entities where user='bearer-user' and class='person'")
	identity := app_login_route("identity")

	navigate := func(path, destination string) *httptest.ResponseRecorder {
		request := httptest.NewRequest("GET", path, nil)
		request.Header.Set("Accept", "text/html")
		request.Header.Set("Sec-Fetch-Dest", destination)
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request)
		return w
	}
	for _, test := range []struct{ path, destination string }{
		{"/bearertest/", "document"},
		{"/bearertest/", "iframe"},
		{"/bearertest/-/open", "document"},
		{"/", "document"},
	} {
		if w := navigate(test.path, test.destination); w.Code != http.StatusFound || w.Header().Get("Location") != identity {
			t.Errorf("THE POINT: a navigation to %s (%s) answered %d %q, want the identity page", test.path, test.destination, w.Code, w.Header().Get("Location"))
		}
	}
	// The login app's own pages are not sent there again.
	if w := navigate(identity, "document"); w.Header().Get("Location") == identity {
		t.Error("the identity page redirects to itself")
	}
	// A fetch is not a navigation: it is answered, as before, by the action.
	request := httptest.NewRequest("GET", "/bearertest/-/open", nil)
	request.Header.Set("Accept", "application/json")
	request.AddCookie(&http.Cookie{Name: "session", Value: session})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, request)
	if w.Code == http.StatusFound {
		t.Errorf("a fetch was redirected to %q", w.Header().Get("Location"))
	}

	token := func() int {
		gin.SetMode(gin.TestMode)
		engine := gin.New()
		engine.POST("/_/token", web_shell_token)
		request := httptest.NewRequest("POST", "/_/token", strings.NewReader(`{"app":"bearertest"}`))
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, request)
		return w.Code
	}
	if code := token(); code != http.StatusForbidden {
		t.Errorf("THE POINT: an account with no identity was minted a token: %d", code)
	}
	// Control: once named, the same session navigates and is minted tokens.
	db_open("db/users.db").exec("insert into entities (id, fingerprint, user, class, name, privacy) values (?, ?, 'bearer-user', 'person', 'Named', 'private')", test_entity_id('n'), fingerprint(test_entity_id('n')))
	if w := navigate("/bearertest/", "iframe"); w.Code == http.StatusFound {
		t.Errorf("control: a named account was redirected to %q", w.Header().Get("Location"))
	}
	if code := token(); code != http.StatusOK {
		t.Errorf("control: a named account's token mint answered %d", code)
	}
}
