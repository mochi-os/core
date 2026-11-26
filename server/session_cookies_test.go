// Mochi server: how a session's cookie is stored, looked up and named.
//
// A session is kept as the hash of its cookie, and every token it signs names
// it by that hash in its readable `kid` header, so a token in an image link
// or an app's frame hands over nothing that signs in. The cookie is looked up
// once per request and set only at sign-in.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// A token's kid is the session as stored, and presented as the session cookie
// it signs nobody in; the cookie itself is stored nowhere.
func TestSessionKidSignsNothingIn(t *testing.T) {
	app, _, _ := web_bearer_env(t)
	cookie := login_create("bearer-user", "", "")
	if found, _ := db_open("db/sessions.db").exists("select 1 from sessions where code=?", cookie); found {
		t.Error("the session cookie is stored as it was handed out")
	}
	token := auth_create_app_token("bearer-user", session_hash(cookie), app.id)
	if token == "" {
		t.Fatal("could not mint a token for the session")
	}
	kid := jwt_session(token)
	if kid != session_hash(cookie) || kid == cookie {
		t.Fatalf("kid = %q, want the stored form of the cookie", kid)
	}

	// Control: the cookie signs in, and its token verifies.
	if user := user_by_login(cookie); user == nil || user.UID != "bearer-user" {
		t.Fatalf("control: the session cookie signs in %v", user)
	}
	if uid, _, err := jwt_verify(token); err != nil || uid != "bearer-user" {
		t.Fatalf("control: the session's token verifies as %q: %v", uid, err)
	}
	// The cookie alone reaches the app-token gate, which needs a token too.
	if status, body := web_bearer_action(t, app, cookie, "", "GET", "-/private"); status != http.StatusForbidden || !strings.Contains(body, "app_token_required") {
		t.Fatalf("control: a request with the cookie got %d %s, want 403 app_token_required", status, body)
	}

	// THE POINT: the kid presented as the cookie is nobody.
	if user := user_by_login(kid); user != nil {
		t.Errorf("THE POINT: a token's kid sent as the session cookie signs in %s", user.UID)
	}
	if status, body := web_bearer_action(t, app, kid, "", "GET", "-/private"); status != http.StatusUnauthorized {
		t.Errorf("THE POINT: a request with the kid as its cookie got %d %s, want 401", status, body)
	}
	// And the cookie is no stored form: nothing is minted under it.
	if minted := auth_create_app_token("bearer-user", cookie, app.id); minted != "" {
		t.Error("a token was minted under the raw cookie")
	}
}

// The schema step stores every session as its cookie's hash, and the step-ups
// bound to one with it: every cookie handed out still signs in, a token
// minted before it no longer verifies, and running it again changes nothing.
func TestSessionUpgradeKeepsCookiesSignedIn(t *testing.T) {
	app, _, _ := web_bearer_env(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	// A session as the server stored it before the step: the cookie itself.
	cookie := random_alphanumeric(20)
	sessions.exec("insert into sessions (user, code, secret, expires, created) values ('bearer-user', ?, 'upgrade-secret-01234567890123456', ?, ?)", cookie, now()+86400, now())
	sessions.exec("insert into reauthentication (id, user, session, methods, expires) values ('proof', 'bearer-user', ?, 'email', ?)", cookie, now()+300)
	before := auth_create_app_token("bearer-user", cookie, app.id)
	if before == "" {
		t.Fatal("could not mint a token under the old session")
	}
	if user_by_login(cookie) != nil {
		t.Fatal("CONTROL: an unhashed session must not be found by its cookie before the step")
	}
	// A session made since, already in its stored form.
	later := login_create("bearer-user", "", "")
	count := func() int64 {
		row, _ := sessions.row("select count(*) as n from sessions")
		return row_int(row, "n")
	}
	held := count()

	db_upgrade_33()
	if user := user_by_login(cookie); user == nil || user.UID != "bearer-user" {
		t.Errorf("THE POINT: after the step the cookie signs in %v, want bearer-user", user)
	}
	if row, _ := sessions.row("select session from reauthentication where id='proof'"); row_string(row, "session") != session_hash(cookie) {
		t.Errorf("the step-up names its session as %q, want the session's stored form", row_string(row, "session"))
	}
	if _, err := jwt_verify_claims(before); err == nil {
		t.Error("a token minted before the step still verifies")
	}
	if fresh := auth_create_app_token("bearer-user", session_hash(cookie), app.id); fresh == "" {
		t.Error("the upgraded session cannot sign a token")
	}

	db_upgrade_33()
	for _, held := range []string{cookie, later} {
		if user := user_by_login(held); user == nil {
			t.Errorf("THE POINT: after the step ran again the cookie %q signs in nobody", held)
		}
	}
	if row, _ := sessions.row("select session from reauthentication where id='proof'"); row_string(row, "session") != session_hash(cookie) {
		t.Error("the step ran again rewrote the step-up's session")
	}
	if row, _ := sessions.row("select count(*) as n from sessions where code=?", session_hash(cookie)); count() != held || row_int(row, "n") != 1 {
		t.Errorf("%d sessions after the step ran twice, want %d, one of them the cookie's", count(), held)
	}
}

// A token minted before cookies were hashed names its session by the cookie
// in its readable kid, and the hashing step kept that cookie signing in: the
// next step ends every session and the step-ups bound to them, and a session
// made after it signs in.
func TestSessionUpgradeEndsTheSessionsTokensDisclosed(t *testing.T) {
	app, _, _ := web_bearer_env(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	cookie := random_alphanumeric(20)
	sessions.exec("insert into sessions (user, code, secret, expires, created) values ('bearer-user', ?, 'upgrade-secret-01234567890123456', ?, ?)", cookie, now()+86400, now())
	sessions.exec("insert into reauthentication (id, user, session, methods, expires) values ('proof', 'bearer-user', ?, 'email', ?)", cookie, now()+300)
	token := auth_create_app_token("bearer-user", cookie, app.id)
	if token == "" {
		t.Fatal("could not mint a token under the old session")
	}
	db_upgrade_33()
	if kid := jwt_session(token); kid != cookie {
		t.Fatalf("CONTROL: the old token's kid is %q, want the cookie", kid)
	}
	if user := user_by_login(jwt_session(token)); user == nil || user.UID != "bearer-user" {
		t.Fatalf("CONTROL: after the hashing step the old token's kid signs in %v, want bearer-user", user)
	}

	db_upgrade_46()
	if user := user_by_login(jwt_session(token)); user != nil {
		t.Errorf("THE POINT: after the step the cookie an old token discloses signs in %s", user.UID)
	}
	if found, _ := sessions.exists("select 1 from reauthentication where id='proof'"); found {
		t.Error("THE POINT: a step-up bound to an ended session survived the step")
	}
	later := login_create("bearer-user", "", "")
	if user := user_by_login(later); user == nil || user.UID != "bearer-user" {
		t.Errorf("a session made after the step signs in %v, want bearer-user", user)
	}

	// A sessions.db with neither table, as a bare install has, is left alone.
	test_bare_directory(t)
	db_upgrade_46()
	db_upgrade_46()
}

// session_request_env serves the bearer tests' Starlark app at its own path
// with a page and a script of its own, counting each lookup of a session
// cookie (each writes sessions.accessed), for a signed-in user whose language
// is French.
func session_request_env(t *testing.T) (*gin.Engine, string, func() int64) {
	t.Helper()
	app, session := web_bearer_caller(t)
	base := t.TempDir()
	if err := os.WriteFile(filepath.Join(base, "index.html"), []byte("<!doctype html><html><head></head><body></body></html>"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "app.js"), []byte("console.log(1)"), 0o600); err != nil {
		t.Fatal(err)
	}
	app.internal.base = base
	app.internal.Paths = []string{app.id}
	app.internal.Actions[""] = AppAction{File: "index.html"}
	app.internal.Actions["-/app.js"] = AppAction{File: "app.js", Public: true}
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{app.id: app}
	apps_lock.Unlock()
	resolution_invalidate()
	ready := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	cache := web_cache
	web_cache = true
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
		resolution_invalidate()
		apps_bootstrap_ready.Store(ready)
		web_cache = cache
	})
	load_core_labels()
	user_preference_set(&User{UID: "bearer-user"}, "language", "fr")

	sessions := db_open("db/sessions.db")
	sessions.exec("create table lookups (at integer not null)")
	sessions.exec("create trigger lookups_counted after update of accessed on sessions begin insert into lookups (at) values (1); end")
	lookups := func() int64 {
		row, _ := sessions.row("select count(*) as n from lookups")
		return row_int(row, "n")
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.NoRoute(web_path)
	return r, session, lookups
}

// session_cookies_set counts the response's Set-Cookie headers for the session.
func session_cookies_set(w *httptest.ResponseRecorder) int {
	n := 0
	for _, value := range w.Result().Header.Values("Set-Cookie") {
		if strings.HasPrefix(value, "session=") {
			n++
		}
	}
	return n
}

// A request looks its session cookie up once, however many steps ask who it
// is, and never sends the cookie back: its expiry was fixed at sign-in. A
// publicly cacheable response carrying the session cookie is what a shared
// cache must never store.
func TestSessionLookedUpOncePerRequest(t *testing.T) {
	r, session, lookups := session_request_env(t)
	cases := []struct {
		name, path, accept, destination string
	}{
		// The detour, the shell test and the shell page each ask.
		{"a navigation the shell answers", "/bearertest/", "text/html", "document"},
		// web_path, web_action and the page itself each ask.
		{"the app's page in the shell's frame", "/bearertest/", "text/html", "iframe"},
		{"a script given a public cache policy", "/bearertest/-/app.js", "*/*", "script"},
	}
	for _, test := range cases {
		before := lookups()
		request := httptest.NewRequest("GET", test.path, nil)
		request.Header.Set("Accept", test.accept)
		request.Header.Set("Sec-Fetch-Dest", test.destination)
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request)
		if looked := lookups() - before; looked != 1 {
			t.Errorf("THE POINT: %s looked the session up %d times, want once (%d)", test.name, looked, w.Code)
		}
		if set := session_cookies_set(w); set != 0 {
			t.Errorf("THE POINT: %s set the session cookie %d times, want none (%q)", test.name, set, w.Header().Get("Cache-Control"))
		}
		if test.destination == "script" && !strings.Contains(w.Header().Get("Cache-Control"), "public") {
			t.Errorf("control: the script answered %d with Cache-Control %q, want a public policy", w.Code, w.Header().Get("Cache-Control"))
		}
	}
}

// Core's own refusals answer in the signed-in user's language, not the
// browser's: by the session cookie, and by a token, which is all a request
// from the shell's frame carries.
func TestCoreRefusalsAnswerInTheUsersLanguage(t *testing.T) {
	r, session, _ := session_request_env(t)

	// The shell page, with no menu installed, answers that it is unavailable.
	request := httptest.NewRequest("GET", "/bearertest/", nil)
	request.Header.Set("Accept", "text/html")
	request.Header.Set("Accept-Language", "en")
	request.Header.Set("Sec-Fetch-Dest", "document")
	request.AddCookie(&http.Cookie{Name: "session", Value: session})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, request)
	if want := resolve_core_label("fr", "errors.shell_unavailable", nil); w.Code != http.StatusInternalServerError || w.Body.String() != want {
		t.Errorf("THE POINT: the cookie's user was told %d %q, want %q", w.Code, w.Body.String(), want)
	}

	// An asset token reads and nothing else: a POST with one is refused.
	asset := auth_create_asset_token("bearer-user", session_hash(session), "bearertest")
	request = httptest.NewRequest("POST", "/bearertest/-/picture", nil)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Accept-Language", "en")
	request.Header.Set("Authorization", "Bearer "+asset)
	w = httptest.NewRecorder()
	r.ServeHTTP(w, request)
	want := resolve_core_label("fr", "errors.access_denied", nil)
	if want == resolve_core_label("en", "errors.access_denied", nil) {
		t.Fatal("CONTROL: the French label is the English one")
	}
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), want) {
		t.Errorf("THE POINT: the token's user was told %d %s, want %q", w.Code, w.Body.String(), want)
	}
}
