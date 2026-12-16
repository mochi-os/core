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
	"crypto/tls"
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
	cookie := login_create("bearer-user", "", "", "")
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
	later := login_create("bearer-user", "", "", "")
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
	later := login_create("bearer-user", "", "", "")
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

// TestFrameHTMLIsNotStored: each frame's address carries a secret of its
// own, so a stored copy of a frame's page could serve no other frame and only
// keeps the secret on disk: the page is answered no-store with caching on. An
// app's page served as the top window keeps its short private cache.
func TestFrameHTMLIsNotStored(t *testing.T) {
	r, session, _ := session_request_env(t)
	for _, c := range []struct{ name, destination string }{
		{"a frame the browser names", "iframe"},
		{"a frame known by its address", ""},
	} {
		request := httptest.NewRequest("GET", "/bearertest/?_shell=1&_frame=0123456789abcdef0123456789abcdef", nil)
		request.Header.Set("Accept", "text/html")
		if c.destination != "" {
			request.Header.Set("Sec-Fetch-Dest", c.destination)
		}
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request)
		if w.Code != http.StatusOK {
			t.Fatalf("CONTROL: %s answered %d %s", c.name, w.Code, w.Body.String())
		}
		if got := w.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("THE POINT: %s answered Cache-Control %q, want no-store", c.name, got)
		}
	}

	app := app_by_id("bearertest")
	w := httptest.NewRecorder()
	top, _ := gin.CreateTestContext(w)
	top.Request = httptest.NewRequest("GET", "/bearertest/", nil)
	web_serve_html(top, app, app.internal, &AppAction{File: "index.html"}, nil, filepath.Join(app.internal.base, "index.html"))
	if got := w.Header().Get("Cache-Control"); w.Code != http.StatusOK || got != "private, max-age=60" {
		t.Errorf("CONTROL: the top window's page answered %d with Cache-Control %q, want private, max-age=60", w.Code, got)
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

// cookie_request makes a gin context for a request from a browser (with fetch
// metadata) or a native client (without), carrying the cookies given.
func cookie_request(t *testing.T, browser bool, cookies ...*http.Cookie) (*gin.Context, *httptest.ResponseRecorder) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/", nil)
	if browser {
		c.Request.Header.Set("Sec-Fetch-Site", "same-origin")
	}
	for _, cookie := range cookies {
		c.Request.AddCookie(cookie)
	}
	return c, w
}

// cookie_secure serves the rest of the test over HTTPS, as a server with a
// domain does.
func cookie_secure(t *testing.T, secure bool) {
	t.Helper()
	previous := web_https
	web_https = secure
	t.Cleanup(func() { web_https = previous })
}

// cookies_set lists the Set-Cookie lines of a response by cookie name.
func cookies_set(w *httptest.ResponseRecorder) map[string][]*http.Cookie {
	set := map[string][]*http.Cookie{}
	for _, cookie := range w.Result().Cookies() {
		set[cookie.Name] = append(set[cookie.Name], cookie)
	}
	return set
}

// A browser's secure request gets every credential as __Host-<name>, Secure,
// at Path=/ and with no Domain, which no other host can set, and its plain
// name expired; a native client and a plain-HTTP server keep the plain name.
func TestCredentialCookiesPrefixedForBrowsers(t *testing.T) {
	cookie_secure(t, true)
	for _, name := range []string{"session", "login_partial", oauth_binding_cookie, network_login_cookie} {
		c, w := cookie_request(t, true)
		web_cookie_write(c, name, "value-"+name, 600)
		set := cookies_set(w)
		prefixed := set["__Host-"+name]
		if len(prefixed) != 1 || prefixed[0].Value != "value-"+name || !prefixed[0].Secure || !prefixed[0].HttpOnly || prefixed[0].Path != "/" || prefixed[0].Domain != "" || prefixed[0].MaxAge != 600 {
			t.Errorf("THE POINT: a browser's %s was set as %+v, want __Host-%s Secure HttpOnly at / with no Domain", name, prefixed, name)
		}
		if plain := set[name]; len(plain) != 1 || plain[0].MaxAge >= 0 {
			t.Errorf("a browser's %s left its plain name unexpired: %+v", name, plain)
		}

		// A native client keeps the plain name, and any prefixed one is
		// expired, since it would be read first.
		c, w = cookie_request(t, false)
		web_cookie_write(c, name, "native-"+name, 600)
		set = cookies_set(w)
		if plain := set[name]; len(plain) != 1 || plain[0].Value != "native-"+name || !plain[0].Secure {
			t.Errorf("a native client's %s was set as %+v, want its plain name, Secure", name, plain)
		}
		if prefixed := set["__Host-"+name]; len(prefixed) != 1 || prefixed[0].MaxAge >= 0 {
			t.Errorf("a native client's %s left a prefixed one standing: %+v", name, prefixed)
		}

		// Unset clears both names.
		c, w = cookie_request(t, true)
		web_cookie_unset(c, name)
		set = cookies_set(w)
		if len(set[name]) != 1 || set[name][0].MaxAge >= 0 || len(set["__Host-"+name]) != 1 || set["__Host-"+name][0].MaxAge >= 0 {
			t.Errorf("unsetting %s expired %+v, want both names", name, set)
		}
	}

	// The OAuth binding and the pending network identity go through it.
	c, w := cookie_request(t, true)
	oauth_binding_set(c, "binding")
	network_login_set(c, "identity")
	set := cookies_set(w)
	if len(set["__Host-"+oauth_binding_cookie]) != 1 || len(set["__Host-"+network_login_cookie]) != 1 {
		t.Errorf("THE POINT: the ceremonies' cookies were set as %+v, want both prefixed", set)
	}
	c, w = cookie_request(t, true)
	oauth_binding_unset(c)
	network_login_unset(c)
	set = cookies_set(w)
	if len(set["__Host-"+oauth_binding_cookie]) != 1 || len(set["__Host-"+network_login_cookie]) != 1 {
		t.Errorf("the ceremonies' cookies were cleared as %+v, want both prefixed names expired", set)
	}

	// Control: a cookie that is no credential keeps its name.
	c, w = cookie_request(t, true)
	web_cookie_set(c, "mochi_other", "x")
	if set := cookies_set(w); len(set["mochi_other"]) != 1 || len(set["__Host-mochi_other"]) != 0 {
		t.Errorf("control: an ordinary cookie was set as %+v", set)
	}

	// Plain HTTP (a dev instance) has no secure origin for the prefix.
	cookie_secure(t, false)
	c, w = cookie_request(t, true)
	web_cookie_set(c, "session", "dev")
	set = cookies_set(w)
	if len(set["session"]) != 1 || set["session"][0].Value != "dev" || set["session"][0].Secure || len(set["__Host-session"]) != 0 {
		t.Errorf("over plain HTTP the session was set as %+v, want the plain name alone", set)
	}
}

// A browser's plain-named credential is one another host under the same
// domain may have tossed: it is read only when it was issued before core
// prefixed them, and is then issued again under the prefixed name, once. A
// native client's is read as before, and a prefixed one always wins.
func TestCredentialCookieTossedBySiblingIgnored(t *testing.T) {
	test_data_directory(t)
	db_create()
	cookie_secure(t, true)
	previous := web_cookie_since.Load()
	t.Cleanup(func() { web_cookie_since.Store(previous) })
	since := now() - 1000
	web_cookie_since.Store(since)
	sessions := db_open("db/sessions.db")

	// A session the browser had before the upgrade.
	old := random_alphanumeric(20)
	sessions.exec("insert into sessions (user, code, secret, expires, created) values ('owner', ?, 'secret', ?, ?)", session_hash(old), now()+86400, since-5000)
	// One made since: in a browser it went out prefixed, so a plain copy of it
	// is the attacker's, tossed with Domain=<parent>.
	tossed := login_create("attacker", "", "", "")

	c, w := cookie_request(t, true, &http.Cookie{Name: "session", Value: old})
	if got := web_cookie_get(c, "session", ""); got != old {
		t.Fatalf("a browser's pre-upgrade session read as %q, want it carried over", got)
	}
	if got := web_cookie_get(c, "session", ""); got != old {
		t.Fatalf("a second read of the pre-upgrade session got %q", got)
	}
	if prefixed := cookies_set(w)["__Host-session"]; len(prefixed) != 1 || prefixed[0].Value != old {
		t.Errorf("the pre-upgrade session was issued again as %+v, want one __Host-session carrying it", prefixed)
	}

	c, w = cookie_request(t, true, &http.Cookie{Name: "session", Value: tossed})
	if got := web_cookie_get(c, "session", ""); got != "" {
		t.Errorf("THE POINT: a plain session made since the upgrade signed a browser in as %q", session_user(got))
	}
	if set := cookies_set(w); len(set) != 0 {
		t.Errorf("THE POINT: the tossed session was issued again: %+v", set)
	}

	// A prefixed session wins over a tossed plain one.
	mine := login_create("owner", "", "", "")
	c, _ = cookie_request(t, true, &http.Cookie{Name: "session", Value: tossed}, &http.Cookie{Name: "__Host-session", Value: mine})
	if got := web_cookie_get(c, "session", ""); got != mine {
		t.Errorf("with both names the browser read %q, want its prefixed session", got)
	}

	// A native client's plain session is its own: no other host reaches its jar.
	c, w = cookie_request(t, false, &http.Cookie{Name: "session", Value: tossed})
	if got := web_cookie_get(c, "session", ""); got != tossed {
		t.Errorf("a native client's session read as %q, want it", got)
	}
	if set := cookies_set(w); len(set) != 0 {
		t.Errorf("a native client's session was issued again: %+v", set)
	}

	// A partial sign-in: one written before the upgrade is carried over, one
	// written since is not.
	partial_create(sessions, "partial-old", "owner", "", "totp", since+200)
	partial_create(sessions, "partial-new", "attacker", "", "totp", now()+300)
	c, _ = cookie_request(t, true, &http.Cookie{Name: "login_partial", Value: "partial-old"})
	if got := web_cookie_get(c, "login_partial", ""); got != "partial-old" {
		t.Errorf("a pre-upgrade partial read as %q", got)
	}
	c, _ = cookie_request(t, true, &http.Cookie{Name: "login_partial", Value: "partial-new"})
	if got := web_cookie_get(c, "login_partial", ""); got != "" {
		t.Errorf("THE POINT: a plain partial written since the upgrade read as %q", got)
	}
	// The prefixed partial reaches the /codes page and the factor checks.
	c, w = cookie_request(t, true, &http.Cookie{Name: "__Host-login_partial", Value: "partial-new"})
	web_auth_partial(c)
	if !strings.Contains(w.Body.String(), `"partial":"partial-new"`) {
		t.Errorf("the /codes page did not read the prefixed partial: %s", w.Body.String())
	}
	c, _ = cookie_request(t, true, &http.Cookie{Name: "__Host-login_partial", Value: "partial-new"})
	if held, _ := partial_held(c, &User{UID: "attacker"}); held != "partial-new" {
		t.Errorf("partial_held did not read the prefixed partial: %q", held)
	}

	// The ceremonies last ten minutes and are never carried over.
	for _, name := range []string{oauth_binding_cookie, network_login_cookie} {
		c, _ = cookie_request(t, true, &http.Cookie{Name: name, Value: "planted"})
		if got := web_cookie_get(c, name, ""); got != "" {
			t.Errorf("THE POINT: a browser's plain %s was read as %q", name, got)
		}
		c, _ = cookie_request(t, true, &http.Cookie{Name: "__Host-" + name, Value: "own"})
		if got := web_cookie_get(c, name, ""); got != "own" {
			t.Errorf("a browser's prefixed %s read as %q", name, got)
		}
	}
}

// TestSignInKeepsItsHost: a session keeps the host it was issued on, as the
// sign-in's request named it, without its port and in lower case; issued on
// a host the server holds no domain for, it makes a whole site another user
// runs on another host of the same site one beside a host people sign in on.
func TestSignInKeepsItsHost(t *testing.T) {
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, methods) values ('u-host', 'host@example.com', 'email')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values ('e-host', '', 'fp-host', 'u-host', 'person', 'Host')")
	domains := db_open("db/domains.db")
	domains.exec("insert into domains (domain, verified, created, updated) values ('blog.example.com', 1, 1, 1)")
	domains.exec("insert into routes (domain, path, method, target, owner, created, updated) values ('blog.example.com', '/', 'app', 'files', 'u-owner', 1, 1)")
	if site_signin("blog.example.com", "u-owner") {
		t.Fatal("CONTROL: the site is beside a sign-in host before anyone signed in")
	}

	sessions := db_open("db/sessions.db")
	sessions.exec("insert into codes (code, username, expires) values ('HOSTCODE', 'host@example.com', ?)", now()+3600)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://Mochi.Example.COM:8080/_/auth/verify", strings.NewReader(`{"code":"HOSTCODE"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	web_login_verify(c)
	if cookie := cookie_named(w, "session"); w.Code != http.StatusOK || cookie == nil || cookie.Value == "" {
		t.Fatalf("CONTROL: the sign-in = %d %s", w.Code, w.Body.String())
	}
	if row, _ := sessions.row("select host from sessions where user='u-host'"); row_string(row, "host") != "mochi.example.com" {
		t.Errorf("THE POINT: the session's host = %q, want mochi.example.com", row_string(row, "host"))
	}
	if !site_signin("blog.example.com", "u-owner") {
		t.Error("THE POINT: the site beside mochi.example.com, where a session was issued, is not taken for one beside a sign-in host")
	}
}

// TestSessionHostOverTLSIsTheServerName: a session issued over TLS keeps the
// name the connection was opened for, not a Host header naming another, so a
// client cannot record a host the certificate's policy never let it reach,
// and only where a domain or a certificate from domains.conf covers it, as a
// resumed connection's name passed no policy; one opened for no name keeps
// none. A plain request's session keeps its Host header, as one through a
// proxy that ends TLS arrives.
func TestSessionHostOverTLSIsTheServerName(t *testing.T) {
	test_data_directory(t)
	db_create("sessions", "domains")
	db_open("db/domains.db").exec("insert into domains (domain, verified, tls, created, updated) values ('row.example.com', 1, 1, 1, 1)")
	original := domains_certs
	domains_certs = map[string]*tls.Certificate{"mochi.example.com": {}}
	t.Cleanup(func() { domains_certs = original })
	cases := []struct {
		user string
		host string
		tls  *tls.ConnectionState
		want string
	}{
		{"u-named", "anything.example.com", &tls.ConnectionState{ServerName: "Mochi.Example.COM"}, "mochi.example.com"},
		{"u-row", "anything.example.com", &tls.ConnectionState{ServerName: "Row.Example.COM"}, "row.example.com"},
		{"u-uncovered", "row.example.com", &tls.ConnectionState{ServerName: "zzz.example.com", DidResume: true}, ""},
		{"u-unnamed", "anything.example.com", &tls.ConnectionState{}, ""},
		{"u-plain", "Blog.Example.COM:8080", nil, "blog.example.com"},
	}
	for _, test := range cases {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/_/auth/verify", nil)
		c.Request.Host, c.Request.TLS = test.host, test.tls
		login_issue(c, test.user)
		row, _ := db_open("db/sessions.db").row("select host from sessions where user=?", test.user)
		if row == nil || row_string(row, "host") != test.want {
			t.Errorf("THE POINT: %s's session, Host %q over %v, keeps host %v, want %q", test.user, test.host, test.tls, row, test.want)
		}
	}
}

// TestSessionOnAnEngineNameSandboxesNoSite: a session issued over TLS opened
// for a name an engine answers under a domain with no row of its own - XMPP's
// room service, rooms.<domain>, and a hosted Bluesky account's handle host -
// or for any other name no row or certificate from domains.conf covers, as a
// resumed connection may carry, keeps no host, so anyone with an account
// cannot sandbox the domain owner's whole site by signing in there. One on a
// host with no row that a certificate from domains.conf covers still
// sandboxes it.
func TestSessionOnAnEngineNameSandboxesNoSite(t *testing.T) {
	create_xmpp_server_env(t)
	domains := setup_domains_test_schema()
	domains.exec("insert or replace into domains (domain, verified, tls, created, updated) values ('example.com', 1, 1, 1, 1)")
	domains.exec("insert or replace into routes (domain, path, method, target, owner, created, updated) values ('example.com', '/', 'app', 'files', 'u-alice', 1, 1)")
	db_open("db/users.db").exec("delete from handles where user!='u-alice'")
	db_user(user_by_uid("u-alice"), "user").exec("insert or replace into accounts (id, type, label, identifier, data, created, verified) values ('b1', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	site_sessions_forget()
	if site_signin("example.com", "u-alice") {
		t.Fatal("CONTROL: alice's whole site is sandboxed before anyone signed in")
	}
	sign := func(name string) string {
		t.Helper()
		db_open("db/sessions.db").exec("delete from sessions where user='u-bob'")
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/_/auth/verify", nil)
		c.Request.Host = "example.com"
		c.Request.TLS = &tls.ConnectionState{ServerName: name}
		login_issue(c, "u-bob")
		row, _ := db_open("db/sessions.db").row("select host from sessions where user='u-bob'")
		if row == nil {
			t.Fatalf("CONTROL: no session issued over %s", name)
		}
		return row_string(row, "host")
	}
	for _, name := range []string{"rooms.example.com", "alice.example.com"} {
		if d := domain_certified(name); d == nil || d.Domain != "example.com" {
			t.Fatalf("CONTROL: %s is not served a certificate under example.com: %v", name, d)
		}
	}
	// An engine's names under the domain, and a name no row or certificate
	// covers, which a resumed connection may carry past the certificate
	// policy: none is kept, and none sandboxes alice's site.
	for _, name := range []string{"rooms.example.com", "alice.example.com", "zzz.example.com"} {
		if host := sign(name); host != "" {
			t.Errorf("THE POINT: bob's session over %s keeps host %q, want none", name, host)
		}
		if site_signin("example.com", "u-alice") {
			t.Errorf("THE POINT: bob's sign-in over %s sandboxes alice's whole site at example.com", name)
		}
	}
	// A sign-in host with no row that a certificate from domains.conf
	// covers still counts.
	original := domains_certs
	domains_certs = map[string]*tls.Certificate{"mochi.example.com": {}}
	t.Cleanup(func() { domains_certs = original })
	if host := sign("mochi.example.com"); host != "mochi.example.com" {
		t.Errorf("CONTROL: bob's session over mochi.example.com keeps host %q", host)
	}
	if !site_signin("example.com", "u-alice") {
		t.Error("THE POINT: a sign-in over mochi.example.com, a host with no row, does not sandbox alice's whole site")
	}
}

// The moment core began prefixing is recorded once and kept: every later
// start judges by the first.
func TestCredentialCookieStartRecordedOnce(t *testing.T) {
	test_data_directory(t)
	db_create()
	previous := web_cookie_since.Load()
	t.Cleanup(func() { web_cookie_since.Store(previous) })
	web_cookie_start()
	first := web_cookie_since.Load()
	if first <= 0 || first > now() || setting_get("cookie_prefixed", "") != itoa(int(first)) {
		t.Fatalf("the first start recorded %d, setting %q", first, setting_get("cookie_prefixed", ""))
	}
	setting_set("cookie_prefixed", "12345")
	web_cookie_start()
	if got := web_cookie_since.Load(); got != 12345 {
		t.Errorf("a later start judged from %d, want the recorded 12345", got)
	}
}
