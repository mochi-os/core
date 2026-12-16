// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"github.com/gin-gonic/gin"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// oauth_binding_setup creates the tables the OAuth begin and callback handlers
// touch, two users, and a configured github provider. github's endpoints are
// static, so no ceremony here needs the network.
func oauth_binding_setup(t *testing.T) {
	create_test_users_db(t)

	sessions := db_open("db/sessions.db")
	sessions.exec("create table sessions (user text not null, code text not null primary key, secret text not null, expires integer not null, created integer not null, accessed integer not null, address text not null default '', agent text not null default '', host text not null default '')")
	sessions.exec("create table ceremonies (id text primary key, type text not null, user text not null default '', challenge blob not null, data text not null default '', expires integer not null)")
	sessions.exec("create table reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	sessions.exec("create table verifications (oauth integer not null, user text not null, last integer not null, primary key (oauth, user))")
	sessions.exec("create table failures (user text primary key, count integer not null default 0, updated integer not null)")
	sessions.exec("create table lockouts (user text primary key, count integer not null default 0, trips integer not null default 0, expires integer not null default 0, updated integer not null)")
	db_open("db/settings.db").exec("create table settings (name text primary key, value text not null default '')")

	users := db_open("db/users.db")
	users.exec("create table entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	users.exec("insert into users (uid, username, methods) values ('u-link', 'link@example.com', 'email')")
	users.exec("insert into users (uid, username, methods) values ('u-other', 'other@example.com', 'email')")
	// user_by_uid, which the Bearer path at /begin goes through, returns nil
	// for a user with no person entity.
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values ('e-link', '', 'fp-link', 'u-link', 'person', 'Link')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values ('e-other', '', 'fp-other', 'u-other', 'person', 'Other')")

	setting_set("oauth_github_client_id", "test-client")
	setting_set("oauth_github_client_secret", "test-secret")
}

// oauth_served_domain makes a host a domain the server serves, laying
// domains.db's table where the test has none.
func oauth_served_domain(host string) {
	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null, automatic integer not null default 0)")
	domains.exec("insert or ignore into domains (domain, verified, created, updated) values (?, 1, 1, 1)", host)
}

// oauth_begin_request drives POST /_/auth/oauth/github/begin and returns the
// recorder, so the caller can read both the body and any cookie set.
func oauth_begin_request(session string, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/oauth/github/begin", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	if session != "" {
		c.Request.AddCookie(&http.Cookie{Name: "session", Value: session})
	}
	c.Params = gin.Params{{Key: "provider", Value: "github"}}
	web_oauth_begin(c)
	return w
}

// oauth_binding_from_response returns the binding cookie a /begin response
// set, or nil.
func oauth_binding_from_response(w *httptest.ResponseRecorder) *http.Cookie {
	for _, cookie := range w.Result().Cookies() {
		if cookie.Name == oauth_binding_cookie {
			return cookie
		}
	}
	return nil
}

// oauth_only_ceremony returns the id and stored state of the single oauth
// ceremony row, failing the test if there is not exactly one.
func oauth_only_ceremony(t *testing.T) (string, oauth_state) {
	t.Helper()
	rows, _ := db_open("db/sessions.db").rows("select id, data from ceremonies where type='oauth'")
	if len(rows) != 1 {
		t.Fatalf("ceremony rows = %d, want 1", len(rows))
	}
	var st oauth_state
	if err := json.Unmarshal([]byte(rows[0]["data"].(string)), &st); err != nil {
		t.Fatalf("ceremony data: %v", err)
	}
	return rows[0]["id"].(string), st
}

// oauth_callback_context builds a callback GET carrying the given cookies.
func oauth_callback_context(state string, cookies ...*http.Cookie) (*gin.Context, *httptest.ResponseRecorder) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback?state="+state+"&code=provider-code", nil)
	for _, cookie := range cookies {
		if cookie != nil {
			c.Request.AddCookie(cookie)
		}
	}
	c.Params = gin.Params{{Key: "provider", Value: "github"}}
	return c, w
}

// TestOauthLoginCeremonyBoundToBrowser: /begin sets a cookie whose value the
// ceremony stores and the callback requires, so a callback URL captured in one
// browser cannot be completed in another.
func TestOauthLoginCeremonyBoundToBrowser(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")

	// /begin sets the cookie and stores its value in the row.
	w := oauth_begin_request("", `{"link":false}`)
	if w.Code != http.StatusOK {
		t.Fatalf("begin: status = %d, want 200", w.Code)
	}
	cookie := oauth_binding_from_response(w)
	if cookie == nil {
		t.Fatal("begin set no binding cookie")
	}
	if cookie.Value == "" || !cookie.HttpOnly || cookie.Path != "/" || cookie.SameSite != http.SameSiteLaxMode {
		t.Errorf("binding cookie = %+v; want a non-empty HttpOnly Lax cookie on /", cookie)
	}
	state, st := oauth_only_ceremony(t)
	if st.Binding == "" || st.Binding != cookie.Value {
		t.Errorf("row binding = %q, cookie = %q; want equal and non-empty", st.Binding, cookie.Value)
	}

	// A callback from a browser without the cookie is refused, and the
	// ceremony is consumed so it cannot be retried in the right browser.
	c, w := oauth_callback_context(state)
	web_oauth_callback(c)
	if w.Code != http.StatusFound || !strings.Contains(w.Header().Get("Location"), "oauth_error=state_invalid") {
		t.Errorf("callback without cookie: status = %d, location = %q; want 302 to state_invalid", w.Code, w.Header().Get("Location"))
	}
	if n, _ := sessions.rows("select 1 from ceremonies where type='oauth'"); len(n) != 0 {
		t.Errorf("callback without cookie left %d ceremonies, want 0 (consumed)", len(n))
	}

	// A callback with a different browser's cookie value is refused too.
	oauth_begin_request("", `{"link":false}`)
	state, _ = oauth_only_ceremony(t)
	c, w = oauth_callback_context(state, &http.Cookie{Name: oauth_binding_cookie, Value: "not-the-value-that-was-set"})
	web_oauth_callback(c)
	if w.Code != http.StatusFound || !strings.Contains(w.Header().Get("Location"), "oauth_error=state_invalid") {
		t.Errorf("callback with wrong cookie: status = %d, location = %q; want 302 to state_invalid", w.Code, w.Header().Get("Location"))
	}

	// The browser that began the ceremony passes the binding check, and the
	// cookie is cleared on the way through. The full handler would go on to
	// exchange the code with the provider, so only the resolution step runs.
	w = oauth_begin_request("", `{"link":false}`)
	cookie = oauth_binding_from_response(w)
	state, _ = oauth_only_ceremony(t)
	c, w = oauth_callback_context(state, cookie)
	resolved, link_user, ok := oauth_callback_ceremony(c, "github", state)
	if !ok || resolved == nil {
		t.Fatalf("callback with the right cookie: rejected (location %q)", w.Header().Get("Location"))
	}
	if link_user != "" {
		t.Errorf("login ceremony resolved link_user = %q, want empty", link_user)
	}
	if resolved.Binding != cookie.Value {
		t.Errorf("resolved binding = %q, want %q", resolved.Binding, cookie.Value)
	}
	cleared := oauth_binding_from_response(w)
	if cleared == nil || cleared.Value != "" || cleared.MaxAge >= 0 {
		t.Errorf("binding cookie after callback = %+v; want cleared", cleared)
	}
	if n, _ := sessions.rows("select 1 from ceremonies where type='oauth'"); len(n) != 0 {
		t.Errorf("accepted callback left %d ceremonies, want 0 (consumed)", len(n))
	}
}

// TestOauthLinkCeremonyBoundToSession: the callback must carry the session of
// the user who authorised the link. The login cookie would not do - the
// settings app begins the link from the sandboxed iframe, which cannot set one.
func TestOauthLinkCeremonyBoundToSession(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")

	link_session := login_create("u-link", "", "", "")
	other_session := login_create("u-other", "", "", "")

	begin := func() (string, *http.Cookie) {
		t.Helper()
		proof := uid()
		sessions.exec("insert into reauthentication (id, user, session, methods, expires) values (?, 'u-link', ?, 'email', ?)", proof, session_hash(link_session), now()+300)
		w := oauth_begin_request(link_session, `{"link":true,"token":"`+proof+`"}`)
		if w.Code != http.StatusOK {
			t.Fatalf("begin link: status = %d, want 200", w.Code)
		}
		state, st := oauth_only_ceremony(t)
		if st.Binding != "" {
			t.Errorf("link ceremony carries a browser binding %q; the session is its binding", st.Binding)
		}
		return state, oauth_binding_from_response(w)
	}

	// No session at the callback: refused and consumed.
	state, cookie := begin()
	if cookie != nil {
		t.Errorf("begin link set a binding cookie; it cannot reach the sandboxed caller and is not the binding")
	}
	c, w := oauth_callback_context(state)
	if _, _, ok := oauth_callback_ceremony(c, "github", state); ok {
		t.Error("link callback with no session was accepted")
	}
	if !strings.Contains(w.Header().Get("Location"), "oauth_error=state_invalid") {
		t.Errorf("link callback with no session: location = %q, want state_invalid", w.Header().Get("Location"))
	}
	if n, _ := sessions.rows("select 1 from ceremonies where type='oauth'"); len(n) != 0 {
		t.Errorf("refused link callback left %d ceremonies, want 0", len(n))
	}

	// Somebody else's session: refused. This is the victim's browser.
	state, _ = begin()
	c, _ = oauth_callback_context(state, &http.Cookie{Name: "session", Value: other_session})
	if _, _, ok := oauth_callback_ceremony(c, "github", state); ok {
		t.Error("link callback with another user's session was accepted")
	}

	// The authorising user's session: accepted, and the row's user comes back
	// for oauth_link to attach the identity to.
	state, _ = begin()
	c, _ = oauth_callback_context(state, &http.Cookie{Name: "session", Value: link_session})
	_, link_user, ok := oauth_callback_ceremony(c, "github", state)
	if !ok {
		t.Fatal("link callback with the authorising session was rejected")
	}
	if link_user != "u-link" {
		t.Errorf("link_user = %q, want u-link", link_user)
	}
}

// TestOauthLinkBuiltin: mochi.user.oauth.link is how the sandboxed settings
// app links a provider, since its requests reach /begin as cross-site. It
// starts the ceremony a link through /begin does - the user's, bound at the
// callback to their session, with no browser binding - and answers None for
// a provider that is not set up.
func TestOauthLinkBuiltin(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	link_session := login_create("u-link", "", "", "")

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/settings/-/user/account/oauth/link", nil)
	c.Request.Header.Set("Sec-Fetch-Site", "cross-site")
	thread := create_test_thread(&User{UID: "u-link", Username: "link@example.com"}, create_internal_app("settings"))
	thread.SetLocal("action", &Action{web: c})
	link := sl.NewBuiltin("mochi.user.oauth.link", api_user_oauth_link)

	got, err := api_user_oauth_link(thread, link, sl.Tuple{sl.String("google")}, nil)
	if err != nil {
		t.Fatalf("unconfigured provider: %v", err)
	}
	if got != sl.None {
		t.Errorf("unconfigured provider answered %v, want None", got)
	}
	if n, _ := sessions.rows("select 1 from ceremonies"); len(n) != 0 {
		t.Errorf("unconfigured provider started %d ceremonies, want 0", len(n))
	}

	got, err = api_user_oauth_link(thread, link, sl.Tuple{sl.String("github")}, []sl.Tuple{{sl.String("target"), sl.String("/settings/user/login")}})
	if err != nil {
		t.Fatalf("link: %v", err)
	}
	answer, ok := got.(*sl.Dict)
	if !ok {
		t.Fatalf("link answered %v, want a dict", got)
	}
	state, st := oauth_only_ceremony(t)
	address, _, _ := answer.Get(sl.String("url"))
	if url, _ := sl.AsString(address); url != "/_/auth/oauth/github/start?state="+state {
		t.Errorf("url = %q, want the start page for this ceremony", url)
	}
	if st.Target != "/settings/user/login" {
		t.Errorf("target = %q, want /settings/user/login", st.Target)
	}
	if st.Binding != "" || st.Mode != "" {
		t.Errorf("binding %q, mode %q: a web link carries neither", st.Binding, st.Mode)
	}
	if row, _ := sessions.row("select user from ceremonies where id=?", state); row == nil || row["user"] != "u-link" {
		t.Errorf("ceremony user = %v, want u-link", row)
	}
	if oauth_binding_from_response(w) != nil {
		t.Error("link set a binding cookie; it cannot reach the sandboxed caller")
	}

	// The provider's callback, in the top window, completes it in the
	// linking user's own session.
	callback, _ := oauth_callback_context(state, &http.Cookie{Name: "session", Value: link_session})
	_, user, ok := oauth_callback_ceremony(callback, "github", state)
	if !ok || user != "u-link" {
		t.Errorf("callback accepted %v for %q, want the link for u-link", ok, user)
	}
}

// TestOauthMobileCeremonyNotBrowserBound: no cookie can tie /begin to the
// system browser, and none is needed - the result is released at /exchange to
// the holder of the PKCE verifier. The callback must pass with no cookie and no
// session.
func TestOauthMobileCeremonyNotBrowserBound(t *testing.T) {
	oauth_binding_setup(t)

	w := oauth_begin_request("", `{"mode":"mobile","scheme":"mochi","challenge":"`+strings.Repeat("c", 43)+`"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("begin mobile: status = %d, want 200", w.Code)
	}
	if cookie := oauth_binding_from_response(w); cookie != nil {
		t.Errorf("mobile begin set a binding cookie %+v; the browser is not the party being bound", cookie)
	}
	state, st := oauth_only_ceremony(t)
	if st.Binding != "" {
		t.Errorf("mobile ceremony carries a browser binding %q", st.Binding)
	}
	c, _ := oauth_callback_context(state)
	resolved, _, ok := oauth_callback_ceremony(c, "github", state)
	if !ok || resolved == nil || resolved.Mode != "mobile" {
		t.Errorf("mobile callback with no cookie or session was rejected")
	}
}

// TestOauthMobileAcceptsOnlyTheMochiScheme: the callback returns to the
// scheme a mobile ceremony names, and any further scheme is one more an
// installed app could claim, so only the Mochi app's own begins one.
func TestOauthMobileAcceptsOnlyTheMochiScheme(t *testing.T) {
	oauth_binding_setup(t)
	challenge := strings.Repeat("c", 43)
	for _, scheme := range []string{"mochi-feeds", "mochi-x", "https", "Mochi", ""} {
		w := oauth_begin_request("", `{"mode":"mobile","scheme":"`+scheme+`","challenge":"`+challenge+`"}`)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "invalid_scheme") {
			t.Errorf("scheme %q: %d %s, want invalid_scheme", scheme, w.Code, w.Body.String())
		}
	}
	if rows, _ := db_open("db/sessions.db").rows("select 1 from ceremonies"); len(rows) != 0 {
		t.Errorf("%d ceremonies stored for refused schemes", len(rows))
	}
	if w := oauth_begin_request("", `{"mode":"mobile","scheme":"mochi","challenge":"`+challenge+`"}`); w.Code != http.StatusOK {
		t.Errorf("the mochi scheme: %d %s, want 200", w.Code, w.Body.String())
	}
}

// TestOauthStepupCeremonyNotSessionBound: the step-up is bound to the account
// being re-proved, and Android's browser holds no session, so the callback must
// pass without one.
func TestOauthStepupCeremonyNotSessionBound(t *testing.T) {
	oauth_binding_setup(t)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/settings/-/user/account/oauth/verify/begin", nil)
	provider := oauth_providers()["github"]
	if _, _, err := oauth_begin_ceremony(c, provider, "github", "u-link", "", "reauthentication", "", "stepup-challenge", "", nil); err != nil {
		t.Fatalf("begin step-up: %v", err)
	}
	if cookie := oauth_binding_from_response(w); cookie != nil {
		t.Errorf("step-up begin set a binding cookie %+v", cookie)
	}
	state, st := oauth_only_ceremony(t)
	if st.Binding != "" {
		t.Errorf("step-up ceremony carries a browser binding %q", st.Binding)
	}
	c, _ = oauth_callback_context(state)
	resolved, link_user, ok := oauth_callback_ceremony(c, "github", state)
	if !ok || resolved == nil || resolved.Mode != "reauthentication" || link_user != "u-link" {
		t.Errorf("step-up callback with no session was rejected (ok=%v link_user=%q)", ok, link_user)
	}
}

// oauth_mobile_link_begin starts a mobile LINK ceremony for u-link and returns
// the ceremony state id and the app's PKCE verifier.
func oauth_mobile_link_begin(t *testing.T, session string) (string, string) {
	t.Helper()
	sessions := db_open("db/sessions.db")
	proof := uid()
	sessions.exec("insert into reauthentication (id, user, session, methods, expires) values (?, 'u-link', ?, 'email', ?)", proof, session_hash(session), now()+300)

	verifier := random_alphanumeric(64)
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])

	token := auth_create_app_token("u-link", session_hash(session), "settings")
	if token == "" {
		t.Fatal("could not mint an app token")
	}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/oauth/github/begin",
		strings.NewReader(`{"link":true,"mode":"mobile","scheme":"mochi","target":"mochi:oauth-link-return","challenge":"`+challenge+`","token":"`+proof+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.Header.Set("Authorization", "Bearer "+token)
	c.Params = gin.Params{{Key: "provider", Value: "github"}}
	web_oauth_begin(c)
	if w.Code != http.StatusOK {
		t.Fatalf("begin mobile link: status = %d, want 200 (%s)", w.Code, w.Body.String())
	}
	state, _ := oauth_only_ceremony(t)
	return state, verifier
}

// oauth_exchange_request drives POST /_/auth/oauth/exchange.
func oauth_exchange_request(code, verifier, bearer string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/oauth/exchange",
		strings.NewReader(`{"code":"`+code+`","verifier":"`+verifier+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		c.Request.Header.Set("Authorization", "Bearer "+bearer)
	}
	web_oauth_exchange(c)
	return w
}

// oauth_linked_owner returns the user a (provider, subject) is linked to.
func oauth_linked_owner(provider, subject string) string {
	row, _ := db_open("db/users.db").row("select user from oauth where provider=? and subject=?", provider, subject)
	if row == nil {
		return ""
	}
	owner, _ := row["user"].(string)
	return owner
}

// TestOauthMobileLinkCompletesInTheApp is the mobile half of the link-hijack
// defence: the callback only stashes the profile and deep-links the app, and
// the link is written at /exchange where the verifier and Bearer prove app and
// user.
func TestOauthMobileLinkCompletesInTheApp(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")

	link_session := login_create("u-link", "", "", "")
	other_session := login_create("u-other", "", "", "")
	link_token := auth_create_app_token("u-link", session_hash(link_session), "settings")
	other_token := auth_create_app_token("u-other", session_hash(other_session), "settings")

	profile := &oauth_profile{Subject: "gh-subject-1", Email: "link@example.com", Verified: true, Name: "Link User"}

	// The callback writes NO link and sends the app a deep link, not a web
	// redirect. This is the browser the attacker would have handed to a victim.
	state, verifier := oauth_mobile_link_begin(t, link_session)
	callback, _ := oauth_callback_context(state)
	st, link_user, ok := oauth_callback_ceremony(callback, "github", state)
	if !ok {
		t.Fatal("mobile link callback was rejected")
	}
	// The routing itself is the security property: reaching the plain link
	// destination is the browser writing a link it cannot authorise.
	if d := oauth_callback_destination(st, link_user); d != oauth_destination_mobile_link {
		t.Fatalf("mobile link ceremony routes to %q, want %q", d, oauth_destination_mobile_link)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_link(c, "github", profile, st, link_user)

	if owner := oauth_linked_owner("github", profile.Subject); owner != "" {
		t.Errorf("the callback wrote the link (owner %q); it must wait for the app's exchange", owner)
	}
	location := w.Header().Get("Location")
	if !strings.HasPrefix(location, "mochi:oauth-link-return?") {
		t.Errorf("callback location = %q, want a mochi:oauth-link-return deep link", location)
	}
	parsed, err := url.Parse(location)
	if err != nil {
		t.Fatalf("callback location: %v", err)
	}
	// Go puts an opaque URI's query in RawQuery, not in Opaque.
	query := parsed.Query()
	code := query.Get("code")
	if code == "" {
		t.Fatal("callback deep link carries no exchange code")
	}
	if query.Get("nonce") == "" {
		t.Error("callback deep link carries no return nonce")
	}

	// Another user's token cannot complete it, even holding the verifier -
	// this is the attack, with the attacker's own app presenting its token.
	if w := oauth_exchange_request(code, verifier, other_token); w.Code != http.StatusForbidden {
		t.Errorf("exchange with another user's token: status = %d, want 403", w.Code)
	}
	if owner := oauth_linked_owner("github", profile.Subject); owner != "" {
		t.Errorf("a refused exchange linked the identity to %q", owner)
	}

	// No token at all is refused too. The exchange row is consumed on the
	// first attempt, so re-stash for each case.
	restash := func() string {
		t.Helper()
		code, err := oauth_mobile_store(st.Challenge, map[string]any{
			"link": true, "user": link_user, "provider": "github",
			"profile": map[string]any{"subject": profile.Subject, "email": profile.Email, "verified": true, "name": profile.Name},
		})
		if err != nil {
			t.Fatalf("restash: %v", err)
		}
		return code
	}
	if w := oauth_exchange_request(restash(), verifier, ""); w.Code != http.StatusUnauthorized {
		t.Errorf("exchange with no token: status = %d, want 401", w.Code)
	}

	// The wrong verifier is refused even with the right token: the app that
	// began the ceremony is a separate claim from the user completing it.
	if w := oauth_exchange_request(restash(), random_alphanumeric(64), link_token); w.Code != http.StatusUnauthorized {
		t.Errorf("exchange with a wrong verifier: status = %d, want 401", w.Code)
	}
	if owner := oauth_linked_owner("github", profile.Subject); owner != "" {
		t.Errorf("a refused exchange linked the identity to %q", owner)
	}

	// The app that began it, acting for the user it names: the link lands.
	w2 := oauth_exchange_request(restash(), verifier, link_token)
	if w2.Code != http.StatusOK {
		t.Fatalf("exchange with the right verifier and token: status = %d, want 200 (%s)", w2.Code, w2.Body.String())
	}
	if owner := oauth_linked_owner("github", profile.Subject); owner != "u-link" {
		t.Errorf("linked owner = %q, want u-link", owner)
	}
	if n, _ := sessions.rows("select 1 from ceremonies where type='oauth_exchange'"); len(n) != 0 {
		t.Errorf("%d exchange rows left, want 0 (single-use)", len(n))
	}
}

// TestOauthMobileLinkRefusesAnotherUsersIdentity: the identity is already
// somebody else's, so the exchange reports the conflict rather than moving it.
func TestOauthMobileLinkRefusesAnotherUsersIdentity(t *testing.T) {
	oauth_binding_setup(t)

	db_open("db/users.db").exec(
		"insert into oauth (user, provider, subject, email, verified, name, created) values ('u-other', 'github', 'gh-taken', '', 1, '', ?)", now())

	link_session := login_create("u-link", "", "", "")
	link_token := auth_create_app_token("u-link", session_hash(link_session), "settings")
	state, verifier := oauth_mobile_link_begin(t, link_session)
	callback, _ := oauth_callback_context(state)
	st, link_user, ok := oauth_callback_ceremony(callback, "github", state)
	if !ok {
		t.Fatal("mobile link callback was rejected")
	}
	code, err := oauth_mobile_store(st.Challenge, map[string]any{
		"link": true, "user": link_user, "provider": "github",
		"profile": map[string]any{"subject": "gh-taken", "email": "", "verified": true, "name": ""},
	})
	if err != nil {
		t.Fatalf("stash: %v", err)
	}
	if w := oauth_exchange_request(code, verifier, link_token); w.Code != http.StatusConflict {
		t.Errorf("exchange for another user's identity: status = %d, want 409", w.Code)
	}
	if owner := oauth_linked_owner("github", "gh-taken"); owner != "u-other" {
		t.Errorf("identity owner = %q, want u-other (unmoved)", owner)
	}
}

// TestOauthCallbackDestinations pins the routing table the callback switches
// on. Each row is a ceremony shape and the completion it must reach; the
// mobile/browser split is what keeps a link the app began from being written
// by a browser that cannot prove who asked for it.
func TestOauthCallbackDestinations(t *testing.T) {
	for _, test := range []struct {
		name      string
		state     oauth_state
		link_user string
		want      string
	}{
		{"web login", oauth_state{}, "", oauth_destination_login},
		{"web link", oauth_state{}, "u-link", oauth_destination_link},
		{"mobile login", oauth_state{Mode: "mobile"}, "", oauth_destination_mobile_login},
		{"mobile link", oauth_state{Mode: "mobile"}, "u-link", oauth_destination_mobile_link},
		{"step-up", oauth_state{Mode: "reauthentication"}, "u-link", oauth_destination_reauthentication},
		{"step-up without a user", oauth_state{Mode: "reauthentication"}, "", oauth_destination_login},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := oauth_callback_destination(&test.state, test.link_user); got != test.want {
				t.Errorf("destination = %q, want %q", got, test.want)
			}
		})
	}
}

// TestOauthReauthenticate covers the popup OAuth step-up gate: a linked
// identity mints a single-use proof keyed by the caller's challenge, an
// unlinked one mints nothing. Also the user-scoped, single-use retrieval
// verify.finish enforces.
func TestOauthReauthenticate(t *testing.T) {
	create_test_users_db(t)

	users := db_open("db/users.db")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	sessions := db_open("db/sessions.db")
	sessions.exec("create table ceremonies (id text primary key, type text not null, user text not null default '', challenge blob not null, data text not null default '', expires integer not null)")
	sessions.exec("create table reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	sessions.exec("create table verifications (oauth integer not null, user text not null, last integer not null, primary key (oauth, user))")

	users.exec("insert into users (uid, username) values ('u-x', 'x@example.com')")
	users.exec("insert into oauth (user, provider, subject, created) values ('u-x', 'google', 'sub-123', 1)")
	user := &User{UID: "u-x", Username: "x@example.com", Methods: "oauth"}

	// The step-up begins in one of u-x's sessions. Another of u-x's sessions,
	// and a cookie naming no live session, are other browsers.
	sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	cookie := login_create("u-x", "", "", "")
	began := session_hash(cookie)
	other := login_create("u-x", "", "", "")
	browser := func(value string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("GET", "/", nil)
		c.Request.AddCookie(&http.Cookie{Name: "session", Value: value})
		return c
	}

	challenge := func(verifier string) string {
		h := sha256.Sum256([]byte(verifier))
		return base64.RawURLEncoding.EncodeToString(h[:])
	}

	// Finished in a browser that does not hold the session that began it,
	// the consent proves nothing: a stolen session could begin a step-up and
	// have its owner, signed in at the provider, open the link.
	for _, value := range []string{other, "s-stranger"} {
		v := random_alphanumeric(64)
		oauth_reauthenticate(browser(value), "google", &oauth_profile{Subject: "sub-123", Email: "x@example.com", Verified: true}, user, &oauth_state{Challenge: challenge(v), Session: began})
		if r, _ := sessions.row("select 1 from ceremonies where challenge=? and type='reauthentication_oauth'", []byte(challenge(v))); r != nil {
			t.Error("THE POINT: a consent finished in another browser stored a proof")
		}
	}
	if found, _ := sessions.exists("select 1 from reauthentication where user='u-x'"); found {
		t.Error("THE POINT: a consent finished in another browser accrued the factor")
	}

	// Linked identity, finished in the browser that began it -> a single-use
	// proof is stored, scoped to the user.
	c := browser(cookie)
	v1 := random_alphanumeric(64)
	oauth_reauthenticate(c, "google", &oauth_profile{Subject: "sub-123", Email: "x@example.com", Verified: true}, user, &oauth_state{Challenge: challenge(v1), Session: began})
	row, _ := sessions.row("select data, user from ceremonies where challenge=? and type='reauthentication_oauth' and expires>?", []byte(challenge(v1)), now())
	if row == nil {
		t.Fatal("linked identity stored no proof")
	}
	if u, _ := row["user"].(string); u != "u-x" {
		t.Errorf("proof user = %q, want u-x", u)
	}
	var res map[string]any
	json.Unmarshal([]byte(row["data"].(string)), &res)
	tok, _ := res["token"].(string)
	if tok == "" {
		t.Errorf("oauth-required user: expected a token, got %v", res)
	}
	// The proof is the session's that began the step-up and no other's.
	if reauthentication_consume(user, session_hash(other), tok) {
		t.Error("THE POINT: the proof can be spent from another of the user's sessions")
	}
	if !reauthentication_consume(user, began, tok) {
		t.Error("THE POINT: the proof cannot be spent from the session that began the step-up")
	}

	// Unlinked provider account -> nothing minted (the stolen-session defence).
	v2 := random_alphanumeric(64)
	oauth_reauthenticate(c, "google", &oauth_profile{Subject: "attacker-sub", Email: "evil@example.com", Verified: true}, user, &oauth_state{Challenge: challenge(v2), Session: began})
	if r, _ := sessions.row("select 1 from ceremonies where challenge=? and type='reauthentication_oauth'", []byte(challenge(v2))); r != nil {
		t.Error("unlinked provider account minted a proof")
	}

	// Retrieval contract (mirrors mochi.user.oauth.verify.finish): user-scoped,
	// single-use. The wrong user cannot read u-x's proof; the right user reads
	// it exactly once.
	get := func(uid, verifier string) bool {
		r, _ := sessions.row("select id from ceremonies where challenge=? and type='reauthentication_oauth' and user=? and expires>?",
			[]byte(challenge(verifier)), uid, now())
		if r == nil {
			return false
		}
		sessions.exec("delete from ceremonies where id=?", as_string(r["id"]))
		return true
	}
	if get("u-other", v1) {
		t.Error("proof readable by the wrong user")
	}
	if !get("u-x", v1) {
		t.Error("owner could not read the proof")
	}
	if get("u-x", v1) {
		t.Error("proof reusable after retrieval")
	}
}

// TestOauthBeginRejectsTheStepupMode. "reauthentication" exempts a ceremony
// from BOTH halves of the browser binding: begin mints no cookie for it and the
// callback check waves it through. It is meant to be minted only by the step-up
// builtin, which owns the ceremony - so a web caller naming it got an unbound
// login ceremony, which is the whole CSRF.
func TestOauthBeginRejectsTheStepupMode(t *testing.T) {
	oauth_binding_setup(t)

	w := oauth_begin_request("", `{"link":false,"mode":"reauthentication"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("begin: status = %d, want 200", w.Code)
	}
	// It is treated as an ordinary web login, so it is bound like one.
	if cookie := oauth_binding_from_response(w); cookie == nil || cookie.Value == "" {
		t.Error("begin with mode=reauthentication set no binding cookie, so the ceremony is unbound")
	}
	state, st := oauth_only_ceremony(t)
	if st.Mode != "" {
		t.Errorf("ceremony mode = %q, want empty: the endpoint must not mint the step-up mode", st.Mode)
	}
	if st.Binding == "" {
		t.Error("ceremony carries no browser binding")
	}

	// And the callback enforces it: no cookie, no login.
	c, w := oauth_callback_context(state)
	web_oauth_callback(c)
	if w.Code != http.StatusFound || !strings.Contains(w.Header().Get("Location"), "oauth_error=state_invalid") {
		t.Errorf("callback without the cookie: status = %d, location = %q; want 302 to state_invalid",
			w.Code, w.Header().Get("Location"))
	}
}

// TestOauthBeginOnAHostTheServerDoesNotServe: an ordinary provider begins on
// whatever host the request came by, with its callback on that host, as the
// public URL setting promises where it is left empty: the provider refuses a
// redirect not registered with it, so a Host header naming another host takes
// no code there. The login, the link and the step-up alike; only a network
// provider, whose redirect the server registers or publishes itself, is held
// to the hosts the server answers for (network_login_test.go).
func TestOauthBeginOnAHostTheServerDoesNotServe(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, created) values ('u-link', 'github', 'gh-1', 1)")
	const callback = "http://elsewhere.example/_/auth/oauth/github/callback"
	returned := func(what string) {
		t.Helper()
		if _, st := oauth_only_ceremony(t); st.Redirect != callback {
			t.Errorf("THE POINT: the %s begun on a host the server does not serve returns to %q, want that host", what, st.Redirect)
		}
		sessions.exec("delete from ceremonies")
	}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://elsewhere.example/_/auth/oauth/github/begin", strings.NewReader(`{}`))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Params = gin.Params{{Key: "provider", Value: "github"}}
	web_oauth_begin(c)
	if w.Code != http.StatusOK || oauth_binding_from_response(w) == nil {
		t.Fatalf("THE POINT: an ordinary provider's login begun on a host the server does not serve: %d %s", w.Code, w.Body.String())
	}
	returned("login")

	thread := func() *sl.Thread {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "http://elsewhere.example/settings/-/user/account/oauth/link", nil)
		thread := create_test_thread(&User{UID: "u-link", Username: "link@example.com", Methods: "email"}, create_internal_app("settings"))
		thread.SetLocal("action", &Action{web: c})
		thread.SetLocal("session", session_hash("s-began"))
		return thread
	}
	link := sl.NewBuiltin("mochi.user.oauth.link", api_user_oauth_link)
	if _, err := api_user_oauth_link(thread(), link, sl.Tuple{sl.String("github")}, nil); err != nil {
		t.Fatalf("THE POINT: an ordinary provider's link begun on a host the server does not serve: %v", err)
	}
	returned("link")
	verify := sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin)
	kwargs := []sl.Tuple{{sl.String("provider"), sl.String("github")}, {sl.String("challenge"), sl.String(strings.Repeat("c", 43))}}
	if _, err := api_user_oauth_verify_begin(thread(), verify, nil, kwargs); err != nil {
		t.Fatalf("THE POINT: an ordinary provider's step-up begun on a host the server does not serve: %v", err)
	}
	returned("step-up")
}

// An unknown mode is not an error - the field opts in to the native flow, and
// anything else is a plain web login, bound the same way.
func TestOauthBeginTreatsAnUnknownModeAsWebLogin(t *testing.T) {
	oauth_binding_setup(t)

	w := oauth_begin_request("", `{"link":false,"mode":"something-else"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("begin: status = %d, want 200", w.Code)
	}
	if cookie := oauth_binding_from_response(w); cookie == nil || cookie.Value == "" {
		t.Error("an unknown mode produced an unbound ceremony")
	}
	if _, st := oauth_only_ceremony(t); st.Mode != "" {
		t.Errorf("ceremony mode = %q, want empty", st.Mode)
	}
}

// TestOauthBeginChargesTheSignInLimit: a begin's success stores a ceremony
// for anyone who asks, so the sign-in limit kept no count of them once it gave
// back every success; and the row kept the target and the address as sent, a
// megabyte each. A begin's success is charged to the limit on sign-in starts
// (rate_limit_starts).
func TestOauthBeginChargesTheSignInLimit(t *testing.T) {
	oauth_binding_setup(t)
	gin.SetMode(gin.TestMode)
	saved := rate_limit_starts
	rate_limit_starts = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 3, window: 60}
	t.Cleanup(func() { rate_limit_starts = saved })
	router := gin.New()
	web_system_routes(router)
	begin := func() int {
		request := httptest.NewRequest("POST", "/_/auth/oauth/github/begin", strings.NewReader(`{}`))
		request.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, request)
		return w.Code
	}
	for i := 0; i < 3; i++ {
		if code := begin(); code != http.StatusOK {
			t.Fatalf("CONTROL: begin %d within the limit: %d", i, code)
		}
	}
	if code := begin(); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: begins past the sign-in limit were not refused: %d", code)
	}

	db_open("db/sessions.db").exec("delete from ceremonies")
	for _, c := range []struct {
		name    string
		target  string
		email   string
		refused bool
	}{
		{"a target and an address at their maximums", "/" + strings.Repeat("a", oauth_target_maximum-1), strings.Repeat("a", oauth_email_maximum-len("@example.com")) + "@example.com", false},
		{"a target past its maximum", "/" + strings.Repeat("a", oauth_target_maximum), "", true},
		{"an address past its maximum", "", strings.Repeat("a", oauth_email_maximum+1-len("@example.com")) + "@example.com", true},
	} {
		body, _ := json.Marshal(map[string]string{"target": c.target, "email": c.email})
		w := oauth_begin_request("", string(body))
		rows, _ := db_open("db/sessions.db").rows("select 1 from ceremonies")
		if c.refused && (w.Code != http.StatusBadRequest || len(rows) != 0) {
			t.Errorf("THE POINT: %s began a ceremony: %d, %d rows", c.name, w.Code, len(rows))
		}
		if !c.refused && (w.Code != http.StatusOK || len(rows) != 1) {
			t.Errorf("CONTROL: %s was refused: %d %s", c.name, w.Code, w.Body.String())
		}
		db_open("db/sessions.db").exec("delete from ceremonies")
	}
}

// The step-up mode is still exempt where it belongs: minted by the builtin,
// with the user on the ceremony row. Guarding the callback on link_user must
// not break the flow it exists for.
func TestOauthStepupModeStillNeedsItsUser(t *testing.T) {
	oauth_binding_setup(t)

	context := func() *gin.Context {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		return c
	}

	// A row carrying the mode but no user cannot skip the binding check: it
	// falls through to the cookie check, which this caller has no cookie for.
	if reason := oauth_ceremony_bound(context(), &oauth_state{Mode: "reauthentication"}, ""); reason == "" {
		t.Error("a step-up ceremony with no user passed the binding check")
	}
	// With its user, it does, as the step-up flow requires.
	if reason := oauth_ceremony_bound(context(), &oauth_state{Mode: "reauthentication"}, "u-link"); reason != "" {
		t.Errorf("a real step-up ceremony was refused: %s", reason)
	}
}
