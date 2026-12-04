// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Which session an OAuth ceremony's outcome belongs to: a step-up's proof is
// the session's that began it, and a native app's sign-in makes its session
// only when the app collects it.

package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// TestOauthStepupRecordsTheBeginningSession: the step-up ceremony carries the
// session that asked for it, the only one its proof accrues to, so a caller
// with no session begins none. A native app's ceremony names the app's scheme
// and is answered the nonce its return will carry; no other scheme is taken.
func TestOauthStepupRecordsTheBeginningSession(t *testing.T) {
	oauth_binding_setup(t)
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, created) values ('u-link', 'github', 'gh-1', 1)")
	began := session_hash("s-began")
	begin := func(session string, extra ...sl.Tuple) (*sl.Dict, error) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/settings/-/user/account/oauth/verify/begin", nil)
		thread := create_test_thread(&User{UID: "u-link", Username: "link@example.com", Methods: "email"}, create_internal_app("settings"))
		thread.SetLocal("action", &Action{web: c})
		thread.SetLocal("session", session)
		fn := sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin)
		v, err := api_user_oauth_verify_begin(thread, fn, nil, append([]sl.Tuple{
			{sl.String("provider"), sl.String("github")},
			{sl.String("challenge"), sl.String(strings.Repeat("c", 43))},
		}, extra...))
		answer, _ := v.(*sl.Dict)
		return answer, err
	}
	nonce := func(answer *sl.Dict) string {
		v, found, _ := answer.Get(sl.String("nonce"))
		if !found {
			return ""
		}
		return string(v.(sl.String))
	}

	if _, err := begin(""); err == nil {
		t.Error("THE POINT: a caller with no session began a step-up, whose proof no session could be bound to")
	}
	if _, err := begin(began, sl.Tuple{sl.String("scheme"), sl.String("https")}); err == nil {
		t.Error("a step-up returning to a scheme other than the app's began")
	}
	if rows, _ := db_open("db/sessions.db").rows("select 1 from ceremonies"); len(rows) != 0 {
		t.Fatalf("%d ceremonies stored by refused begins", len(rows))
	}

	answer, err := begin(began)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	_, st := oauth_only_ceremony(t)
	if st.Session != began || st.Mode != "reauthentication" || st.Scheme != "" {
		t.Errorf("THE POINT: the step-up ceremony recorded session %q mode %q scheme %q, want the beginning session's", st.Session, st.Mode, st.Scheme)
	}
	if nonce(answer) != "" {
		t.Error("a web step-up was answered a deep-link nonce")
	}

	db_open("db/sessions.db").exec("delete from ceremonies")
	answer, err = begin(began, sl.Tuple{sl.String("scheme"), sl.String("mochi")})
	if err != nil {
		t.Fatalf("native begin: %v", err)
	}
	_, st = oauth_only_ceremony(t)
	if st.Scheme != "mochi" || st.Session != began || st.Return.Nonce == "" || nonce(answer) != st.Return.Nonce {
		t.Errorf("a native step-up recorded scheme %q session %q, answered nonce %q for %q", st.Scheme, st.Session, nonce(answer), st.Return.Nonce)
	}
}

// TestOauthStepupNativeReturn: a native app's consent completes in a browser
// holding no session of ours, so its callback proves nothing: the app's deep
// link is handed a one-time code, which proves the factor only to the session
// that began the step-up, redeeming it with the step-up's verifier. A code
// carried to another device or redeemed from another session is spent and
// proves nothing.
func TestOauthStepupNativeReturn(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	users := db_open("db/users.db")
	users.exec("update users set methods='oauth' where uid='u-link'")
	users.exec("insert into oauth (user, provider, subject, created) values ('u-link', 'github', 'gh-1', 1)")
	user := user_by_uid("u-link")
	began := session_hash("s-began")
	callback := func(verifier string, subject string) url.Values {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
		oauth_reauthenticate(c, "github", &oauth_profile{Subject: subject}, user, &oauth_state{
			Provider: "github", Mode: "reauthentication", Scheme: "mochi", Session: began,
			Challenge: oauth_challenge(verifier), Return: oauth_return{Nonce: "nonce-1"},
		})
		location, err := url.Parse(w.Header().Get("Location"))
		if err != nil || w.Code != http.StatusFound || location.Scheme != "mochi" || location.Opaque != oauth_verify_return || location.Query().Get("nonce") != "nonce-1" {
			t.Fatalf("callback: %d %q, want the app's step-up return with its nonce", w.Code, w.Header().Get("Location"))
		}
		return location.Query()
	}
	finish := func(session string, verifier string, code string) string {
		t.Helper()
		thread := create_test_thread(user, create_internal_app("settings"))
		thread.SetLocal("session", session)
		fn := sl.NewBuiltin("mochi.user.oauth.verify.finish", api_user_oauth_verify_finish)
		v, err := api_user_oauth_verify_finish(thread, fn, nil, []sl.Tuple{{sl.String("verifier"), sl.String(verifier)}, {sl.String("code"), sl.String(code)}})
		if err != nil {
			t.Fatalf("finish: %v", err)
		}
		answer, _ := v.(*sl.Dict)
		if answer == nil {
			return ""
		}
		token, _, _ := answer.Get(sl.String("token"))
		if token == nil {
			return ""
		}
		return string(token.(sl.String))
	}
	accrued := func() bool {
		found, _ := sessions.exists("select 1 from reauthentication where user='u-link'")
		return found
	}
	held := func() int {
		rows, _ := sessions.rows("select 1 from ceremonies where type='reauthentication_exchange'")
		return len(rows)
	}

	// The callback proves nothing and stores no proof for the popup's poll.
	verifier := random_alphanumeric(64)
	code := callback(verifier, "gh-1").Get("code")
	if code == "" {
		t.Fatal("the callback handed the app no code")
	}
	if accrued() {
		t.Fatal("THE POINT: a native step-up's callback accrued the factor before the app redeemed its code")
	}
	if found, _ := sessions.exists("select 1 from ceremonies where type='reauthentication_oauth'"); found {
		t.Error("THE POINT: a native step-up's callback stored a proof the verifier alone retrieves")
	}

	// Redeemed from another session, the code proves nothing and is spent.
	if finish(session_hash("s-other"), verifier, code) != "" || accrued() {
		t.Error("THE POINT: a code redeemed from a session that did not begin the step-up proved the factor")
	}
	if finish(began, verifier, code) != "" || accrued() {
		t.Error("THE POINT: a code was redeemed twice")
	}

	// The wrong verifier proves nothing, and the code is spent by the try.
	code = callback(verifier, "gh-1").Get("code")
	if finish(began, random_alphanumeric(64), code) != "" || accrued() {
		t.Error("THE POINT: a code was redeemed without the step-up's verifier")
	}
	if finish(began, verifier, code) != "" {
		t.Error("a code was redeemed after a wrong verifier spent it")
	}

	// The beginning session, with the verifier, proves the factor there.
	code = callback(verifier, "gh-1").Get("code")
	token := finish(began, verifier, code)
	if token == "" {
		t.Fatal("THE POINT: the session that began the step-up could not redeem its code")
	}
	if !reauthentication_consume(user, began, token) {
		t.Error("THE POINT: the proof cannot be spent from the session that began the step-up")
	}
	if held() != 0 {
		t.Errorf("%d codes left after redemption, want 0", held())
	}

	// An identity the user did not link is refused to the app, with no code.
	refused := callback(verifier, "gh-other")
	if refused.Get("code") != "" || refused.Get("error") != "reauthentication_failed" || held() != 0 {
		t.Errorf("an unlinked identity's return: %v with %d codes held", refused, held())
	}
}

// oauth_confirm_page is the one-time value the page a mobile callback answered
// posts, failing the test when the callback answered anything else.
func oauth_confirm_page(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	if w.Code != http.StatusOK || w.Header().Get("Location") != "" || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("callback: %d %q, want the confirmation page", w.Code, w.Header().Get("Location"))
	}
	_, rest, found := strings.Cut(w.Body.String(), `name="confirmation" value="`)
	value, _, closed := strings.Cut(rest, `"`)
	if !found || !closed || value == "" {
		t.Fatalf("the confirmation page carries no value: %s", w.Body.String())
	}
	return value
}

// oauth_confirm_request drives POST /_/auth/oauth/confirm, the page's button.
func oauth_confirm_request(value string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/oauth/confirm", strings.NewReader(url.Values{"confirmation": {value}}.Encode()))
	c.Request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	web_oauth_confirm(c)
	// A redirect answering a POST writes no body, so its status reaches the
	// recorder only when the header is written, as gin does after every
	// request.
	c.Writer.WriteHeaderNow()
	return w
}

// oauth_confirm_code is the exchange code a confirmation's 302 sends the app.
func oauth_confirm_code(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	location, err := url.Parse(w.Header().Get("Location"))
	if err != nil || w.Code != http.StatusFound || location.Scheme != "mochi" || location.Opaque != "oauth-return" || location.Query().Get("code") == "" {
		t.Fatalf("confirmation: %d %q, want a redirect to mochi:oauth-return with a code", w.Code, w.Header().Get("Location"))
	}
	return location.Query().Get("code")
}

// oauth_mobile_callback runs a native app's sign-in callback for u-link,
// presses the button of the page it answers, and returns the exchange code
// that deep-linked the app.
func oauth_mobile_callback(t *testing.T, verifier string) string {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_login(c, "github", &oauth_profile{Subject: "gh-1", Email: "link@example.com", Verified: true, Name: "Link"},
		&oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: oauth_challenge(verifier)})
	return oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, w)))
}

// TestOauthMobileSignInIsConfirmedInTheBrowser: any installed app can begin a
// mobile sign-in with a verifier of its own, so the callback hands no code to
// whatever claims the scheme. It answers a page naming the account, which no
// other page may frame, and only its button's one-time value sends the app the
// code, once.
func TestOauthMobileSignInIsConfirmedInTheBrowser(t *testing.T) {
	load_core_labels()
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	users := db_open("db/users.db")
	users.exec("update users set methods='oauth' where uid='u-link'")
	users.exec("insert into oauth (user, provider, subject, email, created) values ('u-link', 'github', 'gh-1', 'link@example.com', 1)")
	exchanges := func() int {
		rows, _ := sessions.rows("select 1 from ceremonies where type='oauth_exchange'")
		return len(rows)
	}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_login(c, "github", &oauth_profile{Subject: "gh-1", Email: "link@example.com", Verified: true, Name: "Link"},
		&oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: oauth_challenge(random_alphanumeric(64)), Return: oauth_return{Nonce: "nonce-1"}})
	value := oauth_confirm_page(t, w)
	if !strings.Contains(w.Body.String(), "Continue to the Mochi app as Link") {
		t.Errorf("the page does not name the account: %s", w.Body.String())
	}
	if policy := w.Header().Get("Content-Security-Policy"); !strings.Contains(policy, "frame-ancestors 'none'") || !strings.Contains(policy, "form-action 'self' mochi:") {
		t.Errorf("content security policy %q, want no framing and a form that may leave for the app", policy)
	}
	if exchanges() != 0 {
		t.Fatal("THE POINT: the callback made an exchange code before its page was confirmed")
	}

	for _, wrong := range []string{"", random_alphanumeric(32)} {
		if r := oauth_confirm_request(wrong); r.Code != http.StatusNotFound || r.Header().Get("Location") != "" {
			t.Errorf("confirmation %q: %d %q, want a refusal", wrong, r.Code, r.Header().Get("Location"))
		}
	}
	if exchanges() != 0 {
		t.Error("a wrong confirmation made an exchange code")
	}

	r := oauth_confirm_request(value)
	oauth_confirm_code(t, r)
	location, _ := url.Parse(r.Header().Get("Location"))
	if location.Query().Get("nonce") != "nonce-1" {
		t.Errorf("the return carries nonce %q, want the ceremony's", location.Query().Get("nonce"))
	}
	if exchanges() != 1 {
		t.Errorf("%d exchange codes after the confirmation, want 1", exchanges())
	}
	if again := oauth_confirm_request(value); again.Code != http.StatusNotFound || again.Header().Get("Location") != "" {
		t.Errorf("THE POINT: a confirmation posted again: %d %q, want a refusal", again.Code, again.Header().Get("Location"))
	}

	// A page left past its lifetime confirms nothing.
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_login(c, "github", &oauth_profile{Subject: "gh-1", Email: "link@example.com", Verified: true, Name: "Link"},
		&oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: oauth_challenge(random_alphanumeric(64))})
	stale := oauth_confirm_page(t, w)
	sessions.exec("update ceremonies set expires=? where id=?", now()-1, stale)
	if r := oauth_confirm_request(stale); r.Code != http.StatusNotFound {
		t.Errorf("an expired confirmation: %d, want a refusal", r.Code)
	}

	// A sign-in that still needs another factor is confirmed too: its partial
	// reaches the app only through the page.
	sessions.exec("create table partial (id text primary key, user text not null, completed text not null default '', remaining text not null, expires integer not null)")
	users.exec("update users set methods='oauth,totp' where uid='u-link'")
	verifier := random_alphanumeric(64)
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_login(c, "github", &oauth_profile{Subject: "gh-1", Email: "link@example.com", Verified: true, Name: "Link"},
		&oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: oauth_challenge(verifier)})
	code := oauth_confirm_code(t, oauth_confirm_request(oauth_confirm_page(t, w)))
	if answer := oauth_exchange_request(code, verifier, ""); answer.Code != http.StatusOK || !strings.Contains(answer.Body.String(), `"remaining":["totp"]`) {
		t.Errorf("the partial's exchange: %d %s", answer.Code, answer.Body.String())
	}
}

// TestOauthMobileSignInMakesTheSessionAtTheExchange: the callback a browser
// carries proves nothing about the app, so it leaves no session, sign-in stamp
// or audit line; the exchange with the right verifier makes them, and leaves
// the address's sign-in limit as it was.
func TestOauthMobileSignInMakesTheSessionAtTheExchange(t *testing.T) {
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table logins (user text primary key, last integer not null)")
	users := db_open("db/users.db")
	users.exec("update users set methods='oauth' where uid='u-link'")
	users.exec("insert into oauth (user, provider, subject, email, created) values ('u-link', 'github', 'gh-1', 'link@example.com', 1)")
	made := func() int {
		rows, _ := sessions.rows("select 1 from sessions where user='u-link'")
		return len(rows)
	}
	stamped := func() bool {
		row, _ := sessions.row("select 1 from logins where user='u-link'")
		return row != nil
	}

	for i := 0; i < account_failures_maximum; i++ {
		account_failures_add("u-link")
	}
	verifier := random_alphanumeric(64)
	code := oauth_mobile_callback(t, verifier)
	if made() != 0 || stamped() {
		t.Fatalf("THE POINT: the callback made %d sessions (stamped %v) before the app exchanged", made(), stamped())
	}
	if account_failures_tripped("u-link") {
		t.Error("THE POINT: a native app's OAuth sign-in left the run of wrong guesses in place")
	}
	if w := oauth_exchange_request(code, random_alphanumeric(64), ""); w.Code != http.StatusUnauthorized || made() != 0 {
		t.Fatalf("a wrong verifier: %d with %d sessions", w.Code, made())
	}

	code = oauth_mobile_callback(t, verifier)
	rate_limit_login.allow("192.0.2.1")
	defer rate_limit_login.reset("192.0.2.1")
	charged := rate_limit_login.entries["192.0.2.1"].count
	w := oauth_exchange_request(code, verifier, "")
	if w.Code != http.StatusOK || made() != 1 || !stamped() {
		t.Fatalf("THE POINT: the exchange did not sign in: %d %s, %d sessions, stamped %v", w.Code, w.Body.String(), made(), stamped())
	}
	cookie := false
	for _, set := range w.Result().Cookies() {
		if set.Name == "session" && set.Value != "" {
			cookie = true
		}
	}
	if !cookie || !strings.Contains(w.Body.String(), `"has_identity":true`) {
		t.Errorf("the exchange set no session cookie or lost the identity: %s", w.Body.String())
	}
	if entry := rate_limit_login.entries["192.0.2.1"]; entry == nil || entry.count != charged {
		t.Errorf("THE POINT: the sign-in forgave the address's sign-in limit: %+v, want count %d", entry, charged)
	}
}

// TestOauthMobileSignUpMakesTheSessionAtTheExchange: a sign-in that makes the
// account still waits for the exchange for its session, and the account has
// no identity yet.
func TestOauthMobileSignUpMakesTheSessionAtTheExchange(t *testing.T) {
	load_core_labels()
	oauth_binding_setup(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table logins (user text primary key, last integer not null)")
	verifier := random_alphanumeric(64)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_mobile_login(c, "github", &oauth_profile{Subject: "gh-new", Email: "new@example.com", Verified: true, Name: "New"},
		&oauth_state{Provider: "github", Mode: "mobile", Scheme: "mochi", Challenge: oauth_challenge(verifier)})
	// A signup is confirmed as a sign-in is, naming the new account by its
	// address, as it has no name yet.
	value := oauth_confirm_page(t, w)
	if !strings.Contains(w.Body.String(), "Continue to the Mochi app as new@example.com") {
		t.Errorf("the signup page does not name the account: %s", w.Body.String())
	}
	code := oauth_confirm_code(t, oauth_confirm_request(value))
	user := user_by_username("new@example.com")
	if user == nil {
		t.Fatal("signup callback made no account")
	}
	if rows, _ := sessions.rows("select 1 from sessions where user=?", user.UID); len(rows) != 0 {
		t.Fatalf("THE POINT: the signup callback made a session before the app exchanged")
	}
	answer := oauth_exchange_request(code, verifier, "")
	if answer.Code != http.StatusOK || !strings.Contains(answer.Body.String(), `"has_identity":false`) || !strings.Contains(answer.Body.String(), "new@example.com") {
		t.Fatalf("the signup exchange: %d %s", answer.Code, answer.Body.String())
	}
	if rows, _ := sessions.rows("select 1 from sessions where user=?", user.UID); len(rows) != 1 {
		t.Errorf("THE POINT: the signup exchange made %d sessions, want 1", len(rows))
	}
}
