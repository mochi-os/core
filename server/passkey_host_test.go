// Mochi server: a passkey ceremony runs only on a host the server serves. The
// host is the ceremony's site, and an authenticator signs for whichever site
// the page asking names, so the next owner of a custom domain that lapsed
// could point it back at the server, ask the user for that site's passkey on
// a page of their own, and sign in here as the user. Every ceremony, begun or
// finished, is refused on any host but a domain the server routes, and
// loopback for a client on the server's own machine; the configured [web]
// domain is no exception.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// passkey_host_registered adds a domain of the server's, verified or not.
func passkey_host_registered(t *testing.T, name string, verified bool) {
	t.Helper()
	if _, err := domain_register(name); err != nil {
		t.Fatalf("register %s: %v", name, err)
	}
	if verified {
		if err := domain_update(name, map[string]any{"verified": 1}); err != nil {
			t.Fatalf("verify %s: %v", name, err)
		}
	}
}

// passkey_host_remote and passkey_host_local are a client's address on
// another machine, httptest's own, and on the server's.
const (
	passkey_host_remote = "192.0.2.1:1234"
	passkey_host_local  = "127.0.0.1:1234"
)

// passkey_host_post posts body to a sign-in endpoint at origin, as a browser
// on that site does from the client address given.
func passkey_host_post(origin string, client string, path string, body string, handler gin.HandlerFunc) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", origin+path, strings.NewReader(body))
	c.Request.RemoteAddr = client
	handler(c)
	return recorder
}

// passkey_host_signin begins a sign-in at origin from the client address
// given, answering its ceremony, or none, and the response.
func passkey_host_signin(origin string, client string) (string, *httptest.ResponseRecorder) {
	answer := passkey_host_post(origin, client, "/_/auth/passkey/begin", "", web_passkey_login_begin)
	var begun struct {
		Ceremony string `json:"ceremony"`
	}
	json.Unmarshal(answer.Body.Bytes(), &begun)
	return begun.Ceremony, answer
}

// passkey_host_signed finishes a sign-in ceremony at origin with an assertion
// of passkey for site.
func passkey_host_signed(t *testing.T, passkey *passkey_test_passkey, ceremony string, origin string, site string) *httptest.ResponseRecorder {
	t.Helper()
	assertion := passkey_test_assertion(t, passkey, passkey_test_challenge(t, ceremony), origin, site, "u-passkey")
	assertion["ceremony"] = ceremony
	body, _ := json.Marshal(assertion)
	return passkey_host_post(origin, passkey_host_remote, "/_/auth/passkey/finish", string(body), web_passkey_login_finish)
}

// passkey_host_answered checks that a sign-in step answered the refusal: 403,
// passkeys not available at this address, in the reader's language and not as
// the server's fault, nor as the operator's switch for passkeys.
func passkey_host_answered(t *testing.T, what string, answer *httptest.ResponseRecorder) {
	t.Helper()
	var body struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	json.Unmarshal(answer.Body.Bytes(), &body)
	if answer.Code != http.StatusForbidden || body.Error != "passkey_host" {
		t.Errorf("THE POINT: %s answered %d %s, want 403 passkey_host", what, answer.Code, answer.Body.String())
	} else if body.Message == "" || body.Message == "errors.passkey_host" {
		t.Errorf("%s answered no label: %q", what, body.Message)
	}
}

// passkey_host_refused checks that a builtin's error is the refusal, which an
// action answers as 403 in the reader's language rather than as a fault that
// mails the administrator.
func passkey_host_refused(t *testing.T, what string, err error) {
	t.Helper()
	var refusal *Refusal
	if !errors.As(err, &refusal) {
		t.Errorf("THE POINT: %s was not refused: %v", what, err)
		return
	}
	if refusal.Status != http.StatusForbidden || refusal.Key != "errors.passkey_host" {
		t.Errorf("%s was refused %d %s, want 403 errors.passkey_host", what, refusal.Status, refusal.Key)
	}
}

// passkey_host_registration begins a registration through the builtin at the
// thread's origin.
func passkey_host_registration(thread *sl.Thread) error {
	_, err := api_user_passkey_register_begin(thread, sl.NewBuiltin("mochi.user.passkey.register.begin", api_user_passkey_register_begin), nil, nil)
	return err
}

// The attack itself: a passkey made while a custom domain was the server's
// signs nobody in, confirms nobody and adds nothing once the domain has gone,
// whether the ceremony is begun after it went or was begun before and is
// finished after.
func TestPasskeyCeremoniesOnALapsedDomainAreRefused(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey_host_registered(t, "lapsed.example", true)
	const lapsed = "https://lapsed.example"
	thread.SetLocal("origin", lapsed)

	ceremony, credential, passkey := passkey_test_made(t, thread, lapsed, "lapsed.example")
	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result == sl.None {
		t.Fatalf("CONTROL: registering a passkey on a verified domain failed: %v %v", result, err)
	}
	signin, answer := passkey_host_signin(lapsed, passkey_host_remote)
	if signin == "" {
		t.Fatalf("CONTROL: a sign-in on a verified domain did not begin: %d %s", answer.Code, answer.Body.String())
	}
	if answer := passkey_host_signed(t, passkey, signin, lapsed, "lapsed.example"); answer.Code != http.StatusOK {
		t.Fatalf("CONTROL: a sign-in on a verified domain answered %d %s", answer.Code, answer.Body.String())
	}

	// Begun while the domain is the server's, finished after it has gone.
	signin, _ = passkey_host_signin(lapsed, passkey_host_remote)
	step := passkey_test_begin(t, thread)
	registration, made, _ := passkey_test_made(t, thread, lapsed, "lapsed.example")
	if err := domain_delete("lapsed.example"); err != nil {
		t.Fatal(err)
	}

	_, answer = passkey_host_signin(lapsed, passkey_host_remote)
	passkey_host_answered(t, "a sign-in begun on a lapsed domain", answer)
	passkey_host_answered(t, "a sign-in finished on a lapsed domain", passkey_host_signed(t, passkey, signin, lapsed, "lapsed.example"))

	_, err := api_user_passkey_verify_begin(thread, sl.NewBuiltin("mochi.user.passkey.verify.begin", api_user_passkey_verify_begin), nil, nil)
	passkey_host_refused(t, "a step-up begun on a lapsed domain", err)
	assertion, _ := json.Marshal(passkey_test_assertion(t, passkey, passkey_test_challenge(t, step), lapsed, "lapsed.example", "u-passkey"))
	_, err = passkey_test_verify(thread, step, string(assertion))
	passkey_host_refused(t, "a step-up finished on a lapsed domain", err)

	passkey_host_refused(t, "a registration begun on a lapsed domain", passkey_host_registration(thread))
	_, err = passkey_test_finish(thread, registration, made)
	passkey_host_refused(t, "a registration finished on a lapsed domain", err)
	if passkey_test_stored(t) != 1 {
		t.Error("a passkey registered on a lapsed domain was stored")
	}
}

// Which hosts a server runs ceremonies on: a verified domain (mochi.example,
// which passkey_test_thread registers) at any port and in any case, for any
// client, and loopback for a client on the server's own machine alone; not
// another host, a domain it has not verified, an address it is reached at, or
// loopback named by a client elsewhere, whose Host header names no machine of
// the client's. Each is asked over HTTP, beginning a sign-in and finishing
// one, and in a builtin, beginning a registration, as web_action sets the
// thread's loopback from the client's address.
func TestPasskeyCeremoniesRunOnlyOnServedHosts(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey_host_registered(t, "pending.example", false)

	for _, test := range []struct {
		origin string
		local  bool // served to a client on the server's own machine
		remote bool // served to a client elsewhere
	}{
		{"https://mochi.example", true, true},
		{"https://Mochi.example:8443", true, true},
		{"http://localhost:8081", true, false},
		{"http://127.0.0.1:8081", true, false},
		{"https://elsewhere.example", false, false},
		{"https://pending.example", false, false},
		{"http://192.0.2.1:8081", false, false},
	} {
		thread.SetLocal("origin", test.origin)
		for _, client := range []struct {
			address  string
			loopback bool
			served   bool
		}{
			{passkey_host_local, true, test.local},
			{"[::1]:1234", true, test.local},
			{passkey_host_remote, false, test.remote},
		} {
			what := " at " + test.origin + " from " + client.address
			thread.SetLocal("loopback", client.loopback)
			ceremony, begun := passkey_host_signin(test.origin, client.address)
			finished := passkey_host_post(test.origin, client.address, "/_/auth/passkey/finish", "{}", web_passkey_login_finish)
			err := passkey_host_registration(thread)
			if client.served {
				if ceremony == "" {
					t.Errorf("THE POINT: a sign-in%s did not begin: %d %s", what, begun.Code, begun.Body.String())
				}
				if finished.Code != http.StatusBadRequest {
					t.Errorf("THE POINT: a sign-in%s finished with no ceremony answered %d %s, want 400 from past the host check", what, finished.Code, finished.Body.String())
				}
				if err != nil {
					t.Errorf("THE POINT: a registration%s did not begin: %v", what, err)
				}
				continue
			}
			passkey_host_answered(t, "a sign-in begun"+what, begun)
			passkey_host_answered(t, "a sign-in finished"+what, finished)
			passkey_host_refused(t, "a registration"+what, err)
		}
	}
}

// TestPasskeyBeginChargesTheSignInLimit: a begin's success stores a ceremony
// for anyone who asks, so the sign-in limit kept no count of them once it gave
// back every success. Begins are counted apart from wrong guesses
// (rate_limit_starts).
func TestPasskeyBeginChargesTheSignInLimit(t *testing.T) {
	load_core_labels()
	passkey_test_thread(t)
	gin.SetMode(gin.TestMode)
	saved := rate_limit_starts
	rate_limit_starts = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 3, window: 60}
	t.Cleanup(func() { rate_limit_starts = saved })
	router := gin.New()
	web_system_routes(router)
	begin := func() int {
		request := httptest.NewRequest("POST", passkey_test_site+"/_/auth/passkey/begin", nil)
		request.RemoteAddr = passkey_host_remote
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
}

// The relying party a ceremony runs for is the site the check judged: the
// host without its port, in lower case. A host the check would have to
// rewrite first (space around it, a trailing dot) names the site a second
// way, and an IPv6 address cannot be a relying party, so each is refused:
// never begun for a relying party no browser would match, nor answered as the
// server's fault. Asked from the server's own machine, so that loopback hosts
// are served; the builtins take their instance from webauthn_for_origin.
func TestPasskeyRelyingPartyIsTheSiteJudged(t *testing.T) {
	load_core_labels()
	passkey_test_thread(t)
	// A wildcard row serves any name below it, a host name or not.
	passkey_host_registered(t, "*.wild.example", true)

	for _, test := range []struct {
		host string
		site string // "" where the host is refused
	}{
		{"mochi.example", "mochi.example"},
		// Lower-cased by Go, MOCHİ is mochi; IDNA reads it as another name.
		{"MOCHİ.example", ""},
		{"sub.wild.example", "sub.wild.example"},
		{"a%zz.wild.example", ""},
		{"*.wild.example", ""},
		{"MOCHI.Example:8443", "mochi.example"},
		{"localhost:8081", "localhost"},
		{"LOCALHOST", "localhost"},
		{"127.0.0.1:8081", "127.0.0.1"},
		{"mochi.example.", ""},
		{"mochi.example.:8443", ""},
		{"localhost.:8081", ""},
		{" mochi.example", ""},
		{"mochi.example\t", ""},
		{"mochi.example :8443", ""},
		{"S\t", ""},
		{"[::1]:8081", ""},
		{"[::1]", ""},
		{"::1", ""},
		{"", ""},
	} {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", "/_/auth/passkey/begin", nil)
		c.Request.Host = test.host
		c.Request.RemoteAddr = passkey_host_local
		web_passkey_login_begin(c)
		var begun struct {
			Options struct {
				Party string `json:"rpId"`
			} `json:"options"`
		}
		json.Unmarshal(recorder.Body.Bytes(), &begun)
		instance, err := webauthn_for_origin("https://"+test.host, true)

		if test.site == "" {
			passkey_host_answered(t, fmt.Sprintf("a sign-in at %q", test.host), recorder)
			passkey_host_refused(t, fmt.Sprintf("a ceremony at %q", test.host), err)
			continue
		}
		if recorder.Code != http.StatusOK || begun.Options.Party != test.site {
			t.Errorf("THE POINT: a sign-in at %q answered %d for relying party %q, want 200 for %q: %s", test.host, recorder.Code, begun.Options.Party, test.site, recorder.Body.String())
		}
		if err != nil {
			t.Errorf("THE POINT: a ceremony at %q was refused: %v", test.host, err)
		} else if instance.Config.RPID != test.site {
			t.Errorf("THE POINT: a ceremony at %q runs for relying party %q, want %q", test.host, instance.Config.RPID, test.site)
		}
	}
}

// A registered domain the server has not verified is routed, and so runs
// ceremonies, only where the operator has switched verification off, as
// domain_match routes it.
func TestPasskeyCeremoniesFollowTheDomainVerificationSetting(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey_host_registered(t, "pending.example", false)
	saved := setting_effective("domains_verification")
	t.Cleanup(func() { setting_set("domains_verification", saved) })
	const pending = "https://pending.example"
	thread.SetLocal("origin", pending)

	setting_set("domains_verification", "false")
	if ceremony, answer := passkey_host_signin(pending, passkey_host_remote); ceremony == "" {
		t.Errorf("THE POINT: with verification off, a sign-in at a registered domain did not begin: %d %s", answer.Code, answer.Body.String())
	}
	if err := passkey_host_registration(thread); err != nil {
		t.Errorf("THE POINT: with verification off, a registration at a registered domain did not begin: %v", err)
	}
	_, answer := passkey_host_signin("https://elsewhere.example", passkey_host_remote)
	passkey_host_answered(t, "with verification off, a sign-in at a domain not registered", answer)

	setting_set("domains_verification", "true")
	_, answer = passkey_host_signin(pending, passkey_host_remote)
	passkey_host_answered(t, "with verification on, a sign-in at an unverified domain", answer)
	passkey_host_refused(t, "with verification on, a registration at an unverified domain", passkey_host_registration(thread))
}

// No domain is the server's own: a server refuses every host it has not
// registered.
func TestPasskeyCeremoniesRefuseUnregisteredHosts(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)

	for _, origin := range []string{"https://configured.example", "https://anything.example"} {
		thread.SetLocal("origin", origin)
		_, answer := passkey_host_signin(origin, passkey_host_remote)
		passkey_host_answered(t, "a sign-in at "+origin, answer)
		passkey_host_refused(t, "a registration at "+origin, passkey_host_registration(thread))
	}
}

// A ceremony builtin called from a thread no request started (an event, a
// service call, a schedule) has no origin to run a ceremony at, and is
// refused as a host the server does not serve is: the action answers 403 in
// the reader's language, not a fault that mails the administrator.
func TestPasskeyCeremonyWithNoOriginIsRefused(t *testing.T) {
	load_core_labels()
	user := guessing_env(t, "u-passkey", "passkey@example.com")
	// No origin and no loopback, as on a thread no request set them on.
	thread := create_test_thread(user, create_internal_app("settings"))

	_, err := webauthn_for_thread(thread)
	passkey_host_refused(t, "an instance for a thread with no origin", err)
	for _, builtin := range []struct {
		name     string
		function func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error)
	}{
		{"mochi.user.passkey.register.begin", api_user_passkey_register_begin},
		{"mochi.user.passkey.register.finish", api_user_passkey_register_finish},
		{"mochi.user.passkey.verify.begin", api_user_passkey_verify_begin},
		{"mochi.user.passkey.verify.finish", api_user_passkey_verify_finish},
	} {
		_, err := builtin.function(thread, sl.NewBuiltin(builtin.name, builtin.function), nil, nil)
		passkey_host_refused(t, builtin.name+" on a thread with no origin", err)
	}

	// The action's answer to the builtin's error.
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", "/settings/-/passkey", nil)
	web_action_error(c, "settings", "en", passkey_host_registration(thread))
	passkey_host_answered(t, "an action whose ceremony had no origin", recorder)
}

// web_action sets the thread's loopback from the client's own address, which
// alone lets a ceremony run at a loopback host. Driven through an action of
// the settings app, holding the grants its first request gives it,
// mochi.user.passkey.register.begin at localhost begins for a client on the
// server's own machine, and is refused for a client elsewhere whose Host
// header names localhost.
func TestPasskeyActionTakesLoopbackFromTheClient(t *testing.T) {
	load_core_labels()
	user := guessing_env(t, "u-loopback", "loopback@example.com")
	request_starlark()
	star := filepath.Join(t.TempDir(), "settings.star")
	source := "def action_passkey(a):\n    begun = mochi.user.passkey.register.begin()\n    return {\"ceremony\": begun[\"ceremony\"]}\n"
	if err := os.WriteFile(star, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	version := &AppVersion{
		Execute: []string{star},
		Actions: map[string]AppAction{"-/passkey": {Function: "action_passkey"}},
	}
	version.Architecture.Engine = "starlark"
	// Installed, not internal, so the builtin's permission check reads the
	// grants web_action's app_user_setup gives the settings app.
	app := &App{id: "settings", latest: version, versions: map[string]*AppVersion{"1.0": version}}
	version.app = app
	resolution_invalidate()
	session := login_create(user.UID, "127.0.0.1", "test", "")
	token := auth_create_app_token(user.UID, session_hash(session), app.id)
	if token == "" {
		t.Fatal("could not mint the app token")
	}

	post := func(client string, header ...string) *httptest.ResponseRecorder {
		t.Helper()
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("POST", "http://localhost:8081/settings/-/passkey", nil)
		c.Request.RemoteAddr = client
		for i := 0; i+1 < len(header); i += 2 {
			c.Request.Header.Set(header[i], header[i+1])
		}
		c.Request.Header.Set("Accept", "application/json")
		c.Request.Header.Set("Authorization", "Bearer "+token)
		c.Request.AddCookie(&http.Cookie{Name: "session", Value: session})
		if !web_action(c, app, "-/passkey", nil, routing_class) {
			t.Fatal("web_action did not handle the action")
		}
		return recorder
	}

	local := post(passkey_host_local)
	var begun struct {
		Ceremony string `json:"ceremony"`
	}
	json.Unmarshal(local.Body.Bytes(), &begun)
	if local.Code != http.StatusOK || begun.Ceremony == "" {
		t.Errorf("THE POINT: a registration at localhost from the server's own machine answered %d %s, want 200 and a ceremony", local.Code, local.Body.String())
	} else if row, _ := db_open("db/sessions.db").row("select user from ceremonies where id=?", begun.Ceremony); row == nil || row["user"] != user.UID {
		t.Errorf("the registration begun at localhost stored no ceremony for the user: %v", row)
	}

	passkey_host_answered(t, "a registration at localhost from "+passkey_host_remote, post(passkey_host_remote))
	// A same-machine reverse proxy connects from loopback for every client; the
	// header it adds says the request is not the machine's own.
	passkey_host_answered(t, "a registration at localhost carried by a proxy on the server's own machine", post(passkey_host_local, "X-Forwarded-For", "192.0.2.1"))
}

// A request from a loopback address is the server's own only when no proxy
// says it carried it, whichever of the proxy headers it bears.
func TestRequestLoopbackRefusesProxiedRequests(t *testing.T) {
	loopback := func(client string, header ...string) bool {
		t.Helper()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "http://localhost:8081/", nil)
		c.Request.RemoteAddr = client
		for i := 0; i+1 < len(header); i += 2 {
			c.Request.Header.Set(header[i], header[i+1])
		}
		return request_loopback(c)
	}
	if !loopback(passkey_host_local) {
		t.Errorf("a request from %s with no proxy header is not loopback", passkey_host_local)
	}
	if !loopback("[::1]:1234") {
		t.Error("a request from [::1] with no proxy header is not loopback")
	}
	if loopback(passkey_host_remote) {
		t.Errorf("a request from %s is loopback", passkey_host_remote)
	}
	for _, header := range []string{"X-Forwarded-For", "X-Real-IP", "Forwarded", "X-Forwarded-Host", "X-Forwarded-Proto", "Via", "CF-Connecting-IP", "True-Client-IP"} {
		if loopback(passkey_host_local, header, "for=192.0.2.1") {
			t.Errorf("THE POINT: a request from %s bearing %s is loopback", passkey_host_local, header)
		}
		if loopback(passkey_host_local, header, "") {
			t.Errorf("THE POINT: a request from %s bearing an empty %s is loopback", passkey_host_local, header)
		}
		if loopback(passkey_host_remote, header, "for=127.0.0.1") {
			t.Errorf("a request from %s bearing %s is loopback", passkey_host_remote, header)
		}
	}
}

// A client's empty proxy header sent ahead of the line a proxy appends hides
// that line from Header.Get, so the header's presence is what counts: read off
// the wire as a same-machine proxy would pass it on.
func TestRequestLoopbackSeesAProxyLineBehindAnEmptyOne(t *testing.T) {
	raw := "POST /_/auth/passkey/begin HTTP/1.1\r\nHost: localhost:3000\r\nX-Forwarded-For:\r\nX-Forwarded-For: 203.0.113.5\r\nContent-Length: 0\r\n\r\n"
	request, err := http.ReadRequest(bufio.NewReader(strings.NewReader(raw)))
	if err != nil {
		t.Fatal(err)
	}
	if request.Header.Get("X-Forwarded-For") != "" {
		t.Fatalf("the empty line was not read first: %q", request.Header.Values("X-Forwarded-For"))
	}
	request.RemoteAddr = passkey_host_local
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = request
	if request_loopback(c) {
		t.Error("THE POINT: a proxied request whose first X-Forwarded-For line is empty is loopback")
	}
}
