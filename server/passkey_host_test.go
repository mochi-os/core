// Mochi server: a passkey ceremony runs only on a host the server serves. The
// host is the ceremony's site, and an authenticator signs for whichever site
// the page asking names, so the next owner of a custom domain that lapsed
// could point it back at the server, ask the user for that site's passkey on
// a page of their own, and sign in here as the user. A server with a domain
// of its own refuses every ceremony, begun or finished, on any host but that
// domain, its verified domains and loopback; a server with none refuses none.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// passkey_host_domain gives the server domain as its own for the test.
func passkey_host_domain(t *testing.T, domain string) {
	t.Helper()
	saved := server_domain_name
	server_domain_name = domain
	t.Cleanup(func() { server_domain_name = saved })
}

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

// passkey_host_post posts body to a sign-in endpoint at origin, as a browser
// on that site does.
func passkey_host_post(origin string, path string, body string, handler gin.HandlerFunc) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", origin+path, strings.NewReader(body))
	handler(c)
	return recorder
}

// passkey_host_signin begins a sign-in at origin, answering its ceremony, or
// none, and the response.
func passkey_host_signin(origin string) (string, *httptest.ResponseRecorder) {
	answer := passkey_host_post(origin, "/_/auth/passkey/begin", "", web_passkey_login_begin)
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
	return passkey_host_post(origin, "/_/auth/passkey/finish", string(body), web_passkey_login_finish)
}

// passkey_host_answered checks that a sign-in step answered the refusal: 403,
// passkeys disabled, in the reader's language and not as the server's fault.
func passkey_host_answered(t *testing.T, what string, answer *httptest.ResponseRecorder) {
	t.Helper()
	var body struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	json.Unmarshal(answer.Body.Bytes(), &body)
	if answer.Code != http.StatusForbidden || body.Error != "passkey_disabled" {
		t.Errorf("THE POINT: %s answered %d %s, want 403 passkey_disabled", what, answer.Code, answer.Body.String())
	} else if body.Message == "" || body.Message == "errors.passkey_disabled" {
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
	if refusal.Status != http.StatusForbidden || refusal.Key != "errors.passkey_disabled" {
		t.Errorf("%s was refused %d %s, want 403 errors.passkey_disabled", what, refusal.Status, refusal.Key)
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
	passkey_host_domain(t, "mochi.example")
	passkey_host_registered(t, "lapsed.example", true)
	const lapsed = "https://lapsed.example"
	thread.SetLocal("origin", lapsed)

	ceremony, credential, passkey := passkey_test_made(t, thread, lapsed, "lapsed.example")
	if result, err := passkey_test_finish(thread, ceremony, credential); err != nil || result == sl.None {
		t.Fatalf("CONTROL: registering a passkey on a verified domain failed: %v %v", result, err)
	}
	signin, answer := passkey_host_signin(lapsed)
	if signin == "" {
		t.Fatalf("CONTROL: a sign-in on a verified domain did not begin: %d %s", answer.Code, answer.Body.String())
	}
	if answer := passkey_host_signed(t, passkey, signin, lapsed, "lapsed.example"); answer.Code != http.StatusOK {
		t.Fatalf("CONTROL: a sign-in on a verified domain answered %d %s", answer.Code, answer.Body.String())
	}

	// Begun while the domain is the server's, finished after it has gone.
	signin, _ = passkey_host_signin(lapsed)
	step := passkey_test_begin(t, thread)
	registration, made, _ := passkey_test_made(t, thread, lapsed, "lapsed.example")
	if err := domain_delete("lapsed.example"); err != nil {
		t.Fatal(err)
	}

	_, answer = passkey_host_signin(lapsed)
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

// Which hosts a server with a domain of its own runs ceremonies on: its
// domain at any port, a verified domain and loopback; not another host, a
// domain it has not verified, or an address it is reached at.
func TestPasskeyCeremoniesRunOnlyOnServedHosts(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey_host_domain(t, "Mochi.example")
	passkey_host_registered(t, "custom.example", true)
	passkey_host_registered(t, "pending.example", false)

	for _, test := range []struct {
		origin string
		served bool
	}{
		{"https://mochi.example", true},
		{"https://mochi.example:8443", true},
		{"https://custom.example", true},
		{"http://localhost:8081", true},
		{"http://127.0.0.1:8081", true},
		{"http://[::1]:8081", true},
		{"https://elsewhere.example", false},
		{"https://pending.example", false},
		{"http://192.0.2.1:8081", false},
	} {
		thread.SetLocal("origin", test.origin)
		ceremony, answer := passkey_host_signin(test.origin)
		err := passkey_host_registration(thread)
		if test.served {
			if ceremony == "" {
				t.Errorf("THE POINT: a sign-in at %s did not begin: %d %s", test.origin, answer.Code, answer.Body.String())
			}
			if err != nil {
				t.Errorf("THE POINT: a registration at %s did not begin: %v", test.origin, err)
			}
			continue
		}
		passkey_host_answered(t, "a sign-in at "+test.origin, answer)
		passkey_host_refused(t, "a registration at "+test.origin, err)
	}
}

// A registered domain the server has not verified is routed, and so runs
// ceremonies, only where the operator has switched verification off, as
// domain_match routes it.
func TestPasskeyCeremoniesFollowTheDomainVerificationSetting(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey_host_domain(t, "mochi.example")
	passkey_host_registered(t, "pending.example", false)
	saved := setting_effective("domains_verification")
	t.Cleanup(func() { setting_set("domains_verification", saved) })
	const pending = "https://pending.example"
	thread.SetLocal("origin", pending)

	setting_set("domains_verification", "false")
	if ceremony, answer := passkey_host_signin(pending); ceremony == "" {
		t.Errorf("THE POINT: with verification off, a sign-in at a registered domain did not begin: %d %s", answer.Code, answer.Body.String())
	}
	if err := passkey_host_registration(thread); err != nil {
		t.Errorf("THE POINT: with verification off, a registration at a registered domain did not begin: %v", err)
	}
	_, answer := passkey_host_signin("https://elsewhere.example")
	passkey_host_answered(t, "with verification off, a sign-in at a domain not registered", answer)

	setting_set("domains_verification", "true")
	_, answer = passkey_host_signin(pending)
	passkey_host_answered(t, "with verification on, a sign-in at an unverified domain", answer)
	passkey_host_refused(t, "with verification on, a registration at an unverified domain", passkey_host_registration(thread))
}

// A server with no domain of its own is reached by whatever name its operator
// gives it, and runs ceremonies on any host, as it always has.
func TestPasskeyCeremoniesRunOnAnyHostWithoutAServerDomain(t *testing.T) {
	load_core_labels()
	thread := passkey_test_thread(t)
	passkey_host_domain(t, "")

	for _, origin := range []string{"https://anything.example", "http://192.0.2.1:8081"} {
		thread.SetLocal("origin", origin)
		if ceremony, answer := passkey_host_signin(origin); ceremony == "" {
			t.Errorf("THE POINT: without a server domain, a sign-in at %s did not begin: %d %s", origin, answer.Code, answer.Body.String())
		}
		if err := passkey_host_registration(thread); err != nil {
			t.Errorf("THE POINT: without a server domain, a registration at %s did not begin: %v", origin, err)
		}
	}
}
