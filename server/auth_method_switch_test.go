// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The operator's switch for a sign-in method holds at every verifier, and
// wins over what an account requires.

package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// TestOperatorSwitchWinsOverRequiredMethods: a method the operator has
// disabled is required of no account, at login or at step-up.
func TestOperatorSwitchWinsOverRequiredMethods(t *testing.T) {
	test_data_directory(t)
	db_create()
	user := &User{UID: "u-switch", Methods: "email,totp"}
	if got := auth_remaining_after(user, map[string]bool{}); !slices.Equal(got, []string{"email", "totp"}) {
		t.Fatalf("CONTROL: remaining = %v", got)
	}
	setting_set("auth_totp", "disabled")
	if got := auth_remaining_after(user, map[string]bool{}); !slices.Equal(got, []string{"email"}) {
		t.Errorf("THE POINT: remaining with the authenticator switched off = %v, want [email]", got)
	}
	if got := reauthentication_required(user); !slices.Equal(got, []string{"email"}) {
		t.Errorf("THE POINT: step-up requires %v with the authenticator switched off, want [email]", got)
	}
}

// TestVerifiersRefuseAnOperatorDisabledMethod: switching a method off stops
// the server accepting it, not just the login page offering it.
func TestVerifiersRefuseAnOperatorDisabledMethod(t *testing.T) {
	user := guessing_env(t, "u-off", "off@example.com")
	setting_set("auth_totp", "disabled")
	right := guessing_right(t)
	if w := guessing_totp("off@example.com", right); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: /_/auth/totp took a code with the authenticator switched off: %d %s", w.Code, w.Body.String())
	}

	// The step-up builtin, which refuses before the code is spent.
	thread := create_test_thread(user, create_internal_app("settings"))
	used := func() int64 {
		row, _ := db_open("db/users.db").row("select used from totp where user='u-off'")
		return row_int(row, "used")
	}
	before := used()
	result, err := api_user_totp_verify(thread, sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify), sl.Tuple{sl.String(right)}, nil)
	if err != nil || result != sl.None {
		t.Errorf("THE POINT: the step-up took a code with the authenticator switched off: %v %v", result, err)
	}
	if used() != before {
		t.Error("THE POINT: the step-up spent a code with the authenticator switched off")
	}

	// The second factor of a sign-in.
	partial := random_alphanumeric(32)
	partial_create(db_open("db/sessions.db"), partial, "u-off", "email", "totp", now()+300)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/methods", strings.NewReader(`{"partial":"`+partial+`","method":"totp","code":"`+right+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	web_auth_mfa(c)
	if w.Code != http.StatusBadRequest {
		t.Errorf("THE POINT: the second factor took a code with the authenticator switched off: %d %s", w.Code, w.Body.String())
	}

	// The emailed code, before it is spent: redeeming one could sign up.
	setting_set("auth_email", "disabled")
	sessions := db_open("db/sessions.db")
	sessions.exec("insert into codes (code, username, expires) values ('EMAILCODE', 'fresh@example.com', ?)", now()+3600)
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/verify", strings.NewReader(`{"code":"EMAILCODE"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	web_login_verify(c)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: /_/auth/verify took a code with email switched off: %d %s", w.Code, w.Body.String())
	}
	if row, _ := sessions.row("select 1 from codes where code='EMAILCODE'"); row == nil {
		t.Error("the refused code was spent")
	}
	if user_by_username("fresh@example.com") != nil {
		t.Error("THE POINT: a code redeemed with email switched off made an account")
	}

	// Every step-up verifier's result, the emailed code's included.
	if result := reauthentication_result(user, "", "email"); result != sl.None {
		t.Errorf("THE POINT: a step-up accrued a factor the operator switched off: %v", result)
	}

	// The step-up's emailed code, refused before it is spent.
	sessions.exec("insert into codes (code, username, expires) values ('STEPCODE', 'off@example.com', ?)", now()+3600)
	if result, err := api_user_code_verify(thread, sl.NewBuiltin("mochi.user.code.verify", api_user_code_verify), sl.Tuple{sl.String("STEPCODE")}, nil); err != nil || result != sl.None {
		t.Errorf("THE POINT: the step-up took an emailed code with email switched off: %v %v", result, err)
	}
	if row, _ := sessions.row("select 1 from codes where code='STEPCODE'"); row == nil {
		t.Error("THE POINT: the step-up spent an emailed code with email switched off")
	}
	setting_set("auth_oauth", "disabled")
	users := db_open("db/users.db")
	users.exec("insert into oauth (user, provider, subject, created) values ('u-off', 'github', 'gh-off', 1)")
	if oauth_reauthentication_owned(users, "github", "gh-off", user) {
		t.Error("THE POINT: an OAuth step-up counted with OAuth switched off")
	}
	setting_set("auth_passkey", "disabled")
	thread.SetLocal("origin", "http://localhost:8081")
	thread.SetLocal("loopback", true)
	result, err = api_user_passkey_verify_finish(thread, sl.NewBuiltin("mochi.user.passkey.verify.finish", api_user_passkey_verify_finish), sl.Tuple{sl.String("ceremony"), sl.String("{}")}, nil)
	if err != nil || result != sl.None {
		t.Errorf("THE POINT: a passkey step-up went on with passkeys switched off: %v %v", result, err)
	}
}

// TestNetworkSignInHonoursTheOperatorSwitch: a sign-in with a Mastodon
// account is an OAuth sign-in, which the operator's switch for OAuth stops at
// its completion too, for a ceremony begun before the switch.
func TestNetworkSignInHonoursTheOperatorSwitch(t *testing.T) {
	alice := network_login_env(t)
	fake := create_mastodon_fake(t)
	host := fake_host(fake.server)
	subject := fake.server.URL + "/@alice"
	profile := &linked_profile{ID: subject, Address: "@alice@" + host, Name: "Alice", Server: host}
	linked_store(alice, "mastodon", profile, map[string]any{"token": "mtok"})
	// The account signs alice in, as signing in with it once made it do
	// (linked_signin): a link alone does not.
	linked_signin(alice, "mastodon", profile)
	db_open("db/users.db").exec("update users set methods='oauth' where uid=?", alice.UID)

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
	setting_set("auth_oauth", "disabled")
	r := network_login_callback("mastodon", "state="+consent.Query().Get("state")+"&code=code-1", cookie_named(w, oauth_binding_cookie))
	if !strings.Contains(r.Header().Get("Location"), "oauth_disallowed") {
		t.Errorf("THE POINT: a Mastodon sign-in went through with OAuth switched off: %d %q", r.Code, r.Header().Get("Location"))
	}
}

// TestEmailCannotBeSwitchedOffWhileAnAccountHasNoOtherWay: the switch that
// drops email codes from every sign-in waits until every account has another.
func TestEmailCannotBeSwitchedOffWhileAnAccountHasNoOtherWay(t *testing.T) {
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role) values ('u-admin', 'admin@example.com', 'administrator')")
	users.exec("insert into users (uid, username) values ('u-mail', 'mail@example.com')")
	users.exec("insert into totp (user, secret, verified, created) values ('u-admin', 'JBSWY3DPEHPK3PXP', 1, 1)")
	admin := &User{UID: "u-admin", Username: "admin@example.com", Role: "administrator"}
	thread := create_test_thread(admin, create_internal_app("settings"))
	set := sl.NewBuiltin("mochi.setting.set", api_setting_set)
	_, err := api_setting_set(thread, set, sl.Tuple{sl.String("auth_email"), sl.String("disabled")}, nil)
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Key != "errors.email_stranded" {
		t.Errorf("THE POINT: email codes were switched off with an account that has no other way in: %v", err)
	}
	if auth_method_state("email") == "disabled" {
		t.Fatal("THE POINT: the refused switch was written")
	}
	users.exec("insert into totp (user, secret, verified, created) values ('u-mail', 'JBSWY3DPEHPK3PXP', 1, 1)")
	if _, err := api_setting_set(thread, set, sl.Tuple{sl.String("auth_email"), sl.String("disabled")}, nil); err != nil {
		t.Errorf("email codes could not be switched off once every account had another way in: %v", err)
	}
	if auth_method_state("email") != "disabled" {
		t.Error("the switch was not written")
	}
}

// TestMethodCannotBeSwitchedOffWhileAnAccountHasNoOtherWay: switching off
// passkeys, the authenticator or sign-in providers waits, as email codes do,
// until no account has that method as its only way in, the user's own email
// switch counted; and a read of the accounts that fails lets nothing through.
func TestMethodCannotBeSwitchedOffWhileAnAccountHasNoOtherWay(t *testing.T) {
	test_data_directory(t)
	db_create()
	setting_set("oauth_google_client_id", "id")
	setting_set("oauth_google_client_secret", "secret")
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role) values ('u-admin', 'admin@example.com', 'administrator')")
	admin := &User{UID: "u-admin", Username: "admin@example.com", Role: "administrator"}
	thread := create_test_thread(admin, create_internal_app("settings"))
	set := sl.NewBuiltin("mochi.setting.set", api_setting_set)
	for _, c := range []struct {
		setting string
		method  string
		only    string // the statement that gives u-only the method as its one way in
	}{
		{"auth_passkey", "passkey", "insert into credentials (id, user, public_key, created) values (x'01', 'u-only', x'00', 1)"},
		{"auth_totp", "totp", "insert into totp (user, secret, verified, created) values ('u-only', 'JBSWY3DPEHPK3PXP', 1, 1)"},
		{"auth_oauth", "oauth", "insert into oauth (user, provider, subject, created) values ('u-only', 'google', 's-only', 1)"},
	} {
		users.exec("delete from users where uid='u-only'")
		users.exec("delete from credentials")
		users.exec("delete from totp")
		users.exec("delete from oauth")
		users.exec("insert into users (uid, username, disabled) values ('u-only', 'only@example.com', 'email')")
		users.exec(c.only)
		_, err := api_setting_set(thread, set, sl.Tuple{sl.String(c.setting), sl.String("disabled")}, nil)
		var refusal *Refusal
		if !errors.As(err, &refusal) || refusal.Status != http.StatusConflict || refusal.Key != "errors.method_stranded" {
			t.Errorf("THE POINT: %s was switched off with an account that has no other way in: %v", c.setting, err)
		}
		if auth_method_state(c.method) == "disabled" {
			t.Fatalf("THE POINT: the refused %s switch was written", c.setting)
		}

		// The user's email codes back on: the account has another way in.
		users.exec("update users set disabled='' where uid='u-only'")
		if _, err := api_setting_set(thread, set, sl.Tuple{sl.String(c.setting), sl.String("disabled")}, nil); err != nil {
			t.Errorf("CONTROL: %s could not be switched off once every account had another way in: %v", c.setting, err)
		}
		if auth_method_state(c.method) != "disabled" {
			t.Errorf("CONTROL: the %s switch was not written", c.setting)
		}
		setting_set(c.setting, "allowed")
	}

	// The accounts cannot be read: nothing is switched off.
	users.exec("alter table users rename to users_away")
	defer users.exec("alter table users_away rename to users")
	_, err := api_setting_set(thread, set, sl.Tuple{sl.String("auth_totp"), sl.String("disabled")}, nil)
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Key != "errors.accounts_unreadable" {
		t.Errorf("THE POINT: a switch-off with the accounts unreadable answered %v, want errors.accounts_unreadable", err)
	}
	if auth_method_state("totp") == "disabled" {
		t.Error("THE POINT: a switch-off was written though the accounts could not be read")
	}
}

// TestExpectedRefusalsAnswerInTheUserLanguage is #971: what a settings page
// offers whatever the state - removing the last way in, unlinking a provider
// not linked, deleting a passkey that is gone, a setting value its pattern
// refuses, a calendar server typed without its scheme - is refused with a
// 4xx and a label in the user's language, not aborted as a server error.
func TestExpectedRefusalsAnswerInTheUserLanguage(t *testing.T) {
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role, disabled) values ('u-only', 'only@example.com', 'administrator', 'email')")
	users.exec("insert into totp (user, secret, verified, created) values ('u-only', 'JBSWY3DPEHPK3PXP', 1, 1)")
	var user User
	if !users.scan(&user, "select uid, username, role, methods, disabled, status from users where uid='u-only'") || user.Disabled != "email" {
		t.Fatalf("CONTROL: the user was not read: %+v", user)
	}
	thread := create_test_thread(&user, create_internal_app("settings"))
	refused := func(what string, status int, key string, err error) {
		t.Helper()
		var refusal *Refusal
		if !errors.As(err, &refusal) || refusal.Status != status || refusal.Key != key {
			t.Errorf("THE POINT: %s answered %v, want a %d refusal %s", what, err, status, key)
		}
	}
	_, err := api_user_totp_disable(thread, sl.NewBuiltin("mochi.user.totp.disable", api_user_totp_disable), nil, nil)
	refused("disabling the only way in", http.StatusConflict, "errors.method_last", err)
	_, err = api_user_oauth_unlink(thread, sl.NewBuiltin("mochi.user.oauth.unlink", api_user_oauth_unlink), sl.Tuple{sl.String("google")}, nil)
	refused("unlinking a provider not linked", http.StatusNotFound, "errors.provider_not_linked", err)
	_, err = api_user_passkey_delete(thread, sl.NewBuiltin("mochi.user.passkey.delete", api_user_passkey_delete), sl.Tuple{sl.String("AQID")}, nil)
	refused("deleting a passkey that is gone", http.StatusNotFound, "errors.credential_not_found", err)
	_, err = api_setting_set(thread, sl.NewBuiltin("mochi.setting.set", api_setting_set), sl.Tuple{sl.String("auth_email"), sl.String("sometimes")}, nil)
	refused("a setting value its pattern refuses", http.StatusBadRequest, "errors.setting_invalid", err)
	_, err = api_account_add(thread, sl.NewBuiltin("mochi.account.add", api_account_add), sl.Tuple{sl.String("caldav")}, []sl.Tuple{{sl.String("url"), sl.String("calendar.example.com")}, {sl.String("username"), sl.String("only")}, {sl.String("password"), sl.String("secret")}})
	refused("a calendar server with no scheme", http.StatusBadRequest, "errors.server_url_invalid", err)
}
