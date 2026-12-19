// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// reauthenticated_thread marks a test thread as a request that has passed a
// step-up (reauthentication_mark), as removing a hosted account asks.
func reauthenticated_thread(thread *sl.Thread) *sl.Thread {
	reauthentication_mark(thread)
	return thread
}

// reauthentication_removal_env is a user holding a hosted fediverse account on
// rooty@example.com, and a thread of an app allowed to remove accounts, in a
// request that has passed no step-up.
func reauthentication_removal_env(t *testing.T) (*User, string, *sl.Thread) {
	t.Helper()
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	id := handle_test_rooty(t, root)
	app := create_external_app("app2")
	if err := permission_grant(root, app.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	thread := create_test_thread(root, app)
	thread.SetLocal("context", context.Background())
	return root, id, thread
}

// reauthentication_account_held reports whether the user still has the account.
func reauthentication_account_held(user *User, id string) bool {
	held, _ := db_user(user, "user").exists("select 1 from accounts where id=?", id)
	return held
}

// Removing a hosted account takes what it published and its followers, which
// signing in again does not bring back, so core asks for the step-up itself,
// whichever app or action removes it: mochi.account.remove refuses a hosted
// account in a request that passed none, and removes it in one that did. Any
// other account goes as before.
func TestHostedAccountRemovalNeedsAStepUp(t *testing.T) {
	root, id, thread := reauthentication_removal_env(t)
	fn := sl.NewBuiltin("mochi.account.remove", api_account_remove)

	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); !refused(err, "errors.reauthentication_required", "") {
		t.Errorf("THE POINT: removing a hosted account with no step-up answered %v, want errors.reauthentication_required", err)
	}
	if !reauthentication_account_held(root, id) {
		t.Fatal("THE POINT: the hosted account went with no step-up")
	}

	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('u9', 'url', '', 'https://hooks.example/u9', '{}', 1, 1)")
	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String("u9")}, nil); err != nil || value != sl.True {
		t.Errorf("CONTROL: an account that is not hosted, removed with no step-up, answered %v %v", value, err)
	}

	reauthentication_mark(thread)
	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("CONTROL: removing the hosted account after a step-up answered %v %v", value, err)
	}
	if reauthentication_account_held(root, id) {
		t.Error("CONTROL: the hosted account stayed after a step-up removed it")
	}
}

// Releasing a name removes the hosted accounts on it (handle_free), so
// mochi.handle.release asks for the step-up removing one does, and asks
// nothing of a name no account is on: an app that removed the account first,
// with its step-up, then frees the name in the same request, and one that
// frees a name it reserved and never used, as forums does.
func TestHandleReleaseOfAnOccupiedNameNeedsAStepUp(t *testing.T) {
	root, id, thread := reauthentication_removal_env(t)
	fn := sl.NewBuiltin("mochi.handle.release", api_handle_release)
	release := func(name string) error {
		_, err := api_handle_release(thread, fn, sl.Tuple{sl.String(name)}, []sl.Tuple{{sl.String("domain"), sl.String("example.com")}})
		return err
	}

	if err := release("rooty"); !refused(err, "errors.reauthentication_required", "") {
		t.Errorf("THE POINT: releasing a name a hosted account is on, with no step-up, answered %v, want errors.reauthentication_required", err)
	}
	if !reauthentication_account_held(root, id) || handle_get("example.com", "rooty") == nil {
		t.Fatal("THE POINT: the name or its account went with no step-up")
	}

	if _, err := handle_reserve(root, "example.com", "spare", "handle"); err != nil {
		t.Fatal(err)
	}
	if err := release("spare"); err != nil {
		t.Errorf("CONTROL: releasing a name no account is on, with no step-up, answered %v", err)
	}

	reauthentication_mark(thread)
	if err := release("rooty"); err != nil {
		t.Fatalf("CONTROL: releasing the name after a step-up answered %v", err)
	}
	if reauthentication_account_held(root, id) || handle_get("example.com", "rooty") != nil {
		t.Error("CONTROL: the name or its account stayed after a step-up released it")
	}
}

// mochi.handle.release refuses a release it could never make as the caller's
// mistake, before it asks for the step-up and whatever the step-up's state:
// a missing domain as a bad request, a name not reserved there as not found
// and another user's name as not theirs. These used to abort as a 500, and
// another user's occupied name asked for a step-up it would then refuse.
func TestHandleReleaseRefusesWhatItCannotRelease(t *testing.T) {
	root, _, _ := reauthentication_removal_env(t)
	alice := user_by_uid("u-alice")
	if alice == nil {
		t.Fatal("CONTROL: no alice")
	}
	app := create_external_app("app3")
	if err := permission_grant(alice, app.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	fn := sl.NewBuiltin("mochi.handle.release", api_handle_release)
	release := func(name string, domain string) error {
		_, err := api_handle_release(thread, fn, sl.Tuple{sl.String(name)}, []sl.Tuple{{sl.String("domain"), sl.String(domain)}})
		return err
	}
	answered := func(err error, key string, status int) bool {
		var refusal *Refusal
		return errors.As(err, &refusal) && refusal.Key == key && refusal.Status == status
	}

	if err := release("alice", ""); !answered(err, "errors.invalid_request", http.StatusBadRequest) {
		t.Errorf("THE POINT: a release naming no domain answered %v, want errors.invalid_request 400", err)
	}
	if err := release("nobody", "example.com"); !answered(err, "errors.not_found", http.StatusNotFound) {
		t.Errorf("THE POINT: a release of a name not reserved answered %v, want errors.not_found 404", err)
	}
	if err := release("rooty", "example.com"); !answered(err, "errors.handle_not_held", http.StatusForbidden) {
		t.Errorf("THE POINT: a release of another user's occupied name, with no step-up, answered %v, want errors.handle_not_held 403", err)
	}
	if handle_get("example.com", "rooty") == nil || handle_get("example.com", "rooty").User != root.UID {
		t.Fatal("THE POINT: another user's name went")
	}

	if err := release("alice", "example.com"); !answered(err, "errors.reauthentication_required", http.StatusBadRequest) {
		t.Errorf("CONTROL: a release of her own occupied name, with no step-up, answered %v, want errors.reauthentication_required", err)
	}
	reauthentication_mark(thread)
	if err := release("alice", "example.com"); err != nil {
		t.Errorf("CONTROL: a release of her own name after a step-up answered %v", err)
	}
	if handle_get("example.com", "alice") != nil {
		t.Error("CONTROL: her name stayed after a step-up released it")
	}
}

// mochi.user.session.reauthenticate marks the request once it spends a proof
// of the caller's own session, and not for a proof it refuses.
func TestReauthenticateMarksTheRequest(t *testing.T) {
	create_test_sessions_db(t)
	user := create_permission_test_user(t, "u-mark")
	app := create_external_app("app2")
	if err := permission_grant(user, app.id, "user/reauthentication/write"); err != nil {
		t.Fatal(err)
	}
	fn := sl.NewBuiltin("mochi.user.session.reauthenticate", api_user_session_reauthenticate)
	token, _ := reauthentication_advance(user, "s-mark", "email")
	if token == "" {
		t.Fatal("CONTROL: no proof made")
	}

	other := create_test_thread(user, app)
	other.SetLocal("session", "s-other")
	if value, err := api_user_session_reauthenticate(other, fn, sl.Tuple{sl.String(token)}, nil); err != nil || value != sl.False {
		t.Fatalf("CONTROL: another session's spend of the proof answered %v %v", value, err)
	}
	if reauthenticated(other) {
		t.Error("THE POINT: a refused proof marked the request as stepped up")
	}

	thread := create_test_thread(user, app)
	thread.SetLocal("session", "s-mark")
	if reauthenticated(thread) {
		t.Fatal("CONTROL: the request is marked before any step-up")
	}
	if value, err := api_user_session_reauthenticate(thread, fn, sl.Tuple{sl.String(token)}, nil); err != nil || value != sl.True {
		t.Fatalf("THE POINT: the session's own spend of its proof, under user/reauthentication/write, answered %v %v", value, err)
	}
	if !reauthenticated(thread) {
		t.Error("THE POINT: the spent proof did not mark the request")
	}
}

// mochi.user.session.reauthenticate is gated on user/reauthentication/write
// alone: an app holding neither it nor user/sessions/write is refused, and so
// is one holding only user/sessions/write, which gated it before and also
// revokes the user's sessions.
func TestReauthenticateHasAPermissionOfItsOwn(t *testing.T) {
	create_test_sessions_db(t)
	user := create_permission_test_user(t, "u-own")
	fn := sl.NewBuiltin("mochi.user.session.reauthenticate", api_user_session_reauthenticate)
	spend := func(app *App) (sl.Value, error) {
		token, _ := reauthentication_advance(user, "s-own", "email")
		if token == "" {
			t.Fatal("CONTROL: no proof made")
		}
		thread := create_test_thread(user, app)
		thread.SetLocal("session", "s-own")
		return api_user_session_reauthenticate(thread, fn, sl.Tuple{sl.String(token)}, nil)
	}
	var permission *PermissionError
	if _, err := spend(create_external_app("stranger")); !errors.As(err, &permission) || permission.Permission != "user/reauthentication/write" {
		t.Errorf("THE POINT: an app holding neither permission spent a proof: %v", err)
	}
	older := create_external_app("older")
	if err := permission_grant(user, older.id, "user/sessions/write"); err != nil {
		t.Fatal(err)
	}
	if _, err := spend(older); !errors.As(err, &permission) || permission.Permission != "user/reauthentication/write" {
		t.Errorf("THE POINT: an app holding only user/sessions/write spent a proof: %v", err)
	}
	holder := create_external_app("holder")
	if err := permission_grant(user, holder.id, "user/reauthentication/write"); err != nil {
		t.Fatal(err)
	}
	if value, err := spend(holder); err != nil || value != sl.True {
		t.Errorf("CONTROL: an app holding user/reauthentication/write answered %v %v", value, err)
	}
}

// An app that only asks for a step-up, as forums does before its community
// goes, checks the factors with user/authentication/sign, as a passkey's
// assertion is checked: the authenticator's code and the OAuth step-up need
// no power over the factors. Settling an enrolment still does, and an app
// holding neither is refused.
func TestStepUpFactorsNeedOnlyTheSigningPermission(t *testing.T) {
	user := guessing_env(t, "u-sign", "sign@example.com")
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	begin := sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin)
	finish := sl.NewBuiltin("mochi.user.oauth.verify.finish", api_user_oauth_verify_finish)
	signer := create_external_app("signer")
	if err := permission_grant(user, signer.id, "user/authentication/sign"); err != nil {
		t.Fatal(err)
	}
	stranger := create_external_app("stranger")

	thread := create_test_thread(user, signer)
	result, err := api_user_totp_verify(thread, verify, sl.Tuple{sl.String(guessing_right(t))}, nil)
	if err != nil {
		t.Fatalf("THE POINT: an app holding user/authentication/sign could not check the authenticator for a step-up: %v", err)
	}
	if answer, ok := result.(*sl.Dict); !ok || answer.Len() == 0 {
		t.Errorf("THE POINT: the step-up check answered %v, want its result", result)
	}
	for _, c := range []struct {
		name string
		call func() error
	}{
		{"oauth.verify.begin", func() error {
			_, err := api_user_oauth_verify_begin(create_test_thread(user, signer), begin, sl.Tuple{sl.String("google"), sl.String("challenge")}, nil)
			return err
		}},
		{"oauth.verify.finish", func() error {
			_, err := api_user_oauth_verify_finish(create_test_thread(user, signer), finish, sl.Tuple{sl.String("verifier")}, nil)
			return err
		}},
	} {
		var permission *PermissionError
		if err := c.call(); errors.As(err, &permission) {
			t.Errorf("THE POINT: %s refused an app holding user/authentication/sign: %v", c.name, err)
		}
	}

	var permission *PermissionError
	if _, err := api_user_totp_verify(create_test_thread(user, stranger), verify, sl.Tuple{sl.String(guessing_right(t))}, nil); !errors.As(err, &permission) {
		t.Errorf("CONTROL: an app holding neither permission checked the authenticator: %v", err)
	}
	if _, err := api_user_oauth_verify_begin(create_test_thread(user, stranger), begin, sl.Tuple{sl.String("google"), sl.String("challenge")}, nil); !errors.As(err, &permission) {
		t.Errorf("CONTROL: an app holding neither permission began an OAuth step-up: %v", err)
	}

	db_open("db/users.db").exec("update totp set pending=? where user=?", guessing_secret, user.UID)
	db_open("db/users.db").exec("update totp set secret='JBSWY3DPEHPK3PXP' where user=?", user.UID)
	account_stepup.reset(user.UID)
	if result, err := api_user_totp_verify(create_test_thread(user, signer), verify, sl.Tuple{sl.String(guessing_right(t))}, nil); err != nil || result == sl.True {
		t.Errorf("THE POINT: an app holding only user/authentication/sign settled an enrolment: %v %v", result, err)
	}
	if pending, _ := db_open("db/users.db").row("select pending from totp where user=?", user.UID); row_string(pending, "pending") == "" {
		t.Error("THE POINT: the enrolment was settled by an app holding only user/authentication/sign")
	}
}

// Forums asks for a step-up before its hosted group account goes, and a
// restricted permission comes only from a default grant: so Forums holds what
// the step-up's checks and its spend need, and nothing that changes the
// user's factors or ends their sessions.
func TestForumsHoldsTheStepUpGrants(t *testing.T) {
	held := map[string]bool{}
	for _, app := range apps_default {
		if app.Name != "Forums" {
			continue
		}
		for _, grant := range app.Permissions {
			held[grant.Permission] = true
		}
	}
	for _, permission := range []string{"user/authentication/read", "user/authentication/sign", "user/reauthentication/write", "user/verification/write"} {
		if !held[permission] {
			t.Errorf("THE POINT: Forums has no default grant of %s, which its step-up needs", permission)
		}
	}
	if held["user/authentication/write"] {
		t.Error("THE POINT: Forums holds user/authentication/write, the power to change the user's factors, which a step-up does not need")
	}
	if held["user/sessions/write"] {
		t.Error("THE POINT: Forums holds user/sessions/write, the power to revoke the user's sessions and other apps' tokens, which a step-up does not need")
	}
}

// reauthentication_provider_source is an app whose function removes an
// account, as the notifications app's accounts/remove does for settings.
const reauthentication_provider_source = `
def function_remove(context, id):
    return mochi.account.remove(id)
`

// A step-up passed in a request holds in the function another app's call
// runs, as settings removes an account through the notifications app's
// function: the removal goes through after the caller's step-up, and is
// refused in a request that passed none.
func TestServiceCallCarriesTheStepUp(t *testing.T) {
	root, id, _ := reauthentication_removal_env(t)
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	original := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = original })
	star := filepath.Join(t.TempDir(), "provider.star")
	if err := os.WriteFile(star, []byte(reauthentication_provider_source), 0o600); err != nil {
		t.Fatal(err)
	}
	av := &AppVersion{Version: "1.0", Execute: []string{star}, Services: []string{"provider"}, Functions: map[string]AppFunction{
		"remove": {Function: "function_remove", Open: true},
	}}
	av.Architecture.Engine = "starlark"
	av.Architecture.Version = 4
	provider := &App{id: "provider", internal: av}
	av.app = provider
	saved := apps
	apps = map[string]*App{"provider": provider}
	resolution_invalidate()
	t.Cleanup(func() {
		apps = saved
		resolution_invalidate()
	})
	if err := permission_grant(root, provider.id, "accounts/write"); err != nil {
		t.Fatal(err)
	}
	caller := create_external_app("caller")
	call := func(thread *sl.Thread) (sl.Value, error) {
		thread.SetLocal("context", context.Background())
		return api_service_call(thread, sl.NewBuiltin("mochi.service.call", nil), sl.Tuple{sl.String("provider"), sl.String("remove"), sl.String(id)}, nil)
	}

	if _, err := call(create_test_thread(root, caller)); !refused(err, "errors.reauthentication_required", "") {
		t.Errorf("CONTROL: the function removed the hosted account for a request with no step-up: %v", err)
	}
	if !reauthentication_account_held(root, id) {
		t.Fatal("CONTROL: the hosted account went with no step-up")
	}

	if value, err := call(reauthenticated_thread(create_test_thread(root, caller))); err != nil || value != sl.True {
		t.Fatalf("THE POINT: the caller's step-up did not reach the function it called: %v %v", value, err)
	}
	if reauthentication_account_held(root, id) {
		t.Error("THE POINT: the hosted account stayed after the function removed it")
	}
}
