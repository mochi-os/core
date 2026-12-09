// Mochi server: a suspended account is told it is suspended.
//
// user_by_uid returns nil for a suspended user deliberately, so a user.Status
// == "suspended" check placed AFTER that lookup can never run and the caller
// reports whatever its nil branch says instead.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"regexp"
	"strings"
	"testing"
)

// suspended_env creates users.db with one active and one suspended account,
// each carrying a person entity so user_by_uid's OTHER nil - no identity -
// cannot be mistaken for the suspension filter.
func suspended_env(t *testing.T) {
	t.Helper()
	create_web_test_env(t)
	users := db_open("db/users.db")
	// The shared fixture's tables predate these columns, and its entities
	// table carries a user_uid the Entity struct has no field for, so `select
	// *` in identity() fails to scan against it. Build the real schema here.
	users.exec("drop table if exists entities")
	users.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	for _, column := range []string{
		"methods text not null default ''",
		"disabled text not null default ''",
		"status text not null default 'active'",
		"suspended integer not null default 0",
	} {
		users.exec("alter table users add column " + column)
	}
	for _, account := range []struct {
		uid, username string
		suspended     int
	}{
		{"u-suspended", "suspended@example.com", 1},
		{"u-active", "active@example.com", 0},
	} {
		users.exec("insert into users (uid, username, role, suspended, created, updated) values (?, ?, 'user', ?, ?, ?)",
			account.uid, account.username, account.suspended, now(), now())
		users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', ?)",
			"entity-"+account.uid, "fingerprint-"+account.uid, account.uid, account.username)
	}
}

// TestUserByUidHidesASuspendedAccount is the premise every claim below rests
// on. If this ever stops being true, the checks that were removed were not
// dead after all and their removal is a security regression.
func TestUserByUidHidesASuspendedAccount(t *testing.T) {
	suspended_env(t)

	if user_by_uid("u-suspended") != nil {
		t.Fatal("user_by_uid returned a suspended user; every caller treats a non-nil result as an account allowed to act")
	}
	// The same lookup on an otherwise identical active account must succeed,
	// or the nil above proves nothing about the status filter.
	if user_by_uid("u-active") == nil {
		t.Fatal("user_by_uid returned nil for an active account too, so the nil above is not evidence that suspension is what hides a user")
	}
}

// TestUserSuspendedTellsTheReasonsApart: the nil above conflates three
// outcomes - no such user, suspended, no identity - and only the middle one
// may be reported as a suspension.
func TestUserSuspendedTellsTheReasonsApart(t *testing.T) {
	suspended_env(t)

	if !user_suspended("u-suspended") {
		t.Error("a suspended account is not reported as suspended, so its login paths cannot explain the refusal")
	}
	if user_suspended("u-active") {
		t.Error("an active account is reported as suspended")
	}
	if user_suspended("u-nonexistent") {
		t.Error("an unknown uid is reported as suspended, which would turn every not-found into a suspension notice")
	}
	if user_suspended("") {
		t.Error("an empty uid is reported as suspended")
	}
}

// TestUserEnteringAnswersAnAccountWithoutIdentity: a signup abandoned at the
// name step leaves an account with no identity, which user_by_uid hides, so
// the sign-ins that find an account by a provider's identity look it up with
// user_entering instead. It answers that account, and still hides a suspended
// one, with or without an identity.
func TestUserEnteringAnswersAnAccountWithoutIdentity(t *testing.T) {
	suspended_env(t)
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role, created, updated) values ('u-unnamed', 'unnamed@example.com', 'user', ?, ?)", now(), now())
	users.exec("insert into users (uid, username, role, suspended, created, updated) values ('u-unnamed-suspended', 'unnamed-suspended@example.com', 'user', 1, ?, ?)", now(), now())
	users.exec("insert into users (uid, username, role, status, created, updated) values ('u-closing', 'closing@example.com', 'user', 'closing', ?, ?)", now(), now())

	if user_by_uid("u-unnamed") != nil {
		t.Fatal("CONTROL: user_by_uid answered an account with no identity")
	}
	unnamed := user_entering("u-unnamed")
	if unnamed == nil || unnamed.UID != "u-unnamed" || unnamed.Username != "unnamed@example.com" || unnamed.Identity != nil {
		t.Fatalf("THE POINT: user_entering for an account with no identity = %+v, want the account with no identity", unnamed)
	}
	if named := user_entering("u-active"); named == nil || named.Identity == nil || named.Identity.ID != "entity-u-active" {
		t.Errorf("user_entering for an account with an identity = %+v, want it with its identity", named)
	}
	if closing := user_entering("u-closing"); closing == nil {
		t.Error("user_entering refused a closing account, whose sign-in is how its closure is cancelled")
	}
	for _, refused := range []string{"u-suspended", "u-unnamed-suspended", "u-nonexistent", ""} {
		if user := user_entering(refused); user != nil {
			t.Errorf("THE POINT: user_entering(%q) answered %+v, want nil", refused, user)
		}
	}
}

// TestNoSuspendedCheckFollowsUserByUid is the dead code itself. A status check
// placed after the lookup cannot run, and its presence is what made the paths
// look correct on inspection for as long as they did. user_entering filters
// suspended accounts as user_by_uid does.
func TestNoSuspendedCheckFollowsUserByUid(t *testing.T) {
	lookups := regexp.MustCompile(`user_by_uid\(|user_entering\(`)
	for file, functions := range map[string][]string{
		"authentication.go": {"func web_auth_mfa(", "func web_recovery_login("},
		"passkeys.go":       {"func web_passkey_login_finish("},
		"oauth.go":          {"func oauth_login(", "func oauth_mobile_login("},
	} {
		for _, function := range functions {
			body := function_body(t, file, function)
			lookup := -1
			if found := lookups.FindStringIndex(body); found != nil {
				lookup = found[0]
			}
			if lookup < 0 {
				t.Errorf("%s %s no longer looks a user up by uid; this test is checking the wrong function", file, function)
				continue
			}
			if strings.Contains(body[lookup:], `Status == "suspended"`) {
				t.Errorf("%s %s checks the status AFTER user_by_uid, which returns nil for a suspended account - the check cannot run", file, function)
			}
		}
	}
}

// TestEveryLoginPathExplainsSuspension is the other half: removing the dead
// checks must not simply drop the behaviour they were reaching for.
func TestEveryLoginPathExplainsSuspension(t *testing.T) {
	for file, functions := range map[string][]string{
		"authentication.go": {"func web_auth_mfa(", "func web_recovery_login("},
		"passkeys.go":       {"func web_passkey_login_finish("},
		"oauth.go":          {"func oauth_login(", "func oauth_mobile_login("},
	} {
		for _, function := range functions {
			body := function_body(t, file, function)
			if !strings.Contains(body, "user_suspended(") {
				t.Errorf("%s %s cannot tell a suspended account from a missing one, so a suspended user is told the wrong thing", file, function)
			}
		}
	}
}

// TestSuspensionIsCheckedBeforeTheFallback: the order is the whole point. The
// generic answer - 500, "user not found", "provider_error" - has to come
// second, or the suspension branch is unreachable for a different reason.
func TestSuspensionIsCheckedBeforeTheFallback(t *testing.T) {
	for file, pairs := range map[string][][2]string{
		"authentication.go": {
			{"func web_auth_mfa(", "user_not_found"},
			{"func web_recovery_login(", "user_error"},
		},
		"passkeys.go": {{"func web_passkey_login_finish(", "user_not_found"}},
		"oauth.go": {
			{"func oauth_login(", "oauth_user_missing"},
			{"func oauth_mobile_login(", "oauth_user_missing"},
		},
	} {
		for _, pair := range pairs {
			function, fallback := pair[0], pair[1]
			body := function_body(t, file, function)
			suspended := strings.Index(body, "user_suspended(")
			generic := strings.Index(body, fallback)
			if suspended < 0 || generic < 0 {
				t.Errorf("%s %s: could not find both the suspension check and the %q fallback", file, function, fallback)
				continue
			}
			if suspended > generic {
				t.Errorf("%s %s answers %q before checking for a suspension, so the suspension branch never runs", file, function, fallback)
			}
		}
	}
}

// TestLiveSuspendedChecksAreLeftAlone: user_by_username does NOT filter, so
// the check after it is reachable and correct. A sweep that removed every
// post-lookup status check would break the TOTP login path silently.
func TestLiveSuspendedChecksAreLeftAlone(t *testing.T) {
	suspended_env(t)

	user := user_by_username("suspended@example.com")
	if user == nil {
		t.Fatal("user_by_username hid a suspended account; the suspension check in web_auth_totp is now dead too")
	}
	if !user.Suspended || user_status(user) != "suspended" {
		t.Errorf("user_by_username returned suspended %v, status %q, want a suspended account", user.Suspended, user_status(user))
	}

	// Suspension is its own column, so the status of a suspended account is
	// where it is in its life, and a check on it never sees a suspension. The
	// check stands after the code is verified, so it says nothing to a caller
	// who does not have the code (TestTotpSuspensionOnlyAfterTheRightCode).
	body := function_body(t, "authentication.go", "func web_auth_totp(")
	if strings.Contains(body, `Status == "suspended"`) {
		t.Error(`web_auth_totp checks Status == "suspended", which no account has: suspension is users.suspended`)
	}
	verify, suspended := strings.Index(body, "totp_verify("), strings.Index(body, "user_suspended(user.UID)")
	if suspended < 0 {
		t.Error("web_auth_totp no longer checks for a suspension, but its lookup does not filter suspended accounts, so one can now complete TOTP login")
	} else if verify < 0 || suspended < verify {
		t.Error("web_auth_totp answers a suspension before the code is verified")
	}
}

// TestSuspendedLookupCostsNothingOnTheSuccessPath: the extra read is only
// justified because it happens on a failure branch. Called unconditionally it
// would add a query to every login.
func TestSuspendedLookupCostsNothingOnTheSuccessPath(t *testing.T) {
	for file, functions := range map[string][]string{
		"authentication.go": {"func web_auth_mfa(", "func web_recovery_login("},
		"passkeys.go":       {"func web_passkey_login_finish("},
		"oauth.go":          {"func oauth_login(", "func oauth_mobile_login("},
	} {
		for _, function := range functions {
			body := function_body(t, file, function)
			call := regexp.MustCompile(`(?m)^(\s*)if user_suspended\(`).FindStringSubmatch(body)
			if call == nil {
				t.Errorf("%s %s does not guard on user_suspended at all", file, function)
				continue
			}
			// Two tabs or more means it sits inside the enclosing `if user ==
			// nil` block rather than at the function's top level.
			if len(call[1]) < 2 {
				t.Errorf("%s %s calls user_suspended at the top level, so every login pays for the extra read", file, function)
			}
		}
	}
}
