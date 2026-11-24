// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import "testing"

// TestReauthentication covers the step-up proof engine: the required-factor
// policy (oauth re-verifies as oauth, recovery excluded, email default),
// single- and multi-factor accrual, and that a proof is single-use,
// user-scoped, expiry-checked, and rejected while incomplete.
func TestReauthentication(t *testing.T) {
	create_test_sessions_db(t)

	db := db_open("db/sessions.db")

	// Required-factor policy. Nothing configured -> nothing specifically
	// required (any one usable factor satisfies the step-up).
	if got := reauthentication_required(&User{Methods: ""}); len(got) != 0 {
		t.Errorf("no methods required = %v, want empty", got)
	}
	// OAuth is asked of a step-up while the user holds an identity this
	// server can still verify (user_method_enforced).
	db_open("db/users.db").exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	db_open("db/users.db").exec("insert into oauth (user, provider, subject, created) values ('u-oauth', 'google', 's1', 1)")
	db_open("db/settings.db").exec("create table settings (name text primary key, value text not null)")
	setting_set("oauth_google_client_id", "id")
	setting_set("oauth_google_client_secret", "secret")
	if got := reauthentication_required(&User{UID: "u-oauth", Methods: "oauth"}); len(got) != 1 || got[0] != "oauth" {
		t.Errorf("oauth required = %v, want [oauth]", got)
	}
	if got := reauthentication_required(&User{Methods: "email,totp,recovery"}); len(got) != 2 || got[0] != "email" || got[1] != "totp" {
		t.Errorf("required = %v, want [email totp] (recovery excluded)", got)
	}

	// Single-factor (email-only): one verify yields a usable, single-use token.
	alice := &User{UID: "u-alice", Username: "alice@example.com", Methods: "email"}
	token, remaining := reauthentication_advance(alice, "s-1", "email")
	if token == "" || len(remaining) != 0 {
		t.Fatalf("email-only advance = (%q, %v), want a token and no remaining", token, remaining)
	}
	if !reauthentication_consume(alice, "s-1", token) {
		t.Error("valid proof rejected")
	}
	if reauthentication_consume(alice, "s-1", token) {
		t.Error("proof reusable after consume")
	}

	// Multi-factor (email,totp): no token until both factors clear.
	bob := &User{UID: "u-bob", Username: "bob@example.com", Methods: "email,totp"}
	if tok, rem := reauthentication_advance(bob, "s-1", "email"); tok != "" || len(rem) != 1 || rem[0] != "totp" {
		t.Fatalf("bob email advance = (%q, %v), want no token and remaining [totp]", tok, rem)
	}
	tok, rem := reauthentication_advance(bob, "s-1", "totp")
	if tok == "" || len(rem) != 0 {
		t.Fatalf("bob totp advance = (%q, %v), want a token", tok, rem)
	}
	if !reauthentication_consume(bob, "s-1", tok) {
		t.Error("bob's completed proof rejected")
	}

	// Decoupling guarantee: OAuth re-verifies as its own oauth factor and never
	// satisfies a required email factor, so an email-required user who only
	// clears oauth still owes email (an OAuth sign-in can't substitute for inbox
	// control).
	frank := &User{UID: "u-frank", Username: "frank@example.com", Methods: "email"}
	if tok, rem := reauthentication_advance(frank, "s-1", "oauth"); tok != "" || len(rem) != 1 || rem[0] != "email" {
		t.Fatalf("frank oauth advance = (%q, %v), want no token and remaining [email]", tok, rem)
	}

	// An incomplete proof is not consumable even if its id is known.
	dave := &User{UID: "u-dave", Methods: "email,totp"}
	reauthentication_advance(dave, "s-1", "email")
	var row Reauthentication
	if db.scan(&row, "select id, user, session, methods, expires from reauthentication where user=?", dave.UID) {
		if reauthentication_consume(dave, "s-1", row.Id) {
			t.Error("incomplete proof consumed")
		}
	} else {
		t.Error("dave's accrual row not found")
	}

	// Rejections: nil user, empty, unknown, expired.
	if reauthentication_consume(nil, "s-1", "x") {
		t.Error("nil user accepted")
	}
	if reauthentication_consume(alice, "s-1", "") {
		t.Error("empty token accepted")
	}
	if reauthentication_consume(alice, "s-1", "nope") {
		t.Error("unknown token accepted")
	}
	db.exec("insert into reauthentication (id, user, methods, expires) values ('stale', 'u-alice', 'email', ?)", now()-1)
	if reauthentication_consume(alice, "s-1", "stale") {
		t.Error("expired token accepted")
	}

	// User-scoped: one user's token can't be consumed by another.
	carol := &User{UID: "u-carol", Username: "carol@example.com", Methods: "email"}
	ctok, _ := reauthentication_advance(carol, "s-1", "email")
	if reauthentication_consume(alice, "s-1", ctok) {
		t.Error("another user's token accepted")
	}
	if !reauthentication_consume(carol, "s-1", ctok) {
		t.Error("carol's own token rejected after the cross-user attempt")
	}
}

// Two step-ups in one session before either is spent - two tabs, or two
// gated actions in parallel - were answered the same proof, as it is also the
// row a step-up accrues on, so the second to spend it was refused as failed
// or expired. A complete proof starts the next step-up afresh; an incomplete
// one is still where a second factor accrues.
func TestReauthenticationProofsInOneSessionAreTheirOwn(t *testing.T) {
	create_test_sessions_db(t)
	admin := &User{UID: "u-admin", Username: "admin@example.com", Methods: "email"}
	first, _ := reauthentication_advance(admin, "s-1", "email")
	second, _ := reauthentication_advance(admin, "s-1", "email")
	if first == "" || second == "" {
		t.Fatalf("advance answered %q and %q, want two proofs", first, second)
	}
	if first == second {
		t.Error("THE POINT: two step-ups in one session were answered the same proof")
	}
	if !reauthentication_consume(admin, "s-1", first) || !reauthentication_consume(admin, "s-1", second) {
		t.Error("THE POINT: of two step-ups in one session, one could not spend its proof")
	}

	// CONTROL: two factors still accrue on one proof.
	bob := &User{UID: "u-bob", Username: "bob@example.com", Methods: "email,totp"}
	if token, _ := reauthentication_advance(bob, "s-1", "email"); token != "" {
		t.Fatalf("one of two factors answered a proof %q", token)
	}
	if token, _ := reauthentication_advance(bob, "s-1", "totp"); token == "" || !reauthentication_consume(bob, "s-1", token) {
		t.Error("CONTROL: the second factor did not complete the proof the first began")
	}
}
