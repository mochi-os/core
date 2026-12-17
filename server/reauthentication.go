// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: step-up re-authentication proofs.
//
// Required factors are the user's login methods minus recovery, so a proof is
// never weaker than login; OAuth counts as its own factor. The accrual and
// proof rows live in sessions.db, so a proof dies with a sessions.db wipe.

package main

import (
	"strings"

	sl "go.starlark.net/starlark"
)

// Reauthentication is one in-progress-then-proof row from sessions.db.
type Reauthentication struct {
	Id      string
	User    string
	Session string
	Methods string
	Expires int64
}

// reauthentication_session is the browser session a step-up is bound to. Set by
// the action dispatcher from the session cookie; empty for anonymous and
// app-token callers, which have no browser session to bind to.
func reauthentication_session(t *sl.Thread) string {
	session, _ := t.Local("session").(string)
	return session
}

// reauthentication_required returns the factors a step-up must re-verify: the
// user's login methods, recovery and any no verifier would accept excluded,
// as at login (auth_remaining_after, user_method_enforced). Empty means any one
// usable factor satisfies it; the verify verbs still refuse a disabled method.
func reauthentication_required(user *User) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range strings.Split(user.Methods, ",") {
		m = strings.TrimSpace(m)
		if m == "" || m == "recovery" || !user_method_enforced(user, m) {
			continue
		}
		if !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	// Email required server-wide is part of the bar at login, so step-up must
	// clear it too (never weaker than login).
	if auth_method_state("email") == "required" && !seen["email"] {
		out = append(out, "email")
	}
	// Past its run of wrong guesses a guessable factor only completes what an
	// unguessable one began, here as at login (auth_tripped_escalate).
	return auth_tripped_escalate(user, out)
}

// reauthentication_proven reports whether the session's step-up in progress
// holds an unguessable factor, which a guessable one may then complete, as a
// sign-in's partial does (partial_proven). A proof already complete is
// another step-up's, as reauthentication_advance treats it, so it counts for
// nothing here.
func reauthentication_proven(user *User, session string) bool {
	var r Reauthentication
	if !db_open("db/sessions.db").scan(&r, "select id, user, session, methods, expires from reauthentication where user=? and session=? and expires>=? order by expires desc limit 1", user.UID, session, now()) {
		return false
	}
	if len(reauthentication_remaining(user, r.Methods)) == 0 {
		return false
	}
	for m := range methods_parse(r.Methods) {
		if !auth_method_guessable(m) {
			return true
		}
	}
	return false
}

// reauthentication_remaining returns the required factors not yet present
// in the completed set (comma-separated).
func reauthentication_remaining(user *User, completed string) []string {
	done := map[string]bool{}
	for _, m := range strings.Split(completed, ",") {
		if m = strings.TrimSpace(m); m != "" {
			done[m] = true
		}
	}
	var remaining []string
	for _, m := range reauthentication_required(user) {
		if !done[m] {
			remaining = append(remaining, m)
		}
	}
	// The opener of a tripped account completes nothing (auth_opened), even
	// once the run that let it in is forgotten.
	if len(remaining) == 0 && auth_opened(user, done) {
		remaining = []string{"totp"}
	}
	return remaining
}

// reauthentication_advance records that factor was just verified for the
// user's in-progress step-up and returns the proof token once every
// required factor is satisfied, else "" and the still-remaining factors.
func reauthentication_advance(user *User, session string, factor string) (string, []string) {
	sessions := db_open("db/sessions.db")
	expires := now() + 300

	var r Reauthentication
	// Bound to the session that started the accrual, not just the account. Two
	// sessions of one account - the owner's browser and someone holding a stolen
	// cookie - otherwise share the row, so a factor either verifies is enough to
	// finish the other's proof. Login partials are bound the same way, via the
	// login_partial cookie; this is the step-up equivalent. A caller with no
	// browser session (an app token) accrues under the empty string, which is its
	// own bucket and never merges with a browser's.
	have := sessions.scan(&r, "select id, user, session, methods, expires from reauthentication where user=? and session=? and expires>=? order by expires desc limit 1", user.UID, session, now())
	// A proof already complete and not yet spent is another step-up's: this
	// one starts its own, or the first to spend the shared proof leaves the
	// other's spend refused.
	if have && len(reauthentication_remaining(user, r.Methods)) == 0 {
		have = false
	}
	id := ""
	methods := ""
	if have {
		id = r.Id
		methods = r.Methods
	}
	if !reauthentication_contains(methods, factor) {
		if methods == "" {
			methods = factor
		} else {
			methods = methods + "," + factor
		}
	}

	if have {
		sessions.exec("update reauthentication set methods=?, expires=? where id=?", methods, expires, id)
	} else {
		id = uid()
		sessions.exec("insert into reauthentication ( id, user, session, methods, expires ) values ( ?, ?, ?, ?, ? )", id, user.UID, session, methods, expires)
	}

	if remaining := reauthentication_remaining(user, methods); len(remaining) > 0 {
		return "", remaining
	}
	return id, nil
}

// reauthentication_consume verifies and consumes a completed step-up proof
// for the user, returning true if the token was valid, unexpired, matched
// the user, and covered the user's required factors. Single-use, as
// code_consume is.
func reauthentication_consume(user *User, session string, token string) bool {
	if user == nil || token == "" {
		return false
	}
	sessions := db_open("db/sessions.db")
	var r Reauthentication
	// Same session as the accrual, for the same reason: a proof minted in one
	// browser must not be spendable from another.
	if !sessions.scan(&r, "delete from reauthentication where id=? and user=? and session=? and expires>=? returning id, user, session, methods, expires", token, user.UID, session, now()) {
		return false
	}
	if len(reauthentication_remaining(user, r.Methods)) != 0 {
		return false
	}
	return true
}

// reauthentication_permission is what an app needs to check a factor for a
// step-up: user/authentication/sign, which a passkey's assertion asks
// (api_user_passkey_verify_begin), or user/authentication/write, which the app
// managing the factors holds. A check proves the user is there and changes no
// factor, so an app that only asks for a step-up before removing what it
// published needs no power over them.
func reauthentication_permission(t *sl.Thread, fn *sl.Builtin) error {
	err := require_permission(t, fn, "user/authentication/sign")
	if err != nil && require_permission(t, fn, "user/authentication/write") == nil {
		return nil
	}
	return err
}

// reauthentication_mark records on the thread that the request's caller has
// spent a step-up proof (mochi.user.session.reauthenticate). A builtin whose
// harm signing in again does not undo, removing a hosted account, asks for it
// itself (reauthenticated), so no app and no path through one can leave the
// step-up out, and an app needs no new argument to pass it on. A service call
// carries it into the function it runs, as the same request's work.
func reauthentication_mark(t *sl.Thread) {
	t.SetLocal("reauthenticated", true)
}

// reauthenticated reports whether the request has passed a step-up
// (reauthentication_mark).
func reauthenticated(t *sl.Thread) bool {
	marked, _ := t.Local("reauthenticated").(bool)
	return marked
}

// reauthentication_contains reports whether factor is already present in
// the comma-separated completed set.
func reauthentication_contains(completed, factor string) bool {
	for _, m := range strings.Split(completed, ",") {
		if strings.TrimSpace(m) == factor {
			return true
		}
	}
	return false
}

// reauthentication_result advances the accrual for a just-verified factor
// and returns the Starlark result a verify builtin hands back: a dict
// {"token": ...} once the step-up is complete, or {"remaining": [...]}
// when more factors are still needed. A factor the operator or the user has
// turned off accrues nothing and answers None, the verify builtins' refusal,
// whichever of them reached here.
func reauthentication_result(user *User, session string, factor string) sl.Value {
	if !user_method_allowed(user, factor) && (factor != "email" || !auth_tripped_opener(user)) {
		return sl.None
	}
	token, remaining := reauthentication_advance(user, session, factor)
	if token != "" {
		return sl_encode(map[string]any{"token": token})
	}
	return sl_encode(map[string]any{"remaining": remaining})
}
