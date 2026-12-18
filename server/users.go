// Mochi server: Users
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

type Code struct {
	Code     string
	Username string
	Expires  int
}

type Session struct {
	User     string
	Code     string
	Name     string
	Secret   string
	Expires  int
	Created  int
	Accessed int
	Address  string
	Agent    string
	Host     string
}

type User struct {
	UID             string `db:"uid"`
	Username        string
	Role            string
	Methods         string
	Disabled        string
	Status          string
	Suspended       bool
	RestoreSource   string `db:"restore_source"`
	RestorePasskeys bool   `db:"restore_passkeys"`
	Preferences     map[string]string
	Identity        *Entity
	db              *DB // Used by actions
}

// user_pending reports whether the user is mid-bootstrap — a server-move
// restore — and so must not run normal app actions yet. The user's DBs are
// being rename(2)-swapped underneath the request path; opening them mid-swap
// raised "database disk image is malformed" (the 2026-05-20/21 incidents).
// Only the login app stays reachable so the user can watch the waiting page.
func user_pending(u *User) bool {
	return u != nil && u.Status == "pending-restore"
}

// user_quiet reports whether a user's accounts on other networks are quiet:
// mid-restore, or closing within the grace period, when nothing of them is
// published or taken in and their addresses answer as no one's (the
// federation plan, "Closing an account"); cancelling the closure brings them
// back. A suspended user is quiet too (user_quiet_now), and is not answered
// for here: user_by_uid answers no one for them, and a caller with one
// user_held found tests Suspended as well.
func user_quiet(u *User) bool {
	return u != nil && slices.Contains(user_quiet_statuses, u.Status)
}

// user_quiet_now is user_quiet for a user by id, read afresh, for what runs
// apart from any request: quiet while suspended too, until the suspension
// is lifted, and where the user cannot be read, so that what is published
// fails closed.
func user_quiet_now(uid string) bool {
	row, err := db_open("db/users.db").row("select status, suspended from users where uid=?", uid)
	return err != nil || row == nil || row_int(row, "suspended") != 0 || slices.Contains(user_quiet_statuses, row_string(row, "status"))
}

// user_quiet_status is user_quiet_now by where the account is in its life
// alone: closing or being restored, suspended or not, and where the user
// cannot be read. A suspension leaves what was taken in for the user before
// it theirs (linked_inbound).
func user_quiet_status(uid string) bool {
	row, err := db_open("db/users.db").row("select status from users where uid=?", uid)
	return err != nil || row == nil || slices.Contains(user_quiet_statuses, row_string(row, "status"))
}

// user_unquiet shows a user again as what kept them quiet is lifted - a
// closing cancelled, a suspension ended - unless something else still does
// (user_quiet): other networks are told their presence, and their XMPP
// clients still connected, which a suspension leaves none of (user_suspend),
// are shown again and put back in the rooms they were in (xmpp_reappear),
// and the encrypted events the apps were not handed meanwhile are read again
// (encryption_unquiet). It is called with the user's closure held
// (closure_holding).
func user_unquiet(uid string) {
	presence_notify(uid)
	xmpp_reappear(uid)
	encryption_unquiet(uid)
}

// user_quiet_statuses are the statuses user_quiet answers true for, for a
// query that finds quiet users without loading each one.
var user_quiet_statuses = []string{"pending-restore", "closing"}

// user_status is the status an account is reported with: "suspended" while an
// administrator has it suspended, and otherwise where it is in its life
// (active, closing, pending-restore). The two are kept apart (Suspended and
// Status), so a suspension neither stops a closure falling due nor lets a
// restore's account be used before its files are in place, and lifting it
// leaves the account where it was.
func user_status(u *User) string {
	if u.Suspended {
		return "suspended"
	}
	return u.Status
}

// user_status_reported is user_status as a column of a query on users.
const user_status_reported = "case when suspended=1 then 'suspended' else status end"

var api_user = sls.FromStringDict(sl.String("mochi.user"), sl.StringDict{
	"activate": sl.NewBuiltin("mochi.user.activate", api_user_activate),
	"close":    sl.NewBuiltin("mochi.user.close", api_user_close),
	"code": sls.FromStringDict(sl.String("mochi.user.code"), sl.StringDict{
		"send":   sl.NewBuiltin("mochi.user.code.send", api_user_code_send),
		"verify": sl.NewBuiltin("mochi.user.code.verify", api_user_code_verify),
	}),
	"count":    sl.NewBuiltin("mochi.user.count", api_user_count),
	"create":   sl.NewBuiltin("mochi.user.create", api_user_create),
	"delete":   sl.NewBuiltin("mochi.user.delete", api_user_delete),
	"export":   &user_export_module{},
	"failures": api_user_failures,
	"get":      &user_get_module{},
	"identity": sls.FromStringDict(sl.String("mochi.user.identity"), sl.StringDict{
		"update": sl.NewBuiltin("mochi.user.identity.update", api_user_identity_update),
	}),
	"list":    sl.NewBuiltin("mochi.user.list", api_user_list),
	"methods": api_user_methods,
	"oauth":   api_user_oauth,
	"passkey": api_user_passkey,
	"preference": sls.FromStringDict(sl.String("mochi.user.preference"), sl.StringDict{
		"get": sl.NewBuiltin("mochi.user.preference.get", api_user_preference_get),
	}),
	"recovery": api_user_recovery,
	"search":   sl.NewBuiltin("mochi.user.search", api_user_search),
	"session": sls.FromStringDict(sl.String("mochi.user.session"), sl.StringDict{
		"list":           sl.NewBuiltin("mochi.user.session.list", api_user_session_list),
		"reauthenticate": sl.NewBuiltin("mochi.user.session.reauthenticate", api_user_session_reauthenticate),
		"revoke":         sl.NewBuiltin("mochi.user.session.revoke", api_user_session_revoke),
	}),
	"suspend": sl.NewBuiltin("mochi.user.suspend", api_user_suspend),
	"totp":    api_user_totp,
	"uid":     sl.NewBuiltin("mochi.user.uid", api_user_uid),
	"update":  sl.NewBuiltin("mochi.user.update", api_user_update),
})

// user_get_module is a callable module exposing the alternate-key user lookups.
// Usage: mochi.user.get(id) for the primary-key lookup, or
// mochi.user.get.{username, identity, fingerprint}(value) for alternate keys.
type user_get_module struct{}

func (m *user_get_module) String() string        { return "mochi.user.get" }
func (m *user_get_module) Type() string          { return "module" }
func (m *user_get_module) Freeze()               {}
func (m *user_get_module) Truth() sl.Bool        { return sl.True }
func (m *user_get_module) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: module") }

func (m *user_get_module) AttrNames() []string {
	return []string{"fingerprint", "identity", "username"}
}

func (m *user_get_module) Attr(name string) (sl.Value, error) {
	switch name {
	case "fingerprint":
		return sl.NewBuiltin("mochi.user.get.fingerprint", api_user_get_fingerprint), nil
	case "identity":
		return sl.NewBuiltin("mochi.user.get.identity", api_user_get_identity), nil
	case "username":
		return sl.NewBuiltin("mochi.user.get.username", api_user_get_username), nil
	}
	return nil, nil
}

func (m *user_get_module) Name() string { return "mochi.user.get" }

func (m *user_get_module) CallInternal(thread *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_user_get_id(thread, nil, args, kwargs)
}

// code_send sends a login code to an email address. Returns "" on success, or a
// reason: "invalid_email", "email_disabled", "signup_disabled",
// "too_many_codes", "unable_to_send". The gin.Context resolves the email
// language when the recipient has no stored preference.
func code_send(email string, c *gin.Context) string {
	// Canonical from here down: mail.ParseAddress accepts several spellings of one
	// mailbox, and the code row's username becomes the account's username when the
	// code is redeemed.
	address := email_address(email)
	if address == "" {
		return "invalid_email"
	}

	// The operator's setting holds however the send was reached, not only on
	// the login page that stops offering the factor.
	if !auth_method_allowed("email") {
		return "email_disabled"
	}

	// Keyed on the account, so the limit holds however the send was reached:
	// /_/auth/code (behind the login middleware) or mochi.user.code.send(),
	// which any app holding user/export can call and which no middleware sees.
	if !rate_limit_code.allow(address) {
		return "too_many_codes"
	}

	// Check if user exists; if not, check signup_enabled
	db := db_open("db/users.db")
	exists, _ := db.exists("select 1 from users where username=?", address)
	if !exists && !setting_signup_enabled() {
		return "signup_disabled"
	}

	// Generate 8 character unambiguous mixed-case code
	code := random_unambiguous(8)
	sessions := db_open("db/sessions.db")
	expires := now() + 3600
	sessions.exec("replace into codes ( code, username, expires ) values ( ?, ?, ? )", code, address, expires)
	u := user_by_username(address)
	// A code the mail server would not take cannot arrive, so the caller is
	// told rather than left waiting for it, and the code goes.
	if err := email_login_code(u, address, code, request_language(c, u)); err != nil {
		sessions.exec("delete from codes where code=? and username=?", code, address)
		return "unable_to_send"
	}
	return ""
}

// code_consume verifies and consumes a one-time login code for a known user.
// Matched to their own username, so a step-up caller cannot burn a different
// user's pending code.
func code_consume(user *User, code string) bool {
	if user == nil {
		return false
	}
	return code_consume_email(user.Username, code)
}

// code_consume_email is the same check keyed on an address rather than an
// account, for restore: the passphrase authenticates the bundle, not the person
// holding it. Delete-and-return in one statement makes it single-use.
func code_consume_email(email string, code string) bool {
	return code_take_email(email, code) != nil
}

// code_take_email consumes the code as code_consume_email does and returns the
// row it spent, so a caller refused for a reason that is not the code's can put
// it back with code_return.
func code_take_email(email string, code string) *Code {
	email = email_address(email)
	if email == "" || code == "" {
		return nil
	}
	sessions := db_open("db/sessions.db")
	var c Code
	if !sessions.scan(&c, "delete from codes where code=? and username=? and expires>=? returning *", code, email, now()) {
		return nil
	}
	return &c
}

// code_return restores a code code_take_email spent, with its own expiry.
func code_return(c *Code) {
	if c == nil {
		return
	}
	db_open("db/sessions.db").exec_bg("code return", "insert or ignore into codes (code, username, expires) values (?, ?, ?)", c.Code, c.Username, c.Expires)
}

// api_user_code_send is mochi.user.code.send(): email the calling user a
// one-time login code. Gated on user/verification/write. Returns "" when sent,
// or a reason ("too_many_codes", "invalid_email", "email_disabled",
// "signup_disabled", "unable_to_send") for the caller to translate.
func api_user_code_send(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/verification/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	var web *gin.Context
	if action, ok := t.Local("action").(*Action); ok {
		web = action.web
	}
	// Returns the reason rather than erroring, the way
	// mochi.user.methods.configure does: a builtin error aborts the action and
	// core reports that as a 500 with raw English text, which is the wrong
	// answer for a rate limit the caller should translate and report itself.
	return sl.String(code_send(user.Username, web)), nil
}

// api_user_code_verify is mochi.user.code.verify(code): consume an emailed code
// as the email factor of a step-up. Returns {"token": ...} once every required
// factor is satisfied, {"remaining": [...]} if not, or None if it is wrong.
func api_user_code_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/verification/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	var code string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "code", &code); err != nil {
		return sl_error(fn, "%v", err)
	}
	// A factor the user or the operator has turned off proves nothing for a
	// step-up either, and is refused before the code is spent: but for the
	// opener of a tripped account, which completes nothing itself
	// (auth_tripped_opener).
	if !user_method_allowed(user, "email") && !auth_tripped_opener(user) {
		return sl.None, nil
	}

	// Throttled like the TOTP step-up: an emailed code is guessable and
	// code_consume is a single unthrottled lookup.
	if !stepup_gate_reserve(user.UID) {
		return sl.None, nil
	}
	proven := false
	defer func() { stepup_gate_done(user.UID, proven) }()

	if !code_consume(user, code) {
		return sl.None, nil
	}
	proven = true
	return reauthentication_result(user, reauthentication_session(t), "email"), nil
}

// api_user_session_reauthenticate is mochi.user.session.reauthenticate(token):
// spend a step-up proof, returning True if valid (and consuming it), and mark
// the request as having passed one (reauthentication_mark). The proof is
// earned through mochi.user.code.verify / totp.verify / passkey.verify.
// Requires user/reauthentication/write; user/sessions/write, which gated it
// before and also revokes the user's sessions, is accepted for one release,
// for an app deployed before it holds the new one.
func api_user_session_reauthenticate(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/reauthentication/write"); err != nil && require_permission(t, fn, "user/sessions/write") != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	var token string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "token", &token); err != nil {
		return sl_error(fn, "%v", err)
	}
	if !reauthentication_consume(user, reauthentication_session(t), token) {
		return sl.False, nil
	}
	reauthentication_mark(t)
	return sl.True, nil
}

// session_hash is the form a session's cookie is stored and named in past the
// cookie itself: sessions.code, each token's `kid`, a step-up's binding and
// mochi.user.session.list's identifiers. Every read of the cookie hashes it
// first, so the stored form, which every token carries in its header, signs
// nothing in.
func session_hash(cookie string) string {
	if cookie == "" {
		return ""
	}
	return token_hash(cookie)
}

// login_create starts a session and returns its cookie, which only its hash
// is kept of. host is the host it is issued on (login_host), whose cookie it
// is; "" for none.
func login_create(user string, address string, agent string, host string) string {
	code := random_alphanumeric(20)
	// Create a per-login secret for signing JWTs for this login/device
	secret := random_alphanumeric(32)
	expires := now() + 365*86400
	created := now()
	db := db_open("db/sessions.db")
	db.exec("replace into sessions (user, code, secret, expires, created, accessed, address, agent, host) values (?, ?, ?, ?, ?, ?, ?, ?, ?)", user, session_hash(code), secret, expires, created, created, address, agent, host)
	// A host people sign in on counts from now (site_signin).
	site_sessions_forget()

	return code
}

// login_issue starts a session for the user a request signs in, kept with
// the address, the browser and the host the request came by, and sets its
// cookie.
func login_issue(c *gin.Context, user string) string {
	session := login_create(user, c.ClientIP(), c.Request.UserAgent(), login_host(c))
	web_cookie_set(c, "session", session)
	return session
}

// login_host is the host a request came by, without its port and as
// domain_normalise writes it: the host a session issued for the request is
// a cookie of, which site_signed weighs. A plain request's is its Host
// header: plain HTTP is served only with TLS off, behind a proxy that ends
// TLS and decides which hosts reach the server. Over TLS it is the name the
// connection was opened for, not the Host header, which nothing binds to the
// connection, kept only where a domain of the server's or a certificate from
// domains.conf covers it: a resumed connection's name passed no certificate
// policy and may be any, an engine's name under a domain (rooms.<domain>, a
// handle's host) is no one's sign-in host, and any other name the server
// holds a certificate for shares no registrable domain with a domain of its
// own. A session recorded on such a name would sandbox another's whole site.
// "" where none is kept, or for a name longer than any host's.
func login_host(c *gin.Context) string {
	host := c.Request.Host
	if c.Request.TLS != nil {
		host = c.Request.TLS.ServerName
	}
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = domain_normalise(host)
	if len(host) > 253 {
		return ""
	}
	if c.Request.TLS != nil && host != "" && domain_lookup(host) == nil && domains_manual_cert(host) == nil {
		return ""
	}
	return host
}

// login_delete ends the session a cookie names.
func login_delete(cookie string) {
	db_open("db/sessions.db").exec("delete from sessions where code=?", session_hash(cookie))
}

// sessions_manager periodically cleans up expired sessions and related data,
// hourly, and the sign-in ceremonies every minute: anyone may start one, so
// what an address may write is bounded by how long a row outlives its expiry
// as much as by the sign-in limit. Each pass is guarded, so a panic in one
// costs that pass and not the server.
func sessions_manager() {
	minute := time.NewTicker(time.Minute)
	hour := time.NewTicker(time.Hour)
	for {
		select {
		case <-minute.C:
			guard("ceremonies cleanup", nil, ceremonies_cleanup)
		case <-hour.C:
			guard("sessions cleanup", nil, sessions_cleanup)
		}
	}
}

// ceremonies_cleanup deletes the expired sign-in ceremonies, a passkey's or a
// provider's, through their expiry index.
func ceremonies_cleanup() {
	db_open("db/sessions.db").exec_bg("ceremonies cleanup", "delete from ceremonies where expires<?", now())
}

// sessions_cleanup deletes expired sessions, codes, ceremonies, partial auth
// sessions, step-up proofs and the failed restores' reasons. Background
// writes: a statement sessions.db refuses is reported, and the next pass
// tries again.
func sessions_cleanup() {
	db := db_open("db/sessions.db")
	t := now()
	db.exec_bg("sessions cleanup", "delete from sessions where expires<?", t)
	db.exec_bg("sessions cleanup", "delete from codes where expires<?", t)
	db.exec_bg("sessions cleanup", "delete from ceremonies where expires<?", t)
	db.exec_bg("sessions cleanup", "delete from partial where expires<?", t)
	db.exec_bg("sessions cleanup", "delete from reauthentication where expires<?", t)
	db.exec_bg("sessions cleanup", "delete from restores where expires<?", t)
}

func user_by_uid(uid string) *User {
	u := user_entering(uid)
	if u == nil || u.Identity == nil {
		return nil
	}
	return u
}

// user_entering is user_by_uid for the account a sign-in reaches, whether or
// not it has chosen its identity yet: a signup abandoned at the name step has
// none, and signing in is how it gets back to choosing one (auth_redirect_login,
// the exchange's has_identity). A suspended account is still refused.
func user_entering(uid string) *User {
	if uid == "" {
		return nil
	}
	db := db_open("db/users.db")
	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", uid) {
		return nil
	}

	if u.Suspended {
		return nil
	}

	u.Preferences = user_preferences_load(&u)
	u.Identity = u.identity()
	return &u
}

// user_held is user_by_uid for an account an administrator has suspended too:
// for what is done to the account rather than by it, as deleting it is, and
// never for letting someone in.
func user_held(uid string) *User {
	if uid == "" {
		return nil
	}
	var u User
	if !db_open("db/users.db").scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", uid) {
		return nil
	}
	u.Preferences = user_preferences_load(&u)
	u.Identity = u.identity()
	if u.Identity == nil {
		return nil
	}
	return &u
}

// user_hidden reports whether an account has its entities and domains
// withheld from everyone else: suspended, or closing within the grace period.
// Both are reversible - reactivation and a cancelled closure serve them again
// - so nothing is deleted. A closing owner still signs in (user_by_uid answers
// for them), since the sign-in is how the closure is cancelled.
func user_hidden(u *User) bool {
	return u.Suspended || u.Status == "closing"
}

// user_active reports whether uid names an account that may still own live
// work: it exists and user_hidden does not withhold it. user_by_uid answers
// for a closing account too, and loads preferences and resolves the identity,
// which is more than a per-request gate needs.
func user_active(uid string) bool {
	if uid == "" {
		return false
	}
	var u User
	return db_open("db/users.db").scan(&u, "select status, suspended from users where uid=?", uid) && !user_hidden(&u)
}

// user_suspended reports whether uid names a suspended account. user_by_uid
// returns nil for suspended, no-such-user and no-identity alike, and
// user_entering for the first two; login paths call this on that nil branch
// when they must explain the refusal.
func user_suspended(uid string) bool {
	if uid == "" {
		return false
	}
	suspended, _ := db_open("db/users.db").exists("select 1 from users where uid=? and suspended=1", uid)
	return suspended
}

// user_by_username looks up a user by their username (email).
// Returns nil if the user doesn't exist. Note: does not require identity.
func user_by_username(username string) *User {
	username = email_address(username)
	if username == "" {
		return nil
	}
	db := db_open("db/users.db")
	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where username=?", username) {
		return nil
	}
	u.Preferences = user_preferences_load(&u)
	return &u
}

func user_by_identity(id string) *User {
	db := db_open("db/users.db")
	var i Entity
	if !db.scan(&i, "select * from entities where id=?", id) {
		return nil
	}

	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", i.User) {
		return nil
	}

	u.Preferences = user_preferences_load(&u)
	u.Identity = &i
	return &u
}

// user_by_login answers the account a session cookie signs in. It takes the
// cookie as the browser sent it: a stored code, or a token's `kid`, hashes to
// nothing held.
func user_by_login(cookie string) *User {
	if cookie == "" {
		return nil
	}
	code := session_hash(cookie)

	var s Session
	sessions := db_open("db/sessions.db")
	if !sessions.scan(&s, "select * from sessions where code=? and expires>=?", code, now()) {
		return nil
	}

	// Update last accessed time
	sessions.exec("update sessions set accessed=? where code=?", now(), code)

	users := db_open("db/users.db")
	var u User
	if !users.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", s.User) {
		return nil
	}

	// Block suspended users
	if u.Suspended {
		return nil
	}

	u.Preferences = user_preferences_load(&u)
	u.Identity = u.identity()
	return &u
}

// user_from_code exchanges a login code for a user. Returns the user and an
// error reason. Error reason is empty on success, "invalid" for bad/expired
// code, "suspended" for suspended users, or "signup_disabled" if the code was
// valid but signups are disabled.
func user_from_code(code string) (*User, string) {
	var c Code
	sessions := db_open("db/sessions.db")
	if !sessions.scan(&c, "delete from codes where code=? and expires>=? returning *", code, now()) {
		return nil, "invalid"
	}

	db := db_open("db/users.db")
	var u User
	if db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where username=?", c.Username) {
		if u.Suspended {
			return nil, "suspended"
		}
		u.Preferences = user_preferences_load(&u)
		u.Identity = u.identity()
		return &u, ""
	}

	// New user - check if signups are enabled
	if !setting_signup_enabled() {
		return nil, "signup_disabled"
	}

	return user_create(c.Username)
}

// user_create inserts a new user, applying the first-user-becomes-administrator
// rule. New users have no required login factor (methods=""): any registered
// factor signs them in. Returns "" or "invalid" if the row cannot be read back.
func user_create(username string) (*User, string) {
	// The last gate before an address becomes an account. Canonical here as
	// well as at each caller, so a future signup route cannot reintroduce a
	// second account for a mailbox that already has one.
	username = email_address(username)
	if username == "" {
		return nil, "invalid"
	}

	db := db_open("db/users.db")

	// First administrator decided INSIDE the insert. Reading the table first is a
	// check-then-act: two concurrent signups both find it empty and both insert an
	// administrator. The test is for an administrator, not for any account: a row
	// that can vanish (a restore's placeholder, a first signup abandoned before it
	// chose a name) must not leave later signups as users on a server that then
	// has no administrator.
	db.exec(`insert into users (uid, username, role, methods)
		values (?, ?, case when exists (select 1 from users where role='administrator' and status!='pending-restore') then 'user' else 'administrator' end, '')`,
		uid(), username)

	var u User
	if db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where username=?", username) {
		u.Preferences = user_preferences_load(&u)
		return &u, ""
	}

	warn("Unable to create user")
	return nil, "invalid"
}

// user_owning_entity is the account an entity hosted here belongs to, or nil:
// for no such entity, and for an owner user_hidden withholds (suspended or
// closing), as user_active answers for one. Every caller serves the entity or
// delivers to it - its pages and actions, git, OpenGraph, the shell's choice
// of app, and inbound P2P - so such an account's entities are not found
// anywhere until it is reactivated or its closure cancelled, when they are
// found again.
func user_owning_entity(id string) *User {
	u, err := user_owner(id)
	if err != nil {
		info("Unable to read the owner of entity %q: %v", id, err)
	}
	return u
}

// user_owner is user_owning_entity with the one answer it cannot give: an
// error when users.db would not say, rather than nil as for no such entity. A
// caller deciding a delivery refuses it for a retry on an error, where it
// drops a message to an entity not hosted here.
func user_owner(id string) (*User, error) {
	if id == "" {
		return nil, nil
	}

	db := db_open("db/users.db")
	var entities []Entity
	if err := db.scans(&entities, "select * from entities where id=?", id); err != nil {
		return nil, err
	}
	if len(entities) == 0 {
		return nil, nil
	}

	var users []User
	if err := db.scans(&users, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", entities[0].User); err != nil {
		return nil, err
	}
	if len(users) == 0 || user_hidden(&users[0]) {
		return nil, nil
	}
	u := users[0]

	u.Preferences = user_preferences_load(&u)
	var err error
	u.Identity, err = u.identity_read()
	if err != nil {
		return nil, err
	}
	if u.Identity == nil {
		return nil, nil
	}

	return &u, nil
}

func (u *User) administrator() bool {
	return u.Role == "administrator"
}

// The user.db app-routing tables: the user's preference for which app handles a
// class/service/path, and which version/track an app is pinned to.
var (
	reg_classes  = upsert_def{"classes", []string{"class"}, []string{"app"}}
	reg_services = upsert_def{"services", []string{"service"}, []string{"app"}}
	reg_paths    = upsert_def{"paths", []string{"path"}, []string{"app"}}
	reg_versions = upsert_def{"versions", []string{"app"}, []string{"version", "track"}}
)

// class_app returns the user's preferred app for a class, or empty string if not set
func (u *User) class_app(class string) string {
	db := db_user(u, "user")
	defer db.close()
	row, _ := db.row("select app from classes where class = ?", class)
	if row == nil {
		return ""
	}
	return row["app"].(string)
}

// set_class_app sets the user's preferred app for a class.
func (u *User) set_class_app(class, app string) {
	db := db_user(u, "user")
	defer db.close()
	if app == "" {
		db.row_remove(reg_classes, map[string]any{"class": class})
	} else {
		db.row_write(reg_classes, map[string]any{"class": class, "app": app})
	}
	audit_user_routing_changed(u.Username, "class", class, app)
	resolution_invalidate() // user class binding changed
}

// service_app returns the user's preferred app for a service, or empty string if not set
func (u *User) service_app(service string) string {
	db := db_user(u, "user")
	defer db.close()
	row, _ := db.row("select app from services where service = ?", service)
	if row == nil {
		return ""
	}
	return row["app"].(string)
}

// set_service_app sets the user's preferred app for a service.
func (u *User) set_service_app(service, app string) {
	db := db_user(u, "user")
	defer db.close()
	if app == "" {
		db.row_remove(reg_services, map[string]any{"service": service})
	} else {
		db.row_write(reg_services, map[string]any{"service": service, "app": app})
	}
	audit_user_routing_changed(u.Username, "service", service, app)
	resolution_invalidate() // user service binding changed
}

// path_app returns the user's preferred app for a path, or empty string if not set
func (u *User) path_app(path string) string {
	db := db_user(u, "user")
	defer db.close()
	row, _ := db.row("select app from paths where path = ?", path)
	if row == nil {
		return ""
	}
	return row["app"].(string)
}

// set_path_app sets the user's preferred app for a path.
func (u *User) set_path_app(path, app string) {
	db := db_user(u, "user")
	defer db.close()
	if app == "" {
		db.row_remove(reg_paths, map[string]any{"path": path})
	} else {
		db.row_write(reg_paths, map[string]any{"path": path, "app": app})
	}
	audit_user_routing_changed(u.Username, "path", path, app)
	resolution_invalidate() // user path binding changed
}

// app_version returns the user's preferred version and track for an app
func (u *User) app_version(app string) (version, track string) {
	db := db_user(u, "user")
	defer db.close()
	row, _ := db.row("select version, track from versions where app = ?", app)
	if row == nil {
		return "", ""
	}
	return row["version"].(string), row["track"].(string)
}

// set_app_version sets the user's preferred version or track for an app.
func (u *User) set_app_version(app, version, track string) {
	db := db_user(u, "user")
	defer db.close()
	if version == "" && track == "" {
		db.row_remove(reg_versions, map[string]any{"app": app})
	} else {
		db.row_write(reg_versions, map[string]any{"app": app, "version": version, "track": track})
	}
	audit_user_version_changed(u.Username, app, version, track)
	resolution_invalidate() // user version preference changed
}

// mochi.user.get(id) -> dict | None: Get a user by ID (admin only). The bare
// callable form is the primary-key lookup; sub-attributes (.username, .identity,
// .fingerprint) provide alternate-key lookups.
func api_user_get_id(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <uid: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid uid")
	}

	db := db_open("db/users.db")
	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", id) {
		return sl.None, nil
	}

	return sl_encode(map[string]any{"uid": u.UID, "username": u.Username, "role": u.Role, "methods": u.Methods, "status": user_status(&u)}), nil
}

// mochi.user.get.username(username) -> dict | None: Get a user by username (admin only)
func api_user_get_username(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <username: string>")
	}

	username, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid username")
	}
	username = email_address(username)
	if username == "" {
		return sl.None, nil
	}

	db := db_open("db/users.db")
	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where username=?", username) {
		return sl.None, nil
	}

	return sl_encode(map[string]any{"uid": u.UID, "username": u.Username, "role": u.Role, "methods": u.Methods, "status": user_status(&u)}), nil
}

// mochi.user.get.identity(identity) -> dict | None: Get a user by identity entity ID (admin only)
func api_user_get_identity(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <identity: string>")
	}

	identity, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid identity")
	}

	db := db_open("db/users.db")
	row, err := db.row("select user from entities where id=? and class='person'", identity)
	if err != nil || row == nil {
		return sl.None, nil
	}

	user_id := row["user"]
	if user_id == nil {
		return sl.None, nil
	}

	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", user_id) {
		return sl.None, nil
	}

	return sl_encode(map[string]any{"uid": u.UID, "username": u.Username, "role": u.Role, "methods": u.Methods, "status": user_status(&u)}), nil
}

// mochi.user.get.fingerprint(fingerprint) -> dict | None: Get a user by fingerprint (admin only)
func api_user_get_fingerprint(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <fingerprint: string>")
	}

	fingerprint, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid fingerprint")
	}

	// Remove hyphens if present
	fingerprint = strings.ReplaceAll(fingerprint, "-", "")

	db := db_open("db/users.db")
	row, err := db.row("select user from entities where fingerprint=? and class='person'", fingerprint)
	if err != nil || row == nil {
		return sl.None, nil
	}

	user_id := row["user"]
	if user_id == nil {
		return sl.None, nil
	}

	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", user_id) {
		return sl.None, nil
	}

	return sl_encode(map[string]any{"uid": u.UID, "username": u.Username, "role": u.Role, "methods": u.Methods, "status": user_status(&u)}), nil
}

// mochi.user.list(limit, offset, sort, order) -> list: List all users (admin only).
// sort is one of "username" (default, case-insensitive), "id", "status", "last".
// order is "asc" (default) or "desc". Username is the secondary sort for stability.
func api_user_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	limit := 1000000
	offset := 0
	sort := "username"
	order := "asc"
	if len(args) > 0 {
		l, err := sl.AsInt32(args[0])
		if err != nil || l < 1 || l > 1000000 {
			return sl_error(fn, "invalid limit")
		}
		limit = int(l)
	}
	if len(args) > 1 {
		o, err := sl.AsInt32(args[1])
		if err != nil || o < 0 {
			return sl_error(fn, "invalid offset")
		}
		offset = int(o)
	}
	if len(args) > 2 {
		s, ok := sl.AsString(args[2])
		if !ok || (s != "id" && s != "username" && s != "status" && s != "last") {
			return sl_error(fn, "invalid sort")
		}
		sort = s
	}
	if len(args) > 3 {
		o, ok := sl.AsString(args[3])
		if !ok || (o != "asc" && o != "desc") {
			return sl_error(fn, "invalid order")
		}
		order = o
	}

	// Fetch all users, attach last-login from sessions.db, sort and paginate
	// in memory. ATTACH is blocked at the driver level so we can't join across
	// DBs, and admin user counts are small enough that in-memory is fine.
	db := db_open("db/users.db")
	rows, err := db.rows("select uid, username, role, methods, " + user_status_reported + " as status from users")
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	users_attach_last(rows)
	users_sort(rows, sort, order)

	if offset >= len(rows) {
		return sl_encode([]map[string]any{}), nil
	}
	end := offset + limit
	if end > len(rows) {
		end = len(rows)
	}
	return sl_encode(rows[offset:end]), nil
}

// users_sort orders user rows by the named column. Username is compared
// case-insensitively and is also the secondary key, so ties order stably.
func users_sort(rows []map[string]any, sort string, order string) {
	asc := order != "desc"
	username := func(r map[string]any) string {
		s, _ := r["username"].(string)
		return strings.ToLower(s)
	}
	// status_rank composes suspension + role into a single ordering key:
	// 0=active admin, 1=active user, 2=suspended admin, 3=suspended user.
	status_rank := func(r map[string]any) int {
		rank := 0
		if r["status"] == "suspended" {
			rank += 2
		}
		if r["role"] != "administrator" {
			rank += 1
		}
		return rank
	}
	cmp := func(a, b map[string]any) int {
		var c int
		switch sort {
		case "id":
			ai, _ := a["uid"].(string)
			bi, _ := b["uid"].(string)
			c = strings.Compare(ai, bi)
		case "status":
			c = status_rank(a) - status_rank(b)
		case "last":
			al, _ := a["last"].(int64)
			bl, _ := b["last"].(int64)
			if al < bl {
				c = -1
			} else if al > bl {
				c = 1
			}
		}
		if c == 0 {
			c = strings.Compare(username(a), username(b))
		}
		if !asc {
			c = -c
		}
		return c
	}
	slices.SortFunc(rows, cmp)
}

// users_attach_last sets a "last" key on each row to the user's most recent
// login timestamp (0 if they have never logged in). Source is sessions.db's
// logins table — kept separate from users.db so logins don't write to the
// cold reference store.
func users_attach_last(rows []map[string]any) {
	if len(rows) == 0 {
		return
	}

	last := map[string]int64{}
	logins, err := db_open("db/sessions.db").rows("select user, last from logins")
	if err == nil {
		for _, r := range logins {
			id, _ := r["user"].(string)
			t, _ := r["last"].(int64)
			last[id] = t
		}
	}

	for _, r := range rows {
		id, _ := r["uid"].(string)
		r["last"] = last[id]
	}
}

// mochi.user.count([query: string], [role=string], [status=string]) -> int: Count users, all or matching a search (admin only)
func api_user_count(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) > 1 {
		return sl_error(fn, "syntax: [query: string], [role=string], [status=string]")
	}

	// role= and status= narrow the count to one role or account state, so a
	// caller can ask how many active administrators there are without
	// listing every user.
	var conditions []string
	var values []any
	for _, pair := range kwargs {
		key, _ := sl.AsString(pair[0])
		value, ok := sl.AsString(pair[1])
		if !ok || value == "" {
			return sl_error(fn, "invalid %s", key)
		}
		switch key {
		case "role":
			conditions = append(conditions, "role=?")
			values = append(values, value)
		case "status":
			// As mochi.user.list reports it: "suspended" for a suspended
			// account, whatever its life.
			conditions = append(conditions, user_status_reported+"=?")
			values = append(values, value)
		default:
			return sl_error(fn, "unexpected keyword argument %s", key)
		}
	}
	if len(args) == 1 {
		// Total for a search, so a paged result can report how many rows
		// it is a page of. Matches mochi.user.search's own condition.
		query, ok := sl.AsString(args[0])
		if !ok || query == "" {
			return sl_error(fn, "invalid query")
		}
		conditions = append(conditions, "username like ?")
		values = append(values, user_search_pattern(query))
	}
	where := ""
	if len(conditions) > 0 {
		where = " where " + strings.Join(conditions, " and ")
	}

	db := db_open("db/users.db")
	row, err := db.row("select count(*) as count from users"+where, values...)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}

	return sl_encode(row["count"]), nil
}

// mochi.user.uid() -> string: Return the calling user's UID.
// Useful from commit hooks and other contexts where the user object is not
// directly accessible as a Starlark variable. Returns the empty string when no
// user is in context.
func api_user_uid(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := sl.UnpackArgs(fn.Name(), args, kwargs); err != nil {
		return nil, err
	}
	user := principal_caller(t)
	if user == nil {
		return sl.String(""), nil
	}
	return sl.String(user.UID), nil
}

// user_search_pattern builds the LIKE pattern for a user search. Shared by
// mochi.user.search and mochi.user.count so a search's total can never
// describe a different set of rows than the page it accompanies.
func user_search_pattern(query string) string {
	return "%" + query + "%"
}

// mochi.user.search(query, limit, offset, sort, order) -> list: Search users by username (admin only)
func api_user_search(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check users/read permission
	if err := require_permission(t, fn, "users/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) < 1 || len(args) > 5 {
		return sl_error(fn, "syntax: <query: string>, [limit: int], [offset: int], [sort: string], [order: string]")
	}

	query, ok := sl.AsString(args[0])
	if !ok || query == "" {
		return sl_error(fn, "invalid query")
	}

	limit := 10
	offset := 0
	sort := "username"
	order := "asc"
	if len(args) > 1 {
		l, err := sl.AsInt32(args[1])
		if err != nil || l < 1 || l > 100 {
			return sl_error(fn, "invalid limit (1-100)")
		}
		limit = int(l)
	}
	if len(args) > 2 {
		o, err := sl.AsInt32(args[2])
		if err != nil || o < 0 {
			return sl_error(fn, "invalid offset")
		}
		offset = int(o)
	}
	if len(args) > 3 {
		s, ok := sl.AsString(args[3])
		if !ok || (s != "id" && s != "username" && s != "status" && s != "last") {
			return sl_error(fn, "invalid sort")
		}
		sort = s
	}
	if len(args) > 4 {
		o, ok := sl.AsString(args[4])
		if !ok || (o != "asc" && o != "desc") {
			return sl_error(fn, "invalid order")
		}
		order = o
	}

	// Matched rows are fetched, sorted and paginated in memory for the same
	// reasons as mochi.user.list: last-login lives in sessions.db and ATTACH is
	// blocked, so it cannot be an ORDER BY column, and sorting usernames in SQL
	// would apply a collation that is locale-wrong and not portable.
	db := db_open("db/users.db")
	rows, err := db.rows("select uid, username, role, methods, "+user_status_reported+" as status from users where username like ?", user_search_pattern(query))
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	users_attach_last(rows)
	users_sort(rows, sort, order)

	if offset >= len(rows) {
		return sl_encode([]map[string]any{}), nil
	}
	end := offset + limit
	if end > len(rows) {
		end = len(rows)
	}
	return sl_encode(rows[offset:end]), nil
}

// mochi.user.create(username, role) -> dict: Create a new user (admin only)
func api_user_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "users/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <username: string>, [role: string]")
	}

	username, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid username")
	}
	username = email_address(username)
	if username == "" {
		return sl_error(fn, "invalid username")
	}

	role := "user"
	if len(args) > 1 {
		role, ok = sl.AsString(args[1])
		if !ok || (role != "user" && role != "administrator") {
			return sl_error(fn, "invalid role")
		}
	}

	db := db_open("db/users.db")
	exists, _ := db.exists("select 1 from users where username=?", username)
	if exists {
		return sl_error(fn, "user already exists")
	}

	db.exec("insert into users (uid, username, role, methods) values (?, ?, ?, '')", uid(), username, role)

	var u User
	if !db.scan(&u, "select uid, username, role, methods, disabled, status, suspended from users where username=?", username) {
		return sl_error(fn, "failed to create user")
	}

	audit_user_created(user.Username, username, role)
	return sl_encode(map[string]any{"uid": u.UID, "username": u.Username, "role": u.Role, "methods": u.Methods, "status": user_status(&u)}), nil
}

// mochi.user.update(id, username, role) -> True | string: Update a user (admin
// only). True once applied, or the reason it was refused, for the caller to
// translate: "taken" for an address another account holds, "last" for
// demoting the only active administrator.
func api_user_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "users/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) < 1 || len(args) > 3 {
		return sl_error(fn, "syntax: <uid: string>, [username: string], [role: string]")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid uid")
	}

	db := db_open("db/users.db")
	current, _ := db.row("select username, role from users where uid=?", id)
	if current == nil {
		return sl_error(fn, "user not found")
	}
	old := struct{ username, role string }{as_string(current["username"]), as_string(current["role"])}

	username := old.username
	if len(args) > 1 && args[1] != sl.None {
		given, ok := sl.AsString(args[1])
		if !ok {
			return sl_error(fn, "invalid username")
		}
		username = email_address(given)
		if username == "" {
			return sl_error(fn, "invalid username")
		}
	}

	role := old.role
	if len(args) > 2 && args[2] != sl.None {
		given, ok := sl.AsString(args[2])
		if !ok || (given != "user" && given != "administrator") {
			return sl_error(fn, "invalid role")
		}
		role = given
	}

	if username == old.username && role == old.role {
		return sl.True, nil
	}

	reason, err := user_update(id, username, role)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if reason != "" {
		return sl.String(reason), nil
	}

	if username != old.username {
		audit_email_changed(user.Username, id, old.username, username)
	}
	if role != old.role {
		// An administrator's storage is exempt and never measured, so a
		// figure kept from before a promotion would hold them to the quota.
		storage_forget(id)
		// The apps whose rules name a role are told who holds it changed.
		role_changed(old.role, role)
		if role == "administrator" {
			audit_admin_escalation(user.Username, id, "promote")
		} else if old.role == "administrator" {
			audit_admin_escalation(user.Username, id, "demote")
			// Protected role handles are not passed on: they are freed, with
			// their accounts, for another administrator to reserve afresh.
			handles_demoted(id)
		}
	}

	return sl.True, nil
}

// user_update gives an account its address and role in one statement, which
// refuses what cannot apply: an address another account holds, which the
// unique index would otherwise refuse by aborting the action, and a demotion
// that leaves no other administrator who is active and not suspended, when
// nobody could promote one back. Checked in the update itself, so two
// administrators acting at once cannot both pass a check made before it.
// Answers "" once applied, or "taken" or "last".
func user_update(id string, username string, role string) (string, error) {
	db := db_open("db/users.db")
	// exists, not row: it reports an error met stepping the statement, where
	// the write happens, rather than answering it as no row.
	updated, err := db.exists(`update users set username=?, role=? where uid=?
		and not exists (select 1 from users other where other.username=? and other.uid!=?)
		and (role!='administrator' or ?='administrator' or exists (select 1 from users other where other.role='administrator' and other.status='active' and other.suspended=0 and other.uid!=?))
		returning uid`, username, role, id, username, id, role, id)
	if err != nil {
		return "", err
	}
	if updated {
		return "", nil
	}
	if taken, _ := db.exists("select 1 from users where username=? and uid!=?", username, id); taken {
		return "taken", nil
	}
	if found, _ := db.exists("select 1 from users where uid=?", id); !found {
		return "", fmt.Errorf("user not found")
	}
	return "last", nil
}

// mochi.user.identity.update(name=..., privacy=...) -> bool: Update the current user's identity entity
func api_user_identity_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/identity/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if user.Identity == nil {
		return sl_error(fn, "no identity")
	}
	if len(args) != 0 {
		return sl_error(fn, "syntax: [name=string], [privacy=string]")
	}

	for _, kv := range kwargs {
		key := string(kv[0].(sl.String))
		switch key {
		case "name":
			name, ok := sl.AsString(kv[1])
			if !ok {
				return sl_error(fn, "invalid name")
			}
			if err := entity_name_set(user.Identity, name); err != nil {
				return sl_error(fn, err.Error())
			}
		case "privacy":
			privacy, ok := sl.AsString(kv[1])
			if !ok {
				return sl_error(fn, "invalid privacy")
			}
			if err := entity_privacy_set(user.Identity, privacy); err != nil {
				return sl_error(fn, err.Error())
			}
		default:
			return sl_error(fn, "unknown parameter %q", key)
		}
	}

	return sl.True, nil
}

// mochi.user.delete(id) -> bool: Delete a user and all associated data (admin only)
func api_user_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "users/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <uid: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid uid")
	}

	if id == user.UID {
		return sl_error(fn, "cannot delete self")
	}

	target, err := user_delete(id)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	audit_user_deleted(user.Username, target)
	return sl.True, nil
}

// purge_remove deletes a purged user's directory tree; a test replaces it to
// act while the removal runs.
var purge_remove = os.RemoveAll

// user_accounts_gone forgets a user's linked accounts and ends their hosted
// ones (account_hosted_gone, user_account_gone), each once, as their deletion
// begins. The accounts, and every
// hosted account's keys, are read before any account is ended, so a list or a
// key that cannot be read refuses the deletion before any network is told,
// rather than leaving accounts never ended to go with the user's database;
// each hosted account goes from the user's database as soon as it is ended,
// so a deletion refused part way, and tried again, does not end it twice. An
// accounts or keys table lacking a column it is read from, as a crafted
// restore bundle may bring, holds nothing to end (DB.lacks): the deletion
// goes on without it, rather than being refused for good.
func user_accounts_gone(user *User) error {
	accounts, err := accounts_network_read(user)
	if err != nil {
		return err
	}
	for _, row := range accounts {
		if linked_from(user, row) == nil && account_hosted_flag(row) {
			if err := keypairs_readable(user, row_string(row, "id")); err != nil {
				return err
			}
		}
	}
	db := db_user(user, "user")
	defer db.close()
	for _, row := range accounts {
		if l := linked_from(user, row); l != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			linked_forget(ctx, l)
			cancel()
			continue
		}
		if !account_hosted_flag(row) {
			continue
		}
		if err := user_account_gone(user, db, row); err != nil {
			return err
		}
	}
	return nil
}

// user_account_gone ends one of a deleted user's hosted accounts and removes
// its keys and row, once, though a release of its name removes it meanwhile:
// the account is claimed (account_hosted_claim) and read again under the
// claim, one gone by then is left alone, and one another removal holds is
// refused as being removed (errors.account_removing), which refuses the
// deletion, to be tried again once that removal has ended. The claim goes as
// this ends, whatever ends it.
func user_account_gone(user *User, db *DB, row map[string]any) error {
	id := row_string(row, "id")
	account_hosted_claiming(user, id)
	release, claimed := account_hosted_claim(user, id)
	if !claimed {
		return refuse(http.StatusConflict, "errors.account_removing", nil)
	}
	defer release()
	current, err := account_hosted_read(user, id)
	if err != nil || current == nil {
		return err
	}
	if err := account_hosted_gone(user, current); err != nil {
		return err
	}
	if err := db.exec_e("delete from keys where account=?", id); err != nil && !keypairs_unusable(db, user, err) {
		return err
	}
	return db.exec_e("delete from accounts where id=?", id)
}

// user_delete removes a user: entities, each tombstoned network-wide,
// sessions, passkeys, totp, recovery, oauth, app DBs and the on-disk tree.
// Returns the deleted username for audit. A write the server's databases
// refuse ends it with that error rather than a panic, before the users row
// goes, so a caller on a background loop moves on and the deletion is tried
// again next time.
func user_delete(id string) (string, error) {
	db := db_open("db/users.db")
	exists, err := db.exists("select 1 from users where uid=?", id)
	if err != nil {
		return "", err
	}
	if !exists {
		return "", fmt.Errorf("user not found")
	}

	// The user's linked accounts are forgotten as removing them forgets
	// them - their servers told, a Matrix device signed out and an OMEMO
	// device withdrawn - and each hosted account's network is told it is
	// gone as removing it tells it (account_hosted_gone); the rooms they
	// relay end - on XMPP, and on Matrix with their stand-ins - and the files
	// kept for them go, which the server's networks.db holds; then their
	// sessions end and encryption devices go, before their identities and
	// databases do. A suspended user's go the same way, short of what needs
	// a linked account's session, which suspending them ended. A restore that
	// did not finish leaves only this server's files of them: its accounts
	// are the server the user is leaving, which still serves them with the
	// keys the bundle brought, and are no one's here to end.
	if user := user_held(id); user != nil {
		if !user_pending(user) {
			if err := user_accounts_gone(user); err != nil {
				return "", err
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			bridges_gone(ctx, user)
			cancel()
		}
		xmpp_uploads_user_gone(user)
		lemmy_pictrs_user_gone(user)
	}
	// What ending their Bluesky identities still waits on, whose keys are in
	// their own database.
	if err := plc_inherit(id); err != nil {
		return "", err
	}
	follows_user_gone(id)
	linked_stop_user(id)
	encryption_drop_user(id)

	var entities []Entity
	if err := db.scans(&entities, "select * from entities where user=?", id); err != nil {
		return "", err
	}

	// Drain the outbound P2P messages each of the user's entities sent before
	// the entity rows (and their signing keys) are deleted below — otherwise
	// the queue sender loses the race and silently drops them at claim time —
	// their broadcasts' fan-outs first, then their streams' lines, as deleting
	// one entity does. Every entity: a feed's or a project's farewell to its
	// subscribers is signed by that entity, not by the user's identity.
	deadline := time.Now().Add(2 * time.Second)
	signers := make([]string, 0, len(entities))
	for _, e := range entities {
		broadcast_fanouts_wait(e.ID, deadline)
		message_lines_wait(e.ID, deadline)
		signers = append(signers, e.ID)
	}
	queue_drain_entities(signers, time.Until(deadline))

	for _, e := range entities {
		e.delete() // tombstone network-wide
	}

	sdb := db_open("db/sessions.db")
	for _, query := range []string{
		"delete from sessions where user=?",
		"delete from ceremonies where user=?",
		"delete from partial where user=?",
		"delete from logins where user=?",
		"delete from accesses where user=?",
		"delete from passkeys where user=?",
		"delete from verifications where user=?",
	} {
		if err := sdb.exec_e(query, id); err != nil {
			return "", err
		}
	}

	// Scheduled events live in a shared core database, so db_purge_prefix below
	// does not reach them. A row left here is re-claimed every interval for the
	// life of the server and nothing retires it.
	if err := schedule_db().exec_e("delete from schedule where user=?", id); err != nil {
		return "", err
	}

	// Handles live in the shared registry and are freed for anyone to reserve
	// again; the hosted accounts on them went with the user's own database,
	// and those others hold on names under them go with the names.
	if err := handles_purge(id); err != nil {
		return "", err
	}

	// Routes and delegations live in the shared domains database for the same
	// reason. A route left here keeps its hostname pointed at this server with
	// an owner that no longer resolves, and a delegation left here comes back
	// the moment the uid is reused. The domains table itself is server-wide and
	// has no owner, so nothing is stranded by leaving it.
	// db_create builds both tables at startup, so the existence check only
	// skips on a server whose domains database was never initialised - where
	// there are no rows to delete either. Without it the missing table would
	// end the purge here, leaving the credentials below in place.
	ddb := db_open("db/domains.db")
	if exists, _ := ddb.exists("select 1 from pragma_table_info('routes')"); exists {
		if err := ddb.exec_e("delete from routes where owner=?", id); err != nil {
			return "", err
		}
	}
	if exists, _ := ddb.exists("select 1 from pragma_table_info('delegations')"); exists {
		if err := ddb.exec_e("delete from delegations where owner=?", id); err != nil {
			return "", err
		}
	}

	for _, query := range []string{
		"delete from credentials where user=?",
		"delete from totp where user=?",
		"delete from recovery where user=?",
		"delete from oauth where user=?",
	} {
		if err := db.exec_e(query, id); err != nil {
			return "", err
		}
	}

	var target User
	db.scan(&target, "select uid, username, status from users where uid=?", id)
	// The hosted XMPP accounts of a user whose restore did not finish, which
	// were not ended above (xmpp_account_gone forgets what was kept of an
	// ended one's presence), read while the row that says so is there.
	var hosted []string
	if user_pending(&target) {
		for _, row := range accounts_hosted(&target, "xmpp") {
			hosted = append(hosted, row_string(row, "id"))
		}
	}

	if err := db.exec_e("delete from users where uid=?", id); err != nil {
		return "", err
	}
	// The mark of a user activated while still closing, for Mochi's own
	// sessions to return to their rooms once they are not quiet
	// (xmpp_mochi_return), which they never are now. Dropped with their
	// closure held, which an activation marks under, so one landing as the
	// row went either marked first or finds no account to mark.
	unlock := closure_holding(id)
	xmpp_shown_lock.Lock()
	delete(xmpp_returning, id)
	xmpp_shown_lock.Unlock()
	unlock()
	// What was kept of those accounts' presence, dropped once the row is
	// gone, after which no telling of the user's presence finds them
	// (xmpp_mochi_update).
	for _, account := range hosted {
		xmpp_presence_forget(account)
	}

	// Forgotten as an account under the user's storage lock, so work still
	// holding the user - an event a worker resolved before this, a handler or a
	// timer running on - neither makes its storage again nor has what it made
	// left behind: a maker already inside the lock finishes first and its work
	// is removed below, and one that takes the lock after this finds no account
	// (storage_hold, user_absent). The lock goes before the removal, which can
	// take minutes, so a maker refused for the uid is not kept waiting on it,
	// along with any lock it holds.
	release := storage_hold(id)
	user_forget(id)
	// After the row: a signal asked for from here on finds no account.
	account_sync_forget(id)
	release()
	db_purge_prefix(fmt.Sprintf("users/%s", id))
	storage_forget(id)
	linked_removed(id, "")
	// The one step that leaves the process: a failure here keeps the account's
	// databases readable on disk with no row left to say they should not be.
	if err := purge_remove(fmt.Sprintf("%s/users/%s", data_dir, id)); err != nil {
		warn("User purge %s: directory not removed: %v", id, err)
	}
	// Their cache goes too: archives built for them to download, files fetched
	// on their behalf (cache_base).
	if cache_dir != "" {
		if err := purge_remove(filepath.Join(cache_dir, "apps", id)); err != nil {
			warn("User purge %s: cache not removed: %v", id, err)
		}
	}

	return target.Username, nil
}

// error_user_absent refuses the storage of a uid with no account
// (user_absent).
var error_user_absent = errors.New("no such user")

// users_present caches the uids found to hold a users row, so the check is a
// map read once a user's storage has been opened. Only a purge removes a users
// row, and it forgets the uid (user_forget); an absent uid is never cached, so
// one that comes to an account - signup and restore insert the row before
// anything opens the storage - needs no invalidation. users_purged counts the
// purges, under users_present_lock, so a row read before a purge is not cached
// after it.
var (
	users_present      sync.Map
	users_present_lock sync.Mutex
	users_purged       uint64
)

// user_absent reports whether uid names no account: there is no users row for
// it. A user's storage is opened and made only while there is. Work that
// resolved a user before their purge - an event a worker had queued, a handler
// or request still running, a timer - outlives the purge, and its next open of
// the user's storage laid their directory again, empty, with no row to say
// whose it is (two test users' projects databases a second after their purge;
// nine user.db files from a sync signal's timer ten seconds after). Asking the
// users table rather than remembering purges holds across a restart. A
// users.db that will not answer is taken as no refusal: it is not evidence
// that the account is gone, and refusing would stop every account at once.
// "" is no user's storage.
func user_absent(uid string) bool {
	if uid == "" {
		return false
	}
	if _, found := users_present.Load(uid); found {
		return false
	}
	users_present_lock.Lock()
	purged := users_purged
	users_present_lock.Unlock()
	// Not made by asking: a data directory with no users.db holds no accounts
	// to judge by.
	if !file_exists(filepath.Join(data_dir, "db", "users.db")) {
		return false
	}
	users := db_open("db/users.db")
	if users == nil {
		return false
	}
	held, err := users.exists("select 1 from users where uid=?", uid)
	if err != nil {
		return false
	}
	if !held {
		return true
	}
	users_present_lock.Lock()
	if users_purged == purged {
		users_present.Store(uid, true)
	}
	users_present_lock.Unlock()
	return false
}

// user_forget drops uid from users_present, for a purge that has deleted its
// row.
func user_forget(uid string) {
	users_present_lock.Lock()
	users_purged++
	users_present.Delete(uid)
	users_present_lock.Unlock()
}

// users_orphans names user directories with no users row. A purge whose
// directory removal failed leaves the account's databases on disk with nothing
// else to notice, and the backup job keeps copying them. Runs once at startup;
// it reports and never deletes, since a directory is the one thing a wrong
// guess cannot get back.
func users_orphans() {
	entries, err := os.ReadDir(filepath.Join(data_dir, "users"))
	if err != nil {
		return
	}
	db := db_open("db/users.db")
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if exists, _ := db.exists("select 1 from users where uid=?", entry.Name()); !exists {
			info("User directory %s has no users row: a purge did not finish, remove it by hand", entry.Name())
		}
	}
}

// user_is_fresh reports whether a local user shows no sign of activity, so
// restore refuses to overwrite a populated account. Content rows, attachment
// files and entity-shaped subdirectories appear only through activity.
func user_is_fresh(uid string) bool {
	u := &User{UID: uid}

	// Whole queries as literals rather than a table name interpolated into one: a
	// later change that sources a name from elsewhere would turn the interpolated
	// form into an injection with no visible edit here.
	udb := db_user(u, "user")
	defer udb.close()
	for _, query := range []string{
		"select 1 from accounts limit 1",
		"select 1 from groups limit 1",
		"select 1 from group_members limit 1",
		"select 1 from interests limit 1",
	} {
		any, _ := udb.exists(query)
		if any {
			return false
		}
	}

	root := fmt.Sprintf("%s/users/%s", data_dir, uid)
	entries, err := os.ReadDir(root)
	if err != nil {
		// No user directory at all = nothing to be unfresh about.
		if os.IsNotExist(err) {
			return true
		}
		// Stat error of an unknown kind — refuse cautiously.
		return false
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()

		// Check 3: entity-shaped subdir = evidence of entity-scoped writes.
		if valid(name, "entity") {
			return false
		}

		// Check 2: any file under <name>/files/ = an uploaded attachment.
		if user_files_dir_has_any(fmt.Sprintf("%s/%s/files", root, name)) {
			return false
		}
	}

	return true
}

// user_files_dir_has_any returns true if dir contains any regular file
// (recursively). Used by user_is_fresh; reading is bounded by the on-disk
// layout — attachment dirs are typically shallow.
func user_files_dir_has_any(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if e.IsDir() {
			if user_files_dir_has_any(fmt.Sprintf("%s/%s", dir, e.Name())) {
				return true
			}
			continue
		}
		return true
	}
	return false
}

// mochi.user.suspend(id) -> bool: Suspend a user (admin only)
func api_user_suspend(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "users/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <uid: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid uid")
	}

	if id == user.UID {
		return sl_error(fn, "cannot suspend self")
	}

	db := db_open("db/users.db")
	row, _ := db.row("select username from users where uid=?", id)
	if row == nil {
		return sl_error(fn, "user not found")
	}

	user_suspend(id)
	audit_user_suspended(user.Username, as_string(row["username"]))
	return sl.True, nil
}

// user_suspend suspends a user, who is quiet from then (user_quiet): other
// networks see them offline, their XMPP clients still connected among them
// (xmpp_quiet), each of which is then ended, the one waiting to be resumed
// included, as one held would go on reading what the account keeps, and
// signing in again is refused while suspended (user_by_uid); and their
// linked accounts' sessions end with them, as they would leave the user's
// accounts streaming to the apps meanwhile. Where the account is in its life
// is left as it was, so a closure still falls due and a restore still
// finishes. Its other networks' clients' sign-ins whose refresh tokens have
// already lapsed end (tokens_lapsed), as the rest wait the suspension out. It
// is held apart from a closing, its cancelling and an activation
// (closure_holding), so that one landing meanwhile takes effect once the
// suspension is done with.
func user_suspend(id string) {
	unlock := closure_holding(id)
	defer unlock()
	db_open("db/users.db").exec("update users set suspended=1 where uid=?", id)
	tokens_lapsed(id)
	presence_notify(id)
	xmpp_quiet(id)
	// Each ends on its own, so a client that has stopped reading holds up
	// neither the suspension nor the others' ending.
	for _, r := range xmpp_resources_user(id) {
		go r.end("not-authorized")
	}
	linked_stop_user(id)
}

// mochi.user.activate(uid) -> bool: Activate a suspended user (admin only)
func api_user_activate(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "users/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <uid: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid uid")
	}

	db := db_open("db/users.db")
	row, _ := db.row("select username from users where uid=?", id)
	if row == nil {
		return sl_error(fn, "user not found")
	}

	user_activate(id)
	audit_user_activated(user.Username, as_string(row["username"]))
	return sl.True, nil
}

// user_activate lifts a user's suspension, leaving the account where it is in
// its life: a closing account stays closing and a restoring one restoring. A
// server block made while they were suspended passed them over, as
// user_by_uid answers no one for a suspended user, so it reaches them now
// (user_resume), unless their restore is still to apply it: while their files
// are being restored, or while it owes their hosted accounts their settling
// (restore_mark), which waited for the activation and begins now, on its own
// goroutine as it may wait on their networks (restore_conclude), applying the
// blocks and starting the linked accounts' sessions as it ends
// (restore_complete). A closing user's settling waits for the closure's
// cancelling and the next start (restore_resume), as their accounts are not
// this server's until it is done. A user the suspension alone kept quiet is
// shown again (user_unquiet); one still closing or restoring stays quiet. The
// refresh tokens their other networks' clients kept through the suspension
// have their rest go on from where it held it before it is lifted
// (tokens_restart), and the devices they signed out of meanwhile lose their
// keys before it too, while no sign-in can name one (clients_departed); a
// restoring user's, whose files are being replaced, wait for the next
// activation. An account whose purge has come, or that the purge has
// claimed (closure_claim), is being deleted, as a cancel finds it
// (closure_cancel): its suspension is lifted, its tokens' rest going on, and
// nothing of it shown or resumed. All of it but the restore's settling is done
// with the user's closure held, so the purge cannot claim the account between
// the lifting and the resume, and delete it as it is resumed.
func user_activate(id string) {
	unlock := closure_holding(id)
	defer unlock()
	db := db_open("db/users.db")
	if claimed, _ := db.exists("select 1 from users where uid=? and "+closure_due, id, now()); claimed {
		tokens_restart(id)
		db.exec("update users set suspended=0 where uid=?", id)
		return
	}
	if held := user_held(id); held != nil && !user_pending(held) {
		clients_departed(held)
	}
	if suspended, _ := db.exists("select 1 from users where uid=? and suspended=1", id); suspended {
		tokens_restart(id)
		// Mochi's own sessions return to their rooms once the user is shown,
		// marked before the suspension is lifted, so a telling in between
		// does not find them shown and not returning.
		xmpp_mochi_return(id)
		db.exec("update users set suspended=0 where uid=?", id)
		user_unquiet(id)
	}
	user := user_by_uid(id)
	if user == nil || user_pending(user) {
		return
	}
	if !file_exists(restore_mark(id)) {
		user_resume(user)
		return
	}
	if user.Status != "active" {
		return
	}
	go guard("restore activation", nil, func() {
		// A settling that took the mark first ended before the blocks made
		// since were read: they reach the user here, as they would have
		// with no mark, if the user is still not suspended.
		if !restore_conclude(id, nil) {
			if user := user_by_uid(id); user != nil {
				user_resume(user)
			}
		}
	})
}

// user_resume brings a user back from a suspension: the people the server
// blocks no longer follow or are followed by them, and the blocked people's
// servers are told as they would have been at the block
// (server_blocked_apply); and their linked accounts' sessions, ended with the
// suspension, start again if the account is active, as they start for an
// active account at startup (linked_each).
func user_resume(user *User) {
	server_blocked_apply(user, true)
	if user.Status == "active" {
		linked_resume_user(user)
	}
}

// mochi.user.session.list(user?) -> list: List active sessions for current user or specified user (admin)
func api_user_session_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/sessions/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	target := user.UID
	if len(args) == 1 {
		id, ok := sl.AsString(args[0])
		if !ok {
			return sl_error(fn, "invalid user uid")
		}
		target = id
		if target != user.UID && !user.administrator() {
			return sl_error(fn, "access denied")
		}
	}

	db := db_open("db/sessions.db")
	rows, err := db.rows("select code, expires, created, accessed, address, agent from sessions where user=? and expires>=? order by accessed desc", target, now())
	if err != nil {
		return sl_error(fn, "database error")
	}

	// A short identifier replaces the stored code, and the server marks the
	// caller's own row: the cookie is HttpOnly, so the browser cannot identify its
	// own session and the UI would otherwise have to guess.
	current, _ := t.Local("session").(string)
	for _, row := range rows {
		if code, ok := row["code"].(string); ok {
			row["id"] = session_identifier(code)
			row["current"] = current != "" && code == current
			delete(row, "code")
		}
	}

	return sl_encode(rows), nil
}

// mochi.user.session.revoke(user_id, code?) -> int: Revoke session(s) for a user
// If code is provided, revokes that specific session. If omitted, revokes ALL sessions.
// Returns number of sessions revoked.
func api_user_session_revoke(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/sessions/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <user_uid: string>, [code: string]")
	}

	target, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid user uid")
	}

	// Only admins can revoke other users' sessions
	if target != user.UID && !user.administrator() {
		return sl_error(fn, "access denied")
	}

	db := db_open("db/sessions.db")
	var count int

	if len(args) == 2 {
		// Revoke specific session by hashed identifier
		id, ok := sl.AsString(args[1])
		if !ok {
			return sl_error(fn, "invalid session id")
		}
		// Find the session by matching hash
		codes, err := db.rows("select code from sessions where user=?", target)
		if err != nil {
			return sl_error(fn, "database error")
		}
		var found string
		for _, row := range codes {
			if code, ok := row["code"].(string); ok && session_identifier(code) == id {
				found = code
				break
			}
		}
		if found == "" {
			return sl_error(fn, "session not found")
		}
		db.exec("delete from sessions where user=? and code=?", target, found)
		count = 1
	} else {
		count = sessions_revoke_all(target)
	}

	return sl.MakeInt(count), nil
}

// session_identifier names a stored session to apps: the first sixteen
// characters of its code, the cookie's hash.
func session_identifier(code string) string {
	if len(code) > 16 {
		return code[:16]
	}
	return code
}

// sessions_revoke_all deletes every session for a user. Returns the number of
// sessions revoked.
func sessions_revoke_all(uid string) int {
	db := db_open("db/sessions.db")
	// Deleted however the read went, which is only for the count.
	codes, _ := db.rows("select code from sessions where user=?", uid)
	db.exec("delete from sessions where user=?", uid)
	return len(codes)
}

func (u *User) identity() *Entity {
	i, err := u.identity_read()
	if err != nil {
		info("Unable to read the identity of user %q: %v", u.UID, err)
	}
	return i
}

// identity_read is identity with an error when users.db would not say, rather
// than nil as for a user with no identity.
func (u *User) identity_read() (*Entity, error) {
	var identities []Entity
	if err := db_open("db/users.db").scans(&identities, "select * from entities where user=? and class='person' order by id limit 1", u.UID); err != nil {
		return nil, err
	}
	if len(identities) == 0 {
		return nil, nil
	}
	return &identities[0], nil
}

// Starlark methods
func (u *User) AttrNames() []string {
	return []string{"app", "id", "identity", "methods", "preference", "restore", "role", "status", "uid", "username"}
}

func (u *User) Attr(name string) (sl.Value, error) {
	switch name {
	case "app":
		return &UserApp{user: u}, nil
	case "id":
		return sl.String(u.UID), nil
	case "uid":
		return sl.String(u.UID), nil
	case "identity":
		return u.Identity, nil
	case "methods":
		return sl.String(u.Methods), nil
	case "preference":
		return &UserPreference{user: u}, nil
	case "restore":
		return sl.NewBuiltin("a.user.restore", u.restore), nil
	case "role":
		return sl.String(u.Role), nil
	case "status":
		return sl.String(user_status(u)), nil
	case "username":
		return sl.String(u.Username), nil
	default:
		return nil, nil
	}
}

func (u *User) Freeze() {}

// a.user.restore() -> dict | None: The state of a server-move restore this
// account arrived by, until the banner is dismissed (restore.show): the source
// server, the third-party sign-ins to re-link with the identifier used at each,
// and whether passkeys need re-registering. None for a normally created
// account. The re-link list names e-mail addresses, so it is gated like the
// rest of the sign-in settings.
func (u *User) restore(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(user_restore(u)), nil
}

// user_restore returns the post-restore banner state for a user, or nil once
// dismissed or when the account did not arrive by restore.
func user_restore(u *User) map[string]any {
	if u.Preferences["restore.show"] == "false" {
		return nil
	}
	udb := db_open("db/users.db")
	row, _ := udb.row("select restore_source, restore_passkeys from users where uid=?", u.UID)
	if row == nil {
		return nil
	}
	source := as_string(row["restore_source"])
	if source == "" {
		return nil
	}
	relinks := []any{}
	if links, _ := udb.rows("select service, identifier from relinks where user=? order by service", u.UID); links != nil {
		for _, l := range links {
			relinks = append(relinks, map[string]any{"service": as_string(l["service"]), "identifier": as_string(l["identifier"])})
		}
	}
	return map[string]any{"source": source, "relinks": relinks, "passkeys": as_int64(row["restore_passkeys"]) == 1}
}

func (u *User) Hash() (uint32, error) {
	return sl.String(u.UID).Hash()
}

func (u *User) String() string {
	return fmt.Sprintf("User %s", u.UID)
}

func (u *User) Truth() sl.Bool {
	return sl.True
}

func (u *User) Type() string {
	return "User"
}

// UserPreference provides Starlark access to user preferences via a.user.preference.*
type UserPreference struct {
	user *User
}

// Starlark interface methods for UserPreference
func (p *UserPreference) AttrNames() []string {
	return []string{"all", "delete", "get", "set"}
}

func (p *UserPreference) Attr(name string) (sl.Value, error) {
	switch name {
	case "all":
		return sl.NewBuiltin("a.user.preference.all", p.all), nil
	case "delete":
		return sl.NewBuiltin("a.user.preference.delete", p.delete), nil
	case "get":
		return sl.NewBuiltin("a.user.preference.get", p.get), nil
	case "set":
		return sl.NewBuiltin("a.user.preference.set", p.set), nil
	default:
		return nil, nil
	}
}

func (p *UserPreference) Freeze()               {}
func (p *UserPreference) Hash() (uint32, error) { return 0, nil }
func (p *UserPreference) String() string        { return "UserPreference" }
func (p *UserPreference) Truth() sl.Bool        { return sl.True }
func (p *UserPreference) Type() string          { return "UserPreference" }

// mochi.user.preference.get(name) -> string | None: A preference of the user
// the call is for, as a.user.preference.get reads it, for a function core
// calls with no action or event, such as one the ActivityPub engine hands an
// activity
func api_user_preference_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	return (&UserPreference{user: user}).get(t, fn, args, kwargs)
}

// a.user.preference.get(name) -> string | None: Get a user preference
func (p *UserPreference) get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <name: string>")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid name")
	}
	if v, ok := p.user.Preferences[name]; ok {
		return sl.String(v), nil
	}
	return sl.None, nil
}

// a.user.preference.set(name, value) -> string: Set a user preference
func (p *UserPreference) set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <name: string>, <value: string>")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid name")
	}
	value, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid value")
	}
	if !valid(name, "constant") {
		return sl_error(fn, "invalid name")
	}
	// The keys core reads are the settings app's to write; every app may keep
	// its own keys here, and a value core reads is checked whoever writes it.
	if preference_gated(name) {
		if err := require_permission(t, fn, "preferences/write"); err != nil {
			return sl_error(fn, "%v", err)
		}
	}
	if err := preference_validate(p.user, name, value); err != nil {
		return sl_error(fn, "%v", err)
	}
	user_preference_set(p.user, name, value)
	return sl.String(value), nil
}

// a.user.preference.delete(name) -> bool: Delete a user preference
func (p *UserPreference) delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <name: string>")
	}
	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid name")
	}
	// Gated as set is: deleting a key core reads puts the user's language,
	// zone or theme back to the default, which is the settings app's to do.
	if preference_gated(name) {
		if err := require_permission(t, fn, "preferences/write"); err != nil {
			return sl_error(fn, "%v", err)
		}
	}
	deleted := user_preference_delete(p.user, name)
	return sl.Bool(deleted), nil
}

// a.user.preference.all() -> dict: Get all user preferences
func (p *UserPreference) all(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return sl_encode(p.user.Preferences), nil
}

// UserApp provides access to user app bindings
type UserApp struct {
	user *User
}

func (p *UserApp) AttrNames() []string {
	return []string{"class", "path", "service", "version"}
}

func (p *UserApp) Attr(name string) (sl.Value, error) {
	switch name {
	case "class":
		return &UserAppClass{user: p.user}, nil
	case "path":
		return &UserAppPath{user: p.user}, nil
	case "service":
		return &UserAppService{user: p.user}, nil
	case "version":
		return &UserAppVersion{user: p.user}, nil
	default:
		return nil, nil
	}
}

func (p *UserApp) Freeze()               {}
func (p *UserApp) Hash() (uint32, error) { return 0, nil }
func (p *UserApp) String() string        { return "UserApp" }
func (p *UserApp) Truth() sl.Bool        { return sl.True }
func (p *UserApp) Type() string          { return "UserApp" }

// UserAppClass provides user class bindings
type UserAppClass struct {
	user *User
}

func (p *UserAppClass) AttrNames() []string {
	return []string{"get", "set", "delete", "list"}
}

func (p *UserAppClass) Attr(name string) (sl.Value, error) {
	switch name {
	case "get":
		return sl.NewBuiltin("a.user.app.class.get", p.get), nil
	case "set":
		return sl.NewBuiltin("a.user.app.class.set", p.set), nil
	case "delete":
		return sl.NewBuiltin("a.user.app.class.delete", p.delete), nil
	case "list":
		return sl.NewBuiltin("a.user.app.class.list", p.list), nil
	default:
		return nil, nil
	}
}

func (p *UserAppClass) Freeze()               {}
func (p *UserAppClass) Hash() (uint32, error) { return 0, nil }
func (p *UserAppClass) String() string        { return "UserAppClass" }
func (p *UserAppClass) Truth() sl.Bool        { return sl.True }
func (p *UserAppClass) Type() string          { return "UserAppClass" }

// The four binding families below decide which app answers for a class,
// service, URL path or version. Any installed app can reach them through
// a.user.app.*, so an ungated setter lets an app make itself the answer.

// a.user.app.class.get(class) -> string | None: Get user class binding
func (p *UserAppClass) get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var class string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "class", &class); err != nil {
		return sl_error(fn, "%v", err)
	}
	app := p.user.class_app(class)
	if app == "" {
		return sl.None, nil
	}
	return sl.String(app), nil
}

// a.user.app.class.set(class, app) -> None: Set user class binding
func (p *UserAppClass) set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var class, app string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "class", &class, "app", &app); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_class_app(class, app)
	return sl.None, nil
}

// a.user.app.class.delete(class) -> None: Delete user class binding
func (p *UserAppClass) delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var class string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "class", &class); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_class_app(class, "")
	return sl.None, nil
}

// a.user.app.class.list() -> dict: List all user class bindings
func (p *UserAppClass) list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	db := db_user(p.user, "user")
	defer db.close()
	rows, _ := db.rows("select class, app from classes")
	result := sl.NewDict(len(rows))
	for _, row := range rows {
		result.SetKey(sl.String(row["class"].(string)), sl.String(row["app"].(string)))
	}
	return result, nil
}

// UserAppService provides user service bindings
type UserAppService struct {
	user *User
}

func (p *UserAppService) AttrNames() []string {
	return []string{"get", "set", "delete", "list"}
}

func (p *UserAppService) Attr(name string) (sl.Value, error) {
	switch name {
	case "get":
		return sl.NewBuiltin("a.user.app.service.get", p.get), nil
	case "set":
		return sl.NewBuiltin("a.user.app.service.set", p.set), nil
	case "delete":
		return sl.NewBuiltin("a.user.app.service.delete", p.delete), nil
	case "list":
		return sl.NewBuiltin("a.user.app.service.list", p.list), nil
	default:
		return nil, nil
	}
}

func (p *UserAppService) Freeze()               {}
func (p *UserAppService) Hash() (uint32, error) { return 0, nil }
func (p *UserAppService) String() string        { return "UserAppService" }
func (p *UserAppService) Truth() sl.Bool        { return sl.True }
func (p *UserAppService) Type() string          { return "UserAppService" }

// a.user.app.service.get(service) -> string | None: Get user service binding
func (p *UserAppService) get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var service string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "service", &service); err != nil {
		return sl_error(fn, "%v", err)
	}
	app := p.user.service_app(service)
	if app == "" {
		return sl.None, nil
	}
	return sl.String(app), nil
}

// a.user.app.service.set(service, app) -> None: Set user service binding
func (p *UserAppService) set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var service, app string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "service", &service, "app", &app); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_service_app(service, app)
	return sl.None, nil
}

// a.user.app.service.delete(service) -> None: Delete user service binding
func (p *UserAppService) delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var service string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "service", &service); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_service_app(service, "")
	return sl.None, nil
}

// a.user.app.service.list() -> dict: List all user service bindings
func (p *UserAppService) list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	db := db_user(p.user, "user")
	defer db.close()
	rows, _ := db.rows("select service, app from services")
	result := sl.NewDict(len(rows))
	for _, row := range rows {
		result.SetKey(sl.String(row["service"].(string)), sl.String(row["app"].(string)))
	}
	return result, nil
}

// UserAppPath provides user path bindings
type UserAppPath struct {
	user *User
}

func (p *UserAppPath) AttrNames() []string {
	return []string{"get", "set", "delete", "list"}
}

func (p *UserAppPath) Attr(name string) (sl.Value, error) {
	switch name {
	case "get":
		return sl.NewBuiltin("a.user.app.path.get", p.get), nil
	case "set":
		return sl.NewBuiltin("a.user.app.path.set", p.set), nil
	case "delete":
		return sl.NewBuiltin("a.user.app.path.delete", p.delete), nil
	case "list":
		return sl.NewBuiltin("a.user.app.path.list", p.list), nil
	default:
		return nil, nil
	}
}

func (p *UserAppPath) Freeze()               {}
func (p *UserAppPath) Hash() (uint32, error) { return 0, nil }
func (p *UserAppPath) String() string        { return "UserAppPath" }
func (p *UserAppPath) Truth() sl.Bool        { return sl.True }
func (p *UserAppPath) Type() string          { return "UserAppPath" }

// a.user.app.path.get(path) -> string | None: Get user path binding
func (p *UserAppPath) get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var path string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "path", &path); err != nil {
		return sl_error(fn, "%v", err)
	}
	app := p.user.path_app(path)
	if app == "" {
		return sl.None, nil
	}
	return sl.String(app), nil
}

// user_path_bindable refuses a path a user may not bind to an app: one that is
// not an app path, or one reserved for an engine or the root app.
func user_path_bindable(path string) error {
	if !valid(path, "apppath") {
		return fmt.Errorf("invalid path %q", path)
	}
	if app_path_reserved(path) {
		return fmt.Errorf("path %q is reserved for a protocol engine or the home page", path)
	}
	return nil
}

// a.user.app.path.set(path, app) -> None: Set user path binding
func (p *UserAppPath) set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var path, app string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "path", &path, "app", &app); err != nil {
		return sl_error(fn, "%v", err)
	}
	if err := user_path_bindable(path); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_path_app(path, app)
	return sl.None, nil
}

// a.user.app.path.delete(path) -> None: Delete user path binding
func (p *UserAppPath) delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var path string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "path", &path); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_path_app(path, "")
	return sl.None, nil
}

// a.user.app.path.list() -> dict: List all user path bindings
func (p *UserAppPath) list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	db := db_user(p.user, "user")
	defer db.close()
	rows, _ := db.rows("select path, app from paths")
	result := sl.NewDict(len(rows))
	for _, row := range rows {
		result.SetKey(sl.String(row["path"].(string)), sl.String(row["app"].(string)))
	}
	return result, nil
}

// UserAppVersion provides user version bindings
type UserAppVersion struct {
	user *User
}

func (p *UserAppVersion) AttrNames() []string {
	return []string{"get", "set", "delete"}
}

func (p *UserAppVersion) Attr(name string) (sl.Value, error) {
	switch name {
	case "get":
		return sl.NewBuiltin("a.user.app.version.get", p.get), nil
	case "set":
		return sl.NewBuiltin("a.user.app.version.set", p.set), nil
	case "delete":
		return sl.NewBuiltin("a.user.app.version.delete", p.delete), nil
	default:
		return nil, nil
	}
}

func (p *UserAppVersion) Freeze()               {}
func (p *UserAppVersion) Hash() (uint32, error) { return 0, nil }
func (p *UserAppVersion) String() string        { return "UserAppVersion" }
func (p *UserAppVersion) Truth() sl.Bool        { return sl.True }
func (p *UserAppVersion) Type() string          { return "UserAppVersion" }

// a.user.app.version.get(app) -> dict | None: Get user version binding
func (p *UserAppVersion) get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/read"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var app string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "app", &app); err != nil {
		return sl_error(fn, "%v", err)
	}
	version, track := p.user.app_version(app)
	if version == "" && track == "" {
		return sl.None, nil
	}
	result := sl.NewDict(2)
	result.SetKey(sl.String("version"), sl.String(version))
	result.SetKey(sl.String("track"), sl.String(track))
	return result, nil
}

// a.user.app.version.set(app, version?, track?) -> None: Set user version binding
func (p *UserAppVersion) set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var app, version, track string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "app", &app, "version?", &version, "track?", &track); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_app_version(app, version, track)
	return sl.None, nil
}

// a.user.app.version.delete(app) -> None: Delete user version binding
func (p *UserAppVersion) delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/apps/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	var app string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "app", &app); err != nil {
		return sl_error(fn, "%v", err)
	}
	p.user.set_app_version(app, "", "")
	return sl.None, nil
}
