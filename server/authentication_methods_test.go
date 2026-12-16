// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestOauthAvailableNeedsAVerifiableIdentity: an OAuth identity counts toward
// the factor, and lets the user require it, only while this server can still
// verify it. A step-up offers nothing for any other, so requiring OAuth on one
// left the account with a required factor no step-up could satisfy.
func TestOauthAvailableNeedsAVerifiableIdentity(t *testing.T) {
	create_test_users_db(t)
	users := db_open("db/users.db")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	settings := db_open("db/settings.db")
	settings.exec("create table settings (name text primary key, value text not null)")
	users.exec("insert into users (uid, username, methods) values ('u1', 'a@example.com', 'email')")
	saved := networks_development
	t.Cleanup(func() { networks_development = saved })
	networks_development = false

	load := func() *User {
		var u User
		if !users.scan(&u, "select uid, username, role, methods, disabled, status from users where uid='u1'") {
			t.Fatal("reload failed")
		}
		return &u
	}

	// A Google identity on a server with no Google client configured.
	users.exec("insert into oauth (user, provider, subject, created) values ('u1', 'google', 's1', 1)")
	if user_method_available(load(), "oauth") {
		t.Error("an identity whose provider is not offered counted as available")
	}
	if code := user_methods_configure(load(), "oauth", "required"); code != "credential" {
		t.Errorf("require oauth on an unverifiable identity = %q, want credential", code)
	}

	// The same identity once the provider is offered.
	setting_set("oauth_google_client_id", "id")
	setting_set("oauth_google_client_secret", "secret")
	if !user_method_available(load(), "oauth") {
		t.Error("an identity whose provider is offered did not count")
	}
	if code := user_methods_configure(load(), "oauth", "required"); code != "" {
		t.Errorf("require oauth on a verifiable identity = %q, want ok", code)
	}

	// A network identity alone counts only while networks are offered.
	users.exec("update users set methods='email' where uid='u1'")
	users.exec("delete from oauth")
	users.exec("insert into oauth (user, provider, subject, created) values ('u1', 'mastodon', 's2', 1)")
	if user_method_available(load(), "oauth") {
		t.Error("a Mastodon identity counted while networks are off")
	}
	networks_development = true
	if !user_method_available(load(), "oauth") {
		t.Error("a Mastodon identity did not count while networks are on")
	}
}

// TestRequiredOauthDropsOutWhenItCannotBeVerified: a user who required OAuth
// while their provider was offered keeps it in their methods when the operator
// stops offering it. Sign-in and step-up then ask, as with nothing required,
// for any one usable factor, the grid no longer reads it as required, and the
// user may step it down - but not lean on it as their way in.
func TestRequiredOauthDropsOutWhenItCannotBeVerified(t *testing.T) {
	create_test_users_db(t)
	users := db_open("db/users.db")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	users.exec("create table credentials (id blob primary key, user text not null, public_key blob not null, sign_count integer not null default 0, name text not null default '', transports text not null default '', backup_eligible integer not null default 0, backup_state integer not null default 0, created integer not null)")
	users.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	db_open("db/settings.db").exec("create table settings (name text primary key, value text not null)")
	users.exec("insert into users (uid, username, methods) values ('u1', 'a@example.com', 'email')")
	users.exec("insert into oauth (user, provider, subject, created) values ('u1', 'google', 's1', 1)")
	setting_set("oauth_google_client_id", "id")
	setting_set("oauth_google_client_secret", "secret")
	if code := user_methods_configure(&User{UID: "u1", Username: "a@example.com", Methods: "email"}, "oauth", "required"); code != "" {
		t.Fatalf("require oauth on a verifiable identity = %q, want ok", code)
	}
	users.exec("update users set methods='oauth' where uid='u1'")

	load := func() *User {
		var u User
		if !users.scan(&u, "select uid, username, role, methods, disabled, status from users where uid='u1'") {
			t.Fatal("reload failed")
		}
		return &u
	}
	required := func(list []string) bool {
		return slices.Contains(list, "oauth")
	}

	// Positive control: while Google is offered, OAuth is asked of sign-in and
	// step-up alike, and is all the login screen offers.
	if !required(auth_remaining_methods(load(), "")) || !required(reauthentication_required(load())) {
		t.Fatal("oauth not required while its provider is offered")
	}
	if offered := user_login_offered(load()); len(offered) != 0 {
		t.Fatalf("login offered %v while only oauth is required, want nothing but the oauth button", offered)
	}

	// The operator removes Google's client.
	setting_set("oauth_google_client_id", "")
	user := load()
	if got := auth_remaining_methods(user, ""); required(got) {
		t.Errorf("sign-in still requires oauth (%v): only recovery codes get this user in", got)
	}
	if got := reauthentication_required(user); required(got) {
		t.Errorf("step-up still requires oauth (%v): it can never complete", got)
	}
	if offered := user_login_offered(user); len(offered) == 0 {
		t.Error("login offers nothing: the user is left with recovery codes alone")
	}
	if state := user_method_state(user, "oauth"); state == "required" {
		t.Error("the settings grid reads an unverifiable oauth as required")
	}
	// Disabling email would leave nothing that signs in: the stale requirement
	// is no way in.
	if code := user_method_refusal(user, "email", "disabled"); code != "last" {
		t.Errorf("disable email beside an unverifiable oauth = %q, want last", code)
	}
	for _, state := range []string{"allowed", "disabled"} {
		if code := user_method_refusal(user, "oauth", state); code != "" {
			t.Errorf("step oauth down to %s = %q, want ok", state, code)
		}
	}
	if code := user_method_refusal(user, "oauth", "required"); code != "credential" {
		t.Errorf("require an unverifiable oauth = %q, want credential", code)
	}
}

func TestUserMethodsConfigure(t *testing.T) {
	create_test_users_db(t)

	users := db_open("db/users.db")
	// create_test_users_db now includes the disabled column; add the credential
	// tables that availability checks read.
	users.exec("create table credentials (id blob primary key, user text not null, public_key blob not null, sign_count integer not null default 0, name text not null default '', transports text not null default '', backup_eligible integer not null default 0, backup_state integer not null default 0, created integer not null)")
	users.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")

	settings := db_open("db/settings.db")
	settings.exec("create table settings (name text primary key, value text not null)")

	users.exec("insert into users (uid, username, methods) values ('u1', 'a@example.com', 'email')")

	// load re-reads u1 so each step sees the persisted methods/disabled.
	load := func() *User {
		var u User
		if !users.scan(&u, "select uid, username, role, methods, disabled, status from users where uid='u1'") {
			t.Fatal("reload failed")
		}
		return &u
	}

	// Default: email is required.
	if s := user_method_state(load(), "email"); s != "required" {
		t.Errorf("email state = %q, want required", s)
	}

	// Disabling email while it's the only factor is refused (lockout guard).
	if code := user_methods_configure(load(), "email", "disabled"); code != "last" {
		t.Errorf("disable last factor = %q, want last", code)
	}

	// Register a passkey, allow it, then email can drop to allowed.
	users.exec("insert into credentials (id, user, public_key, created) values (x'01', 'u1', x'00', 1)")
	if code := user_methods_configure(load(), "passkey", "allowed"); code != "" {
		t.Errorf("allow passkey = %q, want ok", code)
	}
	if code := user_methods_configure(load(), "email", "allowed"); code != "" {
		t.Errorf("relax email to allowed = %q, want ok", code)
	}
	u := load()
	if u.Methods != "" {
		t.Errorf("methods = %q, want empty (nothing required)", u.Methods)
	}
	if got := user_login_factors(u); len(got) != 2 || got[0] != "email" || got[1] != "passkey" {
		t.Errorf("login factors = %v, want [email passkey]", got)
	}

	// Require passkey -> it AND-s into login; auth_remaining tracks it.
	if code := user_methods_configure(load(), "passkey", "required"); code != "" {
		t.Errorf("require passkey = %q, want ok", code)
	}
	if rem := auth_remaining_methods(load(), "email"); len(rem) != 1 || rem[0] != "passkey" {
		t.Errorf("remaining after email = %v, want [passkey]", rem)
	}
	if rem := auth_remaining_methods(load(), "passkey"); len(rem) != 0 {
		t.Errorf("remaining after passkey = %v, want none", rem)
	}

	// Requiring/allowing a factor with no credential is refused.
	if code := user_methods_configure(load(), "totp", "required"); code != "credential" {
		t.Errorf("require totp without secret = %q, want credential", code)
	}

	// Recovery can never be required. OAuth can be required now that it's an
	// independent factor, but only with a linked provider - none is linked here,
	// so it's gated on the credential rather than hard-rejected.
	if code := user_methods_configure(load(), "recovery", "required"); code != "invalid" {
		t.Errorf("require recovery = %q, want invalid", code)
	}
	if code := user_methods_configure(load(), "oauth", "required"); code != "credential" {
		t.Errorf("require oauth without a linked provider = %q, want credential", code)
	}

	// Unknown method / state are rejected.
	if code := user_methods_configure(load(), "sms", "allowed"); code != "invalid" {
		t.Errorf("unknown method = %q, want invalid", code)
	}
	if code := user_methods_configure(load(), "email", "sometimes"); code != "invalid" {
		t.Errorf("unknown state = %q, want invalid", code)
	}

	// Disabling a method is recorded and reflected in the state.
	users.exec("update users set methods='email', disabled='' where uid='u1'")
	if code := user_methods_configure(load(), "passkey", "disabled"); code != "" {
		t.Errorf("disable passkey = %q, want ok", code)
	}
	if s := user_method_state(load(), "passkey"); s != "disabled" {
		t.Errorf("passkey state after disable = %q, want disabled", s)
	}
	if user_method_usable(load(), "passkey") {
		t.Error("disabled passkey reported usable")
	}

	// Operator floor: system email=required forbids lowering email.
	setting_set("auth_email", "required")
	if code := user_methods_configure(load(), "email", "allowed"); code != "blocked" {
		t.Errorf("lower system-required email = %q, want blocked", code)
	}
	// Operator ceiling: system passkey=disabled forbids enabling passkey.
	setting_set("auth_passkey", "disabled")
	if code := user_methods_configure(load(), "passkey", "allowed"); code != "blocked" {
		t.Errorf("enable system-disabled passkey = %q, want blocked", code)
	}
}

// TestUserMethodStateOperatorClamp covers the operator-policy clamp in
// user_method_state (the settings grid's displayed state): a server-disabled
// method reads "disabled" and server-required email reads "required", whatever
// the user set or has registered.
func TestUserMethodStateOperatorClamp(t *testing.T) {
	create_test_users_db(t)

	users := db_open("db/users.db")
	users.exec("create table credentials (id blob primary key, user text not null, public_key blob not null, sign_count integer not null default 0, name text not null default '', transports text not null default '', backup_eligible integer not null default 0, backup_state integer not null default 0, created integer not null)")
	users.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	settings := db_open("db/settings.db")
	settings.exec("create table settings (name text primary key, value text not null)")
	users.exec("insert into users (uid, username, methods) values ('u1', 'a@example.com', '')")
	// A registered passkey: without the clamp this would read "allowed".
	users.exec("insert into credentials (id, user, public_key, created) values (x'01', 'u1', x'00', 1)")

	load := func() *User {
		var u User
		users.scan(&u, "select uid, username, role, methods, disabled, status from users where uid='u1'")
		return &u
	}

	setting_set("auth_passkey", "disabled")
	if s := user_method_state(load(), "passkey"); s != "disabled" {
		t.Errorf("passkey state with auth_passkey=disabled = %q, want disabled", s)
	}
	setting_set("auth_email", "required")
	if s := user_method_state(load(), "email"); s != "required" {
		t.Errorf("email state with auth_email=required = %q, want required", s)
	}
}

// TestPartialContinue verifies MFA factors converge onto one partial in any
// completion order, and that another user's cookie is never merged.
func TestPartialContinue(t *testing.T) {
	create_test_sessions_db(t)

	sessions := db_open("db/sessions.db")
	request := func(cookie string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/_/auth/verify", nil)
		if cookie != "" {
			c.Request.AddCookie(&http.Cookie{Name: "login_partial", Value: cookie})
		}
		return c
	}

	// First factor without a cookie: a fresh partial holding just it.
	alice := &User{UID: "u-alice", Username: "alice@example.com", Methods: "email,passkey"}
	partial, remaining := partial_continue(request(""), alice, "email")
	if partial == "" || len(remaining) != 1 || remaining[0] != "passkey" {
		t.Fatalf("first factor: partial=%q remaining=%v, want fresh partial remaining [passkey]", partial, remaining)
	}

	// Second factor with the cookie: folds in, satisfies, deletes the partial.
	done, left := partial_continue(request(partial), alice, "passkey")
	if done != "" || left != nil {
		t.Errorf("second factor: partial=%q remaining=%v, want completion", done, left)
	}
	if exists, _ := sessions.exists("select 1 from partial where id=?", partial); exists {
		t.Error("satisfied partial should be deleted")
	}

	// Three factors: the middle completion updates the same partial in place,
	// storing the completed set in canonical order.
	carol := &User{UID: "u-carol", Username: "carol@example.com", Methods: "email,passkey,totp"}
	first, left := partial_continue(request(""), carol, "passkey")
	if first == "" || len(left) != 2 {
		t.Fatalf("carol first factor: partial=%q remaining=%v", first, left)
	}
	second, left := partial_continue(request(first), carol, "email")
	if second != first {
		t.Errorf("second factor minted a new partial %q, want in-place update of %q", second, first)
	}
	if len(left) != 1 || left[0] != "totp" {
		t.Errorf("carol remaining = %v, want [totp]", left)
	}
	row, _ := sessions.row("select completed from partial where id=?", first)
	if row == nil || row["completed"].(string) != "email,passkey" {
		t.Errorf("completed = %v, want canonical email,passkey", row)
	}

	// A cookie naming another user's partial is never merged: bob gets his
	// own fresh partial and carol's row stays untouched.
	bob := &User{UID: "u-bob", Username: "bob@example.com", Methods: "email,totp"}
	other, left := partial_continue(request(first), bob, "email")
	if other == "" || other == first {
		t.Errorf("cross-user cookie merged: got %q (carol's %q)", other, first)
	}
	if len(left) != 1 || left[0] != "totp" {
		t.Errorf("bob remaining = %v, want [totp]", left)
	}
	row, _ = sessions.row("select completed from partial where id=?", first)
	if row == nil || row["completed"].(string) != "email,passkey" {
		t.Errorf("carol's partial mutated by bob's completion: %v", row)
	}
}

// TestAccountGateSpacing checks the reserved-slot spacing curve: the first few
// failures reserve at the floor, then the gap doubles per failure and caps.
func TestAccountGateSpacing(t *testing.T) {
	if g := account_gate_spacing(0); g != account_gate_floor {
		t.Errorf("free tier spacing = %d, want floor %d", g, account_gate_floor)
	}
	if g := account_gate_spacing(account_gate_free); g != account_gate_floor {
		t.Errorf("last free spacing = %d, want floor %d", g, account_gate_floor)
	}
	if g := account_gate_spacing(account_gate_free + 2); g != 2 {
		t.Errorf("second paid spacing = %d, want 2", g)
	}
	if g := account_gate_spacing(1000); g != account_wait_maximum {
		t.Errorf("far past the cap = %d, want %d", g, account_wait_maximum)
	}
}

// TestAccountGateReserve: concurrent guesses serialise through the gate lock
// and get distinct, increasing wait slots; past the maximum-wait depth the gate
// refuses rather than queue.
func TestAccountGateReserve(t *testing.T) {
	gate := &account_gate{entries: make(map[string]*account_gate_entry)}

	// A burst of reservations (no failures recorded yet) gets floor-spaced,
	// increasing slots — never all zero.
	var waits []int64
	for i := 0; i < 20; i++ {
		wait, ok := gate.reserve("u1")
		if !ok {
			break
		}
		waits = append(waits, wait)
	}
	if len(waits) < 2 || waits[0] != 0 || waits[1] < account_gate_floor {
		t.Fatalf("burst did not serialise: %v (want 0, then >= floor, increasing)", waits)
	}
	for i := 1; i < len(waits); i++ {
		if waits[i] <= waits[i-1] {
			t.Errorf("slot %d (%d) not after slot %d (%d) — parallel bypass", i, waits[i], i-1, waits[i-1])
		}
	}
	// Beyond the maximum-wait depth the gate refuses rather than hold a goroutine.
	if _, ok := gate.reserve("u1"); ok {
		t.Error("a queue past account_wait_max must be refused (429), not queued")
	}
	// The reserved queue never climbs past the window, so recovery after a
	// flood is bounded by account_wait_maximum — not 2x it, and never unbounded
	// under sustained load.
	if depth := gate.entries["u1"].next - now(); depth > account_wait_maximum {
		t.Errorf("queue depth %ds exceeds account_wait_max %ds — recovery not bounded", depth, account_wait_maximum)
	}
	// A different account is unaffected: its first slot is immediate.
	if wait, ok := gate.reserve("u2"); !ok || wait != 0 {
		t.Errorf("separate account: wait=%d ok=%v, want immediate slot", wait, ok)
	}
}

// TestAccountGateDone: a credential settling while other reservations sleep
// clears the penalty but must not rewind the timeline; the entry drops only
// when the last in-flight attempt settles.
func TestAccountGateDone(t *testing.T) {
	gate := &account_gate{entries: make(map[string]*account_gate_entry)}

	// Three concurrent attempts reserve distinct slots and are "sleeping".
	gate.reserve("u")
	gate.reserve("u")
	_, last := gate.reserve("u")
	if !last {
		t.Fatal("third reservation should still fit under the cap")
	}
	entry := gate.entries["u"]
	if entry.pending != 3 {
		t.Fatalf("pending = %d, want 3", entry.pending)
	}
	next_before := entry.next

	// The first attempt succeeds mid-flight. The entry must survive (two still
	// pending), the timeline must not move, and the penalty must clear.
	gate.done("u", true)
	entry = gate.entries["u"]
	if entry == nil {
		t.Fatal("entry deleted while reservations still pending — timeline rewound")
	}
	if entry.next != next_before {
		t.Errorf("next moved on a mid-flight success: %d != %d", entry.next, next_before)
	}
	if entry.pending != 2 || entry.failures != 0 {
		t.Errorf("after mid-flight success: pending=%d failures=%d, want 2 / 0", entry.pending, entry.failures)
	}
	// A new request still lands after the sleepers — no overlap.
	if wait, ok := gate.reserve("u"); !ok || wait == 0 {
		t.Errorf("new reservation overlapped the sleepers: wait=%d ok=%v", wait, ok)
	}

	// Drain the rest; the last settle clears the entry entirely.
	gate.done("u", false)
	gate.done("u", false)
	gate.done("u", true)
	if gate.entries["u"] != nil {
		t.Error("entry should be cleared once the last reservation settles")
	}
}

// TestAccountRateLimit verifies how wrong authenticator codes end: with spacing
// neutralised (so serial attempts don't sleep), each of the account's first
// account_failures_maximum is answered 401 and counted, and after them the
// account takes no authenticator code as a first factor, answering the
// refusal that sends the owner to the emailed code - never a 429 that a third
// party could hold the account's every factor in.
func TestAccountRateLimit(t *testing.T) {
	create_test_users_db(t)

	users := db_open("db/users.db")
	users.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	users.exec("insert into users (uid, username, methods) values ('u-limit', 'limit@example.com', 'totp')")
	users.exec("insert into totp (user, secret, verified, created) values ('u-limit', 'JBSWY3DPEHPK3PXP', 1, 1)")
	db_open("db/sessions.db").exec("create table failures (user text primary key, count integer not null default 0, updated integer not null)")
	db_open("db/sessions.db").exec("create table lockouts (user text primary key, count integer not null default 0, trips integer not null default 0, expires integer not null default 0, updated integer not null)")
	defer account_login.reset("u-limit")
	defer account_shared.reset("u-limit")

	// Neutralise spacing (floor 0 AND a free tier past the attempt count) so
	// serial attempts reserve immediate slots and never sleep; the spacing and
	// serialisation are covered by TestAccountGateReserve.
	saved_floor, saved_free := account_gate_floor, account_gate_free
	account_gate_floor, account_gate_free = 0, 1_000_000
	defer func() { account_gate_floor, account_gate_free = saved_floor, saved_free }()

	attempt := func() int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/_/auth/totp", strings.NewReader(`{"email":"limit@example.com","code":"000000"}`))
		c.Request.Header.Set("Content-Type", "application/json")
		web_auth_totp(c)
		return w.Code
	}

	for i := 0; i < account_failures_maximum; i++ {
		if code := attempt(); code != http.StatusUnauthorized {
			t.Fatalf("wrong attempt %d: got %d, want 401 (never a hard 429 lockout)", i, code)
		}
	}
	if account_shared.entries["u-limit"] == nil || account_shared.entries["u-limit"].failures == 0 {
		t.Error("failures should accumulate")
	}
	for i := 0; i < 5; i++ {
		if code := attempt(); code != http.StatusForbidden {
			t.Fatalf("attempt %d past the run of wrong codes: got %d, want 403 (send the owner to the emailed code)", i, code)
		}
	}
}

// The refusing gate is keyed on account and source address: one address that
// has exhausted its slots is refused, the owner arriving from another is not.
func TestAccountGateIsScopedToTheSourceAddress(t *testing.T) {
	defer account_login.reset("victim")
	attacker := account_key("victim", "203.0.113.5")
	owner := account_key("victim", "198.51.100.7")
	account_login.entries[attacker] = &account_gate_entry{failures: 7, next: now()}
	if _, ok := account_login.reserve(attacker); !ok {
		t.Fatal("the attacker's own front-of-queue probe was refused")
	}
	if _, ok := account_login.reserve(attacker); ok {
		t.Error("the same address was not refused behind its own probe")
	}
	if wait, ok := account_login.reserve(owner); !ok || wait != 0 {
		t.Errorf("the owner from another address: wait=%d accepted=%v, want an immediate slot", wait, ok)
	}
}

// The shared gate refuses what it has no slot for: an attempt past the window
// that waited and then verified anyway let any number run at once, so the
// guesses one account took grew with the addresses sending them.
func TestSharedGateRefusesPastTheWindow(t *testing.T) {
	defer account_shared.reset("victim")
	account_shared.entries["victim"] = &account_gate_entry{failures: 7, next: now() + account_wait_maximum}
	if _, ok := account_shared.reserve("victim"); ok {
		t.Fatal("THE POINT: the shared gate gave an attempt past its window leave to verify")
	}
	if next := account_shared.entries["victim"].next - now(); next > account_wait_maximum {
		t.Errorf("an overflow attempt pushed the queue to %ds", next)
	}
	if pending := account_shared.entries["victim"].pending; pending != 0 {
		t.Errorf("a refused attempt is pending: %d", pending)
	}
}

// Through the guard: a full shared queue refuses an address of its own, and
// gives back the slot the per-address gate had already handed it, so the
// refusal costs that address nothing it never used.
func TestAccountGateGuardRefusesPastTheSharedWindow(t *testing.T) {
	defer account_login.reset("victim")
	defer account_shared.reset("victim")
	gin.SetMode(gin.TestMode)
	account_shared.entries["victim"] = &account_gate_entry{failures: 7, next: now() + account_wait_maximum}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/totp", nil)
	c.Request.RemoteAddr = "198.51.100.7:4000"
	if account_gate_guard(c, "victim") || w.Code != http.StatusTooManyRequests {
		t.Fatalf("THE POINT: an attempt the shared gate has no slot for went on to verify: code %d", w.Code)
	}
	if entry := account_login.entries[account_key("victim", "198.51.100.7")]; entry == nil || entry.pending != 0 {
		t.Errorf("the per-address reservation was not given back: %+v", entry)
	}
}

// Through the guard: the guessing address gets the 429, the owner's does not.
func TestAccountGateGuardRefusesOnlyTheGuessingAddress(t *testing.T) {
	defer account_login.reset("victim")
	defer account_shared.reset("victim")
	saved_floor, saved_wait := account_gate_floor, account_wait_maximum
	account_gate_floor, account_wait_maximum = 0, 0
	defer func() { account_gate_floor, account_wait_maximum = saved_floor, saved_wait }()
	gin.SetMode(gin.TestMode)
	request := func(address string) (*gin.Context, *httptest.ResponseRecorder) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/_/auth/totp", nil)
		c.Request.RemoteAddr = address + ":4000"
		return c, w
	}

	account_login.entries[account_key("victim", "203.0.113.5")] = &account_gate_entry{failures: 7, next: now() + 8}
	c, w := request("203.0.113.5")
	if account_gate_guard(c, "victim") || w.Code != http.StatusTooManyRequests {
		t.Errorf("the guessing address was not refused: code %d", w.Code)
	}
	c, w = request("198.51.100.7")
	if !account_gate_guard(c, "victim") {
		t.Errorf("the owner's address was refused: code %d", w.Code)
	}
	account_gate_settle(c, "victim", true)
}
