// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// The bound on guesses at an account's guessable factors: the run of wrong
// authenticator and recovery codes counted in sessions.db, what it stops, what
// still signs in, and the work a recovery attempt spends.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pquerna/otp/totp"
	sl "go.starlark.net/starlark"
	"golang.org/x/crypto/bcrypt"
)

const guessing_secret = "JBSWY3DPEHPK3PXP"

// guessing_env lays the whole schema and one account with an authenticator,
// required as its only factor, and takes the spacing out of the account gates
// so serial attempts never sleep.
func guessing_env(t *testing.T, uid string, address string) *User {
	t.Helper()
	gin.SetMode(gin.TestMode)
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, methods) values (?, ?, 'totp')", uid, address)
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', 'Guess')", "e-"+uid, "fp-"+uid, uid)
	users.exec("insert into totp (user, secret, verified, created) values (?, ?, 1, 1)", uid, guessing_secret)
	saved_floor, saved_free := account_gate_floor, account_gate_free
	account_gate_floor, account_gate_free = 0, 1_000_000
	t.Cleanup(func() {
		account_gate_floor, account_gate_free = saved_floor, saved_free
		account_login.reset(account_key(uid, "192.0.2.1"))
		account_shared.reset(uid)
		account_stepup.reset(uid)
	})
	return user_by_username(address)
}

// guessing_totp posts one code to /_/auth/totp.
func guessing_totp(address string, code string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/totp", strings.NewReader(`{"email":"`+address+`","code":"`+code+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	for _, cookie := range cookies {
		c.Request.AddCookie(cookie)
	}
	web_auth_totp(c)
	return w
}

// guessing_right is the authenticator's code for now.
func guessing_right(t *testing.T) string {
	t.Helper()
	code, err := totp.GenerateCode(guessing_secret, time.Unix(now(), 0))
	if err != nil {
		t.Fatal(err)
	}
	return code
}

// guessing_step is the authenticator's code steps periods from now, which a
// verifier takes within a step either side.
func guessing_step(t *testing.T, steps int) string {
	t.Helper()
	code, err := totp.GenerateCode(guessing_secret, time.Unix(now()+int64(steps)*totp_period, 0))
	if err != nil {
		t.Fatal(err)
	}
	return code
}

// TestGuessesTripTheAuthenticator: wrong codes from any address count against
// the account, and once account_failures_maximum have been made the
// authenticator no longer opens a sign-in on its own, even with the right
// code. It still completes one the emailed code began, and a sign-in by an
// unguessable factor clears the count.
func TestGuessesTripTheAuthenticator(t *testing.T) {
	user := guessing_env(t, "u-guess", "guess@example.com")
	for i := 0; i < account_failures_maximum; i++ {
		if w := guessing_totp("guess@example.com", "000000"); w.Code != http.StatusUnauthorized {
			t.Fatalf("wrong code %d: %d %s", i, w.Code, w.Body.String())
		}
	}
	if !account_failures_tripped("u-guess") {
		t.Fatal("THE POINT: a run of wrong codes is not counted against the account")
	}
	right := guessing_right(t)
	w := guessing_totp("guess@example.com", right)
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "email_code_required") {
		t.Errorf("THE POINT: the right code alone still signs in after the run of wrong ones: %d %s", w.Code, w.Body.String())
	}

	// After the emailed code, in the same partial sign-in, it completes it.
	partial := random_alphanumeric(32)
	partial_create(db_open("db/sessions.db"), partial, "u-guess", "email", "totp", now()+300)
	db_open("db/users.db").exec("update users set methods='email,totp' where uid='u-guess'")
	w = guessing_totp("guess@example.com", right, &http.Cookie{Name: "login_partial", Value: partial})
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "mfa") {
		t.Errorf("the code after the emailed one was refused: %d %s", w.Code, w.Body.String())
	}
	if !account_failures_tripped("u-guess") {
		t.Error("an authenticator code cleared the count: it is the factor being guessed")
	}

	// A partial begun by the authenticator itself does not count as proven.
	other := random_alphanumeric(32)
	partial_create(db_open("db/sessions.db"), other, "u-guess", "totp", "email", now()+300)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/", nil)
	c.Request.AddCookie(&http.Cookie{Name: "login_partial", Value: other})
	if partial_proven(c, user) {
		t.Error("a partial only the authenticator advanced was taken as proven")
	}

	// A sign-in by an unguessable factor ends the run.
	c, _ = gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/", nil)
	partial_continue(c, user, "email")
	if account_failures_tripped("u-guess") {
		t.Error("THE POINT: a sign-in by the emailed code left the count in place")
	}
}

// TestEmailSecondFactorClearsTheCount: the emailed code proved as the second
// factor of a sign-in ends the run as it does as the first.
func TestEmailSecondFactorClearsTheCount(t *testing.T) {
	guessing_env(t, "u-second", "second@example.com")
	db_open("db/users.db").exec("update users set methods='totp,email' where uid='u-second'")
	for i := 0; i < account_failures_maximum; i++ {
		account_failures_add("u-second")
	}
	sessions := db_open("db/sessions.db")
	partial := random_alphanumeric(32)
	partial_create(sessions, partial, "u-second", "totp", "email", now()+300)
	sessions.exec("insert into codes (code, username, expires) values ('SECONDCODE', 'second@example.com', ?)", now()+3600)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/methods", strings.NewReader(`{"partial":"`+partial+`","method":"email","code":"SECONDCODE"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	web_auth_mfa(c)
	if w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the emailed second factor: %d %s", w.Code, w.Body.String())
	}
	if account_failures_tripped("u-second") {
		t.Error("THE POINT: a sign-in completed by the emailed code left the count in place")
	}
}

// TestFailuresAreForgotten: a count is forgotten account_failures_expiry after
// its last failure - the next starts again from one - and the sweep drops it.
func TestFailuresAreForgotten(t *testing.T) {
	guessing_env(t, "u-forget", "forget@example.com")
	for i := 0; i < account_failures_maximum; i++ {
		account_failures_add("u-forget")
	}
	if !account_failures_tripped("u-forget") {
		t.Fatal("CONTROL: the count did not trip")
	}
	sessions := db_open("db/sessions.db")
	sessions.exec("update failures set updated=? where user='u-forget'", now()-account_failures_expiry-1)
	if account_failures_tripped("u-forget") {
		t.Error("THE POINT: a count past its expiry still trips")
	}
	account_failures_add("u-forget")
	if row, _ := sessions.row("select count from failures where user='u-forget'"); row_int(row, "count") != 1 {
		t.Errorf("a failure after the expiry continued the old count: %v", row)
	}
	sessions.exec("update failures set updated=? where user='u-forget'", now()-account_failures_expiry-1)
	account_failures_sweep()
	if row, _ := sessions.row("select 1 from failures where user='u-forget'"); row != nil {
		t.Error("the sweep kept a forgotten count")
	}
}

// TestRatelimitManagerSweepsEveryAccountGate: the step-up gate and the
// failures table are swept with the login gates, so a penalty decays and the
// map does not keep every account that ever mistyped a code.
func TestRatelimitManagerSweepsEveryAccountGate(t *testing.T) {
	body := function_body(t, "ratelimit.go", "func ratelimit_sweep(")
	for _, call := range []string{"account_login.cleanup()", "account_shared.cleanup()", "account_stepup.cleanup()", "account_failures_sweep()"} {
		if !strings.Contains(body, call) {
			t.Errorf("THE POINT: ratelimit_sweep does not call %s", call)
		}
	}
}

// TestTotpSuspensionOnlyAfterTheRightCode: a stranger with six digits learns
// nothing of a suspension - a wrong code is wrong, as for any account - and the
// owner, with the right one, learns why they cannot sign in.
func TestTotpSuspensionOnlyAfterTheRightCode(t *testing.T) {
	guessing_env(t, "u-held", "held@example.com")
	db_open("db/users.db").exec("update users set status='suspended', suspended=1 where uid='u-held'")
	if !user_suspended("u-held") {
		t.Fatal("CONTROL: the account does not read as suspended")
	}
	w := guessing_totp("held@example.com", "000000")
	if w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), "suspended") {
		t.Errorf("THE POINT: a wrong code told the caller the account is suspended: %d %s", w.Code, w.Body.String())
	}
	w = guessing_totp("held@example.com", guessing_right(t))
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), `"suspended"`) {
		t.Errorf("the right code was not told of the suspension: %d %s", w.Code, w.Body.String())
	}
}

// recovery_attempt posts one recovery sign-in and reports the answer and every
// hash the attempt compared the code with.
func recovery_attempt(t *testing.T, username string, code string, forbidden string) (*httptest.ResponseRecorder, []string) {
	t.Helper()
	var compared []string
	saved := recovery_compare
	recovery_compare = func(hash []byte, password []byte) error {
		compared = append(compared, string(hash))
		if forbidden != "" && string(hash) == forbidden {
			t.Fatal("THE POINT: a hash at another cost was compared: bcrypt takes its cost from the hash")
		}
		if bytes.Equal(hash, recovery_dummy()) {
			return errors.New("dummy")
		}
		return bcrypt.CompareHashAndPassword(hash, password)
	}
	defer func() { recovery_compare = saved }()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/recovery", strings.NewReader(`{"username":"`+username+`","code":"`+code+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	web_recovery_login(c)
	return w, compared
}

// TestRecoveryWorkIsTheSameOnEveryPath: exactly recovery_code_count
// comparisons whoever is asked about - an address with no account, an account
// with no codes, one whose first code matches, one holding more rows than codes
// are made - and never one with a hash at another cost. An address with no
// account goes through the same gates as one with an account.
func TestRecoveryWorkIsTheSameOnEveryPath(t *testing.T) {
	guessing_env(t, "u-codes", "codes@example.com")
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-none', 'none@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values ('e-none', '', 'fp-none', 'u-none', 'person', 'None')")
	t.Cleanup(func() {
		account_shared.reset("u-none")
		account_shared.reset("nobody@example.com")
		account_login.reset(account_key("u-none", "192.0.2.1"))
		account_login.reset(account_key("nobody@example.com", "192.0.2.1"))
	})
	hash, err := bcrypt.GenerateFromPassword([]byte("abcdabcdabcd"), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < recovery_code_count+2; i++ {
		users.exec("insert into recovery (user, hash, created) values ('u-codes', ?, 1)", string(hash))
	}

	for _, c := range []struct {
		name     string
		username string
		code     string
		want     int
	}{
		{"an address with no account", "nobody@example.com", "abcd-abcd-abcd", http.StatusUnauthorized},
		{"an account with no codes", "none@example.com", "abcd-abcd-abcd", http.StatusUnauthorized},
		{"more rows than codes are made, a wrong code", "codes@example.com", "wxyz-wxyz-wxyz", http.StatusUnauthorized},
		{"more rows than codes are made, a match in the first", "codes@example.com", "abcd-abcd-abcd", http.StatusOK},
	} {
		w, compared := recovery_attempt(t, c.username, c.code, "")
		if w.Code != c.want {
			t.Errorf("%s: %d %s, want %d", c.name, w.Code, w.Body.String(), c.want)
		}
		if len(compared) != recovery_code_count {
			t.Errorf("THE POINT: %s spent %d comparisons, want %d", c.name, len(compared), recovery_code_count)
		}
	}
	if account_shared.entries["nobody@example.com"] == nil {
		t.Error("THE POINT: an address with no account skipped the gates an account goes through")
	}

	// A hash at the maximum cost is a day of a processor; it is skipped.
	users.exec("delete from recovery where user='u-codes'")
	cheap, _ := bcrypt.GenerateFromPassword([]byte("abcdabcdabcd"), bcrypt.MinCost)
	costly := strings.Replace(string(cheap), "$04$", "$31$", 1)
	if cost, err := bcrypt.Cost([]byte(costly)); err != nil || cost != 31 {
		t.Fatalf("CONTROL: the planted hash reads cost %d (%v)", cost, err)
	}
	users.exec("insert into recovery (user, hash, created) values ('u-codes', ?, 1)", costly)
	w, compared := recovery_attempt(t, "codes@example.com", "abcd-abcd-abcd", costly)
	if w.Code != http.StatusUnauthorized || len(compared) != recovery_code_count {
		t.Errorf("a planted hash: %d with %d comparisons, want 401 with %d", w.Code, len(compared), recovery_code_count)
	}
}

// TestRecoveryCountsAndOpensATrippedAccount: a wrong recovery code counts
// against the account, and past the run of wrong guesses the right one is
// still taken: it is too long to guess, and it is what lets the owner of a
// tripped account in.
func TestRecoveryCountsAndOpensATrippedAccount(t *testing.T) {
	guessing_env(t, "u-break", "break@example.com")
	hash, _ := bcrypt.GenerateFromPassword([]byte("abcdabcdabcd"), bcrypt.DefaultCost)
	db_open("db/users.db").exec("insert into recovery (user, hash, created) values ('u-break', ?, 1)", string(hash))
	if w, _ := recovery_attempt(t, "break@example.com", "wxyz-wxyz-wxyz", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("CONTROL: a wrong code: %d", w.Code)
	}
	if row, _ := db_open("db/sessions.db").row("select count from failures where user='u-break'"); row_int(row, "count") != 1 {
		t.Errorf("THE POINT: a wrong recovery code was not counted: %v", row)
	}
	for i := 1; i < account_failures_maximum; i++ {
		account_failures_add("u-break")
	}
	if !account_failures_tripped("u-break") {
		t.Fatal("CONTROL: the run did not trip the account")
	}
	if w, _ := recovery_attempt(t, "break@example.com", "abcd-abcd-abcd", ""); w.Code != http.StatusOK {
		t.Errorf("THE POINT: the right code was refused after the run of wrong ones: %d %s", w.Code, w.Body.String())
	}
	if account_failures_tripped("u-break") {
		t.Error("THE POINT: the account stayed tripped after its owner signed in with a recovery code, so the step-up goes on refusing the authenticator")
	}
}

// TestRecoveryNotCountedWithoutCodes: a wrong recovery code is a guess at a
// factor only where the account holds codes; against one with none it counts
// nothing, as a stranger could otherwise keep its authenticator refused by
// sending codes it can never hold.
func TestRecoveryNotCountedWithoutCodes(t *testing.T) {
	guessing_env(t, "u-none", "none@example.com")
	if w, _ := recovery_attempt(t, "none@example.com", "wxyz-wxyz-wxyz", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("CONTROL: a code for an account holding none: %d", w.Code)
	}
	if row, _ := db_open("db/sessions.db").row("select count from failures where user='u-none'"); row != nil {
		t.Errorf("THE POINT: a recovery code was counted against an account holding none: %v", row)
	}
}

// TestStepupAuthenticatorCountsAndStops: a step-up guess at the authenticator
// counts against the same run, and past it the step-up takes no
// authenticator code, the right one included.
func TestStepupAuthenticatorCountsAndStops(t *testing.T) {
	user := guessing_env(t, "u-step", "step@example.com")
	thread := create_test_thread(user, create_internal_app("settings"))
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	result, err := api_user_totp_verify(thread, verify, sl.Tuple{sl.String("000000")}, nil)
	if err != nil || result != sl.None {
		t.Fatalf("CONTROL: a wrong step-up code: %v %v", result, err)
	}
	if row, _ := db_open("db/sessions.db").row("select count from failures where user='u-step'"); row_int(row, "count") != 1 {
		t.Errorf("THE POINT: a wrong step-up code was not counted: %v", row)
	}
	for i := 1; i < account_failures_maximum; i++ {
		account_failures_add("u-step")
	}
	result, err = api_user_totp_verify(thread, verify, sl.Tuple{sl.String(guessing_right(t))}, nil)
	if err != nil || result != sl.None {
		t.Errorf("THE POINT: the step-up took the right code after the run of wrong ones: %v %v", result, err)
	}
}

// guessing_begin asks /_/auth/begin which factors an address signs in with.
func guessing_begin(t *testing.T, address string) (methods []string, allowed []string) {
	t.Helper()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/begin", strings.NewReader(`{"email":"`+address+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	web_login_begin(c)
	var answer struct {
		Methods []string `json:"methods"`
		Allowed []string `json:"allowed"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil || w.Code != http.StatusOK {
		t.Fatalf("begin: %d %s", w.Code, w.Body.String())
	}
	return answer.Methods, answer.Allowed
}

// TestTrippedSigninAsksForTheEmailedCode: past the run of wrong authenticator
// codes, an account whose only factor is the authenticator is asked for the
// emailed code first, so the right code still opens the account once the
// emailed one has begun the sign-in. So is one that turned email off, which
// nothing else could open; one with a passkey to open it is not.
func TestTrippedSigninAsksForTheEmailedCode(t *testing.T) {
	guessing_env(t, "u-ask", "ask@example.com")
	methods, allowed := guessing_begin(t, "ask@example.com")
	if strings.Join(methods, ",") != "totp" || strings.Join(allowed, ",") != "totp" {
		t.Fatalf("CONTROL: before the run: methods %v allowed %v", methods, allowed)
	}
	for i := 0; i < account_failures_maximum; i++ {
		account_failures_add("u-ask")
	}
	methods, allowed = guessing_begin(t, "ask@example.com")
	if strings.Join(methods, ",") != "email,totp" {
		t.Errorf("THE POINT: a tripped account is not asked for the emailed code: methods %v", methods)
	}
	if len(allowed) == 0 || allowed[0] != "email" {
		t.Errorf("THE POINT: the emailed code is not offered first: allowed %v", allowed)
	}

	db_open("db/users.db").exec("update users set disabled='email' where uid='u-ask'")
	methods, allowed = guessing_begin(t, "ask@example.com")
	if strings.Join(methods, ",") != "email,totp" || len(allowed) == 0 || allowed[0] != "email" {
		t.Errorf("THE POINT: an account that turned email off, with nothing else to open it, is not asked for the emailed code: methods %v allowed %v", methods, allowed)
	}
	// Nothing required: the code opens, and the authenticator completes.
	db_open("db/users.db").exec("update users set methods='' where uid='u-ask'")
	if methods, _ = guessing_begin(t, "ask@example.com"); strings.Join(methods, ",") != "email,totp" {
		t.Errorf("THE POINT: an account requiring nothing that turned email off is not asked for the code then the authenticator: methods %v", methods)
	}

	db_open("db/users.db").exec("update users set methods='totp' where uid='u-ask'")
	guessing_passkey("u-ask")
	if methods, _ = guessing_begin(t, "ask@example.com"); strings.Join(methods, ",") != "totp" {
		t.Errorf("an account that turned email off with a passkey to open it was asked for the code: methods %v", methods)
	}
}

// guessing_passkey gives an account a passkey, an unguessable factor that
// opens a sign-in.
func guessing_passkey(uid string) {
	db_open("db/users.db").exec("insert into credentials (id, user, public_key, created) values (?, ?, x'00', 1)", []byte("credential-"+uid), uid)
}

// guessing_verify posts an emailed code to /_/auth/verify for the address,
// carrying the cookies given, and answers the response.
func guessing_verify(t *testing.T, address string, cookies ...*http.Cookie) *httptest.ResponseRecorder {
	t.Helper()
	code := random_alphanumeric(10)
	db_open("db/sessions.db").exec("insert into codes (code, username, expires) values (?, ?, ?)", code, address, now()+3600)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/_/auth/verify", strings.NewReader(`{"code":"`+code+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	for _, cookie := range cookies {
		c.Request.AddCookie(cookie)
	}
	web_login_verify(c)
	return w
}

// guessing_partial is the login_partial cookie a response set, or nil.
func guessing_partial(w *httptest.ResponseRecorder) *http.Cookie {
	for _, cookie := range w.Result().Cookies() {
		if cookie.Name == "login_partial" && cookie.Value != "" {
			return cookie
		}
	}
	return nil
}

// TestTrippedOpenerWhereEmailIsOff: an account whose factors are the
// authenticator and recovery codes, its owner having turned email codes off,
// had no way in past the run of wrong guesses - the authenticator and every
// recovery code refused, the emailed code refused as turned off - so a stranger's
// ten wrong codes a day kept its owner out. The emailed code now opens the
// sign-in, and only opens it: the authenticator or a recovery code completes
// it, whether the authenticator is required or nothing is.
func TestTrippedOpenerWhereEmailIsOff(t *testing.T) {
	guessing_env(t, "u-off", "off@example.com")
	users := db_open("db/users.db")
	users.exec("update users set disabled='email' where uid='u-off'")
	hash, _ := bcrypt.GenerateFromPassword([]byte("abcdabcdabcd"), bcrypt.DefaultCost)
	users.exec("insert into recovery (user, hash, created) values ('u-off', ?, 1)", string(hash))
	trip := func() {
		for i := 0; i < account_failures_maximum; i++ {
			account_failures_add("u-off")
		}
	}

	// Not tripped, the turned-off code opens nothing.
	if w := guessing_verify(t, "off@example.com"); w.Code != http.StatusUnauthorized {
		t.Errorf("CONTROL: an emailed code the user turned off, the account not tripped: %d %s", w.Code, w.Body.String())
	}

	// Each pass a later step's code, as a step's code is taken once.
	for step, methods := range []string{"totp", ""} {
		users.exec("update users set methods=? where uid='u-off'", methods)
		trip()
		if w := guessing_totp("off@example.com", guessing_right(t)); w.Code != http.StatusForbidden {
			t.Fatalf("CONTROL: requiring %q, the authenticator alone after the run: %d %s", methods, w.Code, w.Body.String())
		}
		w := guessing_verify(t, "off@example.com")
		var answer struct {
			Remaining []string `json:"remaining"`
		}
		json.Unmarshal(w.Body.Bytes(), &answer)
		if w.Code != http.StatusOK || strings.Join(answer.Remaining, ",") != "totp" {
			t.Errorf("THE POINT: requiring %q, the emailed code did not open the sign-in for the authenticator to complete: %d %s", methods, w.Code, w.Body.String())
			continue
		}
		partial := guessing_partial(w)
		if partial == nil {
			t.Fatalf("requiring %q, the opened sign-in set no partial", methods)
		}
		if w := guessing_totp("off@example.com", guessing_step(t, step), partial); w.Code != http.StatusOK || strings.Contains(w.Body.String(), "mfa") {
			t.Errorf("THE POINT: requiring %q, the authenticator did not complete the opened sign-in: %d %s", methods, w.Code, w.Body.String())
		}
	}

	// A recovery code completes an opened sign-in too.
	trip()
	w := guessing_verify(t, "off@example.com")
	partial := guessing_partial(w)
	if partial == nil {
		t.Fatalf("CONTROL: the emailed code opened nothing: %d %s", w.Code, w.Body.String())
	}
	trip()
	recovery := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recovery)
	c.Request = httptest.NewRequest("POST", "/_/auth/recovery", strings.NewReader(`{"username":"off@example.com","code":"abcd-abcd-abcd"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Request.AddCookie(partial)
	web_recovery_login(c)
	if recovery.Code != http.StatusOK {
		t.Errorf("THE POINT: a recovery code did not complete a sign-in the emailed code opened: %d %s", recovery.Code, recovery.Body.String())
	}

	// With a passkey to open it the user's choice stands.
	guessing_passkey("u-off")
	trip()
	if w := guessing_verify(t, "off@example.com"); w.Code != http.StatusUnauthorized {
		t.Errorf("an emailed code the user turned off was taken where a passkey opens the account: %d %s", w.Code, w.Body.String())
	}
}

// TestTrippedWithNothingElseStaysTripped: where the operator has switched
// email codes off and the account has no passkey, provider or recovery code,
// the run still holds: the gates' spacing alone would leave the authenticator
// to be guessed. The refusal asks for no emailed code nothing would send, and a
// recovery code the owner makes still lets them in.
func TestTrippedWithNothingElseStaysTripped(t *testing.T) {
	guessing_env(t, "u-noemail", "noemail@example.com")
	setting_set("auth_email", "disabled")
	t.Cleanup(func() { setting_set("auth_email", "allowed") })
	for i := 0; i < account_failures_maximum; i++ {
		account_failures_add("u-noemail")
	}
	w := guessing_totp("noemail@example.com", guessing_right(t))
	if w.Code != http.StatusForbidden {
		t.Errorf("THE POINT: an account with nothing else to open it took the authenticator alone past the run: %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "email_code_required") || !strings.Contains(w.Body.String(), "too_many_logins") {
		t.Errorf("THE POINT: the refusal asked for an emailed code nothing would send: %s", w.Body.String())
	}
	thread := create_test_thread(user_by_uid("u-noemail"), create_internal_app("settings"))
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	if result, err := api_user_totp_verify(thread, verify, sl.Tuple{sl.String(guessing_step(t, 1))}, nil); err != nil || result != sl.None {
		t.Errorf("THE POINT: the step-up took the authenticator alone past the run: %v %v", result, err)
	}
	hash, _ := bcrypt.GenerateFromPassword([]byte("abcdabcdabcd"), bcrypt.DefaultCost)
	db_open("db/users.db").exec("insert into recovery (user, hash, created) values ('u-noemail', ?, 1)", string(hash))
	if w, _ := recovery_attempt(t, "noemail@example.com", "abcd-abcd-abcd", ""); w.Code != http.StatusOK {
		t.Errorf("THE POINT: a recovery code was refused for a tripped account: %d %s", w.Code, w.Body.String())
	}
}

// TestTrippedStepupOpenerWhereEmailIsOff: the step-up of an account that
// turned email codes off, with nothing else to open it, takes the emailed code
// past the run, and only as the opener: the authenticator completes it,
// whether required or not.
func TestTrippedStepupOpenerWhereEmailIsOff(t *testing.T) {
	guessing_env(t, "u-stepoff", "stepoff@example.com")
	users := db_open("db/users.db")
	users.exec("update users set disabled='email' where uid='u-stepoff'")
	sessions := db_open("db/sessions.db")
	code := sl.NewBuiltin("mochi.user.code.verify", api_user_code_verify)
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	for step, methods := range []string{"totp", ""} {
		users.exec("update users set methods=? where uid='u-stepoff'", methods)
		thread := create_test_thread(user_by_uid("u-stepoff"), create_internal_app("settings"))
		session := "s-stepoff-" + methods
		thread.SetLocal("session", session)
		for i := 0; i < account_failures_maximum; i++ {
			account_failures_add("u-stepoff")
		}
		sessions.exec("insert into codes (code, username, expires) values (?, 'stepoff@example.com', ?)", "STEPCODE"+methods, now()+3600)
		result, err := api_user_code_verify(thread, code, sl.Tuple{sl.String("STEPCODE" + methods)}, nil)
		answer, _ := result.(*sl.Dict)
		if err != nil || answer == nil {
			t.Errorf("THE POINT: requiring %q, the emailed code was refused as the step-up's opener: %v %v", methods, result, err)
			continue
		}
		if remaining, _, _ := answer.Get(sl.String("remaining")); remaining == nil || remaining.String() != `("totp",)` {
			t.Errorf("THE POINT: requiring %q, the emailed code did not leave the authenticator to complete the step-up: %v", methods, answer)
		}
		// The run forgotten between the two steps, the code still completes
		// nothing.
		sessions.exec("delete from failures where user='u-stepoff'")
		if remaining := reauthentication_remaining(user_by_uid("u-stepoff"), "email"); strings.Join(remaining, ",") != "totp" {
			t.Errorf("THE POINT: requiring %q, the opener alone completed the step-up once the run was forgotten: remaining %v", methods, remaining)
		}
		for i := 0; i < account_failures_maximum; i++ {
			account_failures_add("u-stepoff")
		}
		result, err = api_user_totp_verify(thread, verify, sl.Tuple{sl.String(guessing_step(t, step))}, nil)
		answer, _ = result.(*sl.Dict)
		if token, _, _ := answer.Get(sl.String("token")); err != nil || answer == nil || token == nil {
			t.Errorf("THE POINT: requiring %q, the authenticator did not complete the opened step-up: %v %v", methods, result, err)
		}
	}
}

// TestTrippedStepupAsksForTheEmailedCode: the step-up asks for the emailed
// code as the sign-in does, says so through mochi.user.methods.required, and
// takes the right authenticator code once the emailed one has begun this
// session's step-up. A step-up already complete is another's, and opens
// nothing.
func TestTrippedStepupAsksForTheEmailedCode(t *testing.T) {
	user := guessing_env(t, "u-stepask", "stepask@example.com")
	thread := create_test_thread(user, create_internal_app("settings"))
	thread.SetLocal("session", "s-stepask")
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	required := sl.NewBuiltin("mochi.user.methods.required", api_user_methods_required)
	named := func() string {
		t.Helper()
		value, err := api_user_methods_required(thread, required, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		list, ok := value.(sl.Indexable)
		if !ok {
			t.Fatalf("mochi.user.methods.required answered %v", value)
		}
		var out []string
		for i := 0; i < list.Len(); i++ {
			out = append(out, list.Index(i).(sl.String).GoString())
		}
		return strings.Join(out, ",")
	}
	if got := named(); got != "totp" {
		t.Fatalf("CONTROL: before the run the step-up asks for %q", got)
	}
	for i := 0; i < account_failures_maximum; i++ {
		account_failures_add("u-stepask")
	}
	if got := named(); got != "email,totp" {
		t.Errorf("THE POINT: a tripped account's step-up does not ask for the emailed code: %q", got)
	}

	// The emailed code begins this session's step-up; the authenticator then
	// completes it.
	if token, remaining := reauthentication_advance(user, "s-stepask", "email"); token != "" || strings.Join(remaining, ",") != "totp" {
		t.Fatalf("CONTROL: after the emailed code: token %q remaining %v", token, remaining)
	}
	result, err := api_user_totp_verify(thread, verify, sl.Tuple{sl.String(guessing_right(t))}, nil)
	answer, _ := result.(*sl.Dict)
	if err != nil || answer == nil {
		t.Fatalf("THE POINT: the right code after the emailed one was refused: %v %v", result, err)
	}
	if token, _, _ := answer.Get(sl.String("token")); token == nil {
		t.Errorf("the step-up did not complete: %v", answer)
	}

	// The completed proof belongs to that step-up: a later one starts again,
	// and the authenticator alone does not open it. The next step's code, so
	// the refusal is the run's and not the spent code's.
	if reauthentication_proven(user, "s-stepask") {
		t.Error("THE POINT: a completed proof counted as the emailed code begun again")
	}
	later, err := totp.GenerateCode(guessing_secret, time.Unix(now()+totp_period, 0))
	if err != nil {
		t.Fatal(err)
	}
	if result, _ = api_user_totp_verify(thread, verify, sl.Tuple{sl.String(later)}, nil); result != sl.None {
		t.Errorf("THE POINT: the authenticator alone opened a new step-up after the run: %v", result)
	}

	// Another session's emailed code is not this session's.
	reauthentication_advance(user, "s-other", "email")
	if reauthentication_proven(user, "s-stepask") {
		t.Error("THE POINT: another session's emailed code counted for this one")
	}
}

// TestFurtherFactorCodeReason: a sign-in an authenticator or a provider
// advanced, with the emailed code still to come, says why no code was sent
// when none was, so the page is not left waiting for one.
func TestFurtherFactorCodeReason(t *testing.T) {
	guessing_env(t, "u-further", "further@example.com")
	db_open("db/users.db").exec("update users set methods='email,totp' where uid='u-further'")
	t.Cleanup(func() { rate_limit_code.reset("further@example.com") })
	rate_limit_code.reset("further@example.com")

	// Control: the code is sent (a reserved address is suppressed, not
	// refused), and the answer carries no reason.
	w := guessing_totp("further@example.com", guessing_right(t))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"mfa":true`) || strings.Contains(w.Body.String(), `"code"`) {
		t.Fatalf("CONTROL: the authenticator before the emailed code: %d %s", w.Code, w.Body.String())
	}

	// The address has had its codes: the answer says so.
	for rate_limit_code.allow("further@example.com") {
	}
	w = guessing_totp("further@example.com", guessing_step(t, 1))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"code":"too_many_codes"`) {
		t.Errorf("THE POINT: the authenticator's answer hides the unsent code: %d %s", w.Code, w.Body.String())
	}

	// A provider's sign-in carries it on the redirect to the codes page,
	// beside the destination.
	user := user_by_username("further@example.com")
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("GET", "/_/auth/oauth/github/callback", nil)
	oauth_login_complete(c, user, "/feeds/")
	c.Writer.WriteHeaderNow()
	if location := recorder.Header().Get("Location"); location != "/login/codes?code=too_many_codes&redirect=%2Ffeeds%2F" {
		t.Errorf("THE POINT: the provider's redirect hides the unsent code: %q", location)
	}
}

// TestSecondFactorGuessesLockTheAuthenticator: wrong authenticator codes made
// after another factor proved the sign-in count in a run that factor does not
// clear; at account_failures_maximum the authenticator is refused, even with
// the right code, for a lock that doubles with each trip, and the owner is
// mailed. A right code ends the run.
func TestSecondFactorGuessesLockTheAuthenticator(t *testing.T) {
	user := guessing_env(t, "u-lock", "lock@example.com")
	db_open("db/users.db").exec("update users set methods='email,totp' where uid='u-lock'")
	sessions := db_open("db/sessions.db")
	partial := func() string {
		id := random_alphanumeric(32)
		partial_create(sessions, id, "u-lock", "email", "totp", now()+300)
		return id
	}
	mfa := func(id string, code string) *httptest.ResponseRecorder {
		return network_login_post(web_auth_mfa, "/_/auth/mfa", map[string]any{"partial": id, "totp_code": code})
	}
	locked := func() (int64, int64) {
		row, _ := sessions.row("select trips, expires from lockouts where user='u-lock'")
		return row_int(row, "trips"), row_int(row, "expires")
	}

	// A right code ends the run: wrong codes either side of it do not trip.
	id := partial()
	for i := 0; i < account_failures_maximum-1; i++ {
		if w := mfa(id, "000000"); w.Code != http.StatusUnauthorized {
			t.Fatalf("wrong code %d: %d %s", i, w.Code, w.Body.String())
		}
	}
	if w := mfa(id, guessing_right(t)); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the right code inside the allowance: %d %s", w.Code, w.Body.String())
	}
	id = partial()
	if w := mfa(id, "000000"); w.Code != http.StatusUnauthorized {
		t.Fatalf("wrong code after the right one: %d %s", w.Code, w.Body.String())
	}
	if trips, _ := locked(); trips != 0 {
		t.Fatalf("CONTROL: a right code did not end the run: %d trips", trips)
	}

	// The first factor's success, which clears the failures count, leaves
	// this run as it is.
	for i := 0; i < account_failures_maximum-2; i++ {
		mfa(id, "000000")
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/", nil)
	partial_continue(c, user, "email")
	if w := mfa(id, "000000"); w.Code != http.StatusUnauthorized {
		t.Fatalf("the run's last wrong code: %d %s", w.Code, w.Body.String())
	}
	trips, expires := locked()
	if trips != 1 || expires < now()+account_lockout_base-5 || expires > now()+account_lockout_base {
		t.Fatalf("THE POINT: the run of wrong codes after the emailed one did not lock the authenticator for an hour: trips %d, ends in %ds", trips, expires-now())
	}
	if w := mfa(partial(), guessing_step(t, 1)); w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), "authenticator_locked") {
		t.Errorf("THE POINT: the right code was taken during the lock: %d %s", w.Code, w.Body.String())
	}
	if w := guessing_totp("lock@example.com", guessing_step(t, 1)); w.Code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: the authenticator signed in during the lock: %d %s", w.Code, w.Body.String())
	}
	deadline := time.Now().Add(5 * time.Second)
	for !email_already_delivered(user, "lock@example.com", fmt.Sprintf("lockout:%d", expires)) {
		if time.Now().After(deadline) {
			t.Fatal("THE POINT: the owner was not mailed when the authenticator locked")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The next run, once the lock has ended, locks it for twice as long.
	sessions.exec("update lockouts set expires=? where user='u-lock'", now()-1)
	id = partial()
	for i := 0; i < account_failures_maximum; i++ {
		mfa(id, "000000")
	}
	if trips, expires = locked(); trips != 2 || expires < now()+2*account_lockout_base-5 {
		t.Errorf("THE POINT: the second lock did not double: trips %d, ends in %ds", trips, expires-now())
	}
	if account_lockout_length(40) != account_lockout_maximum {
		t.Errorf("a long run of trips is not held to the maximum: %d", account_lockout_length(40))
	}
}

// opener_thread is a Starlark thread for an internal app acting as uid, the
// context the user's own factor builtins read.
func opener_thread(uid, username, role string) *sl.Thread {
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: uid, Username: username, Role: role})
	thread.SetLocal("app", &App{id: "test-app", internal: &AppVersion{}})
	return thread
}

// opener_enrolling gives u-open an authenticator enrolment waiting on its
// first code, and answers that code.
func opener_enrolling(t *testing.T) string {
	t.Helper()
	db_open("db/users.db").exec("delete from totp where user='u-open'")
	key, err := totp.Generate(totp.GenerateOpts{Issuer: "Mochi", AccountName: "open@example.com"})
	if err != nil {
		t.Fatalf("generating a secret: %v", err)
	}
	db_open("db/users.db").exec("insert into totp (user, secret, verified, pending, created) values ('u-open', ?, 0, ?, 1)", key.Secret(), key.Secret())
	code, err := totp.GenerateCode(key.Secret(), time.Now())
	if err != nil {
		t.Fatalf("generating a code: %v", err)
	}
	return code
}

// TestEnrolmentIssuesCodesWithNothingElseToOpen: an authenticator enrolled
// where nothing unguessable would open the account once wrong codes trip it
// (email codes off server-wide, no passkey, provider or recovery codes) comes
// with recovery codes, made in the same step and answered with it.
func TestEnrolmentIssuesCodesWithNothingElseToOpen(t *testing.T) {
	guessing_env(t, "u-open", "open@example.com")
	db_open("db/users.db").exec("delete from totp where user='u-open'")
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	thread := opener_thread("u-open", "open@example.com", "")

	result, err := api_user_totp_verify(thread, verify, sl.Tuple{sl.String(opener_enrolling(t))}, nil)
	if err != nil || result != sl.True {
		t.Fatalf("CONTROL: with email codes on, an enrolment answers True: %v %v", result, err)
	}
	if recovery_held("u-open") {
		t.Fatal("CONTROL: recovery codes were made for an account the emailed code opens")
	}

	setting_set("auth_email", "disabled")
	t.Cleanup(func() { setting_set("auth_email", "allowed") })
	account_stepup.reset("u-open")
	result, err = api_user_totp_verify(thread, verify, sl.Tuple{sl.String(opener_enrolling(t))}, nil)
	if err != nil {
		t.Fatalf("the enrolment was refused: %v", err)
	}
	answer, ok := result.(*sl.Dict)
	if !ok {
		t.Fatalf("THE POINT: an enrolment leaving nothing else to open the account answered %v, not the codes", result)
	}
	codes, _, _ := answer.Get(sl.String("codes"))
	list, ok := codes.(sl.Indexable)
	if !ok || list.Len() != recovery_code_count {
		t.Fatalf("THE POINT: the answer carries no full set of codes: %v", answer)
	}
	row, _ := db_open("db/users.db").row("select count(*) as count from recovery where user='u-open'")
	if row_int(row, "count") != int64(recovery_code_count) {
		t.Errorf("the codes answered were not kept: %v", row)
	}
	if verified, _ := db_open("db/users.db").row("select verified from totp where user='u-open'"); row_int(verified, "verified") != 1 {
		t.Error("the authenticator was not enabled with its codes")
	}
}

// TestEnrolmentRefusedWhenNoCodesCanBeMade: with recovery codes off as well,
// nothing can be made to open the account, so the enrolment is refused and the
// authenticator stays off.
func TestEnrolmentRefusedWhenNoCodesCanBeMade(t *testing.T) {
	guessing_env(t, "u-open", "open@example.com")
	setting_set("auth_email", "disabled")
	setting_set("auth_recovery", "disabled")
	t.Cleanup(func() { setting_set("auth_email", "allowed"); setting_set("auth_recovery", "allowed") })
	verify := sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify)
	thread := opener_thread("u-open", "open@example.com", "")

	_, err := api_user_totp_verify(thread, verify, sl.Tuple{sl.String(opener_enrolling(t))}, nil)
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Key != "errors.method_opener" {
		t.Errorf("THE POINT: an enrolment nothing could open was not refused: %v", err)
	}
	if verified, _ := db_open("db/users.db").row("select verified from totp where user='u-open'"); row_int(verified, "verified") != 0 {
		t.Error("THE POINT: the refused enrolment enabled the authenticator")
	}
}

// TestLastOpenerCannotBeRemoved: while the authenticator signs the account in,
// the last thing that would open it once wrong codes trip it cannot be taken
// away, whether a passkey or the recovery codes; an account already without one
// is not held by a change that leaves it so.
func TestLastOpenerCannotBeRemoved(t *testing.T) {
	user := guessing_env(t, "u-open", "open@example.com")
	user.Methods = ""
	users := db_open("db/users.db")
	users.exec("update users set methods='' where uid='u-open'")
	users.exec("insert into credentials (id, user, public_key, created) values (?, 'u-open', ?, 1)", []byte("key-open"), []byte("public"))

	if blocked := user_factor_removal_blocked(user, "passkey"); blocked != "" {
		t.Fatalf("CONTROL: with email codes on, the last passkey can go: %q", blocked)
	}
	setting_set("auth_email", "disabled")
	t.Cleanup(func() { setting_set("auth_email", "allowed") })
	if blocked := user_factor_removal_blocked(user, "passkey"); blocked != "opener" {
		t.Errorf("THE POINT: the last passkey went with only the authenticator left to open the account: %q", blocked)
	}
	if refusal := user_factor_removal_refusal(user, "passkey"); refusal == nil || refusal.Key != "errors.method_opener" {
		t.Errorf("the refusal is not the one the page shows: %v", refusal)
	}
	if blocked := user_factor_removal_blocked(user, "totp"); blocked != "" {
		t.Errorf("removing the authenticator itself was refused: %q", blocked)
	}

	users.exec("insert into recovery (user, hash, created) values ('u-open', 'hash', 1)")
	if blocked := user_factor_removal_blocked(user, "passkey"); blocked != "" {
		t.Errorf("CONTROL: with recovery codes held, the last passkey can go: %q", blocked)
	}
	users.exec("delete from credentials where user='u-open'")
	if refused := user_method_refusal(user, "recovery", "disabled"); refused != "opener" {
		t.Errorf("THE POINT: recovery codes were turned off with nothing else to open the account: %q", refused)
	}

	users.exec("delete from recovery where user='u-open'")
	if refused := user_method_refusal(user, "passkey", "disabled"); refused != "" {
		t.Errorf("an account already without an opener was held by a change that leaves it so: %q", refused)
	}
}

// TestAdministratorClearsTheLock: an administrator forgets a user's run of
// wrong guesses and lifts the authenticator's lock; no one else may.
func TestAdministratorClearsTheLock(t *testing.T) {
	guessing_env(t, "u-open", "open@example.com")
	db_open("db/users.db").exec("insert into users (uid, username, role) values ('u-admin', 'admin@example.com', 'administrator')")
	for range account_failures_maximum {
		account_failures_add("u-open")
	}
	db_open("db/sessions.db").exec("insert into lockouts (user, count, trips, expires, updated) values ('u-open', 10, 1, ?, ?)", now()+3600, now())
	clear := sl.NewBuiltin("mochi.user.failures.clear", api_user_failures_clear)

	if _, err := api_user_failures_clear(opener_thread("u-open", "open@example.com", ""), clear, sl.Tuple{sl.String("u-open")}, nil); err == nil {
		t.Error("CONTROL: a user who is not an administrator cleared a lock")
	}
	if !account_failures_tripped("u-open") {
		t.Fatal("CONTROL: the account is not tripped before the clear")
	}
	result, err := api_user_failures_clear(opener_thread("u-admin", "admin@example.com", "administrator"), clear, sl.Tuple{sl.String("u-open")}, nil)
	if err != nil || result != sl.True {
		t.Fatalf("the clear failed: %v %v", result, err)
	}
	if account_failures_tripped("u-open") {
		t.Error("THE POINT: the account is still tripped after an administrator cleared it")
	}
	if held, _ := db_open("db/sessions.db").exists("select 1 from lockouts where user='u-open'"); held {
		t.Error("THE POINT: the authenticator's lock outlived the clear")
	}
	if result, _ := api_user_failures_clear(opener_thread("u-admin", "admin@example.com", "administrator"), clear, sl.Tuple{sl.String("u-nobody")}, nil); result != sl.False {
		t.Errorf("an unknown user answered %v", result)
	}
}
