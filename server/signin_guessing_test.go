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
	body := function_body(t, "ratelimit.go", "func ratelimit_manager(")
	for _, call := range []string{"account_login.cleanup()", "account_shared.cleanup()", "account_stepup.cleanup()", "account_failures_sweep()"} {
		if !strings.Contains(body, call) {
			t.Errorf("THE POINT: ratelimit_manager does not call %s", call)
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

// TestRecoveryStopsAfterTheRunOfWrongCodes: a wrong recovery code counts
// against the account, and past the run of wrong guesses none is taken.
func TestRecoveryStopsAfterTheRunOfWrongCodes(t *testing.T) {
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
	w, compared := recovery_attempt(t, "break@example.com", "abcd-abcd-abcd", "")
	if w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "email_code_required") || len(compared) != 0 {
		t.Errorf("THE POINT: the right code was taken after the run of wrong ones: %d %s", w.Code, w.Body.String())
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
// emailed one has begun the sign-in. An account that turned email off is not
// offered it.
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
	if methods, _ = guessing_begin(t, "ask@example.com"); strings.Join(methods, ",") != "totp" {
		t.Errorf("an account that turned email off was asked for it: methods %v", methods)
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
