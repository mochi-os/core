// Mochi authentication and login
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/pquerna/otp"
	"github.com/pquerna/otp/totp"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/crypto/bcrypt"
)

const recovery_code_count = 10

// recovery_dummy is a real bcrypt hash at the cost the stored ones use, so the
// unknown-user path spends what a known user spends. Generated rather than
// written as a literal, which would pin the cost and drift silently.
var (
	recovery_dummy_once sync.Once
	recovery_dummy_hash []byte
)

func recovery_dummy() []byte {
	recovery_dummy_once.Do(func() {
		recovery_dummy_hash, _ = bcrypt.GenerateFromPassword([]byte("recovery"), bcrypt.DefaultCost)
	})
	return recovery_dummy_hash
}

// recovery_compare is the one comparison web_recovery_login makes per code
// slot. A variable so a test can count what a sign-in attempt spends.
var recovery_compare = bcrypt.CompareHashAndPassword

var (
	jwt_expiry = int64(365 * 86400) // 1 year, matching session cookie lifetime
	// Long enough to outlast the shell's ten-minute token refresh several times
	// over, so an asset URL built from it stays good between refreshes, and
	// short enough that a copied one is worth little.
	jwt_expiry_asset = int64(30 * 60)
)

var api_user_failures = sls.FromStringDict(sl.String("mochi.user.failures"), sl.StringDict{
	"clear": sl.NewBuiltin("mochi.user.failures.clear", api_user_failures_clear),
})

var api_user_recovery = sls.FromStringDict(sl.String("mochi.user.recovery"), sl.StringDict{
	"count":    sl.NewBuiltin("mochi.user.recovery.count", api_user_recovery_count),
	"generate": sl.NewBuiltin("mochi.user.recovery.generate", api_user_recovery_generate),
})

var api_user_totp = sls.FromStringDict(sl.String("mochi.user.totp"), sl.StringDict{
	"disable": sl.NewBuiltin("mochi.user.totp.disable", api_user_totp_disable),
	"enabled": sl.NewBuiltin("mochi.user.totp.enabled", api_user_totp_enabled),
	"setup":   sl.NewBuiltin("mochi.user.totp.setup", api_user_totp_setup),
	"verify":  sl.NewBuiltin("mochi.user.totp.verify", api_user_totp_verify),
})

type mochi_claims struct {
	User string `json:"user"`
	App  string `json:"app,omitempty"`
	// Purpose narrows what the token may be used for. Empty is the ordinary
	// app token, carried in an Authorization header and good for every action
	// the app has. token_purpose_asset is the one that travels in a URL.
	Purpose string `json:"purpose,omitempty"`
	jwt.RegisteredClaims
}

// token_purpose_asset marks a token minted for URL-borne use - an image or
// attachment source, which a browser fetches with no header of ours on it. It
// reads and nothing more, and it lives jwt_expiry_asset rather than a year,
// because a URL is copied, pasted and logged in ways a header is not.
const token_purpose_asset = "asset"

// Exchange a login code for a JWT token and login cookie. A native app sends
// the token of a pending network identity as network, and the verifier it is
// bound to as proof (network_login_carry).
func web_login_verify(c *gin.Context) {
	var body struct {
		Code    string `json:"code"`
		Network string `json:"network"`
		Proof   string `json:"proof"`
		Join    bool   `json:"join"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	if !network_login_carry(c, body.Network, body.Proof, body.Join) {
		return
	}
	if body.Code == "" {
		respond_error(c, http.StatusBadRequest, "missing_code", "errors.missing_code", nil)
		return
	}
	// Before the code is spent: redeeming one signs up a new address, which a
	// server that has switched email codes off must not do with a code it
	// sent before the switch.
	if !auth_method_allowed("email") {
		audit_login_failed("", rate_limit_client_ip(c), "email_disabled")
		respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
		return
	}
	user, reason := user_from_code(body.Code)
	if user == nil {
		audit_login_failed("", rate_limit_client_ip(c), reason)
		switch reason {
		case "signup_disabled":
			respond_error(c, http.StatusForbidden, "signup_disabled", "errors.signup_disabled", nil)
		case "suspended":
			respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
		default:
			respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
		}
		return
	}

	// Refuse if the user has turned email codes off as a login factor.
	// New signups never have email disabled, so this only blocks an
	// existing account that explicitly disabled it - but for the opener of a
	// tripped account, which completes nothing itself (auth_tripped_opener).
	if !user_method_allowed(user, "email") && !auth_tripped_opener(user) {
		audit_login_failed(user.Username, rate_limit_client_ip(c), "email_disabled")
		respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
		return
	}

	// Check for remaining MFA methods, folding this factor into any pending
	// partial (a passkey- or OAuth-first flow) rather than starting over.
	partial, remaining := partial_continue(c, user, "email")
	if len(remaining) > 0 {
		c.JSON(http.StatusOK, gin.H{
			"mfa":       true,
			"partial":   partial,
			"remaining": remaining,
		})
		return
	}

	// No MFA required - create full session
	auth_complete_login(c, user)
}

// auth_method_state returns a login method's configured state: "required",
// "allowed" or "disabled". Only email can be required server-wide, so a stored
// "required" on any other method reads as "allowed".
func auth_method_state(method string) string {
	state := setting_effective("auth_" + method)
	if state == "" {
		// Not a registered method setting; keep the documented contract.
		state = "allowed"
	}
	if method != "email" && state == "required" {
		return "allowed"
	}
	return state
}

// totp_period is the code lifetime in seconds, matching totp.Generate below.
// Also the step size: a code's time step is unix/totp_period.
const totp_period int64 = 30

// auth_method_allowed reports whether a login method is usable at all — i.e.
// its state is not "disabled".
func auth_method_allowed(method string) bool {
	return auth_method_state(method) != "disabled"
}

// auth_remaining_methods returns the factors still required after completing
// the given method: the user's required set plus email when the operator
// requires it server-wide (the only method that can be). Canonical order.
func auth_remaining_methods(user *User, completed string) []string {
	return auth_remaining_after(user, map[string]bool{completed: true})
}

// auth_remaining_after returns the required factors still outstanding once
// every method in completed is done: the user's own required factors plus the
// system email floor, minus completed, in canonical order. A factor no
// verifier would accept is required of no one (user_method_enforced). The
// opener of a tripped account completes nothing (auth_opened): with it alone
// done, the authenticator is still outstanding.
func auth_remaining_after(user *User, completed map[string]bool) []string {
	required := methods_parse(user.Methods)
	if auth_method_state("email") == "required" {
		required["email"] = true
	}

	var remaining []string
	for _, m := range auth_method_list {
		if required[m] && !completed[m] && user_method_enforced(user, m) {
			remaining = append(remaining, m)
		}
	}
	if len(remaining) == 0 && auth_opened(user, completed) {
		remaining = []string{"totp"}
	}
	return remaining
}

// user_method_enforced reports whether a factor in a required set is asked of
// the user: the operator allows it, as the operator's switch wins over the
// user's choice, and its credential can still be verified. Only OAuth's can
// stop being verifiable while it is required - a passkey or authenticator
// cannot be removed then (user_factor_removal_blocked) - as a provider stops
// being offered when the operator removes its client, switches networks off,
// or Bluesky loses its public address. A sign-in or step-up whose only
// required factor drops out asks, as one requiring nothing does, for any one
// usable factor.
func user_method_enforced(user *User, method string) bool {
	if !auth_method_allowed(method) {
		return false
	}
	return method != "oauth" || user_method_available(user, "oauth")
}

// auth_tripped_escalate adds the emailed code to a required set every factor
// of which can be guessed, once the account has had its run of wrong guesses
// (account_failures_tripped): a guessable factor then only completes what an
// unguessable one began, so an account whose only factor is its authenticator
// is asked for the emailed code as well, not shut out until the count is
// forgotten. Where the user has turned email codes off the code is asked for
// only as the opener nothing else can be (auth_tripped_opener), and there a
// set requiring nothing asks for the authenticator after it, as the code opens
// and does not complete (auth_opened). A set that otherwise requires nothing,
// or already holds an unguessable factor, is left as it is.
func auth_tripped_escalate(user *User, required []string) []string {
	opener := false
	if !user_method_allowed(user, "email") {
		if opener = auth_tripped_opener(user); !opener {
			return required
		}
	}
	if len(required) == 0 {
		if !opener {
			return required
		}
		required = []string{"totp"}
	}
	set := map[string]bool{"email": true}
	for _, m := range required {
		if !auth_method_guessable(m) {
			return required
		}
		set[m] = true
	}
	if !opener && !account_failures_tripped(user.UID) {
		return required
	}
	var out []string
	for _, m := range auth_method_list {
		if set[m] {
			out = append(out, m)
		}
	}
	return out
}

// auth_tripped reports whether an account's run of wrong guesses
// (account_failures_tripped) holds it, so that a guessable factor only
// completes what an unguessable one began: the emailed code the user allows,
// or opens with (auth_tripped_opener), a passkey, a provider, or a recovery
// code, which opens a tripped account by itself (web_recovery_login). It holds
// for an account with none of them too: the gates' spacing alone would leave
// its authenticator to be guessed, and a stranger who keeps it out until the
// count is forgotten gains nothing, where one who guesses it gains the account.
func auth_tripped(user *User) bool {
	return user != nil && account_failures_tripped(user.UID)
}

// auth_tripped_refuse answers an authenticator code a tripped account will not
// take on its own (auth_tripped): asking for the emailed code first where the
// account can be sent one, and otherwise saying only that too many codes were
// tried, as asking for a code nothing will send would leave its owner waiting.
func auth_tripped_refuse(c *gin.Context, user *User) {
	if user_method_allowed(user, "email") || auth_tripped_opener(user) {
		respond_error(c, http.StatusForbidden, "email_code_required", "errors.email_code_required", nil)
		return
	}
	respond_error(c, http.StatusForbidden, "too_many_logins", "errors.too_many_logins", nil)
}

// auth_tripped_opener reports whether the emailed code opens a sign-in or a
// step-up for a user who has turned email codes off: the account has had its
// run of wrong guesses, the operator allows the codes, no passkey or provider
// could open it instead, and the authenticator is there to complete it. The
// code only opens: the authenticator, or another factor the user requires,
// still completes (auth_tripped_escalate, auth_opened), so it weakens nothing
// the user chose, where without it nothing they hold lets them in.
func auth_tripped_opener(user *User) bool {
	if user == nil || !user_method_disabled(user, "email") || !auth_method_allowed("email") {
		return false
	}
	if user_method_usable(user, "passkey") || user_method_usable(user, "oauth") || !user_method_usable(user, "totp") {
		return false
	}
	return account_failures_tripped(user.UID)
}

// auth_opened reports whether the factors done are the emailed code alone of
// a user who has turned email codes off: the opener a tripped account is let
// in by (auth_tripped_opener), which completes nothing, so the authenticator
// is still asked for whatever else is required.
func auth_opened(user *User, completed map[string]bool) bool {
	return len(completed) == 1 && completed["email"] && user_method_disabled(user, "email")
}

// auth_remaining_oauth returns the factors still required after an OAuth login.
// OAuth proves control of a linked third-party account, not the account's
// inbox, so it satisfies no required factor.
func auth_remaining_oauth(user *User) []string {
	return auth_remaining_methods(user, "oauth")
}

// auth_code_further emails the code when it is among the factors a sign-in
// still needs, after an authenticator code, a passkey or a provider proved an
// earlier one, and answers code_send's reason when none was sent ("" when one
// was, or none was needed). The callers put it in their answer, so the page is
// not left waiting for a code a refused relay or the address's limit stopped.
func auth_code_further(c *gin.Context, user *User, remaining []string) string {
	if !slices.Contains(remaining, "email") {
		return ""
	}
	return code_send(user.Username, c)
}

// auth_lockout_guard refuses an authenticator code while the run of wrong
// ones made after another factor has the authenticator locked, and answers
// whether the caller may go on.
func auth_lockout_guard(c *gin.Context, user *User) bool {
	if account_lockout_until(user.UID) == 0 {
		return true
	}
	audit_login_failed(user.Username, rate_limit_client_ip(c), "totp_locked")
	respond_error(c, http.StatusTooManyRequests, "authenticator_locked", "errors.too_many_logins", nil)
	return false
}

// auth_lockout_add counts a wrong authenticator code made after another
// factor, and tells the owner by email when it locks the authenticator: the
// guesser holds the other factor already.
func auth_lockout_add(c *gin.Context, user *User) {
	expires := account_lockout_add(user.UID)
	if expires == 0 {
		return
	}
	audit_login_failed(user.Username, rate_limit_client_ip(c), "totp_lockout")
	go guard("authenticator lock notice", nil, func() {
		email_notice(user, user.Username, fmt.Sprintf("lockout:%d", expires), "email.authenticator_locked.subject", "email.authenticator_locked.body",
			map[string]any{"time": time.Unix(expires, 0).UTC().Format("2006-01-02 15:04 UTC")})
	})
}

// auth_further answers a sign-in that still needs further factors: the partial,
// what remains, and why the emailed code was not sent when it was not.
func auth_further(partial string, remaining []string, code string) gin.H {
	answer := gin.H{
		"mfa":       true,
		"partial":   partial,
		"remaining": remaining,
	}
	if code != "" {
		answer["code"] = code
	}
	return answer
}

// auth_establish_session creates a login session, shared by the JSON and
// redirect finish paths.
func auth_establish_session(c *gin.Context, user *User) {
	if user != nil && user.Identity == nil {
		user.Identity = user.identity()
	}
	// The address's sign-in limit is left as it is: it counts failed requests
	// only (rate_limit_login_middleware), and a sign-in to an account of the
	// caller's own must not forgive failures against someone else's.
	login_issue(c, user.UID)
	db_open("db/sessions.db").exec("replace into logins (user, last) values (?, ?)", user.UID, now())
	audit_login(user.Username, rate_limit_client_ip(c))
	// A sign-in with an account on another network that reached no user yet
	// joins the user this login proves (linked.go).
	network_login_apply(c, user)
}

// auth_complete_login creates a full session and returns session info as JSON,
// with whether a pending network identity the login carried joined the user
// (network_login_answer). Used by XHR-based login endpoints (email code,
// passkey, TOTP, MFA).
func auth_complete_login(c *gin.Context, user *User) {
	auth_establish_session(c, user)

	response := gin.H{
		"has_identity": user.Identity != nil && user.Identity.Name != "",
	}

	if user.Identity != nil && user.Identity.Name != "" {
		response["name"] = user.Identity.Name
	}
	network_login_answer(c, response)

	c.JSON(http.StatusOK, response)
}

// redirect_local returns target as a path on this origin, re-encoded, or "" if
// it is not one. The post-login target is client-supplied, so without this it
// is an open redirect. A browser strips tabs and newlines from a URL and reads
// a backslash as a slash, so "/\t/evil.example" and "/\evil.example" both leave
// the origin: any control character or backslash is refused outright, and what
// is left must parse with no scheme or host and a path that starts with
// exactly one slash. The answer is the parsed form, not the caller's string.
func redirect_local(target string) string {
	for i := 0; i < len(target); i++ {
		if target[i] < 0x20 || target[i] == 0x7f || target[i] == '\\' {
			return ""
		}
	}
	parsed, err := url.Parse(target)
	if err != nil || parsed.Scheme != "" || parsed.Host != "" || parsed.User != nil || parsed.Opaque != "" {
		return ""
	}
	if !strings.HasPrefix(parsed.Path, "/") || strings.HasPrefix(parsed.Path, "//") {
		return ""
	}
	local := parsed.RequestURI()
	if parsed.Fragment != "" {
		local += "#" + parsed.EscapedFragment()
	}
	return local
}

// auth_redirect_login creates a full session and redirects the browser - the
// OAuth callback form of auth_complete_login.
func auth_redirect_login(c *gin.Context, user *User, target string) {
	auth_establish_session(c, user)
	target = redirect_local(target)
	if target == "" {
		if user.Identity == nil || user.Identity.Name == "" {
			target = app_login_route("identity")
		} else {
			target = "/"
		}
	}
	c.Redirect(http.StatusFound, network_login_redirect(c, target))
}

// auth_create_app_token creates an app-scoped JWT for a session, named as
// sessions.code stores it (session_hash of its cookie).
func auth_create_app_token(user_uid string, login string, app string) string {
	return auth_create_token(user_uid, login, app, "", jwt_expiry)
}

// auth_create_asset_token creates the short-lived, read-only token a page puts
// in an image or attachment URL, where the app token would otherwise sit for a
// year in anything that keeps a URL.
func auth_create_asset_token(user_uid string, login string, app string) string {
	return auth_create_token(user_uid, login, app, token_purpose_asset, jwt_expiry_asset)
}

func auth_create_token(user_uid string, login string, app string, purpose string, expiry int64) string {
	var s Session
	db := db_open("db/sessions.db")
	if !db.scan(&s, "select * from sessions where code=? and expires>=?", login, now()) {
		return ""
	}

	if s.Secret == "" {
		return ""
	}

	// The session names the one account its secret may sign for. Binding it here
	// makes that a property of the issuer rather than a habit of its callers - the
	// half jwt_verify cannot do alone.
	if s.User != user_uid {
		return ""
	}

	claims := mochi_claims{
		User:    user_uid,
		App:     app,
		Purpose: purpose,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Unix(now()+expiry, 0)),
			IssuedAt:  jwt.NewNumericDate(time.Unix(now(), 0)),
		},
	}
	t := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	// The stored code, readable by whoever holds the token: it names the
	// session to jwt_verify_claims, and as a cookie it signs nothing in, since
	// a cookie is hashed before it is looked up.
	t.Header["kid"] = login
	signed, err := t.SignedString([]byte(s.Secret))
	if err != nil {
		return ""
	}
	return signed
}

// GET /_/auth/methods - Get enabled auth methods for the system
func web_auth_methods(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"email":    auth_method_allowed("email"),
		"passkey":  auth_method_allowed("passkey"),
		"recovery": auth_method_allowed("recovery"),
		"signup":   setting_signup_enabled(),
		"oauth": gin.H{
			"google":    oauth_enabled("google"),
			"github":    oauth_enabled("github"),
			"microsoft": oauth_enabled("microsoft"),
			"facebook":  oauth_enabled("facebook"),
			"x":         oauth_enabled("x"),
			"mastodon":  network_login_offered("mastodon", c),
			"bluesky":   network_login_offered("bluesky", c),
		},
	})
}

// POST /_/auth/totp - Verify TOTP code for a user (initial login, not MFA)
// Used when a user has TOTP as their only or first auth method
func web_auth_totp(c *gin.Context) {
	var input struct {
		Email   string `json:"email"`
		Code    string `json:"code"`
		Network string `json:"network"`
		Proof   string `json:"proof"`
		Join    bool   `json:"join"`
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.Email == "" || input.Code == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	if !network_login_carry(c, input.Network, input.Proof, input.Join) {
		return
	}

	user := user_by_username(input.Email)
	if user == nil {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "user_not_found")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}

	// Refuse if the operator or the user has turned the authenticator off as
	// a login factor.
	if !user_method_allowed(user, "totp") {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "totp_disabled")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}

	// Past its run of wrong guesses the account takes an authenticator code
	// only to complete a sign-in an unguessable factor began (auth_tripped).
	proven := partial_proven(c, user)
	if auth_tripped(user) && !proven {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "totp_tripped")
		auth_tripped_refuse(c, user)
		return
	}
	if !auth_lockout_guard(c, user) {
		return
	}

	// Six-digit codes are guessable and the per-IP limiter alone is defeated
	// by rotating source addresses, so throttle per account (see account_gate).
	if !account_gate_guard(c, user.UID) {
		return
	}
	verified := false
	defer func() { account_gate_settle(c, user.UID, verified) }()

	// Verify TOTP code. After another factor the guess also counts toward the
	// authenticator's lock, which that factor does not clear.
	if !totp_verify(user.UID, input.Code) {
		account_failures_add(user.UID)
		if proven {
			auth_lockout_add(c, user)
		}
		audit_login_failed(input.Email, rate_limit_client_ip(c), "invalid_totp")
		respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
		return
	}
	verified = true
	account_lockout_clear(user.UID)

	// Only once the code was right: a suspension is the account's own
	// business, not something a stranger with six digits may learn.
	if user_suspended(user.UID) {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "suspended")
		respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
		return
	}

	// Check for remaining MFA methods after TOTP, folding this factor into
	// any pending partial rather than starting over.
	partial, remaining := partial_continue(c, user, "totp")
	if len(remaining) > 0 {
		c.JSON(http.StatusOK, auth_further(partial, remaining, auth_code_further(c, user, remaining)))
		return
	}

	// TOTP was the only required method - complete login
	// Load identity for the response
	user.Identity = user.identity()
	auth_complete_login(c, user)
}

// jwt_session returns the session a token was signed under - its `kid`
// header, the session's stored code. Only meaningful for a token jwt_verify
// has already accepted: the header alone is unauthenticated.
func jwt_session(token string) string {
	parsed, _, err := new(jwt.Parser).ParseUnverified(token, &mochi_claims{})
	if err != nil {
		return ""
	}
	kid, _ := parsed.Header["kid"].(string)
	return kid
}

// jwt_verify verifies an ordinary app token and returns its user and app. A
// token minted for a narrower purpose is refused: the asset token travels in
// URLs and is honoured only where a caller reads the purpose and judges it.
func jwt_verify(token_string string) (string, string, error) {
	claims, err := jwt_verify_claims(token_string)
	if err != nil {
		return "", "", err
	}
	if claims.Purpose != "" {
		return "", "", errors.New("token minted for another purpose")
	}
	return claims.User, claims.App, nil
}

// jwt_verify_claims is jwt_verify with the whole claim set and no judgement
// of the purpose, for the callers that decide what each purpose may do
// (web_action, websocket_authenticate, web_session_held).
func jwt_verify_claims(token_string string) (*mochi_claims, error) {
	// First parse the token without verification to read header/kid
	token, _, err := new(jwt.Parser).ParseUnverified(token_string, &mochi_claims{})
	if err != nil {
		return nil, err
	}

	// Require kid header (the session's stored code) to look up per-login secret
	kid, ok := token.Header["kid"].(string)
	if !ok || kid == "" {
		return nil, errors.New("token missing kid header referencing login code")
	}
	var s Session
	db := db_open("db/sessions.db")
	if !db.scan(&s, "select * from sessions where code=? and expires>=?", kid, now()) {
		return nil, errors.New("session not found for kid")
	}
	if s.Secret == "" {
		return nil, errors.New("session has no secret")
	}
	secret := []byte(s.Secret)
	var claims mochi_claims
	tkn, err := jwt.ParseWithClaims(token_string, &claims, func(token *jwt.Token) (interface{}, error) {
		if token.Method != jwt.SigningMethodHS256 {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return secret, nil
	})
	if err != nil {
		return nil, err
	}
	if !tkn.Valid {
		return nil, errors.New("invalid token")
	}

	// A valid signature proves the token was signed with THIS session's secret,
	// not that it names this session's user - without this one per-device secret
	// authenticates as any account named in a token it signed.
	if claims.User != s.User {
		return nil, errors.New("token user does not match the session that signed it")
	}
	return &claims, nil
}

// ============================================================================
// Multi-factor authentication
// ============================================================================

var api_user_methods = sls.FromStringDict(sl.String("mochi.user.methods"), sl.StringDict{
	"get":       sl.NewBuiltin("mochi.user.methods.get", api_user_methods_get),
	"states":    sl.NewBuiltin("mochi.user.methods.states", api_user_methods_states),
	"required":  sl.NewBuiltin("mochi.user.methods.required", api_user_methods_required),
	"set":       sl.NewBuiltin("mochi.user.methods.set", api_user_methods_set),
	"configure": sl.NewBuiltin("mochi.user.methods.configure", api_user_methods_configure),
	"reset":     sl.NewBuiltin("mochi.user.methods.reset", api_user_methods_reset),
})

// auth_method_list is the canonical ordering of login methods for the
// per-user state model: email, the three credential-backed factors, then
// recovery (break-glass — never "required").
var auth_method_list = []string{"email", "passkey", "totp", "oauth", "recovery"}

// auth_factor_list is the subset that can serve as a primary sign-in
// proof; recovery is excluded because it's single-use break-glass.
var auth_factor_list = []string{"email", "passkey", "totp", "oauth"}

// methods_parse splits a comma-separated method list into a set, trimming
// whitespace and dropping empties.
func methods_parse(csv string) map[string]bool {
	out := map[string]bool{}
	for _, m := range strings.Split(csv, ",") {
		if m = strings.TrimSpace(m); m != "" {
			out[m] = true
		}
	}
	return out
}

// methods_join renders a method set back to a comma-separated string in
// canonical (auth_method_list) order, so the stored value is deterministic
// regardless of update order.
func methods_join(set map[string]bool) string {
	var out []string
	for _, m := range auth_method_list {
		if set[m] {
			out = append(out, m)
		}
	}
	return strings.Join(out, ",")
}

// user_method_available reports whether the user holds the credential a
// method needs to be usable: a registered passkey, a verified TOTP secret,
// or a linked OAuth identity this server can still verify. Email and
// recovery need no stored credential.
func user_method_available(user *User, method string) bool {
	db := db_open("db/users.db")
	switch method {
	case "email", "recovery":
		return true
	case "passkey":
		row, _ := db.row("select count(*) as count from credentials where user=?", user.UID)
		return row != nil && row["count"].(int64) > 0
	case "totp":
		row, _ := db.row("select verified from totp where user=?", user.UID)
		return row != nil && row["verified"].(int64) == 1
	case "oauth":
		// An identity whose provider is no longer offered - its client
		// removed, networks switched off, Bluesky without a public address -
		// can neither sign in nor re-verify a step-up, so it does not count.
		rows, _ := db.rows("select provider from oauth where user=?", user.UID)
		for _, row := range rows {
			if oauth_verifiable(row_string(row, "provider"), nil) {
				return true
			}
		}
		return false
	}
	return false
}

// user_method_disabled reports whether the user has explicitly turned a
// method off (it's in their disabled set).
func user_method_disabled(user *User, method string) bool {
	return methods_parse(user.Disabled)[method]
}

// user_method_allowed is the check every verifier makes before it accepts a
// factor: the operator allows the method and the user has not turned it off.
func user_method_allowed(user *User, method string) bool {
	return auth_method_allowed(method) && !user_method_disabled(user, method)
}

// auth_method_guessable reports whether a factor can be found by guessing: an
// authenticator code, or a recovery code. Their wrong guesses are counted
// (account_failures_add), and they never clear the count.
func auth_method_guessable(method string) bool {
	return method == "totp" || method == "recovery"
}

// user_method_state returns the effective state shown in the settings grid.
// Operator policy wins: disabled server-wide reads "disabled", email required
// server-wide reads "required". Otherwise the user's own setting applies, but
// a required factor no verifier would accept (user_method_enforced) reads as
// what it is now, unusable.
func user_method_state(user *User, method string) string {
	switch auth_method_state(method) {
	case "disabled":
		return "disabled"
	case "required":
		return "required"
	}
	if methods_parse(user.Methods)[method] && user_method_enforced(user, method) {
		return "required"
	}
	if user_method_disabled(user, method) || !user_method_available(user, method) {
		return "disabled"
	}
	return "allowed"
}

// user_method_usable reports whether a method can sign the user in right
// now: the operator permits it, the user hasn't disabled it, and the
// credential exists.
func user_method_usable(user *User, method string) bool {
	return auth_method_state(method) != "disabled" && !user_method_disabled(user, method) && user_method_available(user, method)
}

// user_login_factors returns the address-then-prove factors usable for this
// account. OAuth is excluded: its buttons identify the user before an address
// is typed, so they follow the system settings, not per-user state.
func user_login_factors(user *User) []string {
	var out []string
	for _, m := range []string{"email", "passkey", "totp"} {
		if user_method_usable(user, m) {
			out = append(out, m)
		}
	}
	return out
}

// user_login_offered returns the factors the login screen offers. When the
// account requires specific factors only those are offered - anything else
// would imply an alternative that cannot complete the login - and a required
// factor no verifier would accept requires nothing (user_method_enforced), so
// an account whose only one drops out is offered every usable factor. Always
// non-nil.
func user_login_offered(user *User) []string {
	usable := user_login_factors(user)
	required := auth_remaining_methods(user, "")
	if len(required) == 0 {
		if usable == nil {
			return []string{}
		}
		return usable
	}
	want := map[string]bool{}
	for _, m := range required {
		want[m] = true
	}
	offered := []string{}
	for _, f := range usable {
		if want[f] {
			offered = append(offered, f)
		}
	}
	return offered
}

// user_has_login_factor reports whether at least one primary factor would
// remain usable given the proposed required/disabled sets — the guard that
// stops a user locking themselves out by disabling their last way in.
func user_has_login_factor(user *User, required, disabled map[string]bool) bool {
	for _, m := range auth_factor_list {
		if disabled[m] || auth_method_state(m) == "disabled" {
			continue
		}
		// A required factor was checked for availability when it was set,
		// and still signs in unless it has since dropped out
		// (user_method_enforced); otherwise confirm the credential exists.
		if (required[m] && user_method_enforced(user, m)) || user_method_available(user, m) {
			return true
		}
	}
	return false
}

// user_factor_removal_blocked reports why removing the user's last credential
// for a factor must be refused, or "": "required" (still in the required set,
// un-require it first), "last" (the only factor that could still sign in) or
// "opener" (the last thing that opens the account once wrong authenticator
// codes trip it, user_opener_lost).
func user_factor_removal_blocked(user *User, method string) string {
	required := methods_parse(user.Methods)
	if required[method] {
		return "required"
	}
	disabled := methods_parse(user.Disabled)
	disabled[method] = true
	if !user_has_login_factor(user, required, disabled) {
		return "last"
	}
	if user_opener_lost(user, disabled) {
		return "opener"
	}
	return ""
}

// user_opener_kept reports whether something nobody can guess still opens the
// account once its run of wrong guesses holds it (auth_tripped), given the
// methods the user would then have turned off: the emailed code where the
// operator allows it (a factor the user allows, or the opener
// auth_tripped_opener makes of it), a passkey, a provider, or recovery codes
// the user holds and may use. Without one, anyone who sends ten wrong
// authenticator codes a day keeps the owner out for good.
func user_opener_kept(user *User, disabled map[string]bool) bool {
	if auth_method_allowed("email") {
		return true
	}
	for _, m := range []string{"passkey", "oauth"} {
		if !disabled[m] && auth_method_allowed(m) && user_method_available(user, m) {
			return true
		}
	}
	return !disabled["recovery"] && auth_method_allowed("recovery") && recovery_held(user.UID)
}

// user_opener_lost reports whether a change to the methods the user has turned
// off would leave the authenticator signing the account in with nothing
// unguessable to open it once tripped (user_opener_kept), where something does
// now. An account already in that state is not held to it by an unrelated
// change, which would only leave it there.
func user_opener_lost(user *User, disabled map[string]bool) bool {
	if disabled["totp"] || !auth_method_allowed("totp") || !user_method_available(user, "totp") {
		return false
	}
	return !user_opener_kept(user, disabled) && user_opener_kept(user, methods_parse(user.Disabled))
}

// recovery_held reports whether the account holds an unused recovery code.
func recovery_held(uid string) bool {
	held, _ := db_open("db/users.db").exists("select 1 from recovery where user=?", uid)
	return held
}

// user_factor_removal_refusal is user_factor_removal_blocked as the refusal a
// builtin answers with, in the user's language and with a 409 rather than a
// server error, or nil where the removal may go ahead: a page offers the
// removal whatever the state, so this is an expected answer.
func user_factor_removal_refusal(user *User, method string) *Refusal {
	switch user_factor_removal_blocked(user, method) {
	case "required":
		return refuse(http.StatusConflict, "errors.method_required", nil)
	case "last":
		return refuse(http.StatusConflict, "errors.method_last", nil)
	case "opener":
		return refuse(http.StatusConflict, "errors.method_opener", nil)
	}
	return nil
}

// user_methods_configure sets one login method to "disabled", "allowed" or
// "required", enforcing operator policy, credential availability and the
// at-least-one-factor rule. Returns "", "invalid", "blocked", "credential",
// "last" or "opener".
func user_methods_configure(user *User, method, state string) string {
	if refusal := user_method_refusal(user, method, state); refusal != "" {
		return refusal
	}

	required := methods_parse(user.Methods)
	disabled := methods_parse(user.Disabled)
	delete(required, method)
	delete(disabled, method)
	switch state {
	case "required":
		required[method] = true
	case "disabled":
		disabled[method] = true
	}

	methods := methods_join(required)
	off := methods_join(disabled)
	db := db_open("db/users.db")
	db.exec("update users set methods=?, disabled=? where uid=?", methods, off, user.UID)
	audit_authentication_changed(user.Username, "methods_changed")
	return ""
}

// user_method_refusal reports why setting one login method to "disabled",
// "allowed" or "required" must be refused, or "": "invalid", "blocked",
// "credential", "last" or "opener" (user_opener_lost). Writes nothing, so a
// caller configuring several methods can check them all before committing any.
func user_method_refusal(user *User, method, state string) string {
	known := false
	for _, m := range auth_method_list {
		if m == method {
			known = true
			break
		}
	}
	if !known {
		return "invalid"
	}
	if state != "disabled" && state != "allowed" && state != "required" {
		return "invalid"
	}
	// Recovery can't be "required": it's single-use break-glass, so demanding it
	// every sign-in makes no sense. (OAuth was barred here too while it counted
	// as the email factor; now that it's an independent factor it can be
	// required like passkey or authenticator, subject to a linked provider.)
	if method == "recovery" && state == "required" {
		return "invalid"
	}

	// Operator policy bounds the per-user choice.
	system := auth_method_state(method)
	if system == "disabled" && state != "disabled" {
		return "blocked"
	}
	if system == "required" && state != "required" {
		return "blocked"
	}

	// Enabling a credential-backed factor needs the credential present. A
	// factor stored as required whose credential this server can no longer
	// verify may still be stepped down to allowed, or the user could never
	// let go of it.
	if state != "disabled" && !user_method_available(user, method) && (state != "allowed" || !methods_parse(user.Methods)[method]) {
		return "credential"
	}

	required := methods_parse(user.Methods)
	disabled := methods_parse(user.Disabled)
	delete(required, method)
	delete(disabled, method)
	switch state {
	case "required":
		required[method] = true
	case "disabled":
		disabled[method] = true
	}

	if !user_has_login_factor(user, required, disabled) {
		return "last"
	}
	if user_opener_lost(user, disabled) {
		return "opener"
	}
	return ""
}

// POST /_/auth/methods - Complete additional MFA factor
func web_auth_mfa(c *gin.Context) {
	var input struct {
		Partial   string   `json:"partial"`
		Method    string   `json:"method"`            // Single method (legacy)
		Code      string   `json:"code"`              // Single code (legacy)
		EmailCode string   `json:"email_code"`        // Email code for atomic validation
		TotpCode  string   `json:"totp_code"`         // TOTP code for atomic validation
		Methods   []string `json:"methods,omitempty"` // Multiple methods for atomic validation
		Network   string   `json:"network"`           // A native app's pending network identity
		Proof     string   `json:"proof"`             // The verifier that identity is bound to
		Join      bool     `json:"join"`              // The browser's pending identity joins this login
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	if !network_login_carry(c, input.Network, input.Proof, input.Join) {
		return
	}

	// Load partial session
	db := db_open("db/sessions.db")
	row, _ := db.row("select * from partial where id=? and expires>?", input.Partial, now())
	if row == nil {
		respond_error(c, http.StatusBadRequest, "session_expired", "errors.session_expired", nil)
		return
	}

	partial_user := row["user"].(string)
	user := user_entering(partial_user)
	if user == nil {
		if user_suspended(partial_user) {
			respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
			return
		}
		respond_error(c, http.StatusBadRequest, "user_not_found", "errors.user_not_found", nil)
		return
	}

	remaining := strings.Split(row["remaining"].(string), ",")
	completed := row["completed"].(string)

	// Determine which methods to validate
	var methods []string
	if len(input.Methods) > 0 {
		methods = input.Methods
	} else if input.Method != "" {
		methods = []string{input.Method}
	} else {
		// Auto-detect from provided codes
		if input.EmailCode != "" {
			methods = append(methods, "email")
		}
		if input.TotpCode != "" {
			methods = append(methods, "totp")
		}
	}

	if len(methods) == 0 {
		respond_error(c, http.StatusBadRequest, "no_methods", "errors.no_methods", nil)
		return
	}

	// Check all methods are in remaining list
	for _, method := range methods {
		found := false
		for _, m := range remaining {
			if m == method {
				found = true
				break
			}
		}
		if !found || !user_method_allowed(user, method) {
			respond_error(c, http.StatusBadRequest, "invalid_method", "errors.invalid_method", nil)
			return
		}
	}

	// Get codes for each method
	lookup := func(method string) string {
		switch method {
		case "email":
			if input.EmailCode != "" {
				return input.EmailCode
			}
			return input.Code
		case "totp":
			if input.TotpCode != "" {
				return input.TotpCode
			}
			return input.Code
		default:
			return input.Code
		}
	}

	// An authenticator the run of wrong codes made after another factor has
	// locked is refused here until the lock ends (account_lockout_add).
	if slices.Contains(methods, "totp") && !auth_lockout_guard(c, user) {
		return
	}

	// Throttle per account right before verification — guessable codes, and
	// holding a partial does not exempt the caller (see account_gate).
	if !account_gate_guard(c, user.UID) {
		return
	}
	verified := false
	defer func() { account_gate_settle(c, user.UID, verified) }()

	// Validate all methods WITHOUT consuming codes first
	// For email, we need to check without deleting; for TOTP, it's stateless.
	// A wrong authenticator code counts against the account however the
	// sign-in began; here, after another factor, it also counts toward the
	// authenticator's lock, which that factor does not clear.
	for _, method := range methods {
		code := lookup(method)
		switch method {
		case "email":
			if !email_code_check(user.Username, code) {
				respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
				return
			}
		case "totp":
			if !totp_verify(user.UID, code) {
				account_failures_add(user.UID)
				auth_lockout_add(c, user)
				respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
				return
			}
			account_lockout_clear(user.UID)
		default:
			respond_error(c, http.StatusBadRequest, "unsupported_method", "errors.unsupported_method", nil)
			return
		}
	}
	verified = true

	// All validations passed - now consume the codes
	for _, method := range methods {
		code := lookup(method)
		if method == "email" {
			email_code_consume(code)
		}
		if !auth_method_guessable(method) {
			account_failures_clear(user.UID)
		}
	}

	// Update completed methods
	for _, method := range methods {
		if completed != "" {
			completed += ","
		}
		completed += method
	}

	// Calculate new remaining
	var pending []string
	for _, m := range remaining {
		still_remaining := true
		for _, validated := range methods {
			if m == validated {
				still_remaining = false
				break
			}
		}
		if still_remaining {
			pending = append(pending, m)
		}
	}

	if len(pending) > 0 {
		// Still more methods required: record what this request completed.
		pending_string := strings.Join(pending, ",")
		db.exec("update partial set completed=?, remaining=? where id=?",
			completed, pending_string, input.Partial)
		c.JSON(http.StatusOK, gin.H{
			"mfa":       true,
			"partial":   input.Partial,
			"remaining": pending,
		})
		return
	}

	// All methods complete - delete partial session and create full session.
	partial_delete(db, input.Partial)

	// Load identity for the response
	user.Identity = user.identity()
	auth_complete_login(c, user)
}

// mochi.user.methods.get() -> list: Get user's required authentication methods
func api_user_methods_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if user.Methods == "" {
		return sl_encode([]string{}), nil
	}

	methods := strings.Split(user.Methods, ",")
	return sl_encode(methods), nil
}

// mochi.user.methods.states() -> dict: the user's per-method login state,
// keyed by method (email, passkey, totp, oauth, recovery). Each value is a
// dict {state, system, available}: state is the effective per-user setting
// ("disabled"|"allowed"|"required"), system is the operator policy, and
// available reports whether the credential the method needs exists.
func api_user_methods_states(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	out := map[string]any{}
	for _, m := range auth_method_list {
		out[m] = map[string]any{
			"state":     user_method_state(user, m),
			"system":    auth_method_state(m),
			"available": user_method_available(user, m),
		}
	}
	return sl_encode(out), nil
}

// mochi.user.methods.required() -> list: the factors a step-up of the
// caller must re-verify, as the verify builtins judge it. Empty means any one
// usable factor satisfies it. The per-method states cannot say this alone: a
// run of wrong authenticator codes adds the emailed code until it expires.
func api_user_methods_required(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	required := reauthentication_required(user)
	if required == nil {
		required = []string{}
	}
	return sl_encode(required), nil
}

// mochi.user.methods.configure(method, state) -> string: set one login
// method's per-user state ("disabled" | "allowed" | "required"). Returns
// "" on success, or an error code ("invalid" | "blocked" | "credential" |
// "last" | "opener") the calling action maps to a translated message.
func api_user_methods_configure(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	var method, state string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "method", &method, "state", &state); err != nil {
		return sl_error(fn, "%v", err)
	}

	return sl.String(user_methods_configure(user, method, state)), nil
}

// mochi.user.methods.set(methods) -> bool: Set user's required authentication methods
func api_user_methods_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <methods: list>")
	}

	list, ok := args[0].(*sl.List)
	if !ok {
		return sl_error(fn, "methods must be a list")
	}

	var methods []string
	for i := 0; i < list.Len(); i++ {
		m, _ := sl.AsString(list.Index(i))
		if m != "" {
			methods = append(methods, m)
		}
	}

	if len(methods) == 0 {
		return sl_error(fn, "at least one method required")
	}

	// One rule set with mochi.user.methods.configure, which is the setter the
	// settings app actually uses. Validating against "is this method enabled
	// server-wide" admitted `recovery` (break-glass, and there is no /_/auth
	// handler for it, so requiring it locks the account to the MFA-bypassing
	// recovery login) and an `oauth` with no linked provider (unrecoverable).
	// user_method_refusal refuses both, and checks the credential for every
	// factor rather than just passkey and totp. Every method is checked before
	// any is written: a refusal on the second must not leave the first set.
	for _, m := range methods {
		switch user_method_refusal(user, m, "required") {
		case "invalid":
			return sl_error(fn, "method not allowed: %s", m)
		case "blocked":
			return sl_error(fn, "method blocked by operator policy: %s", m)
		case "credential":
			return sl_error(fn, "method not configured: %s", m)
		}
	}

	// The list form expresses only the required set and carries no "disabled"
	// concept, so anything not named becomes allowed again.
	db := db_open("db/users.db")
	db.exec("update users set methods=?, disabled='' where uid=?", strings.Join(methods, ","), user.UID)
	audit_authentication_changed(user.Username, "methods_changed")
	return sl.True, nil
}

// mochi.user.methods.reset(user) -> bool: Admin: reset user to email only
func api_user_methods_reset(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	admin := principal_caller(t)
	if admin == nil {
		return sl_error(fn, "no user")
	}
	if !admin.administrator() {
		return sl_error(fn, "admin required")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <user: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid user uid")
	}

	db := db_open("db/users.db")
	exists, _ := db.exists("select uid from users where uid=?", id)
	if !exists {
		return sl_error(fn, "user not found")
	}

	target := user_by_uid(id)
	target_name := id
	if target != nil {
		target_name = target.Username
	}
	db.exec("update users set methods='email', disabled='' where uid=?", id)
	audit_authentication_changed(target_name, "admin_reset")
	return sl.True, nil
}

// mochi.user.failures.clear(user) -> bool: Admin: forget a user's run of wrong
// sign-in guesses and lift their authenticator's lock, so a user whom others'
// wrong codes have locked out can sign in again. False for an unknown user.
func api_user_failures_clear(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	admin := principal_caller(t)
	if admin == nil {
		return sl_error(fn, "no user")
	}
	if !admin.administrator() {
		return sl_error(fn, "admin required")
	}
	var id string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "user", &id); err != nil {
		return sl_error(fn, "%v", err)
	}
	row, _ := db_open("db/users.db").row("select uid, username from users where uid=?", id)
	if row == nil {
		return sl.False, nil
	}
	account_failures_clear(row_string(row, "uid"))
	db_open("db/sessions.db").exec("delete from lockouts where user=?", row_string(row, "uid"))
	audit_authentication_changed(row_string(row, "username"), "failures_cleared")
	return sl.True, nil
}

// ============================================================================
// TOTP authentication
// ============================================================================

// email_code_check validates an email code without consuming it
func email_code_check(username string, code string) bool {
	sessions := db_open("db/sessions.db")
	row, _ := sessions.row("select username from codes where code=? and expires>=?", code, now())
	if row == nil {
		return false
	}
	return row["username"].(string) == username
}

// email_code_consume deletes an email code after successful validation
func email_code_consume(code string) {
	db_open("db/sessions.db").exec("delete from codes where code=?", code)
}

// totp_verify checks a TOTP code for a user (used by MFA endpoint)
func totp_verify(user string, code string) bool {
	db := db_open("db/users.db")
	row, _ := db.row("select secret, verified from totp where user=?", user)
	if row == nil {
		return false
	}
	if row["verified"].(int64) != 1 {
		return false
	}
	return totp_claim(db, user, code, row["secret"].(string))
}

// totp_step returns the time step a code matches, trying the same +/-1 window
// totp.Validate uses. RFC 6238 section 5.2 requires refusing a code from a step
// already accepted, which needs the step, not just a yes.
func totp_step(code string, secret string) (int64, bool) {
	if secret == "" || code == "" {
		return 0, false
	}
	current := now() / totp_period
	for _, offset := range []int64{0, -1, 1} {
		step := current + offset
		at := time.Unix(step*totp_period, 0)
		if ok, err := totp.ValidateCustom(code, secret, at, totp.ValidateOpts{
			Period:    uint(totp_period),
			Skew:      0,
			Digits:    otp.DigitsSix,
			Algorithm: otp.AlgorithmSHA1,
		}); err == nil && ok {
			return step, true
		}
	}
	return 0, false
}

// totp_claim validates a code and consumes its time step, so the same code
// cannot be replayed for the rest of its window - shoulder-surfed, phished, or
// read off a logging proxy. The update carries `used<?` so two submissions
// racing on one step cannot both win.
func totp_claim(db *DB, user string, code string, secret string) bool {
	step, ok := totp_step(code, secret)
	if !ok {
		return false
	}
	// The `used<?` predicate is the whole single-use rule, and `returning` makes
	// it atomic: only the statement that actually moved `used` gets a row back,
	// so a replayed code and two submissions racing on one step both lose.
	claimed, _ := db.row("update totp set used=? where user=? and used<? returning user", step, user, step)
	return claimed != nil
}

// mochi.user.totp.setup() -> dict: Generate TOTP secret for user
func api_user_totp_setup(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Operator policy first, as passkey registration and recovery generation both
	// do. Without it the user enrols a factor the settings grid then shows as
	// disabled, and login and step-up will never offer it.
	if !auth_method_allowed("totp") {
		return sl_error(fn, "totp disabled")
	}

	// Generate new TOTP key. The domain answered is the one the request came
	// by where the server serves it, else empty: no domain is the server's own.
	domain := thread_served_host(t)
	key, err := totp.Generate(totp.GenerateOpts{
		Issuer:      "Mochi",
		AccountName: user.Username,
		Period:      30,
		Digits:      otp.DigitsSix,
		Algorithm:   otp.AlgorithmSHA1,
	})
	if err != nil {
		return sl_error(fn, "failed to generate TOTP: %v", err)
	}

	// Park the new secret as pending rather than replacing the row: a replace
	// clears verified, and user_method_available needs verified=1, so starting an
	// enrolment would disable the authenticator the user already has.
	db := db_open("db/users.db")
	created := now()
	db.exec(`insert into totp (user, secret, verified, pending, created) values (?, '', 0, ?, ?)
		on conflict(user) do update set pending=excluded.pending`,
		user.UID, key.Secret(), created)

	// Return secret and otpauth URL for QR code
	return sl_encode(map[string]any{
		"secret": key.Secret(),
		"url":    key.URL(),
		"issuer": "Mochi",
		"domain": domain,
	}), nil
}

// authentication_managing answers whether the calling app may change the
// user's sign-in factors (nil when it holds user/authentication/write), for a
// call that only sometimes changes them: api_user_totp_verify settles an
// enrolment only for an app that may, and re-verifies for any that holds
// user/authentication/sign.
func authentication_managing(t *sl.Thread, fn *sl.Builtin) error {
	return require_permission(t, fn, "user/authentication/write")
}

// mochi.user.totp.verify(code): during setup, verifies the code and marks
// TOTP enabled (returns bool, or {ok, codes} when nothing else would open the
// account once wrong codes lock it: recovery codes made in the same step and
// shown this once; refused where recovery codes are turned off). When TOTP is
// already enabled, this is a
// step-up re-verify: it advances the re-authentication accrual and returns
// the result dict ({"token": ...} or {"remaining": [...]}), or None on a
// bad code.
func api_user_totp_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := reauthentication_permission(t, fn); err != nil {
		return sl_error(fn, "%v", err)
	}
	// Settling an enrolment changes the user's factors, which only an app
	// holding user/authentication/write may; the step-up re-verify below
	// changes none.
	manage := authentication_managing(t, fn)

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <code: string>")
	}

	code, ok := sl.AsString(args[0])
	if !ok || code == "" {
		return sl_error(fn, "invalid code")
	}

	// Throttle per account before validating: a six-digit code is guessable and
	// the per-IP limiter is defeated by rotating addresses. A refusal reports a
	// bad code so the caller learns nothing from the difference.
	if !stepup_gate_reserve(user.UID) {
		return sl.None, nil
	}
	proven := false
	defer func() { stepup_gate_done(user.UID, proven) }()

	db := db_open("db/users.db")
	row, _ := db.row("select secret, verified, pending, created from totp where user=?", user.UID)
	if row == nil {
		return sl_error(fn, "totp not set up")
	}

	secret := row["secret"].(string)
	verified, _ := row["verified"].(int64)
	pending, _ := row["pending"].(string)

	// Settle an enrolment in flight first, before the step-up branch, so a
	// re-enrolling user can finish while their existing authenticator stays valid
	// - a code from the old one falls through and re-authenticates.
	if manage == nil && pending != "" && totp.Validate(code, pending) {
		proven = true
		issue, refusal := totp_enrolment_codes(user)
		if refusal != nil {
			return sl_error(fn, "%v", refusal)
		}
		answer := totp_enrolled(user, issue)
		db.exec("update totp set secret=?, verified=1, pending='' where user=?", pending, user.UID)
		audit_authentication_changed(user.Username, "totp_enabled")
		return answer, nil
	}

	// When TOTP is already enabled this call is a step-up re-verify, not
	// setup: validate the code and advance the re-authentication accrual,
	// returning the step-up result dict, or None on a bad code.
	if verified == 1 {
		if !user_method_allowed(user, "totp") {
			return sl.None, nil
		}
		// A step-up guess counts against the account as a sign-in guess
		// does, and past the same run of them the authenticator only
		// completes a step-up the emailed code began, which the required
		// set then asks for (reauthentication_required).
		if auth_tripped(user) && !reauthentication_proven(user, reauthentication_session(t)) {
			return sl.None, nil
		}
		if !totp_claim(db, user.UID, code, secret) {
			account_failures_add(user.UID)
			return sl.None, nil
		}
		proven = true
		return reauthentication_result(user, reauthentication_session(t), "totp"), nil
	}

	// An unverified secret sitting in `secret` rather than `pending` is an
	// enrolment that began before the pending column existed. Completing it the
	// old way keeps a user who was mid-setup across the upgrade from having to
	// start again.
	if manage != nil {
		return sl_error(fn, "%v", manage)
	}
	if !totp_claim(db, user.UID, code, secret) {
		return sl.False, nil
	}
	proven = true
	issue, refusal := totp_enrolment_codes(user)
	if refusal != nil {
		return sl_error(fn, "%v", refusal)
	}
	answer := totp_enrolled(user, issue)
	db.exec("update totp set verified=1 where user=?", user.UID)
	audit_authentication_changed(user.Username, "totp_enabled")
	return answer, nil
}

// totp_enrolment_codes decides what an authenticator enrolment owes an account
// that nothing unguessable would open once wrong codes trip it
// (user_opener_kept): recovery codes made in the same step, or, where the
// operator or the user has turned recovery codes off so none can be made, a
// refusal, as the authenticator would otherwise be the account's only way in
// and one any stranger can lock.
func totp_enrolment_codes(user *User) (bool, *Refusal) {
	if user_opener_kept(user, methods_parse(user.Disabled)) {
		return false, nil
	}
	if !user_method_allowed(user, "recovery") {
		return false, refuse(http.StatusConflict, "errors.method_opener", nil)
	}
	return true, nil
}

// totp_enrolled is what a settled enrolment answers: True, or where it owed
// the account recovery codes (totp_enrolment_codes), {ok, codes} with the new
// codes, which are shown this once. Its caller makes them before it enables the
// authenticator, so a failure between the two leaves the account as it was.
func totp_enrolled(user *User, issue bool) sl.Value {
	if !issue {
		return sl.True
	}
	return sl_encode(map[string]any{"ok": true, "codes": recovery_generate(user)})
}

// mochi.user.totp.enabled() -> bool: Check if TOTP is enabled and verified
func api_user_totp_enabled(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/users.db")
	row, _ := db.row("select verified from totp where user=?", user.UID)
	if row == nil {
		return sl.False, nil
	}
	return sl.Bool(row["verified"].(int64) == 1), nil
}

// mochi.user.totp.disable() -> bool: Remove TOTP from user account
func api_user_totp_disable(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Refuse if disabling the authenticator would leave no way to sign in.
	if refusal := user_factor_removal_refusal(user, "totp"); refusal != nil {
		return sl_error(fn, "%v", refusal)
	}

	db := db_open("db/users.db")
	db.exec("delete from totp where user=?", user.UID)
	audit_authentication_changed(user.Username, "totp_disabled")
	return sl.True, nil
}

// ============================================================================
// Recovery code authentication
// ============================================================================

// POST /_/auth/recovery - Login with recovery code
func web_recovery_login(c *gin.Context) {
	if !auth_method_allowed("recovery") {
		respond_error(c, http.StatusForbidden, "recovery_disabled", "errors.recovery_disabled", nil)
		return
	}

	var input struct {
		Username string `json:"username"`
		Code     string `json:"code"`
		Network  string `json:"network"`
		Proof    string `json:"proof"`
		Join     bool   `json:"join"`
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	if !network_login_carry(c, input.Network, input.Proof, input.Join) {
		return
	}

	// Normalize code (remove dashes, case-sensitive)
	code := strings.ReplaceAll(input.Code, "-", "")

	db := db_open("db/users.db")
	address := email_address(input.Username)
	row, _ := db.row("select uid from users where username=?", address)
	user_id := row_string(row, "uid")

	// A recovery code is taken past the account's run of wrong guesses
	// (auth_tripped): it is too long to be guessed, so it is the factor that
	// lets the owner of a tripped account in, the only one where the account
	// holds no other. Its wrong guesses still count towards the run.

	// Throttle guessing across all source addresses (see account_gate). An
	// address with no account goes through the same gates, keyed on the
	// address, which no account's id can be, so a refusal says nothing of
	// whether it has one.
	gate := user_id
	if gate == "" {
		gate = address
	}
	if !account_gate_guard(c, gate) {
		return
	}
	verified := false
	defer func() { account_gate_settle(c, gate, verified) }()

	// Exactly recovery_code_count comparisons on every path - an unknown
	// address, an account with no codes, one with a few, a match in the first
	// place - so how long the answer takes says nothing either. A hash not at
	// the cost codes are made at is never compared: bcrypt takes its cost from
	// the hash, and one at the maximum is a day of a processor.
	var hashes []map[string]any
	if user_id != "" {
		hashes, _ = db.rows("select id, hash from recovery where user=? order by id limit ?", user_id, recovery_code_count)
	}
	var matched int64 = -1
	for i := 0; i < recovery_code_count; i++ {
		hash := recovery_dummy()
		var id int64 = -1
		if i < len(hashes) {
			stored := []byte(row_string(hashes[i], "hash"))
			if cost, err := bcrypt.Cost(stored); err == nil && cost == bcrypt.DefaultCost {
				hash = stored
				id = row_int(hashes[i], "id")
			}
		}
		if recovery_compare(hash, []byte(code)) == nil && id >= 0 && matched < 0 {
			matched = id
		}
	}

	if user_id == "" {
		audit_login_failed(input.Username, rate_limit_client_ip(c), "user_not_found")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}
	if matched < 0 {
		// A wrong code counts only against an account that takes one: an
		// account with no codes, or recovery switched off, has no recovery
		// factor to guess, and the count would keep its authenticator
		// refused for nothing (auth_tripped).
		if holder := user_by_uid(user_id); holder != nil && len(hashes) > 0 && user_method_allowed(holder, "recovery") {
			account_failures_add(user_id)
		}
		audit_login_failed(input.Username, rate_limit_client_ip(c), "invalid_recovery_code")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}
	verified = true

	// Load user with identity
	user := user_by_uid(user_id)
	if user == nil {
		if user_suspended(user_id) {
			audit_login_failed(input.Username, rate_limit_client_ip(c), "suspended")
			respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
			return
		}
		respond_error(c, http.StatusInternalServerError, "user_error", "errors.user_error", nil)
		return
	}

	// Refuse if the user has turned recovery codes off as a login factor.
	if !user_method_allowed(user, "recovery") {
		audit_login_failed(input.Username, rate_limit_client_ip(c), "recovery_disabled")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}

	// Delete used code (after suspension check to avoid consuming codes for suspended users)
	db.exec("delete from recovery where id=?", matched)

	// Recovery bypasses all MFA - create full session directly. A
	// single-use code too long to be guessed proves the owner, so the run of
	// wrong guesses is forgotten as an unguessable factor's sign-in forgets
	// it: left, it would keep the step-up refusing the authenticator.
	account_failures_clear(user.UID)
	auth_complete_login(c, user)
}

// mochi.user.recovery.generate() -> list: Generate new recovery codes (replaces existing)
func api_user_recovery_generate(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if !auth_method_allowed("recovery") {
		return sl_error(fn, "recovery disabled")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	return sl_encode(recovery_generate(user)), nil
}

// recovery_generate replaces the user's recovery codes with a new set and
// returns them, the only time they can be read.
func recovery_generate(user *User) []string {
	codes := make([]string, recovery_code_count)
	db := db_open("db/users.db")

	// Delete existing codes
	db.exec("delete from recovery where user=?", user.UID)
	audit_authentication_changed(user.Username, "recovery_regenerated")

	// Generate new codes
	for i := 0; i < recovery_code_count; i++ {
		// Format: XXXX-XXXX-XXXX (12 unambiguous mixed-case chars)
		raw := random_unambiguous(12)
		code := raw[:4] + "-" + raw[4:8] + "-" + raw[8:]
		codes[i] = code

		// Store bcrypt hash of normalized code (no dashes)
		hash, _ := bcrypt.GenerateFromPassword([]byte(raw), bcrypt.DefaultCost)
		created := now()
		db.exec("insert into recovery (user, hash, created) values (?, ?, ?)",
			user.UID, string(hash), created)
	}
	return codes
}

// mochi.user.recovery.count() -> int: Get remaining recovery code count
func api_user_recovery_count(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/users.db")
	row, _ := db.row("select count(*) as count from recovery where user=?", user.UID)
	if row == nil {
		return sl.MakeInt(0), nil
	}
	return sl.MakeInt(int(row["count"].(int64))), nil
}

// partial_create inserts an MFA partial-login session. Wrapping keeps the
// insert SQL in one place across the five call sites.
func partial_create(sdb *DB, partial, user, completed, remaining string, expires int64) {
	sdb.exec("insert into partial (id, user, completed, remaining, expires) values (?, ?, ?, ?, ?)",
		partial, user, completed, remaining, expires)
}

// partial_delete removes an MFA partial-login session by id (the random
// 32-char id is globally unique).
func partial_delete(sdb *DB, partial string) {
	sdb.exec("delete from partial where id=?", partial)
}

// partial_continue records a just-completed login factor, folding it into the
// live partial the login_partial cookie names so factors complete in any order.
// Returns the partial id and what remains; an empty id means create the
// session.
func partial_continue(c *gin.Context, user *User, method string) (string, []string) {
	sdb := db_open("db/sessions.db")
	// An unguessable factor proved: the account's run of wrong guesses at the
	// guessable ones is over.
	if !auth_method_guessable(method) {
		account_failures_clear(user.UID)
	}
	partial, completed := partial_held(c, user)
	completed[method] = true

	remaining := auth_remaining_after(user, completed)
	if len(remaining) == 0 {
		if partial != "" {
			partial_delete(sdb, partial)
		}
		return "", nil
	}

	if partial == "" {
		partial = random_alphanumeric(32)
		partial_create(sdb, partial, user.UID, methods_join(completed), strings.Join(remaining, ","), now()+300)
	} else {
		sdb.exec("update partial set completed=?, remaining=?, expires=? where id=?",
			methods_join(completed), strings.Join(remaining, ","), now()+300, partial)
	}
	// Cookie-mirror the partial for /codes recovery (see web_auth_partial).
	web_cookie_set(c, "login_partial", partial)
	return partial, remaining
}

// partial_held returns the live partial the login_partial cookie names for
// this user, and the factors it has completed; "" and none when there is not
// one.
func partial_held(c *gin.Context, user *User) (string, map[string]bool) {
	completed := map[string]bool{}
	cookie := web_cookie_get(c, "login_partial", "")
	if cookie == "" {
		return "", completed
	}
	row, _ := db_open("db/sessions.db").row("select user, completed from partial where id=? and expires>?", cookie, now())
	if row == nil || row_string(row, "user") != user.UID {
		return "", completed
	}
	for m := range methods_parse(row_string(row, "completed")) {
		completed[m] = true
	}
	return cookie, completed
}

// partial_proven reports whether this browser holds a sign-in for the user that
// an unguessable factor has already advanced, which a guessable one may then
// complete.
func partial_proven(c *gin.Context, user *User) bool {
	_, completed := partial_held(c, user)
	for m := range completed {
		if !auth_method_guessable(m) {
			return true
		}
	}
	return false
}
