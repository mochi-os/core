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

var (
	jwt_expiry = int64(365 * 86400) // 1 year, matching session cookie lifetime
	// Long enough to outlast the shell's ten-minute token refresh several times
	// over, so an asset URL built from it stays good between refreshes, and
	// short enough that a copied one is worth little.
	jwt_expiry_asset = int64(30 * 60)
)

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

// Exchange a login code for a JWT token and login cookie
func web_login_verify(c *gin.Context) {
	var body struct {
		Code string `json:"code"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	if body.Code == "" {
		respond_error(c, http.StatusBadRequest, "missing_code", "errors.missing_code", nil)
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
	// existing account that explicitly disabled it.
	if user_method_disabled(user, "email") {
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
// system email floor, minus completed, in canonical order.
func auth_remaining_after(user *User, completed map[string]bool) []string {
	required := methods_parse(user.Methods)
	if auth_method_state("email") == "required" {
		required["email"] = true
	}

	var remaining []string
	for _, m := range auth_method_list {
		if required[m] && !completed[m] {
			remaining = append(remaining, m)
		}
	}
	return remaining
}

// auth_remaining_oauth returns the factors still required after an OAuth login.
// OAuth proves control of a linked third-party account, not the account's
// inbox, so it satisfies no required factor.
func auth_remaining_oauth(user *User) []string {
	return auth_remaining_methods(user, "oauth")
}

// auth_establish_session creates a login session, shared by the JSON and
// redirect finish paths.
func auth_establish_session(c *gin.Context, user *User) {
	if user != nil && user.Identity == nil {
		user.Identity = user.identity()
	}
	// A full login clears the per-IP counter. The per-account throttle is
	// settled by each guessable factor's own handler (account_gate_settle), so
	// there is nothing to clear here — and clearing would delete the entry out
	// from under any concurrent in-flight reservations.
	rate_limit_login.reset(rate_limit_client_ip(c))
	session := login_create(user.UID, c.ClientIP(), c.GetHeader("User-Agent"))
	web_cookie_set(c, "session", session)
	db_open("db/sessions.db").exec("replace into logins (user, last) values (?, ?)", user.UID, now())
	audit_login(user.Username, rate_limit_client_ip(c))
	// A sign-in with an account on another network that reached no user yet
	// joins the user this login proves (linked.go).
	network_login_apply(c, user)
}

// auth_complete_login creates a full session and returns session info as JSON.
// Used by XHR-based login endpoints (email code, passkey, TOTP, MFA).
func auth_complete_login(c *gin.Context, user *User) {
	auth_establish_session(c, user)

	response := gin.H{
		"has_identity": user.Identity != nil && user.Identity.Name != "",
	}

	if user.Identity != nil && user.Identity.Name != "" {
		response["name"] = user.Identity.Name
	}

	c.JSON(http.StatusOK, response)
}

// redirect_local returns target only if it is a same-site relative path, else
// "". The post-login target is client-supplied, so without this it is an open
// redirect. A single leading "/" that is not "//" or "/\" stays on this origin.
func redirect_local(target string) string {
	if strings.HasPrefix(target, "/") && !strings.HasPrefix(target, "//") && !strings.HasPrefix(target, "/\\") {
		return target
	}
	return ""
}

// auth_redirect_login creates a full session and redirects the browser - the
// OAuth callback form of auth_complete_login.
func auth_redirect_login(c *gin.Context, user *User, target string) {
	auth_establish_session(c, user)
	target = redirect_local(target)
	if target == "" {
		if user.Identity == nil || user.Identity.Name == "" {
			target = "/login/identity"
		} else {
			target = "/"
		}
	}
	c.Redirect(http.StatusFound, target)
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
			"mastodon":  network_login_offered("mastodon"),
			"bluesky":   network_login_offered("bluesky"),
		},
	})
}

// POST /_/auth/totp - Verify TOTP code for a user (initial login, not MFA)
// Used when a user has TOTP as their only or first auth method
func web_auth_totp(c *gin.Context) {
	var input struct {
		Email string `json:"email"`
		Code  string `json:"code"`
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.Email == "" || input.Code == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	user := user_by_username(input.Email)
	if user == nil {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "user_not_found")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}
	if user.Status == "suspended" {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "suspended")
		respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
		return
	}

	// Refuse if the user has turned the authenticator off as a login factor.
	if user_method_disabled(user, "totp") {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "totp_disabled")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}

	// Six-digit codes are guessable and the per-IP limiter alone is defeated
	// by rotating source addresses, so throttle per account (see account_gate).
	if !account_gate_guard(c, user.UID) {
		return
	}
	verified := false
	defer func() { account_gate_settle(c, user.UID, verified) }()

	// Verify TOTP code
	if !totp_verify(user.UID, input.Code) {
		audit_login_failed(input.Email, rate_limit_client_ip(c), "invalid_totp")
		respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
		return
	}
	verified = true

	// Check for remaining MFA methods after TOTP, folding this factor into
	// any pending partial rather than starting over.
	partial, remaining := partial_continue(c, user, "totp")
	if len(remaining) > 0 {
		// If email is required, send the code now
		for _, method := range remaining {
			if method == "email" {
				code_send(user.Username, c)
				break
			}
		}
		c.JSON(http.StatusOK, gin.H{
			"mfa":       true,
			"partial":   partial,
			"remaining": remaining,
		})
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
			if oauth_verifiable(row_string(row, "provider")) {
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

// user_method_state returns the effective state shown in the settings grid.
// Operator policy wins: disabled server-wide reads "disabled", email required
// server-wide reads "required". Otherwise the user's own setting applies.
func user_method_state(user *User, method string) string {
	switch auth_method_state(method) {
	case "disabled":
		return "disabled"
	case "required":
		return "required"
	}
	if methods_parse(user.Methods)[method] {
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
// would imply an alternative that cannot complete the login. Always non-nil.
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
		// A required factor was checked for availability when it was set;
		// otherwise confirm the credential exists.
		if required[m] || user_method_available(user, m) {
			return true
		}
	}
	return false
}

// user_factor_removal_blocked reports why removing the user's last credential
// for a factor must be refused, or "": "required" (still in the required set,
// un-require it first) or "last" (the only factor that could still sign in).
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
	return ""
}

// user_methods_configure sets one login method to "disabled", "allowed" or
// "required", enforcing operator policy, credential availability and the
// at-least-one-factor rule. Returns "", "invalid", "blocked", "credential" or
// "last".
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
// "credential" or "last". Writes nothing, so a caller configuring several
// methods can check them all before committing any.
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

	// Enabling a credential-backed factor needs the credential present.
	if state != "disabled" && !user_method_available(user, method) {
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
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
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
	user := user_by_uid(partial_user)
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
		if !found {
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

	// Throttle per account right before verification — guessable codes, and
	// holding a partial does not exempt the caller (see account_gate).
	if !account_gate_guard(c, user.UID) {
		return
	}
	verified := false
	defer func() { account_gate_settle(c, user.UID, verified) }()

	// Validate all methods WITHOUT consuming codes first
	// For email, we need to check without deleting; for TOTP, it's stateless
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
				respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
				return
			}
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
		// Still more methods required. Re-emit the full row so peers
		// observe the partial-state progression and can complete the
		// flow if the user lands on a different host for the next
		// factor.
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

// mochi.user.methods.configure(method, state) -> string: set one login
// method's per-user state ("disabled" | "allowed" | "required"). Returns
// "" on success, or an error code ("invalid" | "blocked" | "credential" |
// "last") the calling action maps to a translated message.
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

	// Generate new TOTP key
	domain := ini_string("web", "domain", "localhost")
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

// mochi.user.totp.verify(code): during setup, verifies the code and marks
// TOTP enabled (returns bool). When TOTP is already enabled, this is a
// step-up re-verify: it advances the re-authentication accrual and returns
// the result dict ({"token": ...} or {"remaining": [...]}), or None on a
// bad code.
func api_user_totp_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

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
	if pending != "" && totp.Validate(code, pending) {
		proven = true
		db.exec("update totp set secret=?, verified=1, pending='' where user=?", pending, user.UID)
		audit_authentication_changed(user.Username, "totp_enabled")
		return sl.True, nil
	}

	// When TOTP is already enabled this call is a step-up re-verify, not
	// setup: validate the code and advance the re-authentication accrual,
	// returning the step-up result dict, or None on a bad code.
	if verified == 1 {
		if user_method_disabled(user, "totp") {
			return sl.None, nil
		}
		if !totp_claim(db, user.UID, code, secret) {
			return sl.None, nil
		}
		proven = true
		return reauthentication_result(user, reauthentication_session(t), "totp"), nil
	}

	// An unverified secret sitting in `secret` rather than `pending` is an
	// enrolment that began before the pending column existed. Completing it the
	// old way keeps a user who was mid-setup across the upgrade from having to
	// start again.
	if !totp_claim(db, user.UID, code, secret) {
		return sl.False, nil
	}
	proven = true
	db.exec("update totp set verified=1 where user=?", user.UID)
	audit_authentication_changed(user.Username, "totp_enabled")
	return sl.True, nil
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
	switch user_factor_removal_blocked(user, "totp") {
	case "required":
		return sl_error(fn, "cannot disable the authenticator while it is a required method")
	case "last":
		return sl_error(fn, "cannot disable your only remaining sign-in method")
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
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	// Normalize code (remove dashes, case-sensitive)
	code := strings.ReplaceAll(input.Code, "-", "")

	db := db_open("db/users.db")
	row, _ := db.row("select uid from users where username=?", email_address(input.Username))
	if row == nil {
		// Spend what a known user spends. recovery_code_count comparisons, not one:
		// the loop below runs once per stored code, and the worst case is what an
		// attacker times against.
		for i := 0; i < recovery_code_count; i++ {
			bcrypt.CompareHashAndPassword(recovery_dummy(), []byte(code))
		}
		audit_login_failed(input.Username, rate_limit_client_ip(c), "user_not_found")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}
	user_id, _ := row["uid"].(string)

	// Throttle guessing across all source addresses (see account_gate).
	if !account_gate_guard(c, user_id) {
		return
	}
	verified := false
	defer func() { account_gate_settle(c, user_id, verified) }()

	// Check recovery codes
	rows, _ := db.rows("select id, hash from recovery where user=?", user_id)
	var matched int64 = -1
	for _, row := range rows {
		hash, _ := row["hash"].(string)
		if bcrypt.CompareHashAndPassword([]byte(hash), []byte(code)) == nil {
			matched = row["id"].(int64)
			break
		}
	}

	if matched < 0 {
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
	if user_method_disabled(user, "recovery") {
		audit_login_failed(input.Username, rate_limit_client_ip(c), "recovery_disabled")
		respond_error(c, http.StatusUnauthorized, "invalid_credentials", "errors.invalid_credentials", nil)
		return
	}

	// Delete used code (after suspension check to avoid consuming codes for suspended users)
	db.exec("delete from recovery where id=?", matched)

	// Recovery bypasses all MFA - create full session directly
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

	codes := make([]string, recovery_code_count)
	db := db_open("db/users.db")

	// Delete existing codes
	db.exec("delete from recovery where user=?", user.UID)
	// Tell peers to wipe their existing codes too. The hash="*" sentinel
	// is recognised by the apply path as "delete all for user".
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

	return sl_encode(codes), nil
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
	completed := map[string]bool{method: true}
	partial := ""
	if cookie, err := c.Cookie("login_partial"); err == nil && cookie != "" {
		row, _ := sdb.row("select user, completed from partial where id=? and expires>?", cookie, now())
		if row != nil && row["user"].(string) == user.UID {
			partial = cookie
			for m := range methods_parse(row["completed"].(string)) {
				completed[m] = true
			}
		}
	}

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
