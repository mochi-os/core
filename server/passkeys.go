// Mochi server: Passkey/WebAuthn authentication
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/webauthn"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

var api_user_passkey = sls.FromStringDict(sl.String("mochi.user.passkey"), sl.StringDict{
	"count":  sl.NewBuiltin("mochi.user.passkey.count", api_user_passkey_count),
	"delete": sl.NewBuiltin("mochi.user.passkey.delete", api_user_passkey_delete),
	"list":   sl.NewBuiltin("mochi.user.passkey.list", api_user_passkey_list),
	"rename": sl.NewBuiltin("mochi.user.passkey.rename", api_user_passkey_rename),
	"register": sls.FromStringDict(sl.String("mochi.user.passkey.register"), sl.StringDict{
		"begin":  sl.NewBuiltin("mochi.user.passkey.register.begin", api_user_passkey_register_begin),
		"finish": sl.NewBuiltin("mochi.user.passkey.register.finish", api_user_passkey_register_finish),
	}),
	"verify": sls.FromStringDict(sl.String("mochi.user.passkey.verify"), sl.StringDict{
		"begin":  sl.NewBuiltin("mochi.user.passkey.verify.begin", api_user_passkey_verify_begin),
		"finish": sl.NewBuiltin("mochi.user.passkey.verify.finish", api_user_passkey_verify_finish),
	}),
})

// webauthn_for_origin returns a WebAuthn instance bound to the request's own
// origin, so any address the server is reached at works without a port
// allowlist. Never cached: the client-chosen Host header would grow the cache
// without limit. The Mochi Android client's origins are accepted beside it,
// and Credential Manager lets the client use this site's passkeys because
// assetlinks.json names it (passkey_engine). From 1.20 the client signs only
// for the site of the server it is talking to; clients up to 1.19 sign for any
// site a server hands them, so another server can relay this one's ceremonies
// through them until they update.
//
// Every ceremony gets its instance here, so this is where a host the server
// does not serve is refused (passkey_host_served): the error is then a
// Refusal, which the caller answers as the user's refusal and not as a fault.
// No origin is refused the same way: a builtin called from a thread no request
// started (an event, a service call, a schedule) has no address to run a
// ceremony at. loopback says whether the client is on the server's own machine
// (request_loopback). The site the check judges is the relying party the
// instance is built for, so a ceremony can only run for the site that passed.
func webauthn_for_origin(origin string, loopback bool) (*webauthn.WebAuthn, error) {
	if origin == "" {
		return nil, refuse(http.StatusForbidden, "errors.passkey_host", nil)
	}
	site := webauthn_site(origin)
	if !passkey_host_served(site, loopback) {
		return nil, refuse(http.StatusForbidden, "errors.passkey_host", nil)
	}
	return webauthn_build(origin, site)
}

// webauthn_for_thread is webauthn_for_origin for the request a Starlark
// thread runs for: its origin, and whether its client is on the server's own
// machine, as web_action set them. A thread no request set them on has
// neither, and is refused.
func webauthn_for_thread(t *sl.Thread) (*webauthn.WebAuthn, error) {
	origin, _ := t.Local("origin").(string)
	loopback, _ := t.Local("loopback").(bool)
	return webauthn_for_origin(origin, loopback)
}

// webauthn_host is an origin's host, port and all.
func webauthn_host(origin string) string {
	if i := strings.Index(origin, "://"); i != -1 {
		return origin[i+3:]
	}
	return origin
}

// webauthn_site is the site a ceremony at origin runs for, and so its relying
// party identifier: the origin's host without its port, in lower case, the
// one name a browser gives the site whatever the scheme and port. A host
// written any other way (space around it, a trailing dot, letters IDNA maps
// to others) is no site, "", rather than a second name for one that the check
// would read one way and the ceremony another. Nor is anything that is not a
// host name (an IPv6 address, a %, a wildcard a "*." domain would match): the
// WebAuthn library reads the identifier as a URL, and its failure there is the
// server's fault, not the client's.
func webauthn_site(origin string) string {
	host := webauthn_host(origin)
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	site := strings.ToLower(host)
	if strings.HasPrefix(site, "*.") || !domain_name_valid(site) || domain_normalise(host) != site {
		return ""
	}
	return site
}

// webauthn_build makes the WebAuthn instance for an origin and the site
// (webauthn_site) it is for, served or not. The browser returns only the
// credentials stored under the site, and the origin stays as the client sent
// it, as its ceremony's client data names it.
func webauthn_build(origin string, site string) (*webauthn.WebAuthn, error) {
	instance, err := webauthn.New(&webauthn.Config{
		RPDisplayName: "Mochi",
		RPID:          site,
		RPOrigins:     append([]string{origin}, passkey_android_origins()...),
	})
	if err != nil {
		warn("Failed to initialize WebAuthn for %s: %v", origin, err)
		return nil, fmt.Errorf("webauthn not configured: %w", err)
	}
	return instance, nil
}

// passkey_host_served says whether a passkey ceremony may run for site, as
// webauthn_site gives it, for a client on the server's own machine (loopback)
// or elsewhere. The site is the ceremony's, and an authenticator signs for
// whichever site the page asking names: were every host accepted, the next
// owner of a custom domain that lapsed could point it back at this server, ask
// the user for that site's passkey on their own page, and hand the assertion
// on here to sign in as the user. So only the domains the server routes are
// accepted, and loopback, where a development instance is reached from the
// machine it runs on. A loopback host is served only to a client on that
// machine: from anywhere else it is a Host header naming no machine of the
// client's. A domain is routed as domain_match routes it: verified, or merely
// registered where the operator has switched verification off. Every domain is
// a row in the domains table and none is special, so a server reached by a
// name it has not registered runs no ceremony there.
func passkey_host_served(site string, loopback bool) bool {
	if site == "" {
		return false
	}
	if address := net.ParseIP(site); site == "localhost" || (address != nil && address.IsLoopback()) {
		return loopback
	}
	d := domain_lookup(site)
	return d != nil && (d.Verified == 1 || setting_effective("domains_verification") != "true")
}

// passkey_unavailable answers a sign-in that has no WebAuthn instance: a
// refusal with its own status and label, anything else as the server's fault.
func passkey_unavailable(c *gin.Context, err error) {
	var refusal *Refusal
	if errors.As(err, &refusal) {
		respond_error(c, refusal.Status, strings.TrimPrefix(refusal.Key, "errors."), refusal.Key, refusal.Args)
		return
	}
	respond_error(c, http.StatusInternalServerError, "webauthn_not_configured", "errors.webauthn_not_configured", nil)
}

// passkey_android is the Mochi Android client as Credential Manager knows it:
// its package, and the SHA-256 of each certificate its releases are signed
// with (the one clients/android/Makefile's sign checks for). A list, so a new
// signing key can be added beside the old one and the old one dropped later.
var passkey_android = struct {
	application  string
	certificates []string
}{"org.mochios.mochi", []string{"16df6a4b9522923cca3b06ce0dffdb377a59d38a9ea8cb50d60c51ca5b89dc8b"}}

// passkey_android_origins are the origins the Android client's ceremonies
// carry: android:apk-key-hash: and a certificate's SHA-256 in unpadded
// base64url, one for each certificate.
func passkey_android_origins() []string {
	origins := make([]string, len(passkey_android.certificates))
	for i, certificate := range passkey_android.certificates {
		digest, _ := hex.DecodeString(certificate)
		origins[i] = "android:apk-key-hash:" + base64.RawURLEncoding.EncodeToString(digest)
	}
	return origins
}

// passkey_android_fingerprints are the certificates' SHA-256 as
// assetlinks.json writes them: upper-case hex bytes joined by colons.
func passkey_android_fingerprints() []string {
	fingerprints := make([]string, len(passkey_android.certificates))
	for i, certificate := range passkey_android.certificates {
		digest, _ := hex.DecodeString(certificate)
		parts := make([]string, len(digest))
		for j, b := range digest {
			parts[j] = fmt.Sprintf("%02X", b)
		}
		fingerprints[i] = strings.Join(parts, ":")
	}
	return fingerprints
}

// passkey_engine answers GET and HEAD for /.well-known/assetlinks.json on
// every address the server is reached at, saying the Android client may use
// the site's passkeys (get_login_creds) and nothing more: no handle_all_urls,
// so the site's links still open in the browser. Any other method, or a path
// below it, is not found.
func passkey_engine() *engine {
	return &engine{
		name:     "passkeys",
		prefixes: []string{"/.well-known/assetlinks.json"},
		handler: func(c *gin.Context) bool {
			method := c.Request.Method
			if c.Request.URL.Path != "/.well-known/assetlinks.json" || (method != http.MethodGet && method != http.MethodHead) {
				respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
				return true
			}
			c.JSON(http.StatusOK, []gin.H{{
				"relation": []string{"delegate_permission/common.get_login_creds"},
				"target": gin.H{
					"namespace":                "android_app",
					"package_name":             passkey_android.application,
					"sha256_cert_fingerprints": passkey_android_fingerprints(),
				},
			}})
			return true
		},
	}
}

// request_origin returns the full origin string ("scheme://host[:port]")
// for the incoming request. Scheme is "https" when TLS is terminated at
// this server, otherwise "http"; the operator's reverse proxy (if any)
// must terminate TLS and rewrite Host before forwarding.
func request_origin(c *gin.Context) string {
	scheme := "http"
	if c.Request.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + c.Request.Host
}

// request_loopback says whether the client is on the server's own machine: its
// direct connection comes from a loopback address and no proxy says it carried
// the request. A reverse proxy on the same machine connects from loopback for
// every client, so a request bearing one of proxy_headers is never loopback,
// whatever the header holds: a client can send a header empty, and a proxy
// that appends its own line leaves that empty one first. No header can make a
// request loopback, as none moves rate_limit_client_ip. A hop that keeps the
// source address hidden and adds no such header (a TCP multiplexer, a tunnel,
// a proxy configured to add none) still makes every client look like this one.
func request_loopback(c *gin.Context) bool {
	address := net.ParseIP(c.RemoteIP())
	if address == nil || !address.IsLoopback() {
		return false
	}
	for _, header := range proxy_headers {
		if len(c.Request.Header.Values(header)) > 0 {
			return false
		}
	}
	return true
}

// proxy_headers are the headers a reverse proxy or a CDN in front of one adds
// to say it carried a request.
var proxy_headers = []string{"X-Forwarded-For", "X-Real-IP", "Forwarded", "X-Forwarded-Host", "X-Forwarded-Proto", "Via", "CF-Connecting-IP", "True-Client-IP"}

// WebAuthnUser adapts User for the go-webauthn library
type WebAuthnUser struct {
	user *User
}

// WebAuthnID returns the user UID as bytes
func (u *WebAuthnUser) WebAuthnID() []byte {
	return []byte(u.user.UID)
}

// WebAuthnName returns the username (email)
func (u *WebAuthnUser) WebAuthnName() string {
	return u.user.Username
}

// WebAuthnDisplayName returns the user's display name
func (u *WebAuthnUser) WebAuthnDisplayName() string {
	if u.user.Identity != nil && u.user.Identity.Name != "" {
		return u.user.Identity.Name
	}
	return u.user.Username
}

// WebAuthnCredentials returns all credentials for this user
func (u *WebAuthnUser) WebAuthnCredentials() []webauthn.Credential {
	db := db_open("db/users.db")
	rows, _ := db.rows("select id, public_key, sign_count, transports, backup_eligible, backup_state from credentials where user=?", u.user.UID)

	var creds []webauthn.Credential
	for _, row := range rows {
		transports := []protocol.AuthenticatorTransport{}
		if t, ok := row["transports"].(string); ok && t != "" {
			for _, tr := range strings.Split(t, ",") {
				transports = append(transports, protocol.AuthenticatorTransport(tr))
			}
		}

		// Handle blob fields that may come back as string or []byte
		var id, public_key []byte
		switch v := row["id"].(type) {
		case []byte:
			id = v
		case string:
			id = []byte(v)
		}
		switch v := row["public_key"].(type) {
		case []byte:
			public_key = v
		case string:
			public_key = []byte(v)
		}

		creds = append(creds, webauthn.Credential{
			ID:              id,
			PublicKey:       public_key,
			AttestationType: "none",
			Transport:       transports,
			Flags: webauthn.CredentialFlags{
				BackupEligible: row["backup_eligible"].(int64) != 0,
				BackupState:    row["backup_state"].(int64) != 0,
			},
			Authenticator: webauthn.Authenticator{
				SignCount: uint32(row["sign_count"].(int64)),
			},
		})
	}
	return creds
}

// passkey_lasts returns last-used by credential id (as string of bytes) for
// every passkey registered to this user. Unknown credentials map to 0.
func passkey_lasts(user_id string) map[string]int64 {
	out := map[string]int64{}
	rows, err := db_open("db/sessions.db").rows("select credential, last from passkeys where user=?", user_id)
	if err != nil {
		return out
	}
	for _, r := range rows {
		var key []byte
		switch v := r["credential"].(type) {
		case []byte:
			key = v
		case string:
			key = []byte(v)
		}
		last, _ := r["last"].(int64)
		out[string(key)] = last
	}
	return out
}

// ============================================================================
// System Endpoints (unauthenticated login flows)
// ============================================================================

// POST /_/auth/passkey/begin - Start discoverable login
func web_passkey_login_begin(c *gin.Context) {
	wa, err := webauthn_for_origin(request_origin(c), request_loopback(c))
	if err != nil {
		passkey_unavailable(c, err)
		return
	}

	if !auth_method_allowed("passkey") {
		respond_error(c, http.StatusForbidden, "passkey_disabled", "errors.passkey_disabled", nil)
		return
	}

	options, session, err := wa.BeginDiscoverableLogin()
	if err != nil {
		respond_error(c, http.StatusInternalServerError, "webauthn_error", "errors.webauthn_error", nil)
		return
	}

	// Store ceremony session
	ceremony := random_alphanumeric(32)
	data, _ := json.Marshal(session)
	db := db_open("db/sessions.db")
	db.exec("insert into ceremonies (id, type, challenge, data, expires) values (?, 'login', ?, ?, ?)",
		ceremony, session.Challenge, string(data), now()+300)

	c.JSON(http.StatusOK, gin.H{
		"options":  options.Response,
		"ceremony": ceremony,
	})
}

// POST /_/auth/passkey/finish - Complete discoverable login
func web_passkey_login_finish(c *gin.Context) {
	wa, err := webauthn_for_origin(request_origin(c), request_loopback(c))
	if err != nil {
		passkey_unavailable(c, err)
		return
	}

	if !auth_method_allowed("passkey") {
		respond_error(c, http.StatusForbidden, "passkey_disabled", "errors.passkey_disabled", nil)
		return
	}

	// Read raw body first since we need to parse it twice
	body, err := c.GetRawData()
	if err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	// Extract ceremony from request
	var input struct {
		Ceremony string `json:"ceremony"`
		Network  string `json:"network"`
		Proof    string `json:"proof"`
	}
	if err := json.Unmarshal(body, &input); err != nil || input.Ceremony == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	if !network_login_carry(c, input.Network, input.Proof) {
		return
	}

	// Take the ceremony session, used once
	row, err := ceremony_take("data", "id=? and type='login'", input.Ceremony)
	if err != nil {
		warn("Passkey login ceremony not read: %v", err)
		respond_error(c, http.StatusInternalServerError, "webauthn_error", "errors.webauthn_error", nil)
		return
	}
	if row == nil {
		respond_error(c, http.StatusBadRequest, "ceremony_expired", "errors.ceremony_expired", nil)
		return
	}

	var session webauthn.SessionData
	if err := json.Unmarshal([]byte(row["data"].(string)), &session); err != nil {
		warn("Passkey login ceremony not decoded: %v", err)
		respond_error(c, http.StatusInternalServerError, "webauthn_error", "errors.webauthn_error", nil)
		return
	}

	// Parse the credential response from the request body
	parsed, err := protocol.ParseCredentialRequestResponseBody(strings.NewReader(string(body)))
	if err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_credential", "errors.invalid_credential", nil)
		return
	}

	// Handler to find user from credential
	handler := func(raw_i_d, user_handle []byte) (webauthn.User, error) {
		user := user_by_uid(string(user_handle))
		if user == nil {
			return nil, errors.New("user not found")
		}
		return &WebAuthnUser{user: user}, nil
	}

	credential, err := wa.ValidateDiscoverableLogin(handler, session, parsed)
	if err != nil {
		info("Passkey login failed: %v", err)
		respond_error(c, http.StatusUnauthorized, "authentication_failed", "errors.authentication_failed", nil)
		return
	}

	// Find user from credential first (we need the user id for the passkeys
	// upsert below, and an unknown credential should short-circuit anyway).
	users := db_open("db/users.db")
	row, _ = users.row("select user from credentials where id=?", credential.ID)
	if row == nil {
		respond_error(c, http.StatusUnauthorized, "credential_not_found", "errors.credential_not_found", nil)
		return
	}
	credential_user := row["user"].(string)
	user := user_by_uid(credential_user)
	if user == nil {
		if user_suspended(credential_user) {
			respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
			return
		}
		respond_error(c, http.StatusUnauthorized, "user_not_found", "errors.user_not_found", nil)
		return
	}

	// Refuse if the user has turned passkeys off as a login factor.
	if !user_method_allowed(user, "passkey") {
		audit_login_failed(user.Username, rate_limit_client_ip(c), "passkey_disabled")
		respond_error(c, http.StatusUnauthorized, "authentication_failed", "errors.authentication_failed", nil)
		return
	}

	// Record the assertion: sign-count replay state and cosmetic last-used.
	// Shared with step-up re-auth; creates no session.
	passkey_credential_finalize(user, credential, rate_limit_client_ip(c))

	// Check for remaining MFA methods, folding this factor into any pending
	// partial — a passkey completed from the /codes page continues the
	// sequence begun by another factor instead of starting over.
	partial, remaining := partial_continue(c, user, "passkey")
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

	// Create full session
	auth_complete_login(c, user)
}

// passkey_clone_anomaly is the audit reason for an assertion whose signature
// counter did not advance.
const passkey_clone_anomaly = "passkey_clone_warning"

// passkey_credential_finalize records a just-validated assertion: the
// sign-count update (users.db) and the last-used upsert (sessions.db). Creates
// no session. address is "" on the step-up path, where no client address is in
// scope.
func passkey_credential_finalize(user *User, credential *webauthn.Credential, address string) {
	// Recorded rather than refused: a backup-eligible credential is synced across
	// devices on purpose and its counter is not dependable across them, so
	// refusing would lock the user out of their own account on a false positive.
	if credential.Authenticator.CloneWarning {
		audit_session_anomaly(user.Username, address, passkey_clone_anomaly)
		warn("Passkey signature counter for user %q did not advance: the authenticator may be cloned, or may be malfunctioning", user.Username)
		// The stored counter stands. UpdateCounter leaves SignCount alone when
		// it raises the warning, so writing it back is a no-op today - but the
		// invariant being protected is that this column never moves backwards,
		// and stating it here does not depend on that staying true.
	} else {
		db_open("db/users.db").exec("update credentials set sign_count=? where id=?",
			credential.Authenticator.SignCount, credential.ID)
	}
	db_open("db/sessions.db").exec("insert into passkeys (credential, user, last) values (?, ?, ?) on conflict(credential) do update set last=excluded.last",
		credential.ID, user.UID, now())
}

// ============================================================================
// Starlark APIs (authenticated passkey management)
// ============================================================================

// mochi.user.passkey.verify.begin() -> dict: start a passkey assertion for
// step-up re-authentication of the current (known) user. Mirrors
// register.begin but uses a non-discoverable BeginLogin scoped to this
// user's credentials, and a 'reauthentication' ceremony.
func api_user_passkey_verify_begin(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/sign"); err != nil {
		return sl_error(fn, "%v", err)
	}

	wa, err := webauthn_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	if !auth_method_allowed("passkey") {
		return sl_error(fn, "passkey disabled")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	wu := &WebAuthnUser{user: user}
	options, session, err := wa.BeginLogin(wu)
	if err != nil {
		return sl_error(fn, "webauthn error: %v", err)
	}

	ceremony := random_alphanumeric(32)
	data, _ := json.Marshal(session)
	db := db_open("db/sessions.db")
	db.exec("insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'reauthentication', ?, ?, ?, ?)",
		ceremony, user.UID, session.Challenge, string(data), now()+300)

	return sl_encode(map[string]any{
		"options":  options.Response,
		"ceremony": ceremony,
	}), nil
}

// mochi.user.passkey.verify.finish(ceremony, assertion) -> dict | None:
// complete a step-up passkey assertion. Returns the re-authentication result
// ({"token": ...} or {"remaining": [...]}), or None if the assertion fails
// (the action maps None to a translated error). An expired ceremony or an
// assertion that does not parse is refused with a 400. Creates no session.
func api_user_passkey_verify_finish(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/sign"); err != nil {
		return sl_error(fn, "%v", err)
	}

	wa, err := webauthn_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// A passkey the operator or the user has turned off as a login factor
	// cannot be used for step-up either.
	if !user_method_allowed(user, "passkey") {
		return sl.None, nil
	}

	if len(args) < 2 {
		return sl_error(fn, "syntax: <ceremony: string>, <assertion: dict>")
	}
	ceremony, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid ceremony")
	}

	var assertion_json string
	switch a := args[1].(type) {
	case sl.String:
		assertion_json = string(a)
	case *sl.Dict:
		body, err := starlark_to_json(a)
		if err != nil {
			return sl_error(fn, "invalid assertion format")
		}
		assertion_json = string(body)
	default:
		return sl_error(fn, "invalid assertion")
	}

	row, err := ceremony_take("data", "id=? and type='reauthentication' and user=?", ceremony, user.UID)
	if err != nil {
		return sl_error(fn, "ceremony not read: %v", err)
	}
	if row == nil {
		// Left open past its five minutes, or already used: the user tries
		// again, and nothing broke.
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.reauthentication_required", nil))
	}

	var session webauthn.SessionData
	if err := json.Unmarshal([]byte(row["data"].(string)), &session); err != nil {
		return sl_error(fn, "ceremony not decoded: %v", err)
	}

	parsed, err := protocol.ParseCredentialRequestResponseBody(strings.NewReader(assertion_json))
	if err != nil {
		info("Passkey step-up refused: %v", err)
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.invalid_credential", nil))
	}

	wu := &WebAuthnUser{user: user}
	credential, err := wa.ValidateLogin(wu, session, parsed)
	if err != nil {
		info("Passkey step-up failed: %v", err)
		return sl.None, nil
	}
	passkey_credential_finalize(user, credential, "")

	return reauthentication_result(user, reauthentication_session(t), "passkey"), nil
}

// mochi.user.passkey.list() -> list: List user's passkeys
func api_user_passkey_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/users.db")
	rows, err := db.rows("select id, name, transports, created from credentials where user=? order by created desc", user.UID)
	if err != nil {
		return sl_error(fn, "database error")
	}

	lasts := passkey_lasts(user.UID)

	// Convert blob IDs to base64 for Starlark
	credentials := make([]map[string]any, len(rows))
	for i, row := range rows {
		// Handle ID as either []byte or string (SQLite driver may return either)
		var id_bytes []byte
		switch id := row["id"].(type) {
		case []byte:
			id_bytes = id
		case string:
			id_bytes = []byte(id)
		}
		credentials[i] = map[string]any{
			"id":         base64.URLEncoding.EncodeToString(id_bytes),
			"name":       row["name"],
			"transports": row["transports"],
			"created":    row["created"],
			"last_used":  lasts[string(id_bytes)],
		}
	}

	return sl_encode(credentials), nil
}

// mochi.user.passkey.count() -> int: Count user's passkeys
func api_user_passkey_count(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	db := db_open("db/users.db")
	row, _ := db.row("select count(*) as count from credentials where user=?", user.UID)
	if row == nil {
		return sl.MakeInt(0), nil
	}
	return sl.MakeInt(int(row["count"].(int64))), nil
}

// mochi.user.passkey.register.begin() -> dict: Start passkey registration
func api_user_passkey_register_begin(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	wa, err := webauthn_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	if !auth_method_allowed("passkey") {
		return sl_error(fn, "passkey disabled")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	wu := &WebAuthnUser{user: user}
	options, session, err := wa.BeginRegistration(wu,
		webauthn.WithResidentKeyRequirement(protocol.ResidentKeyRequirementRequired),
	)
	if err != nil {
		return sl_error(fn, "webauthn error: %v", err)
	}

	// Store ceremony session
	ceremony := random_alphanumeric(32)
	data, _ := json.Marshal(session)
	db := db_open("db/sessions.db")
	db.exec("insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'register', ?, ?, ?, ?)",
		ceremony, user.UID, session.Challenge, string(data), now()+300)

	return sl_encode(map[string]any{
		"options":  options.Response,
		"ceremony": ceremony,
	}), nil
}

// mochi.user.passkey.register.finish(ceremony, credential, name?) -> dict | None: Complete registration; None when the credential is refused, a 400 refusal when the ceremony has expired or the credential does not parse
func api_user_passkey_register_finish(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	wa, err := webauthn_for_thread(t)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	if !auth_method_allowed("passkey") {
		return sl_error(fn, "passkey disabled")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if len(args) < 2 {
		return sl_error(fn, "syntax: <ceremony: string>, <credential: dict>, [name: string]")
	}

	ceremony, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid ceremony")
	}

	// The credential can be a JSON string or a Starlark dict
	var credential_json string
	switch credential := args[1].(type) {
	case sl.String:
		credential_json = string(credential)
	case *sl.Dict:
		body, err := starlark_to_json(credential)
		if err != nil {
			return sl_error(fn, "invalid credential format")
		}
		credential_json = string(body)
	default:
		return sl_error(fn, "invalid credential")
	}

	name := ""
	if len(args) > 2 {
		name, _ = sl.AsString(args[2])
	}

	// Take the ceremony session, used once
	row, err := ceremony_take("data", "id=? and type='register' and user=?", ceremony, user.UID)
	if err != nil {
		return sl_error(fn, "ceremony not read: %v", err)
	}
	if row == nil {
		// Left open past its five minutes, or already used: the user tries
		// again, and nothing broke.
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.passkey_expired", nil))
	}

	var session webauthn.SessionData
	if err := json.Unmarshal([]byte(row["data"].(string)), &session); err != nil {
		return sl_error(fn, "ceremony not decoded: %v", err)
	}

	// Parse the credential response
	parsed, err := protocol.ParseCredentialCreationResponseBody(strings.NewReader(credential_json))
	if err != nil {
		info("Passkey registration refused: %v", err)
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.invalid_credential", nil))
	}

	wu := &WebAuthnUser{user: user}
	credential, err := wa.CreateCredential(wu, session, parsed)
	if err != nil {
		// What the client sent does not verify: a refusal, as a step-up's
		// is, and no fault of the server's.
		info("Passkey registration refused: %v", err)
		return sl.None, nil
	}

	// Build transports string
	transports := ""
	for i, tr := range credential.Transport {
		if i > 0 {
			transports += ","
		}
		transports += string(tr)
	}

	// Default name if not provided
	if name == "" {
		name = "Passkey"
	}

	// Store credential + sign count (replay-prevention state) in users.db so
	// it survives sessions.db corruption. The cosmetic last-used row goes to
	// sessions.db, populated lazily on first assertion.
	users := db_open("db/users.db")
	created := now()
	users.exec(`insert into credentials (id, user, public_key, sign_count, name, transports, backup_eligible, backup_state, created)
             values (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		credential.ID, user.UID, credential.PublicKey,
		credential.Authenticator.SignCount, name, transports,
		credential.Flags.BackupEligible, credential.Flags.BackupState, created)
	db_open("db/sessions.db").exec("insert into passkeys (credential, user, last) values (?, ?, 0)",
		credential.ID, user.UID)

	audit_authentication_changed(user.Username, "passkey_registered")
	return sl_encode(map[string]any{"status": "ok", "name": name}), nil
}

// mochi.user.passkey.rename(id, name) -> bool: Rename a passkey
func api_user_passkey_rename(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <id: string>, <name: string>")
	}

	encoded, ok := sl.AsString(args[0])
	if !ok || encoded == "" {
		return sl_error(fn, "invalid id")
	}

	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid name")
	}

	id, err := base64.URLEncoding.DecodeString(encoded)
	if err != nil {
		return sl_error(fn, "invalid id encoding")
	}

	db := db_open("db/users.db")
	exists, _ := db.exists("select id from credentials where id=? and user=?", id, user.UID)
	if !exists {
		return sl_error(fn, "credential not found")
	}

	db.exec("update credentials set name=? where id=? and user=?", name, id, user.UID)
	return sl.True, nil
}

// mochi.user.passkey.delete(id) -> bool: Delete a passkey
func api_user_passkey_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	encoded, ok := sl.AsString(args[0])
	if !ok || encoded == "" {
		return sl_error(fn, "invalid id")
	}

	id, err := base64.URLEncoding.DecodeString(encoded)
	if err != nil {
		return sl_error(fn, "invalid id encoding")
	}

	db := db_open("db/users.db")

	// Refuse if deleting the last passkey would leave no way to sign in.
	row, _ := db.row("select count(*) as count from credentials where user=?", user.UID)
	if row != nil && row["count"].(int64) <= 1 {
		if refusal := user_factor_removal_refusal(user, "passkey"); refusal != nil {
			return sl_error(fn, "%v", refusal)
		}
	}

	exists, _ := db.exists("select id from credentials where id=? and user=?", id, user.UID)
	if !exists {
		return sl_error(fn, "%v", refuse(http.StatusNotFound, "errors.credential_not_found", nil))
	}

	db.exec("delete from credentials where id=? and user=?", id, user.UID)
	db_open("db/sessions.db").exec("delete from passkeys where credential=?", id)
	audit_authentication_changed(user.Username, "passkey_deleted")
	return sl.True, nil
}

// ============================================================================
// Helper functions
// ============================================================================

// starlark_to_json converts a Starlark dict to JSON bytes
func starlark_to_json(v sl.Value) ([]byte, error) {
	switch x := v.(type) {
	case *sl.Dict:
		m := make(map[string]any)
		for _, item := range x.Items() {
			key, _ := sl.AsString(item[0])
			val, err := starlark_to_go(item[1])
			if err != nil {
				return nil, err
			}
			m[key] = val
		}
		return json.Marshal(m)
	default:
		return nil, fmt.Errorf("expected dict, got %s", v.Type())
	}
}

// starlark_to_go converts a Starlark value to a Go value
func starlark_to_go(v sl.Value) (any, error) {
	switch x := v.(type) {
	case sl.NoneType:
		return nil, nil
	case sl.Bool:
		return bool(x), nil
	case sl.Int:
		i, _ := x.Int64()
		return i, nil
	case sl.Float:
		return float64(x), nil
	case sl.String:
		return string(x), nil
	case *sl.List:
		arr := make([]any, x.Len())
		for i := 0; i < x.Len(); i++ {
			val, err := starlark_to_go(x.Index(i))
			if err != nil {
				return nil, err
			}
			arr[i] = val
		}
		return arr, nil
	case *sl.Dict:
		m := make(map[string]any)
		for _, item := range x.Items() {
			key, _ := sl.AsString(item[0])
			val, err := starlark_to_go(item[1])
			if err != nil {
				return nil, err
			}
			m[key] = val
		}
		return m, nil
	default:
		return nil, fmt.Errorf("unsupported type: %s", v.Type())
	}
}
