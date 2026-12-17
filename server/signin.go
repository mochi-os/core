// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: Sign-in for other clients
//
// The OAuth server the Mastodon, Matrix and Bluesky client interfaces share.
// A client is known by a registration (a Mastodon app at /api/v1/apps, a
// Matrix client at /oauth/register) or, on the AT Protocol, by the document
// its id names, which core fetches. It asks for a sign-in at /oauth/authorize,
// directly or after pushing the request at /oauth/par; core checks the request
// and sends the browser to the consent page in the login app, which reads the
// request through mochi.oauth.request and answers through mochi.oauth.grant or
// refuse, naming the account the client signs in to. The code the browser
// carries back is exchanged at /oauth/token for a token of a new kind in the
// token store, bound to the client and the account, with a refresh token where
// the network's clients expect one and bound to the client's key where the
// protocol demands proof of possession (DPoP). /oauth/revoke ends one. The
// engines of each network check these tokens with signin_validate.
//
// Beside the sign-in, the two things the other protocols need to let their
// clients in: a minted token typed as a password where a protocol insists on
// one (decision 7), one per device, checked with password_check; and the
// numbers Lemmy clients want for every item (decision 8), kept per user by
// number_for and number_identifier.

package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"mellium.im/sasl"
)

// The token kinds the store holds beside an app's own: a sign-in by another
// client, and a minted password for a protocol that insists on one.
const token_signin = "signin"
const token_password = "password"

// signin_consent_lifetime is how long a pending request waits for the user;
// signin_code_lifetime how long a code may be exchanged; signin_push_lifetime
// how long a pushed request may be taken up; signin_proof_window how old a
// DPoP proof may be. Variables so tests can lower them.
var signin_consent_lifetime int64 = 600
var signin_code_lifetime int64 = 60
var signin_push_lifetime int64 = 90
var signin_proof_window int64 = 300

// signin_access_lifetime is how long an access token lasts on a network whose
// clients refresh: Matrix and Bluesky. Mastodon clients expect a token that
// lasts, and get one.
var signin_access_lifetime int64 = 3600

// signin_refresh_lifetime is how long a refresh token lasts unused.
var signin_refresh_lifetime int64 = 90 * 86400

// A client is one party that signs users in: registered on this server, or
// described by the document its id names.
type signin_client struct {
	ID        string   `json:"id"`
	Secret    string   `json:"-"`
	Name      string   `json:"name"`
	Website   string   `json:"website"`
	Redirects []string `json:"redirects"`
	Scopes    string   `json:"scopes"`
	Network   string   `json:"network"`
	// Method is how the client authenticates at the token endpoint: "none"
	// for a public client, "secret" for a registered one with a secret,
	// "key" for one that signs an assertion with a key its document names.
	Method string `json:"method"`
	// Keys is the client's JWK set, or where to fetch it, for "key".
	Keys    any    `json:"keys,omitempty"`
	KeysURL string `json:"keys_url,omitempty"`
	// Proof says the client's tokens are bound to its DPoP key.
	Proof bool `json:"proof"`
}

// A request is a pending sign-in: what the client asked for, waiting for the
// user's answer on the consent page, or pushed and waiting to be taken up.
type signin_request struct {
	ID        string `json:"id"`
	Client    string `json:"client"`
	Redirect  string `json:"redirect"`
	Scope     string `json:"scope"`
	State     string `json:"state"`
	Challenge string `json:"challenge"`
	Hint      string `json:"hint"`
	Network   string `json:"network"`
	Issuer    string `json:"issuer"`
	Key       string `json:"key"`   // the DPoP key's thumbprint the tokens bind to
	Nonce     string `json:"nonce"` // an OpenID nonce, echoed where asked
	Mode      string `json:"mode"`  // "fragment" to answer in the redirect's fragment, else its query
	Pushed    bool   `json:"pushed"`
}

var api_oauth = sls.FromStringDict(sl.String("mochi.oauth"), sl.StringDict{
	"approve": sl.NewBuiltin("mochi.oauth.approve", api_oauth_approve),
	"grant":   sl.NewBuiltin("mochi.oauth.grant", api_oauth_grant),
	"refuse":  sl.NewBuiltin("mochi.oauth.refuse", api_oauth_refuse),
	"request": sl.NewBuiltin("mochi.oauth.request", api_oauth_request),
})

// === The engine ===

// signin_engine answers the sign-in server's paths: the server's documents,
// registration, the pushed request, the authorisation, the token and the
// revocation endpoints. Open to browsers from anywhere, since the clients are
// often web pages; nothing here takes the session cookie. Served on each
// verified domain of the server's (signin_issuer).
func signin_engine() *engine {
	return &engine{
		name:     "signin",
		prefixes: []string{"/oauth/", "/.well-known/oauth-authorization-server", "/.well-known/oauth-protected-resource", "/api/v1/apps"},
		handler:  signin_route,
	}
}

// signin_networks are the networks whose clients sign in here; XMPP's sign
// in by password (mochi.account.password).
var signin_networks = []string{"fediverse", "bluesky", "matrix"}

// signin_route dispatches one request.
func signin_route(c *gin.Context) bool {
	path, method := c.Request.URL.Path, c.Request.Method
	// Off a verified domain nothing is answered, a preflight neither, and
	// nothing while every network signed in to here is switched off, as no
	// client could sign in to anything, but for revocation, so a client can
	// still sign out. Registering a Mastodon app is Mastodon's, and is not
	// found while the fediverse is switched off, as the rest of its API is not.
	if signin_issuer(c) == "" ||
		(path != "/oauth/revoke" && !slices.ContainsFunc(signin_networks, network_enabled)) ||
		(strings.HasPrefix(path, "/api/v1/apps") && !network_enabled("fediverse")) {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return true
	}
	c.Header("Access-Control-Allow-Origin", "*")
	c.Header("Access-Control-Expose-Headers", "DPoP-Nonce, WWW-Authenticate")
	if method == "OPTIONS" {
		c.Header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, DPoP")
		c.Header("Access-Control-Max-Age", "86400")
		c.AbortWithStatus(http.StatusNoContent)
		return true
	}
	switch {
	case path == "/.well-known/oauth-authorization-server" && method == "GET":
		signin_metadata(c)
	case path == "/.well-known/oauth-protected-resource" && method == "GET":
		c.JSON(http.StatusOK, map[string]any{
			"resource":                 signin_issuer(c),
			"authorization_servers":    []string{signin_issuer(c)},
			"scopes_supported":         signin_scopes,
			"bearer_methods_supported": []string{"header"},
		})
	case path == "/api/v1/apps" && method == "POST":
		signin_register_mastodon(c)
	case path == "/api/v1/apps/verify_credentials" && method == "GET":
		signin_app_credentials(c)
	case path == "/oauth/register" && method == "POST":
		signin_register(c)
	case path == "/oauth/par" && method == "POST":
		signin_push(c)
	case path == "/oauth/authorize" && (method == "GET" || method == "POST"):
		signin_authorize(c)
	case path == "/oauth/token" && method == "POST":
		signin_json(c)
		signin_token(c)
	case path == "/oauth/revoke" && method == "POST":
		signin_json(c)
		signin_revoke(c)
	default:
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
	}
	return true
}

// signin_json takes a JSON body at the token and revocation endpoints as the
// form it stands for. Mastodon reads either there, and some of its clients
// send JSON: Elk's token request does.
func signin_json(c *gin.Context) {
	if !strings.HasPrefix(c.ContentType(), "application/json") {
		return
	}
	raw, _ := c.GetRawData()
	var fields map[string]any
	if json.Unmarshal(raw, &fields) != nil {
		return
	}
	// Every field these endpoints read is text.
	form := url.Values{}
	for key, value := range fields {
		if text, ok := value.(string); ok {
			form.Set(key, text)
		}
	}
	c.Request.PostForm = form
}

// signin_scopes are the scopes the networks' clients ask for, listed for them.
var signin_scopes = []string{
	"read", "write", "follow", "push", "profile",
	"atproto", "transition:generic", "transition:chat.bsky", "transition:email",
	"urn:matrix:org.matrix.msc2967.client:api:*", "urn:matrix:client:api:*",
}

// signin_issuer is the sign-in server's identity for a request: HTTPS on the
// host the request came by, when that host is a verified domain of the
// server's; empty for any other host, which the server does not sign in for. Tests may use a plain scheme. The host is read as
// where a token is taken (signin_here) reads it, its port apart and written
// as the transport writes it (url_host), so that a host with a trailing dot
// is the same issuer as the one without, and a proof made for either names
// it in full.
func signin_issuer(c *gin.Context) string {
	bare, port := c.Request.Host, ""
	if h, p, err := net.SplitHostPort(bare); err == nil {
		bare, port = h, p
	}
	bare = url_host(bare)
	host := bare
	if port != "" {
		host = net.JoinHostPort(bare, port)
	}
	known := false
	for _, d := range domain_list() {
		if d.Domain == bare && d.Verified != 0 {
			known = true
		}
	}
	if !known || bare == "" {
		return ""
	}
	return strings.TrimSuffix(network_scheme, "://") + "://" + host
}

// === Domains ===
//
// One server signs in for every domain it serves accounts on, and shows no
// one which domains it serves together: a client, a request or a code given
// through one domain is unknown on any other, a token is taken only where its
// account's apps reach it, and each domain has its own DPoP nonce and its own
// count of registrations.

// signin_seal_length is how long the seal on a bound identifier is.
const signin_seal_length = 20

// signin_bound makes an identifier given through an issuer: random, and
// sealed with a keyed hash of the issuer and the random part, so another
// issuer refuses it before looking for it, as it refuses one never given.
func signin_bound(issuer string) string {
	random := random_alphanumeric(24)
	return random + signin_seal(issuer, random)
}

// signin_bound_by says whether an identifier was given through an issuer.
func signin_bound_by(id string, issuer string) bool {
	if issuer == "" || len(id) <= signin_seal_length {
		return false
	}
	cut := len(id) - signin_seal_length
	return hmac.Equal([]byte(id[cut:]), []byte(signin_seal(issuer, id[:cut])))
}

// signin_seal is the seal on an identifier's random part for an issuer.
func signin_seal(issuer string, random string) string {
	mac := hmac.New(sha256.New, []byte(networks_key("signin-issuer", key_p256)))
	mac.Write([]byte(issuer + "\n" + random))
	return hex.EncodeToString(mac.Sum(nil))[:signin_seal_length]
}

// account_reached is the host an app reaches a hosted account at
// (signin_reached).
func account_reached(row map[string]any) string {
	domain, _ := account_data(row)["domain"].(string)
	return signin_reached(fmt.Sprint(row["type"]), domain)
}

// signin_reached is the host an app reaches an account on a network and a
// domain at, without a port and as the transport writes it (url_host): the
// domain, or for a Bluesky account the host of its data server
// (atproto_endpoint), which development may move. "" for no domain.
func signin_reached(network string, domain string) string {
	if domain == "" {
		return ""
	}
	if network == "bluesky" {
		u, err := url.Parse(atproto_endpoint(domain))
		if err != nil {
			return ""
		}
		domain = u.Host
	}
	if host, _, err := net.SplitHostPort(domain); err == nil {
		domain = host
	}
	return url_host(domain)
}

// signin_arrived says whether a request arrived where an app reaches a hosted
// account (account_reached). The client interfaces take an account's
// password or token only there, as its apps reach it nowhere else, and
// refuse it elsewhere as they refuse one never given.
func signin_arrived(c *gin.Context, row map[string]any) bool {
	return signin_here(c, account_reached(row))
}

// signin_here says whether a request arrived at a host signin_reached gave.
func signin_here(c *gin.Context, reached string) bool {
	return reached != "" && reached == url_host(activitypub_host(c))
}

// signin_issued says whether a hosted account is reached at an issuer's host
// (account_reached), so that a sign-in through the issuer may be to it.
func signin_issued(issuer string, row map[string]any) bool {
	u, err := url.Parse(issuer)
	reached := account_reached(row)
	return err == nil && reached != "" && reached == url_host(u.Hostname())
}

// signin_token_arrived says whether a request may use a sign-in, by the user
// and the account it was made for, where it arrived (signin_arrived). The
// account is read from the actors every hosted account is recorded in
// (actor_register), not from the user's files, which a restore may be
// replacing.
func signin_token_arrived(c *gin.Context, uid string, account string) bool {
	arrived, _ := signin_token_arrived_read(c, uid, account)
	return arrived
}

// signin_token_arrived_read is signin_token_arrived telling a read that failed
// from an account not reached where the request arrived, for a refresh or a
// revocation, which a read that fails asks to come back (signin_busy) rather
// than refuses or answers done.
func signin_token_arrived_read(c *gin.Context, uid string, account string) (bool, error) {
	row, err := networks_database().row("select network, domain from actors where id=? and user=? and deleted=0", account, uid)
	if row == nil {
		return false, err
	}
	return signin_here(c, signin_reached(row_string(row, "network"), row_string(row, "domain"))), nil
}

// signin_token_find reads the sign-in a query of users.db's tokens names,
// telling a read that failed from a token that is not there: the token, nil
// for none, or the error that kept it from being read.
func signin_token_find(query string, values ...any) (*Token, error) {
	var found []Token
	if err := db_open("db/users.db").scans(&found, query, values...); err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, nil
	}
	return &found[0], nil
}

// signin_user is user_by_uid for a refresh or a revocation, telling a read
// that failed from a user who is not there: the user, nil for none or one
// with no identity, or the error that kept them from being read. A suspended
// user is answered with Suspended set, and nothing more read of them: a
// refresh keeps their sign-in, which it renews once the suspension is
// lifted, and a revocation signs their device out (clients_revoke).
func signin_user(uid string) (*User, error) {
	var found []User
	if err := db_open("db/users.db").scans(&found, "select uid, username, role, methods, disabled, status, suspended from users where uid=?", uid); err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, nil
	}
	u := &found[0]
	if u.Suspended {
		return u, nil
	}
	identity, err := u.identity_read()
	if err != nil {
		return nil, err
	}
	if identity == nil {
		return nil, nil
	}
	u.Identity = identity
	u.Preferences = user_preferences_load(u)
	return u, nil
}

// signin_metadata answers the authorization server's document.
func signin_metadata(c *gin.Context) {
	c.JSON(http.StatusOK, signin_document(c))
}

// signin_document is the authorization server's document, which Matrix
// clients also read at their own path.
func signin_document(c *gin.Context) map[string]any {
	issuer := signin_issuer(c)
	return map[string]any{
		"issuer":                                           issuer,
		"authorization_endpoint":                           issuer + "/oauth/authorize",
		"token_endpoint":                                   issuer + "/oauth/token",
		"revocation_endpoint":                              issuer + "/oauth/revoke",
		"pushed_authorization_request_endpoint":            issuer + "/oauth/par",
		"registration_endpoint":                            issuer + "/oauth/register",
		"response_types_supported":                         []string{"code"},
		"response_modes_supported":                         []string{"query", "fragment"},
		"grant_types_supported":                            []string{"authorization_code", "refresh_token", "client_credentials"},
		"code_challenge_methods_supported":                 []string{"S256"},
		"token_endpoint_auth_methods_supported":            []string{"none", "client_secret_basic", "client_secret_post", "private_key_jwt"},
		"token_endpoint_auth_signing_alg_values_supported": []string{"ES256"},
		"dpop_signing_alg_values_supported":                []string{"ES256"},
		"scopes_supported":                                 signin_scopes,
		"authorization_response_iss_parameter_supported":   true,
		"require_pushed_authorization_requests":            false,
		"client_id_metadata_document_supported":            true,
		"require_request_uri_registration":                 false,
		"ui_locales_supported":                             []string{"en"},
	}
}

// signin_fail answers an OAuth error in the protocol's shape.
func signin_fail(c *gin.Context, status int, code string, description string) {
	c.JSON(status, map[string]any{"error": code, "error_description": description})
}

// signin_unavailable answers that the server cannot answer the request now,
// and when to ask again, in seconds.
func signin_unavailable(c *gin.Context, retry int64, description string) {
	c.Header("Retry-After", strconv.FormatInt(retry, 10))
	signin_fail(c, http.StatusServiceUnavailable, "temporarily_unavailable", description)
}

// signin_waiting is how long a client is asked to wait before it refreshes
// again the sign-in of a user suspended or being restored, as the Matrix
// client interface asks a restored user's client to (clients_authenticate).
const signin_waiting = 60

// signin_busy is how long a client is asked to wait before it refreshes
// again a sign-in whose ending failed in the database (signin_spend): its
// refresh token is kept, for the next refresh to renew.
const signin_busy = 5

// === Clients ===

// client_registered reads a client registered through an issuer by id: one
// registered through another is refused before it is looked for
// (signin_bound_by), as one never registered.
func client_registered(id string, issuer string) *signin_client {
	if !signin_bound_by(id, issuer) {
		return nil
	}
	return client_read(id)
}

// client_read reads a registered client by id, through whichever issuer it
// was registered: for naming one to its user, never for a request.
func client_read(id string) *signin_client {
	row, _ := db_open("db/networks.db").row("select id, secret, name, website, redirects, scopes, network from applications where id=?", id)
	if row == nil {
		return nil
	}
	cl := &signin_client{ID: id, Secret: row_string(row, "secret"), Name: row_string(row, "name"), Website: row_string(row, "website"), Scopes: row_string(row, "scopes"), Network: row_string(row, "network"), Method: "none"}
	json.Unmarshal([]byte(row_string(row, "redirects")), &cl.Redirects)
	if cl.Secret != "" {
		cl.Method = "secret"
	}
	return cl
}

// client_store keeps a registration made through an issuer and returns it,
// its id bound to the issuer (signin_bound).
func client_store(name string, website string, redirects []string, scopes string, network string, secret bool, issuer string) *signin_client {
	cl := &signin_client{ID: signin_bound(issuer), Name: name, Website: website, Redirects: redirects, Scopes: scopes, Network: network, Method: "none"}
	if secret {
		cl.Secret = random_alphanumeric(48)
		cl.Method = "secret"
	}
	db_open("db/networks.db").exec("insert into applications (id, secret, name, website, redirects, scopes, network, created) values (?, ?, ?, ?, ?, ?, ?, ?)", cl.ID, cl.Secret, name, website, json_encode(redirects), scopes, network, now())
	return cl
}

// client_name_maximum bounds what a client may call itself.
const client_name_maximum = 100

// client_field_maximum bounds a client's website and scopes, and the scopes
// asked of a token, as registration is open to anyone.
const client_field_maximum = 1024

// rate_limit_registration bounds the clients one address registers through
// one domain: thirty an hour, many apps signing in from one office between
// them. Each domain counts its own, so one refusing says nothing of another.
var rate_limit_registration = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 30, window: 3600}

// client_registration_allowed answers whether an address may register a
// client now, writing the refusal when not.
func client_registration_allowed(c *gin.Context) bool {
	key := rate_limit_client_key(c) + " " + rate_limit_domain(c.Request.Host)
	if rate_limit_registration.allow(key) {
		return true
	}
	c.Header("Retry-After", strconv.Itoa(rate_limit_registration.retry(key)))
	signin_fail(c, http.StatusTooManyRequests, "too_many_requests", "too many registrations from this address")
	return false
}

// rate_limit_authorize bounds the sign-in requests one address leaves
// waiting through one domain (rate_limit_domain), each kept until it is
// answered or expires: sixty in ten minutes, many people signing in from one
// office between them.
var rate_limit_authorize = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 60, window: 600}

// signin_request_allowed answers whether an address may leave another sign-in
// request waiting through the domain it came by, writing the refusal when not.
func signin_request_allowed(c *gin.Context) bool {
	key := rate_limit_client_key(c) + " " + rate_limit_domain(c.Request.Host)
	if rate_limit_authorize.allow(key) {
		return true
	}
	c.Header("Retry-After", strconv.Itoa(rate_limit_authorize.retry(key)))
	signin_fail(c, http.StatusTooManyRequests, "too_many_requests", "too many sign-in requests from this address")
	return false
}

// client_unused is how long a registration may hold no token before it goes.
var client_unused int64 = 30 * 86400

// client_tokens_maximum bounds the app tokens one client holds, the oldest
// going as it asks for more.
const client_tokens_maximum = 10

// client_sweep removes the registrations older than client_unused that hold
// no user's sign-in, with the app's own tokens, as Mastodon removes apps that
// hold none: such an app registers again when it next signs someone in. The
// app's own tokens do not keep it, as anyone may mint one for a registration
// they made.
//
// A registration goes only on a positive answer that no sign-in names it: a
// read of users.db that fails, whole or part way, removes nothing it did not
// see, as a registration cannot be brought back (its id is random) and its
// users' clients would be signed out.
func client_sweep() {
	users := db_open("db/users.db")
	held := map[string]bool{}
	rows, err := users.rows("select distinct client from tokens where client!=''")
	if err != nil {
		warn("Sign-in sweep: the clients holding sign-ins could not be read: %v", err)
		return
	}
	for _, row := range rows {
		held[row_string(row, "client")] = true
	}
	networks := db_open("db/networks.db")
	rows, _ = networks.rows("select id from applications where created<?", now()-client_unused)
	for _, row := range rows {
		id := row_string(row, "id")
		if held[id] {
			continue
		}
		// Asked again of each one about to go, so a sign-in it gained since
		// the read above keeps it, and a read that fails keeps it.
		if signed, err := users.exists("select 1 from tokens where client=?", id); err != nil || signed {
			continue
		}
		// The registration goes first, so no token of its own can be minted
		// after its tokens go.
		networks.exec("delete from applications where id=?", id)
		networks.exec("delete from tokens where client=?", id)
	}
}

// signin_out_of_band is Mastodon's redirect for an app that takes the code
// from the user, who copies it from the consent page.
const signin_out_of_band = "urn:ietf:wg:oauth:2.0:oob"

// signin_redirects_valid checks a client's redirect URIs (signin_redirect_valid),
// one to ten of them.
func signin_redirects_valid(redirects []string) bool {
	if len(redirects) == 0 || len(redirects) > 10 {
		return false
	}
	return !slices.ContainsFunc(redirects, func(r string) bool { return !signin_redirect_valid(r) })
}

// signin_redirect_valid checks a redirect URI: absolute, with a scheme, and
// not one a browser runs or reads locally rather than leaves for, since the
// login app sends the browser there with the user's session open. A native
// app's own scheme is allowed, as is the out-of-band marker. Plain http
// carries the code in the clear, so only to the device itself, as a native
// app listening on loopback does, as OAuth's security practice and the AT
// Protocol allow it. Mastodon takes plain http to any host; an app relying
// on that is refused here.
// Checked when a client registers and again when a request names the
// redirect, as a registration kept from before holds what it held.
func signin_redirect_valid(r string) bool {
	if r == signin_out_of_band {
		return true
	}
	u, err := url.Parse(r)
	if err != nil || u.Scheme == "" || len(r) > 2048 || strings.ContainsAny(r, " \t\n\r") {
		return false
	}
	switch u.Scheme {
	case "javascript", "data", "vbscript", "file", "blob", "about", "filesystem":
		return false
	case "https":
		return u.Host != ""
	case "http":
		return signin_loopback(u.Hostname())
	}
	return true
}

// signin_loopback says whether a host is the device itself: localhost, or a
// loopback address.
func signin_loopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// signin_register_mastodon registers a Mastodon app: POST /api/v1/apps with
// client_name, redirect_uris (one per line or several values), scopes and
// website, answering the client's id and secret as Mastodon does.
func signin_register_mastodon(c *gin.Context) {
	var body struct {
		Name      string `form:"client_name" json:"client_name"`
		Redirects string `form:"redirect_uris" json:"redirect_uris"`
		Scopes    string `form:"scopes" json:"scopes"`
		Website   string `form:"website" json:"website"`
	}
	var list struct {
		Redirects []string `form:"redirect_uris" json:"redirect_uris"`
	}
	if strings.HasPrefix(c.ContentType(), "application/json") {
		raw, _ := c.GetRawData()
		json.Unmarshal(raw, &body)
		json.Unmarshal(raw, &list)
	} else {
		c.ShouldBind(&body)
		c.Request.ParseForm()
		list.Redirects = c.Request.PostForm["redirect_uris[]"]
	}
	redirects := list.Redirects
	if len(redirects) == 0 && body.Redirects != "" {
		redirects = strings.Fields(strings.ReplaceAll(body.Redirects, "\r", "\n"))
	}
	name := strings.TrimSpace(body.Name)
	if name == "" || len(name) > client_name_maximum || !signin_redirects_valid(redirects) {
		signin_fail(c, http.StatusUnprocessableEntity, "invalid_request", "client_name and redirect_uris are required")
		return
	}
	scopes := strings.Join(strings.Fields(body.Scopes), " ")
	if scopes == "" {
		scopes = "read"
	}
	website := strings.TrimSpace(body.Website)
	if len(website) > client_field_maximum || len(scopes) > client_field_maximum {
		signin_fail(c, http.StatusUnprocessableEntity, "invalid_request", "website or scopes is too long")
		return
	}
	if !client_registration_allowed(c) {
		return
	}
	cl := client_store(name, website, redirects, scopes, "fediverse", true, signin_issuer(c))
	webpush_ensure()
	c.JSON(http.StatusOK, map[string]any{
		"id":            cl.ID,
		"name":          cl.Name,
		"website":       cl.Website,
		"scopes":        strings.Fields(cl.Scopes),
		"redirect_uri":  strings.Join(cl.Redirects, "\n"),
		"redirect_uris": cl.Redirects,
		"client_id":     cl.ID,
		"client_secret": cl.Secret,
		"vapid_key":     webpush_public,
	})
}

// signin_app_credentials answers the app a Mastodon token was issued to, as
// an app checks its token: a user's sign-in, or the app's own token (client
// credentials), which Mastodon apps check the same way and which reaches no
// user's data.
func signin_app_credentials(c *gin.Context) {
	cl := signin_app_token(c)
	if cl == nil {
		t := signin_validate(c)
		if t == nil {
			return
		}
		if cl = client_registered(t.Client, signin_issuer(c)); cl == nil {
			signin_fail(c, http.StatusUnauthorized, "invalid_token", "the token's app is gone")
			return
		}
	}
	webpush_ensure()
	c.JSON(http.StatusOK, map[string]any{"id": cl.ID, "name": cl.Name, "website": cl.Website, "scopes": strings.Fields(cl.Scopes), "redirect_uri": strings.Join(cl.Redirects, "\n"), "redirect_uris": cl.Redirects, "vapid_key": webpush_public})
}

// signin_app_token answers the app whose own token (client credentials) a
// request carries as its bearer, registered through the domain the request
// arrived on (client_registered), or nil.
func signin_app_token(c *gin.Context) *signin_client {
	scheme, raw, _ := strings.Cut(c.GetHeader("Authorization"), " ")
	raw = strings.TrimSpace(raw)
	if !strings.EqualFold(scheme, "Bearer") || raw == "" {
		return nil
	}
	row, _ := db_open("db/networks.db").row("select client from tokens where hash=?", token_hash(raw))
	if row == nil {
		return nil
	}
	return client_registered(row_string(row, "client"), signin_issuer(c))
}

// signin_register registers a client dynamically (RFC 7591), as Matrix
// clients do: a public client with PKCE unless it asks to authenticate with a
// secret. Answers the registration.
func signin_register(c *gin.Context) {
	var body struct {
		Name      string   `json:"client_name"`
		URI       string   `json:"client_uri"`
		Redirects []string `json:"redirect_uris"`
		Scope     string   `json:"scope"`
		Method    string   `json:"token_endpoint_auth_method"`
		Grants    []string `json:"grant_types"`
		Responses []string `json:"response_types"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		signin_fail(c, http.StatusBadRequest, "invalid_client_metadata", "the registration is not JSON")
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" {
		name = body.URI
	}
	if name == "" || len(name) > client_name_maximum || !signin_redirects_valid(body.Redirects) {
		signin_fail(c, http.StatusBadRequest, "invalid_redirect_uri", "client_name and redirect_uris are required")
		return
	}
	body.Scope = strings.Join(strings.Fields(body.Scope), " ")
	if len(body.URI) > client_field_maximum || len(body.Scope) > client_field_maximum {
		signin_fail(c, http.StatusBadRequest, "invalid_client_metadata", "client_uri or scope is too long")
		return
	}
	for _, grant := range body.Grants {
		if grant != "authorization_code" && grant != "refresh_token" {
			signin_fail(c, http.StatusBadRequest, "invalid_client_metadata", "unsupported grant type "+grant)
			return
		}
	}
	secret := body.Method == "client_secret_basic" || body.Method == "client_secret_post"
	if body.Method != "" && body.Method != "none" && !secret {
		signin_fail(c, http.StatusBadRequest, "invalid_client_metadata", "unsupported token_endpoint_auth_method")
		return
	}
	if !client_registration_allowed(c) {
		return
	}
	network := "matrix"
	if strings.Contains(body.Scope, "atproto") {
		network = "bluesky"
	} else if body.Scope != "" && !strings.Contains(body.Scope, "matrix") {
		network = "fediverse"
	}
	if !network_enabled(network) {
		signin_fail(c, http.StatusBadRequest, "invalid_client_metadata", "the client's network is switched off on this server")
		return
	}
	cl := client_store(name, body.URI, body.Redirects, body.Scope, network, secret, signin_issuer(c))
	answer := map[string]any{
		"client_id":                  cl.ID,
		"client_id_issued_at":        now(),
		"client_name":                cl.Name,
		"client_uri":                 cl.Website,
		"redirect_uris":              cl.Redirects,
		"token_endpoint_auth_method": "none",
		"grant_types":                []string{"authorization_code", "refresh_token"},
		"response_types":             []string{"code"},
		"scope":                      cl.Scopes,
	}
	if secret {
		answer["client_secret"] = cl.Secret
		answer["token_endpoint_auth_method"] = body.Method
	}
	c.JSON(http.StatusCreated, answer)
}

// client_document_maximum caps a client document.
const client_document_maximum = 64 << 10

// client_documents caches the documents of URL clients for an hour
// (client_document_lifetime), when each is fetched again: a client that
// changes its redirects, keys or name is read anew. Past
// client_documents_maximum the oldest goes.
var client_documents = map[string]*client_document{}
var client_documents_lock sync.Mutex

// A client_document is a URL client as read from its document, and when.
type client_document struct {
	client  *signin_client
	fetched int64
}

var client_document_lifetime int64 = 3600

const client_documents_maximum = 1000

// client_document_cached answers a URL client's document while it is fresh.
func client_document_cached(id string) *signin_client {
	client_documents_lock.Lock()
	defer client_documents_lock.Unlock()
	if held := client_documents[id]; held != nil && held.fetched > now()-client_document_lifetime {
		return held.client
	}
	return nil
}

// client_document_keep caches a URL client's document, the oldest going to
// make room.
func client_document_keep(cl *signin_client) {
	client_documents_lock.Lock()
	defer client_documents_lock.Unlock()
	if _, held := client_documents[cl.ID]; !held && len(client_documents) >= client_documents_maximum {
		oldest := ""
		for id, held := range client_documents {
			if oldest == "" || held.fetched < client_documents[oldest].fetched {
				oldest = id
			}
		}
		delete(client_documents, oldest)
	}
	client_documents[cl.ID] = &client_document{client: cl, fetched: now()}
}

// client_fetch reads an AT Protocol client's document from the URL that is
// its id: the redirects, the name, how it authenticates and its keys. The id
// is the caller's choice, anyone's, so the fetch is a stranger's request
// (network_stranger), charged to the caller's address's share.
func client_fetch(c *gin.Context, id string) (*signin_client, error) {
	u, err := url.Parse(id)
	if err != nil || u.Scheme+"://" != network_scheme || u.Host == "" || u.Fragment != "" || u.RawQuery != "" {
		return nil, fmt.Errorf("a client id is an https URL")
	}
	if cached := client_document_cached(id); cached != nil {
		return cached, nil
	}
	request, err := http.NewRequestWithContext(network_stranger(c.Request.Context(), rate_limit_client_ip(c)), "GET", id, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/json")
	response, err := network_request(request.Context(), nil, "", request, 3)
	if err != nil {
		return nil, fmt.Errorf("the client document could not be fetched: %v", err)
	}
	defer response.Body.Close()
	body, err := read_limited(response.Body, client_document_maximum)
	if err != nil || response.StatusCode != 200 {
		return nil, fmt.Errorf("the client document could not be read")
	}
	var document struct {
		ID        string   `json:"client_id"`
		Name      string   `json:"client_name"`
		URI       string   `json:"client_uri"`
		Redirects []string `json:"redirect_uris"`
		Scope     string   `json:"scope"`
		Method    string   `json:"token_endpoint_auth_method"`
		Proof     bool     `json:"dpop_bound_access_tokens"`
		Keys      any      `json:"jwks"`
		KeysURL   string   `json:"jwks_uri"`
	}
	if json.Unmarshal(body, &document) != nil || document.ID != id || !signin_redirects_valid(document.Redirects) || !document.Proof {
		return nil, fmt.Errorf("the client document is not valid for %s", id)
	}
	cl := &signin_client{ID: id, Name: document.Name, Website: document.URI, Redirects: document.Redirects, Scopes: document.Scope, Network: "bluesky", Method: "none", Proof: true}
	if cl.Name == "" {
		cl.Name = u.Host
	}
	switch document.Method {
	case "", "none":
	case "private_key_jwt":
		cl.Method = "key"
		cl.Keys, cl.KeysURL = document.Keys, document.KeysURL
		if cl.Keys == nil && cl.KeysURL == "" {
			return nil, fmt.Errorf("the client document names no keys")
		}
	default:
		return nil, fmt.Errorf("the client document names an unsupported authentication method")
	}
	if err := client_redirects_own(u.Hostname(), cl.Redirects); err != nil {
		return nil, err
	}
	client_document_keep(cl)
	return cl, nil
}

// client_redirects_own checks a document client's redirects are its own, as
// the AT Protocol requires: a web one on the client's host, and an app's on
// the scheme its host makes reversed (com.example.app: for app.example.com),
// so a document cannot send a code to another's app.
func client_redirects_own(host string, redirects []string) error {
	for _, redirect := range redirects {
		r, err := url.Parse(redirect)
		if err != nil {
			return fmt.Errorf("the client's redirect %q is not an address", redirect)
		}
		switch r.Scheme {
		case "https", "http":
			if !strings.EqualFold(r.Hostname(), host) {
				return fmt.Errorf("the client's redirects are not on its host")
			}
		default:
			labels := strings.Split(strings.ToLower(host), ".")
			slices.Reverse(labels)
			if r.Scheme != strings.Join(labels, ".") {
				return fmt.Errorf("the client's app redirect is not on the scheme its host makes reversed")
			}
		}
	}
	return nil
}

// client_id_maximum bounds a document client's id, which is fetched and kept.
const client_id_maximum = 2048

// client_resolve finds a client by id: a registration, or a document.
func client_resolve(c *gin.Context, id string) (*signin_client, error) {
	if id == "" {
		return nil, fmt.Errorf("client_id is required")
	}
	if strings.HasPrefix(id, network_scheme) {
		if len(id) > client_id_maximum {
			return nil, fmt.Errorf("the client id is too long")
		}
		// A client named by its document's address is Bluesky's, fetched
		// for nothing while Bluesky is switched off.
		if !network_enabled("bluesky") {
			return nil, fmt.Errorf("the client's network is switched off on this server")
		}
		return client_fetch(c, id)
	}
	if cl := client_registered(id, signin_issuer(c)); cl != nil {
		return cl, nil
	}
	return nil, fmt.Errorf("unknown client")
}

// client_authenticate checks the client's credential at the token, push and
// revocation endpoints: a secret in the body or the Basic header, an assertion
// signed with its key, or nothing for a public client. It answers the client,
// or writes the refusal.
func client_authenticate(c *gin.Context) *signin_client {
	id := c.PostForm("client_id")
	secret := c.PostForm("client_secret")
	if user, password, ok := c.Request.BasicAuth(); ok {
		if id != "" && id != user {
			signin_fail(c, http.StatusUnauthorized, "invalid_client", "two client ids")
			return nil
		}
		id, secret = user, password
	}
	if assertion := c.PostForm("client_assertion"); assertion != "" {
		if c.PostForm("client_assertion_type") != "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" {
			signin_fail(c, http.StatusUnauthorized, "invalid_client", "unsupported client assertion type")
			return nil
		}
		if id == "" {
			if claims, _, err := jwt.NewParser().ParseUnverified(assertion, jwt.MapClaims{}); err == nil {
				id, _ = claims.Claims.(jwt.MapClaims)["iss"].(string)
			}
		}
		cl, err := client_resolve(c, id)
		if err != nil || cl.Method != "key" {
			signin_fail(c, http.StatusUnauthorized, "invalid_client", "the client does not authenticate with a key")
			return nil
		}
		if err := client_assertion_check(c, cl, assertion); err != nil {
			signin_fail(c, http.StatusUnauthorized, "invalid_client", err.Error())
			return nil
		}
		return cl
	}
	cl, err := client_resolve(c, id)
	if err != nil {
		signin_fail(c, http.StatusUnauthorized, "invalid_client", err.Error())
		return nil
	}
	switch cl.Method {
	case "secret":
		if secret == "" || cl.Secret != secret {
			signin_fail(c, http.StatusUnauthorized, "invalid_client", "the client secret is wrong")
			return nil
		}
	case "key":
		signin_fail(c, http.StatusUnauthorized, "invalid_client", "the client must send its assertion")
		return nil
	}
	return cl
}

// client_assertion_check verifies a client's assertion: signed by a key of its
// set, for this server, by the client, and fresh.
func client_assertion_check(c *gin.Context, cl *signin_client, assertion string) error {
	kid := ""
	if unverified, _, err := jwt.NewParser().ParseUnverified(assertion, jwt.MapClaims{}); err == nil {
		kid, _ = unverified.Header["kid"].(string)
	}
	keys, err := client_keys(c, cl, kid)
	if err != nil {
		return err
	}
	token, err := jwt.Parse(assertion, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		for _, key := range keys {
			if kid == "" || key["kid"] == kid {
				if public, err := jwk_public(key); err == nil {
					return public, nil
				}
			}
		}
		return nil, fmt.Errorf("no key %q in the client's set", kid)
	}, jwt.WithValidMethods([]string{"ES256"}), jwt.WithIssuer(cl.ID), jwt.WithSubject(cl.ID), jwt.WithAudience(signin_issuer(c)), jwt.WithExpirationRequired())
	if err != nil || !token.Valid {
		return fmt.Errorf("the client assertion is not valid: %v", err)
	}
	return nil
}

// client_key_sets caches the key sets URL clients name (jwks_uri) for as long
// as their documents (client_document_lifetime), so a client's every token,
// pushed request and revocation does not fetch its keys again. An assertion
// naming a key the set lacks fetches the set again, at most once every
// client_keys_refresh, so a client that has just rotated its keys is heard.
// Past client_documents_maximum the oldest goes.
var client_key_sets = map[string]*client_key_set{}
var client_key_sets_lock sync.Mutex

// A client_key_set is a key set as fetched from where a client names, and
// when.
type client_key_set struct {
	keys    []map[string]any
	fetched int64
}

var client_keys_refresh int64 = 60

// client_key_set_cached answers the key set fetched from address while it is
// fresh, unless kid names a key it lacks and it is old enough to fetch again.
func client_key_set_cached(address string, kid string) []map[string]any {
	client_key_sets_lock.Lock()
	defer client_key_sets_lock.Unlock()
	held := client_key_sets[address]
	if held == nil || held.fetched <= now()-client_document_lifetime {
		return nil
	}
	if kid == "" || held.fetched > now()-client_keys_refresh {
		return held.keys
	}
	for _, key := range held.keys {
		if key["kid"] == kid {
			return held.keys
		}
	}
	return nil
}

// client_key_set_keep caches the key set fetched from address, the oldest
// going to make room.
func client_key_set_keep(address string, keys []map[string]any) {
	client_key_sets_lock.Lock()
	defer client_key_sets_lock.Unlock()
	if _, held := client_key_sets[address]; !held && len(client_key_sets) >= client_documents_maximum {
		oldest := ""
		for name, held := range client_key_sets {
			if oldest == "" || held.fetched < client_key_sets[oldest].fetched {
				oldest = name
			}
		}
		delete(client_key_sets, oldest)
	}
	client_key_sets[address] = &client_key_set{keys: keys, fetched: now()}
}

// client_keys reads a client's JWK set, from its document or where it names,
// a stranger's request as the document's fetch is (client_fetch), kept a
// while (client_key_sets); kid is the key an assertion names, or "".
func client_keys(c *gin.Context, cl *signin_client, kid string) ([]map[string]any, error) {
	var set struct {
		Keys []map[string]any `json:"keys"`
	}
	if cl.Keys != nil {
		json.Unmarshal([]byte(json_encode(cl.Keys)), &set)
	} else if cl.KeysURL != "" {
		if held := client_key_set_cached(cl.KeysURL, kid); held != nil {
			return held, nil
		}
		request, err := http.NewRequestWithContext(network_stranger(c.Request.Context(), rate_limit_client_ip(c)), "GET", cl.KeysURL, nil)
		if err != nil {
			return nil, err
		}
		response, err := network_request(request.Context(), nil, "", request, 3)
		if err != nil {
			return nil, fmt.Errorf("the client's keys could not be fetched")
		}
		defer response.Body.Close()
		body, err := read_limited(response.Body, client_document_maximum)
		if err != nil || response.StatusCode != 200 || json.Unmarshal(body, &set) != nil {
			return nil, fmt.Errorf("the client's keys could not be read")
		}
		if len(set.Keys) > 0 {
			client_key_set_keep(cl.KeysURL, set.Keys)
		}
	}
	if len(set.Keys) == 0 {
		return nil, fmt.Errorf("the client has no keys")
	}
	return set.Keys, nil
}

// jwk_public reads a P-256 public key from a JWK.
func jwk_public(jwk map[string]any) (*ecdsa.PublicKey, error) {
	if jwk["kty"] != "EC" || jwk["crv"] != "P-256" {
		return nil, fmt.Errorf("not a P-256 key")
	}
	x, err := base64.RawURLEncoding.DecodeString(fmt.Sprint(jwk["x"]))
	if err != nil {
		return nil, err
	}
	y, err := base64.RawURLEncoding.DecodeString(fmt.Sprint(jwk["y"]))
	if err != nil {
		return nil, err
	}
	public := &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
	if !public.Curve.IsOnCurve(public.X, public.Y) {
		return nil, fmt.Errorf("not a point on the curve")
	}
	return public, nil
}

// jwk_thumbprint is a JWK's thumbprint (RFC 7638): the hash of its required
// members in order.
func jwk_thumbprint(jwk map[string]any) string {
	canonical := fmt.Sprintf(`{"crv":%q,"kty":%q,"x":%q,"y":%q}`, fmt.Sprint(jwk["crv"]), fmt.Sprint(jwk["kty"]), fmt.Sprint(jwk["x"]), fmt.Sprint(jwk["y"]))
	sum := sha256.Sum256([]byte(canonical))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// === DPoP ===
//
// A proof is a JWT the client signs with its key for each request, naming the
// method, the URL, the time, a nonce this server gave it and, when a token is
// sent, the token's hash. The nonce is made from the time, so it needs no
// storage and is good for its own and the previous window; the proof's id is
// remembered as long against replay.

// signin_proofs holds the hashed ids of the proofs sent with a token in this
// window and the one before, each with the domain it was sent to: a proof
// names a nonce good for its own window and the next, so its id is kept that
// long and no longer, the older map dropped whole as a window turns. A domain
// whose window has taken signin_proofs_maximum refuses more rather than
// forget any; the others' go on, so one domain's flood neither stops another's
// clients nor shows that the two are served together. signin_proofs_total
// bounds what every domain's together hold, whatever the number of domains.
var signin_proofs = struct {
	sync.Mutex
	window   int64
	current  map[signin_proof_key]bool
	previous map[signin_proof_key]bool
	counts   map[string]int // the proofs each domain took this window
}{current: map[signin_proof_key]bool{}, previous: map[signin_proof_key]bool{}, counts: map[string]int{}}

// A signin_proof_key is a remembered proof id: the first half of a SHA-256
// of the domain and the id, which no two proofs share by chance.
type signin_proof_key [16]byte

var signin_proofs_maximum = 200000
var signin_proofs_total = 1000000

// rate_limit_proofs bounds the proofs one token's key has kept on one domain
// in a proof window: ten a second, more than a busy client makes.
var rate_limit_proofs = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 3000, window: 300}

// signin_proof_remember takes a proof's id sent to a domain (rate_limit_domain):
// fresh says it was not taken before, room that the domain's window, and every
// domain's together, could keep it.
func signin_proof_remember(domain string, jti string) (fresh bool, room bool) {
	sum := sha256.Sum256([]byte(domain + "\n" + jti))
	var key signin_proof_key
	copy(key[:], sum[:])
	signin_proofs.Lock()
	defer signin_proofs.Unlock()
	switch window := now() / signin_proof_window; {
	case window == signin_proofs.window+1:
		signin_proofs.previous, signin_proofs.current = signin_proofs.current, map[signin_proof_key]bool{}
		signin_proofs.counts = map[string]int{}
		signin_proofs.window = window
	case window != signin_proofs.window:
		signin_proofs.previous, signin_proofs.current = map[signin_proof_key]bool{}, map[signin_proof_key]bool{}
		signin_proofs.counts = map[string]int{}
		signin_proofs.window = window
	}
	if signin_proofs.current[key] || signin_proofs.previous[key] {
		return false, true
	}
	if signin_proofs.counts[domain] >= signin_proofs_maximum || len(signin_proofs.current) >= signin_proofs_total {
		return true, false
	}
	signin_proofs.current[key] = true
	signin_proofs.counts[domain]++
	return true, true
}

// signin_nonce is the current DPoP nonce of the host a request came by, or
// the previous window's when previous is set: each host has its own, so two
// domains' nonces do not show them served together.
func signin_nonce(c *gin.Context, previous bool) string {
	window := now() / signin_proof_window
	if previous {
		window--
	}
	mac := hmac.New(sha256.New, []byte(networks_key("signin-nonce", key_p256)))
	mac.Write([]byte(strings.ToLower(c.Request.Host) + "\n" + strconv.FormatInt(window, 10)))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))[:24]
}

// signin_proof checks a request's DPoP proof against the method and URL it
// came by and, when given, the access token it carries, and answers the key's
// thumbprint. A proof without this server's nonce, or without a proof at all
// where required, is answered with the nonce to use. Writes the refusal.
// bound is the thumbprint the token is bound to: a proof by any other key is
// answered before it is charged or remembered, with its own thumbprint for
// the caller to refuse in its protocol's terms.
func signin_proof(c *gin.Context, token string, required bool, bound string) (string, bool) {
	proof := c.GetHeader("DPoP")
	c.Header("DPoP-Nonce", signin_nonce(c, false))
	if proof == "" {
		if !required {
			return "", true
		}
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "a DPoP proof is required")
		return "", false
	}
	var jwk map[string]any
	parsed, err := jwt.Parse(proof, func(t *jwt.Token) (any, error) {
		jwk, _ = t.Header["jwk"].(map[string]any)
		if t.Header["typ"] != "dpop+jwt" || jwk == nil {
			return nil, fmt.Errorf("not a DPoP proof")
		}
		return jwk_public(jwk)
	}, jwt.WithValidMethods([]string{"ES256"}))
	if err != nil || !parsed.Valid {
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "the proof is not valid")
		return "", false
	}
	claims, _ := parsed.Claims.(jwt.MapClaims)
	issued, _ := claims["iat"].(float64)
	jti, _ := claims["jti"].(string)
	htu, _ := claims["htu"].(string)
	if claims["htm"] != c.Request.Method || htu != signin_issuer(c)+c.Request.URL.Path || jti == "" || int64(issued) < now()-signin_proof_window || int64(issued) > now()+60 {
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "the proof names another request or another time")
		return "", false
	}
	nonce, _ := claims["nonce"].(string)
	if nonce != signin_nonce(c, false) && nonce != signin_nonce(c, true) {
		c.Header("WWW-Authenticate", `DPoP error="use_dpop_nonce"`)
		signin_fail(c, http.StatusBadRequest, "use_dpop_nonce", "a fresh nonce is needed")
		return "", false
	}
	if token != "" {
		sum := sha256.Sum256([]byte(token))
		if claims["ath"] != base64.RawURLEncoding.EncodeToString(sum[:]) {
			signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "the proof is for another token")
			return "", false
		}
	}
	// A proof sent with a token is remembered against replay, as a replay
	// would repeat what the token does. One sent without a token (a pushed
	// request, a call to the token endpoint) asks for what is used once (a
	// code, a refresh token that rotates) or is harmless asked again, and is
	// not kept: no one without a token can fill the store. Each key a token
	// is bound to keeps at most rate_limit_proofs, as no one mints those keys
	// without a user's sign-in: a proof by any other key, which anyone holding
	// the token's text could make with keys of their own, is neither charged
	// nor kept.
	thumbprint := jwk_thumbprint(jwk)
	if token == "" || thumbprint != bound {
		return thumbprint, true
	}
	domain := rate_limit_domain(c.Request.Host)
	if quota := thumbprint + " " + domain; !rate_limit_proofs.allow(quota) {
		c.Header("Retry-After", strconv.Itoa(rate_limit_proofs.retry(quota)))
		signin_fail(c, http.StatusTooManyRequests, "too_many_requests", "too many proofs by this key")
		return "", false
	}
	fresh, room := signin_proof_remember(domain, jti)
	if !fresh {
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "the proof was already used")
		return "", false
	}
	if !room {
		signin_unavailable(c, signin_proof_window-now()%signin_proof_window, "too many proofs in this window")
		return "", false
	}
	return thumbprint, true
}

// === Requests ===

// request_store keeps a pending request under a kind for a time.
func request_store(kind string, r *signin_request, lifetime int64) {
	db_open("db/sessions.db").exec("insert into ceremonies (id, type, user, challenge, data, expires) values (?, ?, '', ?, ?, ?)", r.ID, kind, []byte(r.ID), json_encode(r), now()+lifetime)
}

// ceremony_take reads a ceremony and removes it in the same statement, so of
// requests racing for one, one alone has it: the columns asked of the
// unexpired row where matches, or nil.
func ceremony_take(columns string, where string, values ...any) (map[string]any, error) {
	return db_open("db/sessions.db").row("delete from ceremonies where "+where+" and expires>? returning "+columns, append(values, now())...)
}

// request_take reads and consumes a pending request of a kind, or answers nil.
func request_take(kind string, id string) *signin_request {
	row, _ := ceremony_take("data", "id=? and type=?", id, kind)
	if row == nil {
		return nil
	}
	var r signin_request
	if json.Unmarshal([]byte(row_string(row, "data")), &r) != nil || r.ID != id {
		return nil
	}
	return &r
}

// request_read reads a pending request without consuming it.
func request_read(kind string, id string) *signin_request {
	row, _ := db_open("db/sessions.db").row("select data from ceremonies where id=? and type=? and expires>?", id, kind, now())
	if row == nil {
		return nil
	}
	var r signin_request
	if json.Unmarshal([]byte(row_string(row, "data")), &r) != nil || r.ID != id {
		return nil
	}
	return &r
}

// request_build reads a sign-in request's parameters against its client: the
// redirect must be one the client registered and still a valid one
// (signin_redirect_valid), every stored parameter is bounded, dpop_jkt is a
// key's thumbprint, PKCE S256 is required of a
// public client and accepted from any, the response type is code, and the
// client asks only for scopes it may (signin_scope_allowed). A request that
// fails answers the OAuth error code and what is wrong.
func request_build(c *gin.Context, cl *signin_client, values url.Values) (*signin_request, string, string) {
	// A client of a network the owner has switched off begins no sign-in.
	// One already begun, and a refresh, are left to finish, as the network's
	// engine answers nothing to the token they mint while it is off.
	if !network_enabled(cl.Network) {
		return nil, "unauthorized_client", "the client's network is switched off on this server"
	}
	redirect := values.Get("redirect_uri")
	if redirect == "" && len(cl.Redirects) == 1 {
		redirect = cl.Redirects[0]
	}
	if !slices.Contains(cl.Redirects, redirect) {
		return nil, "invalid_request", "the redirect is not one the client registered"
	}
	if !signin_redirect_valid(redirect) {
		return nil, "invalid_request", "the redirect is not one a browser can be sent to"
	}
	if values.Get("response_type") != "code" {
		return nil, "invalid_request", "response_type must be code"
	}
	challenge := values.Get("code_challenge")
	if challenge == "" && cl.Method == "none" {
		return nil, "invalid_request", "a code challenge is required"
	}
	if challenge != "" && values.Get("code_challenge_method") != "S256" {
		return nil, "invalid_request", "code_challenge_method must be S256"
	}
	if len(challenge) > 128 || len(values.Get("state")) > 512 || len(values.Get("scope")) > 1024 || len(values.Get("login_hint")) > 255 || len(values.Get("nonce")) > 512 {
		return nil, "invalid_request", "a parameter is too long"
	}
	// A key's thumbprint is its SHA-256 hash in base64url, 43 characters.
	if key := values.Get("dpop_jkt"); key != "" {
		if raw, err := base64.RawURLEncoding.DecodeString(key); err != nil || len(raw) != sha256.Size {
			return nil, "invalid_request", "dpop_jkt is not a key's thumbprint"
		}
	}
	mode, ok := signin_mode(values)
	if !ok {
		return nil, "invalid_request", "response_mode must be query or fragment"
	}
	scope := strings.Join(strings.Fields(values.Get("scope")), " ")
	if fault := signin_scope_allowed(cl, scope); fault != "" {
		return nil, "invalid_scope", fault
	}
	return &signin_request{
		ID:        signin_bound(signin_issuer(c)),
		Client:    cl.ID,
		Redirect:  redirect,
		Scope:     scope,
		State:     values.Get("state"),
		Challenge: challenge,
		Hint:      strings.TrimSpace(values.Get("login_hint")),
		Network:   cl.Network,
		Issuer:    signin_issuer(c),
		Key:       values.Get("dpop_jkt"),
		Nonce:     values.Get("nonce"),
		Mode:      mode,
	}, "", ""
}

// signin_matrix_scopes are the scopes a Matrix client may ask for: OpenID and
// the Matrix client scopes, in their stable and unstable forms, any device
// among them (signin_scopes_check takes each as covering those under it).
var signin_matrix_scopes = []string{"openid", "urn:matrix:client", "urn:matrix:org.matrix.msc2967.client"}

// signin_scope_allowed checks the scopes a request asks for against those its
// client may ask for, each one of them or under one (signin_scopes_check): a
// Mastodon app's, those it registered, as Mastodon holds an app to them; an
// AT Protocol client's, those its document declares, as the protocol holds
// one to them; a Matrix client's, the Matrix client scopes, as its device
// scope names a new device at each sign-in, which no registration can list.
// Answers what is wrong, or "".
func signin_scope_allowed(cl *signin_client, scope string) string {
	may := strings.Fields(cl.Scopes)
	if cl.Network == "matrix" {
		may = signin_matrix_scopes
	}
	held := &Token{Scopes: may}
	for _, wanted := range strings.Fields(scope) {
		if !signin_scopes_check(held, wanted) {
			return "the scope " + wanted + " is not one the client registered"
		}
	}
	return ""
}

// signin_mode reads where a request asks to be answered: "fragment", or ""
// for the query. The server document offers these two; a client asking for
// the fragment, as Element does, reads the code nowhere else.
func signin_mode(values url.Values) (string, bool) {
	switch values.Get("response_mode") {
	case "", "query":
		return "", true
	case "fragment":
		return "fragment", true
	}
	return "", false
}

// signin_push takes a pushed authorisation request (PAR): the client
// authenticates, the request is checked and kept for a short time, and the
// client is told the URI that names it. A DPoP proof binds the tokens to come
// to the client's key.
func signin_push(c *gin.Context) {
	// Charged before the client is authenticated, which for one named by a
	// document fetches it and its keys.
	if !signin_request_allowed(c) {
		return
	}
	cl := client_authenticate(c)
	if cl == nil {
		return
	}
	key, ok := signin_proof(c, "", cl.Proof, "")
	if !ok {
		return
	}
	c.Request.ParseForm()
	r, code, fault := request_build(c, cl, c.Request.PostForm)
	if fault != "" {
		signin_fail(c, http.StatusBadRequest, code, fault)
		return
	}
	if r.Key != "" && key != "" && r.Key != key {
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "dpop_jkt names another key")
		return
	}
	if key != "" {
		r.Key = key
	}
	r.Pushed = true
	request_store("signin_pushed", r, signin_push_lifetime)
	c.JSON(http.StatusCreated, map[string]any{"request_uri": "urn:ietf:params:oauth:request_uri:" + r.ID, "expires_in": signin_push_lifetime})
}

// signin_authorize begins a sign-in: a pushed request taken up by its URI, or
// the parameters given here, checked against the client; the request then
// waits for the user on the consent page in the login app, where the browser
// is sent. A request that cannot be checked is answered here, since the
// client's redirect cannot be trusted yet; one the client registered
// correctly but that is otherwise wrong is answered at the redirect.
func signin_authorize(c *gin.Context) {
	values := c.Request.URL.Query()
	if c.Request.Method == "POST" {
		c.Request.ParseForm()
		values = c.Request.PostForm
	}
	var r *signin_request
	if uri := values.Get("request_uri"); uri != "" {
		id, ok := strings.CutPrefix(uri, "urn:ietf:params:oauth:request_uri:")
		if !ok {
			signin_fail(c, http.StatusBadRequest, "invalid_request", "unknown request_uri")
			return
		}
		// One pushed through another domain is not taken, as it is not
		// this one's to end.
		if signin_bound_by(id, signin_issuer(c)) {
			r = request_take("signin_pushed", id)
		}
		if r == nil {
			signin_fail(c, http.StatusBadRequest, "invalid_request", "the pushed request is unknown or has expired")
			return
		}
		if client := values.Get("client_id"); client != "" && client != r.Client {
			signin_fail(c, http.StatusBadRequest, "invalid_request", "the client is not the one that pushed the request")
			return
		}
	} else {
		// One given here is charged here, before the client is resolved:
		// resolving one named by a document fetches it, which an anonymous
		// caller must not have done more often than the limit allows. One
		// pushed was charged as it was pushed, and taken up it takes its own
		// place.
		if !signin_request_allowed(c) {
			return
		}
		cl, err := client_resolve(c, values.Get("client_id"))
		if err != nil {
			signin_fail(c, http.StatusBadRequest, "invalid_client", err.Error())
			return
		}
		var code, fault string
		r, code, fault = request_build(c, cl, values)
		if fault != "" {
			// Only a redirect the client registered, and one a browser can
			// follow, carries the error back; out of band there is no one
			// there to read it.
			redirect := values.Get("redirect_uri")
			if redirect == "" || !slices.Contains(cl.Redirects, redirect) || !signin_redirect_valid(redirect) || redirect == signin_out_of_band {
				signin_fail(c, http.StatusBadRequest, code, fault)
				return
			}
			mode, _ := signin_mode(values)
			c.Redirect(http.StatusFound, signin_redirect(values.Get("redirect_uri"), mode, map[string]string{"error": code, "error_description": fault, "state": values.Get("state"), "iss": signin_issuer(c)}))
			return
		}
	}
	request_store("signin_consent", r, signin_consent_lifetime)
	c.Redirect(http.StatusFound, app_login_route("oauth/consent")+"?request="+r.ID)
}

// signin_redirect adds parameters to a client's redirect: in the fragment for
// a redirect that asks for it, else the query.
func signin_redirect(redirect string, mode string, parameters map[string]string) string {
	values := url.Values{}
	for key, value := range parameters {
		if value != "" {
			values.Set(key, value)
		}
	}
	if redirect == signin_out_of_band {
		return redirect + "?" + values.Encode()
	}
	if mode == "fragment" {
		return redirect + "#" + values.Encode()
	}
	sep := "?"
	if strings.Contains(redirect, "?") {
		sep = "&"
	}
	return redirect + sep + values.Encode()
}

// === The consent page's functions ===

// oauth_consent_login says whether an app is the login app, the one place
// the consent page lives. A variable so tests can stand one in.
var oauth_consent_login = app_is_login

// oauth_consent_app checks the caller is the login app with the permission.
func oauth_consent_app(t *sl.Thread, fn *sl.Builtin) (*User, error) {
	if err := require_permission(t, fn, "oauth/consent"); err != nil {
		return nil, err
	}
	if !oauth_consent_login(principal_app(t)) {
		return nil, fmt.Errorf("the consent page is the login app's")
	}
	user := principal_caller(t)
	if user == nil {
		return nil, fmt.Errorf("no user")
	}
	return user, nil
}

// oauth_consent_given says whether a pending request was given through the
// domain the login app is answering on (signin_bound_by): one given through
// another is not this one's to show or answer, and is treated as gone.
func oauth_consent_given(t *sl.Thread, id string) bool {
	action, _ := t.Local("action").(*Action)
	return action != nil && action.web != nil && signin_bound_by(id, signin_issuer(action.web))
}

// signin_writes reports whether a request asks for permission to write: to
// post, follow, block, upload or send anything as the account. The network's
// engine decides, as it would for a token holding the scopes asked, so the
// consent page never shows as reading alone what the token can change.
func signin_writes(r *signin_request) bool {
	t := &Token{Scopes: strings.Fields(r.Scope)}
	switch r.Network {
	case "fediverse":
		return mastodon_writes(t)
	case "bluesky":
		return xrpc_writes(t)
	case "matrix":
		return clients_scoped(t)
	}
	return true
}

// signin_posts reports whether a request asks to post as the account, which
// is what lands in the account's home feed: a Mastodon app's statuses, or
// anything a Bluesky app writes, as its engine reads it (signin_writes). A
// Mastodon app that only follows, blocks or mutes posts nothing.
func signin_posts(r *signin_request) bool {
	t := &Token{Scopes: strings.Fields(r.Scope)}
	switch r.Network {
	case "fediverse":
		return mastodon_scoped(t, "write:statuses")
	case "bluesky":
		return xrpc_writes(t)
	}
	return false
}

// mochi.oauth.request(id) -> dict | None: A sign-in another client is asking for, by the id the consent page was opened with: client (name, website, id), destination (where the code goes: the redirect's host, a native app's scheme, or "" for a code the user copies), network, scope, the scopes as a list, writes (whether the client asks to change anything as the account), posts (whether it asks to post, which lands in the account's home feed), hint (the account the client suggested), and accounts, the user's hosted accounts on the network, on the domain the client asked through, that it may sign in to, each with id, identifier, name, home (the home feed chosen for it, or "") and hinted. Only the login app holds the permission
func api_oauth_request(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var id string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "id", &id); err != nil {
		return nil, err
	}
	user, err := oauth_consent_app(t, fn)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if !oauth_consent_given(t, id) {
		return sl.None, nil
	}
	r := request_read("signin_consent", id)
	if r == nil {
		return sl.None, nil
	}
	name, website := signin_client_describe(r.Client)
	var accounts []map[string]any
	for _, row := range accounts_hosted(user, r.Network) {
		// Only an account reached where the client asked is one to sign in
		// to, as its token is taken nowhere else (signin_arrived).
		if signin_down(row) || !signin_issued(r.Issuer, row) {
			continue
		}
		// A Matrix account on no handle its user holds is none to sign in.
		identifier := hosted_identifier(user, row)
		if identifier == "" && (r.Network == "matrix" || r.Network == "xmpp") {
			continue
		}
		// Nor is a fediverse account not live here (account_live), whose
		// session the client interfaces refuse: one a restore did not carry
		// over names the address it had on another server.
		if r.Network == "fediverse" {
			if live, _ := account_live(user, row_string(row, "id")); live == "" {
				continue
			}
		}
		data := account_data(row)
		home, _ := data["home"].(string)
		account := map[string]any{"id": row["id"], "identifier": identifier, "name": row["label"], "home": home, "hinted": false}
		if r.Hint != "" && (strings.EqualFold(strings.TrimPrefix(identifier, "@"), strings.TrimPrefix(r.Hint, "@")) || data["did"] == r.Hint || account_url(fmt.Sprint(data["domain"]), fmt.Sprint(row["id"])) == r.Hint) {
			account["hinted"] = true
		}
		accounts = append(accounts, account)
	}
	if accounts == nil {
		accounts = []map[string]any{}
	}
	return sl_encode(map[string]any{
		"id":          r.ID,
		"client":      map[string]any{"id": r.Client, "name": name, "website": website},
		"destination": signin_destination(r),
		"network":     r.Network,
		"scope":       r.Scope,
		"scopes":      strings.Fields(r.Scope),
		"writes":      signin_writes(r),
		"posts":       signin_posts(r),
		"hint":        r.Hint,
		"accounts":    accounts,
	}), nil
}

// signin_destination is where a request's code goes, to show the user in
// place of the website the client declared, which nothing checks: the host a
// document client's id names, which its document came from; else the
// redirect's host, or a native app's scheme ("tusky:"); nothing for a code
// the user copies out of band.
func signin_destination(r *signin_request) string {
	if strings.HasPrefix(r.Client, network_scheme) {
		if u, err := url.Parse(r.Client); err == nil {
			return signin_host_shown(u)
		}
	}
	if r.Redirect == signin_out_of_band {
		return ""
	}
	u, err := url.Parse(r.Redirect)
	if err != nil {
		return ""
	}
	if u.Scheme == "http" || u.Scheme == "https" {
		return signin_host_shown(u)
	}
	return u.Scheme + ":"
}

// signin_host_shown is an address's host as the browser reaches it, with its
// port: in the ASCII form a name in another script is looked up by (url_host),
// so one drawn to look like a known name shows as the name it is
// (xn--...). A name that has no such form is shown escaped.
func signin_host_shown(u *url.URL) string {
	host := url_host(u.Hostname())
	if host == "" {
		host = url.PathEscape(u.Hostname())
	}
	if port := u.Port(); port != "" {
		host = net.JoinHostPort(host, port)
	}
	return host
}

// signin_client_describe names a client for the user: a registered
// application's name and website, a known AT Protocol client's from its
// document, else the id alone.
func signin_client_describe(id string) (string, string) {
	if cl := client_read(id); cl != nil {
		return cl.Name, cl.Website
	}
	if strings.HasPrefix(id, network_scheme) {
		if cl := client_document_cached(id); cl != nil {
			return cl.Name, cl.Website
		}
	}
	return id, ""
}

// mochi.oauth.grant(id, account, feed="") -> dict | None: Grant a sign-in for one of the user's hosted accounts on the request's network, on the domain the client asked through, naming the feed posts made from the client land in where the client asks to write and the account has no home feed yet (decision 42). Returns {url}, where the browser is sent: the client's redirect carrying the code; or {code}, for a client that takes the code out of band, for the user to copy into it; or {error} where the sign-in is not granted: "account", the account is not one of the user's the request may sign in to (on another network, without an address there, or not reached where the client asked), "down", the account has been taken down, or "feed", the feed is not an entity id, each leaving the request open for another answer; or "home", the home feed could not be saved, which spends the request. None for a request that is gone: expired, or already answered. Only the login app holds the permission
func api_oauth_grant(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	value, refusal, err := signin_grant(t, fn, args, kwargs)
	if err != nil {
		return nil, err
	}
	if refusal != nil {
		return sl_encode(map[string]any{"error": refusal.code}), nil
	}
	return value, nil
}

// mochi.oauth.approve(id, account, feed="") -> dict | None: mochi.oauth.grant for a login app from before it, raising an error where grant answers {error}. Only the login app holds the permission
func api_oauth_approve(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	value, refusal, err := signin_grant(t, fn, args, kwargs)
	if err != nil {
		return nil, err
	}
	if refusal != nil {
		return sl_error(fn, "%s", refusal.message)
	}
	return value, nil
}

// A signin_refusal is why a sign-in is not granted: the code
// mochi.oauth.grant answers, and the message mochi.oauth.approve raises.
type signin_refusal struct {
	code    string
	message string
}

// signin_grant grants a sign-in, as mochi.oauth.grant and mochi.oauth.approve
// do: the answer, None for a request that is gone, or why it is not granted.
// An error is the caller's own: arguments it cannot be called with, or an app
// that is not the consent page.
func signin_grant(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, *signin_refusal, error) {
	var id, account, feed string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "id", &id, "account", &account, "feed?", &feed); err != nil {
		return nil, nil, err
	}
	user, err := oauth_consent_app(t, fn)
	if err != nil {
		_, err = sl_error(fn, "%v", err)
		return nil, nil, err
	}
	if !oauth_consent_given(t, id) {
		return sl.None, nil, nil
	}
	r := request_read("signin_consent", id)
	if r == nil {
		return sl.None, nil, nil
	}
	// Refused before the request is taken, so it stays open: the user may
	// choose another account.
	row := account_hosted_get(user, account)
	if row == nil || row["type"] != r.Network || ((r.Network == "matrix" || r.Network == "xmpp") && hosted_identifier(user, row) == "") {
		return nil, &signin_refusal{code: "account", message: "the account is not the user's on " + r.Network}, nil
	}
	if !signin_issued(r.Issuer, row) {
		return nil, &signin_refusal{code: "account", message: "the account is not reached where the client asked"}, nil
	}
	if signin_down(row) {
		return nil, &signin_refusal{code: "down", message: "the account has been taken down"}, nil
	}
	if feed != "" && !valid(feed, "entity") {
		return nil, &signin_refusal{code: "feed", message: "invalid feed"}, nil
	}
	// The request is answered once: of two answers racing, the one that
	// takes it alone goes on.
	if r = request_take("signin_consent", id); r == nil {
		return sl.None, nil, nil
	}
	if feed != "" {
		if err := db_user_brief(user, "user").account_data_set(account, map[string]any{"home": feed}); err != nil {
			// The request is spent and no code given: the client starts
			// again.
			warn("Sign-in to account %s: home feed not saved: %v", account, err)
			return nil, &signin_refusal{code: "home", message: err.Error()}, nil
		}
	}
	code := &signin_request{ID: signin_bound(r.Issuer), Client: r.Client, Redirect: r.Redirect, Scope: r.Scope, State: r.State, Challenge: r.Challenge, Network: r.Network, Issuer: r.Issuer, Key: r.Key, Nonce: r.Nonce, Hint: user.UID + "/" + account}
	request_store("signin_code", code, signin_code_lifetime)
	if r.Redirect == signin_out_of_band {
		return sl_encode(map[string]any{"code": code.ID}), nil, nil
	}
	return sl_encode(map[string]any{"url": signin_redirect(r.Redirect, r.Mode, map[string]string{"code": code.ID, "state": r.State, "iss": r.Issuer})}), nil, nil
}

// mochi.oauth.refuse(id) -> dict | None: Refuse a sign-in. Returns {url}, the client's redirect carrying the refusal; or {error}, for a client that takes its answer out of band. None for a request that is gone: expired, or already answered. Only the login app holds the permission
func api_oauth_refuse(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var id string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "id", &id); err != nil {
		return nil, err
	}
	if _, err := oauth_consent_app(t, fn); err != nil {
		return sl_error(fn, "%v", err)
	}
	if !oauth_consent_given(t, id) {
		return sl.None, nil
	}
	r := request_take("signin_consent", id)
	if r == nil {
		return sl.None, nil
	}
	if r.Redirect == signin_out_of_band {
		return sl_encode(map[string]any{"error": "access_denied"}), nil
	}
	return sl_encode(map[string]any{"url": signin_redirect(r.Redirect, r.Mode, map[string]string{"error": "access_denied", "state": r.State, "iss": r.Issuer})}), nil
}

// === Tokens ===

// signin_token issues tokens: for a code the consent page made, for a refresh
// token, or for a client's own credentials. The client authenticates as it
// registered; a client that proves possession sends its proof, and the tokens
// bind to its key.
func signin_token(c *gin.Context) {
	cl := client_authenticate(c)
	if cl == nil {
		return
	}
	key, ok := signin_proof(c, "", cl.Proof, "")
	if !ok {
		return
	}
	switch c.PostForm("grant_type") {
	case "authorization_code":
		signin_token_code(c, cl, key)
	case "refresh_token":
		signin_token_refresh(c, cl, key)
	case "client_credentials":
		signin_token_client(c, cl)
	default:
		signin_fail(c, http.StatusBadRequest, "unsupported_grant_type", "grant_type must be authorization_code, refresh_token or client_credentials")
	}
}

// signin_token_code exchanges a code: it must be the client's, the redirect
// and the verifier must match what the request named, and the key the request
// bound must be the one proving now.
func signin_token_code(c *gin.Context, cl *signin_client, key string) {
	// A code given through another domain is not taken, as it is not this
	// one's to end.
	var code *signin_request
	if signin_bound_by(c.PostForm("code"), signin_issuer(c)) {
		code = request_take("signin_code", c.PostForm("code"))
	}
	if code == nil || code.Client != cl.ID {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the code is unknown, used or another client's")
		return
	}
	if redirect := c.PostForm("redirect_uri"); redirect != "" && redirect != code.Redirect {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the redirect is not the request's")
		return
	}
	if code.Challenge != "" && oauth_challenge(c.PostForm("code_verifier")) != code.Challenge {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the code verifier does not match")
		return
	}
	if code.Key != "" && code.Key != key {
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "the proof is not by the key the request bound")
		return
	}
	uid, account, _ := strings.Cut(code.Hint, "/")
	user := user_by_uid(uid)
	var row map[string]any
	if user != nil {
		row = account_hosted_get(user, account)
	}
	if row == nil {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the account is gone")
		return
	}
	if signin_down(row) {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the account has been taken down")
		return
	}
	signin_issue(c, cl, user, account, code.Scope, key, "")
}

// signin_down says whether an account is a hosted Bluesky one the owner has
// taken down, which no client signs in to.
func signin_down(row map[string]any) bool {
	return row["type"] == "bluesky" && atproto_down(row)
}

// A signin_minted is a sign-in's new tokens: the access token, the refresh
// token where it expires, when it expires, and the device it is for.
type signin_minted struct {
	token   string
	refresh string
	expires int64
	device  string
}

// signin_device is the device a Matrix client asks for in its scope
// (urn:matrix:client:device:<id>, or MSC2967's unstable form), or "".
func signin_device(scope string) string {
	for _, s := range strings.Fields(scope) {
		for _, prefix := range []string{"urn:matrix:client:device:", "urn:matrix:org.matrix.msc2967.client:device:"} {
			if id, ok := strings.CutPrefix(s, prefix); ok && id != "" && len(id) <= 100 && !strings.ContainsAny(id, "/ ") {
				return id
			}
		}
	}
	return ""
}

// signin_device_free reports whether a client may sign in to an account as
// the device it names: not Mochi's own device for the account, and not one a
// live sign-in of any other client holds (a password sign-in's included). A
// client signing in again as a device of its own keeps it. One whose sign-ins
// cannot be read, or whose account's own device cannot be, is not free.
func signin_device_free(user *User, client string, account string, device string) bool {
	if mine, err := encryption_device_read(user, account); err != nil || device == mine {
		return false
	}
	held, err := db_open("db/users.db").exists("select 1 from tokens where user=? and account=? and kind=? and device=? and client!=?", user.UID, account, token_signin, device, client)
	return err == nil && !held
}

// signin_devices hold a device of an account's sign-ins from the check that
// no other client holds it (signin_device_free), or from the end of the
// sign-in a refresh renews, to the minting of the device's new tokens, so two
// sign-ins naming one device at once do not each find it free. Striped by
// user, account and device (signin_device_hold).
var signin_devices [16]sync.Mutex

// signin_device_hold takes the hold on a device of a user's account and
// answers the function that lets it go; nothing is held for no device. A
// holder never takes a second hold, which may be the stripe it holds, nor a
// closure (closure_holding): a closure is taken before a device's hold, never
// under one, as a sign-out takes them (clients_device_end, clients_departed).
func signin_device_hold(user string, account string, device string) func() {
	if device == "" {
		return func() {}
	}
	digest := fnv.New32a()
	digest.Write([]byte(user + "\x00" + account + "\x00" + device))
	hold := &signin_devices[digest.Sum32()%uint32(len(signin_devices))]
	hold.Lock()
	return hold.Unlock
}

// signin_minting runs as a sign-in's tokens are about to be minted, with the
// hold on its device taken where it has one; tests overlap sign-ins there.
var signin_minting = func() {}

// signin_spend ends the sign-in a refresh token renews and says whether this
// redeem ended it. Its row goes in one statement, as a request is taken
// (request_take), so of two redeems of one refresh token at once only the
// one that removed the row mints; the rest of what ending a token ends
// follows (token_delete). The error is a statement that failed, a write held
// up past its busy timeout say, which leaves the sign-in as it was: not one
// already ended, so the client is asked to come back (signin_busy) rather
// than told its refresh token is gone.
func signin_spend(hash string) (bool, error) {
	spent, err := db_open("db/users.db").row("delete from tokens where hash=? and kind=? returning hash", hash, token_signin)
	if err != nil {
		warn("Sign-in not ended for its refresh: %v", err)
		return false, err
	}
	if spent == nil {
		return false, nil
	}
	token_delete(hash)
	return true, nil
}

// signin_mint mints the tokens for a sign-in: an access token that expires
// when expiring is set, with a refresh token then, bound to the client, the
// account, the key and the device - the one named, else the one the scope
// asks for, else a new one - and to the hash of the minted password it was
// made with, if any, so it ends with that password.
func signin_mint(user *User, client string, name string, network string, account string, scope string, key string, device string, expiring bool, password string) (*signin_minted, error) {
	m := &signin_minted{device: device}
	if m.device == "" {
		m.device = signin_device(scope)
	}
	if m.device == "" {
		m.device = strings.ToUpper(random_alphanumeric(10))
	}
	if expiring {
		m.expires = now() + signin_access_lifetime
		m.refresh = token_generate()
	}
	m.token = token_generate()
	if m.token == "" {
		return nil, errors.New("no token")
	}
	refresh := ""
	if m.refresh != "" {
		refresh = token_hash(m.refresh)
	}
	signin_minting()
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device, password) values (?, ?, '', ?, ?, '', '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		token_hash(m.token), user.UID, name, json_encode(strings.Fields(scope)), now(), m.expires, token_signin, client, account, network, key, refresh, m.device, password)
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, ?)", token_hash(m.token), user.UID, now())
	if password_outlived(password, token_hash(m.token)) {
		return nil, signin_revoked
	}
	// A Matrix client's device is the account's from its sign-in, listed
	// among its devices before it makes a request.
	if network == "matrix" {
		if h := matrix_hosted_of(user, account_hosted_get(user, account)); h != nil {
			networks_database().exec("insert or ignore into devices (user, device, name, created) values (?, ?, ?, ?)", h.address, m.device, name, now())
		}
	}
	return m, nil
}

// signin_issue mints the tokens for a sign-in and answers them: an access
// token that lasts on the fediverse and expires elsewhere, with a refresh
// token where it expires, bound to the client, the account and the key.
func signin_issue(c *gin.Context, cl *signin_client, user *User, account string, scope string, key string, device string) {
	// A Matrix client names its device in the scope; one that is Mochi's own,
	// or another client's on the account, is not its to sign in as, since the
	// token would read that device's messages and could sign it out. The
	// device is held from the check to the minting (signin_device_hold). A
	// device named by the caller, a refresh's own, is held by the caller,
	// and a new one is random, which no other sign-in holds.
	if device == "" && cl.Network == "matrix" {
		named := signin_device(scope)
		if named != "" {
			release := signin_device_hold(user.UID, account, named)
			defer release()
			if !signin_device_free(user, cl.ID, account, named) {
				signin_fail(c, http.StatusBadRequest, "invalid_scope", "the device is not this client's")
				return
			}
		}
		// A device signed out while its user was suspended, whose keys
		// outlived the activation meant to take them, has them taken now, or
		// the client is asked to come back rather than given a session whose
		// keys could never go up beside them; the account's other such
		// devices go too, whatever device the client names.
		if err := clients_reclaim(user, account, named); err != nil {
			signin_unavailable(c, signin_busy, "the device could not be signed in now")
			return
		}
	}
	m, _ := signin_mint(user, cl.ID, cl.Name, cl.Network, account, scope, key, device, cl.Network != "fediverse", "")
	if m == nil {
		signin_fail(c, http.StatusInternalServerError, "server_error", "no token")
		return
	}
	token, refresh, expires, device := m.token, m.refresh, m.expires, m.device
	answer := map[string]any{
		"access_token": token,
		"token_type":   "Bearer",
		"scope":        scope,
		"created_at":   now(),
	}
	if key != "" {
		answer["token_type"] = "DPoP"
	}
	if expires > 0 {
		answer["expires_in"] = expires - now()
		answer["refresh_token"] = refresh
	}
	data := account_data(account_hosted_get(user, account))
	if did, _ := data["did"].(string); did != "" {
		answer["sub"] = did
	} else if cl.Network == "bluesky" {
		answer["sub"] = account_url(fmt.Sprint(data["domain"]), account)
	}
	if cl.Network == "matrix" {
		answer["device_id"] = device
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, answer)
}

// signin_token_refresh rotates a sign-in's tokens: the refresh token must be
// the client's, unused and within its life, and the proof by the bound key.
// The old tokens end. The new ones hold only the scopes the client may still
// ask for (signin_scope_allowed), so a sign-in made before a client was held
// to its scopes, or by a client whose document has narrowed since, keeps no
// more than it may now ask for. One whose user cannot take it now is refused
// and kept (signin_held) before its life is judged, which the time a
// suspension holds it does not count toward (tokens_restart).
func signin_token_refresh(c *gin.Context, cl *signin_client, key string) {
	// A token with no refresh token keeps none, but rows kept before kept
	// the empty one's hash: an empty refresh token refreshes nothing.
	if c.PostForm("refresh_token") == "" {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "a refresh token is required")
		return
	}
	// A read that fails, of the token, the user, the account or when the
	// token was last used, keeps the sign-in and asks the client to come
	// back, as a failed ending does (signin_busy), rather than telling it the
	// token is gone.
	t, err := signin_token_find("select hash, user, app, name, scopes, action, entity, created, expires, kind, client, account, network, jkt, refresh, device from tokens where refresh=? and kind=?", token_hash(c.PostForm("refresh_token")), token_signin)
	if err != nil {
		signin_unavailable(c, signin_busy, "the refresh token could not be renewed now")
		return
	}
	// One for an account reached elsewhere is refused before anything else
	// of it is told or ended (signin_arrived).
	arrived := false
	if t != nil && t.Client == cl.ID {
		if arrived, err = signin_token_arrived_read(c, t.User, t.Account); err != nil {
			signin_unavailable(c, signin_busy, "the refresh token could not be renewed now")
			return
		}
	}
	if !arrived {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the refresh token is unknown or another client's")
		return
	}
	// Nothing of the user is told to a request without the token's key.
	if t.JKT != "" && t.JKT != key {
		signin_fail(c, http.StatusBadRequest, "invalid_dpop_proof", "the proof is not by the token's key")
		return
	}
	user, err := signin_user(t.User)
	if err != nil {
		signin_unavailable(c, signin_busy, "the refresh token could not be renewed now")
		return
	}
	if signin_held(c, t, user) {
		return
	}
	idle, err := token_idle(t.Hash, t.Created)
	if err != nil {
		signin_unavailable(c, signin_busy, "the refresh token could not be renewed now")
		return
	}
	if idle > signin_refresh_lifetime {
		token_delete(t.Hash)
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the refresh token has expired")
		return
	}
	var row map[string]any
	if user != nil {
		if row, err = account_hosted_read(user, t.Account); err != nil {
			signin_unavailable(c, signin_busy, "the refresh token could not be renewed now")
			return
		}
	}
	if row == nil {
		token_delete(t.Hash)
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the account is gone")
		return
	}
	// A session of an account taken down waits for it to be restored.
	if signin_down(row) {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the account has been taken down")
		return
	}
	json.Unmarshal([]byte(t.ScopesDB), &t.Scopes)
	var kept []string
	for _, scope := range t.Scopes {
		if signin_scope_allowed(cl, scope) == "" {
			kept = append(kept, scope)
		}
	}
	// The device is held from the old tokens' end to the new ones' minting,
	// so no other client's sign-in finds it free between (signin_issue). A
	// redeem of the same refresh token that ended them first leaves this
	// one nothing to renew (signin_spend).
	release := signin_device_hold(t.User, t.Account, t.Device)
	defer release()
	spent, err := signin_spend(t.Hash)
	if err != nil {
		signin_unavailable(c, signin_busy, "the refresh token could not be renewed now")
		return
	}
	if !spent {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the refresh token is unknown or another client's")
		return
	}
	if len(t.Scopes) > 0 && len(kept) == 0 {
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "none of the sign-in's scopes is one the client may ask for")
		return
	}
	signin_issue(c, cl, user, t.Account, strings.Join(kept, " "), t.JKT, t.Device)
}

// signin_held refuses the refresh of a sign-in whose user cannot take it now,
// keeping it, and answers whether it did. One suspended, or whose files a
// restore is replacing, is asked to come back (signin_unavailable), as every
// other way in asks them: the suspension is lifted, the restore finishes. A
// closing user's goes as their network has a closing user's client go: a
// Matrix client renews, as the client interface keeps a closing user signed
// in (clients_closing_allowed), and a Bluesky app is refused as the app of an
// account taken down is (signin_down), as nothing of a closing user goes out
// to the network (xrpc_authorize). The user is the token's as read for the
// refresh (signin_user), nil where there is none.
func signin_held(c *gin.Context, t *Token, u *User) bool {
	if u == nil {
		return false
	}
	switch {
	case u.Suspended || user_pending(u):
		signin_unavailable(c, signin_waiting, "the account is suspended or being restored")
	case u.Status == "closing" && t.Network != "matrix":
		signin_fail(c, http.StatusBadRequest, "invalid_grant", "the account is closing")
	default:
		return false
	}
	return true
}

// signin_token_client answers a client's own token, for the calls a Mastodon
// app makes before any user signs in: a token of the client alone, bound to
// no account, which the engines take for the public reads only.
func signin_token_client(c *gin.Context, cl *signin_client) {
	if cl.Method != "secret" {
		signin_fail(c, http.StatusUnauthorized, "invalid_client", "client credentials need a secret")
		return
	}
	// The app's own token holds only scopes the app registered, as a
	// sign-in's does (request_build).
	scope := strings.Join(strings.Fields(c.PostForm("scope")), " ")
	// Held to the length a registration's scopes are: a scope under a
	// registered one passes by its prefix whatever follows, and is kept.
	if len(scope) > client_field_maximum {
		signin_fail(c, http.StatusBadRequest, "invalid_scope", "the scope is too long")
		return
	}
	registered := &Token{Scopes: strings.Fields(cl.Scopes)}
	for _, wanted := range strings.Fields(scope) {
		if !signin_scopes_check(registered, wanted) {
			signin_fail(c, http.StatusBadRequest, "invalid_scope", "the scope "+wanted+" is not one the app registered")
			return
		}
	}
	token := token_generate()
	db := db_open("db/networks.db")
	db.exec("insert into tokens (hash, client, scopes, created) values (?, ?, ?, ?)", token_hash(token), cl.ID, scope, now())
	db.exec("delete from tokens where client=? and rowid not in (select rowid from tokens where client=? order by rowid desc limit ?)", cl.ID, cl.ID, client_tokens_maximum)
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, map[string]any{"access_token": token, "token_type": "Bearer", "scope": scope, "created_at": now()})
}

// signin_revoke ends a token: an access or a refresh token of the client,
// for an account reached where the request arrived (signin_arrived). A
// Matrix client's sign-in is its device's session, which ends whole, as
// signing out ends it (clients_revoke). Answers 200 whatever happened, as the
// protocol asks, but where the token cannot be read now (signin_busy).
func signin_revoke(c *gin.Context) {
	cl := client_authenticate(c)
	if cl == nil {
		return
	}
	hash := token_hash(c.PostForm("token"))
	// A read that fails asks the client to come back, as the protocol has a
	// server that cannot revoke now answer, rather than answer it revoked.
	row, err := db_open("db/users.db").row("select hash, user, account, device from tokens where (hash=? or refresh=?) and kind=? and client=?", hash, hash, token_signin, cl.ID)
	arrived := false
	if err == nil && row != nil {
		arrived, err = signin_token_arrived_read(c, row_string(row, "user"), row_string(row, "account"))
	}
	if err != nil {
		signin_unavailable(c, signin_busy, "the token could not be revoked now")
		return
	}
	if arrived {
		ended, err := clients_revoke(row_string(row, "user"), row_string(row, "account"), row_string(row, "device"))
		if err != nil {
			signin_unavailable(c, signin_busy, "the token could not be revoked now")
			return
		}
		if !ended {
			token_delete(row_string(row, "hash"))
		}
	}
	db_open("db/networks.db").exec("delete from tokens where hash=? and client=?", hash, cl.ID)
	c.JSON(http.StatusOK, map[string]any{})
}

// signin_validate checks a token another client signed in with, for the
// engines: it must be a sign-in token within its life, for an account reached
// where the request arrived (signin_arrived), and bound to the key proving
// possession when it is bound at all. The proof is checked against
// the request. Answers the token, with its use recorded, or nil with the
// refusal written.
func signin_validate(c *gin.Context) *Token {
	header := c.GetHeader("Authorization")
	scheme, raw, _ := strings.Cut(header, " ")
	raw = strings.TrimSpace(raw)
	if raw == "" || (scheme != "Bearer" && scheme != "DPoP") {
		c.Header("WWW-Authenticate", `Bearer, DPoP algs="ES256"`)
		signin_fail(c, http.StatusUnauthorized, "invalid_token", "a token is required")
		return nil
	}
	t := token_lookup(raw)
	if t == nil || t.Kind != token_signin || !signin_token_arrived(c, t.User, t.Account) {
		c.Header("WWW-Authenticate", scheme+` error="invalid_token"`)
		signin_fail(c, http.StatusUnauthorized, "invalid_token", "the token is not valid")
		return nil
	}
	if t.JKT != "" {
		key, ok := signin_proof(c, raw, true, t.JKT)
		if !ok {
			return nil
		}
		if key != t.JKT {
			signin_fail(c, http.StatusUnauthorized, "invalid_token", "the proof is not by the token's key")
			return nil
		}
	}
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, ?) on conflict(hash) do update set used=excluded.used", t.Hash, t.User, now())
	return t
}

// === Minted passwords ===

// password_scram_iterations is the SCRAM iteration count a minted password's
// salted forms are made with.
const password_scram_iterations = 4096

// mochi.account.password(account, name) -> string: Mint a password for a hosted account, for a protocol that insists on one: a token the user types as the password in a Lemmy app, an XMPP client or a Matrix or Bluesky app that signs in the old way, named for the device it is for. Shown once and never stored; one per device. Revoked with mochi.token.delete. Requires accounts/write
func api_account_password(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, name string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "name", &name); err != nil {
		return nil, err
	}
	if err := require_permission(t, fn, "accounts/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if token_carried(t) {
		return sl_error(fn, "a credential carried in a URL cannot mint passwords")
	}
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 100 {
		return sl_error(fn, "a name for the device is required")
	}
	row := account_hosted_get(user, account)
	if row == nil {
		return sl_error(fn, "no such hosted account")
	}
	password := password_mint(user, account, row_string(row, "type"), name)
	if password == "" {
		return sl_error(fn, "cannot mint a password")
	}
	return sl.String(password), nil
}

// password_mint makes a password token for an account: stored hashed, with the
// SCRAM forms an XMPP server needs kept from the start.
func password_mint(user *User, account string, network string, name string) string {
	password := token_generate()
	if password == "" {
		return ""
	}
	password_store(user, account, network, name, password)
	return password
}

// password_store keeps a password for an account as password_mint keeps the
// ones it makes; a registration in development gives its own (clients.go).
// Its SCRAM form is the server's (RFC 5802 3): for each hash, the stored key
// a client's proof is checked against and the server key the server signs
// with, from which no client's proof can be made. It is kept under no app, as
// a sign-in is: it opens no app's routes, and the account's own Sessions page
// lists and revokes it (token_list_kind, mochi.token.delete).
func password_store(user *User, account string, network string, name string, password string) {
	// One salt for all of an account's passwords: a SCRAM exchange names
	// the salt before the client proves which password it holds, so the
	// server can try each only where they share it.
	salt := password_salt(user, account)
	keys := func(hasher func() hash.Hash) map[string]any {
		salted := sasl.SCRAMSaltPassword(hasher, []byte(password), salt, password_scram_iterations)
		stored := hasher()
		stored.Write(xmpp_hmac(hasher, salted, "Client Key"))
		return map[string]any{
			"stored": base64.StdEncoding.EncodeToString(stored.Sum(nil)),
			"server": base64.StdEncoding.EncodeToString(xmpp_hmac(hasher, salted, "Server Key")),
		}
	}
	scram := map[string]any{
		"salt":       base64.StdEncoding.EncodeToString(salt),
		"iterations": password_scram_iterations,
		"sha1":       keys(sha1.New),
		"sha256":     keys(sha256.New),
	}
	db_open("db/users.db").exec("insert into tokens (hash, user, app, name, scopes, action, entity, created, expires, kind, account, network, scram) values (?, ?, '', ?, '[]', '', '', ?, 0, ?, ?, ?, ?)",
		token_hash(password), user.UID, name, now(), token_password, account, network, json_encode(scram))
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, 0)", token_hash(password), user.UID)
}

// account_sought runs as an address is looked up (account_by_address). It
// does nothing; a test counts the lookups there.
var account_sought = func(network string, address string) {}

// account_domains are the domains an address on a network may be hosted
// on, read from the address alone, and whether it names any: the domain of
// user@domain or @user@domain on the fediverse and XMPP and of @user:domain
// on Matrix; for a Bluesky handle the handle itself, as a domain of its own,
// and the domain it is a name on. A DID names none.
func account_domains(network string, address string) ([]string, bool) {
	address = strings.ToLower(strings.TrimSpace(address))
	switch network {
	case "fediverse", "xmpp":
		_, domain, _ := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(address, "xmpp:"), "@"), "@")
		return []string{domain}, true
	case "matrix":
		_, domain, _ := strings.Cut(strings.TrimPrefix(address, "@"), ":")
		return []string{domain}, true
	case "bluesky":
		if strings.HasPrefix(address, "did:") {
			return nil, false
		}
		_, parent, _ := strings.Cut(address, ".")
		return []string{address, parent}, true
	}
	return nil, false
}

// account_by_address finds the hosted account an address names on a network:
// user@domain or @user@domain on the fediverse and XMPP, @user:domain on
// Matrix, handle.domain or a DID on Bluesky, through the handle registry.
func account_by_address(network string, address string) (*User, map[string]any) {
	account_sought(network, address)
	address = strings.ToLower(strings.TrimSpace(address))
	name, domain := "", ""
	switch network {
	case "fediverse", "xmpp":
		address = strings.TrimPrefix(strings.TrimPrefix(address, "xmpp:"), "@")
		name, domain, _ = strings.Cut(address, "@")
	case "matrix":
		if rest, ok := strings.CutPrefix(address, "@"); ok {
			name, domain, _ = strings.Cut(rest, ":")
		}
	case "bluesky":
		if strings.HasPrefix(address, "did:") {
			return account_by_did(address)
		}
		// A handle is a host, as the engine resolves it: a name on this
		// server's domain or one a user runs, or such a domain itself.
		return atproto_host_account(address)
	}
	if name == "" || domain == "" {
		return nil, nil
	}
	h := handle_lookup(domain, name)
	if h == nil || h.Kind != "handle" {
		return nil, nil
	}
	user := user_by_uid(h.User)
	if user == nil {
		return nil, nil
	}
	row := account_hosted(user, network, h.Domain, h.Name)
	if row == nil {
		return nil, nil
	}
	return user, row
}

// account_by_did finds the hosted Bluesky account with a DID, of an active
// user, through the registry of the identities the server holds
// (atproto_register): one lookup, then that user's account.
func account_by_did(did string) (*User, map[string]any) {
	row, _ := networks_database().row("select account, user from identities where did=?", did)
	if row == nil {
		return nil, nil
	}
	user := user_by_uid(row_string(row, "user"))
	if user == nil || user.Status != "active" || user.Suspended {
		return nil, nil
	}
	account := account_hosted_get(user, row_string(row, "account"))
	if account == nil || account["type"] != "bluesky" || atproto_did(account) != did {
		return nil, nil
	}
	return user, account
}

// password_check verifies a password typed to a protocol against the minted
// passwords of the account an address names on a network, and answers the
// user, the account and the password, whose name is its device's and whose
// hash a sign-in made with it keeps. The password's use is recorded. What is
// not a minted password is refused before the address is looked for.
func password_check(network string, address string, password string) (*User, map[string]any, *Token) {
	if !strings.HasPrefix(password, "mochi-") {
		return nil, nil, nil
	}
	user, row := account_by_address(network, address)
	if user == nil {
		return nil, nil, nil
	}
	t := token_lookup(password)
	if t == nil || t.Kind != token_password || t.User != user.UID || t.Account != row["id"] {
		return nil, nil, nil
	}
	password_used(t.Hash, t.User)
	password_read(t.Hash)
	return user, row, t
}

// password_check_here is password_check for a password typed where a request
// arrived: an account its apps reach elsewhere (signin_arrived) is refused
// before its passwords are tried, so none is read or marked used, as for an
// address that names no one. An address on no domain reached here
// (account_domains) is refused before it is looked up, so that the time an
// answer takes does not show whether another domain the server answers
// hosts it.
func password_check_here(c *gin.Context, network string, address string, password string) (*User, map[string]any, *Token) {
	if !strings.HasPrefix(password, "mochi-") {
		return nil, nil, nil
	}
	if domains, named := account_domains(network, address); named && !slices.ContainsFunc(domains, func(domain string) bool { return signin_here(c, signin_reached(network, domain)) }) {
		return nil, nil, nil
	}
	if user, row := account_by_address(network, address); user == nil || row == nil || !signin_arrived(c, row) {
		return nil, nil, nil
	}
	// The account answered is looked up again: it is the one checked.
	user, row, t := password_check(network, address, password)
	if row == nil || !signin_arrived(c, row) {
		return nil, nil, nil
	}
	return user, row, t
}

// password_read runs once a password has been read for a sign-in, before the
// sign-in is made. It does nothing; a test revokes the password there, as a
// revocation racing the sign-in would.
var password_read = func(hash string) {}

// signin_revoked refuses a sign-in whose password was revoked while it was
// being made.
var signin_revoked = errors.New("the password was revoked")

// password_held reports whether a minted password, by its hash, is kept.
func password_held(hash string) bool {
	held, _ := db_open("db/users.db").exists("select 1 from tokens where hash=? and kind=?", hash, token_password)
	return held
}

// password_outlived deletes a sign-in just written with a password since
// revoked, and reports so. Revoking a password deletes the sign-ins made with
// it, and a sign-in written after the revocation read the password before:
// asking once it is written leaves none behind. A sign-in made with no
// password always stands.
func password_outlived(password string, signin string) bool {
	if password == "" || password_held(password) {
		return false
	}
	token_delete(signin)
	return true
}

// password_used records a minted password's use.
func password_used(hash string, user string) {
	db_open("db/sessions.db").exec("insert into accesses (hash, user, used) values (?, ?, ?) on conflict(hash) do update set used=excluded.used", hash, user, now())
}

// password_salt is the salt an account's passwords are kept in SCRAM form
// with: the one its passwords already have, else a new one.
func password_salt(user *User, account string) []byte {
	rows, _ := db_open("db/users.db").rows("select scram from tokens where user=? and kind=? and account=? order by created", user.UID, token_password, account)
	for _, r := range rows {
		var scram struct {
			Salt string `json:"salt"`
		}
		if json.Unmarshal([]byte(row_string(r, "scram")), &scram) == nil {
			if salt, err := base64.StdEncoding.DecodeString(scram.Salt); err == nil && len(salt) > 0 {
				return salt
			}
		}
	}
	return []byte(random_alphanumeric(16))
}

// A password_salted is one minted password's SCRAM form for one hash: its
// salt and iterations, its stored key and server key, and the token it is
// the form of.
type password_salted struct {
	salt       []byte
	iterations int
	stored     []byte
	server     []byte
	token      string
}

// password_scram answers the SCRAM forms of an account's minted passwords for
// an XMPP server's challenge, each for the hash named, "sha1" or "sha256". The
// server tries each, since the client names no device.
func password_scram(network string, address string, algorithm string) []password_salted {
	user, row := account_by_address(network, address)
	if user == nil {
		return nil
	}
	rows, _ := db_open("db/users.db").rows("select hash, scram from tokens where user=? and kind=? and account=? order by created", user.UID, token_password, row["id"])
	type keys struct {
		Stored string `json:"stored"`
		Server string `json:"server"`
	}
	var out []password_salted
	for _, r := range rows {
		var scram struct {
			Salt       string `json:"salt"`
			Iterations int    `json:"iterations"`
			SHA1       keys   `json:"sha1"`
			SHA256     keys   `json:"sha256"`
		}
		if json.Unmarshal([]byte(row_string(r, "scram")), &scram) != nil {
			continue
		}
		salt, _ := base64.StdEncoding.DecodeString(scram.Salt)
		form := scram.SHA256
		if algorithm == "sha1" {
			form = scram.SHA1
		}
		stored, _ := base64.StdEncoding.DecodeString(form.Stored)
		server, _ := base64.StdEncoding.DecodeString(form.Server)
		if len(salt) == 0 || len(stored) == 0 || len(server) == 0 || scram.Iterations <= 0 {
			continue
		}
		out = append(out, password_salted{salt: salt, iterations: scram.Iterations, stored: stored, server: server, token: row_string(r, "hash")})
	}
	return out
}

// === Numbers for Lemmy clients ===
//
// Lemmy apps expect a whole number for every post, comment, community, person
// and message and send those numbers back. Each user's Lemmy engine numbers
// the items that user's apps see, in the user's networks.db, and translates
// both ways (decision 8).

// number_for gives an item its number for a user, the same one each time. The
// row is looked for before it is made, since an insert refused for the unique
// pair would still spend a number.
func number_for(user *User, kind string, id string) int64 {
	db := db_user(user, "networks")
	defer db.close()
	row, _ := db.row("select number from numbers where kind=? and id=?", kind, id)
	if row == nil {
		db.exec("insert or ignore into numbers (kind, id, created) values (?, ?, ?)", kind, id, now())
		row, _ = db.row("select number from numbers where kind=? and id=?", kind, id)
	}
	if row == nil {
		return 0
	}
	number, _ := row["number"].(int64)
	return number
}

// number_identifier answers the item a number names for a user, of the kind
// expected, or empty.
func number_identifier(user *User, kind string, number int64) string {
	row, _ := db_user_brief(user, "networks").row("select id from numbers where kind=? and number=?", kind, number)
	if row == nil {
		return ""
	}
	return row_string(row, "id")
}

// signin_scopes_check reports whether a token holds a scope, for the engines:
// the scope itself, or a wider one that covers it on the network: read for
// read:statuses, urn:matrix:client:api:* for what is under it. On the AT
// Protocol transition:generic covers every rpc:, repo: and blob: scope but
// the chat service's methods, which transition:chat.bsky covers, an rpc:
// scope covers the methods and the service it names (signin_rpc), and a
// blob: scope the media types it names (signin_blob_covers). No scope covers
// every other, and "transition", "rpc" and "blob" alone cover nothing.
func signin_scopes_check(t *Token, scope string) bool {
	chat := strings.HasPrefix(scope, "rpc:chat.bsky.")
	for _, held := range t.Scopes {
		switch {
		case held == scope:
			return true
		case held == "transition:generic" && (strings.HasPrefix(scope, "repo:") || strings.HasPrefix(scope, "blob:") || (strings.HasPrefix(scope, "rpc:") && !chat)):
			return true
		case (held == "blob" || strings.HasPrefix(held, "blob:") || strings.HasPrefix(held, "blob?")) && strings.HasPrefix(scope, "blob:"):
			if signin_blob_covers(held, strings.TrimPrefix(scope, "blob:")) {
				return true
			}
		case held == "transition:chat.bsky" && chat:
			return true
		case held == "rpc" || strings.HasPrefix(held, "rpc:") || strings.HasPrefix(held, "rpc?"):
			if signin_rpc_covers(held, scope) {
				return true
			}
		case held == "transition":
		case strings.HasPrefix(scope, held+":"):
			return true
		case strings.HasSuffix(held, ":*") && strings.HasPrefix(scope, strings.TrimSuffix(held, "*")):
			return true
		}
	}
	return false
}

// signin_rpc reads an rpc: scope: the methods it names and the service, from
// rpc:<method>?aud=<service> or rpc?lxm=<method>&lxm=...&aud=<service>, or
// false for one that names no method or not one service.
func signin_rpc(scope string) ([]string, string, bool) {
	rest, ok := strings.CutPrefix(scope, "rpc")
	if !ok {
		return nil, "", false
	}
	positional, query, _ := strings.Cut(rest, "?")
	var methods []string
	if positional != "" {
		method, ok := strings.CutPrefix(positional, ":")
		if !ok || method == "" {
			return nil, "", false
		}
		methods = append(methods, method)
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, "", false
	}
	methods = append(methods, values["lxm"]...)
	if len(methods) == 0 || len(values["aud"]) != 1 || values["aud"][0] == "" {
		return nil, "", false
	}
	return methods, values["aud"][0], true
}

// signin_blob_covers says whether a held blob: scope covers an upload of a
// media type: blob:<pattern> or blob?accept=<pattern>&accept=..., each pattern
// a type, a major type with /*, or */*. An upload of no declared type ("*/*")
// is covered by */* alone.
func signin_blob_covers(held string, media string) bool {
	var patterns []string
	if pattern, ok := strings.CutPrefix(held, "blob:"); ok {
		patterns = []string{pattern}
	} else if query, ok := strings.CutPrefix(held, "blob?"); ok {
		values, err := url.ParseQuery(query)
		if err != nil {
			return false
		}
		patterns = values["accept"]
	}
	major, _, _ := strings.Cut(media, "/")
	for _, pattern := range patterns {
		if pattern == "*/*" || pattern == media || (major != "*" && pattern == major+"/*") {
			return true
		}
	}
	return false
}

// signin_rpc_covers says whether a held rpc: scope covers a wanted one: each
// method wanted is named or "*", and the service is the one wanted or "*". A
// scope naming every method of every service covers nothing.
func signin_rpc_covers(held string, scope string) bool {
	methods, service, ok := signin_rpc(held)
	wanted, audience, valid := signin_rpc(scope)
	if !ok || !valid || (service != "*" && service != audience) {
		return false
	}
	for _, method := range wanted {
		if !slices.Contains(methods, method) && !(slices.Contains(methods, "*") && service != "*") {
			return false
		}
	}
	return true
}
