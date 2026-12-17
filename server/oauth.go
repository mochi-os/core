// Mochi server: OAuth2 / OIDC login (Google, GitHub, Microsoft, Facebook, X)
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/oauth2"
)

// oauth_provider holds the static configuration for one provider. OIDC
// providers (Google, Microsoft) fill discovery and rely on go-oidc to derive
// endpoints; plain OAuth2 providers (GitHub, Facebook, X) fill auth/token URLs
// directly and implement a profile fetcher.
type oauth_provider struct {
	name       string
	display    string
	oidc       bool
	discovery  func() string // OIDC only; may depend on tenant setting
	auth_url   string        // non-OIDC
	token_url  string        // non-OIDC
	scopes     []string
	fetch      func(ctx context.Context, token string) (*oauth_profile, error)
	extra_auth []oauth2.AuthCodeOption
	// network is set on a provider that links accounts on another network
	// (linked.go). It has no client of its own: Mastodon registers one per
	// server and Bluesky publishes a client document, and each keeps its
	// tokens on the account, so the ceremony carries its consent URL and the
	// protocol completes the callback.
	network string
}

// oauth_profile is the minimal identity we extract from any provider.
type oauth_profile struct {
	Subject  string
	Email    string
	Verified bool
	Name     string
}

// oauth_state is serialised into ceremonies.data during the round trip.
type oauth_state struct {
	Provider  string       `json:"provider"`
	Verifier  string       `json:"verifier"`
	Nonce     string       `json:"nonce"`
	Target    string       `json:"target"`
	Redirect  string       `json:"redirect"`
	Mode      string       `json:"mode,omitempty"`      // "mobile" for native-app flow
	Scheme    string       `json:"scheme,omitempty"`    // app deep-link scheme (mobile)
	Challenge string       `json:"challenge,omitempty"` // S256(verifier) for app exchange (mobile)
	Email     string       `json:"email,omitempty"`     // address the email-login flow is verifying
	Binding   string       `json:"binding,omitempty"`   // browser cookie a web login ceremony must present at the callback
	Session   string       `json:"session,omitempty"`   // the session a step-up began in, the only one its proof accrues to
	Join      bool         `json:"join,omitempty"`      // a web login the page began asking to join the browser's pending network identity
	Return    oauth_return `json:"return"`
	// A grant ceremony asks the provider for the scopes a capability needs
	// beside the identity, and lands the refresh token on the connected
	// account; the hint steers the provider to the account being re-consented.
	Capability string `json:"capability,omitempty"`
	Hint       string `json:"hint,omitempty"`
	// A network link carries the remote server and what its protocol needs
	// across the round trip: Mochi's client id on a Mastodon server; for
	// Bluesky the client id, its document's URL on the domain the ceremony
	// began on, the account's identifier, its authorization server and the
	// DPoP key the session is bound to; and for both the consent URL already
	// built, which the hop answers.
	Server     string `json:"server,omitempty"`
	Client     string `json:"client,omitempty"`
	Identifier string `json:"identifier,omitempty"`
	Issuer     string `json:"issuer,omitempty"`
	Key        string `json:"key,omitempty"`
	Consent    string `json:"consent,omitempty"`
	// State is the ceremony's id, the state parameter, for a protocol that
	// needs it before the ceremony is stored; it is the row's key, not data.
	State string `json:"-"`
}

// oauth_grant is what a grant ceremony asks for: a capability's scopes on
// the account the hint names, or on whichever account the user picks.
type oauth_grant struct {
	capability string
	hint       string
}

// oauth_binding_cookie ties a web LOGIN ceremony to the browser that began it -
// minted at /begin, stored in the row, required at the callback. Without it a
// captured callback URL, opened by a victim, signs them in as the attacker.
const oauth_binding_cookie = "oauth"

// oauth_binding_set writes the binding cookie, a credential (web_credentials),
// so at Path=/ as the __Host- prefix requires. Lax, not Strict: the callback is
// a top-level cross-site navigation, on which Strict cookies are withheld.
func oauth_binding_set(c *gin.Context, value string) {
	web_cookie_write(c, oauth_binding_cookie, value, 600)
}

// oauth_binding_unset clears the binding cookie once a ceremony has been
// presented, whatever the outcome.
func oauth_binding_unset(c *gin.Context) {
	web_cookie_unset(c, oauth_binding_cookie)
}

// oauth_return carries the values echoed to a native client on the deep-link
// redirect. Its Nonce is NOT the OIDC nonce: it lets the app reject an injected
// return, since the mochi:oauth-return activity is exported and BROWSABLE.
type oauth_return struct {
	Nonce string `json:"nonce,omitempty"`
}

var api_user_oauth = sls.FromStringDict(sl.String("mochi.user.oauth"), sl.StringDict{
	"link":   sl.NewBuiltin("mochi.user.oauth.link", api_user_oauth_link),
	"list":   sl.NewBuiltin("mochi.user.oauth.list", api_user_oauth_list),
	"unlink": sl.NewBuiltin("mochi.user.oauth.unlink", api_user_oauth_unlink),
	"verify": sls.FromStringDict(sl.String("mochi.user.oauth.verify"), sl.StringDict{
		"begin":  sl.NewBuiltin("mochi.user.oauth.verify.begin", api_user_oauth_verify_begin),
		"finish": sl.NewBuiltin("mochi.user.oauth.verify.finish", api_user_oauth_verify_finish),
	}),
})

// Cached go-oidc providers keyed by discovery URL. Discovery is a network call
// and we only want to do it once per process.
var (
	oidc_providers    = map[string]*oidc.Provider{}
	oidc_providers_mu sync.Mutex
	oauth_http_client = vendor_client(15 * time.Second)
)

// oauth_providers returns the registry of all providers we know about. Call
// it lazily so Microsoft's tenant setting can be read at dispatch time.
func oauth_providers() map[string]*oauth_provider {
	return map[string]*oauth_provider{
		"google": {
			name:      "google",
			display:   "Google",
			oidc:      true,
			discovery: func() string { return "https://accounts.google.com" },
			scopes:    []string{oidc.ScopeOpenID, "email", "profile"},
			extra_auth: []oauth2.AuthCodeOption{
				oauth2.SetAuthURLParam("prompt", "select_account"),
			},
		},
		"microsoft": {
			name:    "microsoft",
			display: "Microsoft",
			oidc:    true,
			discovery: func() string {
				tenant := setting_effective("oauth_microsoft_tenant")
				return "https://login.microsoftonline.com/" + tenant + "/v2.0"
			},
			scopes: []string{oidc.ScopeOpenID, "email", "profile"},
		},
		"github": {
			name:      "github",
			display:   "GitHub",
			auth_url:  "https://github.com/login/oauth/authorize",
			token_url: "https://github.com/login/oauth/access_token",
			scopes:    []string{"read:user", "user:email"},
			fetch:     oauth_github,
		},
		"facebook": {
			name:      "facebook",
			display:   "Facebook",
			auth_url:  "https://www.facebook.com/v19.0/dialog/oauth",
			token_url: "https://graph.facebook.com/v19.0/oauth/access_token",
			scopes:    []string{"public_profile", "email"},
			fetch:     oauth_facebook,
		},
		"x": {
			name:      "x",
			display:   "X",
			auth_url:  "https://twitter.com/i/oauth2/authorize",
			token_url: "https://api.twitter.com/2/oauth2/token",
			scopes:    []string{"users.read", "users.email", "tweet.read"},
			fetch:     oauth_x,
		},
		"mastodon": {name: "mastodon", display: "Mastodon", network: "mastodon"},
		"bluesky":  {name: "bluesky", display: "Bluesky", network: "bluesky"},
	}
}

// oauth_enabled reports whether a provider is configured and allowed. A
// provider is considered enabled iff auth_oauth is not "disabled" (the
// server-wide kill switch) and both a client ID and client secret are set. A
// network provider needs no client of its own and is always offered.
func oauth_enabled(name string) bool {
	if p := oauth_providers()[name]; p != nil && p.network != "" {
		return true
	}
	if !auth_method_allowed("oauth") {
		return false
	}
	if setting_effective("oauth_"+name+"_client_id") == "" {
		return false
	}
	if setting_effective("oauth_"+name+"_client_secret") == "" {
		return false
	}
	return true
}

// oauth_client_config builds the oauth2.Config for a provider using current
// settings. For OIDC providers the endpoint is taken from the cached discovery
// document; for plain OAuth2 providers it comes from the static registry.
func oauth_client_config(p *oauth_provider, redirect string) (*oauth2.Config, *oidc.Provider, error) {
	cfg := &oauth2.Config{
		ClientID:     setting_effective("oauth_" + p.name + "_client_id"),
		ClientSecret: setting_effective("oauth_" + p.name + "_client_secret"),
		RedirectURL:  redirect,
		Scopes:       p.scopes,
	}
	if !p.oidc {
		cfg.Endpoint = oauth2.Endpoint{AuthURL: p.auth_url, TokenURL: p.token_url}
		return cfg, nil, nil
	}
	provider, err := oauth_oidc_provider(p.discovery(), oauth_issuer_tenanted(p.name))
	if err != nil {
		return nil, nil, err
	}
	cfg.Endpoint = provider.Endpoint()
	return cfg, provider, nil
}

// oauth_oidc_provider fetches and caches an OIDC discovery document. A
// tenanted issuer (oauth_issuer_tenanted) publishes a document whose issuer is
// not the URL it is fetched from - Microsoft's shared endpoints name a template
// or one tenant - so its discovery skips that match, and each ID token's issuer
// is checked against the token's own tenant instead (oauth_oidc_profile).
func oauth_oidc_provider(issuer string, tenanted bool) (*oidc.Provider, error) {
	oidc_providers_mu.Lock()
	defer oidc_providers_mu.Unlock()
	if p, ok := oidc_providers[issuer]; ok {
		return p, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ctx = oidc.ClientContext(ctx, oauth_http_client)
	if tenanted {
		ctx = oidc.InsecureIssuerURLContext(ctx, issuer)
	}
	p, err := oidc.NewProvider(ctx, issuer)
	if err != nil {
		return nil, err
	}
	oidc_providers[issuer] = p
	return p, nil
}

// oauth_redirect returns the absolute callback URL for a provider: the public
// URL the owner set where the request came by its host, or with no request at
// hand (server_public_setting), and empty with neither, since no provider
// takes a bare path. Otherwise, for an ordinary provider, the host the request
// came by, whatever it is, as the setting promises where it is left empty: the
// provider refuses a redirect not registered with it, so a Host header naming
// another host takes no code there, and a ceremony begun on another domain
// comes back to it, where its browser's binding cookie is. A network provider
// is different: the server itself registers or publishes the redirect it
// builds - Mastodon's app registration, Bluesky's client document - so a
// callback on whatever host a client named would hand the code to that host.
// Its callback is only ever on a host the server answers for: a domain it
// serves by a row of its own (domain_hosted, as bluesky_client_base chooses),
// never one only a wildcard row matches, or plain HTTP on a loopback name
// (oauth_loopback) for a development instance reached from the machine
// itself; empty for any other, where no ceremony begins. It is written one
// way for each such host and port the server serves on - the name as
// domain_normalise writes it, on a port the configuration names
// (oauth_authority) - since each callback written another way would be a
// registration of its own on every Mastodon server named.
func oauth_redirect(c *gin.Context, provider string) string {
	if c == nil || c.Request == nil {
		if base := server_public_setting(""); base != "" {
			return base + "/_/auth/oauth/" + provider + "/callback"
		}
		return ""
	}
	return oauth_callback(provider, c.Request.Host, web_is_localhost(c))
}

// oauth_callback is oauth_redirect for a request that came by a host, from
// the machine itself where local is set.
func oauth_callback(provider string, host string, local bool) string {
	path := "/_/auth/oauth/" + provider + "/callback"
	if base := server_public_setting((&url.URL{Host: host}).Hostname()); base != "" {
		return base + path
	}
	scheme := "http"
	if web_https && !local {
		scheme = "https"
	}
	if p, ok := oauth_providers()[provider]; ok && p.network == "" {
		return scheme + "://" + host + path
	}
	name, port := host, ""
	if n, p, err := net.SplitHostPort(host); err == nil {
		name, port = n, p
	}
	// A Bluesky ceremony's redirect is the one its client document names
	// (bluesky_client_base), which bluesky_prepare sets in place of this.
	if served := domain_normalise(name); served != "" && domain_hosted(served) {
		return scheme + "://" + oauth_authority(scheme, served, port) + path
	}
	if local && oauth_loopback(host) {
		return "http://" + oauth_authority("http", strings.ToLower(strings.TrimSuffix(strings.Trim(name, "[]"), ".")), port) + path
	}
	return ""
}

// oauth_authority is a network provider's callback authority on a name the
// server answers for: the name, with the port the Host header names only
// where the configuration has the server serve plain HTTP on it
// (web_served_plain) and it is not the scheme's own, and with none
// otherwise. The socket a request reached is no guide: a proxy on the same
// machine reaches the server's own port whatever port its clients reached,
// and names none in the Host header it passes on, where the callback is on
// the proxy's own. A port the server does not serve on is no callback of its
// own. HTTPS is only ever served on 443 (web_endpoints), so an https
// callback carries no port.
func oauth_authority(scheme string, name string, port string) string {
	if scheme == "http" && port != "80" && web_served_plain(port) {
		return net.JoinHostPort(name, port)
	}
	if strings.Contains(name, ":") {
		return "[" + name + "]"
	}
	return name
}

// oauth_built says whether oauth_redirect builds a callback for a provider
// still: as it builds one for a request that came by the callback's own
// host, from elsewhere or from the machine itself. One written another way -
// in other letters, with a trailing dot or a port the server does not serve
// on, on a name only a wildcard row matches, by a build from before each host
// had one callback, or on a domain the server no longer serves - is asked
// for no more.
func oauth_built(provider string, redirect string) bool {
	address, err := url.Parse(redirect)
	if err != nil || address.Host == "" {
		return false
	}
	for _, local := range []bool{false, true} {
		if oauth_callback(provider, address.Host, local) == redirect {
			return true
		}
	}
	return false
}

// oauth_loopback reports whether a request's host names this machine's own
// loopback interface: localhost, a name under it, or a loopback address, with
// any port. A request from the machine itself (web_is_localhost) is not
// enough on its own: behind a proxy on the same machine every request comes
// from there, carrying whatever Host its client wrote, while a callback on a
// loopback name can only ever reach the browser's own machine.
func oauth_loopback(host string) bool {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = strings.ToLower(strings.TrimSuffix(strings.Trim(host, "[]"), "."))
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// oauth_pkce generates a 64-character code verifier and its S256 challenge.
func oauth_pkce() (verifier, challenge string) {
	verifier = random_alphanumeric(64)
	return verifier, oauth_challenge(verifier)
}

// oauth_challenge is the S256 challenge of a PKCE verifier.
func oauth_challenge(verifier string) string {
	h := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(h[:])
}

// oauth_login_target redirects the browser to the login page carrying an
// error code. Used for every refusal path in the callback handler so the
// frontend can show a toast.
func oauth_error_redirect(c *gin.Context, code string, extras map[string]string) {
	q := url.Values{}
	q.Set("oauth_error", code)
	for k, v := range extras {
		if v != "" {
			q.Set(k, v)
		}
	}
	c.Redirect(http.StatusFound, "/login/?"+q.Encode())
}

// ============================================================================
// HTTP handlers
// ============================================================================

// oauth_target_maximum and oauth_email_maximum bound the page to return to and
// the typed address web_oauth_begin keeps in a ceremony row for an anonymous
// caller: a path on this server, and a mailbox, which is never longer than 254.
const (
	oauth_target_maximum = 2048
	oauth_email_maximum  = 254
)

// POST /_/auth/oauth/:provider/begin
// Body: {target, link}. Returns {url} to redirect the browser to.
func web_oauth_begin(c *gin.Context) {
	name := c.Param("provider")
	reg := oauth_providers()
	provider, ok := reg[name]
	// A network provider has no callback on a host the server does not answer
	// for (oauth_redirect), so it begins nothing there.
	if !ok || !oauth_enabled(name) || oauth_redirect(c, name) == "" {
		respond_error(c, http.StatusNotFound, "unknown_provider", "errors.unknown_provider", nil)
		return
	}

	var body struct {
		Target    string `json:"target"`
		Link      bool   `json:"link"`
		Mode      string `json:"mode"`      // "mobile" for native-app flow
		Scheme    string `json:"scheme"`    // app deep-link scheme (mobile only)
		Challenge string `json:"challenge"` // base64url(sha256(app_verifier)) (mobile only)
		Email     string `json:"email"`     // typed address (email-login flow); binds OAuth to that account
		Token     string `json:"token"`     // step-up re-authentication proof (link only)
		Server    string `json:"server"`    // the account's server (a Mastodon sign-in)
		Handle    string `json:"handle"`    // the account's handle (a Bluesky sign-in)
		Join      bool   `json:"join"`      // the browser's pending network identity joins this login
	}
	// An empty body is a legitimate "web login, no options" request, so io.EOF
	// is not an error here; anything else is a malformed body that would
	// otherwise start a ceremony with every field zeroed.
	if err := c.ShouldBindJSON(&body); err != nil && err != io.EOF {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	// The ceremony row keeps the target and the address as sent, for anyone
	// who asks; a path and an address have lengths no real one passes.
	if len(body.Target) > oauth_target_maximum || len(body.Email) > oauth_email_maximum {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	// A network provider signs a user in, from the web login page or a native
	// app; a link goes through mochi.account.link instead.
	if provider.network != "" && (body.Link || !network_login_offered(name, c)) {
		respond_error(c, http.StatusNotFound, "unknown_provider", "errors.unknown_provider", nil)
		return
	}

	// Reduce the caller's mode to the two this endpoint offers. The third,
	// "reauthentication", is minted only by the step-up builtin, which always
	// owns the ceremony; accepting it here let a web caller start an unbound
	// login ceremony, since neither the binding cookie nor the check on it
	// applies to that mode. An unrecognised mode is a plain web login, not an
	// error: the field is an opt-in to the native flow, not a required one.
	if body.Mode != "mobile" {
		body.Mode = ""
	}
	// Kept in a web login's ceremony (oauth_ceremony_prepare) for the login
	// its callback makes (network_login_apply).
	if body.Join {
		c.Set("network_login_join", true)
	}

	// Mobile flow validation: the scheme must be the Mochi app's "mochi",
	// and the PKCE challenge is mandatory so we can prove the exchange came
	// from the same app instance that started the flow.
	if body.Mode == "mobile" {
		if !oauth_valid_mobile_scheme(body.Scheme) {
			respond_error(c, http.StatusBadRequest, "invalid_scheme", "errors.invalid_scheme", nil)
			return
		}
		if len(body.Challenge) < 32 || len(body.Challenge) > 128 {
			respond_error(c, http.StatusBadRequest, "invalid_challenge", "errors.invalid_challenge", nil)
			return
		}
	}

	if provider.network != "" {
		network_login_begin(c, provider, body.Target, body.Mode, body.Scheme, body.Challenge, body.Server, body.Handle)
		return
	}

	// Linking requires an authenticated session, stored in the ceremony row. The
	// settings app runs sandboxed, so cookies aren't sent - fall back to the
	// Bearer token, as websockets do.
	var link_user string
	if body.Link {
		user := web_auth(c)
		if user == nil {
			auth_header := c.GetHeader("Authorization")
			if strings.HasPrefix(auth_header, "Bearer ") {
				token := strings.TrimPrefix(auth_header, "Bearer ")
				if uid, _, err := jwt_verify(token); err == nil && uid != "" {
					user = user_by_uid(uid)
				}
			}
		}
		if user == nil {
			respond_error(c, http.StatusUnauthorized, "not_authenticated", "errors.not_authenticated", nil)
			return
		}
		// Linking ADDS a way to sign in and outlives every later passphrase, passkey
		// and TOTP change, so a session alone is not enough - the same gate as
		// passkey register, TOTP setup, recovery codes and unlink.
		if !reauthentication_consume(user, web_session(c), body.Token) {
			respond_error(c, http.StatusForbidden, "reauthentication_required", "errors.reauthentication_required", nil)
			return
		}
		link_user = user.UID
	}

	auth_url, returned, err := oauth_begin_ceremony(c, provider, name, link_user, body.Target, body.Mode, body.Scheme, body.Challenge, body.Email, nil)
	if err != nil {
		warn("OAuth begin: %v", err)
		respond_error(c, http.StatusServiceUnavailable, "provider_unavailable", "errors.provider_unavailable", nil)
		return
	}
	// The return nonce goes only to a native client: it is the app's means of
	// telling its own deep-link return from an injected one, and the web flow
	// has no equivalent exposure (a browser redirect cannot be delivered by a
	// third party the way an exported activity's intent can).
	if body.Mode == "mobile" {
		c.JSON(http.StatusOK, gin.H{"url": auth_url, "nonce": returned})
		return
	}
	c.JSON(http.StatusOK, gin.H{"url": auth_url})
}

// oauth_begin_ceremony generates the PKCE verifier/state, stores the oauth
// ceremony - carrying user_id for the link, grant and step-up flows, and the
// caller's result challenge for the app/popup exchange - and returns the URL
// the browser visits to reach the provider's consent. Shared by the web begin
// handler, the account grant builtin and the step-up verify.begin builtin.
func oauth_begin_ceremony(c *gin.Context, provider *oauth_provider, name, user_id, target, mode, scheme, challenge, email string, grant *oauth_grant) (string, string, error) {
	state, st := oauth_ceremony_prepare(c, name, user_id, target, mode, scheme, challenge, email)
	if grant != nil {
		st.Capability = grant.capability
		st.Hint = grant.hint
	}
	return oauth_ceremony_begin(c, provider, name, user_id, state, st)
}

// oauth_ceremony_prepare makes a ceremony's state and id, for a caller to add
// to before oauth_ceremony_begin stores it.
func oauth_ceremony_prepare(c *gin.Context, name, user_id, target, mode, scheme, challenge, email string) (string, *oauth_state) {
	verifier, _ := oauth_pkce()
	state := random_alphanumeric(32)
	nonce := random_alphanumeric(32)
	// Minted for every ceremony, not just mobile ones, so the value is never
	// absent when a mode is added later; only the deep-link redirect echoes it.
	returned := random_alphanumeric(32)

	// A web login ceremony is bound to the browser that began it; the other
	// kinds carry their own binding (see oauth_binding_cookie).
	binding := ""
	if user_id == "" && mode == "" {
		binding = random_alphanumeric(32)
	}

	return state, &oauth_state{
		Provider:  name,
		Verifier:  verifier,
		Nonce:     nonce,
		Target:    target,
		Redirect:  oauth_redirect(c, name),
		Mode:      mode,
		Scheme:    scheme,
		Challenge: challenge,
		Email:     email,
		Binding:   binding,
		Join:      binding != "" && c != nil && c.GetBool("network_login_join"),
		Return:    oauth_return{Nonce: returned},
		State:     state,
	}
}

// oauth_ceremony_begin stores a prepared ceremony, bound to the user when one
// began it, and returns the URL the browser visits and the return nonce. A
// ceremony with no callback (oauth_redirect) - a network provider's prepared
// on a host the server does not answer for, or any prepared with no request
// and no public URL - is refused.
func oauth_ceremony_begin(c *gin.Context, provider *oauth_provider, name string, user_id string, state string, st *oauth_state) (string, string, error) {
	if st.Redirect == "" {
		return "", "", refuse(http.StatusNotFound, "errors.unknown_provider", nil)
	}
	consent, err := oauth_consent_url(provider, name, state, st)
	if err != nil {
		return "", "", err
	}
	data, err := json.Marshal(st)
	if err != nil {
		return "", "", err
	}
	if st.Binding != "" {
		oauth_binding_set(c, st.Binding)
	}

	db_open("db/sessions.db").exec(
		"insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'oauth', ?, ?, ?, ?)",
		state, user_id, []byte(state), string(data), now()+600)

	// A link or grant ceremony begins inside the shell's sandboxed iframe,
	// which may hand the top window only a same-origin URL: it starts at
	// /start, where the session that owns the row is sent on to the consent.
	if oauth_session_bound(st.Mode, user_id) {
		return "/_/auth/oauth/" + name + "/start?state=" + state, st.Return.Nonce, nil
	}
	return consent, st.Return.Nonce, nil
}

// oauth_session_bound reports whether a ceremony is bound to the session that
// began it, as a web link or grant is: /start sends only that session on to
// the consent, and oauth_ceremony_bound admits only it at the callback. A
// mobile ceremony is bound by its PKCE verifier and a step-up by its own user,
// neither of which the system browser's session could vouch for.
func oauth_session_bound(mode, user string) bool {
	return user != "" && mode != "mobile" && mode != "reauthentication"
}

// oauth_consent_url builds the provider's authorisation URL for a ceremony.
// It is built from the stored state, so the URL /start answers is the one
// /begin would have answered a top-window caller.
func oauth_consent_url(provider *oauth_provider, name, state string, st *oauth_state) (string, error) {
	// A network link's consent was built when the ceremony was prepared, by
	// the protocol that pushed or registered what it names.
	if provider.network != "" {
		if st.Consent == "" {
			return "", fmt.Errorf("the %s link has no consent", name)
		}
		return st.Consent, nil
	}
	cfg, _, err := oauth_client_config(provider, st.Redirect)
	if err != nil {
		return "", fmt.Errorf("provider config error (%s): %w", name, err)
	}
	if st.Capability != "" {
		cfg.Scopes = append(append([]string{}, cfg.Scopes...), oauth_grants[name][st.Capability]...)
	}

	opts := []oauth2.AuthCodeOption{
		oauth2.SetAuthURLParam("code_challenge", oauth_challenge(st.Verifier)),
		oauth2.SetAuthURLParam("code_challenge_method", "S256"),
	}
	if provider.oidc {
		opts = append(opts, oidc.Nonce(st.Nonce))
	}
	if st.Capability != "" {
		// A grant needs a refresh token, which the provider hands out only
		// for offline access and only on a consent it shows; every scope
		// granted before stays on the one token. The hint steers the consent
		// to the account being re-consented, else the user picks one.
		opts = append(opts, oauth2.AccessTypeOffline, oauth2.SetAuthURLParam("include_granted_scopes", "true"))
		if st.Hint != "" {
			opts = append(opts, oauth2.SetAuthURLParam("prompt", "consent"), oauth2.SetAuthURLParam("login_hint", st.Hint))
		} else {
			opts = append(opts, oauth2.SetAuthURLParam("prompt", "consent select_account"))
		}
	} else {
		opts = append(opts, provider.extra_auth...)
	}
	return cfg.AuthCodeURL(state, opts...), nil
}

// GET /_/auth/oauth/:provider/start?state=
// Sends the session that began a link or grant ceremony on to the provider's
// consent. Such a ceremony begins inside the shell's sandboxed iframe, which
// may hand the top window only a same-origin URL, so /begin answers this path
// for it and the browser leaves the site from here. The row is read, not
// consumed: the callback does that, and a hop presented by the wrong browser
// must not end the ceremony for the right one.
func web_oauth_start(c *gin.Context) {
	name := c.Param("provider")
	provider, ok := oauth_providers()[name]
	if !ok || !oauth_enabled(name) {
		respond_error(c, http.StatusNotFound, "unknown_provider", "errors.unknown_provider", nil)
		return
	}
	state := c.Query("state")
	row, _ := db_open("db/sessions.db").row("select user, data from ceremonies where id=? and type='oauth' and expires>?", state, now())
	var st oauth_state
	if row == nil || json.Unmarshal([]byte(as_string(row["data"])), &st) != nil || st.Provider != name {
		oauth_error_redirect(c, "state_invalid", nil)
		return
	}
	owner := as_string(row["user"])
	user := web_auth(c)
	if !oauth_session_bound(st.Mode, owner) || user == nil || user.UID != owner {
		audit_login_failed(owner, rate_limit_client_ip(c), "oauth_session_mismatch")
		oauth_error_redirect(c, "state_invalid", nil)
		return
	}
	consent, err := oauth_consent_url(provider, name, state, &st)
	if err != nil {
		warn("OAuth start: %v", err)
		oauth_error_redirect(c, "provider_error", nil)
		return
	}
	c.Redirect(http.StatusFound, consent)
}

// GET /_/auth/oauth/:provider/callback
// Handles the redirect from the provider and either logs the user in, creates
// a new account, or links the provider to an existing account.
func web_oauth_callback(c *gin.Context) {
	name := c.Param("provider")
	reg := oauth_providers()
	provider, ok := reg[name]
	if !ok || !oauth_enabled(name) {
		oauth_error_redirect(c, "unknown_provider", nil)
		return
	}

	perr := c.Query("error")
	state := c.Query("state")
	code := c.Query("code")
	if perr != "" && (provider.network == "" || state == "") {
		oauth_error_redirect(c, "access_denied", nil)
		return
	}
	if state == "" || (code == "" && perr == "") {
		oauth_error_redirect(c, "state_invalid", nil)
		return
	}

	st, link_user, ok := oauth_callback_ceremony(c, name, state)
	if !ok {
		return
	}
	// A web login the page began asking to join the browser's pending network
	// identity joins it (network_login_apply).
	if st.Join && st.Binding != "" {
		c.Set("network_login_join", true)
	}

	// A network link completes in its protocol, bound to the user's session
	// as a grant is; a refused consent goes back to the app's target. A
	// network sign-in, bound to the browser as a web login is or to a native
	// app's PKCE challenge as a mobile login is, completes in its protocol too
	// and then signs the user in.
	if provider.network != "" {
		if link_user == "" && (st.Mode == "" || st.Mode == "mobile") {
			if perr != "" {
				network_login_refuse(c, st, "access_denied")
				return
			}
			linked_login(c, provider.network, st, code)
			return
		}
		if st.Mode == "reauthentication" && link_user != "" {
			linked_reauthenticate(c, provider.network, st, link_user, code, perr)
			return
		}
		if link_user == "" || (st.Mode != "account" && st.Mode != "mobile") {
			oauth_error_redirect(c, "state_invalid", nil)
			return
		}
		if perr != "" {
			linked_link_failed(c, st, "access_denied")
			return
		}
		linked_callback(c, provider.network, st, link_user, code)
		return
	}

	cfg, oidc_prov, err := oauth_client_config(provider, st.Redirect)
	if err != nil {
		warn("OAuth callback: provider config error (%s): %v", name, err)
		oauth_error_redirect(c, "provider_error", nil)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, oauth2.HTTPClient, oauth_http_client)

	token, err := cfg.Exchange(ctx, code, oauth2.VerifierOption(st.Verifier))
	if err != nil {
		warn("OAuth callback: token exchange failed (%s): %v", name, err)
		oauth_error_redirect(c, "provider_error", nil)
		return
	}

	var profile *oauth_profile
	if provider.oidc {
		profile, err = oauth_oidc_profile(ctx, oidc_prov, cfg.ClientID, token, st.Nonce, oauth_issuer_tenanted(name))
	} else {
		profile, err = provider.fetch(ctx, token.AccessToken)
	}
	if err != nil {
		warn("OAuth callback: profile fetch failed (%s): %v", name, err)
		oauth_error_redirect(c, "provider_error", nil)
		return
	}
	if profile.Subject == "" {
		oauth_error_redirect(c, "provider_error", nil)
		return
	}

	switch oauth_callback_destination(st, link_user) {
	case oauth_destination_grant:
		oauth_grant_apply(c, name, profile, token, st, link_user)
	case oauth_destination_mobile_grant:
		oauth_mobile_grant(c, name, profile, token, st, link_user)
	case oauth_destination_reauthentication:
		if user := user_by_uid(link_user); user != nil {
			oauth_reauthenticate(c, name, profile, user, st)
		} else {
			oauth_reauthentication_refused(c, st)
		}
	case oauth_destination_mobile_link:
		oauth_mobile_link(c, name, profile, st, link_user)
	case oauth_destination_link:
		oauth_link(c, name, profile, link_user, st.Target)
	case oauth_destination_mobile_login:
		oauth_mobile_login(c, name, profile, st)
	default:
		oauth_login(c, name, profile, st.Target, st.Email)
	}
}

// Where a resolved callback goes. Named rather than inlined into the switch
// above so the routing can be asserted directly: which of these a ceremony
// reaches is a security property, not a detail. A mobile link that reaches
// oauth_destination_link is the browser writing a link it cannot authorise.
const (
	oauth_destination_login            = "login"
	oauth_destination_link             = "link"
	oauth_destination_mobile_login     = "mobile_login"
	oauth_destination_mobile_link      = "mobile_link"
	oauth_destination_reauthentication = "reauthentication"
	oauth_destination_grant            = "grant"
	oauth_destination_mobile_grant     = "mobile_grant"
)

// oauth_callback_destination decides which completion a resolved ceremony
// takes. The mobile cases are separate from their browser twins because the
// party the ceremony is bound to differs - see oauth_ceremony_bound.
func oauth_callback_destination(st *oauth_state, link_user string) string {
	switch {
	case st.Mode == "reauthentication" && link_user != "":
		return oauth_destination_reauthentication
	case st.Mode == "grant" && link_user != "":
		return oauth_destination_grant
	case link_user != "" && st.Mode == "mobile" && st.Capability != "":
		return oauth_destination_mobile_grant
	case link_user != "" && st.Mode == "mobile":
		return oauth_destination_mobile_link
	case link_user != "":
		return oauth_destination_link
	case st.Mode == "mobile":
		return oauth_destination_mobile_login
	default:
		return oauth_destination_login
	}
}

// oauth_callback_ceremony resolves and consumes the ceremony a callback names.
// On failure it has already written the error redirect. The row is consumed
// before the binding check, so a callback in the wrong browser is dead after.
func oauth_callback_ceremony(c *gin.Context, name, state string) (*oauth_state, string, bool) {
	row, _ := ceremony_take("user, data", "id=? and type='oauth'", state)
	if row == nil {
		audit_login_failed("", rate_limit_client_ip(c), "oauth_state_invalid")
		oauth_error_redirect(c, "state_invalid", nil)
		return nil, "", false
	}

	var st oauth_state
	if err := json.Unmarshal([]byte(row["data"].(string)), &st); err != nil {
		oauth_error_redirect(c, "state_invalid", nil)
		return nil, "", false
	}
	if st.Provider != name {
		oauth_error_redirect(c, "state_invalid", nil)
		return nil, "", false
	}

	var link_user string
	if row["user"] != nil {
		link_user, _ = row["user"].(string)
	}

	if reason := oauth_ceremony_bound(c, &st, link_user); reason != "" {
		audit_login_failed(link_user, rate_limit_client_ip(c), reason)
		oauth_error_redirect(c, "state_invalid", nil)
		return nil, "", false
	}
	return &st, link_user, true
}

// oauth_ceremony_bound checks that whoever presents a callback may complete the
// ceremony, returning the audit reason when they may not. Web login: the /begin
// binding cookie. Web link: the session, since the settings app's sandboxed
// iframe cannot set a cookie. Mobile: nothing here - bound at /exchange by the
// PKCE verifier. Step-up: the ceremony's user here; its proof is bound to the
// session that began it as it completes (oauth_reauthentication_complete).
func oauth_ceremony_bound(c *gin.Context, st *oauth_state, link_user string) string {
	switch {
	case st.Mode == "mobile":
		return ""
	// Step-up carries its binding in the ceremony's own user, so it needs no
	// cookie - but only when a user is actually on the row. Without that
	// condition the mode is a way to ask for a login ceremony that nothing
	// binds; the destination switch above already pairs the two the same way.
	case st.Mode == "reauthentication" && link_user != "":
		return ""
	case link_user != "":
		user := web_auth(c)
		if user == nil || user.UID != link_user {
			return "oauth_session_mismatch"
		}
		return ""
	default:
		presented := web_cookie_get(c, oauth_binding_cookie, "")
		oauth_binding_unset(c)
		if st.Binding == "" || presented == "" || subtle.ConstantTimeCompare([]byte(presented), []byte(st.Binding)) != 1 {
			return "oauth_binding_mismatch"
		}
		return ""
	}
}

// oauth_link attaches an OAuth identity to an already-authenticated user. The
// callback handler routes here when the ceremony row has a non-null user.
func oauth_link(c *gin.Context, provider string, p *oauth_profile, user_id string, target string) {
	target = redirect_local(target)
	if target == "" {
		target = "/login/settings/oauth"
	}
	sep := "?"
	if strings.Contains(target, "?") {
		sep = "&"
	}

	if !oauth_link_apply(provider, p, user_id) {
		// Linking failures redirect back to the target (user is authenticated)
		// rather than /login/, which would log them out of the UI's view.
		c.Redirect(http.StatusFound, target+sep+"oauth_error=already_linked")
		return
	}

	c.Redirect(http.StatusFound, target+sep+"oauth_linked="+provider)
}

// oauth_link_apply writes the identity link and reports whether it took: false
// only when this (provider, subject) already belongs to a different user.
func oauth_link_apply(provider string, p *oauth_profile, user_id string) bool {
	db := db_open("db/users.db")

	owner := ""
	if row, _ := db.row("select user from oauth where provider=? and subject=?", provider, p.Subject); row != nil {
		owner, _ = row["user"].(string)
	}

	switch {
	case owner == "":
		db.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, ?, ?, ?, ?, ?, ?)",
			user_id, provider, p.Subject, p.Email, boolint(p.Verified), p.Name, now())
		oauth_verification_record(db, provider, p.Subject, user_id)
	case owner == user_id:
		oauth_update_profile(db, provider, p)
		oauth_verification_record(db, provider, p.Subject, user_id)
	default:
		return false
	}
	account_oauth_linked(user_id, provider, p)
	return true
}

// oauth_grant_apply completes a grant ceremony: the provider's refresh token
// and the scopes it granted land on the connected account the identity is,
// created when the identity is new to the user. The browser goes back to the
// app's target with granted=<capability> and the account's id, or with
// grant_error naming why not.
func oauth_grant_apply(c *gin.Context, provider string, p *oauth_profile, token *oauth2.Token, st *oauth_state, user_id string) {
	target := redirect_local(st.Target)
	if target == "" {
		target = "/"
	}
	sep := "?"
	if strings.Contains(target, "?") {
		sep = "&"
	}
	scopes, code := oauth_grant_scopes(provider, st.Capability, token)
	if code == "" {
		var id string
		id, code = oauth_grant_store(user_id, provider, p, token.RefreshToken, scopes)
		if code == "" {
			c.Redirect(http.StatusFound, target+sep+"granted="+url.QueryEscape(st.Capability)+"&account="+url.QueryEscape(id))
			return
		}
	}
	c.Redirect(http.StatusFound, target+sep+"grant_error="+code)
}

// oauth_grant_scopes reads what the provider granted, or why the grant
// failed: "provider_error" for an answer without a refresh token, "denied"
// when the user withheld a scope the capability needs.
func oauth_grant_scopes(provider, capability string, token *oauth2.Token) ([]string, string) {
	if token.RefreshToken == "" {
		warn("OAuth grant: %s answered without a refresh token", provider)
		return nil, "provider_error"
	}
	scopes := oauth_token_scopes(token)
	if len(scopes) == 0 {
		// A provider that does not name the scopes granted is taken at its
		// word for the ones asked for.
		scopes = append([]string{}, oauth_grants[provider][capability]...)
	}
	for _, needed := range oauth_grants[provider][capability] {
		if !slices.Contains(scopes, needed) {
			return nil, "denied"
		}
	}
	return scopes, ""
}

// oauth_grant_store lands a grant on the identity's account, made when new:
// the refresh token replaces the last, and the scopes join those held. Answers
// the account's id, or "provider_error" for a user that is gone.
func oauth_grant_store(user_id, provider string, p *oauth_profile, refresh string, scopes []string) (string, string) {
	user := user_by_uid(user_id)
	if user == nil {
		return "", "provider_error"
	}
	db := db_user(user, "user")
	defer db.close()
	row, _ := db.row("select id, data from accounts where type=? and identifier=?", provider, p.Subject)
	held := []string{}
	id := ""
	if row != nil {
		id = row_string(row, "id")
		held = oauth_account_scopes(row)
	}
	for _, scope := range scopes {
		if !slices.Contains(held, scope) {
			held = append(held, scope)
		}
	}
	data := json_encode(map[string]any{"refresh": refresh, "scopes": held})
	label := p.Email
	if label == "" {
		label = p.Name
	}
	if row == nil {
		id = uid()
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, ?, ?, ?, ?, ?, ?)",
			id, provider, label, p.Subject, data, now(), now())
	} else {
		db.account_set(id, map[string]any{"data": data, "verified": now()})
		oauth_sources_forget(id)
	}
	return id, ""
}

// oauth_mobile_grant completes a grant ceremony a native app began. As with
// a mobile link, nothing is written here: the callback's browser proves
// neither the app nor the user, so the grant is stashed under the PKCE
// challenge and landed at /exchange. A consent that withheld a scope, or a
// provider that gave no refresh token, ends the ceremony here with the error
// the web path answers.
func oauth_mobile_grant(c *gin.Context, provider string, p *oauth_profile, token *oauth2.Token, st *oauth_state, link_user string) {
	scopes, code := oauth_grant_scopes(provider, st.Capability, token)
	if code != "" {
		oauth_mobile_error_named(c, st, oauth_grant_return, code, nil)
		return
	}
	exchange, err := oauth_mobile_store(st.Challenge, map[string]any{
		"grant":      true,
		"user":       link_user,
		"provider":   provider,
		"capability": st.Capability,
		"refresh":    token.RefreshToken,
		"scopes":     scopes,
		"profile": map[string]any{
			"subject":  p.Subject,
			"email":    p.Email,
			"verified": p.Verified,
			"name":     p.Name,
		},
	})
	if err != nil {
		oauth_mobile_error_named(c, st, oauth_grant_return, "server_error", nil)
		return
	}
	oauth_mobile_redirect_named(c, st, oauth_grant_return, exchange, "", nil)
}

// oauth_token_scopes reads the scopes a token answer names, space-separated
// as OAuth writes them.
func oauth_token_scopes(token *oauth2.Token) []string {
	raw, _ := token.Extra("scope").(string)
	return strings.Fields(raw)
}

// oauth_account_revoke tells the provider the account's grant is over, so a
// removed account's refresh token stops working at the provider too. Best
// effort: the row goes whether or not the provider answers.
func oauth_account_revoke(row map[string]any) {
	ptype, _ := row["type"].(string)
	if ptype != "google" {
		return
	}
	raw, _ := row["data"].(string)
	var data struct {
		Refresh string `json:"refresh"`
	}
	if raw != "" {
		json.Unmarshal([]byte(raw), &data)
	}
	if data.Refresh == "" {
		return
	}
	go func() {
		response, err := oauth_http_client.PostForm("https://oauth2.googleapis.com/revoke", url.Values{"token": {data.Refresh}})
		if err != nil {
			info("OAuth revoke: google: %v", err)
			return
		}
		response.Body.Close()
	}()
}

// oauth_mobile_link completes a link ceremony a native app began. The link is
// NOT written here - the callback's browser proves nothing about the app or the
// user; it is stashed under the PKCE challenge and written at /exchange.
func oauth_mobile_link(c *gin.Context, provider string, p *oauth_profile, st *oauth_state, link_user string) {
	code, err := oauth_mobile_store(st.Challenge, map[string]any{
		"link":     true,
		"user":     link_user,
		"provider": provider,
		"profile": map[string]any{
			"subject":  p.Subject,
			"email":    p.Email,
			"verified": p.Verified,
			"name":     p.Name,
		},
	})
	if err != nil {
		oauth_mobile_error_named(c, st, oauth_link_return, "server_error", nil)
		return
	}
	oauth_mobile_redirect_named(c, st, oauth_link_return, code, "", nil)
}

// oauth_login looks up an existing identity or creates a new user.
func oauth_login(c *gin.Context, provider string, p *oauth_profile, target, expect_email string) {
	db := db_open("db/users.db")

	var user_id string
	row, _ := db.row("select user from oauth where provider=? and subject=?", provider, p.Subject)
	if row != nil {
		user_id, _ = row["user"].(string)
	}

	// Started from the email-entry login flow: the OAuth is verifying a specific
	// identified account, so it must resolve to exactly that account - never a
	// different account the provider happens to be linked to, and never a fresh
	// signup. The discoverable landing path passes no email and is unaffected.
	if expect_email != "" {
		matched := false
		if user_id != "" {
			if u := user_entering(user_id); u != nil && u.Username == email_address(expect_email) {
				matched = true
			}
		}
		if !matched {
			// The provider proved the very account the address names, and an
			// administrator has suspended it: say so, as the sign-in below
			// would. A provider account linked to another account, or to
			// none, learns nothing of the named one.
			if user_id != "" {
				if suspended, _ := db.exists("select 1 from users where uid=? and username=? and suspended=1", user_id, email_address(expect_email)); suspended {
					audit_login_failed(expect_email, rate_limit_client_ip(c), "suspended")
					oauth_error_redirect(c, "suspended", nil)
					return
				}
			}
			audit_login_failed(expect_email, rate_limit_client_ip(c), "oauth_account_mismatch")
			oauth_error_redirect(c, "account_mismatch", nil)
			return
		}
	}

	if user_id != "" {
		// Existing linked account, which may not have chosen its identity yet.
		user := user_entering(user_id)
		if user == nil {
			// Suspension first: "provider_error" blames the identity provider
			// for what is purely this account's own state, so the user retries
			// with the same provider and concludes it is broken.
			if user_suspended(user_id) {
				audit_login_failed(p.Email, rate_limit_client_ip(c), "suspended")
				oauth_error_redirect(c, "suspended", nil)
				return
			}
			audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_user_missing")
			oauth_error_redirect(c, "provider_error", nil)
			return
		}
		// Refuse only if the user has explicitly disabled OAuth as a login
		// factor. OAuth is its own factor (not the email factor), so
		// auth_remaining_oauth clears only the oauth requirement - every other
		// required method (email, passkey, authenticator) must still complete.
		if !user_method_allowed(user, "oauth") {
			audit_login_failed(user.Username, rate_limit_client_ip(c), "oauth_disabled")
			oauth_error_redirect(c, "oauth_disallowed", nil)
			return
		}

		oauth_update_profile(db, provider, p)
		// The identity's account row: made at the link, and here for a link
		// made before accounts held sign-ins.
		account_oauth_linked(user.UID, provider, p)
		oauth_verification_record(db, provider, p.Subject, user.UID)

		oauth_login_complete(c, user, target)
		return
	}

	// Unknown identity — attempt signup.
	if !setting_signup_enabled() {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_signup_disabled")
		oauth_error_redirect(c, "signup_disabled", nil)
		return
	}
	if !p.Verified {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_email_unverified")
		oauth_error_redirect(c, "email_unverified", map[string]string{"provider": provider})
		return
	}
	if p.Email == "" {
		oauth_error_redirect(c, "email_unverified", map[string]string{"provider": provider})
		return
	}

	// Refuse to auto-link by email — see plan decision 6. The user must log
	// in through their existing factor and then link from auth settings.
	if exists, _ := db.exists("select 1 from users where username=?", email_address(p.Email)); exists {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_email_exists")
		oauth_error_redirect(c, "email_exists", map[string]string{"provider": provider, "email": p.Email})
		return
	}

	user, reason := user_create(p.Email)
	if user == nil {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_"+reason)
		oauth_error_redirect(c, "provider_error", nil)
		return
	}

	db.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, ?, ?, ?, ?, ?, ?)",
		user.UID, provider, p.Subject, p.Email, boolint(p.Verified), p.Name, now())
	oauth_verification_record(db, provider, p.Subject, user.UID)
	account_oauth_linked(user.UID, provider, p)

	// Seed the mochi_me cookie with the provider's name and email so the
	// /login/identity form can prefill the name input. The cookie is read by
	// the frontend (lib/profile-cookie.ts), so it must NOT be HttpOnly.
	oauth_set_profile_cookie(c, p)

	auth_redirect_login(c, user, app_login_route("identity"))
}

// oauth_login_complete signs in a user a provider has proved. OAuth proves a
// linked account, not the email factor, so any methods the user requires must
// still be completed as MFA: this factor is folded into any pending partial -
// an OAuth round-trip from the /codes page continues the sequence begun by
// another factor - and the browser goes to the codes page while any remain.
func oauth_login_complete(c *gin.Context, user *User, target string) {
	_, remaining := partial_continue(c, user, "oauth")
	if len(remaining) > 0 {
		// If email is one of them, send the code now, as the other
		// non-email first factors (TOTP, passkey) do, and tell the /codes
		// page why when none was sent.
		query := url.Values{}
		if reason := auth_code_further(c, user, remaining); reason != "" {
			query.Set("code", reason)
		}
		// Carry the requested destination through the MFA hop so the
		// /codes page can honour it after the last factor completes.
		if local := redirect_local(target); local != "" && local != "/" {
			query.Set("redirect", local)
		}
		codes := "/login/codes"
		if len(query) > 0 {
			codes += "?" + query.Encode()
		}
		c.Redirect(http.StatusFound, codes)
		return
	}
	auth_redirect_login(c, user, target)
}

// oauth_set_profile_cookie writes the mochi_me JSON cookie that the login
// app's identity form reads on mount. Mirrors the frontend writer in
// apps/login/web/src/lib/profile-cookie.ts.
func oauth_set_profile_cookie(c *gin.Context, p *oauth_profile) {
	profile := map[string]string{}
	if p.Name != "" {
		profile["name"] = p.Name
	}
	if p.Email != "" {
		profile["email"] = p.Email
	}
	if len(profile) == 0 {
		return
	}
	data, err := json.Marshal(profile)
	if err != nil {
		return
	}
	secure := web_https && !web_is_localhost(c)
	// Lax, not Strict: the callback is a top-level cross-site navigation, on which
	// Strict cookies are withheld. http.SetCookie directly, not Gin's helper: Gin
	// encodes spaces as '+', which decodeURIComponent keeps.
	http.SetCookie(c.Writer, &http.Cookie{
		Name:     "mochi_me",
		Value:    url.PathEscape(string(data)),
		MaxAge:   7 * 86400,
		Path:     "/",
		Secure:   secure,
		HttpOnly: false,
		SameSite: http.SameSiteLaxMode,
	})
}

// ============================================================================
// Provider-specific profile fetchers
// ============================================================================

// oauth_issuer_unpinned reports whether the configured Microsoft tenant is one
// of the multi-tenant endpoints, whose tokens carry a per-tenant issuer that
// cannot match the discovery document.
func oauth_issuer_unpinned() bool {
	switch setting_effective("oauth_microsoft_tenant") {
	case "common", "organizations", "consumers":
		return true
	}
	return false
}

// oauth_issuer_tenanted reports whether a provider's tokens are checked against
// their own tenant rather than against the discovery document's issuer: only
// Microsoft's, and only on a multi-tenant endpoint.
func oauth_issuer_tenanted(provider string) bool {
	return provider == "microsoft" && oauth_issuer_unpinned()
}

// oauth_microsoft_issuer is the issuer Microsoft gives a token from a tenant.
func oauth_microsoft_issuer(tenant string) string {
	return "https://login.microsoftonline.com/" + tenant + "/v2.0"
}

// oauth_oidc_profile verifies the ID token returned by an OIDC provider and
// extracts the profile claims we care about.
func oauth_oidc_profile(ctx context.Context, provider *oidc.Provider, client_id string, token *oauth2.Token, nonce string, tenanted bool) (*oauth_profile, error) {
	raw, ok := token.Extra("id_token").(string)
	if !ok || raw == "" {
		return nil, errors.New("missing id_token")
	}
	// The library's issuer check is skipped only where it cannot be satisfied:
	// a Microsoft multi-tenant endpoint mints tokens whose issuer embeds the
	// real tenant id, which never equals the discovery issuer. Such a token is
	// held instead to the issuer Microsoft documents for multi-tenant apps, the
	// one its own tenant claim names. Every other provider - Google, and a
	// Microsoft deployment pinned to one tenant - keeps the library's check.
	verifier := provider.Verifier(&oidc.Config{
		ClientID:        client_id,
		SkipIssuerCheck: tenanted,
	})
	idt, err := verifier.Verify(ctx, raw)
	if err != nil {
		return nil, err
	}
	if idt.Nonce != nonce {
		return nil, errors.New("nonce mismatch")
	}
	if tenanted {
		var tenancy struct {
			Tenant string `json:"tid"`
		}
		if err := idt.Claims(&tenancy); err != nil {
			return nil, err
		}
		if tenancy.Tenant == "" || idt.Issuer != oauth_microsoft_issuer(tenancy.Tenant) {
			return nil, fmt.Errorf("issuer %q does not belong to tenant %q", idt.Issuer, tenancy.Tenant)
		}
	}
	var claims struct {
		Sub           string `json:"sub"`
		Email         string `json:"email"`
		EmailVerified *bool  `json:"email_verified"`
		Name          string `json:"name"`
	}
	if err := idt.Claims(&claims); err != nil {
		return nil, err
	}
	verified := false
	if claims.EmailVerified != nil && *claims.EmailVerified {
		verified = true
	}

	// Fall back to the /userinfo endpoint when the ID token omits name or email
	// (e.g. Google returns minimal claims on prompt=none refreshes). UserInfo
	// is the OIDC-standard place for profile data.
	if claims.Name == "" || claims.Email == "" {
		ts := oauth2.StaticTokenSource(token)
		if ui, err := provider.UserInfo(ctx, ts); err == nil {
			var extra struct {
				Name          string `json:"name"`
				EmailVerified *bool  `json:"email_verified"`
			}
			_ = ui.Claims(&extra)
			if claims.Name == "" {
				claims.Name = extra.Name
			}
			if claims.Email == "" {
				claims.Email = ui.Email
			}
			if !verified && ((extra.EmailVerified != nil && *extra.EmailVerified) || ui.EmailVerified) {
				verified = true
			}
		}
	}

	return &oauth_profile{
		Subject:  claims.Sub,
		Email:    claims.Email,
		Verified: verified,
		Name:     claims.Name,
	}, nil
}

// oauth_github fetches a GitHub profile. GitHub does not issue ID tokens and
// email may be hidden in the profile — fall back to /user/emails and pick the
// primary verified entry.
func oauth_github(ctx context.Context, token string) (*oauth_profile, error) {
	var profile struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
		Name  string `json:"name"`
		Email string `json:"email"`
	}
	if err := oauth_get_json(ctx, "https://api.github.com/user", token, true, &profile); err != nil {
		return nil, err
	}

	verified := false
	email := profile.Email
	if email != "" {
		verified = true // GitHub only returns a public email if the user has verified it.
	} else {
		var emails []struct {
			Email    string `json:"email"`
			Primary  bool   `json:"primary"`
			Verified bool   `json:"verified"`
		}
		if err := oauth_get_json(ctx, "https://api.github.com/user/emails", token, true, &emails); err != nil {
			return nil, err
		}
		for _, e := range emails {
			if e.Primary && e.Verified {
				email = e.Email
				verified = true
				break
			}
		}
	}

	name := profile.Name
	if name == "" {
		name = profile.Login
	}

	return &oauth_profile{
		Subject:  fmt.Sprintf("%d", profile.ID),
		Email:    email,
		Verified: verified,
		Name:     name,
	}, nil
}

// oauth_facebook fetches a Facebook Graph API profile. Facebook does not
// expose an email_verified claim; treat a present email as verified because
// Meta verifies addresses at account creation time.
func oauth_facebook(ctx context.Context, token string) (*oauth_profile, error) {
	var profile struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Email string `json:"email"`
	}
	url := "https://graph.facebook.com/v19.0/me?fields=id,name,email"
	if err := oauth_get_json(ctx, url, token, false, &profile); err != nil {
		return nil, err
	}
	return &oauth_profile{
		Subject:  profile.ID,
		Email:    profile.Email,
		Verified: profile.Email != "",
		Name:     profile.Name,
	}, nil
}

// oauth_x fetches an X (Twitter) v2 API profile. The operator must enable the
// `users.email` scope on their X app for `confirmed_email` to appear.
func oauth_x(ctx context.Context, token string) (*oauth_profile, error) {
	var resp struct {
		Data struct {
			ID             string `json:"id"`
			Name           string `json:"name"`
			Username       string `json:"username"`
			ConfirmedEmail string `json:"confirmed_email"`
		} `json:"data"`
	}
	url := "https://api.twitter.com/2/users/me?user.fields=confirmed_email,name,username"
	if err := oauth_get_json(ctx, url, token, false, &resp); err != nil {
		return nil, err
	}
	name := resp.Data.Name
	if name == "" {
		name = resp.Data.Username
	}
	return &oauth_profile{
		Subject:  resp.Data.ID,
		Email:    resp.Data.ConfirmedEmail,
		Verified: resp.Data.ConfirmedEmail != "",
		Name:     name,
	}, nil
}

// oauth_get_json issues a GET with a bearer token and decodes the JSON body
// into out. github=true sets the GitHub-required User-Agent and Accept headers.
func oauth_get_json(ctx context.Context, url, token string, github bool, out any) error {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if github {
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("User-Agent", "Mochi/"+build_version)
	} else {
		req.Header.Set("Accept", "application/json")
	}
	resp, err := oauth_http_client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// ============================================================================
// Starlark API
// ============================================================================

// mochi.user.oauth.list() -> list: Identities linked to the current user, each with its provider, email, name, when it was linked (created), when it last served as a step-up factor (used), whether a step-up can use it now (verify), and for a network's sign-in the address of the linked account it signs in with (account, empty otherwise)
func api_user_oauth_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	db := db_open("db/users.db")
	rows, err := db.rows("select id, provider, subject, email, name, created from oauth where user=? order by created asc", user.UID)
	if err != nil {
		return sl_error(fn, "database error")
	}

	lasts := oauth_verification_lasts(user.UID)
	for _, r := range rows {
		id, _ := r["id"].(int64)
		r["used"] = lasts[id]
		r["verify"] = oauth_verifiable(row_string(r, "provider"), thread_request(t))
		r["account"] = oauth_network_account(user, row_string(r, "provider"), row_string(r, "subject"))
		delete(r, "id")
		delete(r, "subject")
	}
	return sl_encode(rows), nil
}

// oauth_network_account answers the address of the linked network account a
// network's sign-in signs in with, or "" for another provider's identity or
// one whose account is no longer linked. Unlinking such a sign-in leaves the
// account, so the settings page names it.
func oauth_network_account(user *User, provider string, subject string) string {
	p, ok := oauth_providers()[provider]
	if !ok || p.network == "" || subject == "" {
		return ""
	}
	for _, row := range accounts_network(user, p.network) {
		if account_data(row)["id"] == subject {
			return row_string(row, "identifier")
		}
	}
	return ""
}

// oauth_verifiable reports whether verify.begin takes a provider: one this
// server offers, and a network's only where its accounts sign users in here,
// on the request's host, or with no request on any (network_login_offered).
func oauth_verifiable(name string, c *gin.Context) bool {
	provider, ok := oauth_providers()[name]
	return ok && oauth_enabled(name) && (provider.network == "" || network_login_offered(name, c))
}

// mochi.user.oauth.link(provider, target?) -> dict | None: Begin linking a
// provider's sign-in to the current user, answering {url} for the browser to
// visit, or None when the provider is unknown or not enabled. The provider's
// callback writes the link and returns the browser to target, a local path.
// Linking adds a way to sign in, so the caller gates it on a step-up, as it
// does unlink. This is how the sandboxed settings app links: its requests
// reach the begin route as cross-site, which that route refuses.
func api_user_oauth_link(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	action, _ := t.Local("action").(*Action)
	if action == nil || action.web == nil {
		return sl_error(fn, "no request context")
	}

	var name, target string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "provider", &name, "target?", &target); err != nil {
		return sl_error(fn, "%v", err)
	}
	provider, ok := oauth_providers()[name]
	if !ok || !oauth_enabled(name) || provider.network != "" {
		return sl.None, nil
	}

	url, _, err := oauth_begin_ceremony(action.web, provider, name, user.UID, target, "", "", "", "", nil)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(map[string]any{"url": url}), nil
}

// api_user_oauth_verify_begin is mochi.user.oauth.verify.begin(provider,
// challenge, scheme?) -> {url, nonce?}: start an OAuth re-authentication for
// the current user. challenge is base64url(sha256(verifier)) the caller holds;
// the proof is retrieved afterwards with verify.finish(verifier). A native app
// names its scheme: its consent completes in a browser holding no session of
// ours, so the callback hands the app a code through its deep link instead,
// with the nonce returned here, and the app redeems it with verify.finish.
func api_user_oauth_verify_begin(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := reauthentication_permission(t, fn); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	action, _ := t.Local("action").(*Action)
	if action == nil || action.web == nil {
		return sl_error(fn, "no request context")
	}

	var name, challenge, scheme string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "provider", &name, "challenge", &challenge, "scheme?", &scheme); err != nil {
		return sl_error(fn, "%v", err)
	}
	if len(challenge) < 32 || len(challenge) > 128 {
		return sl_error(fn, "invalid challenge")
	}
	if scheme != "" && !oauth_valid_mobile_scheme(scheme) {
		return sl_error(fn, "invalid scheme")
	}
	// The proof accrues to the session asking for it and is spent only from
	// there; a caller with none could spend a proof accrued to "no session",
	// which any browser holding no cookie of ours would complete.
	session := reauthentication_session(t)
	if session == "" {
		return sl_error(fn, "no session")
	}

	if !oauth_verifiable(name, thread_request(t)) {
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.unknown_provider", nil))
	}
	provider := oauth_providers()[name]
	// Only a provider the user has actually linked can re-authenticate them.
	if linked, _ := db_open("db/users.db").exists("select 1 from oauth where user=? and provider=?", user.UID, name); !linked {
		return sl_error(fn, "provider not linked")
	}

	// A Mastodon or Bluesky account consents on its own server, which the
	// linked identity names.
	if provider.network != "" {
		url, nonce, err := linked_reauthentication_begin(action.web, provider, user, challenge, session, scheme)
		if err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl_encode(oauth_reauthentication_begun(url, nonce, scheme)), nil
	}

	// The ceremony records the session asking for the proof, which is the
	// only one it accrues to (oauth_reauthentication_complete).
	state, st := oauth_ceremony_prepare(action.web, name, user.UID, "", "reauthentication", scheme, challenge, "")
	st.Session = session
	url, nonce, err := oauth_ceremony_begin(action.web, provider, name, user.UID, state, st)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(oauth_reauthentication_begun(url, nonce, scheme)), nil
}

// oauth_reauthentication_begun is what verify.begin answers: the consent to
// open and, for a native app, the nonce its deep-link return will carry.
func oauth_reauthentication_begun(url string, nonce string, scheme string) map[string]any {
	if scheme == "" {
		return map[string]any{"url": url}
	}
	return map[string]any{"url": url, "nonce": nonce}
}

// api_user_oauth_verify_finish is mochi.user.oauth.verify.finish(verifier,
// code?) -> {token}|{remaining}|None: retrieve the step-up proof the OAuth
// popup produced, keyed by the verifier's S256, or redeem the code a native
// app's deep link carried. Single-use; None if absent, expired, redeemed from
// another session, or the authenticated provider account was not linked to
// this user.
func api_user_oauth_verify_finish(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := reauthentication_permission(t, fn); err != nil {
		return sl_error(fn, "%v", err)
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	var verifier, code string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "verifier", &verifier, "code?", &code); err != nil {
		return sl_error(fn, "%v", err)
	}

	h := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(h[:])

	if code != "" {
		result := oauth_reauthentication_redeem(user, reauthentication_session(t), challenge, code)
		if result == nil {
			return sl.None, nil
		}
		return sl_encode(result), nil
	}

	// Two users may legitimately hold the same challenge now that it is not a
	// key; the user filter is what makes each take its own row.
	row, _ := ceremony_take("id, data", "challenge=? and type='reauthentication_oauth' and user=?", []byte(challenge), user.UID)
	if row == nil {
		return sl.None, nil
	}

	var result map[string]any
	if err := json.Unmarshal([]byte(row["data"].(string)), &result); err != nil {
		return sl.None, nil
	}
	return sl_encode(result), nil
}

// oauth_reauthenticate completes an OAuth step-up for an identity already
// linked to the user (oauth_reauthentication_complete). A mismatched account
// proves nothing, so finish gets None.
func oauth_reauthenticate(c *gin.Context, provider string, p *oauth_profile, user *User, st *oauth_state) {
	users := db_open("db/users.db")
	owned := oauth_reauthentication_owned(users, provider, p.Subject, user)
	if owned {
		oauth_update_profile(users, provider, p)
	}
	oauth_reauthentication_complete(c, users, provider, p.Subject, user, st, owned)
}

// oauth_verify_return is the deep-link name a native app's step-up returns on.
const oauth_verify_return = "oauth-verify-return"

// oauth_reauthentication_lifetime is how long the code a native step-up's
// return carries stays good: the app's time to come back to the foreground.
const oauth_reauthentication_lifetime = 120

// oauth_reauthentication_complete ends a step-up whose consent the provider
// has answered. The proof accrues only to the session that began the step-up,
// and only on that session's own device: a consent finished in another
// browser proves nothing to whoever began it, or a stolen session could begin
// a step-up and have its owner, signed in at the provider, open the link.
// The web popup's browser must carry that session's cookie. A native app's
// browser holds no session of ours, so its return carries a one-time code to
// the app's deep link, which the app redeems from its own session
// (oauth_reauthentication_redeem); delivered to another device, the code
// reaches no app holding the session that began the step-up.
func oauth_reauthentication_complete(c *gin.Context, users *DB, provider string, subject string, user *User, st *oauth_state, owned bool) {
	if st.Scheme != "" {
		if !owned || st.Session == "" {
			oauth_mobile_error_named(c, st, oauth_verify_return, "reauthentication_failed", nil)
			return
		}
		code, err := oauth_reauthentication_hold(user, provider, subject, st)
		if err != nil {
			oauth_mobile_error_named(c, st, oauth_verify_return, "server_error", nil)
			return
		}
		oauth_mobile_redirect_named(c, st, oauth_verify_return, code, "", nil)
		return
	}
	finishing := web_session_held(c, user)
	if owned && st.Session != "" && subtle.ConstantTimeCompare([]byte(finishing), []byte(st.Session)) == 1 {
		oauth_reauthentication_prove(users, provider, subject, user, st.Session, st.Challenge)
	}
	oauth_reauthenticate_page(c)
}

// oauth_reauthentication_refused ends a step-up that proved nothing, in the
// shape its client waits for: the popup closes, or the native app is told.
func oauth_reauthentication_refused(c *gin.Context, st *oauth_state) {
	if st.Scheme != "" && oauth_valid_mobile_scheme(st.Scheme) {
		oauth_mobile_error_named(c, st, oauth_verify_return, "reauthentication_failed", nil)
		return
	}
	oauth_reauthenticate_page(c)
}

// oauth_reauthentication_held is what a native step-up's return code stands
// for until the app redeems it.
type oauth_reauthentication_held struct {
	Provider string `json:"provider"`
	Subject  string `json:"subject"`
	Session  string `json:"session"`
}

// oauth_reauthentication_hold stores the outcome of a native step-up's consent
// under a fresh code, bound to the user, the challenge and the session that
// began it. Nothing is proved yet: the factor accrues when the app redeems it.
func oauth_reauthentication_hold(user *User, provider string, subject string, st *oauth_state) (string, error) {
	code := random_alphanumeric(32)
	body, err := json.Marshal(oauth_reauthentication_held{Provider: provider, Subject: subject, Session: st.Session})
	if err != nil {
		return "", err
	}
	if _, err := db_open("db/sessions.db").internal.Exec(
		"insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'reauthentication_exchange', ?, ?, ?, ?)",
		code, user.UID, []byte(st.Challenge), string(body), now()+oauth_reauthentication_lifetime); err != nil {
		return "", err
	}
	return code, nil
}

// oauth_reauthentication_redeem spends the code a native step-up's return
// carried, from the session that began the step-up, and advances the oauth
// factor there. The code is gone whatever the outcome, so it is tried once.
// Nil when the code is unknown or expired, the verifier is not the one the
// step-up began with, the session is another, or the identity is no longer
// one the user may step up with.
func oauth_reauthentication_redeem(user *User, session string, challenge string, code string) map[string]any {
	db := db_open("db/sessions.db")
	row, _ := db.row("select challenge, data from ceremonies where id=? and type='reauthentication_exchange' and user=? and expires>?", code, user.UID, now())
	if row == nil {
		return nil
	}
	// Settled by the delete: of two redemptions of one code, only the one
	// whose delete took the row goes on.
	deleted, err := db.internal.Exec("delete from ceremonies where id=? and type='reauthentication_exchange'", code)
	if err != nil {
		return nil
	}
	if taken, _ := deleted.RowsAffected(); taken != 1 {
		return nil
	}
	if subtle.ConstantTimeCompare([]byte(row_string(row, "challenge")), []byte(challenge)) != 1 {
		return nil
	}
	var held oauth_reauthentication_held
	if json.Unmarshal([]byte(row_string(row, "data")), &held) != nil {
		return nil
	}
	if session == "" || subtle.ConstantTimeCompare([]byte(held.Session), []byte(session)) != 1 {
		return nil
	}
	users := db_open("db/users.db")
	if !oauth_reauthentication_owned(users, held.Provider, held.Subject, user) {
		return nil
	}
	oauth_verification_record(users, held.Provider, held.Subject, user.UID)
	token, remaining := reauthentication_advance(user, session, "oauth")
	if token != "" {
		return map[string]any{"token": token}
	}
	return map[string]any{"remaining": remaining}
}

// oauth_reauthentication_owned reports whether an identity the provider has
// just proved is linked to the user stepping up, as a way to sign in that
// neither they nor the operator has turned off.
func oauth_reauthentication_owned(users *DB, provider string, subject string, user *User) bool {
	row, _ := users.row("select user from oauth where provider=? and subject=?", provider, subject)
	owner := row_string(row, "user")
	return owner != "" && owner == user.UID && user_method_allowed(user, "oauth")
}

// oauth_reauthentication_prove advances the user's oauth factor in the
// session the step-up is for and stashes the proof under the caller's
// challenge, for verify.finish.
func oauth_reauthentication_prove(users *DB, provider string, subject string, user *User, session string, challenge string) {
	oauth_verification_record(users, provider, subject, user.UID)

	token, remaining := reauthentication_advance(user, session, "oauth")
	result := map[string]any{}
	if token != "" {
		result["token"] = token
	} else {
		result["remaining"] = remaining
	}
	if body, err := json.Marshal(result); err == nil {
		// The caller's challenge goes in the challenge column, not in id: id is the
		// shared primary key, and a squatted value makes this insert a constraint
		// violation, which db.exec panics on.
		db_open("db/sessions.db").exec(
			"insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'reauthentication_oauth', ?, ?, ?, ?)",
			uid(), user.UID, []byte(challenge), string(body), now()+120)
	}
}

// oauth_reauthenticate_page closes the OAuth popup and pings the opener so the
// step-up dialog fetches its proof immediately (it also polls window.closed).
func oauth_reauthenticate_page(c *gin.Context) {
	c.Data(http.StatusOK, "text/html; charset=utf-8",
		[]byte("<!doctype html><meta charset=utf-8><script>try{window.opener&&window.opener.postMessage('mochi-oauth-done','*')}catch(e){}window.close()</script>"))
}

// oauth_update_profile refreshes email/name/verified for an existing link. The
// WHERE clause matches only when a value differs, so an unchanged login writes
// nothing and users.db stays cold.
func oauth_update_profile(db *DB, provider string, p *oauth_profile) {
	verified := boolint(p.Verified)
	db.exec(`update oauth set email=?, name=?, verified=?
	         where provider=? and subject=?
	         and (email!=? or name!=? or verified!=?)`,
		p.Email, p.Name, verified,
		provider, p.Subject,
		p.Email, p.Name, verified)
}

// oauth_verification_record upserts the last-used timestamp for a (provider,
// subject) pair. Looks up oauth.id from users.db then writes to sessions.db.
// Idempotent: insert-or-replace by oauth id (the verifications PK).
func oauth_verification_record(db *DB, provider, subject string, user_id string) {
	row, _ := db.row("select id from oauth where provider=? and subject=?", provider, subject)
	if row == nil {
		return
	}
	oauth_id, _ := row["id"].(int64)
	db_open("db/sessions.db").exec("replace into verifications (oauth, user, last) values (?, ?, ?)",
		oauth_id, user_id, now())
}

// oauth_verification_lasts returns last-login by oauth.id for every linked
// identity belonging to a user. Unknown identities map to 0.
func oauth_verification_lasts(user_id string) map[int64]int64 {
	out := map[int64]int64{}
	rows, err := db_open("db/sessions.db").rows("select oauth, last from verifications where user=?", user_id)
	if err != nil {
		return out
	}
	for _, r := range rows {
		oauth_id, _ := r["oauth"].(int64)
		last, _ := r["last"].(int64)
		out[oauth_id] = last
	}
	return out
}

// mochi.user.oauth.unlink(provider) -> bool: Remove an OAuth link
func api_user_oauth_unlink(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission(t, fn, "user/authentication/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}
	if len(args) != 1 {
		return sl_error(fn, "syntax: <provider: string>")
	}
	provider, ok := sl.AsString(args[0])
	if !ok || provider == "" {
		return sl_error(fn, "invalid provider")
	}

	db := db_open("db/users.db")
	exists, _ := db.exists("select 1 from oauth where user=? and provider=?", user.UID, provider)
	if !exists {
		return sl_error(fn, "%v", refuse(http.StatusNotFound, "errors.provider_not_linked", nil))
	}

	// Safety: do not let the user remove their only path back in. Unlinking the
	// last provider goes through the same guard as disabling TOTP or deleting a
	// passkey, so the per-user disabled and required sets are honoured - the
	// server-wide "email is allowed" answer alone is not enough.
	remaining, _ := db.exists("select 1 from oauth where user=? and provider!=?", user.UID, provider)
	if !remaining {
		if refusal := user_factor_removal_refusal(user, "oauth"); refusal != nil {
			return sl_error(fn, "%v", refusal)
		}
	}

	rows, _ := db.rows("select id, subject from oauth where user=? and provider=?", user.UID, provider)
	db.exec("delete from oauth where user=? and provider=?", user.UID, provider)
	subjects := []string{}
	for _, row := range rows {
		if oauth_id, ok := row["id"].(int64); ok {
			db_open("db/sessions.db").exec("delete from verifications where oauth=?", oauth_id)
		}
		subjects = append(subjects, row_string(row, "subject"))
	}
	account_oauth_unlinked(user, provider, subjects)
	audit_authentication_changed(user.Username, "oauth_unlinked_"+provider)
	return sl.True, nil
}

// ============================================================================
// Mobile (native app) OAuth flow
// ============================================================================
//
// A native app cannot read cookies from a Custom Tab, so the callback 302s to
// the opaque deep-link <scheme>:oauth-return?code=<exchange_code> (mochi: URI
// scheme, no `//`), and the app POSTs that code plus its PKCE verifier to
// /_/auth/oauth/exchange for the session token. The exchange row is single-use.
// Providers only ever see the server's own https redirect_uri.

// oauth_valid_mobile_scheme accepts "mochi", the one scheme the Mochi app
// declares. Callbacks redirect to <scheme>:oauth-return, so an arbitrary scheme
// would make this an open redirect, and each further one is another an
// installed app could claim.
func oauth_valid_mobile_scheme(s string) bool {
	return s == "mochi"
}

// oauth_mobile_redirect 302s to the app's deep-link return with an exchange
// code or an error code. Takes the whole state, not just the scheme, so a call
// site cannot omit the return nonce - the error paths are the ones an attacker
// picks.
func oauth_mobile_redirect(c *gin.Context, st *oauth_state, exchange_code, error_code string, extras map[string]string) {
	oauth_mobile_redirect_named(c, st, oauth_login_return, exchange_code, error_code, extras)
}

// The deep-link names a native client is sent back on. A link and a login end
// in different places in the app, so they are separate returns.
const (
	oauth_login_return = "oauth-return"
	oauth_link_return  = "oauth-link-return"
	oauth_grant_return = "oauth-grant-return"
)

// oauth_mobile_redirect_named is oauth_mobile_redirect with the deep-link name
// chosen by the caller.
func oauth_mobile_redirect_named(c *gin.Context, st *oauth_state, name, exchange_code, error_code string, extras map[string]string) {
	q := url.Values{}
	if exchange_code != "" {
		q.Set("code", exchange_code)
	}
	if error_code != "" {
		q.Set("error", error_code)
	}
	// Echoed on success AND error. An error return is the cheaper forgery —
	// it needs no plausible code — so leaving it unauthenticated would leave
	// the ceremony killable by anyone who can deliver an intent.
	if st.Return.Nonce != "" {
		q.Set("nonce", st.Return.Nonce)
	}
	for k, v := range extras {
		if v != "" {
			q.Set(k, v)
		}
	}
	c.Redirect(http.StatusFound, st.Scheme+":"+name+"?"+q.Encode())
}

// oauth_mobile_error sends the app a deep-link redirect carrying an error
// code, mirroring oauth_error_redirect for the web path.
func oauth_mobile_error(c *gin.Context, st *oauth_state, code string, extras map[string]string) {
	oauth_mobile_redirect(c, st, "", code, extras)
}

// oauth_mobile_error_named is oauth_mobile_error with the deep-link name
// chosen by the caller.
func oauth_mobile_error_named(c *gin.Context, st *oauth_state, name, code string, extras map[string]string) {
	oauth_mobile_redirect_named(c, st, name, "", code, extras)
}

// oauth_mobile_store stashes the result of a callback in the ceremonies table
// keyed by a fresh exchange code, so the app can retrieve it via /exchange.
// The PKCE challenge from begin is stored in the challenge column; the
// exchange handler verifies the verifier matches before releasing the data.
func oauth_mobile_store(challenge string, data any) (string, error) {
	exchange_code := random_alphanumeric(32)
	body, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	db_open("db/sessions.db").exec(
		"insert into ceremonies (id, type, challenge, data, expires) values (?, 'oauth_exchange', ?, ?, ?)",
		exchange_code, []byte(challenge), string(body), now()+120,
	)
	return exchange_code, nil
}

// oauth_mobile_login mirrors oauth_login but completes via deep-link redirect
// instead of cookie + web redirect. The existing-user path runs the same MFA
// check; if MFA is required, the partial id is delivered through the exchange.
func oauth_mobile_login(c *gin.Context, provider string, p *oauth_profile, st *oauth_state) {
	db := db_open("db/users.db")

	var user_id string
	if row, _ := db.row("select user from oauth where provider=? and subject=?", provider, p.Subject); row != nil {
		user_id, _ = row["user"].(string)
	}

	if user_id != "" {
		user := user_entering(user_id)
		if user == nil {
			// Same ordering as the web path above, and for the same reason.
			if user_suspended(user_id) {
				audit_login_failed(p.Email, rate_limit_client_ip(c), "suspended")
				oauth_mobile_error(c, st, "suspended", nil)
				return
			}
			audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_user_missing")
			oauth_mobile_error(c, st, "provider_error", nil)
			return
		}
		// Refuse if the user has explicitly disabled OAuth as a login factor
		// (OAuth is its own factor, not the email factor), matching the web
		// path.
		if !user_method_allowed(user, "oauth") {
			audit_login_failed(user.Username, rate_limit_client_ip(c), "oauth_disabled")
			oauth_mobile_error(c, st, "oauth_disallowed", nil)
			return
		}

		oauth_update_profile(db, provider, p)
		account_oauth_linked(user.UID, provider, p)
		oauth_verification_record(db, provider, p.Subject, user.UID)
		oauth_mobile_login_complete(c, st, user)
		return
	}

	// New user signup path.
	if !setting_signup_enabled() {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_signup_disabled")
		oauth_mobile_error(c, st, "signup_disabled", nil)
		return
	}
	if !p.Verified || p.Email == "" {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_email_unverified")
		oauth_mobile_error(c, st, "email_unverified", map[string]string{"provider": provider})
		return
	}
	if exists, _ := db.exists("select 1 from users where username=?", email_address(p.Email)); exists {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_email_exists")
		oauth_mobile_error(c, st, "email_exists", map[string]string{"provider": provider, "email": p.Email})
		return
	}

	user, reason := user_create(p.Email)
	if user == nil {
		audit_login_failed(p.Email, rate_limit_client_ip(c), "oauth_"+reason)
		oauth_mobile_error(c, st, "provider_error", nil)
		return
	}

	db.exec("insert into oauth (user, provider, subject, email, verified, name, created) values (?, ?, ?, ?, ?, ?, ?)",
		user.UID, provider, p.Subject, p.Email, boolint(p.Verified), p.Name, now())
	oauth_verification_record(db, provider, p.Subject, user.UID)
	account_oauth_linked(user.UID, provider, p)

	// The account exists from here; its first session waits for the app's
	// exchange, as an existing account's does.
	oauth_mobile_confirm(c, st, user, map[string]any{
		"login":   user.UID,
		"profile": map[string]string{"name": p.Name, "email": p.Email},
	})
}

// oauth_mobile_login_complete signs in a user a native app's sign-in has
// proved, the mobile form of oauth_login_complete: OAuth proves a linked
// account, not the email factor, so any methods the user requires are still
// asked for, the partial reaching the app through the exchange.
func oauth_mobile_login_complete(c *gin.Context, st *oauth_state, user *User) {
	// An unguessable factor proved, as partial_continue counts it on the
	// web path.
	account_failures_clear(user.UID)

	remaining := auth_remaining_oauth(user)
	if len(remaining) > 0 {
		reason := auth_code_further(c, user, remaining)
		partial := random_alphanumeric(32)
		partial_create(db_open("db/sessions.db"), partial, user.UID, "oauth", strings.Join(remaining, ","), now()+300)
		oauth_mobile_confirm(c, st, user, map[string]any(auth_further(partial, remaining, reason)))
		return
	}

	// Full login, made when the app exchanges this code with its verifier
	// (web_oauth_exchange): the browser carrying this callback has proved
	// nothing about the app, so no session, sign-in stamp or audit line
	// exists until the app that began the sign-in collects it.
	oauth_mobile_confirm(c, st, user, map[string]any{"login": user.UID})
}

// oauth_confirm_lifetime is how long the page a mobile sign-in shows stays
// good for: a reader's time to decide, not an exchange's.
const oauth_confirm_lifetime = 600

// oauth_confirmation is what the page a mobile sign-in shows holds back until
// its button is pressed: where the app is sent, and what its exchange answers.
type oauth_confirmation struct {
	Scheme    string         `json:"scheme"`
	Nonce     string         `json:"nonce"`
	Challenge string         `json:"challenge"`
	Result    map[string]any `json:"result"`
}

// oauth_mobile_confirm shows the browser that completed a mobile sign-in or
// signup a page naming the account, whose one button sends the app its code
// (web_oauth_confirm). Any installed app can begin a ceremony with a verifier
// of its own and open the consent in the user's browser, and a provider that
// skips consent for an application already authorised (GitHub does) shows
// nothing but a tab flash; the page puts the choice in front of the user, as
// RFC 8252 section 8.6 asks of a client whose identity cannot be assured. The
// button posts a value good once, and the exchange code is made only then.
func oauth_mobile_confirm(c *gin.Context, st *oauth_state, user *User, result map[string]any) {
	name := identity_name_or_empty(user)
	if name == "" {
		name = user.Username
	}
	oauth_mobile_confirm_page(c, st, user.UID, name, request_language(c, user), result)
}

// oauth_mobile_confirm_page is oauth_mobile_confirm for a sign-in that names
// what it signs in with itself: owner is the user the sign-in reached, empty
// where it reached none yet, as a pending network identity has not, and name
// is what the page shows, in language.
func oauth_mobile_confirm_page(c *gin.Context, st *oauth_state, owner string, name string, language string, result map[string]any) {
	value := random_alphanumeric(32)
	data := json_encode(oauth_confirmation{Scheme: st.Scheme, Nonce: st.Return.Nonce, Challenge: st.Challenge, Result: result})
	db_open("db/sessions.db").exec("insert into ceremonies (id, type, user, challenge, data, expires) values (?, 'oauth_confirm', ?, ?, ?, ?)",
		value, owner, []byte(value), data, now()+oauth_confirm_lifetime)

	label := resolve_core_label(language, "oauth.mobile.continue", map[string]any{"name": name})
	page := `<!doctype html><html lang="` + html.EscapeString(language) + `" dir="` + language_direction(language) + `"><head><meta charset="utf-8">` +
		`<meta name="viewport" content="width=device-width, initial-scale=1"><title>Mochi</title><style>` +
		`body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;font-family:system-ui,sans-serif;background:#fafafa;color:#18181b}` +
		`button{font:inherit;max-width:90vw;padding:.75rem 1.25rem;border:0;border-radius:10px;background:#18181b;color:#fafafa;cursor:pointer}` +
		`@media (prefers-color-scheme:dark){body{background:#18181b;color:#fafafa}button{background:#fafafa;color:#18181b}}` +
		`</style></head><body><form method="post" action="/_/auth/oauth/confirm">` +
		`<input type="hidden" name="confirmation" value="` + value + `"><button type="submit">` + html.EscapeString(label) + `</button>` +
		`</form></body></html>`
	// The button's redirect leaves for the app's scheme, which form-action
	// must name; no other page may frame this one and have it pressed.
	c.Header("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' mochi:; frame-ancestors 'none'; base-uri 'none'")
	c.Header("X-Frame-Options", "DENY")
	c.Header("Cache-Control", "no-store")
	c.Header("Referrer-Policy", "no-referrer")
	c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(page))
}

// POST /_/auth/oauth/confirm
// The button of the page a mobile sign-in shows (oauth_mobile_confirm). Its
// value, good once, makes the exchange code and sends the browser back to the
// app with it, as the callback itself once did.
func web_oauth_confirm(c *gin.Context) {
	value := c.PostForm("confirmation")
	db := db_open("db/sessions.db")
	row, _ := db.row("select data from ceremonies where id=? and type='oauth_confirm' and expires>?", value, now())
	if value == "" || row == nil {
		audit_login_failed("", rate_limit_client_ip(c), "oauth_confirmation_invalid")
		respond_error(c, http.StatusNotFound, "ceremony_expired", "errors.ceremony_expired", nil)
		return
	}
	// Single use, settled by the delete: of two posts of one value, only the
	// one whose delete took the row goes on.
	deleted, err := db.internal.Exec("delete from ceremonies where id=? and type='oauth_confirm'", value)
	if err != nil {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	if taken, _ := deleted.RowsAffected(); taken != 1 {
		audit_login_failed("", rate_limit_client_ip(c), "oauth_confirmation_invalid")
		respond_error(c, http.StatusNotFound, "ceremony_expired", "errors.ceremony_expired", nil)
		return
	}

	var confirmation oauth_confirmation
	if err := json.Unmarshal([]byte(row_string(row, "data")), &confirmation); err != nil || !oauth_valid_mobile_scheme(confirmation.Scheme) {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	st := &oauth_state{Scheme: confirmation.Scheme, Return: oauth_return{Nonce: confirmation.Nonce}}
	code, err := oauth_mobile_store(confirmation.Challenge, confirmation.Result)
	if err != nil {
		oauth_mobile_error(c, st, "server_error", nil)
		return
	}
	oauth_mobile_redirect(c, st, code, "", nil)
}

// identity_name_or_empty returns the user's identity name or "" if not set.
func identity_name_or_empty(user *User) string {
	if user.Identity != nil {
		return user.Identity.Name
	}
	return ""
}

// POST /_/auth/oauth/exchange
// Body: {code, verifier, network, proof}. The app posts the exchange code it
// received in the deep link, plus the PKCE verifier matching the challenge
// supplied at /begin, and the token of a pending network identity its sign-in
// joins, if it holds one, with proof, the verifier of the challenge that token
// is bound to. Returns the same JSON shape as /code/verify (session via
// Set-Cookie + body metadata, with joined where a pending identity was
// carried, or {mfa, partial, remaining} for incomplete logins), or
// {pending, network, token} for a network identity nobody holds, bound to
// this exchange's challenge (network_login_exchange).
func web_oauth_exchange(c *gin.Context) {
	var body struct {
		Code     string `json:"code"`
		Verifier string `json:"verifier"`
		Network  string `json:"network"`
		Proof    string `json:"proof"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || body.Code == "" || body.Verifier == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	// A native app's exchange carries its own identity by token; no browser
	// cookie names one here.
	if !network_login_carry(c, body.Network, body.Proof, false) {
		return
	}

	// Single-use: consume the row whether or not the verifier matches, so a
	// brute-force search of verifiers can't try multiple times.
	row, _ := ceremony_take("challenge, data", "id=? and type='oauth_exchange'", body.Code)
	if row == nil {
		respond_error(c, http.StatusNotFound, "exchange_invalid", "errors.exchange_invalid", nil)
		return
	}

	// db.row() converts []byte columns to string, so the BLOB challenge column
	// arrives as a string here, not a []byte. Reading it as a string keeps us
	// honest with the helper's contract.
	stored_challenge, _ := row["challenge"].(string)
	h := sha256.Sum256([]byte(body.Verifier))
	expected := base64.RawURLEncoding.EncodeToString(h[:])
	if stored_challenge != expected {
		respond_error(c, http.StatusUnauthorized, "exchange_verifier_mismatch", "errors.exchange_verifier_mismatch", nil)
		return
	}

	var data map[string]any
	if err := json.Unmarshal([]byte(row["data"].(string)), &data); err != nil {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}

	// Link branch: the verifier proves the app instance, the Bearer proves the
	// user. Both are needed - the callback's browser proved neither.
	if link, _ := data["link"].(bool); link {
		oauth_exchange_link(c, data)
		return
	}
	if grant, _ := data["grant"].(bool); grant {
		oauth_exchange_grant(c, data)
		return
	}
	if linked, _ := data["linked"].(bool); linked {
		linked_exchange(c, data)
		return
	}
	if pending, ok := data["pending"].(map[string]any); ok {
		network_login_exchange(c, pending, stored_challenge)
		return
	}

	// MFA branch: just relay the partial info; no session exists yet.
	if mfa, _ := data["mfa"].(bool); mfa {
		c.JSON(http.StatusOK, data)
		return
	}

	// Full sign-in: the session is made now that the verifier has proved the
	// app that began it, with this request's address and agent, and set as
	// the cookie too so a same-device browser opening the app's webview is
	// signed in. The account the sign-in made has no identity yet, so it is
	// found by its address; it may have been suspended since the callback.
	login, _ := data["login"].(string)
	account, _ := db_open("db/users.db").row("select username from users where uid=?", login)
	user := user_by_username(row_string(account, "username"))
	if user == nil || login == "" || user.UID != login {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	if user_suspended(login) {
		respond_error(c, http.StatusForbidden, "suspended", "errors.suspended", nil)
		return
	}
	auth_establish_session(c, user)
	resp := gin.H{"has_identity": user.Identity != nil && user.Identity.Name != ""}
	if name := identity_name_or_empty(user); name != "" {
		resp["name"] = name
	}
	if profile, ok := data["profile"].(map[string]any); ok {
		resp["profile"] = profile
	}
	network_login_answer(c, resp)
	c.JSON(http.StatusOK, resp)
}

// oauth_exchange_link writes the identity link a native app began, once the
// PKCE verifier (checked by the caller) has proved the app instance and the
// Bearer token here proves the user. Any of the user's app tokens is accepted.
func oauth_exchange_link(c *gin.Context, data map[string]any) {
	link_user, _ := data["user"].(string)
	provider, _ := data["provider"].(string)
	stored, _ := data["profile"].(map[string]any)
	if link_user == "" || provider == "" || stored == nil {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}

	token := strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer ")
	if token == "" {
		respond_error(c, http.StatusUnauthorized, "not_authenticated", "errors.not_authenticated", nil)
		return
	}
	uid, _, err := jwt_verify(token)
	if err != nil || uid == "" || uid != link_user {
		audit_login_failed(link_user, rate_limit_client_ip(c), "oauth_link_user_mismatch")
		respond_error(c, http.StatusForbidden, "link_user_mismatch", "errors.link_user_mismatch", nil)
		return
	}

	subject, _ := stored["subject"].(string)
	email, _ := stored["email"].(string)
	verified, _ := stored["verified"].(bool)
	profile_name, _ := stored["name"].(string)
	if subject == "" {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}

	if !oauth_link_apply(provider, &oauth_profile{
		Subject:  subject,
		Email:    email,
		Verified: verified,
		Name:     profile_name,
	}, link_user) {
		respond_error(c, http.StatusConflict, "already_linked", "errors.already_linked", nil)
		return
	}
	c.JSON(http.StatusOK, gin.H{"linked": provider})
}

// oauth_exchange_grant lands the grant a native app began, once the PKCE
// verifier (checked by the caller) has proved the app instance and the Bearer
// token here proves the user, as oauth_exchange_link does for a link. Answers
// {granted, account}, what the web path returns the browser with.
func oauth_exchange_grant(c *gin.Context, data map[string]any) {
	link_user, _ := data["user"].(string)
	provider, _ := data["provider"].(string)
	capability, _ := data["capability"].(string)
	refresh, _ := data["refresh"].(string)
	stored, _ := data["profile"].(map[string]any)
	scopes := []string{}
	if raw, ok := data["scopes"].([]any); ok {
		for _, scope := range raw {
			if s, ok := scope.(string); ok {
				scopes = append(scopes, s)
			}
		}
	}
	subject, _ := stored["subject"].(string)
	if link_user == "" || provider == "" || capability == "" || refresh == "" || subject == "" {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}

	token := strings.TrimPrefix(c.GetHeader("Authorization"), "Bearer ")
	if token == "" {
		respond_error(c, http.StatusUnauthorized, "not_authenticated", "errors.not_authenticated", nil)
		return
	}
	uid, _, err := jwt_verify(token)
	if err != nil || uid == "" || uid != link_user {
		audit_login_failed(link_user, rate_limit_client_ip(c), "oauth_grant_user_mismatch")
		respond_error(c, http.StatusForbidden, "link_user_mismatch", "errors.link_user_mismatch", nil)
		return
	}

	email, _ := stored["email"].(string)
	verified, _ := stored["verified"].(bool)
	profile_name, _ := stored["name"].(string)
	id, code := oauth_grant_store(link_user, provider, &oauth_profile{Subject: subject, Email: email, Verified: verified, Name: profile_name}, refresh, scopes)
	if code != "" {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	c.JSON(http.StatusOK, gin.H{"granted": capability, "account": id})
}

// boolint converts a Go bool to the 0/1 integer we use in SQLite.
func boolint(b bool) int {
	if b {
		return 1
	}
	return 0
}
