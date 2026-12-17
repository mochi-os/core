// Mochi server: Sample web interface
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	rd "runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"golang.org/x/crypto/acme"
	"golang.org/x/net/netutil"
)

var (
	// A file under assets/ whose name carries an eight-character content hash,
	// as Vite writes every file it emits there: its bytes never change under
	// that name, so the browser may keep it for a year.
	match_hashed = regexp.MustCompile(`assets/.*-[\w-]{8}\.[0-9A-Za-z]+$`)
	web_https    = false
	// Redact credential query values from the access log: ?token=, and the OAuth
	// callback's ?code= and ?state=. Anchored to a query delimiter so it never
	// matches a substring such as ?barcode=.
	web_log_secret_query = regexp.MustCompile(`([?&](?:token|code|state)=)[^&]*`)
)

// web_server builds a listener with explicit connection limits: gin's r.Run
// leaves every timeout unset, so any client can hold a goroutine and descriptor
// indefinitely. ReadTimeout and WriteTimeout are deliberately NOT set - they
// bound the whole request and response, breaking git packs, large uploads and
// websockets.
func web_server(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           web_drain(handler),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

// web_drain_maximum is how much of a request's body is read and dropped once
// its handler is done with it, as net/http reads it on a connection it keeps.
// Past it the connection is closed as net/http closes one whose client sent
// more than a limit: its sending side first, so the answer still arrives.
const web_drain_maximum = 256 << 10

// web_drain_wait is how long the drain waits for a body still on its way.
const web_drain_wait = 2 * time.Second

// web_drain reads what a handler left of its request's body before the server
// closes the connection. net/http does so itself only on a connection it
// keeps: on one the client asked to close, it closed with the body unread, and
// the kernel answers unread bytes with a reset that cuts the answer off in
// flight. A forums view of 10,500 rows, whose action takes its input from its
// path and leaves the form sent with it unread, reached Python clients cut
// short so about one time in twenty, though the server logged a 200. An
// upgraded connection belongs to its handler, so nothing is read from it, and
// a client that asked to be told to continue sends no body until it is: one
// answered without being told waited out the drain.
func web_drain(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := r.Body
		next.ServeHTTP(w, r)
		if body == nil || body == http.NoBody || r.Header.Get("Upgrade") != "" || r.Header.Get("Expect") != "" {
			return
		}
		_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(web_drain_wait))
		_, _ = io.Copy(io.Discard, http.MaxBytesReader(w, body, web_drain_maximum))
	})
}

// Default ceiling on simultaneously accepted connections: half the fd budget
// the packaged unit grants (LimitNOFILE=65535), leaving the rest for databases,
// peer connections and app files. A fixed ceiling, not a throughput limit.
const web_connections_default = 32768

// web_listen opens a listener bounded by the configured connection ceiling.
// Applied to the raw TCP listener, so a connection counts from accept rather
// than from the end of the TLS handshake; past the ceiling excess waits in the
// kernel backlog, holding no descriptor of ours.
func web_listen(addr string, maximum int) (net.Listener, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return web_bound(listener, maximum, web_connections_share(maximum)), nil
}

// web_connections_share is how many of the maximum connections one address may
// hold at once: a thirty-second, and never fewer than 64 while the ceiling
// allows that many. A browser opens a handful, and an office behind one address
// a few hundred; one address with idle keep-alives in every slot would
// otherwise leave the rest of the world waiting in the backlog.
func web_connections_share(maximum int) int {
	return min(maximum, max(64, maximum/32))
}

// web_bound bounds a listener to maximum connections at once, share of them
// from any one address. Zero or below for maximum leaves it unbounded. A
// connection from an address that already holds its share is closed as it is
// accepted, holding no slot.
func web_bound(listener net.Listener, maximum int, share int) net.Listener {
	if maximum <= 0 {
		return listener
	}
	return netutil.LimitListener(&web_shared{Listener: listener, share: share, held: map[string]int{}}, maximum)
}

// web_shared counts the connections each address holds on a listener, an IPv6
// address by its /64 (rate_limit_prefix).
type web_shared struct {
	net.Listener
	share int
	lock  sync.Mutex
	held  map[string]int
}

// Accept returns the next connection from an address under its share, closing
// any from an address at it.
func (l *web_shared) Accept() (net.Conn, error) {
	for {
		connection, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		address := connection.RemoteAddr().String()
		if host, _, err := net.SplitHostPort(address); err == nil {
			address = host
		}
		address = rate_limit_prefix(address)
		l.lock.Lock()
		if l.held[address] >= l.share {
			l.lock.Unlock()
			connection.Close()
			continue
		}
		l.held[address]++
		l.lock.Unlock()
		return &web_counted{Conn: connection, listener: l, address: address}, nil
	}
}

// web_counted is a connection counted against its address's share until it
// closes.
type web_counted struct {
	net.Conn
	listener *web_shared
	address  string
	once     sync.Once
}

func (c *web_counted) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() {
		c.listener.lock.Lock()
		c.listener.held[c.address]--
		if c.listener.held[c.address] <= 0 {
			delete(c.listener.held, c.address)
		}
		c.listener.lock.Unlock()
	})
	return err
}

// web_connections_maximum is the configured ceiling, zero or below meaning
// unlimited. Read separately from web_listen so the ceiling can be chosen
// without opening a socket, and a listener tested without global config.
func web_connections_maximum() int {
	return ini_int("web", "connections", web_connections_default)
}

// The kinds of socket web_start serves: the application in plain HTTP, the
// application in HTTPS, and port 80 beside HTTPS, which answers ACME HTTP-01
// challenges and redirects everything else to HTTPS.
const (
	web_plain    = "plain"
	web_secure   = "secure"
	web_redirect = "redirect"
)

// web_endpoint is one socket web_start serves: its address and its kind.
type web_endpoint struct {
	address string
	kind    string
}

// web_endpoints is the sockets the configured listen address and ports call
// for. HTTPS is served on 443 alone, whenever 443 is listed: ACME validates a
// domain on 443 and 80 and nowhere else, and a server with no domain yet takes
// up the first name it is reached by (automatic HTTPS, domains.go). While it
// is served, port 80 is the challenge and redirect listener, whether or not it
// is listed, and is never also a plain listener: one serving the application
// there would carry sessions in clear text. Every address is built from
// listen, so a server limited to one interface is limited on each socket.
func web_endpoints(listen string, ports []int) []web_endpoint {
	secure := slices.Contains(ports, 443)
	endpoints := []web_endpoint{}
	seen := map[int]bool{}
	for _, port := range ports {
		if seen[port] {
			continue
		}
		seen[port] = true
		switch {
		case port == 443:
			endpoints = append(endpoints, web_endpoint{address: net.JoinHostPort(listen, "443"), kind: web_secure})
		case port == 80 && secure:
		default:
			endpoints = append(endpoints, web_endpoint{address: net.JoinHostPort(listen, strconv.Itoa(port)), kind: web_plain})
		}
	}
	if secure {
		endpoints = append(endpoints, web_endpoint{address: net.JoinHostPort(listen, "80"), kind: web_redirect})
	}
	return endpoints
}

// web_ports is the ports the configuration has the web server listen on:
// [web] ports, else the one [web] port, 80 where neither is set.
func web_ports() []int {
	if ports := ini_ints_commas("web", "ports"); len(ports) > 0 {
		return ports
	}
	return []int{ini_int("web", "port", 80)}
}

// web_served_plain says whether the configuration has the web server serve
// the application in plain HTTP on a port (web_endpoints).
func web_served_plain(port string) bool {
	if port == "" {
		return false
	}
	for _, endpoint := range web_endpoints("", web_ports()) {
		if _, served, err := net.SplitHostPort(endpoint.address); err == nil && endpoint.kind == web_plain && served == port {
			return true
		}
	}
	return false
}

// web_socket is an endpoint opened: the listener and the server that answers
// on it.
type web_socket struct {
	endpoint web_endpoint
	server   *http.Server
	listener net.Listener
}

// web_open binds each endpoint and builds the server that answers on it,
// without serving: handler answers the plain and secure sockets. An address
// that cannot be bound is logged and left out, and the others are opened.
func web_open(endpoints []web_endpoint, handler http.Handler) []web_socket {
	sockets := []web_socket{}
	for _, endpoint := range endpoints {
		served := handler
		if endpoint.kind == web_redirect {
			// HTTP-01 challenges and the plain-HTTP redirect, as autotls
			// served them.
			served = domains_acme_manager.HTTPHandler(http.HandlerFunc(web_redirect_https))
		}
		server := web_server(endpoint.address, served)
		if endpoint.kind == web_secure {
			// Not autotls: it overwrites the tls.Config's GetCertificate with
			// the bare autocert manager's, discarding domains_get_certificate
			// and every manually installed certificate. Domain, verification
			// and TLS checks stay with the manager's HostPolicy.
			server.TLSConfig = web_tls_config()
		}
		listener, err := web_listen(endpoint.address, web_connections_maximum())
		if err != nil {
			warn("Unable to listen on %s: %v", endpoint.address, err)
			continue
		}
		sockets = append(sockets, web_socket{endpoint: endpoint, server: server, listener: listener})
	}
	return sockets
}

// web_serve serves every socket, each in a goroutine of its own, and returns
// the first error any of them ends with; nil at once when there are none.
func web_serve(sockets []web_socket) error {
	if len(sockets) == 0 {
		return nil
	}
	ended := make(chan error, len(sockets))
	for _, socket := range sockets {
		go func() {
			if socket.endpoint.kind == web_secure {
				// The bound counts connections from accept, so one stalled in
				// the TLS handshake occupies a slot exactly as a completed one
				// does.
				ended <- socket.server.ServeTLS(socket.listener, "", "")
			} else {
				ended <- socket.server.Serve(socket.listener)
			}
		}()
	}
	return <-ended
}

// web_tls_config builds the TLS configuration the HTTPS listener serves with.
// Separated from web_serve_tls so a test can exercise the configuration the
// server actually uses, rather than a copy of it that could drift.
func web_tls_config() *tls.Config {
	return &tls.Config{
		// domains_get_certificate tries a manually installed certificate first and
		// only then ACME. Must not be replaced with the bare manager's.
		GetCertificate: domains_get_certificate,
		// acme-tls/1 must stay advertised or TLS-ALPN-01 validation breaks:
		// autocert answers those challenges through GetCertificate, and
		// domains_get_certificate falls through to the manager for any domain
		// without a manual certificate — which is exactly where they land.
		NextProtos: []string{"h2", "http/1.1", acme.ALPNProto},
	}
}

// web_https_serves reports whether the HTTPS listener could present a
// certificate for host, following domains_get_certificate: the manual map
// first, then the ACME manager's HostPolicy. Order matters - the policy governs
// issuance only, so consulting it first refuses a hand-certificated host, the
// only kind a wildcard is. A name with no row is one it serves only once
// automatic HTTPS has taken it up, at a handshake naming it: port 80 answers
// any Host anyone sends, and looks no name up for it.
func web_https_serves(host string) bool {
	if domains_manual_cert(host) != nil {
		return true
	}
	if domains_acme_manager == nil {
		return false // nothing left to issue one
	}
	return domains_host_policy(context.Background(), host) == nil
}

// web_redirect_notice is what the log says at startup of port 80 while HTTPS
// is served: it answers certificate validation and redirects only, and with
// no domain registered yet, a visit by address or by a name not leading here
// finds nothing there, and its 404 is not logged. "" while HTTPS is not
// served.
func web_redirect_notice(ports []int, registered bool) string {
	switch {
	case !slices.Contains(ports, 443):
		return ""
	case !registered:
		return "Web port 80 answers certificate validation and redirects to HTTPS only, and no domain is registered yet: until a name that resolves to this server is visited over HTTPS, a visit by address or by any other name is answered 404"
	case slices.Contains(ports, 80):
		return "Web port 80 answers certificate validation and redirects to HTTPS while HTTPS is served, so it is not also a plain listener"
	}
	return ""
}

// web_redirect_https redirects plain HTTP to HTTPS, only for a host HTTPS can
// actually answer for - Host is caller-supplied. The Location carries the
// requested name minus any port: a wildcard row's Domain is a pattern, not a
// destination.
func web_redirect_https(w http.ResponseWriter, r *http.Request) {
	host := r.Host
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	if !web_https_serves(host) {
		http.NotFound(w, r)
		return
	}
	http.Redirect(w, r, "https://"+host+r.RequestURI, http.StatusMovedPermanently)
}

// Redact credential query values from a request path before it reaches the
// access log. gin's logger includes the query string, so without this the log
// would hold replayable credentials.
func web_log_redact(path string) string {
	if !strings.Contains(path, "=") {
		return path
	}
	return web_log_secret_query.ReplaceAllString(path, "${1}redacted")
}

// routing names how an action was reached, surfaced to Starlark as a.routing.
// Declared by each dispatch site: only the dispatcher knows whether the entity
// was chosen by the caller (path, direct) or configured by the operator
// (domain).
const (
	routing_class  = "class"  // /<app>/-/<action>, no entity
	routing_path   = "path"   // /<app>/<entity>/-/<action>, entity from the URL
	routing_direct = "direct" // /<entity>/-/<action>, app resolved from the class
	routing_domain = "domain" // domain route, method=entity, entity from the target
	routing_hosted = "hosted" // domain route, method=app, no entity
)

// web_action_error renders an action that aborted. Starlark has no try/except,
// so any builtin refusing unwinds the whole action and lands here; the error
// type is the only signal for the status. A refusal must not be a 500 - clients
// retry those.
// web_status_deliberate reports whether a status on the writer was chosen by the
// handler rather than pre-set by the NoRoute fallback. Anything outside the
// 404 the fallback installs, and outside gin's 200 default, was set on purpose.
func web_status_deliberate(status int) bool {
	return status != http.StatusNotFound && status != http.StatusOK
}

func web_action_error(c *gin.Context, app string, language string, err error) {
	response_unset(c.Writer.Header())
	var permission *PermissionError
	if errors.As(err, &permission) {
		// A machine-readable code plus the fields the permission dialog needs,
		// which respond_error cannot carry. The client renders the text.
		c.JSON(http.StatusForbidden, gin.H{
			"error":      "permission_required", // i18n-ok: machine-readable code, rendered by the client
			"app":        app,
			"permission": permission.Permission,
			"restricted": permission.Restricted,
		})
		return
	}

	var limit *RateLimitError
	if errors.As(err, &limit) {
		// Retry-After carries the wait; the body carries a translated label with no
		// numbers. Which budget, and how large, goes to the log only.
		if limit.Retry > 0 {
			c.Header("Retry-After", strconv.Itoa(limit.Retry))
		}
		// info, not warn: warn mails the administrator, and a limiter refusing a
		// caller is the limiter working. One line per app per minute, so a flood
		// cannot drive our log volume. The detail, not the wrapped error - sl_error
		// repeats itself.
		if rate_limit_refusal_log.allow(app) {
			info("web: %s rate limited (%s), retry after %ds", app, limit.detail, limit.Retry)
		}
		respond_error(c, http.StatusTooManyRequests,
			"rate_limit_exceeded_please_try_again_later", "errors.rate_limit_exceeded", nil)
		return
	}

	// A refusal the user or the server's owner can act on: its own status and
	// its reason in the user's language, as a.error.label answers. info, not
	// warn: nothing broke, and warn would mail the administrator for each one.
	var refusal *Refusal
	if errors.As(err, &refusal) {
		info("web: %s refused: %s", app, path_scrub(refusal.Error()))
		c.JSON(refusal.Status, gin.H{"error": strings.TrimPrefix(refusal.Key, "errors."), "message": resolve_core_label(language, refusal.Key, refusal.arguments(language))})
		c.Abort()
		return
	}

	// An anonymous caller whose request resolved no storage account: it reached a
	// public action with no entity and no domain route naming an owner, and the
	// action then touched storage. Signing in is the answer, so 401, and no log
	// line - a public route being probed anonymously is not a fault.
	if errors.Is(err, storage_absent) {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}

	// The detail goes to the caller as well as the log: an app has no way to
	// catch a failure and say what it was, so this is the only way the person
	// who has to act on it learns what went wrong. The data directory is
	// scrubbed from it.
	detail := path_scrub(err.Error())
	warn("web: %s action failed: %s", app, detail)
	c.JSON(http.StatusInternalServerError, gin.H{"error": "server_error", "message": resolve_core_label(language, "errors.server_error", nil) + ": " + detail}) // i18n-ok: the translated label with the failure's own text relayed as a diagnostic
	c.Abort()
}

// web_recovery answers a panic in a handler as gin's recovery did - logged
// with its stack, and 500 when nothing has been written - except for
// http.ErrAbortHandler, which a handler raises to abort a response it has begun
// (web_action_written). That goes on to net/http, which drops the connection or
// resets the HTTP/2 stream and logs nothing: recovered, as gin's own middleware
// recovers it, the handler would return and the response end as though whole.
// The request's headers are not logged, as gin's were: they carry the session
// cookie.
func web_recovery() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			failure := recover()
			if failure == nil {
				return
			}
			if failure == http.ErrAbortHandler {
				// gin's logger, outside this, has no defer and is skipped by
				// the panic, so the request is logged here.
				info("Web %d %s %s %q aborted", c.Writer.Status(), c.ClientIP(), c.Request.Method, web_log_redact(c.Request.URL.Path))
				panic(failure)
			}
			if err, ok := failure.(error); ok && is_client_disconnect(err) {
				c.Abort()
				return
			}
			warn("web: panic serving %s %q: %v\n%s", c.Request.Method, web_log_redact(c.Request.URL.Path), failure, rd.Stack())
			c.AbortWithStatus(http.StatusInternalServerError)
		}()
		c.Next()
	}
}

// web_action_written ends a request whose action failed after its response had
// begun, when no error response can be sent. A relay that stopped part way has
// sent its 200 and some of the body: ending the response normally would present
// those bytes as the whole of it, and a client keeps them under the validator
// they came with, revalidating to a broken image for as long as the validator
// stands. So the response is aborted, and the client sees the transfer fail:
// net/http drops the connection, or resets the HTTP/2 stream, and logs nothing
// for this panic. Raised here, in the handler, since Starlark.call runs the
// action on a goroutine that turns a panic into an error. A failure after a
// response that was sent whole ends it as before.
func web_action_written(a *Action) {
	if a.broken.Load() {
		panic(http.ErrAbortHandler)
	}
}

// web_action_abandoned ends a request whose action Starlark.call gave up on
// while it still runs, inside a built-in such as a relay copying from a far end
// that stalls. That call keeps the request's context: a builtin reads a.web
// afresh as it goes, and once the handler returns normally gin puts the
// context back in its pool for the next request, which may be another user's,
// to have the late bytes, headers or status written into it. So the response
// is aborted instead, which also keeps the context out of the pool for good,
// and the client sees the request fail. The writer the call writes through is
// closed first, since net/http reuses the aborted connection's buffers.
func web_action_abandoned(app string, guard *action_writer, err error) {
	if errors.Is(err, starlark_abandoned) {
		warn("web: %s action abandoned, its response aborted: %v", app, err)
		guard.close()
		panic(http.ErrAbortHandler)
	}
}

func web_action(c *gin.Context, a *App, name string, e *Entity, routing string) bool {
	if a == nil {
		return false
	}
	// A file the shell saves for a page is fetched once, by the link it
	// follows, and that request is never answered with a redirect, which the
	// top window would follow with the user's cookie wherever the app chose.
	if web_download_marked(c) {
		c.Writer = &web_download_writer{ResponseWriter: c.Writer}
	}

	var user *User
	var api_token *Token
	var jwt_app string
	var jwt_purpose string
	var has_bearer bool
	// A credential read from the URL: an RSS token, or the JWT a page puts in
	// an image address. Either travels in copied links and logs. queried is
	// the first of them, the API token.
	var carried bool
	var queried bool

	// Check query parameter token first (for RSS feeds, attachments in sandboxed iframes, etc.)
	// This takes priority over cookies so RSS tokens work in logged-in browsers
	if query_token := c.Query("token"); query_token != "" {
		if strings.HasPrefix(query_token, "mochi-") {
			// API token
			api_token = token_validate(query_token)
			if api_token != nil {
				user = user_by_uid(api_token.User)
				if user == nil {
					debug("Query token valid but user %q not found", api_token.User)
					api_token = nil
				} else {
					carried = true
					queried = true
				}
			}
		} else if c.Request.Method == http.MethodGet || c.Request.Method == http.MethodHead {
			// JWT token (used by sandboxed iframes for resource URLs like
			// images). Read-only methods only: this credential travels in the
			// URL, so it lands in history, bookmarks, "copy image address" and
			// any pasted link, and it lives a year. The API-token branch above
			// binds per action through token_allows; this one binds only to the
			// app, so a POST carrying it would reach every mutating action the
			// app has.
			if claims, err := jwt_verify_claims(query_token); err == nil && claims.User != "" {
				user = user_by_uid(claims.User)
				if user != nil {
					jwt_app = claims.App
					jwt_purpose = claims.Purpose
					has_bearer = true // treat as bearer-authenticated
					carried = true
				}
			}
		}
	}

	// Get user authentication via cookie (needed for version selection)
	if user == nil {
		user = web_auth(c)
	}

	// Always extract the Bearer token for app authorization, even when the session
	// cookie already identified the user. has_bearer means a token verified, never
	// that a header was sent: the prefix alone made "Bearer x" satisfy the app
	// gate.
	//
	// The header's token decides the app and purpose the gates below judge, so
	// it must name the user the request runs as. One naming another user than
	// the URL token or the cookie already bound is set aside: otherwise a
	// victim's asset token from a copied image link, sent beside the caller's
	// own token for any app, ran that app's private actions as the victim, and
	// with the read-only rule judged on the caller's token.
	auth_header := c.GetHeader("Authorization")
	if strings.HasPrefix(auth_header, "Bearer ") {
		bearer := strings.TrimPrefix(auth_header, "Bearer ")
		if strings.HasPrefix(bearer, "mochi-") {
			// API token authentication
			if api_token == nil {
				api_token = token_validate(bearer)
				if api_token == nil {
					web_bearer_invalid(c)
				}
				if api_token != nil && user != nil && api_token.User != user.UID {
					debug("API token for another user ignored: token user=%q bound user=%q", api_token.User, user.UID)
					api_token = nil
				}
				if api_token != nil {
					has_bearer = true
					if user == nil {
						user = user_by_uid(api_token.User)
						if user == nil {
							debug("API token valid but user %q not found", api_token.User)
							api_token = nil
							has_bearer = false
						}
					}
				}
			}
		} else {
			// JWT authentication — extract app claim for authorization
			claims, err := jwt_verify_claims(bearer)
			if err != nil {
				web_bearer_invalid(c)
			}
			if err == nil && claims.User != "" && user != nil && claims.User != user.UID {
				debug("API JWT for another user ignored: token user=%q bound user=%q", claims.User, user.UID)
			} else if err == nil && claims.User != "" {
				uid := claims.User
				jwt_app = claims.App
				jwt_purpose = claims.Purpose
				has_bearer = true
				if user == nil {
					if u := user_by_uid(uid); u != nil {
						user = u
					} else {
						debug("API JWT token valid but user %q not found", uid)
					}
				}
			} else if user == nil {
				debug("API JWT token verification failed: %v", err)
			}
		}
	}
	// Core's own refusals below answer in this user's language (respond_error).
	c.Set("mochi_user", user)

	// Get the app version for this user (user preference or default)
	av := a.active(user)
	if av == nil {
		return false
	}
	if dev_reload {
		av.reload()
	}

	// API tokens are restricted to their app
	if api_token != nil && api_token.App != a.id {
		respond_error(c, http.StatusForbidden, "token_not_valid_for_this_app", "errors.app_token_invalid", nil)
		return true
	}

	// Built-in catalog endpoint: /<app>/-/labels and /<app>/-/labels/<tag>.
	// Public — used by tooling (Translate Mochi app, dev introspection).
	// The web SPA bundles its own Lingui catalogs and does not call this.
	if name == "-/labels" || strings.HasPrefix(name, "-/labels/") {
		return web_serve_labels(c, av, strings.TrimPrefix(name, "-/labels"))
	}

	if routing == routing_domain && web_action_foreign(name, e) {
		return false
	}

	accept := c.GetHeader("Accept")
	prefer_html := strings.Contains(accept, "text/html") && !strings.Contains(accept, "application/json")
	aa := web_action_find(av, name, e, prefer_html)
	if aa == nil {
		return false
	}

	bound := user

	// A JWT is minted for one app. The app-token gate below refuses another
	// app's token on a private action, but a public action skips that gate and
	// still runs as whoever the token names, and any app's page can send its
	// token to any URL here: it read the user's repositories and wikis through
	// their public info actions, and cloned private repositories through the
	// public git route. So another app's token is set aside before the git
	// routes and the owner below read the user, and the request goes on as the
	// cookie, if any, says.
	if foreign_token_ignored(jwt_app, has_bearer, api_token, a, aa, c.Request.Method) {
		debug("foreign app token ignored: token app=%s app=%s action=%s method=%s", jwt_app, a.id, name, c.Request.Method)
		user, jwt_app, jwt_purpose, has_bearer, carried = web_set_aside(c)
	}

	// Git clients send /info/refs, /git-upload-pack and /git-receive-pack
	// directly under a repository's own domain, and they are answered below
	// without the action routing chose for the path, the repository's page.
	// That page is a static file, which an asset token may load; git is not.
	git_route := e != nil && e.Class == "repository" && (name == "info/refs" || name == "git-upload-pack" || name == "git-receive-pack")

	// Static assets from sandboxed iframes carry no cookies (opaque origin) and
	// are public, so they skip auth. True only when a file will actually be
	// served, not merely declared, and not narrowed to iframes - deep links carry
	// no Bearer.
	shell_static := !git_route && web_static(c, aa)

	// An asset token is what a page puts in an image or attachment URL, so a
	// copied link hands it over. It authenticates only the actions declared to
	// serve such bytes; anywhere else it is set aside here, before the gates
	// below, and the request goes on as the cookie, if any, says: an action
	// that needs a credential refuses it as it would any anonymous call, and a
	// public one answers anonymously rather than as the user the token names.
	// Actions declare no method, so without this a GET with the token in its
	// query ran any of them.
	if asset_token_ignored(jwt_purpose, aa, shell_static) {
		debug("asset token ignored: app=%s action=%s method=%s", a.id, name, c.Request.Method)
		user, jwt_app, jwt_purpose, has_bearer, carried = web_set_aside(c)
		// An API token sent beside it named the token's user, not the cookie's.
		if api_token != nil && (user == nil || api_token.User != user.UID) {
			api_token = nil
		}
		// One kept that came in the URL still travelled in a link.
		carried = api_token != nil && queried
	}

	// A set-aside goes on as the cookie says, so the version chosen and the
	// action found above may have been the token user's. Choose them again for
	// whoever the request now runs as, before the account gates, the owner and
	// the git routes below read the user.
	if !same_user(user, bound) {
		c.Set("mochi_user", user)
		av = a.active(user)
		if av == nil {
			return false
		}
		if dev_reload {
			av.reload()
		}
		aa = web_action_find(av, name, e, prefer_html)
		if aa == nil {
			return false
		}
		shell_static = !git_route && web_static(c, aa)
	}

	// web_security_headers lets an OPTIONS probe through so a DAV route can
	// answer it with its capabilities; every other action gets the preflight
	// answer it always got. Judged on the action found for whoever the request
	// runs as.
	if c.Request.Method == http.MethodOptions && !dav_served(aa.Feature) {
		web_options_preflight(c)
		return true
	}

	// A read runs only the functions the app marked read. Judged, like the
	// preflight, on the action found for whoever the request runs as.
	if web_read_refused(c, aa, git_route) {
		debug("405 read of an unmarked action: app=%s action=%s method=%s", a.id, name, c.Request.Method)
		c.Header("Allow", "POST")
		respond_error(c, http.StatusMethodNotAllowed, "method_not_allowed", "errors.unsupported_method", nil)
		return true
	}

	// Block app actions for users whose restore hasn't completed; /login stays
	// reachable for the waiting page. Reaching an app mid-restore can corrupt the
	// running database connection while the restore renames files underneath it.
	if user_pending(user) && !app_is_login(a) {
		// A browser navigating to a gated app loads HTML, not XHR, and the SPA never
		// runs - a JSON error renders as raw JSON in the page. Redirect HTML
		// navigations; API callers still get JSON.
		accept := c.GetHeader("Accept")
		html := strings.Contains(accept, "text/html") && !strings.Contains(accept, "application/json")
		if user.Status == "pending-restore" {
			if html {
				c.Redirect(http.StatusFound, app_login_route("restore"))
			} else {
				respond_error(c, http.StatusServiceUnavailable, "restore_in_progress", "errors.restore_in_progress", nil)
			}
		} else {
			// Legacy pending states (pre-removal replication links) can no
			// longer complete; send the user to /login.
			if html {
				c.Redirect(http.StatusFound, app_login_route(""))
			} else {
				respond_error(c, http.StatusServiceUnavailable, "restore_in_progress", "errors.restore_in_progress", nil)
			}
		}
		c.Abort()
		return true
	}

	// Block app actions for accounts pending closure: the session is valid only to
	// reach the reactivation interstitial, which lives in /login and stays
	// reachable. HTML navigations redirect there; API callers get the JSON 403.
	if user != nil && user.Status == "closing" && !app_is_login(a) {
		accept := c.GetHeader("Accept")
		if strings.Contains(accept, "text/html") && !strings.Contains(accept, "application/json") {
			c.Redirect(http.StatusFound, app_login_route("closing"))
		} else {
			respond_error(c, http.StatusForbidden, "account_closing", "errors.account_closing", nil)
		}
		c.Abort()
		return true
	}

	// A token may be bound to one action and entity: routing ignores the method,
	// so without this an RSS token is equally good on the app's delete action.
	// Matched on the action pattern (":wiki/rss"); unbound tokens stay app-wide.
	if api_token != nil {
		entity_id := ""
		entity_fingerprint := ""
		if e != nil {
			entity_id = e.ID
			entity_fingerprint = e.Fingerprint
		} else if segment, _, found := strings.Cut(name, "/"); found && is_entity_segment(segment) {
			// The entity is not hosted here - a subscribed forum, feed or wiki
			// belongs to another server - so entity_by_any found nothing and
			// there is no id to compare. The identifier in the URL is what the
			// caller named, and a token bound to that entity carries the same
			// one; anything else still fails the comparison below.
			entity_id = segment
			entity_fingerprint = segment
		}
		if !token_allows(api_token, aa.name, entity_id, entity_fingerprint) {
			debug("403 token not valid for action: app=%s action=%s entity=%q token_action=%q token_entity=%q", a.id, aa.name, entity_id, api_token.Action, api_token.Entity)
			respond_error(c, http.StatusForbidden, "token_not_valid_for_this_action", "errors.app_token_action", nil)
			return true
		}
	}

	// Compute owner based on entity, domain route owner, or authenticated user
	var owner *User = user
	if e != nil {
		if o := user_owning_entity(e.ID); o != nil {
			owner = o
		}
	} else if owner == nil {
		owner = web_anonymous_owner(c.GetString("domain_owner"))
	}

	// Handle git Smart HTTP protocol for domain-routed repository entities.
	if git_route {
		return git_http_handler(c, a, owner, e, name)
	}

	// Mid-restore an account's files are renamed underneath anything holding
	// them. Its own requests are refused above, but another caller's requests
	// reach them as surely: an anonymous request to a public action runs with
	// the owner's storage. git_http_handler refuses the git routes itself. A
	// visitor's browser gets the message as text, not raw JSON.
	if user_pending(owner) && !app_is_login(a) {
		if prefer_html {
			respond_text(c, http.StatusServiceUnavailable, "errors.account_restoring", nil)
		} else {
			respond_error(c, http.StatusServiceUnavailable, "restore_in_progress", "errors.account_restoring", nil)
		}
		return true
	}

	// Require authentication for non-public actions
	if user == nil && !aa.Public {
		// Top-level browser navigations: redirect to login page at /
		// This applies even for file-serving actions (shell_static) — only iframe
		// requests should bypass auth for static file loading.
		if strings.Contains(c.GetHeader("Accept"), "text/html") && !web_is_iframe_request(c) {
			// If user has a session cookie but auth failed (suspended, expired, etc),
			// clear the invalid cookie to prevent redirect loops
			if web_cookie_get(c, "session", "") != "" {
				audit_session_anomaly("", rate_limit_client_ip(c), "invalid_session")
				web_cookie_unset(c, "session")
				c.Redirect(http.StatusFound, "/?reauth=1")
			} else {
				c.Redirect(http.StatusFound, "/")
			}
			return true
		}
		if !shell_static {
			respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
			return true
		}
	}

	// Require identity for authenticated users accessing non-login apps
	if user != nil && !app_is_login(a) && !aa.Public {
		if user.identity() == nil {
			if strings.Contains(c.GetHeader("Accept"), "text/html") {
				c.Redirect(http.StatusFound, app_login_route("identity"))
				return true
			}
			respond_error(c, http.StatusForbidden, "identity_required", "errors.identity_required", nil)
			return true
		}
	}

	// On an action it reaches, an asset token reads and nothing else, and that
	// holds outside the app-token block below: a public action skips every
	// check in there, yet still acts AS the user a credential names.
	if jwt_purpose == token_purpose_asset && c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead {
		debug("403 asset token on a mutating method: app=%s action=%s method=%s", a.id, name, c.Request.Method)
		respond_error(c, http.StatusForbidden, "app_token_read_only", "errors.access_denied", nil)
		return true
	}

	// App token authorization: enforce that Bearer JWT matches the target app.
	// Skip for static file serving (HTML, JS, CSS) — these don't expose user data.
	if user != nil && api_token == nil && !aa.Public && !shell_static {
		if !has_bearer {
			debug("403 app token required: app=%s action=%s method=%s has_bearer=%v", a.id, name, c.Request.Method, has_bearer)
			respond_error(c, http.StatusForbidden, "app_token_required", "errors.app_token_required", nil)
			return true
		}
		// Exact match, not "match unless empty": auth_create_app_token is the only
		// issuer and always stamps an app, so an empty claim is not a real token.
		if jwt_app != a.id {
			debug("403 app token mismatch: jwt_app=%s a.id=%s action=%s method=%s", jwt_app, a.id, name, c.Request.Method)
			respond_error(c, http.StatusForbidden, "app_token_mismatch", "errors.app_token_mismatch", nil)
			return true
		}
	}

	// Check app-level requirements. Skipped for static files in shell mode, and
	// for an action the app declared public: require.role and require.function
	// both answer "is this app for this user", which a route serving anonymous
	// callers by design has already said it does not ask. A public asset route
	// is public so a page's embedded bytes reach it with the URL's token, not
	// for anyone at all, so a caller who is signed in is asked all the same.
	//
	// app_visible runs the app's own require.function; it is cached per user,
	// so a burst of requests costs one call.
	if !shell_static && (!aa.Public || (aa.Asset && user != nil)) && (!av.user_allowed(user) || !app_visible(av, user)) {
		debug("403 access denied: app=%s action=%s user=%v", a.id, name, user != nil)
		respond_error(c, http.StatusForbidden, "access_denied", "errors.access_denied", nil)
		return true
	}

	// First-time setup for this user and app (the default permission grants),
	// now that the request is known to be allowed: a refused request must not
	// leave the app's grants behind in the user's database.
	app_user_setup(user, a.id)

	// Handle git Smart HTTP protocol
	if aa.Feature == "git" {
		repo := aa.parameters["repository"]
		if repo == "" {
			respond_text(c, http.StatusBadRequest, "errors.repository_required", nil)
			return true
		}
		// The routing above resolved the entity by id or fingerprint, except
		// when the URL carries git's customary ".git" suffix: that segment
		// resolves to nothing, so the request arrives here with no entity and
		// the caller's own owner. Resolve it now, owner included: a repository
		// whose owner is suspended is not found, as on every other route.
		if e == nil {
			if e = entity_by_any(strings.TrimSuffix(repo, ".git")); e != nil {
				o := user_owning_entity(e.ID)
				if o == nil {
					respond_error(c, http.StatusNotFound, "entity_not_found", "errors.entity_not_found", nil)
					return true
				}
				owner = o
			}
		}
		return git_http_handler(c, a, owner, e, aa.parameters["path"])
	}

	// CardDAV and CalDAV: the class-level route resolved no entity, so the
	// owner computed above is nobody unless a domain route named one. The
	// handler takes the owner from the credential and ignores it.
	if dav_served(aa.Feature) {
		return dav_http_handler(c, a, aa)
	}

	if web_serves_file(c, aa) {
		file := av.base + "/" + aa.File
		if strings.HasSuffix(aa.File, ".html") {
			web_serve_html(c, a, av, aa, e, file)
			return true
		}
		if web_cache_static(c, file, aa.Cache) {
			web_static_refund(c)
			return true
		}
		if strings.HasSuffix(strings.ToLower(aa.File), ".svg") {
			web_serve_svg_path(c, file)
			return true
		}
		if web_serve_compressed(c, a, av.base, file) {
			web_static_refund(c)
			return true
		}
		c.File(file)
		return true
	}

	// Serve static files from a directory
	if aa.Files != "" {
		if aa.filepath != "" {
			if !valid(aa.filepath, "filepath") {
				respond_error(c, http.StatusBadRequest, "invalid_file", "errors.invalid_file", nil)
				return true
			}
			file := av.base + "/" + aa.Files + "/" + aa.filepath
			//debug("Serving file from directory for app %q: %q", a.id, file)
			if web_cache_static(c, file, aa.Cache) {
				web_static_refund(c)
				return true
			}
			if strings.HasSuffix(strings.ToLower(aa.filepath), ".svg") {
				web_serve_svg_path(c, file)
			} else if web_serve_compressed(c, a, av.base, file) {
				web_static_refund(c)
			} else {
				web_serve_path(c, file)
			}
		} else {
			respond_error(c, http.StatusBadRequest, "no_file_specified", "errors.no_file_specified", nil)
		}
		return true
	}

	// Require authentication for database-backed apps (unless action is public)
	if av.Database.File != "" && user == nil && owner == nil && !aa.Public {
		respond_error(c, http.StatusUnauthorized, "authentication_required_for_database_access", "errors.auth_required_db", nil)
		return true
	}

	// The request's record of whose storage it has walked, shared by the
	// multipart check below and the action's writes.
	measured := &storage_request{}

	// Read the entire multipart body BEFORE running the action: parsing lazily
	// inside a.file() charges the client's transfer time against the 90s Starlark
	// timeout. And before the app's databases are opened, so a body still
	// arriving holds no handle on them. A parse error is left for the handler's
	// own a.file()/form call to surface.
	content_type := c.Request.Header.Get("Content-Type")
	if strings.HasPrefix(content_type, "multipart/form-data") {
		// Bound the body before parsing it. Content-Length is a hint a client
		// controls, so it only saves us reading a body we already know is too
		// big; MaxBytesReader is what actually enforces the ceiling.
		maximum := web_multipart_maximum(measured, user)
		if c.Request.ContentLength > maximum {
			respond_error(c, http.StatusRequestEntityTooLarge, "body_too_large", "errors.body_too_large", nil)
			return true
		}
		// The ceiling replaces the general one web_body_limit set, on the
		// client's own reader. A body held to the general ceiling - an
		// anonymous caller's, or one at its quota - keeps the deadline that
		// ceiling's bodies are held to; only a caller whose quota gives an
		// upload more room is left the idle bound alone.
		body := web_body_uncapped(c)
		if maximum > web_body_maximum+web_multipart_framing {
			body = web_body_original(c)
		}
		// Count what is actually read so a concurrent upload by the same user
		// sees a smaller ceiling. Innermost, so it meters the network body
		// rather than what MaxBytesReader let through.
		if user != nil {
			counter := &multipart_counter{reader: body, user: user.UID}
			defer counter.release()
			body = counter
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, body, maximum)
		// The parsed form's files are removed here, not left to net/http: an
		// aborted response skips the clean-up it does when a handler returns.
		defer func() {
			if c.Request.MultipartForm != nil {
				_ = c.Request.MultipartForm.RemoveAll()
			}
		}()
		if err := c.Request.ParseMultipartForm(web_multipart_memory); err != nil {
			// The size failure, and a body still arriving at its deadline, are
			// answered here: a form cut short is not run as though it were
			// whole. Every other parse error is still left for the handler's
			// own a.file()/form call to surface.
			var exceeded *http.MaxBytesError
			if errors.As(err, &exceeded) {
				respond_error(c, http.StatusRequestEntityTooLarge, "body_too_large", "errors.body_too_large", nil)
				return true
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
				return true
			}
			debug("Multipart parse: %v", err)
		}
	}

	// Set up database connections if needed
	if av.Database.File != "" {
		if user != nil {
			user.db = db_app(user, a)
			if user.db == nil {
				respond_error(c, http.StatusInternalServerError, "database_error", "errors.database_error", nil)
				return true
			}
			defer user.db.close()
		}

		if owner != nil && (user == nil || owner.UID != user.UID) {
			owner.db = db_app(owner, a)
			if owner.db == nil {
				respond_error(c, http.StatusInternalServerError, "database_error", "errors.database_error", nil)
				return true
			}
			defer owner.db.close()
		}
	}

	// Carry the route only when one matched, so a.domain.route is None for a
	// request that arrived by the app's own path. The route's owner is for the
	// file-serving path only - apps read the action's `owner` as "the requester
	// owns this data".
	domain := &DomainInfo{}
	if _, routed := c.Get("domain_route"); routed {
		domain.route = &DomainRouteInfo{
			context:   c.GetString("domain_context"),
			remainder: action_unescape(name),
		}
		if uid, ok := c.Get("domain_owner"); ok {
			if id, ok := uid.(string); ok && id != "" {
				domain.route.owner = user_by_uid(id)
			}
		}
	}

	// Create action
	action := Action{
		id:      action_id(),
		user:    user,
		owner:   owner,
		domain:  domain,
		app:     a,
		active:  av,
		token:   api_token,
		web:     c,
		inputs:  make(map[string]string),
		entity:  e,
		routing: routing,

		definition: aa,
	}

	// Capture the raw body so a.body can return it for signature verification
	// (Stripe webhooks), then restore Request.Body - io.ReadAll leaves it at EOF
	// and breaks multipart and form parsing downstream. A body that could not be
	// read whole - past its ceiling, past its deadline, or cut off - is refused
	// rather than run as though it had been sent empty.
	if c.Request.Body != nil && (strings.HasPrefix(content_type, "application/json") || strings.HasPrefix(content_type, "text/")) {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			var exceeded *http.MaxBytesError
			if errors.As(err, &exceeded) {
				respond_error(c, http.StatusRequestEntityTooLarge, "body_too_large", "errors.body_too_large", nil)
			} else {
				respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
			}
			return true
		}
		action.body = string(raw)
		c.Request.Body.Close()
		c.Request.Body = io.NopCloser(bytes.NewReader(raw))
		if strings.HasPrefix(content_type, "application/json") {
			var data map[string]any
			if jerr := json.Unmarshal(raw, &data); jerr == nil {
				for key, value := range data {
					action.inputs[key] = any_to_string(value)
				}
			}
		}
	}

	// What the route matched is what the action reads: its parameters, then the
	// routed entity, are written over any body key of the same name, for every
	// caller. A body key could otherwise repoint a parameter core has already
	// judged - an entity-bound token is checked against the identifier in the URL
	// - or the routed entity itself, so that a.input(class) disagreed with
	// a.entity, a.owner and the owner.db opened for the URL, and an app that
	// authorises on the route and queries on the input operated on two entities
	// under one set of checks. Query and form values are read only where inputs
	// hold no value.
	for k, v := range aa.parameters {
		action.inputs[k] = v
	}
	if e != nil && e.Class != "" {
		action.inputs[e.Class] = e.ID
	}

	// Check which engine the app uses, and run it
	switch av.Architecture.Engine {
	case "starlark":
		if aa.Function == "" {
			respond_error(c, http.StatusInternalServerError, "action_has_no_function", "errors.action_has_no_function", nil)
			return true
		}

		// Call Starlark function
		s := av.starlark()
		s.set("action", &action)
		s.set("app", a)
		s.set("host", c.Request.Host)
		s.set("origin", request_origin(c))
		// Whether the client is on this machine, which a passkey ceremony at a
		// loopback host needs (passkey_host_served).
		s.set("loopback", request_loopback(c))
		// A `public: true` action invoked anonymously has no Mochi-authenticated
		// caller, and is bound as exactly that: nothing. principal_storage answers
		// which account's data is read, so binding the owner adds only a false claim.
		s.set("user", user)
		s.set("owner", owner)
		// The storage walk the multipart check made, so the action's writes
		// share it (storage_request).
		s.set("measured", measured)
		// A credential that travelled in a URL or was minted for one - an asset
		// token reads and nothing else, and a link is copied - must not mint or
		// revoke the credentials that outlive it (mochi.token.create, delete).
		if carried || jwt_purpose == token_purpose_asset {
			s.set("carried", true)
		}
		// The caller's own session: mochi.user.session.list marks the current row
		// with it, and a step-up accrual is bound to it. Empty only for anonymous
		// callers - an app token has no cookie but names its session in the `kid`
		// it was signed under, and its holder is as entitled to a step-up as a
		// browser is.
		s.set("session", web_session_held(c, user))
		// The same session under the name only mochi.account.add reads, to
		// bind a browser's push subscription to the sign-in that made it. A
		// service call carries this one across, never "session", which a
		// step-up is bound to.
		s.set("login", web_session_held(c, user))
		s.set("language", request_language(c, user))
		if e != nil {
			s.set("route_entity", e.ID)
		}

		// The action writes through a writer web_action can close on it (see
		// action_writer), set back once the call is done.
		guard := &action_writer{ResponseWriter: c.Writer}
		c.Writer = guard
		result, err := s.call(aa.Function, sl.Tuple{&action})
		if err != nil {
			web_action_abandoned(a.id, guard, err)
		}
		c.Writer = guard.ResponseWriter
		if err != nil {
			// If the response has already been written (e.g. file serving),
			// we can't send an error response
			if c.Writer.Written() {
				web_action_written(&action)
				return true
			}
			web_action_error(c, a.id, request_language(c, user), err)
			return true
		}
		if !c.Writer.Written() {
			if result != sl.None {
				c.Render(http.StatusOK, sl_json{value: result})
			} else if !starlark_serving_get(s.thread) && !web_status_deliberate(c.Writer.Status()) {
				// NoRoute pre-sets 404 - override when a fire-and-forget action wrote no
				// response. NOT when a file was served: ServeContent may have set 304 with
				// no body, and forcing 200 breaks conditional GETs such as apt's InRelease.
				// NOT when the handler already chose a status either: gin's Redirect only
				// writes a body for a GET, so on any other method Written() stays false and
				// forcing 200 threw away the redirect, leaving a Location no browser acts on.
				c.Status(http.StatusOK)
			}
		}

	default:
		// manifest_validate admits starlark alone, so only a version built in
		// place reaches here; answered, so a broken one is not an empty 200.
		info("Action unknown engine %q version %q", av.Architecture.Engine, av.Architecture.Version)
		respond_error(c, http.StatusInternalServerError, "action_engine_unsupported", "errors.action_engine_unsupported", nil)
	}

	return true
}

// web_auth answers the account the request's session cookie signs in. The
// cookie is looked up once per request, and every later call reads the answer
// kept on the context. The cookie is set only at sign-in: a session's expiry
// is fixed then, and the cookie's lifetime matches it.
func web_auth(c *gin.Context) *User {
	if held, found := c.Get("mochi_login"); found {
		user, _ := held.(*User)
		return user
	}
	user := user_by_login(web_cookie_get(c, "session", ""))
	c.Set("mochi_login", user)
	return user
}

// web_user is the account a request is known to run as, looked up no
// further: the one web_action settled on, else the session cookie's once
// web_auth has read it, else nil.
func web_user(c *gin.Context) *User {
	if c == nil {
		return nil
	}
	held, found := c.Get("mochi_user")
	if !found {
		held, _ = c.Get("mochi_login")
	}
	user, _ := held.(*User)
	return user
}

// web_serve_svg sanitizes SVG content and serves it. svg_sanitize is
// best-effort and bypassable, so the Content-Security-Policy is the real
// guarantee. Content arrives as an open handle so the caller's own check still
// holds; a document too large to buffer is served as a download, which cannot
// execute.
func web_serve_svg(c *gin.Context, reader io.Reader) {
	buffer, err := io.ReadAll(io.LimitReader(reader, stream_svg_maximum+1))
	if err != nil {
		c.Status(http.StatusNotFound)
		return
	}

	if len(buffer) > stream_svg_maximum {
		c.Header("Content-Disposition", "attachment")
		c.Data(http.StatusOK, "image/svg+xml", buffer)
		io.Copy(c.Writer, reader)
		return
	}

	c.Header("Content-Security-Policy", svg_content_policy)
	c.Data(http.StatusOK, "image/svg+xml", svg_sanitize(buffer))
}

// web_serve_svg_path opens a path and serves it through web_serve_svg. It suits
// an app's own bundled files, where the path was built by the server and no
// caller-held handle has to be preserved.
func web_serve_svg_path(c *gin.Context, path string) {
	file, err := os.Open(path)
	if err != nil {
		c.Status(http.StatusNotFound)
		return
	}
	defer file.Close()
	web_serve_svg(c, file)
}

// web_cache_static sets a static file's cache headers and answers a
// conditional request itself. It returns true once the 304 is on the wire,
// and the caller must then stop: reading, sanitising or rendering the body
// after that is the work the conditional request exists to avoid.
func web_cache_static(c *gin.Context, path string, cache string) bool {
	if !web_cache {
		c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
		return false
	}
	// Use explicit cache policy if set in app.json action
	if cache != "" {
		switch cache {
		case "immutable":
			c.Header("Cache-Control", "public, max-age=31536000, immutable")
		case "static":
			c.Header("Cache-Control", "public, max-age=300")
		case "revalidate":
			c.Header("Cache-Control", "no-cache, must-revalidate")
			if information, err := os.Stat(path); err == nil {
				etag := fmt.Sprintf(`"%x"`, information.ModTime().UnixNano())
				c.Header("ETag", etag)
				if match := c.GetHeader("If-None-Match"); match == etag {
					c.AbortWithStatus(http.StatusNotModified)
					return true
				}
			}
		case "none":
			c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
		}
		return false
	}
	// Auto-detect cache policy from file path
	if strings.HasSuffix(path, ".html") {
		// HTML files should revalidate on every request
		// Add ETag based on file modification time for proper cache validation
		c.Header("Cache-Control", "no-cache, must-revalidate")
		if information, err := os.Stat(path); err == nil {
			etag := fmt.Sprintf(`"%x"`, information.ModTime().UnixNano())
			c.Header("ETag", etag)
			// Check If-None-Match header for conditional request
			if match := c.GetHeader("If-None-Match"); match == etag {
				c.AbortWithStatus(http.StatusNotModified)
				return true
			}
		}
	} else if match_hashed.MatchString(path) {
		// debug("Web asking browser to long term cache %q", path)
		c.Header("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		// debug("Web asking browser to short term cache %q", path)
		c.Header("Cache-Control", "public, max-age=300")
	}
	return false
}

// web_credentials are the cookies that carry a sign-in or a step of one. A
// browser's secure request gets each as __Host-<name>, which a browser takes
// only from this host itself, with Path=/ and no Domain: a sibling host, such
// as a world server at world.example.org, can toss a Domain=example.org cookie
// of the plain name into a visitor's browser, never one of the prefixed name.
var web_credentials = map[string]bool{"session": true, "login_partial": true, oauth_binding_cookie: true, network_login_cookie: true}

const web_cookie_prefix = "__Host-"

// web_cookie_since is when this core first gave browsers their credential
// cookies under the prefixed name (web_cookie_start).
var web_cookie_since atomic.Int64

// web_cookie_start records, the first time it runs, when this core began
// giving browsers prefixed credential cookies, which judges a plain one a
// browser still sends (web_cookie_legacy).
func web_cookie_start() {
	since := atoi(setting_get("cookie_prefixed", ""), 0)
	if since <= 0 {
		since = now()
		setting_set("cookie_prefixed", itoa(int(since)))
	}
	web_cookie_since.Store(since)
}

// web_cookie_secure reports whether cookies set on this request carry Secure.
func web_cookie_secure(c *gin.Context) bool {
	return web_https && !web_is_localhost(c)
}

// web_cookie_hosted reports whether this request's credential cookies take the
// __Host- prefix: a secure request from a browser, which sends fetch metadata
// on every request to an HTTPS origin. A native client (the Android client,
// curl) sends none and keeps the plain name, which no other host can put in
// its cookie jar. A browser too old to send it (Safari before 16.4) keeps the
// plain name as well, and with it the exposure the prefix closes.
func web_cookie_hosted(c *gin.Context) bool {
	return web_cookie_secure(c) && c.GetHeader("Sec-Fetch-Site") != ""
}

// web_cookie_legacy reports whether a credential a browser sent under its
// plain name on a secure request was issued before web_cookie_since, and so is
// the browser's own: every one issued since went to a browser under the
// prefixed name, so a plain one newer than that was put there by another host.
// Only a session and a partial sign-in are carried over; an OAuth or network
// ceremony lasts ten minutes, and one in flight at the upgrade starts again.
func web_cookie_legacy(name string, value string) bool {
	since := web_cookie_since.Load()
	if since <= 0 {
		return false
	}
	switch name {
	case "session":
		row, _ := db_open("db/sessions.db").row("select created from sessions where code=?", session_hash(value))
		return row != nil && row_int(row, "created") < since
	case "login_partial":
		// A partial lives 300 seconds from its last step (partial_create).
		row, _ := db_open("db/sessions.db").row("select expires from partial where id=?", value)
		return row != nil && row_int(row, "expires") < since+300
	}
	return false
}

// Get the value of a cookie. A credential (web_credentials) is read from its
// prefixed name first. On a browser's secure request its plain name is read
// only for a credential issued before this core prefixed them, which is then
// issued again under the prefixed name, once a request; this carries existing
// sign-ins over, and the release after next reads the plain name only from
// native clients.
func web_cookie_get(c *gin.Context, name string, def string) string {
	if !web_credentials[name] {
		value, err := c.Cookie(name)
		if err != nil {
			return def
		}
		return value
	}
	if value, err := c.Cookie(web_cookie_prefix + name); err == nil && value != "" {
		return value
	}
	value, err := c.Cookie(name)
	if err != nil || value == "" {
		return def
	}
	if web_cookie_hosted(c) {
		// Judged once a request, as the session itself is looked up once.
		judged, done := c.Get("cookie." + name)
		if !done {
			judged = web_cookie_legacy(name, value)
			c.Set("cookie."+name, judged)
			if judged == true {
				web_cookie_set(c, name, value)
			}
		}
		if judged != true {
			return def
		}
	}
	return value
}

// Set a cookie
func web_cookie_set(c *gin.Context, name string, value string) {
	web_cookie_write(c, name, value, 365*86400)
}

// web_cookie_write sets a cookie for age seconds, at Path=/. A credential
// (web_credentials) goes to a browser's secure request under the prefixed name
// with its plain name expired, and to any other request under the plain name,
// with a secure request's prefixed name expired, since a prefixed one left
// behind would be read in its place.
func web_cookie_write(c *gin.Context, name string, value string, age int) {
	secure := web_cookie_secure(c)
	c.SetSameSite(http.SameSiteLaxMode)
	if !web_credentials[name] {
		c.SetCookie(name, value, age, "/", "", secure, true)
		return
	}
	if web_cookie_hosted(c) {
		c.SetCookie(web_cookie_prefix+name, value, age, "/", "", true, true)
		c.SetCookie(name, "", -1, "/", "", secure, true)
		return
	}
	c.SetCookie(name, value, age, "/", "", secure, true)
	if secure {
		c.SetCookie(web_cookie_prefix+name, "", -1, "/", "", true, true)
	}
}

// Set a cookie scripts may read. Only for values a signed-out page has to be
// able to write for itself - the language picker on the login page has no
// session and no preference to save, so its choice can only live in a cookie
// the page itself sets. An httpOnly cookie of the same name would silently
// refuse that write.
func web_cookie_script(c *gin.Context, name string, value string) {
	secure := web_https && !web_is_localhost(c)
	c.SetSameSite(http.SameSiteLaxMode)
	c.SetCookie(name, value, 365*86400, "/", "", secure, false)
}

// Check if request is from localhost. Reads the socket peer rather than
// ClientIP, so no header can reach it even if a trusted-proxy list is ever
// configured: this decides cookie Secure and whether an OAuth callback is
// advertised as https.
func web_is_localhost(c *gin.Context) bool {
	ip := c.RemoteIP()
	return ip == "127.0.0.1" || ip == "::1" || ip == "localhost"
}

// Unset a cookie; a credential under both its names.
func web_cookie_unset(c *gin.Context, name string) {
	secure := web_cookie_secure(c)
	c.SetSameSite(http.SameSiteLaxMode)
	c.SetCookie(name, "", -1, "/", "", secure, true)
	if web_credentials[name] && secure {
		c.SetCookie(web_cookie_prefix+name, "", -1, "/", "", true, true)
	}
}

// Security headers middleware
func web_security_headers(c *gin.Context) {
	c.Header("X-Content-Type-Options", "nosniff")
	// A browser that has reached the server over TLS keeps to TLS for a year,
	// so a plain http:// link or typed address no longer reaches port 80, where
	// anyone on the path can answer in place of the redirect. Only for this
	// host: the names under it, hosted handles and users' domains, are not all
	// this server's to promise for.
	if c.Request.TLS != nil {
		c.Header("Strict-Transport-Security", "max-age=31536000")
	}
	// Apps must be frameable by the shell (SAMEORIGIN).
	// The shell page itself sets DENY in web_serve_shell().
	c.Header("X-Frame-Options", "SAMEORIGIN")
	// Sandboxed iframes without allow-same-origin have an opaque (null) origin,
	// so all requests are cross-origin. ES module scripts and crossorigin CSS
	// require CORS headers. Static assets are public, so this is safe.
	c.Header("Access-Control-Allow-Origin", "*")
	// Allow JS in sandboxed iframes (null origin) to read Content-Disposition so
	// downloads can use the server-supplied filename instead of falling back to
	// the URL or a hardcoded default.
	c.Header("Access-Control-Expose-Headers", "Content-Disposition")
	// Handle CORS preflight requests from sandboxed iframes.
	// When the iframe sends requests with Authorization header,
	// browsers send an OPTIONS preflight first. A preflight names its origin
	// and the method it asks about; a DAV client's OPTIONS probe carries
	// neither, and the feature route it reaches answers it (web_action sends
	// every other OPTIONS the preflight answer).
	if c.Request.Method == http.MethodOptions && (c.GetHeader("Origin") != "" || c.GetHeader("Access-Control-Request-Method") != "") {
		web_options_preflight(c)
		return
	}
	c.Header("Referrer-Policy", "strict-origin-when-cross-origin")
	c.Next()
}

// web_options_preflight answers an OPTIONS request the way the sandboxed
// iframes and the networks' web clients need: the methods a request may use,
// and the headers the browser asks to send. Lemmy, Mastodon and a Bluesky
// host allow every header, and their clients send their own: Voyager its
// User-Agent, a Bluesky client DPoP. No cross-origin answer here carries
// credentials, so a page may send no header it could not send from anywhere.
func web_options_preflight(c *gin.Context) {
	headers := "Authorization, Content-Type, Accept"
	if asked := web_preflight_headers(c.GetHeader("Access-Control-Request-Headers")); asked != "" {
		headers = asked
	}
	c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, PATCH, OPTIONS")
	c.Header("Access-Control-Allow-Headers", headers)
	c.Header("Access-Control-Max-Age", "86400")
	c.AbortWithStatus(http.StatusNoContent)
}

// web_preflight_headers is the header names a preflight asks for, each a
// token, or "" when it names none.
func web_preflight_headers(asked string) string {
	names := []string{}
	for _, name := range strings.Split(asked, ",") {
		name = strings.TrimSpace(name)
		if name == "" || len(name) > 100 || strings.IndexFunc(name, func(r rune) bool {
			return !(r == '-' || r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z')
		}) >= 0 {
			continue
		}
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

// web_path_app is the app a request's first path segment names, or nil. The
// root app's own segments are never another app's, whatever a binding or a
// manifest installed before they were reserved claims: they fall through to
// the root app, and the shell carries the home page's requests for them
// (app_paths_root).
func web_path_app(user *User, first string) *App {
	if app_path_root(first) {
		return nil
	}
	return app_for_path(user, first)
}

// web_static_refund moves a static file's charge from the request budget
// (rate_limit_api_middleware charges every request before routing) to the
// static files' own (rate_limit_static), once the file has been answered for
// no more than a stat and a send: revalidated, or from its stored compressed
// copy. Past the static budget the charge stays where it was. A signed-in page load fetches 45-83 files,
// and at one budget per address a shared address broke pages with 429s. Called
// only from the branches that served the file, never decided by a path the
// client chose; a file compressed on the fly, or HTML that may run the app's
// OpenGraph function, stays charged.
func web_static_refund(c *gin.Context) {
	key := rate_limit_client_key(c)
	if rate_limit_static.allow(key) {
		rate_limit_api.refund(key)
	}
}

// web_body_idle is how long a request body may stop arriving before the
// connection is cut: a pause longer than a radio handover, while one that
// keeps moving at any speed is never cut. A var so a test can shorten it.
var web_body_idle = 2 * time.Minute

// web_body_deadline is how long a body that is read whole into memory, one of
// at most web_body_maximum, may take to arrive in all. A megabyte has no reason
// to take minutes, and one that trickles a byte at a time under the idle bound
// would hold what has arrived of it for as long as the client likes. Uploads
// and pushed packs keep the idle bound alone. A var so a test can shorten it.
var web_body_deadline = 30 * time.Second

// web_idle_body moves the connection's read deadline web_body_idle on before
// each read of a request body, and clears it when the body ends, so a client
// that stops sending part way no longer holds its goroutine, descriptor and
// part buffer for as long as it keeps the connection open. A deadline, when
// set, is a moment no read may go past however recently the last one was.
type web_idle_body struct {
	body       io.ReadCloser
	controller *http.ResponseController
	deadline   time.Time
}

func (b *web_idle_body) Read(p []byte) (int, error) {
	deadline := time.Now().Add(web_body_idle)
	if !b.deadline.IsZero() && b.deadline.Before(deadline) {
		deadline = b.deadline
	}
	_ = b.controller.SetReadDeadline(deadline)
	n, err := b.body.Read(p)
	if err == io.EOF {
		_ = b.controller.SetReadDeadline(time.Time{})
	}
	return n, err
}

func (b *web_idle_body) Close() error {
	return b.body.Close()
}

// The ceiling on a request body, whatever it says it carries. A route that
// legitimately takes more - an app action's upload, a restore, a pushed pack, a
// DAV card - sets its own ceiling on the client's reader (web_body_original);
// a protocol engine may declare one for its paths (engine.body).
const web_body_maximum = 1 << 20 // 1MB

// Allowance for multipart framing — boundaries and per-part headers — on top of
// the payload a caller is entitled to send. Roughly 200 bytes per part, so this
// covers a form with several hundred of them.
const web_multipart_framing = 64 << 10 // 64KB

// web_multipart_memory is how much of a multipart body's file parts a parse
// keeps in memory before it writes them to a temporary file. A part of any real
// size goes to that file, which the in-flight budget and the storage quota
// bound, so a request waiting on its upload holds a megabyte at most, not the
// part. A part is read back from the file as from memory.
const web_multipart_memory = 1 << 20 // 1MB

// web_body_limit caps every request body at web_body_maximum, or at the cap a
// protocol engine declares for its paths. What a body says it is does not move
// the cap: Content-Type is the client's choice, and a handler that reads a body
// whole, as the sign-in routes do, would otherwise allocate whatever a body
// labelled multipart held. The client's own reader is kept for the routes that
// take more, which set their own cap on it (web_body_original).
func web_body_limit(c *gin.Context) {
	// Every body that has content gets the idle bound, a pushed pack and an
	// upload included. A websocket's upgrade carries none, so no deadline is
	// set that would outlive the request on the websocket.
	var idle *web_idle_body
	if c.Request.ContentLength != 0 || len(c.Request.TransferEncoding) > 0 {
		idle = &web_idle_body{body: c.Request.Body, controller: http.NewResponseController(c.Writer)}
		c.Request.Body = idle
	}
	c.Set(web_body_key, &web_body{reader: c.Request.Body, idle: idle})
	maximum := int64(web_body_maximum)
	if m := engine_body_maximum(c.Request.URL.Path); m > 0 {
		maximum = m
	} else if idle != nil {
		idle.deadline = time.Now().Add(web_body_deadline)
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maximum)
	c.Next()
}

// web_body_key is the request context key web_body_limit keeps the client's
// reader under.
const web_body_key = "body"

// web_body is a request body as web_body_limit found it, under the idle bound
// and no cap.
type web_body struct {
	reader io.ReadCloser
	idle   *web_idle_body
}

// web_body_original returns the client's request body without the cap
// web_body_limit set on it, for a route that takes more and wraps it in a
// MaxBytesReader of its own before reading a byte. A body that size keeps the
// idle bound and loses the deadline a megabyte is held to. Where web_body_limit
// did not run, it is the body as it stands.
func web_body_original(c *gin.Context) io.ReadCloser {
	if value, found := c.Get(web_body_key); found {
		if body, ok := value.(*web_body); ok {
			if body.idle != nil {
				body.idle.deadline = time.Time{}
			}
			return body.reader
		}
	}
	return c.Request.Body
}

// web_download_marker is the query parameter the shell adds to the address of
// a file it saves for a page (shell.js handleDownload): the link it follows,
// which nothing else builds.
const web_download_marker = "_download"

// web_download_marked reports whether a request is a file the shell saves,
// marked with web_download_marker=1, and takes the marker out of its query,
// so the action reads the query it would read without it.
func web_download_marked(c *gin.Context) bool {
	raw := c.Request.URL.RawQuery
	if raw == "" {
		return false
	}
	marked := false
	kept := []string{}
	for _, part := range strings.Split(raw, "&") {
		key, value, _ := strings.Cut(part, "=")
		if key == web_download_marker {
			marked = marked || value == "1"
			continue
		}
		kept = append(kept, part)
	}
	if len(kept) < len(strings.Split(raw, "&")) {
		c.Request.URL.RawQuery = strings.Join(kept, "&")
	}
	return marked
}

// web_download_writer answers a request the shell saves as a file
// (web_download_marked) with a refusal in place of any redirect its action
// or the file it serves would answer: the status a redirect asks for becomes
// 403, its Location is dropped, and so is the body that would go with it. A
// browser saves no file from a refusal. Not Modified is no redirect, and
// passes.
type web_download_writer struct {
	gin.ResponseWriter
	refused bool
}

func (w *web_download_writer) WriteHeader(code int) {
	if code >= 300 && code < 400 && code != http.StatusNotModified {
		w.refused = true
		w.ResponseWriter.Header().Del("Location")
		w.ResponseWriter.Header().Del("Refresh")
		code = http.StatusForbidden
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *web_download_writer) Write(data []byte) (int, error) {
	if w.refused {
		return len(data), nil
	}
	return w.ResponseWriter.Write(data)
}

func (w *web_download_writer) WriteString(text string) (int, error) {
	if w.refused {
		return len(text), nil
	}
	return w.ResponseWriter.WriteString(text)
}

// web_body_uncapped is web_body_original for a route whose own cap is no
// larger than the general one plus framing: the body keeps the deadline
// web_body_limit gave it, as a body of that size is held to.
func web_body_uncapped(c *gin.Context) io.ReadCloser {
	if value, found := c.Get(web_body_key); found {
		if body, ok := value.(*web_body); ok {
			return body.reader
		}
	}
	return c.Request.Body
}

// multipart_inflight counts the multipart bytes each user is currently spooling
// to disk. web_multipart_maximum derives its ceiling from STORED bytes, which
// bounds one request and says nothing about several at once: parsing happens
// before the Starlark semaphore, so N concurrent uploads each got the whole
// remaining quota and together filled the cache filesystem.
var multipart_inflight = struct {
	lock  sync.Mutex
	bytes map[string]int64
}{bytes: map[string]int64{}}

// multipart_inflight_add moves a user's in-flight total, dropping the entry when
// it reaches zero so the map tracks live uploads rather than every user seen.
func multipart_inflight_add(user string, count int64) {
	multipart_inflight.lock.Lock()
	defer multipart_inflight.lock.Unlock()
	total := multipart_inflight.bytes[user] + count
	if total <= 0 {
		delete(multipart_inflight.bytes, user)
		return
	}
	multipart_inflight.bytes[user] = total
}

// multipart_inflight_total reports the bytes this user is spooling right now.
func multipart_inflight_total(user string) int64 {
	multipart_inflight.lock.Lock()
	defer multipart_inflight.lock.Unlock()
	return multipart_inflight.bytes[user]
}

// multipart_counter charges bytes to the user as they are actually read. It
// counts reads rather than trusting Content-Length because a chunked body
// declares none, and that is exactly the request the length pre-check cannot
// refuse.
type multipart_counter struct {
	reader io.ReadCloser
	user   string
	count  int64
}

func (m *multipart_counter) Read(p []byte) (int, error) {
	n, err := m.reader.Read(p)
	if n > 0 {
		m.count += int64(n)
		multipart_inflight_add(m.user, int64(n))
	}
	return n, err
}

func (m *multipart_counter) Close() error {
	return m.reader.Close()
}

// release returns this request's bytes to the user's budget. Safe to call more
// than once - the second call has nothing left to give back.
func (m *multipart_counter) release() {
	if m.count == 0 {
		return
	}
	multipart_inflight_add(m.user, -m.count)
	m.count = 0
}

// web_multipart_maximum bounds an app action's multipart body, derived from the
// caller's storage quota: it replaces web_body_limit's general cap, and
// ParseMultipartForm spools the whole body to os.TempDir(), usually a tmpfs. Gated on the
// authenticated user, never the owner - an anonymous request to a public action
// runs as the owner.
func web_multipart_maximum(request *storage_request, user *User) int64 {
	// An anonymous caller has no storage quota and nothing holding them
	// accountable, and so gets no more room for a multipart body than for any
	// other body.
	if user == nil {
		return web_body_maximum + web_multipart_framing
	}
	remaining, err := storage_remaining(request, user)
	// Unmeasurable or already at quota: allow a minimal body so the handler
	// can answer with its own quota error rather than the caller seeing a
	// truncated upload.
	if err != nil || remaining <= 0 {
		return web_body_maximum + web_multipart_framing
	}
	// Charge uploads this user already has in flight against the same budget.
	// Without it the quota is per-request and N connections each get all of it.
	remaining -= multipart_inflight_total(user.UID)
	if remaining <= 0 {
		return web_body_maximum + web_multipart_framing
	}
	// Administrators are quota-exempt (MaxInt64). Give them a finite ceiling
	// anyway — unbounded is the thing being fixed — sized at the per-user
	// quota, which is far beyond any real single upload.
	if remaining > file_maximum_storage {
		remaining = file_maximum_storage
	}
	return remaining + web_multipart_framing
}

// web_serve_path answers with the file at path, refusing a directory. gin's
// Context.File is http.ServeFile, which renders an HTML index for a directory
// holding no index.html, and path_valid refuses empty components but not a
// component that happens to name a directory. A missing file still goes through
// to ServeFile so its own 404 is unchanged; only the listing is intercepted.
// sl_write_file guards this itself with os.Open/Stat - the bundle routes did not.
func web_serve_path(c *gin.Context, path string) {
	if information, err := os.Stat(path); err == nil && information.IsDir() {
		// AbortWithStatus, not Status: the header has to be committed here.
		// ServeFile writes its own 404 for a missing file, so a directory must
		// answer the same way rather than leaving the status for whatever
		// writes next.
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	c.File(path)
}

// web_anonymous_owner resolves the account an anonymous request that named no
// entity serves. routed is the domain route's owner, empty when the request
// arrived by no route or by a route naming nobody.
//
// A route that named an owner is answered by that owner or not at all. An
// account that no longer resolves - user_by_uid returns nil for suspended and
// for purged alike - must not slide onto another account, or the hostname
// starts publishing that account's storage under someone else's domain.
// domains_middleware declines to route such a request at all, so this is the
// second line.
//
// With no route there is nobody. A public class-level action reached
// anonymously runs with no storage account, and its first storage call is
// refused as storage_absent, which web_action_error answers with 401. An
// action that must serve anonymous callers from one account's data - the
// comptroller's Stripe webhook - is bound to that account by a domain route
// naming it as owner, never by a default the server chooses.
func web_anonymous_owner(routed string) *User {
	if routed == "" {
		return nil
	}
	return user_by_uid(routed)
}

// web_static reports whether a request is answered with a file the action
// declares, by itself or from a directory, which needs no credential.
func web_static(c *gin.Context, aa *AppAction) bool {
	return web_serves_file(c, aa) || (aa.Files != "" && aa.filepath != "")
}

// web_serves_file reports whether an action declaring a file will answer this
// request with the file rather than with its function. Both the shell_static
// bypass and the branch that writes the file ask it, so they cannot disagree.
func web_serves_file(c *gin.Context, aa *AppAction) bool {
	if aa.File == "" {
		return false
	}
	// file+function+opengraph negotiates: HTML to a browser or crawler, the
	// function to an API caller.
	if aa.Function == "" || aa.OpenGraph == "" {
		return true
	}
	accept := c.GetHeader("Accept")
	return strings.Contains(accept, "text/html") && !strings.Contains(accept, "application/json")
}

// web_read_refused reports whether a GET or HEAD would run an action's
// function the app has not marked read. Routing ignores the method and a page
// builds request paths from data, so an avatar's address holding a crafted
// comment id ("../delete?x=") would otherwise be a GET of the app's delete
// action, its inputs read from the query string. An asset action is what an
// <img> reads, a declared file or files directory answers before any function
// runs, and the git and DAV engines answer their own methods.
func web_read_refused(c *gin.Context, aa *AppAction, git bool) bool {
	if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead {
		return false
	}
	if aa.Read || aa.Asset || git || aa.Feature == "git" || dav_served(aa.Feature) {
		return false
	}
	if web_serves_file(c, aa) || aa.Files != "" {
		return false
	}
	return aa.Function != ""
}

// same_user reports whether two users are the same account, nil being nobody.
// A token and the cookie each resolve a value of their own, so the pointers
// cannot say.
func same_user(a *User, b *User) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.UID == b.UID
}

// web_set_aside answers what a request goes on with once the token it carried
// is set aside: the user its cookie, if any, names, and nothing the token
// claimed - its app, its purpose, that it was a bearer, that it came in the
// URL. Every set-aside drops all of them, so a check reading any one of them
// later judges the cookie's request and not the token's.
func web_set_aside(c *gin.Context) (user *User, app string, purpose string, bearer bool, carried bool) {
	return web_auth(c), "", "", false, false
}

// web_bearer_invalid marks the answer to a request whose bearer this server
// could not verify (an ended, unknown or forged token), whatever the status
// the request goes on to get as it runs without it: a client holding the token
// then knows to drop it and ask for another, where a refusal alone may be the
// action's own (an attachment withheld from a reader whose token is good).
func web_bearer_invalid(c *gin.Context) {
	c.Header("WWW-Authenticate", `Bearer error="invalid_token"`)
}

// asset_token_ignored reports whether a credential minted for URL-borne use is
// set aside for an action: everywhere but the actions declared to serve assets
// and the static files, which need no credential at all.
func asset_token_ignored(purpose string, aa *AppAction, static bool) bool {
	return purpose == token_purpose_asset && aa != nil && !aa.Asset && !static
}

// foreign_token_ignored reports whether a verified JWT names an app other than
// the one serving a public action, and so must not act as the user there. A
// read of an asset action the manifest marks shared keeps it: every app's
// page shows a person's avatar, and reaching a person this server knows only
// through the user's own directory takes the user's identity. Any other asset
// sets it aside: an attachment or photo route serves whatever id it is asked
// for, so keeping the token let any app's page read the user's private ones.
// Private actions are left to the app-token gate, which refuses the token
// outright.
func foreign_token_ignored(app string, bearer bool, token *Token, a *App, aa *AppAction, method string) bool {
	if !bearer || token != nil || a == nil || aa == nil || app == a.id || !aa.Public {
		return false
	}
	return !aa.Asset || !aa.Shared || (method != http.MethodGet && method != http.MethodHead)
}

// opengraph_absolute makes an app's og:image absolute: a crawler fetching from
// outside has nothing to resolve a relative reference against and drops it. The
// path is treated as a directory even without a trailing slash, which is what
// entity routes such as /people/<fingerprint> need.
func opengraph_absolute(image, scheme, host, path string) string {
	if strings.Contains(image, "://") || strings.HasPrefix(image, "//") {
		return image
	}
	if strings.HasPrefix(image, "/") {
		return scheme + "://" + host + image
	}
	if !strings.HasSuffix(path, "/") {
		path += "/"
	}
	return scheme + "://" + host + path + image
}

// web_opengraph_subject is the entity an Open Graph function describes, and the
// account whose storage it reads, for a page that reached its app with no
// entity. On a whole-site route (method "app") a page's path names its entity
// in its first segment, as /<app>/<entity>/... does on the app's own path,
// where web_path resolves it: that entity, read in its owner's storage, so the
// page describes what the same page does there and no more. A first segment of
// an entity's shape that names none here, or one whose owner is suspended or
// closing, leaves nobody, as it does there. A path naming no entity reads the
// route's owner's storage, which the route's own actions read for an
// anonymous caller. A page reached any other way has nobody.
func web_opengraph_subject(c *gin.Context) (*Entity, *User) {
	if c.GetString("domain_method") != "app" {
		return nil, nil
	}
	first, _, _ := strings.Cut(web_route_action(c, web_segments(c.Request.URL)), "/")
	if e := entity_by_any(first); e != nil {
		owner := user_owning_entity(e.ID)
		if owner == nil {
			return nil, nil
		}
		return e, owner
	}
	if is_entity_segment(first) {
		return nil, nil
	}
	return nil, web_anonymous_owner(c.GetString("domain_owner"))
}

func web_serve_file_with_opengraph(c *gin.Context, a *App, av *AppVersion, aa *AppAction, e *Entity, file string) bool {
	// The entity the page describes, and its owner for database access: the
	// routed entity, or the one a whole-site route's path names
	// (web_opengraph_subject).
	subject := e
	var owner *User
	if e != nil {
		owner = user_owning_entity(e.ID)
	} else {
		subject, owner = web_opengraph_subject(c)
	}
	user := web_auth(c)

	// Set up database connection if needed
	if av.Database.File != "" {
		if owner == nil {
			return false
		}
		owner.db = db_app(owner, a)
		if owner.db != nil {
			defer owner.db.close()
		}
	}

	// Call Starlark function to get OG data
	s := av.starlark()
	s.set("app", a)
	// The caller is whoever actually asked, nobody included; `storage` keeps the
	// reads on the owner's databases. Binding user to the owner would hand an
	// authenticated stranger the owner's identity.
	s.set("user", user)
	s.set("owner", owner)
	s.set("storage", owner)
	// OpenGraph rendering is primarily for external viewers (crawlers, link
	// previews). Use Accept-Language to drive the meta-tag language; a
	// logged-in viewer's specific preference can be wired in later if needed.
	s.set("language", request_language(c, nil))
	// A web request's, for the cache it may use (cache_request).
	s.set("request", true)
	// The domain the page is served on (thread_served_host), so the
	// function's mochi.server.url() names the host the page answers on, as an
	// action's does, rather than the public URL the owner set.
	if host := web_served_host(c); host != "" {
		s.set("domain", host)
	}

	// Build parameters dict for the function
	params := sl.NewDict(len(aa.parameters))
	for k, v := range aa.parameters {
		params.SetKey(sl.String(k), sl.String(v))
	}

	// Add entity info if present
	if subject != nil {
		params.SetKey(sl.String("entity"), sl.String(subject.ID))
		params.SetKey(sl.String("fingerprint"), sl.String(subject.Fingerprint))
	}

	// The path the app answers at on this host (web_base), which an image the
	// function names from the host's root is built on: a relative one is
	// joined onto the page's own path, which a post's page nests under.
	params.SetKey(sl.String("base"), sl.String(web_base(c, a, user)))

	// Build request URL for og:url
	scheme := "https"
	if !web_https {
		scheme = "http"
	}
	url := scheme + "://" + c.Request.Host + c.Request.URL.Path

	result, err := s.call(aa.OpenGraph, sl.Tuple{params})
	if err != nil {
		debug("OpenGraph function %q error: %v", aa.OpenGraph, err)
		return false
	}

	// Convert result to map
	og := sl_decode_map(result)
	if og == nil {
		debug("OpenGraph function %q returned invalid data", aa.OpenGraph)
		return false
	}

	// Read HTML file
	html, read_error := os.ReadFile(file)
	if read_error != nil {
		return false
	}
	content := string(html)

	// Replace OG meta tags
	if title, ok := og["title"].(string); ok && title != "" {
		content = regexp_replace_meta(content, "og:title", title)
		content = regexp_replace_meta(content, "twitter:title", title)
		content = regexp_replace_tag(content, "title", title)
		content = regexp_replace_meta_name(content, "title", title)
	}
	if desc, ok := og["description"].(string); ok && desc != "" {
		content = regexp_replace_meta(content, "og:description", desc)
		content = regexp_replace_meta(content, "twitter:description", desc)
		content = regexp_replace_meta_name(content, "description", desc)
	}
	if image, ok := og["image"].(string); ok && image != "" {
		image = opengraph_absolute(image, scheme, c.Request.Host, c.Request.URL.Path)
		escaped := escape_attribute(image)
		// Add og:image if not already present
		if !strings.Contains(content, `property="og:image"`) {
			content = strings.Replace(content, `<meta property="og:description"`,
				`<meta property="og:image" content="`+escaped+`" />`+"\n    "+`<meta property="og:description"`, 1)
		} else {
			content = regexp_replace_meta(content, "og:image", image)
		}
		// Add twitter:image if not already present
		if !strings.Contains(content, `property="twitter:image"`) {
			content = strings.Replace(content, `<meta property="twitter:description"`,
				`<meta property="twitter:image" content="`+escaped+`" />`+"\n    "+`<meta property="twitter:description"`, 1)
		} else {
			content = regexp_replace_meta(content, "twitter:image", image)
		}
	}
	if og_type, ok := og["type"].(string); ok && og_type != "" {
		content = regexp_replace_meta(content, "og:type", og_type)
	}
	if links := opengraph_links(og["links"]); links != "" {
		content = strings.Replace(content, "</head>", links+"</head>", 1)
		opengraph_headers(c, og["links"])
	}
	content = opengraph_place(content, opengraph_entry(og["entry"]))

	// Always set og:url to current URL
	if !strings.Contains(content, `property="og:url"`) {
		escaped := escape_attribute(url)
		content = strings.Replace(content, `<meta property="og:type"`,
			`<meta property="og:url" content="`+escaped+`" />`+"\n    "+`<meta property="og:type"`, 1)
	} else {
		content = regexp_replace_meta(content, "og:url", url)
	}

	// Inject routing meta tags: the routed entity's, not the subject's, as the
	// page carries without Open Graph (web_serve_html), so its script routes the
	// same either way.
	content = web_inject_meta_tags(c, a, e, content)
	content = web_mark_anonymous(content, user)
	content = web_apply_user_document_theme(content, user)

	c.Header("Content-Type", "text/html; charset=utf-8")
	// The requester's theme is baked in, as on every other HTML path: no shared
	// cache, and no file-level validator, may hand it to anyone else.
	if web_cache {
		c.Header("Cache-Control", "private, max-age=60")
	} else {
		c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
	}
	c.Header("Vary", "Cookie")
	c.String(http.StatusOK, content)
	return true
}

// opengraph_rel_re is the shape of a link relation.
var opengraph_rel_re = regexp.MustCompile(`^[a-z][a-z-]*$`)

// opengraph_links renders the links an OpenGraph function declares for other
// sites to read - [{rel, href}], such as rel="me" to the person's accounts on
// other networks, which those networks verify by fetching the page - as link
// tags for the head. A crawler reads the served HTML, so they are written here
// and not by the page's script.
func opengraph_links(value any) string {
	links, _ := value.([]any)
	var tags strings.Builder
	for _, item := range links {
		link, _ := item.(map[string]any)
		rel, _ := link["rel"].(string)
		href, _ := link["href"].(string)
		if !opengraph_rel_re.MatchString(rel) || !strings.HasPrefix(href, "https://") && !strings.HasPrefix(href, "http://") {
			continue
		}
		tags.WriteString(`<link rel="` + escape_attribute(rel) + `" href="` + escape_attribute(href) + `" />` + "\n    ")
	}
	return tags.String()
}

// web_action_find resolves a request path to one of the app's actions.
//
// An entity reached through domain routing is absent from the path, so its
// class-scoped patterns are tried first: the root (":feed"), an API path
// ("-/information" as ":feed/-/information") and a bare name, which
// web_action_find_bare weighs as a page or an API action. Main-site paths
// already carry the fingerprint ("abc123/-/information"), and a path that is
// the entity's own fingerprint is its root, so both resolve as given. A miss
// on a bare name or the root comes back as the app's catch-all page when it
// has one; a miss on an entity's -/ path is a miss, never the class-level
// action of the same name.
func web_action_find(av *AppVersion, name string, e *Entity, prefer_html bool) *AppAction {
	if e != nil && e.Class != "" && name != e.Fingerprint && name != e.ID {
		var aa *AppAction
		switch {
		case name == "":
			aa = av.find_action(":" + e.Class)
		case strings.HasPrefix(name, "-/"):
			// An entity's own domain answers its own actions only. A miss is
			// a miss: falling through to the class-level action of the same
			// name would run it against the owner's storage, outside the
			// entity's access rules (a class-level list would hand a stranger
			// every project the owner has).
			return av.find_action(":" + e.Class + "/" + name)
		case !strings.Contains(name, "/"):
			aa = web_action_find_bare(av, e.Class, name, prefer_html)
		}
		if aa != nil {
			return aa
		}
	}
	return av.find_action(name)
}

// web_action_foreign reports whether an action path under a route to one
// entity begins with another entity, here or one the directory knows, which
// the class's patterns (":feed/:post") would take for their parameter and
// serve under the route: the owner's other feeds' posts, or a remote feed's,
// on a domain routed to one. The route's own entity, and a segment naming no
// entity, such as a wiki page whose name has a fingerprint's shape, are not.
func web_action_foreign(name string, e *Entity) bool {
	first, _, _ := strings.Cut(name, "/")
	if e == nil || first == e.Fingerprint || first == e.ID || !is_entity_segment(first) {
		return false
	}
	if other := entity_by_any(first); other != nil {
		return other.ID != e.ID
	}
	known, _ := db_open("db/directory.db").exists("select 1 from entries where (entity=? or fingerprint=?) and entity!=?", first, first, e.ID)
	return known
}

// web_action_find_bare resolves a bare name on an entity's own domain, where
// it may be a page (":wiki/:page", ":feed/rss") or an API action
// (":wiki/-/search"). A browser gets the page whenever there is one, so a
// wiki page called "search" still opens. Another client gets the API action,
// unless the app declared the name itself as a page route: a feed reader
// fetching /rss reaches ":feed/rss", which the API pattern ":feed/-/:post"
// would otherwise claim by parameter. A miss on either side comes back as
// the app's catch-all page, which stands only when nothing else matches.
func web_action_find_bare(av *AppVersion, class string, name string, prefer_html bool) *AppAction {
	page_pattern := ":" + class + "/" + name
	api_pattern := ":" + class + "/-/" + name
	page := av.find_action(page_pattern)
	api := av.find_action(api_pattern)
	page_found := page != nil && page.name != ""
	api_found := api != nil && api.name != ""
	switch {
	case prefer_html && page_found:
		return page
	case page_found && page.name == page_pattern && (!api_found || api.name != api_pattern):
		return page
	case api_found:
		return api
	case page_found:
		return page
	case api != nil:
		return api
	}
	return page
}

// Check if a URL segment looks like an entity identifier (fingerprint or full ID)
var entity_segment_re = regexp.MustCompile(`^[1-9A-HJ-NP-Za-km-z]{9}$|^[1-9A-HJ-NP-Za-km-z]{50,51}$`)

func is_entity_segment(s string) bool {
	return entity_segment_re.MatchString(s)
}

// Build routing meta tags and base href, inject them after <head>
func web_inject_meta_tags(c *gin.Context, a *App, e *Entity, content string) string {
	var tags []string

	app := c.GetString("mochi_app_path")
	dm := c.GetString("domain_method")

	// For domain routing, use the matched route path so SPAs on subpath
	// routes (e.g. acunningham.org/feed → feed entity) resolve assets and
	// client-side routes under that subpath rather than the domain root.
	route_path := "/"
	if dm == "entity" || dm == "app" {
		if r, ok := c.Get("domain_route"); ok {
			if rt, ok := r.(*route); ok && rt.Path != "" {
				route_path = rt.Path
				if !strings.HasSuffix(route_path, "/") {
					route_path += "/"
				}
			}
		}
	}

	// Compute base href for correct relative URL resolution on deep routes.
	// Must be a static tag (not JS-generated) so the browser's preload scanner
	// resolves ./assets/... correctly before any scripts execute.
	if dm == "entity" || dm == "app" {
		tags = append(tags, `<base href="`+escape_attribute(route_path)+`">`)
	} else if e != nil && app != "" {
		tags = append(tags, `<base href="/`+escape_attribute(app)+`/`+escape_attribute(e.Fingerprint)+`/">`)
	} else if e != nil {
		tags = append(tags, `<base href="/`+escape_attribute(e.Fingerprint)+`/">`)
	} else if app != "" {
		tags = append(tags, `<base href="/`+escape_attribute(app)+`/">`)
	}

	if app != "" {
		tags = append(tags, `<meta name="mochi:app" content="`+escape_attribute(app)+`">`)
	}
	// The app's id, as /_/token names it to the shell: a page outside the
	// shell keys its browser storage on it, as the shell does, so the two
	// share an app's values whatever address the app was reached by.
	if a != nil && a.id != "" {
		tags = append(tags, `<meta name="mochi:app:identifier" content="`+escape_attribute(a.id)+`">`)
	}
	if e != nil {
		tags = append(tags, `<meta name="mochi:class" content="`+escape_attribute(e.Class)+`">`)
		tags = append(tags, `<meta name="mochi:entity" content="`+escape_attribute(e.ID)+`">`)
		tags = append(tags, `<meta name="mochi:fingerprint" content="`+escape_attribute(e.Fingerprint)+`">`)
	} else if seg := c.GetString("mochi_entity_segment"); seg != "" {
		tags = append(tags, `<meta name="mochi:fingerprint" content="`+escape_attribute(seg)+`">`)
	}
	if dm == "entity" || dm == "app" {
		// content carries the matched route path so SPAs can derive their basepath
		tags = append(tags, `<meta name="mochi:domain" content="`+escape_attribute(route_path)+`">`)
	}
	if len(tags) > 0 {
		injection := "\n    " + strings.Join(tags, "\n    ")
		content = strings.Replace(content, "<head>", "<head>"+injection, 1)
	}
	return content
}

// web_mark_anonymous tells a page served to a request with no session that it
// has none, so its scripts skip asking /_/token for an app token that can
// only be refused, a round trip before the page asks for any data. A hint, not
// a credential: the server still authenticates every request the page makes,
// and a page without the mark asks as before.
func web_mark_anonymous(content string, user *User) string {
	if user != nil {
		return content
	}
	return strings.Replace(content, "<head>", "<head>\n    "+`<meta name="mochi:anonymous" content="true">`, 1)
}

// web_with_query gives path the request's query: a redirect that only adds a
// trailing slash keeps what the address asked, the shell frame's markers
// (_shell, _frame) among it.
func web_with_query(c *gin.Context, path string) string {
	if c.Request.URL.RawQuery == "" {
		return path
	}
	return path + "?" + c.Request.URL.RawQuery
}

// web_insert_first puts markup at the start of a page, after its doctype, so
// it runs before anything the page holds: a script the page put ahead of its
// <head> runs before one placed in it. Comments and an XML declaration ahead
// of the doctype are passed over, as the parser passes over them; with no
// doctype the markup goes before the first thing that is none of these, as
// the page was in quirks mode already.
func web_insert_first(content string, markup string) string {
	at := 0
	for {
		at += len(content[at:]) - len(strings.TrimLeft(content[at:], "\ufeff \t\r\n\f"))
		rest := content[at:]
		if strings.HasPrefix(rest, "<!--") {
			end := strings.Index(rest[4:], "-->")
			if end < 0 {
				break
			}
			at += 4 + end + 3
			continue
		}
		if strings.HasPrefix(rest, "<?") {
			end := strings.IndexByte(rest, '>')
			if end < 0 {
				break
			}
			at += end + 1
			continue
		}
		if len(rest) >= 9 && strings.EqualFold(rest[:9], "<!doctype") {
			if end := strings.IndexByte(rest, '>'); end >= 0 {
				at += end + 1
			}
		}
		break
	}
	return content[:at] + markup + content[at:]
}

// Serve an HTML file with routing meta tags injected after <head>
func web_serve_html(c *gin.Context, a *App, av *AppVersion, aa *AppAction, e *Entity, file string) {
	// When shell is active and this is an iframe request, serve static HTML
	// with no injection — token and context are delivered via postMessage.
	// We patch the inline theme script to handle the sandboxed iframe's
	// inability to access document.cookie (opaque origin).
	if web_is_iframe_request(c) {
		html, err := os.ReadFile(file)
		if err != nil {
			respond_text(c, http.StatusNotFound, "errors.file_not_found", nil)
			return
		}
		content := string(html)
		// Inject base href so the browser's preload scanner resolves relative
		// asset paths (./assets/...) correctly even on deep URL paths.
		if app := c.GetString("mochi_app_path"); app != "" {
			content = strings.Replace(content, "<head>", `<head><base href="/`+escape_attribute(app)+`/">`, 1)
		}
		user := web_auth(c)
		content = web_apply_user_document_theme(content, user)
		// Inject the iframe shim before everything else. Loaded from the
		// menu app's dist (apps/menu/web/public/iframe-shim.js) so it
		// hot-reloads on rebuild. Empty string means menu unavailable —
		// skip injection rather than break iframe serving.
		if shim := shell_iframe_shim_load(user); shim != "" {
			content = web_insert_first(content, "<script>"+shim+"</script>")
		}
		// The frame's address carries the shell's secret (_frame), which only
		// the page the shell asked for may hold: a page this one navigates
		// to, on this server too, is told the origin it came from and no more.
		c.Header("Referrer-Policy", "strict-origin")
		c.Header("Content-Type", "text/html; charset=utf-8")
		// Never stored: each frame's address carries a secret of its own, so
		// no stored copy could serve another frame, and the secret is kept
		// out of the browser's cache; the user's theme is baked in too.
		c.Header("Cache-Control", "no-store")
		c.Header("Vary", "Cookie")
		c.String(http.StatusOK, content)
		return
	}

	// Try OG injection first (it also injects routing meta tags)
	if aa.OpenGraph != "" {
		if web_serve_file_with_opengraph(c, a, av, aa, e, file) {
			return
		}
	}

	// Read HTML file
	html, err := os.ReadFile(file)
	if err != nil {
		respond_text(c, http.StatusNotFound, "errors.file_not_found", nil)
		return
	}
	user := web_auth(c)
	content := web_inject_meta_tags(c, a, e, string(html))
	content = web_mark_anonymous(content, user)
	content = web_apply_user_document_theme(content, user)

	c.Header("Content-Type", "text/html; charset=utf-8")
	// User-specific theme is baked in — prevent shared caches from
	// serving one user's appearance to another. Short private
	// maximum-age covers rapid app switching without a server round-trip.
	if web_cache {
		c.Header("Cache-Control", "private, max-age=60")
	} else {
		c.Header("Cache-Control", "no-cache, no-store, must-revalidate")
	}
	c.Header("Vary", "Cookie")
	c.String(http.StatusOK, content)
}

// Replace Open Graph meta tag content
func escape_attribute(value string) string {
	value = strings.ReplaceAll(value, `&`, `&amp;`)
	value = strings.ReplaceAll(value, `"`, `&quot;`)
	value = strings.ReplaceAll(value, `<`, `&lt;`)
	value = strings.ReplaceAll(value, `>`, `&gt;`)
	return value
}

func regexp_replace_meta(html, property, value string) string {
	value = escape_attribute(value)

	pattern := regexp.MustCompile(`<meta\s+property="` + regexp.QuoteMeta(property) + `"\s+content="[^"]*"\s*/?>`)
	replacement := `<meta property="` + property + `" content="` + value + `" />`
	// Literal, not ReplaceAllString: $ in the replacement is a capture-group
	// reference and the value is app-supplied, so "Cost: $100" rendered as "Cost:
	// ".
	return pattern.ReplaceAllLiteralString(html, replacement)
}

// Replace meta tag with name attribute
func regexp_replace_meta_name(html, name, value string) string {
	value = escape_attribute(value)

	pattern := regexp.MustCompile(`<meta\s+name="` + regexp.QuoteMeta(name) + `"\s+content="[^"]*"\s*/?>`)
	replacement := `<meta name="` + name + `" content="` + value + `" />`
	return pattern.ReplaceAllLiteralString(html, replacement)
}

// Replace HTML tag content
func regexp_replace_tag(html, tag, value string) string {
	value = escape_attribute(value)

	pattern := regexp.MustCompile(`<` + regexp.QuoteMeta(tag) + `>[^<]*</` + regexp.QuoteMeta(tag) + `>`)
	replacement := `<` + tag + `>` + value + `</` + tag + `>`
	return pattern.ReplaceAllLiteralString(html, replacement)
}

// Handle login begin: check user's required auth methods (POST with JSON)
// Returns the methods required for this user, without sending any codes.
func web_login_begin(c *gin.Context) {
	var input struct {
		Email string `json:"email"`
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.Email == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	if !email_valid(input.Email) {
		respond_error(c, http.StatusBadRequest, "invalid_email", "errors.invalid_email", nil)
		return
	}

	// Check if user exists
	user := user_by_username(input.Email)

	if user == nil {
		// User doesn't exist - check if signup is enabled
		if !setting_signup_enabled() {
			respond_error(c, http.StatusForbidden, "signup_disabled", "errors.signup_disabled", nil)
			return
		}
		// New user - default to email method
		c.JSON(http.StatusOK, gin.H{
			"methods": []string{"email"},
			"allowed": []string{"email"},
			"new":     true,
		})
		return
	}

	// allowed is the set the login screen offers after email entry; methods is the
	// effective required set the login AND-s, including the system email floor.
	// Force non-nil so it marshals to [] not null - the client calls .includes().
	required := auth_remaining_methods(user, "")
	methods := auth_tripped_escalate(user, required)
	if methods == nil {
		methods = []string{}
	}
	allowed := user_login_offered(user)
	// The emailed code a tripped account is asked for is offered with the
	// factors it already had, first, as auth_method_list orders it.
	if len(methods) > len(required) {
		allowed = append([]string{"email"}, allowed...)
	}
	has_passkey := false
	for _, m := range allowed {
		if m == "passkey" {
			has_passkey = true
		}
	}
	oauth_required := false
	for _, m := range methods {
		if m == "oauth" {
			oauth_required = true
		}
	}

	// Offer OAuth at verification when it can verify this account: the provider is
	// usable, and OAuth is required or nothing is. The button carries the entered
	// email so the callback can confirm OAuth resolves to this account.
	offer_oauth := user_method_usable(user, "oauth") && (len(methods) == 0 || oauth_required)

	c.JSON(http.StatusOK, gin.H{
		"methods":     methods,
		"allowed":     allowed,
		"has_passkey": has_passkey,
		"oauth":       offer_oauth,
	})
}

// web_auth_partial returns the pending login partial - its remaining factors and
// id - so the /codes page can resume after a full-page navigation or refresh,
// where the client store holds no MFA state. Reads the login_partial cookie that
// every MFA-continuation flow (email/totp/passkey/oauth) sets; empty when none.
func web_auth_partial(c *gin.Context) {
	id := web_cookie_get(c, "login_partial", "")
	if id == "" {
		c.JSON(http.StatusOK, gin.H{"partial": "", "remaining": []string{}})
		return
	}
	row, _ := db_open("db/sessions.db").row("select remaining from partial where id=? and expires>?", id, now())
	if row == nil {
		c.JSON(http.StatusOK, gin.H{"partial": "", "remaining": []string{}})
		return
	}
	remaining := []string{}
	for _, m := range strings.Split(row_string(row, "remaining"), ",") {
		if m = strings.TrimSpace(m); m != "" {
			remaining = append(remaining, m)
		}
	}
	c.JSON(http.StatusOK, gin.H{"partial": id, "remaining": remaining})
}

// identity_email_allowed reports whether a token minted for app may read the
// account email from /_/identity. Starlark gates the address behind
// accounts/read; the route mirrors that by answering only the login app, the
// one frontend that shows it, so an installed app's iframe token gets the
// identity and status but not the address.
func identity_email_allowed(app string) bool {
	return app_is_login(app_by_id(app))
}

func web_identity_get(c *gin.Context) {
	user_by_id_allow_no_identity := func(id string) *User {
		db := db_open("db/users.db")
		var user User
		if !db.scan(&user, "select uid, username, role, methods, disabled, "+user_status_reported+" as status, suspended from users where uid=?", id) {
			return nil
		}
		user.Preferences = user_preferences_load(&user)
		user.Identity = user.identity()
		return &user
	}

	u := web_auth(c)
	email := true

	// If no cookie auth, try Bearer token authentication
	if u == nil {
		auth_header := c.GetHeader("Authorization")
		if strings.HasPrefix(auth_header, "Bearer ") {
			bearer := strings.TrimPrefix(auth_header, "Bearer ")
			if strings.HasPrefix(bearer, "mochi-") {
				// API token authentication, for an unbound token only - this
				// answers with the owner's email address. See token_unbound.
				api_token := token_validate(bearer)
				if token_unbound(api_token) {
					u = user_by_id_allow_no_identity(api_token.User)
				}
			} else {
				// JWT authentication. The token names the app it was minted
				// for; only the login app's token reads the account email.
				if uid, app, err := jwt_verify(bearer); err == nil && uid != "" {
					if user := user_by_id_allow_no_identity(uid); user != nil {
						u = user
						email = identity_email_allowed(app)
					}
				}
			}
		}
	}

	if u == nil {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}

	response := gin.H{
		"user": gin.H{
			"name":   "", // Will be populated below if identity exists
			"status": u.Status,
		},
	}
	if email {
		response["user"].(gin.H)["email"] = u.Username
	}

	// A closing account carries the purge timestamp so the reactivation
	// interstitial can show the deletion date.
	if u.Status == "closing" {
		response["user"].(gin.H)["purge"] = user_purge(u.UID)
	}

	if u.Identity != nil {
		response["user"].(gin.H)["name"] = u.Identity.Name
		response["identity"] = gin.H{
			"id":          u.Identity.ID,
			"name":        u.Identity.Name,
			"privacy":     u.Identity.Privacy,
			"fingerprint": u.Identity.Fingerprint,
		}
	}

	c.JSON(http.StatusOK, response)
}

// Handle login: request code via email (POST with JSON)
func web_login_code(c *gin.Context) {
	var input struct {
		Email string `json:"email"`
	}
	if err := c.ShouldBindJSON(&input); err != nil || input.Email == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	reason := code_send(input.Email, c)
	if reason != "" {
		switch reason {
		case "signup_disabled":
			respond_error(c, http.StatusForbidden, "signup_disabled", "errors.signup_disabled", nil)
		case "email_disabled":
			// The operator's switch, said as such: the address is not at
			// fault and a retry will not send one.
			respond_error(c, http.StatusForbidden, "email_disabled", "errors.email_disabled", nil)
		case "too_many_codes":
			respond_error(c, http.StatusTooManyRequests, "too_many_login_attempts_please_try_again_later", "errors.too_many_logins", nil)
		default:
			respond_error(c, http.StatusBadRequest, "unable_to_send_login_email", "errors.unable_to_send_login_email", nil)
		}
		return
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Create an identity for a new user
func web_login_identity(c *gin.Context) {
	u := web_auth(c)

	// If no cookie auth, try Bearer token authentication
	if u == nil {
		auth_header := c.GetHeader("Authorization")
		if strings.HasPrefix(auth_header, "Bearer ") {
			token := strings.TrimPrefix(auth_header, "Bearer ")
			if uid, _, err := jwt_verify(token); err == nil && uid != "" {
				if user := user_by_uid(uid); user != nil {
					u = user
					debug("Identity creation: JWT token accepted for user %q", u.UID)
				}
			}
		}
	}

	if u == nil {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}

	var input struct {
		Name     string `json:"name"`
		Privacy  string `json:"privacy"`
		Language string `json:"language"`
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	// One person entity per account. User.identity() picks `order by id limit 1`,
	// so a second one whose random id sorts lower silently becomes the account's
	// identity: the name and fingerprint change under everyone who already
	// references the first, and the admin signup mail is sent again.
	if u.identity() != nil {
		respond_error(c, http.StatusConflict, "identity_exists", "errors.identity_exists", nil)
		return
	}

	_, err := entity_create(u, "person", input.Name, input.Privacy, "")
	if err != nil {
		info("Identity creation error for user %q: %v", u.UID, err)
		respond_error(c, http.StatusBadRequest, "unable_to_create_identity", "errors.unable_to_create_identity", nil)
		return
	}

	// Persist the language chosen before signup. Source order: an explicit
	// `language` field, else the `mochi_language` cookie. Only when the user has
	// no explicit preference yet, and never the "auto" sentinel.
	lang := strings.ToLower(strings.TrimSpace(input.Language))
	if lang == "" {
		if cookie, cerr := c.Cookie("mochi_language"); cerr == nil {
			lang = strings.ToLower(cookie)
		}
	}
	if lang != "" && lang != "auto" && valid(lang, "locale") {
		if pref := strings.ToLower(user_preference_get(u, "language", "")); pref == "" || pref == "auto" {
			user_preference_set(u, "language", lang)
		}
	}

	// Deduped per (admin_address, new_user_uid) so a repeated signup event doesn't
	// mail twice. [email] signup = false silences these without disabling the
	// admin address for error mail - set it on development instances.
	admin := ini_string("email", "admin", "")
	if admin != "" && ini_bool("email", "signup", true) {
		event_id := "new-user:" + u.UID
		admin_user := user_by_username(admin)
		if admin_user != nil {
			email_send_dedup(admin_user, event_id, admin, "Mochi new user", "User: "+u.Username+"\nName: "+input.Name)
		} else {
			email_send(admin, "Mochi new user", "User: "+u.Username+"\nName: "+input.Name)
		}
	}

	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Abandon a half-finished signup: delete the user (only when no identity exists
// yet) and clear the session.
func web_abandon(c *gin.Context) {
	u := web_auth(c)
	if u == nil {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}

	if u.identity() != nil {
		respond_error(c, http.StatusForbidden, "account_already_set_up", "errors.account_already_set_up", nil)
		return
	}

	// Delete the account before clearing the session cookie: the reverse leaves
	// the browser with no session but a live account whenever the delete fails.
	target, err := user_delete(u.UID)
	if err != nil {
		respond_error(c, http.StatusInternalServerError, "server_error", "errors.server_error", nil)
		return
	}
	audit_user_deleted(target, target)

	// user_delete already removed this user's session rows; clear the browser
	// cookie so the now-orphaned session id doesn't linger.
	web_cookie_unset(c, "session")

	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Log the user out
func web_logout(c *gin.Context) {
	session := web_cookie_get(c, "session", "")
	if session != "" {
		// Get user before deleting session for audit log
		user := web_auth(c)
		login_delete(session)
		// The browser push subscriptions this sign-in registered go with it.
		account_login_end(user, session_hash(session))
		if user != nil {
			audit_logout(user.Username, rate_limit_client_ip(c))
		}
	}
	web_cookie_unset(c, "session")
	// Clear stale theme cookie (no longer used, but may exist from older versions)
	secure := web_https && !web_is_localhost(c)
	c.SetCookie("mochi-theme", "", -1, "/", "", secure, false)
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// Handle app paths
// web_login_detour is the /login page an account that may load nothing else is
// sent to instead of any page, or "": a closing account to its reactivation
// page, one mid-restore to the waiting page, and one with no identity yet to
// the page that names it. Every app action refuses the first two, the shell's
// own script and the menu's bundle included, so a shell page served to them
// would be blank. The shell is never served to the last, and a page served
// without it would run top-level, beside the session cookie.
func web_login_detour(u *User) string {
	if page := web_login_page(u); page != "" {
		return app_login_route(page)
	}
	return ""
}

// web_login_page is the login app's page web_login_detour sends an account
// to, or "".
func web_login_page(u *User) string {
	switch {
	case u == nil:
		return ""
	case u.Status == "closing":
		return "closing"
	case user_pending(u):
		return "restore"
	case u.Identity == nil:
		return "identity"
	}
	return ""
}

// web_login_refusals answers each of web_login_page's pages on a host where the
// login app does not serve it, as web_action answers a client that is not a
// browser: a redirect there would meet the same detour again.
var web_login_refusals = map[string]struct {
	status int
	code   string
	key    string
}{
	"closing":  {http.StatusForbidden, "account_closing", "errors.account_closing"},
	"restore":  {http.StatusServiceUnavailable, "restore_in_progress", "errors.restore_in_progress"},
	"identity": {http.StatusForbidden, "identity_required", "errors.identity_required"},
}

// web_route_match is the domain route domains_middleware matched the request
// to, or nil where none serves it.
func web_route_match(c *gin.Context) *route_match {
	value, _ := c.Get("domain_route")
	if r, ok := value.(*route); ok && r != nil {
		return &route_match{route: r, remaining: c.GetString("domain_remaining")}
	}
	return nil
}

// web_login_serves reports whether the login app answers a path on a host,
// given the route the host's routing matches it to: the login app's own path
// where no route covers it, and any path of a route to the login app. A route
// covering /login with another target serves that target's page there, as
// much an app page as any other of the target's; exempted as the login app's,
// it ran top-level beside the session cookie.
func web_login_serves(user *User, address *url.URL, match *route_match) bool {
	if match == nil || match.route.Method == "" {
		return app_login_owns(web_segments(address))
	}
	return match.route.Method == "app" && app_is_login(app_by_any(user, match.route.Target))
}

// web_navigation reports whether a request asks for a page to show, as a
// browser's navigation does: a GET for HTML, outside core's own routes and the
// login app, on a host whose route serves a page of ours.
func web_navigation(c *gin.Context) bool {
	accept := c.GetHeader("Accept")
	if c.Request.Method != http.MethodGet || !strings.Contains(accept, "text/html") || strings.Contains(accept, "application/json") {
		return false
	}
	if web_core_path(c.Request.URL) || web_login_serves(web_auth(c), c.Request.URL, web_route_match(c)) {
		return false
	}
	method, _ := c.Get("domain_method")
	return method != "redirect"
}

// web_action_answer is web_action where a route has nowhere else to go: a path
// none of the app's actions matches is answered as a miss, in JSON and naming
// the path, rather than left for the router's bare 404 or taken for the app's
// page, so a client asking for data at a wrong address can say which.
func web_action_answer(c *gin.Context, a *App, name string, e *Entity, routing string) {
	if !web_action(c, a, name, e, routing) && !c.Writer.Written() {
		respond_error(c, http.StatusNotFound, "action_not_found", "errors.action_not_found", map[string]any{"path": c.Request.URL.Path})
	}
}

// web_segments splits a request's path as the client escaped it, so a "/" it
// percent-encoded inside one segment stays in that segment: routing on the
// decoded path made x%2Fdelete as a forum post's id the path to its delete
// action, so no id holding a "/" could be routed. Each segment is unescaped
// and given back only the escapes the action router keeps (action_escape).
//
// The path is the client's own escaping, RawPath, wherever it still decodes to
// Path. EscapedPath answers RawPath only when every character in it is one Go
// would leave unescaped itself, and otherwise escapes Path afresh, so a "|" or
// "^" anywhere in the path turned each "%2F" back into a separator.
func web_segments(address *url.URL) []string {
	raw := strings.Trim(url_escaped(address), "/")
	if raw == "" {
		return nil
	}
	segments := strings.Split(raw, "/")
	for i, segment := range segments {
		if value, err := url.PathUnescape(segment); err == nil {
			segment = value
		}
		segments[i] = action_escape(segment)
	}
	return segments
}

// web_core_path reports whether a request's path is core's own, under "/_/",
// judged on its first routed segment as everything else that routes is: a
// "/_%2Fx" decodes to "/_/x" but is one segment, "_%2Fx", which core does not
// own and routing hands to an app.
func web_core_path(address *url.URL) bool {
	segments := web_segments(address)
	return len(segments) > 0 && segments[0] == "_"
}

// web_route_action is the action a request on a domain route names: its
// segments after those of the route's own path, which domain_match served the
// request only for beginning them (route_segments_begin).
func web_route_action(c *gin.Context, segments []string) string {
	value, _ := c.Get("domain_route")
	r, _ := value.(*route)
	return route_action(r, segments)
}

// route_action is web_route_action for the route r, nil where none serves
// the request.
func route_action(r *route, segments []string) string {
	if r != nil {
		if path := strings.Trim(r.Path, "/"); path != "" {
			depth := len(strings.Split(path, "/"))
			if depth > len(segments) {
				return ""
			}
			return strings.Join(segments[depth:], "/")
		}
	}
	return strings.Join(segments, "/")
}

// web_base is the path an app answers at on the host a request came by, as
// a.base and an OpenGraph function's base give it: the path a link to one of
// the app's pages there is built on, from the host's root, escaped as it goes
// in an address and with no trailing slash. The path of the domain route that
// served the request, to the app or to one of its entities, none for a route
// over the whole host: beneath either, "/<fingerprint>/..." reaches the app's
// pages for the entity (web_action_find); else the app's path as the request
// named it, or as web_path published it for an entity's own path; else, for
// the root app's pages, the app's first path as user has it.
func web_base(c *gin.Context, a *App, user *User) string {
	if match := web_route_match(c); match != nil && (match.route.Method == "app" || match.route.Method == "entity") {
		return (&url.URL{Path: strings.TrimRight(match.route.Path, "/")}).EscapedPath()
	}
	if path := c.GetString("mochi_app_path"); path != "" {
		return "/" + path
	}
	return "/" + a.url_path(user)
}

func web_path(c *gin.Context) {
	//debug("Web path %q", c.Request.URL.Path)

	// Protocol engines first: the fixed paths other protocols' clients and
	// servers expect (DAV discovery under /.well-known/ today) are answered
	// before any app, entity or domain route is consulted. Here rather than as
	// registered routes because the router knows only the standard methods,
	// and PROPFIND is not one.
	if engine_route(c) {
		return
	}

	// Core owns every path under "/_/": one the router has no route for, or
	// asks for by a method it does not take, is not found, rather than handed
	// to the domain route or the root app, which would serve it as a page
	// outside the shell.
	if web_core_path(c.Request.URL) {
		respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
		return
	}

	// An account that may load only /login is redirected before any page
	// renders: the shell's gated fetches would bounce it in a loop or leave it
	// blank, and an app's page served without the shell runs unsandboxed. On a
	// host whose route serves another page at /login it is told why instead.
	if web_navigation(c) {
		if route := web_login_detour(web_auth(c)); route != "" {
			address := &url.URL{Path: route}
			if web_login_serves(web_auth(c), address, domain_serving(c.Request.Host, address)) {
				c.Redirect(http.StatusFound, route)
			} else {
				refusal := web_login_refusals[web_login_page(web_auth(c))]
				respond_error(c, refusal.status, refusal.code, refusal.key, nil)
			}
			return
		}
	}

	// Shell intercept: serve shell page for top-level document navigations
	if web_should_serve_shell(c) {
		web_serve_shell(c)
		return
	}

	// Get user for path-based routing preferences
	user := web_auth(c)

	// During bootstrap, show setup page until Login, Menu and Home are loaded
	if !apps_bootstrap_ready.Load() {
		c.Header("Refresh", "2")
		c.Data(http.StatusOK, "text/html", []byte(`<!DOCTYPE html>
<html>
<head><title>Setting up</title></head>
<body style="font-family: system-ui, sans-serif; display: flex; justify-content: center; align-items: center; height: 100vh; margin: 0; background: #f5f5f5;">
<div style="text-align: center;">
<h1 style="font-weight: normal; color: #333;">Setting up</h1>
<p style="color: #666;">Installing system apps, please wait...</p>
</div>
</body>
</html>`))
		return
	}

	// The path's segments as the client escaped them (web_segments), which
	// actions are routed on.
	segments := web_segments(c.Request.URL)

	// Check for domain-based routing first
	if method, exists := c.Get("domain_method"); exists && method.(string) != "" {
		target := c.GetString("domain_target")
		remaining := c.GetString("domain_remaining")
		action := web_route_action(c, segments)

		switch method.(string) {
		case "app":
			a := app_by_any(user, target)
			if a == nil {
				respond_error(c, http.StatusNotFound, "app_not_found", "errors.app_not_found", nil)
				return
			}
			// Redirect to add trailing slash for correct relative path resolution
			if remaining == "" && !strings.HasSuffix(c.Request.URL.Path, "/") {
				c.Redirect(http.StatusMovedPermanently, web_with_query(c, c.Request.URL.Path+"/"))
				return
			}
			web_action_answer(c, a, action, nil, routing_hosted)
			return

		case "redirect":
			// The remainder as the client escaped it, and the query with it.
			c.Redirect(http.StatusFound, web_with_query(c, target+remaining))
			return

		case "entity":
			e := entity_by_any(target)
			if e == nil {
				respond_error(c, http.StatusNotFound, "entity_not_found", "errors.entity_not_found", nil)
				return
			}
			// Use entity owner's preferences for class routing. An owner
			// user_owning_entity does not answer for, a suspended one, has no
			// entity here to serve.
			owner := user_owning_entity(e.ID)
			if owner == nil {
				respond_error(c, http.StatusNotFound, "entity_not_found", "errors.entity_not_found", nil)
				return
			}
			a := class_app_for(owner, e.Class)
			if a == nil {
				respond_error(c, http.StatusNotFound, "no_app_for_entity", "errors.no_app_for_entity", nil)
				return
			}
			// Redirect to add trailing slash for correct relative path resolution
			if remaining == "" && !strings.HasSuffix(c.Request.URL.Path, "/") {
				c.Redirect(http.StatusMovedPermanently, web_with_query(c, c.Request.URL.Path+"/"))
				return
			}
			// Same reason as the direct-entity branch below: the app is known
			// here but absent from the URL, so publish it for the SPA.
			c.Set("mochi_app_path", a.url_path(owner))
			web_action_answer(c, a, action, e, routing_domain)
			return

		default:
			respond_error(c, http.StatusInternalServerError, "unknown_route_method", "errors.unknown_route_method", nil)
			return
		}
	}

	raw := strings.Join(segments, "/")

	// Check for app that handles root path
	if raw == "" {
		if user == nil && !web_is_iframe_request(c) {
			// Serve login app for unauthenticated top-level navigations
			if login_app := app_login(); login_app != nil {
				web_action(c, login_app, "", nil, routing_class)
				return
			}
		}
		if a := app_by_root(user); a != nil {
			web_action(c, a, "", nil, routing_class)
			return
		}
		respond_error(c, http.StatusNotFound, "no_root_app_configured", "errors.no_root_app", nil)
		return
	}

	first := segments[0]

	// Check for app matching first segment (user preferences, then system
	// defaults, then fallback).
	a := web_path_app(user, first)
	if a != nil {
		// 301 redirect the login path -> / for unauthenticated users (bookmarks, password managers)
		if first == app_login_path() && len(segments) == 1 && user == nil &&
			strings.Contains(c.GetHeader("Accept"), "text/html") {
			target := "/"
			if c.Request.URL.RawQuery != "" {
				target += "?" + c.Request.URL.RawQuery
			}
			c.Redirect(http.StatusMovedPermanently, target)
			return
		}

		// Set app path segment so HTML serving can inject meta tags
		c.Set("mochi_app_path", first)

		// Redirect /app to /app/ for correct relative path resolution
		if len(segments) == 1 && !strings.HasSuffix(c.Request.URL.Path, "/") {
			c.Redirect(http.StatusMovedPermanently, web_with_query(c, "/"+first+"/"))
			return
		}

		second := ""
		if len(segments) > 1 {
			second = segments[1]
		}

		// Route on /<app>/<entity>[/<action...>]. An entity whose owner is
		// suspended is not found, not taken for a remote one by the class route.
		e := entity_by_any(second)
		if e != nil && !user_active(e.User) {
			respond_error(c, http.StatusNotFound, "entity_not_found", "errors.entity_not_found", nil)
			return
		}
		if e != nil {
			// Construct action with entity fingerprint prefix, same as direct entity routing
			action := e.Fingerprint
			if len(segments) > 2 {
				action = e.Fingerprint + "/" + strings.Join(segments[2:], "/")
			}
			if web_action(c, a, action, e, routing_path) {
				return
			}
		} else if is_entity_segment(second) {
			// Remote entity not known locally — pass identifier for meta tag injection
			c.Set("mochi_entity_segment", second)
		}

		// Route on /<app>/<action...>
		class_action := strings.Join(segments[1:], "/")

		web_action_answer(c, a, class_action, nil, routing_class)
		return
	}

	// Check for entity matching first segment
	e := entity_by_any(first)
	if e != nil {
		// Use entity owner's preferences for class routing, where there is an
		// owner to serve it: a suspended one's entities are not found.
		owner := user_owning_entity(e.ID)
		if owner == nil {
			respond_error(c, http.StatusNotFound, "entity_not_found", "errors.entity_not_found", nil)
			return
		}
		a := class_app_for(owner, e.Class)
		if a == nil {
			respond_error(c, http.StatusNotFound, "no_app_for_entity_class", "errors.no_app_for_class", nil)
			return
		}

		// The app is resolved from the entity's class and is absent from the URL, so
		// publish it: without the mochi:app meta tag getAppPath() returns "" and the
		// app cannot build a class-level URL.
		c.Set("mochi_app_path", a.url_path(owner))

		action := e.Fingerprint
		if len(segments) > 1 {
			action = e.Fingerprint + "/" + strings.Join(segments[1:], "/")
		}

		web_action_answer(c, a, action, e, routing_direct)
		return
	}

	// Unknown path - route to root app if available
	if a := app_by_root(user); a != nil {
		web_action_answer(c, a, raw, nil, routing_class)
		return
	}
	respond_error(c, http.StatusNotFound, "not_found", "errors.not_found", nil)
}

// Return Net connection info for this server
func web_p2p_info(c *gin.Context) {
	// net_addresses is the one rendering of this list: it drops container and
	// undialable addresses, stamps the peer id once, and deduplicates.
	addresses := net_addresses()
	if addresses == nil {
		addresses = []string{}
	}
	c.JSON(http.StatusOK, gin.H{
		"peer":      net_id,
		"addresses": addresses,
	})
}

func web_ping(c *gin.Context) {
	c.String(http.StatusOK, "pong")
}

// web_site_host is the name this server advertises for itself: the hosted
// domain the request matched, else the host the request came by where that is
// a domain the server serves (web_served_host). Empty for any other host, so
// callers leave absolute URLs out rather than echo whatever Host header the
// client chose to send.
func web_site_host(c *gin.Context) string {
	if value, ok := c.Get("domain_route"); ok {
		if r, ok := value.(*route); ok && r != nil && r.Domain != "" && !strings.HasPrefix(r.Domain, "*.") {
			return r.Domain
		}
	}
	return web_served_host(c)
}

// web_served_host is the host a request came by, without a port and as
// domain_normalise writes it, where it is a domain the server serves
// (domain_served); empty for any other host, and for no request.
func web_served_host(c *gin.Context) string {
	if c == nil || c.Request == nil {
		return ""
	}
	host := c.Request.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = domain_normalise(host)
	if host == "" || !domain_served(host) {
		return ""
	}
	return host
}

func web_robots(c *gin.Context) {
	body := "User-agent: *\nAllow: /\n"
	if host := web_site_host(c); host != "" {
		body += "\nSitemap: https://" + host + "/sitemap.xml\n"
	}
	c.String(http.StatusOK, body)
}

func web_sitemap(c *gin.Context) {
	urls := ""
	if host := web_site_host(c); host != "" {
		urls = "  <url>\n    <loc>https://" + html.EscapeString(host) + "/</loc>\n  </url>\n"
	}
	c.Data(http.StatusOK, "application/xml; charset=utf-8", []byte(`<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
`+urls+`</urlset>
`))
}

// Start the web server
// web_types registers the types core serves that Go's built-in table lacks, so
// they do not depend on whether the host has a mime.types file: without one a
// model is sent as application/octet-stream, which is never compressed.
func web_types() {
	mime.AddExtensionType(".glb", "model/gltf-binary")
}

func web_start() {
	web_types()
	listen := ini_string("web", "listen", "")
	ports := ini_ints_commas("web", "ports")
	if len(ports) == 0 {
		// Fallback to legacy single port config
		port := ini_int("web", "port", 80)
		if port == 0 {
			return
		}
		ports = []int{port}
	}

	if !ini_bool("web", "debug", false) {
		gin.SetMode(gin.ReleaseMode)
	}
	engines_start()
	gin.DefaultWriter = log.Writer()
	r := gin.New()
	// A handler that parses a multipart body through gin keeps no more of it in
	// memory than web_action does.
	r.MaxMultipartMemory = web_multipart_memory
	// Mochi terminates TLS itself and trusts no proxy. Gin's default trusts every
	// source, letting any caller set their apparent address through
	// X-Forwarded-For. If proxy support is added, this becomes a configured list
	// rather than a deletion.
	if err := r.SetTrustedProxies(nil); err != nil {
		// Cannot fail for a nil list, but a silent failure would leave Gin's
		// trust-everything default in place with nobody the wiser.
		warn("Web unable to refuse proxy headers, X-Forwarded-For may be honoured: %v", err)
	}
	// First, before logging or any other handling: hand a root-path libp2p
	// WebSocket upgrade to libp2p's bridge listener. No-op unless the 443
	// fallback is enabled and the request is exactly that.
	r.Use(fallback_middleware)
	r.Use(gin.LoggerWithFormatter(func(param gin.LogFormatterParams) string {
		status := fmt.Sprintf("%d", param.StatusCode)
		if log_color && param.StatusCode >= 400 {
			status = "\033[31m" + status + "\033[0m"
		}
		return fmt.Sprintf("Web %s %s %s %q %v\n",
			status,
			param.ClientIP,
			param.Method,
			web_log_redact(param.Path),
			param.Latency,
		)
	}))
	r.Use(web_recovery())
	r.Use(web_security_headers)
	// After the security headers, so the guard's CSP is set on a response that
	// already carries the standard ones, and before anything that can produce a
	// body on a resource-exempt path.
	r.Use(web_resource_guard)
	r.Use(web_body_limit)
	r.Use(rate_limit_api_middleware)
	r.Use(rate_limit_flight_middleware)
	if web_compress != "none" {
		r.Use(web_compress_middleware)
	}
	r.Use(domains_middleware())
	r.RedirectTrailingSlash = false

	web_system_routes(r)

	// All other paths are handled by web_path()
	r.NoRoute(web_path)

	// HTTPS is served on 443 whenever it is listed, for the registered domains
	// and for any name automatic HTTPS takes up.
	if notice := web_redirect_notice(ports, len(domain_list()) > 0); notice != "" {
		info("%s", notice)
	}

	sockets := web_open(web_endpoints(listen, ports), r)
	for _, socket := range sockets {
		switch socket.endpoint.kind {
		case web_secure:
			web_https = true
			info("Web listening on %s (HTTPS)", socket.endpoint.address)
		case web_redirect:
			info("Web listening on %s (HTTP, ACME challenges and redirect to HTTPS)", socket.endpoint.address)
		default:
			info("Web listening on %s (HTTP)", socket.endpoint.address)
		}
	}
	// Each socket serves in a goroutine of its own, so every one starts; the
	// first to fail stops the server, as the last listener's failure did.
	must(web_serve(sockets))
}

// web_system_routes registers the system endpoints under /_/ and the few root
// files. Every POST among them that a browser's sign-in cookies authorise, or
// that issues them, carries web_samesite_middleware, so a page on another
// site, a sibling host under the same domain included, cannot drive it
// through a visitor's browser.
func web_system_routes(r *gin.Engine) {
	// Auth endpoints (grouped under /_/auth/)
	r.POST("/_/auth/begin", rate_limit_login_charge, web_samesite_middleware, web_login_begin)
	r.POST("/_/auth/code", rate_limit_login_charge, web_samesite_middleware, web_login_code)
	r.POST("/_/auth/verify", rate_limit_login_middleware, web_samesite_middleware, web_login_verify)
	r.POST("/_/auth/totp", rate_limit_login_middleware, web_samesite_middleware, web_auth_totp)
	r.POST("/_/auth/methods", rate_limit_login_middleware, web_samesite_middleware, web_auth_mfa)
	r.POST("/_/auth/passkey/begin", rate_limit_login_charge, web_samesite_middleware, web_passkey_login_begin)
	r.POST("/_/auth/passkey/finish", rate_limit_login_middleware, web_samesite_middleware, web_passkey_login_finish)
	r.POST("/_/auth/recovery", rate_limit_login_middleware, web_samesite_middleware, web_recovery_login)
	r.POST("/_/auth/restore", rate_limit_login_middleware, web_samesite_middleware, web_auth_restore)
	r.GET("/_/auth/restore/progress", web_auth_restore_progress)
	r.POST("/_/auth/oauth/:provider/begin", rate_limit_login_charge, web_samesite_middleware, web_oauth_begin)
	r.GET("/_/auth/oauth/:provider/start", rate_limit_login_middleware, web_oauth_start)
	r.GET("/_/auth/oauth/:provider/callback", rate_limit_login_middleware, web_oauth_callback)
	r.POST("/_/auth/oauth/exchange", rate_limit_login_middleware, web_samesite_middleware, web_oauth_exchange)
	// A form the browser posts from the page a mobile sign-in shows; its
	// one-time value is the gate.
	r.POST("/_/auth/oauth/confirm", rate_limit_login_middleware, web_oauth_confirm)
	r.GET("/_/auth/methods", web_auth_methods)
	r.GET("/_/auth/partial", web_auth_partial)
	r.POST("/_/auth/close/cancel", web_samesite_middleware, web_auth_close_cancel)

	// Other system endpoints
	r.GET("/_/identity", web_identity_get)
	r.POST("/_/identity", web_samesite_middleware, web_login_identity)
	r.POST("/_/logout", web_samesite_middleware, web_logout)
	r.POST("/_/abandon", web_samesite_middleware, web_abandon)
	r.GET("/_/ping", web_ping)
	r.GET("/_/health", web_health)
	r.GET("/_/p2p/info", web_p2p_info)
	r.GET("/sw.js", webpush_service_worker)
	r.GET("/robots.txt", web_robots)
	r.GET("/sitemap.xml", web_sitemap)
	r.GET("/_/websocket", websocket_connection)
	r.POST("/_/token", web_samesite_middleware, web_shell_token)
	r.POST("/_/shell", web_samesite_middleware, web_shell_init)
	r.GET("/_/languages", web_languages)
}

// web_samesite_middleware refuses the cross-site credential-issuing POST.
//
// Every login endpoint binds with c.ShouldBindJSON, and gin's JSON binding does
// not look at Content-Type: it decodes whatever the body holds. A cross-origin
// page can therefore submit
//
//	<form method=POST enctype="text/plain" action="https://server/_/auth/verify">
//
// whose serialised body is valid JSON, which triggers no CORS preflight, and
// whose response Set-Cookie is stored - SameSite governs whether a cookie is
// sent, not whether one may be set. The victim's browser is then signed in as
// whoever supplied the code: login CSRF.
//
// Two checks, because neither covers every client alone:
//
//   - Sec-Fetch-Site, sent by every current browser, names the relationship
//     directly. Only "same-origin" and "none" (a navigation the user began)
//     pass: "same-site" is refused too, since a sibling host under the same
//     registrable domain, such as a world server at world.example.org, is
//     another party.
//   - For a client that sends no fetch metadata, the Content-Type must not be
//     one of the CORS-simple types a form can produce. Requiring anything else
//     forces a preflight, which this server does not answer. multipart is
//     allowed through: it cannot express a JSON body, and the one route that
//     reads it (restore) authenticates on an emailed code, not on a cookie.
//
// Non-browser callers (curl, the Android client, server-to-server) send neither
// header and use application/json, so they pass on the second check.
func web_samesite_middleware(c *gin.Context) {
	switch c.GetHeader("Sec-Fetch-Site") {
	case "same-origin", "none":
	case "":
		content := strings.ToLower(strings.TrimSpace(strings.Split(c.GetHeader("Content-Type"), ";")[0]))
		if content == "text/plain" || content == "application/x-www-form-urlencoded" {
			respond_error(c, http.StatusForbidden, "invalid_request", "errors.invalid_request", nil)
			c.Abort()
			return
		}
	default:
		respond_error(c, http.StatusForbidden, "invalid_request", "errors.invalid_request", nil)
		c.Abort()
		return
	}
	c.Next()
}

// web_session returns the session this request belongs to, as sessions.code
// stores it: the browser cookie's, or - for an app-token caller, which has no
// cookie - the session that signed the bearer token. Empty for an anonymous
// request.
func web_session(c *gin.Context) string {
	if session := web_cookie_get(c, "session", ""); session != "" {
		return session_hash(session)
	}
	header := c.GetHeader("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return ""
	}
	token := strings.TrimPrefix(header, "Bearer ")
	// Verified first: the kid is an unauthenticated header until the signature
	// proves the token was issued under that session's secret.
	if _, _, err := jwt_verify(token); err != nil {
		return ""
	}
	return jwt_session(token)
}

// web_session_held is web_session for the account a request runs as. A URL
// token binds its user before the cookie is read, and web_action sets aside a
// header token naming another user, so either may be someone else's session;
// marking it current or binding a step-up to it would credit this caller with
// a session that is not theirs.
func web_session_held(c *gin.Context, user *User) string {
	if user == nil {
		return ""
	}
	if session := web_cookie_get(c, "session", ""); session != "" && session_user(session) == user.UID {
		return session_hash(session)
	}
	header := c.GetHeader("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return ""
	}
	token := strings.TrimPrefix(header, "Bearer ")
	// An asset token is not credited with its session either: it reads a
	// link's worth of bytes, and a step-up bound to the session is not that.
	if claims, err := jwt_verify_claims(token); err != nil || claims.User != user.UID || claims.Purpose != "" {
		return ""
	}
	return jwt_session(token)
}

// session_user answers the account the live session a cookie names belongs
// to, or empty.
func session_user(cookie string) string {
	var s Session
	if cookie == "" || !db_open("db/sessions.db").scan(&s, "select * from sessions where code=? and expires>=?", session_hash(cookie), now()) {
		return ""
	}
	return s.User
}
