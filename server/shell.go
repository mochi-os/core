// Mochi server: Shell page for app isolation
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

// shell_nonce returns a fresh 128-bit random value, base64-url-encoded,
// suitable for use as a Content-Security-Policy script nonce.
func shell_nonce() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// Should never happen; fall back to time-derived value rather
		// than serving without a nonce (which would block all scripts).
		return base64.RawURLEncoding.EncodeToString([]byte(time.Now().Format("20060102150405.000000000")))
	}
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// Shell template files (shell.html, shell.js, iframe-shim.js) live in the menu
// app's build output, so frontend rebuilds are picked up without a restart.
// shell_file_load caches by mtime.

type shell_file_entry struct {
	mtime   time.Time
	content string
}

var (
	shell_files_mu    sync.RWMutex
	shell_files_cache = map[string]shell_file_entry{}
)

func shell_file_load(path string) (string, error) {
	information, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	mtime := information.ModTime()

	shell_files_mu.RLock()
	cached, ok := shell_files_cache[path]
	shell_files_mu.RUnlock()
	if ok && cached.mtime.Equal(mtime) {
		return cached.content, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	content := string(data)

	shell_files_mu.Lock()
	shell_files_cache[path] = shell_file_entry{mtime: mtime, content: content}
	shell_files_mu.Unlock()
	return content, nil
}

// shell_wrap_candidate reports whether a request is the kind of top-level
// navigation the shell wraps. Who makes it decides nothing beyond which
// version of a domain route's target app answers.
// web_should_serve_shell adds the authentication requirements on top.
func shell_wrap_candidate(c *gin.Context) bool {
	// Sec-Fetch-Dest classifies the request: "document" for top-level navigations,
	// "iframe" for iframe loads, "empty" for fetch. Some browsers and proxies
	// strip it, so treat missing as a possible navigation and reject explicit
	// non-document.
	dest := c.GetHeader("Sec-Fetch-Dest")
	if dest != "" && dest != "document" {
		return false
	}

	// Only GET is a top-level page navigation
	if c.Request.Method != http.MethodGet {
		return false
	}

	// Must accept HTML
	if !strings.Contains(c.GetHeader("Accept"), "text/html") {
		return false
	}

	// Iframe loads carry _shell=1, but honour it only when Sec-Fetch-Dest is
	// absent. On an explicit "document" the request may be an un-sandboxed popup;
	// serving raw app HTML there runs the app's bundle same-origin and
	// cookie-bearing, where POST /_/token mints a JWT for every installed app.
	if dest == "" && c.Query("_shell") == "1" {
		return false
	}

	// Skip core's own endpoints
	if web_core_path(c.Request.URL) {
		return false
	}
	path := c.Request.URL.Path

	// The login app is always full-page: wrapping loads its interstitials into the
	// sandboxed iframe with cookies stripped, where they loop. Resolved through
	// web_login_serves, not a literal "login": a rename would loop, and an app
	// that squatted the path, or a domain route serving another page there, would
	// get its bundle running top-level and cookie-bearing.
	if web_login_serves(web_auth(c), c.Request.URL, web_route_match(c)) {
		return false
	}

	// Resource routes (attachment downloads, git Smart-HTTP) never take the shell:
	// the sandboxed iframe's opaque origin breaks Chrome's PDF viewer. The path
	// list lives with web_resource_guard, which sandboxes anything on these paths
	// that comes back as an executable document, so exemption and mitigation
	// cannot drift.
	if shell_resource_path(path) {
		return false
	}

	return true
}

// web_should_serve_shell returns true when the request should get the shell page
// instead of the app HTML directly
func web_should_serve_shell(c *gin.Context) bool {
	if !shell_wrap_candidate(c) {
		return false
	}

	// A host whose route redirects serves no page of ours: the redirect is
	// answered where the browser asked, at the top. Wrapped in the shell, the
	// frame followed it to whatever site the route names, and a page there
	// could ask the shell for the user's tokens, id and name.
	if method, _ := c.Get("domain_method"); method == "redirect" {
		return false
	}

	// User must be authenticated, and have an identity
	user := web_auth(c)
	if user == nil || user.Identity == nil {
		return false
	}

	// A page a site action serves is served at the top, as any visitor gets
	// it (shell_route_site).
	accept := c.GetHeader("Accept")
	return !shell_route_site(user, web_route_match(c), c.Request.URL, strings.Contains(accept, "text/html") && !strings.Contains(accept, "application/json"))
}

// shell_route_site reports whether a hosted domain's route, as match gives
// it, serves the page at address with a "site" action: a page its route's
// owner wrote, whose script runs as they wrote it. The shell never wraps one
// (web_should_serve_shell), nor mints a token for its frame (web_shell_token):
// the frame's handshake would hand that script the visitor's token, identity
// and the shell's services in the app's name. The action is found as web_path
// finds it, html saying whether the request prefers a page.
func shell_route_site(user *User, match *route_match, address *url.URL, html bool) bool {
	if match == nil {
		return false
	}
	var a *App
	var e *Entity
	switch match.route.Method {
	case "app":
		a = app_by_any(user, match.route.Target)
	case "entity":
		if e = entity_by_any(match.route.Target); e != nil {
			if owner := user_owning_entity(e.ID); owner != nil {
				a = class_app_for(owner, e.Class)
			}
		}
	}
	if a == nil {
		return false
	}
	av := a.active(user)
	if av == nil {
		return false
	}
	aa := web_action_find(av, route_action(match.route, web_segments(address)), e, html)
	return aa != nil && aa.Site
}

// web_serve_shell renders the shell page with the menu app and a sandboxed iframe
func web_serve_shell(c *gin.Context) {
	user := web_auth(c)
	if user == nil {
		// Shouldn't happen — web_should_serve_shell already checked
		c.Redirect(http.StatusFound, "/")
		return
	}

	// Get menu app to resolve its asset paths.
	// shell.html and shell.js live in the menu's dist; if the menu is
	// missing or unbuilt, the shell can't be assembled.
	menu := shell_menu_app(user)
	if menu == nil {
		info("shell: menu app not installed")
		respond_text(c, http.StatusInternalServerError, "errors.shell_unavailable", nil)
		return
	}
	av := menu.active(user)
	if av == nil {
		info("shell: menu app has no active version")
		respond_text(c, http.StatusInternalServerError, "errors.shell_unavailable", nil)
		return
	}

	shell_html, err := shell_file_load(av.base + "/web/dist/shell.html")
	if err != nil {
		info("shell: failed to load shell.html: %v", err)
		respond_text(c, http.StatusInternalServerError, "errors.shell_unavailable", nil)
		return
	}
	shell_js, err := shell_script(av.base, shell_html)
	if err != nil {
		info("shell: failed to load shell.js: %v", err)
		respond_text(c, http.StatusInternalServerError, "errors.shell_unavailable", nil)
		return
	}

	// Per-request nonce — gates all inline scripts via Content-Security-Policy.
	nonce := shell_nonce()

	// Build the shell page from template.
	// Only static, server-controlled values are injected — no user data.
	html_class, appearance_script := web_user_appearance_attrs(user, nonce)
	// Menu JS is an external <script src="..."> from same origin, so 'self'
	// in script-src admits it without needing the nonce.
	menu_js, menu_css := shell_menu_assets(menu, user)
	page := strings.NewReplacer(
		"{{HTML_CLASS}}", html_class,
		"{{APPEARANCE_SCRIPT}}", appearance_script,
		"{{THEME_STYLE}}", web_user_theme_style(user),
		"{{NONCE}}", nonce,
		"{{SHELL_JS}}", shell_js,
		"{{MENU_JS}}", menu_js,
		"{{MENU_CSS}}", menu_css,
	).Replace(shell_html)

	// Clear the stale mochi-theme cookie. Secure comes from the connection itself:
	// nothing sits in front of this server, so X-Forwarded-Proto would be caller
	// input.
	secure := c.Request.TLS != nil
	c.SetCookie("mochi-theme", "", -1, "/", "", secure, false)

	// Security headers
	c.Header("X-Frame-Options", "DENY")
	c.Header("Cross-Origin-Opener-Policy", "same-origin")
	// Strict CSP: scripts only via nonce or same-origin (covers menu's
	// hashed bundle under /menu/assets/). Styles allow 'unsafe-inline'
	// for the inline <style> block in shell.html and the server-injected
	// style="..." attribute on <html>. Iframes load same-origin app pages.
	c.Header("Content-Security-Policy",
		"default-src 'self'; "+
			"script-src 'self' 'nonce-"+nonce+"'; "+
			"style-src 'self' 'unsafe-inline'; "+
			"img-src 'self' data: blob:; "+
			"font-src 'self' data:; "+
			"connect-src 'self'; "+
			"frame-src 'self'; "+
			"base-uri 'none'; "+
			"form-action 'self'")
	c.Header("Content-Type", "text/html; charset=utf-8")
	c.Header("Cache-Control", "no-store")
	c.String(http.StatusOK, page)
}

func shell_menu_app(user *User) *App {
	return app_for_path(user, "menu")
}

// shell_iframe_shim_load returns the JS shim injected into iframe-served app
// HTML: in-memory fallbacks for cookies and storage, unavailable in a sandboxed
// iframe without allow-same-origin. Empty string means skip injection.
func shell_iframe_shim_load(user *User) string {
	menu := shell_menu_app(user)
	if menu == nil {
		return ""
	}
	av := menu.active(user)
	if av == nil {
		return ""
	}
	content, err := shell_file_load(av.base + "/web/dist/iframe-shim.js")
	if err != nil {
		info("shell: failed to load iframe-shim.js: %v", err)
		return ""
	}
	return content
}

// shell_menu_assets returns the script and stylesheet tags of the menu app's
// built entry.
func shell_menu_assets(a *App, user *User) (string, string) {
	av := a.active(user)
	if av == nil {
		return "", ""
	}
	return shell_menu_entry(av.base)
}

// shell_menu_script and shell_menu_stylesheet find the entry script and
// stylesheet in the menu's built page.
var (
	shell_menu_script     = regexp.MustCompile(`<script\b[^>]*\bsrc="(?:\./|/menu/)?assets/([A-Za-z0-9_.-]+\.js)"`)
	shell_menu_stylesheet = regexp.MustCompile(`<link\b[^>]*\brel="stylesheet"[^>]*\bhref="(?:\./|/menu/)?assets/([A-Za-z0-9_.-]+\.css)"`)
)

// shell_script is the shell.js the page inlines, or "" when the page loads it
// as a file of its own: a menu built that way has no {{SHELL_JS}} placeholder,
// while one built before it still inlines the script.
func shell_script(base string, page string) (string, error) {
	if !strings.Contains(page, "{{SHELL_JS}}") {
		return "", nil
	}
	return shell_file_load(base + "/web/dist/shell.js")
}

// shell_menu_entry is the menu's entry script and stylesheet as tags, read
// from the page its build wrote, which names them: the assets directory may
// hold other chunks whose names look like an entry's.
func shell_menu_entry(base string) (string, string) {
	page, err := shell_file_load(base + "/web/dist/index.html")
	if err != nil {
		return "", ""
	}
	js_tag, css_tag := "", ""
	if m := shell_menu_script.FindStringSubmatch(page); m != nil {
		js_tag = `<script type="module" src="/menu/assets/` + m[1] + `"></script>`
	}
	if m := shell_menu_stylesheet.FindStringSubmatch(page); m != nil {
		css_tag = `<link rel="stylesheet" href="/menu/assets/` + m[1] + `">`
	}
	return js_tag, css_tag
}

// web_shell_token handles POST /_/token — returns a per-app JWT token: for the
// page at a path ({"app": <first segment>}), or for the app a service names
// ({"service": <name>}).
func web_shell_token(c *gin.Context) {
	user := web_auth(c)
	if user == nil {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}
	// A session with no identity yet gets no app's token: one minted now
	// would last its year and start working the moment the identity exists.
	if user.Identity == nil {
		respond_error(c, http.StatusForbidden, "identity_required", "errors.identity_required", nil)
		return
	}

	var input struct {
		App     string `json:"app"`
		Service string `json:"service"`
		// Address is the frame's own address as the browser escapes it: the
		// token is minted for the app whose page it is, and the domain route
		// serving it is answered (shell_domain).
		Address string `json:"address"`
	}
	if err := c.ShouldBindJSON(&input); err != nil {
		respond_error(c, http.StatusBadRequest, "app_required", "errors.app_required", nil)
		return
	}

	// The frame's address, parsed as net/http parses a request's target,
	// keeping its escaping for the segments routing reads: a path beginning
	// // is a path, not a host. One the shell names and that cannot be read
	// is refused rather than passed over, since the segment alone would mint
	// the token for whatever app a route at that segment serves. Its length is
	// the body's limit, as a request line's is (web_server): a page this
	// server serves can always name its own address.
	var address *url.URL
	if input.Address != "" {
		if !strings.HasPrefix(input.Address, "/") {
			respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
			return
		}
		parsed, err := url.ParseRequestURI(input.Address)
		if err != nil {
			respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
			return
		}
		address = parsed
	}

	var a *App
	if input.Service != "" {
		// A client that wants one app's token rather than a page's - a push
		// channel, which core tags its frames for by the notifications
		// service - names the app by its service. No page is served, so no
		// path and no domain route has a say.
		a = app_for_service(user, input.Service)
	} else {
		// Resolve the app path to an app, or, for a direct entity URL
		// (/<fingerprint>), the entity to the app for its class: the shell
		// names the URL's first segment, and that page is served by the
		// class's app. On a hosted domain whose route covers that path, the
		// page is the route target's whatever the segment names, so the token
		// is minted for it: minted for the app the segment named, the root
		// app's at /, it was one app's token in another app's page. The route
		// is matched on the frame's whole address where the shell names it,
		// since a route may cover a longer path than the first segment; a
		// client naming none is answered on the segment.
		route := address
		if route == nil {
			route = &url.URL{Path: "/" + input.App}
		}
		// A page a site action serves is its route owner's, not an app's: its
		// frame is given nothing (shell_route_site).
		if shell_route_site(user, domain_serving(c.Request.Host, route), route, true) {
			respond_error(c, http.StatusNotFound, "app_not_found", "errors.app_not_found", nil)
			return
		}
		var routed bool
		a, routed = shell_route_app(user, c.Request.Host, route)
		if !routed {
			a = app_for_path(user, input.App)
			if a == nil {
				if e := entity_by_any(input.App); e != nil {
					a = class_app_for(user_owning_entity(e.ID), e.Class)
				}
			}
		}
	}
	if a == nil {
		respond_error(c, http.StatusNotFound, "app_not_found", "errors.app_not_found", nil)
		return
	}

	session := session_hash(web_cookie_get(c, "session", ""))
	token := auth_create_app_token(user.UID, session, a.id)
	if token == "" {
		respond_error(c, http.StatusInternalServerError, "failed_to_create_token", "errors.failed_to_create_token", nil)
		return
	}

	// The asset token rides along rather than costing a second round trip: the
	// page needs it for the first image it renders, and the shell refreshes both
	// on one timer. So does who is signed in: the shell hands the frame its id
	// and name so the page need not ask /_/identity, and answering per mint
	// keeps them the session's own after a rename, or a sign-in as someone else
	// in another tab.
	result := gin.H{
		"token": token,
		"app":   a.id,
		"asset": auth_create_asset_token(user.UID, session, a.id),
	}
	if identity := user.Identity; identity != nil {
		result["identity"] = gin.H{"id": identity.ID, "name": identity.Name}
	}
	// The domain route serving the frame's own address, null where none does,
	// for a shell that names it: per frame, so a shell loaded on a routed
	// subpath stops telling the frames it later shows elsewhere on the host
	// that they are routed. A shell that names no address gets no key, and
	// keeps the one /_/shell resolved.
	if address != nil {
		result["domain"] = shell_domain(c.Request.Host, address)
	}
	c.JSON(http.StatusOK, result)
}

// shell_domain is the domain route a page at path on host is served by, as a
// frame's init carries it - its method; for an app or entity route the path
// the route serves, ending "/", which a page outside the shell reads from its
// mochi:domain meta (web_inject_meta_tags); and for an entity route the entity's
// id, fingerprint and class - or nil where none serves it.
func shell_domain(host string, address *url.URL) gin.H {
	match := domain_serving(host, address)
	if match == nil {
		return nil
	}
	domain := gin.H{"method": match.route.Method}
	if match.route.Method == "entity" || match.route.Method == "app" {
		path := "/"
		if match.route.Path != "" {
			path = match.route.Path
			if !strings.HasSuffix(path, "/") {
				path += "/"
			}
		}
		domain["path"] = path
	}
	if match.route.Method == "entity" {
		if e := entity_by_any(match.route.Target); e != nil {
			domain["entity"] = e.ID
			domain["fingerprint"] = e.Fingerprint
			domain["class"] = e.Class
		}
	}
	return domain
}

// shell_route_app is the app whose page a hosted domain's route serves at path
// on host, as web_path serves it - the route's app, or the app for its
// entity's class - and whether a route serves the path at all. A path a route
// serves is its target's or no app's: a redirect serves no page of ours, and a
// target that is gone leaves an error page, and neither is given a token.
func shell_route_app(user *User, host string, address *url.URL) (*App, bool) {
	match := domain_serving(host, address)
	if match == nil {
		return nil, false
	}
	switch match.route.Method {
	case "app":
		return app_by_any(user, match.route.Target), true
	case "entity":
		if e := entity_by_any(match.route.Target); e != nil {
			return class_app_for(user_owning_entity(e.ID), e.Class), true
		}
	}
	return nil, true
}

// shell_timezone is the zone a shell reports in its boot request's body,
// {"timezone": "Europe/London"}, or "" when there is no body or the zone is
// not one the runtime can load. A shell that predates the field sends no body.
func shell_timezone(body io.Reader) string {
	if body == nil {
		return ""
	}
	var input struct {
		Timezone string `json:"timezone"`
	}
	if err := json.NewDecoder(io.LimitReader(body, 4096)).Decode(&input); err != nil {
		return ""
	}
	if !valid(input.Timezone, "timezone") {
		return ""
	}
	return input.Timezone
}

// web_shell_init handles POST /_/shell — returns shell bootstrap config.
// Called once by the shell page on load. Protected by session cookie
// (sandboxed iframe apps cannot call this).
func web_shell_init(c *gin.Context) {
	user := web_auth(c)
	if user == nil {
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}

	session := session_hash(web_cookie_get(c, "session", ""))

	// The device's zone gives "auto" a meaning on the server: recurrences,
	// reminders and the ICS link then follow the device the user last used.
	if zone := shell_timezone(c.Request.Body); zone != "" && user_preference_get(user, "last_timezone", "") != zone {
		user_preference_set(user, "last_timezone", zone)
	}

	// Menu app token, only for a session that has an identity: as in
	// web_shell_token, one minted before it would last its year and start
	// working the moment the identity exists.
	menu_token := ""
	if menu := shell_menu_app(user); menu != nil && user.Identity != nil {
		menu_token = auth_create_app_token(user.UID, session, menu.id)
	}

	// Domain routing context — resolve from Referer since /_/ paths
	// skip the domain routing middleware. The page the shell loaded on only:
	// each frame's own comes with its token (web_shell_token).
	result := gin.H{"menuToken": menu_token}
	if referer := c.GetHeader("Referer"); referer != "" {
		if u, err := url.Parse(referer); err == nil {
			if domain := shell_domain(u.Hostname(), u); domain != nil {
				result["domain"] = domain
			}
		}
	}

	// Locale preferences for formatting, and the link preferences beside them:
	// where a location or a flight number opens, whose defaults are a service
	// rather than "auto".
	locale := gin.H{}
	for _, key := range []string{"date_format", "time_format", "timestamp_display", "week_start", "number_format", "units", "timezone", "maps", "flights"} {
		if v, ok := user.Preferences[key]; ok {
			locale[key] = v
		} else {
			locale[key] = preference_default(key)
		}
	}
	result["locale"] = locale

	// Active i18n language for the user (BCP 47). Logged-in users use their
	// `language` preference; falls through to Accept-Language for the brief
	// anonymous-public window before login completes.
	language := request_language(c, user)
	result["language"] = language
	// The direction it is written in, "rtl" or "ltr", so the shell and the
	// apps keep no list of right-to-left languages of their own.
	result["direction"] = language_direction(language)
	language_cookie(c, language)

	// The user's resolved theme, as the same CSS declarations injected into the
	// shell page at load. The shell re-reads this when an app reports the
	// preference changed, so the values styling the trusted chrome always come
	// from the user's own preference rather than from the reporting app.
	result["theme"] = web_user_theme_declarations(user)

	// The appearance PREFERENCE, not the light/dark it resolved to. "auto"
	// means follow the system, and the system can change while the tab stays
	// open, so the shell needs the preference itself to know whether to keep
	// re-resolving.
	result["appearance"] = user_preference_get(user, "appearance", "auto")

	// Who is signed in, as /_/identity answers an app's token: the menu draws
	// from it and the shell hands each frame its id and name, so neither waits
	// on a request of its own. No e-mail address: /_/identity gives that only
	// to the login app.
	if identity := user.Identity; identity != nil {
		result["identity"] = gin.H{
			"id":          identity.ID,
			"fingerprint": identity.Fingerprint,
			"name":        identity.Name,
			"privacy":     identity.Privacy,
		}
	}

	// The post-restore banner state is deliberately NOT here: the shell used
	// to copy it into every app frame's init, and the re-link list names the
	// e-mail address at each linked provider. The app that renders the banner
	// asks a.user.restore() under its own grant.

	c.JSON(http.StatusOK, result)
}

// web_is_iframe_request reports whether the request comes from a sandboxed
// iframe: Sec-Fetch-Dest: iframe, or _shell=1 when the browser sent no
// classification. Sec-Fetch-Site is not usable - "cross-site" also matches
// top-level navigations from external links.
func web_is_iframe_request(c *gin.Context) bool {
	dest := c.GetHeader("Sec-Fetch-Dest")
	if dest == "iframe" {
		return true
	}
	// As in shell_wrap_candidate, _shell=1 speaks only for requests the browser
	// did not classify. An explicit "document" is a top-level navigation, and
	// treating one as an iframe skips the login redirect for anonymous callers
	// and serves app HTML outside the sandbox the parameter is meant to mark.
	if dest == "" && c.Query("_shell") == "1" {
		return true
	}
	return false
}
